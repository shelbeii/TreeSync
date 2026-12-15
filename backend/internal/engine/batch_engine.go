package engine

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/reconcile"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

const (
	defaultApplyShards         = 8
	defaultMaxApplyConcurrency = 24
)

// SetApplyShards configures maximum key-partitioned parallel apply shards for multi-connection databases
// (MySQL/MariaDB/PostgreSQL). Set to 1 to force single-shard global ordering (e.g., cross-table FK batches).
func (e *NodeEngine) SetApplyShards(shards int) {
	if shards < 1 {
		shards = 1
	}
	if shards > 32 {
		shards = 32
	}
	e.applyShards.Store(int32(shards))
}

func (e *NodeEngine) getApplyShards() int {
	n := int(e.applyShards.Load())
	if n <= 0 {
		return defaultApplyShards
	}
	return n
}

// SetMaxApplyConcurrency configures the node-wide cap on concurrently executing DB apply shards
// across all inbound peer pushes/pulls/WS frames so connection pools always retain headroom.
func (e *NodeEngine) SetMaxApplyConcurrency(limit int) {
	if limit < 1 {
		limit = 1
	}
	if limit > 128 {
		limit = 128
	}
	e.applyShardSemMu.Lock()
	if e.applyShardSem == nil || cap(e.applyShardSem) != limit {
		e.applyShardSem = make(chan struct{}, limit)
	}
	e.applyShardSemMu.Unlock()
}

func (e *NodeEngine) acquireApplyShardSlot(ctx context.Context) (func(), error) {
	e.applyShardSemMu.RLock()
	sem := e.applyShardSem
	e.applyShardSemMu.RUnlock()
	if sem == nil {
		return func() {}, nil
	}
	select {
	case sem <- struct{}{}:
		e.applyShardsInUse.Add(1)
		return func() {
			e.applyShardsInUse.Add(-1)
			<-sem
		}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func shardKeyHash(tableName, pkValue string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(tableName))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(pkValue))
	return h.Sum32()
}

func buildLocalRowMeta(nodeID string, evt *model.SyncEvent, prevMeta *conflict.RowMeta, afterData map[string]any) *conflict.RowMeta {
	return buildLocalRowMetaForRule(nodeID, nil, evt, prevMeta, afterData)
}

func buildLocalRowMetaForRule(nodeID string, rule *rules.SyncRule, evt *model.SyncEvent, prevMeta *conflict.RowMeta, afterData map[string]any) *conflict.RowMeta {
	keepColStamps := rule == nil || rule.ConflictStrategy == rules.ConflictFieldMerge
	var stamps map[string]conflict.ColStamp
	if keepColStamps {
		stamps = make(map[string]conflict.ColStamp)
		if prevMeta != nil {
			for k, v := range prevMeta.ColStamps {
				stamps[k] = v
			}
		}
		if afterData != nil {
			if len(evt.ChangedCols) > 0 {
				for _, col := range evt.ChangedCols {
					stamps[col] = conflict.ColStamp{HLC: evt.HLC, OriginNode: nodeID, OriginLevel: evt.OriginLevel}
				}
				for col := range afterData {
					if _, exists := stamps[col]; !exists {
						stamps[col] = conflict.ColStamp{HLC: evt.HLC, OriginNode: nodeID, OriginLevel: evt.OriginLevel}
					}
				}
			} else {
				for col := range afterData {
					stamps[col] = conflict.ColStamp{HLC: evt.HLC, OriginNode: nodeID, OriginLevel: evt.OriginLevel}
				}
			}
		}
		if evt.Op == model.OpDelete || evt.Op == model.OpRevokeDelete {
			stamps[conflict.DeletedMetaSentinel] = conflict.ColStamp{HLC: evt.HLC, OriginNode: nodeID, OriginLevel: evt.OriginLevel}
		} else {
			delete(stamps, conflict.DeletedMetaSentinel)
		}
	} else if evt.Op == model.OpDelete || evt.Op == model.OpRevokeDelete {
		// Row-level strategies omit per-column ColStamps JSON (cutting _sync_row_meta write amplification ~95%),
		// while still preserving DeletedMetaSentinel so tombstone GC & resurrection work identically.
		stamps = map[string]conflict.ColStamp{
			conflict.DeletedMetaSentinel: {HLC: evt.HLC, OriginNode: nodeID, OriginLevel: evt.OriginLevel},
		}
	}
	ownerNodeID := evt.OwnerNodeID
	if ownerNodeID == "" && prevMeta != nil {
		ownerNodeID = prevMeta.OwnerNodeID
	}
	return &conflict.RowMeta{
		TableName:       evt.TableName,
		PKValue:         evt.PKValue,
		LastHLC:         evt.HLC,
		LastOriginNode:  nodeID,
		LastOriginLevel: evt.OriginLevel,
		LastEventID:     evt.EventID,
		ColStamps:       stamps,
		OwnerNodeID:     ownerNodeID,
	}
}

// captureLocalChangesBatch executes local CDC processing using BatchCapableAdapter:
// 1x BatchCheckApplied + 1x BatchGetRowMeta per table + 1x atomic CommitLocalCaptureBatchTx (1 fsync!).
func (e *NodeEngine) captureLocalChangesBatch(ctx context.Context, batchDB storage.BatchCapableAdapter, cfg *model.ClusterConfig, rawChanges []model.RawChange) (int, error) {
	myLevel := e.NodeLevel()
	isTriggerMode := e.capture.Mode() == topology.CaptureTriggerOutbox

	var (
		maxRawID int64
		rawIDs   []int64
	)
	rawIDs = make([]int64, 0, len(rawChanges))
	for _, rc := range rawChanges {
		if rc.RawID > 0 {
			rawIDs = append(rawIDs, rc.RawID)
		}
		if rc.RawID > maxRawID {
			maxRawID = rc.RawID
		}
	}
	primaryIDs := make([]string, 0, len(rawChanges))
	pksByTable := make(map[string][]string)
	pkSeen := make(map[string]bool, len(rawChanges))
	lockKeyList := make([]string, 0, len(rawChanges))

	for _, rc := range rawChanges {
		rule, ok := e.GetRule(rc.TableName)
		if !ok || !rule.Enabled {
			continue
		}
		if e.hasDeterministicCaptureID(rc) {
			primaryIDs = append(primaryIDs, e.captureEventID(rc, ""))
		}
		pkKey := rc.TableName + "\x00" + rc.PKValue
		if !pkSeen[pkKey] {
			pkSeen[pkKey] = true
			lockKeyList = append(lockKeyList, pkKey)
			pksByTable[rc.TableName] = append(pksByTable[rc.TableName], rc.PKValue)
		}
		if rc.Op == model.OpUpdate && rc.BeforeData != nil {
			if oldPK := reconcile.ExtractPKValue(rc.BeforeData, rule.PrimaryKey); oldPK != "" && oldPK != rc.PKValue {
				oldKey := rc.TableName + "\x00" + oldPK
				if !pkSeen[oldKey] {
					pkSeen[oldKey] = true
					lockKeyList = append(lockKeyList, oldKey)
					pksByTable[rc.TableName] = append(pksByTable[rc.TableName], oldPK)
				}
			}
		}
	}

	var appliedMap map[string]bool
	if len(primaryIDs) > 0 {
		var err error
		appliedMap, err = batchDB.BatchCheckApplied(ctx, primaryIDs)
		if err != nil {
			return 0, err
		}
	}

	// If any local mutation in this batch modified a dimension lookup table, surgically invalidate only affected key(s).
	for _, rc := range rawChanges {
		if e.isLookupTable(rc.TableName) {
			e.InvalidateOwnerLookupRow(rc.TableName, rc.PKValue, rc.BeforeData, rc.AfterData)
		}
	}

	// Align lock domain with ApplyBatch (strictly captureMu -> applyKeyLocks) so local capture and
	// concurrent remote apply on the same (table, pk) NEVER interleave _sync_row_meta reads/writes!
	// Release applyKeyLocks BEFORE firing outbound WS hooks so slow hooks never prolong row locks.
	unlockCaptureKeys := e.lockApplyKeys(lockKeyList)
	keysUnlocked := false
	releaseCaptureKeys := func() {
		if !keysUnlocked {
			keysUnlocked = true
			unlockCaptureKeys()
		}
	}
	defer releaseCaptureKeys()

	// Pre-load RowMeta per table in bulk and evolve it in-memory across same-PK mutations within the batch.
	metaState := make(map[string]*conflict.RowMeta, len(pkSeen))
	for tbl, pks := range pksByTable {
		mMap, err := batchDB.BatchGetRowMeta(ctx, tbl, pks)
		if err != nil {
			return 0, err
		}
		for pk, m := range mMap {
			metaState[tbl+"\x00"+pk] = m
		}
	}

	// Batch-prefetch dimension-table lookup keys (1 SQL query per lookup table for the entire capture batch!).
	// Propagate transient lookup DB errors instead of silently falling back to an ancestor owner!
	lookupKeysByTable := make(map[string][]string)
	for _, rc := range rawChanges {
		rule, ok := e.GetRule(rc.TableName)
		if !ok || !rule.Enabled || rule.EffectiveOwnerMode() != rules.OwnerModeLookup || rule.OwnerLookup == nil {
			continue
		}
		if k := rule.ExtractOwnerKey(rc.BeforeData); k != "" {
			lookupKeysByTable[rc.TableName] = append(lookupKeysByTable[rc.TableName], k)
		}
		if k := rule.ExtractOwnerKey(rc.AfterData); k != "" {
			lookupKeysByTable[rc.TableName] = append(lookupKeysByTable[rc.TableName], k)
		}
	}
	prefetchedLookupByTable := make(map[string]map[string]string, len(lookupKeysByTable))
	for tbl, keys := range lookupKeysByTable {
		if rule, ok := e.GetRule(tbl); ok && rule.OwnerLookup != nil {
			luMap, luErr := e.lookupOwnerCodesBatchErr(ctx, rule.OwnerLookup, keys)
			if luErr != nil {
				return 0, luErr
			}
			prefetchedLookupByTable[tbl] = luMap
		}
	}

	items := make([]storage.BatchCaptureItem, 0, len(rawChanges))
	var unmatchedByTable map[string]int
	for _, rc := range rawChanges {
		rule, ok := e.GetRule(rc.TableName)
		if !ok {
			if unmatchedByTable == nil {
				unmatchedByTable = make(map[string]int)
			}
			unmatchedByTable[rc.TableName]++
			continue
		}
		if !rule.Enabled {
			continue
		}
		primaryEventID := e.captureEventID(rc, "")
		if e.hasDeterministicCaptureID(rc) && appliedMap[primaryEventID] {
			continue
		}

		metaKey := rc.TableName + "\x00" + rc.PKValue
		meta := metaState[metaKey]
		var baseHLC hlc.Timestamp
		if meta != nil {
			baseHLC = meta.LastHLC
		}

		beforeMatched := rc.BeforeData != nil && rule.MatchesRow(rc.BeforeData)
		afterMatched := rc.AfterData != nil && rule.MatchesRow(rc.AfterData)

		// Case 0: Primary Key column(s) were UPDATEd (OLD.pk != NEW.pk) -> split atomically into
		// OpDelete(oldPK) + OpInsert(newPK) preserving AUTO_ORIGIN sidecar ownership so peers never retain orphan duplicate rows!
		if rc.Op == model.OpUpdate && rc.BeforeData != nil {
			if oldPK := reconcile.ExtractPKValue(rc.BeforeData, rule.PrimaryKey); oldPK != "" && oldPK != rc.PKValue {
				oldMetaKey := rc.TableName + "\x00" + oldPK
				oldMeta := metaState[oldMetaKey]
				var oldBaseHLC hlc.Timestamp
				if oldMeta != nil {
					oldBaseHLC = oldMeta.LastHLC
				}
				oldOwner, newOwner := e.resolveCaptureOwners(ctx, rule, rc, oldMeta, prefetchedLookupByTable[rc.TableName])
				floor := baseHLC
				if hlc.Compare(oldBaseHLC, floor) > 0 {
					floor = oldBaseHLC
				}
				ts := e.Clock().NowAfter(floor)
				if beforeMatched {
					delEvt := model.SyncEvent{
						EventID:       e.captureEventID(rc, "pkdel"),
						TableName:     rc.TableName,
						Op:            model.OpDelete,
						PKColumn:      rule.PrimaryKey,
						PKValue:       oldPK,
						OwnerNodeID:   oldOwner,
						OriginNodeID:  e.nodeID,
						OriginLevel:   myLevel,
						Hops:          []string{e.nodeID},
						HLC:           ts,
						BaseHLC:       oldBaseHLC,
						BeforeData:    rule.ProjectColumns(rc.BeforeData),
						ConfigVersion: cfg.Version,
						CreatedAt:     time.Now(),
					}
					proceed, err := e.runBeforeEmit(ctx, &delEvt)
					if err != nil {
						return 0, err
					}
					if proceed {
						delMeta := buildLocalRowMetaForRule(e.nodeID, rule, &delEvt, oldMeta, nil)
						metaState[oldMetaKey] = delMeta
						delCopy := delEvt
						items = append(items, storage.BatchCaptureItem{
							Event:      &delCopy,
							RowMeta:    delMeta,
							MarkOrigin: true,
						})
						ts = e.Clock().Now()
					}
				}
				if afterMatched {
					projAfter := rule.ProjectColumns(rc.AfterData)
					insEvt := model.SyncEvent{
						EventID:        primaryEventID,
						TableName:      rc.TableName,
						Op:             model.OpInsert,
						PKColumn:       rule.PrimaryKey,
						PKValue:        rc.PKValue,
						OwnerNodeID:    newOwner,
						OldOwnerNodeID: oldOwner,
						OriginNodeID:   e.nodeID,
						OriginLevel:    myLevel,
						Hops:           []string{e.nodeID},
						HLC:            ts,
						BaseHLC:        baseHLC,
						AfterData:      projAfter,
						ChangedCols:    allKeys(projAfter),
						ConfigVersion:  cfg.Version,
						CreatedAt:      time.Now(),
					}
					proceed, err := e.runBeforeEmit(ctx, &insEvt)
					if err != nil {
						return 0, err
					}
					if proceed {
						newMeta := buildLocalRowMetaForRule(e.nodeID, rule, &insEvt, meta, projAfter)
						metaState[metaKey] = newMeta
						insCopy := insEvt
						items = append(items, storage.BatchCaptureItem{
							Event:      &insCopy,
							RowMeta:    newMeta,
							MarkOrigin: true,
						})
					}
				}
				continue
			}
		}

		oldOwner, newOwner := e.resolveCaptureOwners(ctx, rule, rc, meta, prefetchedLookupByTable[rc.TableName])
		ts := e.Clock().NowAfter(baseHLC)

		// Case 1: DELETE
		if rc.Op == model.OpDelete {
			if !beforeMatched {
				continue
			}
			evt := model.SyncEvent{
				EventID:       primaryEventID,
				TableName:     rc.TableName,
				Op:            model.OpDelete,
				PKColumn:      rule.PrimaryKey,
				PKValue:       rc.PKValue,
				OwnerNodeID:   oldOwner,
				OriginNodeID:  e.nodeID,
				OriginLevel:   myLevel,
				Hops:          []string{e.nodeID},
				HLC:           ts,
				BaseHLC:       baseHLC,
				BeforeData:    rule.ProjectColumns(rc.BeforeData),
				ConfigVersion: cfg.Version,
				CreatedAt:     time.Now(),
			}
			proceed, err := e.runBeforeEmit(ctx, &evt)
			if err != nil {
				return 0, err
			}
			if !proceed {
				continue
			}
			newMeta := buildLocalRowMetaForRule(e.nodeID, rule, &evt, meta, nil)
			metaState[metaKey] = newMeta
			evtCopy := evt
			items = append(items, storage.BatchCaptureItem{
				Event:      &evtCopy,
				RowMeta:    newMeta,
				MarkOrigin: true,
			})
			continue
		}

		// Case 2: UPDATE exiting row filter -> REVOKE_DELETE
		if rc.Op == model.OpUpdate && beforeMatched && !afterMatched {
			oldScope := rule.EffectiveTargetScope(cfg.Topology, oldOwner, e.nodeID)
			var revokeTargets []string
			for nid := range oldScope {
				if nid != e.nodeID {
					revokeTargets = append(revokeTargets, nid)
				}
			}
			sort.Strings(revokeTargets)
			if len(revokeTargets) > 0 {
				evt := model.SyncEvent{
					EventID:       primaryEventID,
					TableName:     rc.TableName,
					Op:            model.OpRevokeDelete,
					PKColumn:      rule.PrimaryKey,
					PKValue:       rc.PKValue,
					OwnerNodeID:   oldOwner,
					TargetNodes:   revokeTargets,
					OriginNodeID:  e.nodeID,
					OriginLevel:   myLevel,
					Hops:          []string{e.nodeID},
					HLC:           ts,
					BaseHLC:       baseHLC,
					BeforeData:    rule.ProjectColumns(rc.BeforeData),
					ConfigVersion: cfg.Version,
					CreatedAt:     time.Now(),
				}
				proceed, err := e.runBeforeEmit(ctx, &evt)
				if err != nil {
					return 0, err
				}
				if !proceed {
					continue
				}
				newMeta := buildLocalRowMetaForRule(e.nodeID, rule, &evt, meta, nil)
				metaState[metaKey] = newMeta
				evtCopy := evt
				items = append(items, storage.BatchCaptureItem{
					Event:      &evtCopy,
					RowMeta:    newMeta,
					MarkOrigin: true,
				})
			}
			continue
		}

		if !afterMatched {
			continue
		}

		projBefore := rule.ProjectColumns(rc.BeforeData)
		projAfter := rule.ProjectColumns(rc.AfterData)
		changedCols := diffColumns(projBefore, projAfter)

		if rc.Op == model.OpUpdate && beforeMatched && len(changedCols) == 0 {
			continue
		}

		// Case 3: Ownership migration -> emit REVOKE_DELETE to old subtree + UPSERT to new subtree (also handles clearing owner to NULL/empty)
		if rc.Op == model.OpUpdate && rule.ScopeType == rules.ScopeSubtreeRouted && oldOwner != "" && oldOwner != newOwner {
			mig := rule.ComputeOwnershipMigration(cfg.Topology, oldOwner, newOwner)
			var revokeTargets []string
			for nid := range mig.RevokeNodes {
				if nid != e.nodeID {
					revokeTargets = append(revokeTargets, nid)
				}
			}
			sort.Strings(revokeTargets)
			if len(revokeTargets) > 0 {
				revokeEvt := model.SyncEvent{
					EventID:        e.captureEventID(rc, "revoke"),
					TableName:      rc.TableName,
					Op:             model.OpRevokeDelete,
					PKColumn:       rule.PrimaryKey,
					PKValue:        rc.PKValue,
					OwnerNodeID:    newOwner,
					OldOwnerNodeID: oldOwner,
					TargetNodes:    revokeTargets,
					OriginNodeID:   e.nodeID,
					OriginLevel:    myLevel,
					Hops:           []string{e.nodeID},
					HLC:            ts,
					BaseHLC:        baseHLC,
					BeforeData:     projBefore,
					ConfigVersion:  cfg.Version,
					CreatedAt:      time.Now(),
				}
				proceed, err := e.runBeforeEmit(ctx, &revokeEvt)
				if err != nil {
					return 0, err
				}
				if proceed {
					revCopy := revokeEvt
					items = append(items, storage.BatchCaptureItem{
						Event:      &revCopy,
						RowMeta:    nil,
						MarkOrigin: false,
					})
					ts = e.Clock().Now()
				}
			}
		}

		op := rc.Op
		if rc.Op == model.OpUpdate && !beforeMatched {
			op = model.OpInsert
			changedCols = allKeys(projAfter)
		}

		evt := model.SyncEvent{
			EventID:        primaryEventID,
			TableName:      rc.TableName,
			Op:             op,
			PKColumn:       rule.PrimaryKey,
			PKValue:        rc.PKValue,
			OwnerNodeID:    newOwner,
			OldOwnerNodeID: oldOwner,
			OriginNodeID:   e.nodeID,
			OriginLevel:    myLevel,
			Hops:           []string{e.nodeID},
			HLC:            ts,
			BaseHLC:        baseHLC,
			BeforeData:     projBefore,
			AfterData:      projAfter,
			ChangedCols:    changedCols,
			ConfigVersion:  cfg.Version,
			CreatedAt:      time.Now(),
		}
		proceed, err := e.runBeforeEmit(ctx, &evt)
		if err != nil {
			return 0, err
		}
		if !proceed {
			continue
		}
		newMeta := buildLocalRowMetaForRule(e.nodeID, rule, &evt, meta, projAfter)
		metaState[metaKey] = newMeta
		evtCopy := evt
		items = append(items, storage.BatchCaptureItem{
			Event:      &evtCopy,
			RowMeta:    newMeta,
			MarkOrigin: true,
		})
	}

	// Commit entire batch atomically in 1 transaction!
	// For trigger_outbox, delete ONLY the exact raw_id rows polled (WHERE raw_id IN (...)) in the SAME TX
	// so concurrent MVCC transactions with smaller uncommitted raw_ids are NEVER deleted unseen!
	var emitted int
	err := e.withOutboxWrite(func() error {
		var cErr error
		if isTriggerMode {
			if exactDB, ok := e.db.(storage.ExactRawDeleteBatchAdapter); ok {
				emitted, cErr = exactDB.CommitLocalCaptureBatchExactTx(ctx, items, rawIDs)
			} else {
				emitted, cErr = batchDB.CommitLocalCaptureBatchTx(ctx, items, maxRawID)
			}
		} else {
			emitted, cErr = batchDB.CommitLocalCaptureBatchTx(ctx, items, 0)
		}
		if cErr != nil {
			return cErr
		}
		var originMarked int64
		for _, it := range items {
			if it.MarkOrigin {
				originMarked++
			}
			if it.Event != nil && it.Event.SeqID > 0 {
				e.outboxRing.Push(*it.Event)
			}
		}
		if originMarked > 0 {
			e.appliedCountDelta.Add(originMarked)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}

	// For non-trigger modes (e.g. mysql_binlog), persist binlog checkpoint right after atomic outbox commit.
	if !isTriggerMode && maxRawID > 0 {
		if err := e.capture.Ack(ctx, e.db, maxRawID); err != nil {
			return emitted, err
		}
	}

	// Release row locks before firing outbound WS micro-batch hooks.
	releaseCaptureKeys()
	e.recordUnmatchedRawDiscarded(unmatchedByTable)

	for _, it := range items {
		if it.Event != nil {
			e.fireOutboxHook(*it.Event)
		}
	}
	return emitted, nil
}

type preparedBatchItem struct {
	item               storage.BatchApplyItem
	autoConflict       *model.ConflictRecord
	closePendingRepair bool
}

// applyBatchFast executes remote batch application using:
//  1. 1x BatchCheckApplied idempotency pre-filter
//  2. Key-partitioned parallel shards (strict causal order per (table, pk))
//  3. 1x BatchGetRowMeta per table + lazy GetRowByPK (0 row reads for non-conflicting inserts/updates!)
//  4. Single-TX atomic business DML + _sync_applied_events + _sync_row_meta + relay _sync_outbox (zero relay loss!)
//  5. O(log N) binary-split poison-record isolation into DLQ (while transient DB errors abort immediately!)
func (e *NodeEngine) applyBatchFast(ctx context.Context, batchDB storage.BatchCapableAdapter, cfg *model.ClusterConfig, fromNodeID string, events []model.SyncEvent) (*model.PushResponse, error) {
	resp := &model.PushResponse{NodeID: e.nodeID}
	if len(events) == 0 {
		e.lastSyncUnix.Store(time.Now().UnixMilli())
		return resp, nil
	}

	allIDs := make([]string, len(events))
	for i, evt := range events {
		allIDs[i] = evt.EventID
	}

	appliedMap, err := batchDB.BatchCheckApplied(ctx, allIDs)
	if err != nil {
		return resp, err
	}

	unapplied := make([]model.SyncEvent, 0, len(events))
	seenInBatch := make(map[string]bool, len(events))
	var batchLatencies []int64
	clk := e.Clock()
	var maxHLC hlc.Timestamp
	for _, evt := range events {
		if appliedMap[evt.EventID] || seenInBatch[evt.EventID] {
			resp.SkippedIdemp++
			continue
		}
		seenInBatch[evt.EventID] = true
		// Anti-poisoning HLC drift guard: reject events whose physical clock exceeds maxDriftMS
		// into DLQ BEFORE updating local HLC or persisting unclamped future timestamps into _sync_row_meta!
		if clk.ExceedsMaxDrift(evt.HLC) {
			dlqPayload := evt
			dlqPayload.ReceivedFrom = fromNodeID
			dlqRec := model.DLQRecord{
				DLQID:      uuid.NewString(),
				EventID:    evt.EventID,
				TableName:  evt.TableName,
				PKValue:    evt.PKValue,
				Payload:    dlqPayload,
				ErrorMsg:   fmt.Sprintf("rejected runaway future HLC %s from node %s: exceeds local max clock drift", evt.HLC.String(), evt.OriginNodeID),
				RetryCount: 0,
				Status:     "PENDING",
				CreatedAt:  time.Now(),
			}
			if dlqErr := e.db.SaveDLQ(ctx, dlqRec); dlqErr != nil {
				return resp, fmt.Errorf("persist HLC-drift DLQ record for %s failed: %w", evt.EventID, dlqErr)
			}
			if markErr := e.db.MarkEventApplied(ctx, evt, "DLQ"); markErr != nil {
				return resp, fmt.Errorf("mark HLC-drift DLQ event %s applied failed: %w", evt.EventID, markErr)
			}
			resp.DLQCount++
			continue
		}
		// Track max drift-valid HLC so we perform 1 Clock.Update(maxHLC) per batch instead of 500 mutex acquisitions!
		if !evt.HLC.IsZero() && (maxHLC.IsZero() || hlc.Compare(evt.HLC, maxHLC) > 0) {
			maxHLC = evt.HLC
		}
		if !evt.CreatedAt.IsZero() {
			lat := time.Since(evt.CreatedAt).Milliseconds()
			if lat >= 0 && lat <= maxRealtimeLatencyMS {
				batchLatencies = append(batchLatencies, lat)
			}
		}
		unapplied = append(unapplied, evt)
	}
	if len(batchLatencies) > 0 {
		e.recordLatencySamples(batchLatencies)
	}
	if !maxHLC.IsZero() {
		clk.Update(maxHLC)
	}
	if len(unapplied) == 0 {
		e.lastSyncUnix.Store(time.Now().UnixMilli())
		return resp, nil
	}

	// Process OpDDL events as ordered schema barriers so CREATE_TABLE / ADD_COLUMNS always execute
	// and refresh local rules/triggers BEFORE subsequent DML events in the exact same batch!
	segStart := 0
	for i := 0; i < len(unapplied); i++ {
		if unapplied[i].Op != model.OpDDL {
			continue
		}
		if i > segStart {
			if err := e.applyDMLSegment(ctx, batchDB, cfg, fromNodeID, unapplied[segStart:i], resp); err != nil {
				return resp, err
			}
		}
		if err := e.applyDDLEvent(ctx, cfg, fromNodeID, unapplied[i], resp); err != nil {
			return resp, err
		}
		segStart = i + 1
	}
	if segStart < len(unapplied) {
		if err := e.applyDMLSegment(ctx, batchDB, cfg, fromNodeID, unapplied[segStart:], resp); err != nil {
			return resp, err
		}
	}

	e.lastSyncUnix.Store(time.Now().UnixMilli())
	return resp, nil
}

// applyDMLSegment executes a contiguous non-DDL slice of SyncEvents.
// When the segment spans multiple tables with FK dependencies between them, it applies UPSERTs in ascending
// topological FK level order (parents before children) and DELETEs in descending FK level order (children
// before parents), parallelizing across shards within each level — zero superuser privileges required!
func (e *NodeEngine) applyDMLSegment(ctx context.Context, batchDB storage.BatchCapableAdapter, cfg *model.ClusterConfig, fromNodeID string, events []model.SyncEvent, resp *model.PushResponse) error {
	if len(events) == 0 {
		return nil
	}
	tableSet := make(map[string]bool)
	tables := make([]string, 0, 4)
	for _, evt := range events {
		if !tableSet[evt.TableName] {
			tableSet[evt.TableName] = true
			tables = append(tables, evt.TableName)
		}
	}

	hasInternalFK := false
	var fkDeps map[string][]string
	if len(tables) > 1 {
		fkDeps = e.GetFKDepsCached(ctx)
		for _, child := range tables {
			for _, parent := range fkDeps[child] {
				if parent != child && tableSet[parent] {
					hasInternalFK = true
					break
				}
			}
			if hasInternalFK {
				break
			}
		}
	}

	if !hasInternalFK {
		return e.applyDMLParallelShards(ctx, batchDB, cfg, fromNodeID, events, resp)
	}

	// Check if any (table, pk) has both delete and non-delete in the exact same batch;
	// if so, preserve arrival order sequentially to avoid reordering a delete+reinsert of the same PK.
	pkOps := make(map[string]uint8, len(events))
	samePKMixed := false
	for _, evt := range events {
		k := evt.TableName + "\x00" + evt.PKValue
		if evt.Op == model.OpDelete || evt.Op == model.OpRevokeDelete {
			pkOps[k] |= 2
		} else {
			pkOps[k] |= 1
		}
		if pkOps[k] == 3 {
			samePKMixed = true
			break
		}
	}
	if samePKMixed {
		releaseSlot, semErr := e.acquireApplyShardSlot(ctx)
		if semErr != nil {
			return semErr
		}
		sResp, err := e.applyShard(ctx, batchDB, cfg, fromNodeID, events)
		releaseSlot()
		mergePushResponse(resp, sResp)
		return err
	}

	fkLevels := storage.ComputeFKLevels(tables, fkDeps)
	maxLevel := 0
	for _, lvl := range fkLevels {
		if lvl > maxLevel {
			maxLevel = lvl
		}
	}
	upsertsByLevel := make([][]model.SyncEvent, maxLevel+1)
	deletesByLevel := make([][]model.SyncEvent, maxLevel+1)
	for _, evt := range events {
		lvl := fkLevels[evt.TableName]
		if evt.Op == model.OpDelete || evt.Op == model.OpRevokeDelete {
			deletesByLevel[lvl] = append(deletesByLevel[lvl], evt)
		} else {
			upsertsByLevel[lvl] = append(upsertsByLevel[lvl], evt)
		}
	}

	// 1. Parents before children for INSERT/UPDATE/REPAIR_UPSERT
	for lvl := 0; lvl <= maxLevel; lvl++ {
		if len(upsertsByLevel[lvl]) == 0 {
			continue
		}
		if err := e.applyDMLParallelShards(ctx, batchDB, cfg, fromNodeID, upsertsByLevel[lvl], resp); err != nil {
			return err
		}
	}
	// 2. Children before parents for DELETE/REVOKE_DELETE
	for lvl := maxLevel; lvl >= 0; lvl-- {
		if len(deletesByLevel[lvl]) == 0 {
			continue
		}
		if err := e.applyDMLParallelShards(ctx, batchDB, cfg, fromNodeID, deletesByLevel[lvl], resp); err != nil {
			return err
		}
	}
	return nil
}

func (e *NodeEngine) applyDMLParallelShards(ctx context.Context, batchDB storage.BatchCapableAdapter, cfg *model.ClusterConfig, fromNodeID string, events []model.SyncEvent, resp *model.PushResponse) error {
	if len(events) == 0 {
		return nil
	}
	// Determine key-partitioned shard count:
	// - SQLite serializes writes on a single mutex, so always use 1 shard.
	// - Small batches (< 32) run fastest in a single atomic transaction.
	// - Larger batches on MySQL/MariaDB/PostgreSQL fan out across up to applyShards (default 8) parallel shards!
	maxShards := e.getApplyShards()
	shardCount := 1
	if e.db.DriverName() != "sqlite" && maxShards > 1 && len(events) >= 32 {
		shardCount = len(events) / 16
		if shardCount < 2 {
			shardCount = 2
		}
		if shardCount > maxShards {
			shardCount = maxShards
		}
	}

	if shardCount == 1 {
		if e.db.DriverName() != "sqlite" {
			release, semErr := e.acquireApplyShardSlot(ctx)
			if semErr != nil {
				return semErr
			}
			defer release()
		}
		sResp, err := e.applyShard(ctx, batchDB, cfg, fromNodeID, events)
		mergePushResponse(resp, sResp)
		return err
	}

	shards := make([][]model.SyncEvent, shardCount)
	for _, evt := range events {
		idx := int(shardKeyHash(evt.TableName, evt.PKValue) % uint32(shardCount))
		shards[idx] = append(shards[idx], evt)
	}

	shardCtx, cancelShards := context.WithCancel(ctx)
	defer cancelShards()

	var (
		wg       sync.WaitGroup
		resMu    sync.Mutex
		firstErr error
	)
	for _, shardEvts := range shards {
		if len(shardEvts) == 0 {
			continue
		}
		wg.Add(1)
		go func(evts []model.SyncEvent) {
			defer wg.Done()
			defer func() {
				if rec := recover(); rec != nil {
					resMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("panic in applyShard: %v", rec)
					}
					resMu.Unlock()
					cancelShards()
				}
			}()
			release, semErr := e.acquireApplyShardSlot(shardCtx)
			if semErr != nil {
				resMu.Lock()
				if firstErr == nil {
					firstErr = semErr
				}
				resMu.Unlock()
				return
			}
			defer release()
			sResp, sErr := e.applyShard(shardCtx, batchDB, cfg, fromNodeID, evts)
			resMu.Lock()
			mergePushResponse(resp, sResp)
			if sErr != nil && firstErr == nil {
				firstErr = sErr
				cancelShards()
			}
			resMu.Unlock()
		}(shardEvts)
	}
	wg.Wait()
	return firstErr
}

func mergePushResponse(dst, src *model.PushResponse) {
	if dst == nil || src == nil {
		return
	}
	dst.Applied += src.Applied
	dst.SkippedIdemp += src.SkippedIdemp
	dst.KeptLocal += src.KeptLocal
	dst.ConcurrentSkipped += src.ConcurrentSkipped
	dst.ConflictsAuto += src.ConflictsAuto
	dst.ConflictsQueued += src.ConflictsQueued
	dst.Relayed += src.Relayed
	dst.DLQCount += src.DLQCount
}

type pendingRepairClose struct {
	tableName    string
	pkValue      string
	originNodeID string
	finalData    map[string]any
}

type lookupRowInvalidation struct {
	tableName string
	pkValue   string
	beforeRow map[string]any
	afterRow  map[string]any
}

// postCommitActions collects non-critical post-commit side effects (WS relay hook, auto-conflict audit log,
// lookup cache invalidation, and pending conflict closure) so they execute strictly AFTER releasing applyKeyLocks!
type postCommitActions struct {
	invalidatedLookups []lookupRowInvalidation
	relays             []model.SyncEvent
	autoConflicts      []model.ConflictRecord
	pendingRepairs     []pendingRepairClose
}

func (e *NodeEngine) runPostCommitActions(ctx context.Context, post *postCommitActions) {
	if post == nil {
		return
	}
	for i := range post.invalidatedLookups {
		inv := &post.invalidatedLookups[i]
		e.InvalidateOwnerLookupRow(inv.tableName, inv.pkValue, inv.beforeRow, inv.afterRow)
	}
	for i := range post.relays {
		e.fireOutboxHook(post.relays[i])
	}
	for i := range post.autoConflicts {
		_ = e.db.SaveConflict(ctx, post.autoConflicts[i])
	}
	if len(post.pendingRepairs) > 0 && e.hasPendingConflicts(ctx) {
		if pending, listErr := e.db.ListConflicts(ctx, "PENDING", 1000); listErr == nil && len(pending) > 0 {
			for _, p := range post.pendingRepairs {
				for _, c := range pending {
					if c.TableName == p.tableName && c.PKValue == p.pkValue {
						if uErr := e.db.UpdateConflictResolution(ctx, c.ConflictID, "RESOLVED", "CONVERGED_BY_"+p.originNodeID, p.finalData); uErr == nil {
							e.decPendingConflicts()
						}
					}
				}
			}
		}
	}
}

func (e *NodeEngine) applyShard(ctx context.Context, batchDB storage.BatchCapableAdapter, cfg *model.ClusterConfig, fromNodeID string, events []model.SyncEvent) (*model.PushResponse, error) {
	resp := &model.PushResponse{NodeID: e.nodeID}

	// 1. Bulk prefetch RowMeta under striped per-(table, pk) locks to eliminate concurrent ApplyBatch TOCTOU races!
	pkSeen := make(map[string]bool, len(events))
	lockKeyList := make([]string, 0, len(events))
	for _, evt := range events {
		k := evt.TableName + "\x00" + evt.PKValue
		if !pkSeen[k] {
			pkSeen[k] = true
			lockKeyList = append(lockKeyList, k)
		}
	}
	post := &postCommitActions{}
	unlockKeys := e.lockApplyKeys(lockKeyList)
	err := e.applyShardLocked(ctx, batchDB, cfg, fromNodeID, events, resp, post)
	unlockKeys()

	// Execute all post-commit hooks / WS relay pushes / audit writes OUTSIDE applyKeyLocks!
	e.runPostCommitActions(ctx, post)
	if err != nil {
		return resp, err
	}
	return resp, nil
}

// applyShardLocked executes row-meta prefetch, conflict evaluation, and bulk atomic commit
// assuming the caller ALREADY holds applyKeyLocks for all (table, pk) pairs in events.
func (e *NodeEngine) applyShardLocked(ctx context.Context, batchDB storage.BatchCapableAdapter, cfg *model.ClusterConfig, fromNodeID string, events []model.SyncEvent, resp *model.PushResponse, post *postCommitActions) error {
	// A failed target condition cannot leave speculative state for a later event on the key.
	if len(events) > 1 {
		start := 0
		for i, evt := range events {
			if !hasRepairCondition(evt) {
				continue
			}
			if i > start {
				if err := e.applyShardLocked(ctx, batchDB, cfg, fromNodeID, events[start:i], resp, post); err != nil {
					return err
				}
			}
			if err := e.applyShardLocked(ctx, batchDB, cfg, fromNodeID, events[i:i+1], resp, post); err != nil {
				return err
			}
			start = i + 1
		}
		if start > 0 {
			if start < len(events) {
				return e.applyShardLocked(ctx, batchDB, cfg, fromNodeID, events[start:], resp, post)
			}
			return nil
		}
	}

	pksByTable := make(map[string][]string)
	pkSeen := make(map[string]bool, len(events))
	for _, evt := range events {
		k := evt.TableName + "\x00" + evt.PKValue
		if !pkSeen[k] {
			pkSeen[k] = true
			pksByTable[evt.TableName] = append(pksByTable[evt.TableName], evt.PKValue)
		}
	}

	metaState := make(map[string]*conflict.RowMeta, len(pkSeen))
	for tbl, pks := range pksByTable {
		mMap, err := batchDB.BatchGetRowMeta(ctx, tbl, pks)
		if err != nil {
			return err
		}
		for pk, m := range mMap {
			metaState[tbl+"\x00"+pk] = m
		}
	}

	// Track in-batch row payloads lazily so sequential events to the same PK inside one shard see up-to-date data.
	rowState := make(map[string]map[string]any)
	rowLoaded := make(map[string]bool)

	// Bulk-prefetch existing business rows in 1 WHERE pk IN (...) query per table for FIELD_MERGE & concurrent conflicts,
	// eliminating up to 500 N+1 GetRowByPK round-trips per batch!
	if rowLookupDB, ok := e.db.(storage.BatchRowLookupAdapter); ok && len(events) > 1 {
		type tblPKGroup struct {
			table string
			pkCol string
			pks   []string
		}
		var groups map[string]*tblPKGroup
		seenNeed := make(map[string]bool)
		for _, evt := range events {
			if evt.Op == model.OpDelete || evt.Op == model.OpRevokeDelete || evt.Op == model.OpRepairUpsert || evt.OriginNodeID == e.nodeID {
				continue
			}
			rule, ok := e.GetRule(evt.TableName)
			if !ok || !rule.Enabled {
				continue
			}
			mk := evt.TableName + "\x00" + evt.PKValue
			if seenNeed[mk] {
				continue
			}
			localMeta := metaState[mk]
			incoming := conflict.IncomingEvent{
				HLC:        evt.HLC,
				BaseHLC:    evt.BaseHLC,
				OriginNode: evt.OriginNodeID,
			}
			if !conflict.DetectConcurrent(localMeta, incoming) &&
				!(rule.ConflictStrategy == rules.ConflictFieldMerge && localMeta != nil && !localMeta.LastHLC.IsZero()) {
				continue
			}
			seenNeed[mk] = true
			if groups == nil {
				groups = make(map[string]*tblPKGroup, 2)
			}
			gk := evt.TableName + "\x00" + evt.PKColumn
			g := groups[gk]
			if g == nil {
				g = &tblPKGroup{table: evt.TableName, pkCol: evt.PKColumn}
				groups[gk] = g
			}
			g.pks = append(g.pks, evt.PKValue)
		}
		for _, g := range groups {
			if len(g.pks) < 2 {
				continue
			}
			fetched, fErr := rowLookupDB.BatchGetRowsByPK(ctx, g.table, g.pkCol, g.pks)
			if fErr != nil {
				if storage.IsTransientDBError(fErr) {
					return fErr
				}
				// Non-transient error (e.g. missing table): fall through so per-event loop quarantines cleanly.
				continue
			}
			for _, pk := range g.pks {
				mk := g.table + "\x00" + pk
				if row := fetched[pk]; row != nil {
					rowState[mk] = row
					rowLoaded[mk] = true
				} else if meta := metaState[mk]; meta == nil || conflict.IsDeletedRowMeta(meta) {
					rowState[mk] = nil
					rowLoaded[mk] = true
				}
			}
		}
	}

	prepared := make([]preparedBatchItem, 0, len(events))
	var casColTypes map[string]map[string]storage.LogicalType

	makeRelay := func(rule *rules.SyncRule, evt model.SyncEvent) *model.SyncEvent {
		if !e.needsRelayEvent(cfg.Topology, fromNodeID, rule, evt) {
			return nil
		}
		relayed := evt
		relayed.SeqID = 0
		relayed.ReceivedFrom = fromNodeID
		relayed.Hops = append(append([]string(nil), evt.Hops...), e.nodeID)
		// Strip direct-target repair CAS guards before relaying onward so other tree nodes
		// with different pre-repair state are never falsely rejected!
		relayed.ExpectedTargetHash = ""
		relayed.ExpectedAbsent = false
		relayed.ExpectedHashVersion = 0
		return &relayed
	}

	quarantineSingle := func(evt model.SyncEvent, cause error) error {
		if storage.IsTransientDBError(cause) {
			return fmt.Errorf("transient DB error applying %s (%s/%s): %w", evt.EventID, evt.TableName, evt.PKValue, cause)
		}
		dlqPayload := evt
		dlqPayload.ReceivedFrom = fromNodeID
		dlqRec := model.DLQRecord{
			DLQID:      uuid.NewString(),
			EventID:    evt.EventID,
			TableName:  evt.TableName,
			PKValue:    evt.PKValue,
			Payload:    dlqPayload,
			ErrorMsg:   cause.Error(),
			RetryCount: 0,
			Status:     "PENDING",
			CreatedAt:  time.Now(),
		}
		if dlqErr := e.db.SaveDLQ(ctx, dlqRec); dlqErr != nil {
			return fmt.Errorf("persist DLQ record for %s failed: %w", evt.EventID, dlqErr)
		}
		if markErr := e.db.MarkEventApplied(ctx, evt, "DLQ"); markErr != nil {
			return fmt.Errorf("mark DLQ event %s applied failed: %w", evt.EventID, markErr)
		}
		resp.DLQCount++
		return nil
	}

	for _, rawEvt := range events {
		evt := rawEvt
		rule, ok := e.GetRule(evt.TableName)
		if !ok || !rule.Enabled {
			prepared = append(prepared, preparedBatchItem{
				item: storage.BatchApplyItem{
					Event:       evt,
					Action:      "RULE_DISABLED",
					ApplyStatus: "RULE_DISABLED",
				},
			})
			resp.SkippedIdemp++
			continue
		}
		effEvt, allowed, oldRevokeTargets := e.reEvaluateEventUnderActiveRule(ctx, cfg, rule, evt)
		if !allowed {
			prepared = append(prepared, preparedBatchItem{
				item: storage.BatchApplyItem{
					Event:       evt,
					Action:      "SCOPE_FILTERED",
					ApplyStatus: "SCOPE_FILTERED",
				},
			})
			resp.SkippedIdemp++
			continue
		}
		evt = effEvt
		if len(oldRevokeTargets) > 0 && containsString(oldRevokeTargets, e.nodeID) {
			evt = buildCrossVersionScopeRevoke(cfg.Version, e.nodeID, evt, oldRevokeTargets)
			evt.EventID = effEvt.EventID
		}

		// Run pluggable BeforeApply interceptors (field masking, redaction, audit, filtering).
		proceed, intErr := e.runBeforeApply(ctx, &evt)
		if intErr != nil {
			if err := quarantineSingle(evt, intErr); err != nil {
				return err
			}
			continue
		}
		if !proceed {
			prepared = append(prepared, preparedBatchItem{
				item: storage.BatchApplyItem{
					Event:       evt,
					Action:      "INTERCEPTED",
					ApplyStatus: "INTERCEPTED",
				},
			})
			resp.SkippedIdemp++
			continue
		}

		shouldApplyHere := rules.NodeInEventScope(cfg.Topology, rule, e.nodeID, evt.Op, evt.OwnerNodeID, evt.OriginNodeID, evt.TargetNodes)
		relayEvt := makeRelay(rule, evt)

		if evt.OriginNodeID == e.nodeID {
			// Origin-side repair relay seed: skip business DML so excluded columns stay untouched,
			// record ORIGIN idempotency, and atomically enqueue relayEvt for other branches in targetScope.
			prepared = append(prepared, preparedBatchItem{
				item: storage.BatchApplyItem{
					Event:       evt,
					Action:      "ORIGIN",
					ApplyStatus: "ORIGIN",
					RelayEvent:  relayEvt,
				},
			})
			continue
		}

		if !shouldApplyHere {
			prepared = append(prepared, preparedBatchItem{
				item: storage.BatchApplyItem{
					Event:       evt,
					Action:      "RELAY_ONLY",
					ApplyStatus: "RELAY_ONLY",
					RelayEvent:  relayEvt,
				},
			})
			continue
		}

		// Schema evolution filtering (uses TTL schema cache + 1x live refresh on mismatch)
		preparedAfter := evt.AfterData
		if evt.Op != model.OpDelete && evt.Op != model.OpRevokeDelete && preparedAfter != nil {
			var err error
			preparedAfter, err = e.filterTargetSchema(ctx, rule, evt.TableName, preparedAfter)
			if err != nil {
				if qErr := quarantineSingle(evt, err); qErr != nil {
					return qErr
				}
				continue
			}
		}

		metaKey := evt.TableName + "\x00" + evt.PKValue
		localMeta := metaState[metaKey]
		if !canApplyScopeRevoke(evt, localMeta) {
			prepared = append(prepared, preparedBatchItem{
				item: storage.BatchApplyItem{
					Event:       evt,
					Action:      "SCOPE_FILTERED",
					ApplyStatus: "SCOPE_FILTERED",
					RelayEvent:  relayEvt,
				},
			})
			resp.SkippedIdemp++
			continue
		}

		// REPAIR_UPSERT & REVOKE_DELETE bypass manual conflict queues for deterministic convergence,
		// while enforcing optional CAS guards (protecting concurrent direct business writes after compare)
		// AND HLC monotonicity so a stale delayed REVOKE_DELETE never deletes a newer write!
		if evt.Op == model.OpRepairUpsert || evt.Op == model.OpRevokeDelete {
			var checkTarget func(map[string]any) bool
			if hasRepairCondition(evt) {
				var liveRow map[string]any
				if rowLoaded[metaKey] {
					liveRow = rowState[metaKey]
				} else {
					var rErr error
					liveRow, rErr = e.db.GetRowByPK(ctx, evt.TableName, rule.PrimaryKey, evt.PKValue)
					if rErr != nil {
						if qErr := quarantineSingle(evt, rErr); qErr != nil {
							return qErr
						}
						continue
					}
					rowState[metaKey] = liveRow
					rowLoaded[metaKey] = true
				}
				if evt.ExpectedHashVersion >= reconcile.HashVersion2 {
					if casColTypes == nil {
						casColTypes = make(map[string]map[string]storage.LogicalType)
					}
					if _, cached := casColTypes[evt.TableName]; !cached {
						casColTypes[evt.TableName] = reconcile.ColumnTypeMap(ctx, e.db, evt.TableName)
					}
				}
				columnTypes := casColTypes[evt.TableName]
				checkTarget = func(row map[string]any) bool {
					return checkRepairCASCondition(rule, evt, row, columnTypes)
				}
				if !checkTarget(liveRow) {
					// Concurrent business modification/insertion detected since compare: preserve live row,
					// do NOT record in _sync_applied_events, and do NOT relay stale repair!
					resp.ConcurrentSkipped++
					continue
				}
			}
			if checkTarget != nil && localMeta != nil && hlc.Compare(evt.HLC, localMeta.LastHLC) < 0 {
				// Capture at the target can assign an HLC after the repair plan was created.
				// The condition will still be checked against the live row in the write transaction.
				e.Clock().Update(localMeta.LastHLC)
				evt.HLC = e.Clock().Now()
				if relayEvt != nil {
					relayEvt.HLC = evt.HLC
				}
			}
			if localMeta != nil && !localMeta.LastHLC.IsZero() && !evt.HLC.IsZero() && hlc.Compare(evt.HLC, localMeta.LastHLC) < 0 {
				prepared = append(prepared, preparedBatchItem{
					item: storage.BatchApplyItem{
						Event:       evt,
						Action:      string(conflict.ActionKeepLocal),
						ApplyStatus: string(conflict.ActionKeepLocal),
						NewMeta:     localMeta,
						RelayEvent:  relayEvt,
					},
				})
				continue
			}
			var stamps map[string]conflict.ColStamp
			if rule.ConflictStrategy == rules.ConflictFieldMerge {
				stamps = buildColStamps(preparedAfter, evt.HLC, evt.OriginNodeID, evt.OriginLevel)
			}
			if evt.Op == model.OpRevokeDelete {
				if stamps == nil {
					stamps = make(map[string]conflict.ColStamp, 1)
				}
				stamps[conflict.DeletedMetaSentinel] = conflict.ColStamp{HLC: evt.HLC, OriginNode: evt.OriginNodeID, OriginLevel: evt.OriginLevel}
			}
			newMeta := &conflict.RowMeta{
				TableName:       evt.TableName,
				PKValue:         evt.PKValue,
				LastHLC:         evt.HLC,
				LastOriginNode:  evt.OriginNodeID,
				LastOriginLevel: evt.OriginLevel,
				LastEventID:     evt.EventID,
				ColStamps:       stamps,
				OwnerNodeID:     e.resolveAppliedOwner(rule, cfg.Topology, evt, localMeta, conflict.ActionApplyRemote, evt.OriginNodeID),
			}
			metaState[metaKey] = newMeta
			if evt.Op == model.OpRevokeDelete {
				rowState[metaKey] = nil
				rowLoaded[metaKey] = true
			} else {
				rowState[metaKey] = preparedAfter
				rowLoaded[metaKey] = true
			}
			prepared = append(prepared, preparedBatchItem{
				item: storage.BatchApplyItem{
					Event:       evt,
					Action:      string(conflict.ActionApplyRemote),
					ApplyStatus: string(conflict.ActionApplyRemote),
					FinalData:   preparedAfter,
					NewMeta:     newMeta,
					RelayEvent:  relayEvt,
					CheckTarget: checkTarget,
				},
				closePendingRepair: true,
			})
			continue
		}

		incoming := conflict.IncomingEvent{
			EventID:     evt.EventID,
			Op:          evt.Op,
			HLC:         evt.HLC,
			BaseHLC:     evt.BaseHLC,
			OriginNode:  evt.OriginNodeID,
			OriginLevel: evt.OriginLevel,
			AfterData:   preparedAfter,
			ChangedCols: evt.ChangedCols,
		}

		// Lazy GetRowByPK:
		// - For row-level strategies (HLC_LWW / HIGHER_LEVEL / LOWER_LEVEL / MANUAL): only load on concurrent conflict (0 reads on fast path!)
		// - For FIELD_MERGE on an existing row: always load local row so per-column CRDT merge never reverts untouched columns!
		needLocalRow := conflict.DetectConcurrent(localMeta, incoming) ||
			(rule.ConflictStrategy == rules.ConflictFieldMerge && localMeta != nil && !localMeta.LastHLC.IsZero() &&
				evt.Op != model.OpDelete && evt.Op != model.OpRevokeDelete)
		var localRow map[string]any
		if needLocalRow {
			if rowLoaded[metaKey] {
				localRow = rowState[metaKey]
			} else {
				var rErr error
				localRow, rErr = e.db.GetRowByPK(ctx, evt.TableName, evt.PKColumn, evt.PKValue)
				if rErr != nil {
					if storage.IsTransientDBError(rErr) {
						return rErr
					}
					if qErr := quarantineSingle(evt, fmt.Errorf("read local row %s/%s: %w", evt.TableName, evt.PKValue, rErr)); qErr != nil {
						return qErr
					}
					continue
				}
				rowState[metaKey] = localRow
				rowLoaded[metaKey] = true
			}
		}

		resolver := conflict.Get(rule.ConflictStrategy)
		res := resolver.Resolve(localRow, localMeta, incoming)

		if res.Action == conflict.ActionQueueManual {
			// Flush preceding healthy batch items first so ordering stays clean, then persist conflict + mark applied+relay.
			if len(prepared) > 0 {
				quarantinedKeys := make(map[string]bool)
				if err := e.commitPreparedWithBinarySplit(ctx, batchDB, cfg, fromNodeID, prepared, resp, quarantinedKeys, post); err != nil {
					return err
				}
				prepared = prepared[:0]
			}
			localHLC := ""
			localNode := e.nodeID
			if localMeta != nil {
				localHLC = localMeta.LastHLC.String()
				localNode = localMeta.LastOriginNode
			}
			rec := model.ConflictRecord{
				ConflictID:  e.manualConflictID(evt.EventID),
				EventID:     evt.EventID,
				TableName:   evt.TableName,
				PKColumn:    evt.PKColumn,
				PKValue:     evt.PKValue,
				RemoteOp:    evt.Op,
				OwnerNodeID: evt.OwnerNodeID,
				Strategy:    rule.ConflictStrategy,
				Status:      "PENDING",
				LocalData:   localRow,
				RemoteData:  preparedAfter,
				LocalHLC:    localHLC,
				RemoteHLC:   evt.HLC.String(),
				LocalNode:   localNode,
				RemoteNode:  evt.OriginNodeID,
				RemoteLevel: evt.OriginLevel,
				Summary:     res.Summary,
				CreatedAt:   time.Now(),
			}
			manualItem := []preparedBatchItem{{
				item: storage.BatchApplyItem{
					Event:           evt,
					PendingConflict: &rec,
					RelayEvent:      relayEvt,
				},
			}}
			if err := e.commitPreparedWithBinarySplit(ctx, batchDB, cfg, fromNodeID, manualItem, resp, nil, post); err != nil {
				return err
			}
			continue
		}

		newMeta := &conflict.RowMeta{
			TableName:       evt.TableName,
			PKValue:         evt.PKValue,
			LastHLC:         res.WinnerHLC,
			LastOriginNode:  res.WinnerOrigin,
			LastOriginLevel: res.WinnerLevel,
			LastEventID:     evt.EventID,
			ColStamps:       res.UpdatedColStamps,
			OwnerNodeID:     e.resolveAppliedOwner(rule, cfg.Topology, evt, localMeta, res.Action, res.WinnerOrigin),
		}
		metaState[metaKey] = newMeta
		if res.Action == conflict.ActionApplyRemote || res.Action == conflict.ActionApplyMerged {
			if evt.Op == model.OpDelete || evt.Op == model.OpRevokeDelete {
				rowState[metaKey] = nil
				rowLoaded[metaKey] = true
			} else {
				rowState[metaKey] = res.FinalData
				rowLoaded[metaKey] = true
			}
		}

		var autoRec *model.ConflictRecord
		if res.ConflictDetected {
			localHLC := ""
			localNode := e.nodeID
			if localMeta != nil {
				localHLC = localMeta.LastHLC.String()
				localNode = localMeta.LastOriginNode
			}
			now := time.Now()
			autoRec = &model.ConflictRecord{
				ConflictID:  uuid.NewString(),
				EventID:     evt.EventID,
				TableName:   evt.TableName,
				PKColumn:    evt.PKColumn,
				PKValue:     evt.PKValue,
				OwnerNodeID: evt.OwnerNodeID,
				Strategy:    rule.ConflictStrategy,
				Status:      "AUTO_RESOLVED",
				LocalData:   localRow,
				RemoteData:  preparedAfter,
				MergedData:  res.FinalData,
				LocalHLC:    localHLC,
				RemoteHLC:   evt.HLC.String(),
				LocalNode:   localNode,
				RemoteNode:  evt.OriginNodeID,
				RemoteLevel: evt.OriginLevel,
				Resolution:  string(res.Action),
				Summary:     res.Summary,
				CreatedAt:   now,
				ResolvedAt:  &now,
			}
		}

		prepared = append(prepared, preparedBatchItem{
			item: storage.BatchApplyItem{
				Event:       evt,
				Action:      string(res.Action),
				ApplyStatus: string(res.Action),
				FinalData:   res.FinalData,
				NewMeta:     newMeta,
				RelayEvent:  relayEvt,
			},
			autoConflict: autoRec,
		})
	}

	if len(prepared) > 0 {
		quarantinedKeys := make(map[string]bool)
		if err := e.commitPreparedWithBinarySplit(ctx, batchDB, cfg, fromNodeID, prepared, resp, quarantinedKeys, post); err != nil {
			return err
		}
	}
	return nil
}

func (e *NodeEngine) filterTargetSchema(ctx context.Context, rule *rules.SyncRule, tableName string, data map[string]any) (map[string]any, error) {
	targetCols, err := e.getTableColumnsCached(ctx, tableName, false)
	if err != nil {
		return nil, fmt.Errorf("inspect target table %s: %w", tableName, err)
	}
	if len(targetCols) == 0 {
		targetCols, err = e.getTableColumnsCached(ctx, tableName, true)
		if err != nil {
			return nil, fmt.Errorf("inspect target table %s: %w", tableName, err)
		}
		if len(targetCols) == 0 {
			return nil, fmt.Errorf("target table %s does not exist on node %s", tableName, e.nodeID)
		}
	}
	filtered, dropped, err := storage.FilterColumnsForTargetWithDropped(data, targetCols, rule.SchemaMismatchPolicy)
	if err != nil || e.hasUncheckedExtraColumn(tableName, data, filtered) {
		if freshCols, fErr := e.getTableColumnsCached(ctx, tableName, true); fErr == nil && len(freshCols) > 0 {
			filtered, dropped, err = storage.FilterColumnsForTargetWithDropped(data, freshCols, rule.SchemaMismatchPolicy)
			if err == nil {
				e.recordCheckedMissingColumns(tableName, data, filtered)
			}
		}
		if err != nil {
			return nil, err
		}
	}
	if len(dropped) > 0 && rule.SchemaMismatchPolicy != rules.SchemaSendToDLQ {
		e.recordExtraColsDropped(tableName, dropped)
	}
	return filtered, nil
}

// commitPreparedWithBinarySplit commits a slice of preparedBatchItems in ONE atomic Batch-TX.
// On a deterministic DB error (constraint violation, bad type, etc.), it recursively binary-splits
// the slice in O(log N) steps so every healthy row still commits in bulk while isolating only the poison row(s) into DLQ!
// If a poison item is quarantined for a (table, pk) key, any subsequent precomputed item for that SAME key is
// re-evaluated fresh against live DB state so rolled-back poison state can NEVER leak into later commits.
// Transient DB/network errors abort immediately without splitting or DLQ so sender retries cleanly.
func (e *NodeEngine) commitPreparedWithBinarySplit(ctx context.Context, batchDB storage.BatchCapableAdapter, cfg *model.ClusterConfig, fromNodeID string, items []preparedBatchItem, resp *model.PushResponse, quarantinedKeys map[string]bool, post *postCommitActions) error {
	if len(items) == 0 {
		return nil
	}

	// Poison-pill state leakage guard: if an earlier half of a binary split quarantined a poison item on (table, pk),
	// any later precomputed item targeting that same key holds stale metaState/rowState computed as if the poison committed!
	// Re-evaluate affected items individually against LIVE DB state (caller already holds applyKeyLocks).
	if len(quarantinedKeys) > 0 {
		hasAffected := false
		for i := range items {
			key := items[i].item.Event.TableName + "\x00" + items[i].item.Event.PKValue
			if quarantinedKeys[key] {
				hasAffected = true
				break
			}
		}
		if hasAffected {
			for i := range items {
				key := items[i].item.Event.TableName + "\x00" + items[i].item.Event.PKValue
				if quarantinedKeys[key] {
					if err := e.applyShardLocked(ctx, batchDB, cfg, fromNodeID, []model.SyncEvent{items[i].item.Event}, resp, post); err != nil {
						return err
					}
				} else {
					if err := e.commitPreparedWithBinarySplit(ctx, batchDB, cfg, fromNodeID, items[i:i+1], resp, quarantinedKeys, post); err != nil {
						return err
					}
				}
			}
			return nil
		}
	}

	rawItems := make([]storage.BatchApplyItem, len(items))
	hasRelay := false
	for i := range items {
		rawItems[i] = items[i].item
		if items[i].item.RelayEvent != nil {
			hasRelay = true
		}
	}

	var (
		bRes storage.BatchApplyResult
		err  error
	)
	if hasRelay {
		err = e.withOutboxWrite(func() error {
			var aErr error
			bRes, aErr = batchDB.ApplyRemoteBatchTx(ctx, rawItems)
			if aErr != nil {
				return aErr
			}
			for i := range items {
				if re := items[i].item.RelayEvent; re != nil && re.SeqID > 0 {
					e.outboxRing.Push(*re)
				}
			}
			return nil
		})
	} else {
		bRes, err = batchDB.ApplyRemoteBatchTx(ctx, rawItems)
	}
	if err == nil {
		resp.ConcurrentSkipped += bRes.ConcurrentSkipped
		if bRes.ConcurrentSkipped > 0 {
			return nil
		}
		resp.Applied += bRes.Applied
		resp.SkippedIdemp += bRes.SkippedIdemp
		resp.Relayed += bRes.Relayed
		resp.ConflictsQueued += bRes.ConflictsQueued
		if bRes.ConflictsQueued > 0 {
			e.pendingConflicts.Store(-1)
		}
		if bRes.Applied > 0 {
			kept := 0
			for i := range items {
				if items[i].item.Action == string(conflict.ActionKeepLocal) {
					kept++
				}
			}
			if kept > bRes.Applied {
				kept = bRes.Applied
			}
			resp.KeptLocal += kept
		}
		if added := len(items) - bRes.SkippedIdemp; added > 0 {
			e.appliedCountDelta.Add(int64(added))
		}

		// Record post-commit side effects so applyShard executes them AFTER releasing applyKeyLocks!
		for i := range items {
			tbl := items[i].item.Event.TableName
			if e.isLookupTable(tbl) {
				if post != nil {
					post.invalidatedLookups = append(post.invalidatedLookups, lookupRowInvalidation{
						tableName: tbl,
						pkValue:   items[i].item.Event.PKValue,
						beforeRow: items[i].item.Event.BeforeData,
						afterRow:  items[i].item.FinalData,
					})
				} else {
					e.InvalidateOwnerLookupRow(tbl, items[i].item.Event.PKValue, items[i].item.Event.BeforeData, items[i].item.FinalData)
				}
			}
			if items[i].item.RelayEvent != nil {
				if post != nil {
					post.relays = append(post.relays, *items[i].item.RelayEvent)
				} else {
					e.fireOutboxHook(*items[i].item.RelayEvent)
				}
			}
			if items[i].autoConflict != nil && bRes.Applied > 0 {
				resp.ConflictsAuto++
				if post != nil {
					post.autoConflicts = append(post.autoConflicts, *items[i].autoConflict)
				} else {
					_ = e.db.SaveConflict(ctx, *items[i].autoConflict)
				}
			}
			if items[i].closePendingRepair && bRes.Applied > 0 {
				if post != nil {
					post.pendingRepairs = append(post.pendingRepairs, pendingRepairClose{
						tableName:    items[i].item.Event.TableName,
						pkValue:      items[i].item.Event.PKValue,
						originNodeID: items[i].item.Event.OriginNodeID,
						finalData:    items[i].item.FinalData,
					})
				}
			}
		}
		return nil
	}

	// CRITICAL ZERO-LOSS GUARD: transient DB/network errors MUST abort & trigger upstream retry (never DLQ!)
	if errors.Is(err, storage.ErrLeaseFenced) || errors.Is(err, storage.ErrSyncStateCommit) {
		return err
	}
	if storage.IsTransientDBError(err) {
		return fmt.Errorf("transient DB error committing batch of %d events: %w", len(items), err)
	}

	// Deterministic error on batch > 1: binary-split in O(log N) to preserve bulk speed for healthy rows!
	if len(items) > 1 {
		mid := len(items) / 2
		if err := e.commitPreparedWithBinarySplit(ctx, batchDB, cfg, fromNodeID, items[:mid], resp, quarantinedKeys, post); err != nil {
			return err
		}
		return e.commitPreparedWithBinarySplit(ctx, batchDB, cfg, fromNodeID, items[mid:], resp, quarantinedKeys, post)
	}

	// Single poison item -> persist into DLQ BEFORE marking applied (strictly propagate any DLQ persistence error!)
	evt := items[0].item.Event
	dlqPayload := evt
	dlqPayload.ReceivedFrom = fromNodeID
	dlqRec := model.DLQRecord{
		DLQID:      uuid.NewString(),
		EventID:    evt.EventID,
		TableName:  evt.TableName,
		PKValue:    evt.PKValue,
		Payload:    dlqPayload,
		ErrorMsg:   err.Error(),
		RetryCount: 0,
		Status:     "PENDING",
		CreatedAt:  time.Now(),
	}
	if dlqErr := e.db.SaveDLQ(ctx, dlqRec); dlqErr != nil {
		return fmt.Errorf("persist DLQ record for %s failed: %w", evt.EventID, dlqErr)
	}
	if markErr := e.db.MarkEventApplied(ctx, evt, "DLQ"); markErr != nil {
		return fmt.Errorf("mark DLQ event %s applied failed: %w", evt.EventID, markErr)
	}
	if quarantinedKeys != nil {
		quarantinedKeys[evt.TableName+"\x00"+evt.PKValue] = true
	}
	resp.DLQCount++
	return nil
}

// applySnapshotPageBatch commits an entire bootstrap snapshot page in 1 atomic Batch-TX.
func (e *NodeEngine) applySnapshotPageBatch(ctx context.Context, batchDB storage.BatchCapableAdapter, rule *rules.SyncRule, page *model.SnapshotPage, originNodeID string, originLevel int, snapTS hlc.Timestamp) (int, error) {
	targetCols, err := e.getTableColumnsCached(ctx, page.TableName, false)
	if err != nil {
		return 0, err
	}
	if len(targetCols) == 0 {
		targetCols, err = e.getTableColumnsCached(ctx, page.TableName, true)
		if err != nil {
			return 0, err
		}
	}
	if len(targetCols) == 0 {
		return 0, fmt.Errorf("snapshot target table %q does not exist or has no columns", page.TableName)
	}
	pks := make([]string, 0, len(page.Rows))
	lockKeys := make([]string, 0, len(page.Rows))
	for _, row := range page.Rows {
		pkVal := reconcile.ExtractPKValue(row, page.PKColumn)
		pks = append(pks, pkVal)
		lockKeys = append(lockKeys, page.TableName+"\x00"+pkVal)
	}
	unlock := e.lockApplyKeys(lockKeys)
	defer unlock()

	existingMetas, err := batchDB.BatchGetRowMeta(ctx, page.TableName, pks)
	if err != nil {
		return 0, err
	}

	var fallbackOwners map[string]string
	if rule.ScopeType == rules.ScopeSubtreeRouted {
		missingRows := make([]map[string]any, 0)
		missingPKs := make([]string, 0)
		for i, row := range page.Rows {
			pkVal := pks[i]
			if page.RowOwners != nil && page.RowOwners[pkVal] != "" {
				continue
			}
			missingRows = append(missingRows, row)
			missingPKs = append(missingPKs, pkVal)
		}
		if len(missingRows) > 0 {
			fallbackOwners = e.BatchResolveRowOwners(ctx, rule, missingRows, missingPKs)
		}
	}

	if !snapTS.IsZero() {
		e.Clock().Update(snapTS)
	}
	items := make([]storage.BatchApplyItem, 0, len(page.Rows))
	for i, row := range page.Rows {
		pkVal := pks[i]
		if existingMeta := existingMetas[pkVal]; existingMeta != nil && !existingMeta.LastHLC.IsZero() {
			continue
		}
		// Use filterTargetSchema so newly added target columns within the 30s schemaCacheTTL trigger
		// an automatic single refresh instead of being silently dropped or falsely failing SchemaSendToDLQ!
		filtered, fErr := e.filterTargetSchema(ctx, rule, page.TableName, row)
		if fErr != nil {
			return 0, fmt.Errorf("snapshot schema mismatch on %s pk=%s: %w", page.TableName, pkVal, fErr)
		}
		rowOwner := ""
		if page.RowOwners != nil {
			rowOwner = page.RowOwners[pkVal]
		}
		if rowOwner == "" && fallbackOwners != nil {
			rowOwner = fallbackOwners[pkVal]
		}
		version := snapshotRowVersion(page, pkVal, originNodeID, originLevel, snapTS)
		evt := model.SyncEvent{
			EventID:        snapshotEventID(page, pkVal),
			TableName:      page.TableName,
			Op:             model.OpRepairUpsert,
			PKColumn:       page.PKColumn,
			PKValue:        pkVal,
			OwnerNodeID:    rowOwner,
			OriginNodeID:   originNodeID,
			OriginLevel:    originLevel,
			HLC:            version.HLC,
			AfterData:      filtered,
			ExpectedAbsent: true,
			CreatedAt:      time.Now(),
		}
		meta := &conflict.RowMeta{
			TableName:       page.TableName,
			PKValue:         pkVal,
			LastHLC:         version.HLC,
			LastOriginNode:  version.OriginNode,
			LastOriginLevel: version.OriginLevel,
			LastEventID:     evt.EventID,
			ColStamps:       snapshotColumnStamps(rule, filtered, version),
			OwnerNodeID:     rowOwner,
		}
		items = append(items, storage.BatchApplyItem{
			Event:       evt,
			Action:      string(conflict.ActionApplyRemote),
			ApplyStatus: string(conflict.ActionApplyRemote),
			FinalData:   filtered,
			NewMeta:     meta,
			CheckTarget: storage.RowAbsent,
		})
	}
	if len(items) == 0 {
		return 0, nil
	}
	apply := batchDB.ApplyRemoteBatchTx
	if snapshotDB, ok := batchDB.(storage.SnapshotBatchAdapter); ok {
		apply = snapshotDB.ApplyInsertOnlySnapshotTx
	}
	bRes, err := apply(ctx, items)
	if err != nil {
		return 0, err
	}
	if bRes.Applied > 0 {
		e.appliedCountDelta.Add(int64(bRes.Applied))
		if e.isLookupTable(page.TableName) {
			e.ClearOwnerLookupCache(page.TableName)
		}
	}
	return bRes.Applied, nil
}
