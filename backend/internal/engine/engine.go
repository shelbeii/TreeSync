package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/cdc"
	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/reconcile"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

// NodeEngine is the self-contained TreeSync replication engine running on a single server node.
type NodeEngine struct {
	nodeID  string
	db      storage.DBAdapter
	clock   *hlc.Clock
	capture cdc.CapturePlugin

	cfgMu       sync.RWMutex
	cfg         *model.ClusterConfig
	ruleByTable map[string]*rules.SyncRule

	// Event hook invoked whenever new outbox events are produced (for low-latency reverse WS push!)
	onOutboxHook func(evt model.SyncEvent)

	// Runtime metrics
	lastSyncUnix  atomic.Int64
	totalLatency  atomic.Int64
	latencyCount  atomic.Int64
	failoverFlag  atomic.Bool
	failoverViaMu sync.RWMutex
	failoverVia   string
}

// ResolveStartupConfig loads any persisted cluster_config from db and returns it
// if its version is strictly higher than fallbackCfg.Version and it still contains nodeID.
// The local node's DB.DSN and DB.Driver from fallbackCfg are always preserved.
func ResolveStartupConfig(ctx context.Context, nodeID string, db storage.DBAdapter, fallbackCfg *model.ClusterConfig) (*model.ClusterConfig, bool) {
	if db == nil || fallbackCfg == nil || fallbackCfg.Topology == nil {
		return fallbackCfg, false
	}
	if err := db.InitSystemTables(ctx); err != nil {
		return fallbackCfg, false
	}
	savedVer, payload, found, err := db.LoadConfig(ctx, "cluster_config")
	if err != nil || !found || savedVer <= fallbackCfg.Version || len(payload) == 0 {
		return fallbackCfg, false
	}
	var persisted model.ClusterConfig
	if err := json.Unmarshal(payload, &persisted); err != nil || persisted.Topology == nil {
		return fallbackCfg, false
	}
	if err := persisted.Topology.Recompute(); err != nil {
		return fallbackCfg, false
	}
	persistedMe, ok := persisted.Topology.Get(nodeID)
	if !ok {
		return fallbackCfg, false
	}
	if yamlMe, ok := fallbackCfg.Topology.Get(nodeID); ok {
		persistedMe.DB.DSN = yamlMe.DB.DSN
		if persistedMe.DB.Driver == "" {
			persistedMe.DB.Driver = yamlMe.DB.Driver
		}
	}
	return &persisted, true
}

// NewNodeEngine initializes a TreeSync NodeEngine bound to a local DBAdapter.
func NewNodeEngine(ctx context.Context, nodeID string, db storage.DBAdapter, captureMode topology.CaptureMode, cfg *model.ClusterConfig) (*NodeEngine, error) {
	if err := db.InitSystemTables(ctx); err != nil {
		return nil, fmt.Errorf("init system tables on %s: %w", nodeID, err)
	}
	eng := &NodeEngine{
		nodeID:      nodeID,
		db:          db,
		clock:       hlc.NewClock(nodeID),
		capture:     cdc.Create(captureMode),
		ruleByTable: make(map[string]*rules.SyncRule),
	}
	if cfg != nil {
		if err := eng.HotReloadConfig(ctx, cfg); err != nil {
			return nil, err
		}
	}
	return eng, nil
}

func (e *NodeEngine) NodeID() string         { return e.nodeID }
func (e *NodeEngine) DB() storage.DBAdapter  { return e.db }
func (e *NodeEngine) Clock() *hlc.Clock      { return e.clock }
func (e *NodeEngine) SetClock(c *hlc.Clock)  { e.clock = c }

// SetOnOutboxHook registers a callback fired whenever an event is appended to local outbox.
func (e *NodeEngine) SetOnOutboxHook(fn func(evt model.SyncEvent)) {
	e.cfgMu.Lock()
	defer e.cfgMu.Unlock()
	e.onOutboxHook = fn
}

// SetFailoverState marks whether this node is currently being synced via direct failover bypass.
func (e *NodeEngine) SetFailoverState(active bool, via string) {
	e.failoverFlag.Store(active)
	e.failoverViaMu.Lock()
	e.failoverVia = via
	e.failoverViaMu.Unlock()
}

// Config returns a safe read-only pointer to the current cluster config.
func (e *NodeEngine) Config() *model.ClusterConfig {
	e.cfgMu.RLock()
	defer e.cfgMu.RUnlock()
	return e.cfg
}

// GetRule returns the active SyncRule for a table.
func (e *NodeEngine) GetRule(tableName string) (*rules.SyncRule, bool) {
	e.cfgMu.RLock()
	defer e.cfgMu.RUnlock()
	r, ok := e.ruleByTable[tableName]
	return r, ok
}

// NodeLevel returns this node's depth level in the current topology.
func (e *NodeEngine) NodeLevel() int {
	cfg := e.Config()
	if cfg == nil || cfg.Topology == nil {
		return 0
	}
	if n, ok := cfg.Topology.Get(e.nodeID); ok {
		return n.Level
	}
	return 0
}

// HotReloadConfig atomically replaces topology and sync rules, persists them, and reconfigures CDC triggers without downtime.
func (e *NodeEngine) HotReloadConfig(ctx context.Context, newCfg *model.ClusterConfig) error {
	if newCfg == nil || newCfg.Topology == nil {
		return errors.New("config and topology cannot be nil")
	}
	if err := newCfg.Topology.Recompute(); err != nil {
		return fmt.Errorf("invalid topology: %w", err)
	}

	ruleMap := make(map[string]*rules.SyncRule, len(newCfg.Rules))
	normalizedRules := make([]*rules.SyncRule, 0, len(newCfg.Rules))
	for _, r := range newCfg.Rules {
		cp := *r
		cp.Normalize()
		ruleMap[cp.TableName] = &cp
		normalizedRules = append(normalizedRules, &cp)
	}

	cfgCopy := &model.ClusterConfig{
		Version:  newCfg.Version,
		Topology: newCfg.Topology.Clone(),
		Rules:    normalizedRules,
	}

	// Preserve this node's local DB DSN/driver in memory (remote config pushes intentionally omit DSN)
	e.cfgMu.RLock()
	var prevLocalDB topology.DBConfig
	if e.cfg != nil && e.cfg.Topology != nil {
		if prevMe, ok := e.cfg.Topology.Get(e.nodeID); ok {
			prevLocalDB = prevMe.DB
		}
	}
	e.cfgMu.RUnlock()
	if curMe, ok := cfgCopy.Topology.Get(e.nodeID); ok {
		if curMe.DB.DSN == "" && prevLocalDB.DSN != "" {
			curMe.DB.DSN = prevLocalDB.DSN
		}
		if curMe.DB.Driver == "" && prevLocalDB.Driver != "" {
			curMe.DB.Driver = prevLocalDB.Driver
		}
	}

	if err := e.capture.Configure(ctx, e.db, normalizedRules); err != nil {
		return fmt.Errorf("reconfigure capture plugin on %s: %w", e.nodeID, err)
	}

	if raw, err := json.Marshal(cfgCopy); err == nil {
		_ = e.db.SaveConfig(ctx, "cluster_config", cfgCopy.Version, raw)
	}

	e.cfgMu.Lock()
	e.cfg = cfgCopy
	e.ruleByTable = ruleMap
	e.cfgMu.Unlock()
	return nil
}

// CaptureLocalChanges polls local raw CDC records, enriches them with HLC, diffed columns,
// routing metadata, ownership-migration / filter-exit revocations, and appends them to _sync_outbox.
func (e *NodeEngine) CaptureLocalChanges(ctx context.Context, limit int) (int, error) {
	rawChanges, err := e.capture.Poll(ctx, e.db, limit)
	if err != nil {
		return 0, err
	}
	if len(rawChanges) == 0 {
		return 0, nil
	}

	cfg := e.Config()
	if cfg == nil || cfg.Topology == nil {
		return 0, nil
	}
	myLevel := e.NodeLevel()

	var maxRawID int64
	emitted := 0

	for _, rc := range rawChanges {
		if rc.RawID > maxRawID {
			maxRawID = rc.RawID
		}
		rule, ok := e.GetRule(rc.TableName)
		if !ok || !rule.Enabled {
			continue
		}

		meta, _ := e.db.GetRowMeta(ctx, rc.TableName, rc.PKValue)
		var baseHLC hlc.Timestamp
		if meta != nil {
			baseHLC = meta.LastHLC
		}

		beforeMatched := rc.BeforeData != nil && rule.MatchesRow(rc.BeforeData)
		afterMatched := rc.AfterData != nil && rule.MatchesRow(rc.AfterData)
		oldOwner := rule.ResolveOwnerNode(rc.BeforeData)
		newOwner := rule.ResolveOwnerNode(rc.AfterData)

		ts := e.clock.Now()

		// Case 1: DELETE
		if rc.Op == model.OpDelete {
			if !beforeMatched {
				continue
			}
			evt := model.SyncEvent{
				EventID:       uuid.NewString(),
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
			if err := e.emitLocalEvent(ctx, &evt, meta, nil); err != nil {
				return emitted, err
			}
			emitted++
			continue
		}

		// Case 2: UPDATE that caused a previously synced row to EXIT the row filter -> send REVOKE_DELETE!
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
					EventID:       uuid.NewString(),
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
				if err := e.emitLocalEvent(ctx, &evt, meta, nil); err != nil {
					return emitted, err
				}
				emitted++
			}
			continue
		}

		// Row does not match rule filters -> skip syncing
		if !afterMatched {
			continue
		}

		projBefore := rule.ProjectColumns(rc.BeforeData)
		projAfter := rule.ProjectColumns(rc.AfterData)
		changedCols := diffColumns(projBefore, projAfter)

		// If UPDATE only touched excluded columns (and didn't newly enter filter), skip no-op sync
		if rc.Op == model.OpUpdate && beforeMatched && len(changedCols) == 0 {
			continue
		}

		// Case 3: Ownership migration (owner_column changed between nodes!)
		if rc.Op == model.OpUpdate && rule.ScopeType == rules.ScopeSubtreeRouted && oldOwner != "" && newOwner != "" && oldOwner != newOwner {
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
					EventID:        uuid.NewString(),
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
				if _, err := e.db.AppendOutbox(ctx, &revokeEvt); err != nil {
					return emitted, err
				}
				e.fireOutboxHook(revokeEvt)
				emitted++
				ts = e.clock.Now()
			}
		}

		// Standard INSERT or UPDATE event
		op := rc.Op
		if rc.Op == model.OpUpdate && !beforeMatched {
			// Row freshly entered the filter predicate -> send as INSERT/UPSERT with all columns
			op = model.OpInsert
			changedCols = allKeys(projAfter)
		}

		evt := model.SyncEvent{
			EventID:        uuid.NewString(),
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
		if err := e.emitLocalEvent(ctx, &evt, meta, projAfter); err != nil {
			return emitted, err
		}
		emitted++
	}

	if maxRawID > 0 {
		if err := e.capture.Ack(ctx, e.db, maxRawID); err != nil {
			return emitted, err
		}
	}
	return emitted, nil
}

func (e *NodeEngine) emitLocalEvent(ctx context.Context, evt *model.SyncEvent, prevMeta *conflict.RowMeta, afterData map[string]any) error {
	stamps := make(map[string]conflict.ColStamp)
	if prevMeta != nil {
		for k, v := range prevMeta.ColStamps {
			stamps[k] = v
		}
	}
	if afterData != nil {
		if len(evt.ChangedCols) > 0 {
			for _, col := range evt.ChangedCols {
				stamps[col] = conflict.ColStamp{HLC: evt.HLC, OriginNode: e.nodeID, OriginLevel: evt.OriginLevel}
			}
			for col := range afterData {
				if _, exists := stamps[col]; !exists {
					stamps[col] = conflict.ColStamp{HLC: evt.HLC, OriginNode: e.nodeID, OriginLevel: evt.OriginLevel}
				}
			}
		} else {
			for col := range afterData {
				stamps[col] = conflict.ColStamp{HLC: evt.HLC, OriginNode: e.nodeID, OriginLevel: evt.OriginLevel}
			}
		}
	}
	newMeta := &conflict.RowMeta{
		TableName:       evt.TableName,
		PKValue:         evt.PKValue,
		LastHLC:         evt.HLC,
		LastOriginNode:  e.nodeID,
		LastOriginLevel: evt.OriginLevel,
		LastEventID:     evt.EventID,
		ColStamps:       stamps,
	}
	if err := e.db.UpsertRowMeta(ctx, newMeta); err != nil {
		return err
	}
	if _, err := e.db.AppendOutbox(ctx, evt); err != nil {
		return err
	}
	// Also record in applied_events so a bounced event from failover bypass can never re-apply to its own origin!
	_ = e.db.MarkEventApplied(ctx, *evt, "ORIGIN")
	e.fireOutboxHook(*evt)
	return nil
}

func (e *NodeEngine) fireOutboxHook(evt model.SyncEvent) {
	e.cfgMu.RLock()
	fn := e.onOutboxHook
	e.cfgMu.RUnlock()
	if fn != nil {
		fn(evt)
	}
}

// ComputeEventTargetScope resolves the target replica set for an event.
func (e *NodeEngine) ComputeEventTargetScope(evt model.SyncEvent) map[string]bool {
	cfg := e.Config()
	if cfg == nil || cfg.Topology == nil {
		return nil
	}
	if len(evt.TargetNodes) > 0 {
		m := make(map[string]bool, len(evt.TargetNodes))
		for _, id := range evt.TargetNodes {
			m[id] = true
		}
		return m
	}
	rule, ok := e.GetRule(evt.TableName)
	if !ok || !rule.Enabled {
		return nil
	}
	return rule.EffectiveTargetScope(cfg.Topology, evt.OwnerNodeID, evt.OriginNodeID)
}

// PullForPeer scans local outbox after afterSeq and returns ONLY events routed to peerNodeID
// according to the N-level loop-free tree routing theorem.
func (e *NodeEngine) PullForPeer(ctx context.Context, peerNodeID string, afterSeq int64, limit int) (*model.PullResponse, error) {
	// Ensure latest local writes are captured before serving peer
	_, _ = e.CaptureLocalChanges(ctx, 200)

	if limit <= 0 {
		limit = 200
	}
	cfg := e.Config()
	if cfg == nil || cfg.Topology == nil {
		return &model.PullResponse{FromNodeID: e.nodeID, LastSeqID: afterSeq}, nil
	}

	rawEvents, err := e.db.FetchOutboxAfter(ctx, afterSeq, limit)
	if err != nil {
		return nil, err
	}
	lastSeq := afterSeq
	filtered := make([]model.SyncEvent, 0, len(rawEvents))
	for _, evt := range rawEvents {
		if evt.SeqID > lastSeq {
			lastSeq = evt.SeqID
		}
		targetScope := e.ComputeEventTargetScope(evt)
		if rules.ShouldRouteToNeighbor(cfg.Topology, e.nodeID, peerNodeID, evt.OriginNodeID, evt.ReceivedFrom, targetScope) {
			filtered = append(filtered, evt)
		}
	}

	return &model.PullResponse{
		FromNodeID: e.nodeID,
		Events:     filtered,
		LastSeqID:  lastSeq,
		HasMore:    len(rawEvents) >= limit,
	}, nil
}

// ApplyBatch processes a batch of remote SyncEvents from fromNodeID:
//  1. Advances local HLC
//  2. Enforces Exactly-Once idempotency
//  3. Runs conflict detection & pluggable resolution
//  4. Applies atomically with loop-prevention guard (or quarantines poison records into DLQ)
//  5. Enqueues into local outbox with ReceivedFrom=fromNodeID for multi-hop tree relay!
func (e *NodeEngine) ApplyBatch(ctx context.Context, fromNodeID string, events []model.SyncEvent) (*model.PushResponse, error) {
	// Capture any pending local mutations first so conflict detection sees the freshest local state!
	_, _ = e.CaptureLocalChanges(ctx, 200)

	resp := &model.PushResponse{NodeID: e.nodeID}
	cfg := e.Config()
	if cfg == nil || cfg.Topology == nil {
		return resp, errors.New("node engine has no active config")
	}

	for _, evt := range events {
		e.clock.Update(evt.HLC)

		// Track end-to-end latency metric
		if !evt.CreatedAt.IsZero() {
			lat := time.Since(evt.CreatedAt).Milliseconds()
			if lat >= 0 && lat < 3600_000 {
				e.totalLatency.Add(lat)
				e.latencyCount.Add(1)
			}
		}

		// Idempotency fast-path
		applied, err := e.db.IsEventApplied(ctx, evt.EventID)
		if err != nil {
			return resp, err
		}
		if applied {
			resp.SkippedIdemp++
			continue
		}

		rule, ok := e.GetRule(evt.TableName)
		if !ok || !rule.Enabled {
			_ = e.db.MarkEventApplied(ctx, evt, "RULE_DISABLED")
			resp.SkippedIdemp++
			continue
		}

		targetScope := e.ComputeEventTargetScope(evt)
		shouldApplyHere := targetScope[e.nodeID]

		if shouldApplyHere {
			if err := e.applySingleEvent(ctx, rule, evt, resp); err != nil {
				// Quarantine poison record into DLQ without blocking remaining healthy events!
				dlqRec := model.DLQRecord{
					DLQID:      uuid.NewString(),
					EventID:    evt.EventID,
					TableName:  evt.TableName,
					PKValue:    evt.PKValue,
					Payload:    evt,
					ErrorMsg:   err.Error(),
					RetryCount: 0,
					Status:     "PENDING",
					CreatedAt:  time.Now(),
				}
				_ = e.db.SaveDLQ(ctx, dlqRec)
				_ = e.db.MarkEventApplied(ctx, evt, "DLQ")
				resp.DLQCount++
				continue
			}
		} else {
			// Intermediate pass-through relay only (rare, e.g., targeted REVOKE_DELETE)
			_ = e.db.MarkEventApplied(ctx, evt, "RELAY_ONLY")
		}

		// Relay onward through the tree if any OTHER neighbor needs this event
		if e.needsRelay(cfg.Topology, fromNodeID, evt, targetScope) {
			relayed := evt
			relayed.SeqID = 0
			relayed.ReceivedFrom = fromNodeID
			relayed.Hops = append(append([]string(nil), evt.Hops...), e.nodeID)
			if _, err := e.db.AppendOutbox(ctx, &relayed); err == nil {
				resp.Relayed++
				e.fireOutboxHook(relayed)
			}
		}
	}

	e.lastSyncUnix.Store(time.Now().UnixMilli())
	return resp, nil
}

func (e *NodeEngine) needsRelay(topo *topology.Topology, fromNodeID string, evt model.SyncEvent, targetScope map[string]bool) bool {
	for _, neighbor := range topo.NeighborsOf(e.nodeID) {
		if rules.ShouldRouteToNeighbor(topo, e.nodeID, neighbor.ID, evt.OriginNodeID, fromNodeID, targetScope) {
			return true
		}
	}
	// Also check failover bypass targets if any child is offline
	for _, bypass := range topo.FailoverBypassTargets(e.nodeID) {
		if rules.ShouldRouteToNeighbor(topo, e.nodeID, bypass.ID, evt.OriginNodeID, fromNodeID, targetScope) {
			return true
		}
	}
	return false
}

func (e *NodeEngine) applySingleEvent(ctx context.Context, rule *rules.SyncRule, evt model.SyncEvent, resp *model.PushResponse) error {
	// Schema evolution adaptation for INSERT/UPDATE/REPAIR
	preparedAfter := evt.AfterData
	if evt.Op != model.OpDelete && evt.Op != model.OpRevokeDelete && preparedAfter != nil {
		targetCols, err := e.db.GetTableColumns(ctx, evt.TableName)
		if err != nil {
			return fmt.Errorf("inspect target table %s: %w", evt.TableName, err)
		}
		if len(targetCols) == 0 {
			return fmt.Errorf("target table %s does not exist on node %s", evt.TableName, e.nodeID)
		}
		preparedAfter, err = storage.FilterColumnsForTarget(preparedAfter, targetCols, rule.SchemaMismatchPolicy)
		if err != nil {
			return err
		}
	}

	// REPAIR_UPSERT & REVOKE_DELETE bypass manual conflict queues for deterministic convergence
	if evt.Op == model.OpRepairUpsert || evt.Op == model.OpRevokeDelete {
		newMeta := &conflict.RowMeta{
			TableName:       evt.TableName,
			PKValue:         evt.PKValue,
			LastHLC:         evt.HLC,
			LastOriginNode:  evt.OriginNodeID,
			LastOriginLevel: evt.OriginLevel,
			LastEventID:     evt.EventID,
			ColStamps:       buildColStamps(preparedAfter, evt.HLC, evt.OriginNodeID, evt.OriginLevel),
		}
		already, err := e.db.ApplyRemoteEventTx(ctx, evt, string(conflict.ActionApplyRemote), preparedAfter, newMeta)
		if err != nil {
			return err
		}
		if already {
			resp.SkippedIdemp++
		} else {
			resp.Applied++
			// Automatically close any local PENDING manual conflicts on the same (table, pk) once authoritative repair converges!
			if pending, listErr := e.db.ListConflicts(ctx, "PENDING", 100); listErr == nil {
				for _, c := range pending {
					if c.TableName == evt.TableName && c.PKValue == evt.PKValue {
						_ = e.db.UpdateConflictResolution(ctx, c.ConflictID, "RESOLVED", "CONVERGED_BY_"+evt.OriginNodeID, preparedAfter)
					}
				}
			}
		}
		return nil
	}

	localMeta, err := e.db.GetRowMeta(ctx, evt.TableName, evt.PKValue)
	if err != nil {
		return err
	}
	localRow, _ := e.db.GetRowByPK(ctx, evt.TableName, evt.PKColumn, evt.PKValue)

	resolver := conflict.Get(rule.ConflictStrategy)
	res := resolver.Resolve(localRow, localMeta, conflict.IncomingEvent{
		EventID:     evt.EventID,
		Op:          evt.Op,
		HLC:         evt.HLC,
		BaseHLC:     evt.BaseHLC,
		OriginNode:  evt.OriginNodeID,
		OriginLevel: evt.OriginLevel,
		AfterData:   preparedAfter,
		ChangedCols: evt.ChangedCols,
	})

	if res.Action == conflict.ActionQueueManual {
		localHLC := ""
		localNode := e.nodeID
		if localMeta != nil {
			localHLC = localMeta.LastHLC.String()
			localNode = localMeta.LastOriginNode
		}
		rec := model.ConflictRecord{
			ConflictID:  uuid.NewString(),
			EventID:     evt.EventID,
			TableName:   evt.TableName,
			PKColumn:    evt.PKColumn,
			PKValue:     evt.PKValue,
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
		if err := e.db.SaveConflict(ctx, rec); err != nil {
			return err
		}
		if err := e.db.MarkEventApplied(ctx, evt, "CONFLICT_PENDING"); err != nil {
			return err
		}
		resp.ConflictsQueued++
		return nil
	}

	newMeta := &conflict.RowMeta{
		TableName:       evt.TableName,
		PKValue:         evt.PKValue,
		LastHLC:         res.WinnerHLC,
		LastOriginNode:  res.WinnerOrigin,
		LastOriginLevel: res.WinnerLevel,
		LastEventID:     evt.EventID,
		ColStamps:       res.UpdatedColStamps,
	}

	already, err := e.db.ApplyRemoteEventTx(ctx, evt, string(res.Action), res.FinalData, newMeta)
	if err != nil {
		return err
	}
	if already {
		resp.SkippedIdemp++
		return nil
	}
	resp.Applied++

	if res.ConflictDetected {
		resp.ConflictsAuto++
		localHLC := ""
		localNode := e.nodeID
		if localMeta != nil {
			localHLC = localMeta.LastHLC.String()
			localNode = localMeta.LastOriginNode
		}
		now := time.Now()
		_ = e.db.SaveConflict(ctx, model.ConflictRecord{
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
		})
	}
	return nil
}

// ResolveManualConflict resolves a PENDING manual conflict by choosing KEEP_LOCAL, ACCEPT_REMOTE, or CUSTOM_MERGE,
// updates the local DB, and emits a brand-new authoritative higher-HLC SyncEvent to converge the entire tree!
func (e *NodeEngine) ResolveManualConflict(ctx context.Context, conflictID, choice string, customData map[string]any) (*model.SyncEvent, error) {
	rec, err := e.db.GetConflict(ctx, conflictID)
	if err != nil {
		return nil, err
	}
	if rec == nil {
		return nil, fmt.Errorf("conflict %q not found", conflictID)
	}
	if rec.Status != "PENDING" {
		return nil, fmt.Errorf("conflict %q is already %s", conflictID, rec.Status)
	}

	var chosen map[string]any
	switch choice {
	case "KEEP_LOCAL":
		chosen = rec.LocalData
	case "ACCEPT_REMOTE":
		chosen = rec.RemoteData
	case "CUSTOM_MERGE":
		if len(customData) == 0 {
			return nil, errors.New("custom_data required for CUSTOM_MERGE")
		}
		chosen = customData
	default:
		return nil, fmt.Errorf("unknown resolution choice: %q", choice)
	}

	// Advance HLC beyond BOTH local and remote timestamps so every node in the tree accepts this resolution cleanly!
	if remTS, err := hlc.Parse(rec.RemoteHLC); err == nil {
		e.clock.Update(remTS)
	}
	if locTS, err := hlc.Parse(rec.LocalHLC); err == nil {
		e.clock.Update(locTS)
	}
	ts := e.clock.Now()

	cfg := e.Config()
	cfgVer := int64(0)
	if cfg != nil {
		cfgVer = cfg.Version
	}

	rule, _ := e.GetRule(rec.TableName)
	owner := rec.OwnerNodeID
	if rule != nil && owner == "" {
		owner = rule.ResolveOwnerNode(chosen)
	}

	evt := model.SyncEvent{
		EventID:       uuid.NewString(),
		TableName:     rec.TableName,
		Op:            model.OpRepairUpsert,
		PKColumn:      rec.PKColumn,
		PKValue:       rec.PKValue,
		OwnerNodeID:   owner,
		OriginNodeID:  e.nodeID,
		OriginLevel:   e.NodeLevel(),
		Hops:          []string{e.nodeID},
		HLC:           ts,
		AfterData:     chosen,
		ChangedCols:   allKeys(chosen),
		ConfigVersion: cfgVer,
		CreatedAt:     time.Now(),
	}

	newMeta := &conflict.RowMeta{
		TableName:       evt.TableName,
		PKValue:         evt.PKValue,
		LastHLC:         ts,
		LastOriginNode:  e.nodeID,
		LastOriginLevel: e.NodeLevel(),
		LastEventID:     evt.EventID,
		ColStamps:       buildColStamps(chosen, ts, e.nodeID, e.NodeLevel()),
	}

	if _, err := e.db.ApplyRemoteEventTx(ctx, evt, string(conflict.ActionApplyRemote), chosen, newMeta); err != nil {
		return nil, err
	}
	if _, err := e.db.AppendOutbox(ctx, &evt); err != nil {
		return nil, err
	}
	if err := e.db.UpdateConflictResolution(ctx, conflictID, "RESOLVED", choice, chosen); err != nil {
		return nil, err
	}
	e.fireOutboxHook(evt)
	return &evt, nil
}

// RetryDLQ re-attempts applying a quarantined DLQ event (e.g., after schema DDL is fixed).
func (e *NodeEngine) RetryDLQ(ctx context.Context, dlqID string) error {
	rec, err := e.db.GetDLQ(ctx, dlqID)
	if err != nil {
		return err
	}
	if rec == nil {
		return fmt.Errorf("dlq record %q not found", dlqID)
	}
	rule, ok := e.GetRule(rec.TableName)
	if !ok {
		return fmt.Errorf("no rule found for table %s", rec.TableName)
	}

	// Re-apply with a fresh retry event ID so idempotency allows execution while keeping original lineage
	retryEvt := rec.Payload
	retryEvt.EventID = uuid.NewString()
	resp := &model.PushResponse{NodeID: e.nodeID}
	if err := e.applySingleEvent(ctx, rule, retryEvt, resp); err != nil {
		_ = e.db.UpdateDLQStatus(ctx, dlqID, "PENDING", rec.RetryCount+1, err.Error())
		return err
	}
	return e.db.UpdateDLQStatus(ctx, dlqID, "RETRIED", rec.RetryCount+1, "")
}

// DismissDLQ marks a DLQ record as intentionally skipped by operator.
func (e *NodeEngine) DismissDLQ(ctx context.Context, dlqID string) error {
	rec, err := e.db.GetDLQ(ctx, dlqID)
	if err != nil || rec == nil {
		return fmt.Errorf("dlq record %q not found", dlqID)
	}
	return e.db.UpdateDLQStatus(ctx, dlqID, "DISMISSED", rec.RetryCount, rec.ErrorMsg)
}

// ApplySnapshotPage idempotently loads a snapshot page into the local DB (used during initial bootstrap).
func (e *NodeEngine) ApplySnapshotPage(ctx context.Context, page *model.SnapshotPage, originNodeID string, originLevel int) (int, error) {
	if page == nil || len(page.Rows) == 0 {
		return 0, nil
	}
	rule, ok := e.GetRule(page.TableName)
	if !ok {
		return 0, fmt.Errorf("no rule for snapshot table %s", page.TableName)
	}
	applied := 0
	for _, row := range page.Rows {
		pkVal := reconcile.CanonicalValue(row[page.PKColumn])
		existingMeta, _ := e.db.GetRowMeta(ctx, page.TableName, pkVal)
		// Never let an initial snapshot overwrite a row that already has a newer incremental HLC!
		if existingMeta != nil && !existingMeta.LastHLC.IsZero() {
			continue
		}
		ts := e.clock.Now()
		evt := model.SyncEvent{
			EventID:      "snap-" + page.TableName + "-" + pkVal + "-" + uuid.NewString()[:8],
			TableName:    page.TableName,
			Op:           model.OpRepairUpsert,
			PKColumn:     page.PKColumn,
			PKValue:      pkVal,
			OwnerNodeID:  rule.ResolveOwnerNode(row),
			OriginNodeID: originNodeID,
			OriginLevel:  originLevel,
			HLC:          ts,
			AfterData:    row,
			CreatedAt:    time.Now(),
		}
		targetCols, err := e.db.GetTableColumns(ctx, page.TableName)
		if err != nil {
			return applied, err
		}
		filtered, err := storage.FilterColumnsForTarget(row, targetCols, rule.SchemaMismatchPolicy)
		if err != nil {
			continue
		}
		meta := &conflict.RowMeta{
			TableName:       page.TableName,
			PKValue:         pkVal,
			LastHLC:         ts,
			LastOriginNode:  originNodeID,
			LastOriginLevel: originLevel,
			LastEventID:     evt.EventID,
			ColStamps:       buildColStamps(filtered, ts, originNodeID, originLevel),
		}
		already, err := e.db.ApplyRemoteEventTx(ctx, evt, string(conflict.ActionApplyRemote), filtered, meta)
		if err != nil {
			return applied, err
		}
		if !already {
			applied++
		}
	}
	return applied, nil
}

// RuntimeStats collects live health and performance metrics for this node.
func (e *NodeEngine) RuntimeStats(ctx context.Context) model.NodeRuntimeStats {
	cfg := e.Config()
	stats := model.NodeRuntimeStats{
		NodeID:         e.nodeID,
		Driver:         e.db.DriverName(),
		CaptureMode:    string(e.capture.Mode()),
		FailoverActive: e.failoverFlag.Load(),
		HLC:            e.clock.Current().String(),
	}
	e.failoverViaMu.RLock()
	stats.FailoverVia = e.failoverVia
	e.failoverViaMu.RUnlock()

	if cfg != nil {
		stats.ConfigVersion = cfg.Version
		if cfg.Topology != nil {
			if n, ok := cfg.Topology.Get(e.nodeID); ok {
				stats.Name = n.Name
				stats.Role = n.Role
				stats.Level = n.Level
				stats.ParentID = n.ParentID
				stats.Path = n.Path
				stats.Endpoint = n.Endpoint
				stats.TransportMode = string(n.TransportMode)
				stats.Online = n.Online
			}
		}
	}
	stats.OutboxSeq, _ = e.db.MaxOutboxSeq(ctx)
	stats.AppliedCount, _ = e.db.CountAppliedEvents(ctx)
	stats.PendingConflicts, _ = e.db.CountPendingConflicts(ctx)
	stats.PendingDLQ, _ = e.db.CountPendingDLQ(ctx)
	if cnt := e.latencyCount.Load(); cnt > 0 {
		stats.AvgLatencyMS = e.totalLatency.Load() / cnt
	}
	if ts := e.lastSyncUnix.Load(); ts > 0 {
		stats.LastSyncAt = time.UnixMilli(ts)
	}
	return stats
}

func diffColumns(before, after map[string]any) []string {
	if before == nil {
		return allKeys(after)
	}
	var changed []string
	for k, av := range after {
		bv, exists := before[k]
		if !exists || reconcile.CanonicalValue(bv) != reconcile.CanonicalValue(av) {
			changed = append(changed, k)
		}
	}
	sort.Strings(changed)
	return changed
}

func allKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func buildColStamps(data map[string]any, ts hlc.Timestamp, origin string, level int) map[string]conflict.ColStamp {
	stamps := make(map[string]conflict.ColStamp, len(data))
	for k := range data {
		stamps[k] = conflict.ColStamp{HLC: ts, OriginNode: origin, OriginLevel: level}
	}
	return stamps
}
