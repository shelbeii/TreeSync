package engine

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

const (
	defaultOwnerLookupTTLSec = 60
	defaultOwnerLookupNegTTL = 5 * time.Second
	maxOwnerLookupGenItems   = 25000 // 2 generations x 25,000 = 50,000 max bounded entries with zero wipe cliff!
)

type ownerLookupCacheEntry struct {
	value     string
	negative  bool
	expiresAt time.Time
}

func lookupCacheBucketKey(cfg *rules.OwnerLookupConfig) string {
	return cfg.Table + "\x00" + cfg.KeyColumn + "\x00" + cfg.ValueColumn
}

func lookupTTL(cfg *rules.OwnerLookupConfig) time.Duration {
	sec := defaultOwnerLookupTTLSec
	if cfg != nil && cfg.CacheTTLSec > 0 {
		sec = cfg.CacheTTLSec
	}
	if sec > 3600 {
		sec = 3600
	}
	return time.Duration(sec) * time.Second
}

func (e *NodeEngine) effectiveLookupGenCap() int {
	if e.lookupGenCap > 0 {
		return e.lookupGenCap
	}
	return maxOwnerLookupGenItems
}

// SetOwnerLookupGenCap configures the per-generation capacity of the 2-gen lookup cache (useful for tuning & tests).
func (e *NodeEngine) SetOwnerLookupGenCap(capPerGen int) {
	if capPerGen < 1 {
		capPerGen = maxOwnerLookupGenItems
	}
	e.lookupCacheMu.Lock()
	e.lookupGenCap = capPerGen
	e.lookupCacheMu.Unlock()
}

// ClearOwnerLookupCache invalidates cached dimension-table owner mappings across both generations.
func formatCanonicalLookupKey(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return strings.TrimSpace(x)
	case []byte:
		return strings.TrimSpace(string(x))
	case int:
		return fmt.Sprintf("%d", x)
	case int64:
		return fmt.Sprintf("%d", x)
	case int32:
		return fmt.Sprintf("%d", x)
	case uint64:
		return fmt.Sprintf("%d", x)
	case float64:
		if x >= -9007199254740992 && x <= 9007199254740992 && float64(int64(x)) == x {
			return fmt.Sprintf("%d", int64(x))
		}
		return strings.TrimSpace(fmt.Sprintf("%v", x))
	default:
		return strings.TrimSpace(fmt.Sprint(x))
	}
}

// Passing an empty tableName clears the entire lookup cache (e.g., on config reload).
func (e *NodeEngine) ClearOwnerLookupCache(tableName string) {
	e.lookupCacheMu.Lock()
	defer e.lookupCacheMu.Unlock()
	e.lookupInvGen++
	if tableName == "" {
		e.lookupCacheCurr = make(map[string]map[string]ownerLookupCacheEntry)
		e.lookupCachePrev = make(map[string]map[string]ownerLookupCacheEntry)
		e.lookupCurrCount = 0
		return
	}
	prefix := tableName + "\x00"
	for bucketKey, entries := range e.lookupCacheCurr {
		if strings.HasPrefix(bucketKey, prefix) {
			e.lookupCurrCount -= len(entries)
			delete(e.lookupCacheCurr, bucketKey)
		}
	}
	for bucketKey := range e.lookupCachePrev {
		if strings.HasPrefix(bucketKey, prefix) {
			delete(e.lookupCachePrev, bucketKey)
		}
	}
	if e.lookupCurrCount < 0 {
		e.lookupCurrCount = 0
	}
}

// InvalidateOwnerLookupKey evicts a single lookup key from all cached buckets belonging to tableName
func (e *NodeEngine) bumpLookupBucketGenLocked(bucketKey string) {
	if e.lookupInvGenByBucket == nil {
		e.lookupInvGenByBucket = make(map[string]uint64)
	}
	e.lookupInvGenByBucket[bucketKey]++
}

func (e *NodeEngine) lookupBucketGenLocked(bucketKey string) uint64 {
	if e.lookupInvGenByBucket == nil {
		return e.lookupInvGen
	}
	return e.lookupInvGen + e.lookupInvGenByBucket[bucketKey]
}

// InvalidateOwnerLookupKey surgically removes a single cached key for a given dimension table
// (across both curr and prev generations), preserving all other warm dimension entries.
func (e *NodeEngine) InvalidateOwnerLookupKey(tableName, key string) {
	key = strings.TrimSpace(key)
	if tableName == "" || key == "" {
		return
	}
	prefix := tableName + "\x00"
	e.lookupCacheMu.Lock()
	defer e.lookupCacheMu.Unlock()
	matchedAny := false
	for bucketKey, entries := range e.lookupCacheCurr {
		if strings.HasPrefix(bucketKey, prefix) {
			matchedAny = true
			e.bumpLookupBucketGenLocked(bucketKey)
			if _, ok := entries[key]; ok {
				delete(entries, key)
				e.lookupCurrCount--
			}
		}
	}
	for bucketKey, entries := range e.lookupCachePrev {
		if strings.HasPrefix(bucketKey, prefix) {
			matchedAny = true
			e.bumpLookupBucketGenLocked(bucketKey)
			delete(entries, key)
		}
	}
	if !matchedAny {
		// No cached bucket yet for this table: bump bucket-agnostic fallback so any cold in-flight fetch on this table stays safe.
		e.bumpLookupBucketGenLocked(prefix)
	}
	if e.lookupCurrCount < 0 {
		e.lookupCurrCount = 0
	}
}

// InvalidateOwnerLookupRow performs surgical per-key cache invalidation for a mutated dimension-table row.
// Falls back to table-level bucket invalidation only if the row payload lacks the bucket's KeyColumn.
func (e *NodeEngine) InvalidateOwnerLookupRow(tableName, pkValue string, beforeRow, afterRow map[string]any) {
	if tableName == "" {
		return
	}
	prefix := tableName + "\x00"
	e.lookupCacheMu.Lock()
	defer e.lookupCacheMu.Unlock()
	e.bumpLookupBucketGenLocked(prefix)

	invalidateInGen := func(gen map[string]map[string]ownerLookupCacheEntry, trackCount bool) {
		for bucketKey, entries := range gen {
			if !strings.HasPrefix(bucketKey, prefix) {
				continue
			}
			e.bumpLookupBucketGenLocked(bucketKey)
			parts := strings.Split(bucketKey, "\x00")
			if len(parts) < 3 {
				if trackCount {
					e.lookupCurrCount -= len(entries)
				}
				delete(gen, bucketKey)
				continue
			}
			keyCol := parts[1]
			foundExactKey := false
			for _, row := range []map[string]any{beforeRow, afterRow} {
				if row == nil {
					continue
				}
				if rawVal, exists := row[keyCol]; exists && rawVal != nil {
					k := formatCanonicalLookupKey(rawVal)
					if k != "" {
						foundExactKey = true
						if _, ok := entries[k]; ok {
							delete(entries, k)
							if trackCount {
								e.lookupCurrCount--
							}
						}
					}
				}
			}
			if !foundExactKey {
				// Fallback when row payload isn't available (e.g. bare DELETE without BeforeData):
				// if key matches pkValue we still delete pkValue, AND clear the bucket to avoid stale secondary-key mappings.
				if trackCount {
					e.lookupCurrCount -= len(entries)
				}
				delete(gen, bucketKey)
			}
		}
	}
	invalidateInGen(e.lookupCacheCurr, true)
	invalidateInGen(e.lookupCachePrev, false)
	if e.lookupCurrCount < 0 {
		e.lookupCurrCount = 0
	}
}

func (e *NodeEngine) isLookupTable(tableName string) bool {
	if tableName == "" {
		return false
	}
	e.cfgMu.RLock()
	ok := e.lookupTables[tableName]
	e.cfgMu.RUnlock()
	return ok
}

// lookupOwnerCodesBatch resolves a set of business keys against a dimension table using the bounded 2-gen TTL cache
// and batch SQL queries for cache misses. Callers that can retry should prefer lookupOwnerCodesBatchErr.
func (e *NodeEngine) lookupOwnerCodesBatch(ctx context.Context, cfg *rules.OwnerLookupConfig, keys []string) map[string]string {
	out, err := e.lookupOwnerCodesBatchErr(ctx, cfg, keys)
	if err != nil {
		log.Printf("[TreeSync Ownership] WARN: lookup %s.%s failed on %s: %v", cfg.Table, cfg.KeyColumn, e.nodeID, err)
	}
	return out
}

func (e *NodeEngine) putLookupEntryLocked(bKey, k string, ent ownerLookupCacheEntry) {
	if e.lookupCacheCurr == nil {
		e.lookupCacheCurr = make(map[string]map[string]ownerLookupCacheEntry)
	}
	capPerGen := e.effectiveLookupGenCap()
	if e.lookupCurrCount >= capPerGen {
		// Smooth 2-generation rotation: curr demotes to prev, fresh curr starts empty (ZERO wipe cliff!).
		e.lookupCachePrev = e.lookupCacheCurr
		e.lookupCacheCurr = make(map[string]map[string]ownerLookupCacheEntry)
		e.lookupCurrCount = 0
	}
	b := e.lookupCacheCurr[bKey]
	if b == nil {
		b = make(map[string]ownerLookupCacheEntry)
		e.lookupCacheCurr[bKey] = b
	}
	if _, existed := b[k]; !existed {
		e.lookupCurrCount++
	}
	b[k] = ent
}

func (e *NodeEngine) lookupOwnerCodesBatchErr(ctx context.Context, cfg *rules.OwnerLookupConfig, keys []string) (map[string]string, error) {
	out := make(map[string]string, len(keys))
	if cfg == nil || cfg.Table == "" || cfg.KeyColumn == "" || cfg.ValueColumn == "" || len(keys) == 0 {
		return out, nil
	}

	bKey := lookupCacheBucketKey(cfg)
	tblPrefix := cfg.Table + "\x00"
	now := time.Now()
	misses := make([]string, 0, len(keys))
	seenMiss := make(map[string]struct{}, len(keys))
	type promotedItem struct {
		key string
		ent ownerLookupCacheEntry
	}
	var promote []promotedItem

	e.lookupCacheMu.RLock()
	readGen := e.lookupBucketGenLocked(bKey) + e.lookupBucketGenLocked(tblPrefix)
	currBucket := e.lookupCacheCurr[bKey]
	prevBucket := e.lookupCachePrev[bKey]
	for _, raw := range keys {
		k := strings.TrimSpace(raw)
		if k == "" {
			continue
		}
		if currBucket != nil {
			if ent, ok := currBucket[k]; ok && now.Before(ent.expiresAt) {
				if !ent.negative {
					out[k] = ent.value
				}
				continue
			}
		}
		if prevBucket != nil {
			if ent, ok := prevBucket[k]; ok && now.Before(ent.expiresAt) {
				if !ent.negative {
					out[k] = ent.value
				}
				promote = append(promote, promotedItem{key: k, ent: ent})
				continue
			}
		}
		if _, dup := seenMiss[k]; !dup {
			seenMiss[k] = struct{}{}
			misses = append(misses, k)
		}
	}
	e.lookupCacheMu.RUnlock()

	// Promote active hits from prev -> curr so hot dimension keys survive generation rotations,
	// ONLY if no concurrent invalidation occurred on THIS bucket/table since RLock.
	if len(promote) > 0 && len(misses) == 0 {
		e.lookupCacheMu.Lock()
		if e.lookupBucketGenLocked(bKey)+e.lookupBucketGenLocked(tblPrefix) == readGen {
			for _, p := range promote {
				e.putLookupEntryLocked(bKey, p.key, p.ent)
			}
		}
		e.lookupCacheMu.Unlock()
		return out, nil
	}
	if len(misses) == 0 {
		return out, nil
	}

	sort.Strings(misses)
	sfKey := bKey + "\x01" + strings.Join(misses, "\x02")
	sfVal, err, _ := e.lookupSF.Do(sfKey, func() (any, error) {
		// Detach singleflight DB lookup from any single caller's tight cancellation while enforcing a bounded timeout.
		qCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return storage.LookupColumnValues(qCtx, e.db, cfg.Table, cfg.KeyColumn, cfg.ValueColumn, misses)
	})
	if err != nil {
		if ctx.Err() != nil {
			return out, ctx.Err()
		}
		return out, fmt.Errorf("lookup owner codes from %s.%s: %w", cfg.Table, cfg.KeyColumn, err)
	}
	fetched := sfVal.(map[string]string)

	ttl := lookupTTL(cfg)
	negTTL := defaultOwnerLookupNegTTL
	if ttl < negTTL {
		negTTL = ttl
	}
	nowAfter := time.Now()
	posExpires := nowAfter.Add(ttl)
	negExpires := nowAfter.Add(negTTL)

	e.lookupCacheMu.Lock()
	allowCacheWrite := e.lookupBucketGenLocked(bKey)+e.lookupBucketGenLocked(tblPrefix) == readGen
	if allowCacheWrite {
		for _, p := range promote {
			e.putLookupEntryLocked(bKey, p.key, p.ent)
		}
	}
	for _, k := range misses {
		if v, ok := fetched[k]; ok && v != "" {
			if allowCacheWrite {
				e.putLookupEntryLocked(bKey, k, ownerLookupCacheEntry{
					value:     v,
					negative:  false,
					expiresAt: posExpires,
				})
			}
			out[k] = v
		} else if allowCacheWrite {
			// Short negative cache prevents unmapped/orphan keys from hammering the dimension table.
			e.putLookupEntryLocked(bKey, k, ownerLookupCacheEntry{
				negative:  true,
				expiresAt: negExpires,
			})
		}
	}
	e.lookupCacheMu.Unlock()
	return out, nil
}

func (e *NodeEngine) lookupOwnerCodeSingle(ctx context.Context, cfg *rules.OwnerLookupConfig, key string) string {
	k := strings.TrimSpace(key)
	if k == "" {
		return ""
	}
	res := e.lookupOwnerCodesBatch(ctx, cfg, []string{k})
	return res[k]
}

// ResolveRowOwner determines the owning topology node ID for a single row using the rule's
// configured OwnerMode (AUTO_ORIGIN / LOOKUP / COLUMN), Node.BizCodes, and sidecar _sync_row_meta.
func (e *NodeEngine) ResolveRowOwner(ctx context.Context, rule *rules.SyncRule, row map[string]any, existingMeta *conflict.RowMeta, isLocalWrite bool) string {
	return e.resolveRowOwnerForOp(ctx, rule, "", row, existingMeta, isLocalWrite, nil)
}

func (e *NodeEngine) resolveRowOwnerForOp(
	ctx context.Context,
	rule *rules.SyncRule,
	op string,
	row map[string]any,
	existingMeta *conflict.RowMeta,
	isLocalWrite bool,
	prefetchedLookup map[string]string,
) string {
	if rule == nil || rule.ScopeType != rules.ScopeSubtreeRouted {
		return ""
	}
	cfg := e.Config()
	var topo *topology.Topology
	if cfg != nil {
		topo = cfg.Topology
	}
	return e.resolveRowOwnerWithTopology(ctx, topo, rule, op, row, existingMeta, isLocalWrite, prefetchedLookup)
}

func (e *NodeEngine) resolveRowOwnerWithTopology(ctx context.Context, topo *topology.Topology, rule *rules.SyncRule, op string, row map[string]any, existingMeta *conflict.RowMeta, isLocalWrite bool, prefetchedLookup map[string]string) string {
	if rule.ScopeType != rules.ScopeSubtreeRouted {
		return ""
	}
	switch rule.EffectiveOwnerMode() {
	case rules.OwnerModeAutoOrigin:
		if op == model.OpInsert && isLocalWrite {
			if existingMeta != nil && !conflict.IsDeletedRowMeta(existingMeta) && existingMeta.OwnerNodeID != "" {
				return existingMeta.OwnerNodeID
			}
			return e.nodeID
		}
		if existingMeta != nil && existingMeta.OwnerNodeID != "" {
			return existingMeta.OwnerNodeID
		}
		return e.nodeID

	case rules.OwnerModeLookup:
		if row != nil && rule.OwnerLookup != nil && rule.OwnerLookup.Table != "" {
			key := rule.ExtractOwnerKey(row)
			if key != "" {
				var rawCode string
				if prefetchedLookup != nil {
					rawCode = prefetchedLookup[key]
				} else {
					rawCode = e.lookupOwnerCodeSingle(ctx, rule.OwnerLookup, key)
				}
				if rawCode != "" {
					resolved := rule.ResolveOwnerCode(rawCode, topo)
					if resolved != "" {
						if topo == nil {
							return resolved
						}
						if _, ok := topo.Get(resolved); ok {
							return resolved
						}
					}
				}
			}
		}
		// Safe zero-leak fallback when dimension lookup misses or returns NULL:
		// preserve existing sidecar owner if present; if CascadeToDescendants is enabled on an ancestor
		// with children, NEVER bind unmapped rows to the ancestor (which would leak them to all sibling branches!).
		if op == model.OpInsert && isLocalWrite {
			if existingMeta != nil && !conflict.IsDeletedRowMeta(existingMeta) && existingMeta.OwnerNodeID != "" {
				return existingMeta.OwnerNodeID
			}
			if rule.CascadeToDescendants && topo != nil && len(topo.ChildrenOf(e.nodeID)) > 0 {
				return ""
			}
			return e.nodeID
		}
		if existingMeta != nil && existingMeta.OwnerNodeID != "" {
			return existingMeta.OwnerNodeID
		}
		if rule.CascadeToDescendants && topo != nil && len(topo.ChildrenOf(e.nodeID)) > 0 {
			return ""
		}
		return e.nodeID

	default: // OwnerModeColumn (100% backward compatible + Node.BizCodes)
		return rule.ResolveOwnerNodeWithTopo(row, topo)
	}
}

// resolveCaptureOwners computes (oldOwner, newOwner) for a local CDC mutation.
func (e *NodeEngine) resolveCaptureOwners(
	ctx context.Context,
	rule *rules.SyncRule,
	rc model.RawChange,
	meta *conflict.RowMeta,
	prefetchedLookup map[string]string,
) (oldOwner, newOwner string) {
	if rule == nil || rule.ScopeType != rules.ScopeSubtreeRouted {
		return "", ""
	}
	switch rule.EffectiveOwnerMode() {
	case rules.OwnerModeAutoOrigin:
		if rc.Op == model.OpInsert {
			newOwner = e.resolveRowOwnerForOp(ctx, rule, model.OpInsert, rc.AfterData, meta, true, nil)
			return "", newOwner
		}
		if rc.Op == model.OpDelete {
			oldOwner = e.resolveRowOwnerForOp(ctx, rule, model.OpDelete, rc.BeforeData, meta, true, nil)
			return oldOwner, ""
		}
		// UPDATE: preserve sidecar owner (so edits on Group HQ route strictly back to originating subtree!)
		owner := e.resolveRowOwnerForOp(ctx, rule, model.OpUpdate, rc.AfterData, meta, true, nil)
		return owner, owner

	case rules.OwnerModeLookup:
		if rc.Op == model.OpInsert {
			newOwner = e.resolveRowOwnerForOp(ctx, rule, model.OpInsert, rc.AfterData, meta, true, prefetchedLookup)
			return "", newOwner
		}
		if rc.Op == model.OpDelete {
			oldOwner = e.resolveRowOwnerForOp(ctx, rule, model.OpDelete, rc.BeforeData, meta, true, prefetchedLookup)
			return oldOwner, ""
		}
		// UPDATE: resolve after; ALWAYS prefer stored sidecar meta.OwnerNodeID as oldOwner when present
		// so both dimension-table mutations AND FK column updates send REVOKE_DELETE to the actual previous owner subtree!
		newOwner = e.resolveRowOwnerForOp(ctx, rule, model.OpUpdate, rc.AfterData, meta, true, prefetchedLookup)
		if meta != nil && meta.OwnerNodeID != "" {
			oldOwner = meta.OwnerNodeID
		} else {
			oldOwner = e.resolveRowOwnerForOp(ctx, rule, model.OpUpdate, rc.BeforeData, meta, true, prefetchedLookup)
		}
		return oldOwner, newOwner

	default: // OwnerModeColumn
		cfg := e.Config()
		var topo *topology.Topology
		if cfg != nil {
			topo = cfg.Topology
		}
		return rule.ResolveOwnerNodeWithTopo(rc.BeforeData, topo), rule.ResolveOwnerNodeWithTopo(rc.AfterData, topo)
	}
}

// resolveAppliedOwner determines the sidecar OwnerNodeID to persist in _sync_row_meta
// when applying a remote SyncEvent.
func (e *NodeEngine) resolveAppliedOwner(
	rule *rules.SyncRule,
	topo *topology.Topology,
	evt model.SyncEvent,
	localMeta *conflict.RowMeta,
	action conflict.Action,
	winnerOrigin string,
) string {
	if rule == nil || rule.ScopeType != rules.ScopeSubtreeRouted {
		return ""
	}
	localOwner := ""
	if localMeta != nil {
		localOwner = localMeta.OwnerNodeID
	}
	remoteOwner := evt.OwnerNodeID

	switch action {
	case conflict.ActionKeepLocal:
		if localOwner != "" {
			return localOwner
		}
		return remoteOwner
	case conflict.ActionApplyRemote:
		if remoteOwner != "" {
			return remoteOwner
		}
		return localOwner
	case conflict.ActionApplyMerged:
		if remoteOwner == "" {
			return localOwner
		}
		if localOwner == "" || localOwner == remoteOwner {
			return remoteOwner
		}
		// When merging concurrent edits from ancestor & descendant, preserve the more specific descendant owner.
		if topo != nil {
			if topo.IsAncestor(localOwner, remoteOwner) {
				return remoteOwner
			}
			if topo.IsAncestor(remoteOwner, localOwner) {
				return localOwner
			}
		}
		if winnerOrigin == evt.OriginNodeID {
			return remoteOwner
		}
		return localOwner
	default:
		if remoteOwner != "" {
			return remoteOwner
		}
		return localOwner
	}
}

// BatchResolveRowOwners resolves pk -> ownerNodeID for a batch of business rows in O(1) DB queries
// (1x BatchGetRowMeta + at most 1x batched dimension-table lookup).
func (e *NodeEngine) BatchResolveRowOwners(ctx context.Context, rule *rules.SyncRule, rows []map[string]any, pkVals []string) map[string]string {
	out := make(map[string]string, len(rows))
	if rule == nil || rule.ScopeType != rules.ScopeSubtreeRouted || len(rows) == 0 {
		return out
	}
	mode := rule.EffectiveOwnerMode()
	cfg := e.Config()
	var topo *topology.Topology
	if cfg != nil {
		topo = cfg.Topology
	}

	if mode == rules.OwnerModeColumn {
		for i, row := range rows {
			if i >= len(pkVals) {
				break
			}
			out[pkVals[i]] = rule.ResolveOwnerNodeWithTopo(row, topo)
		}
		return out
	}

	// Load sidecar _sync_row_meta in bulk for AUTO_ORIGIN and LOOKUP (fallback).
	metaByPK := e.batchLoadRowMeta(ctx, rule.TableName, pkVals)

	var prefetched map[string]string
	if mode == rules.OwnerModeLookup && rule.OwnerLookup != nil && rule.OwnerLookup.Table != "" {
		keys := make([]string, 0, len(rows))
		for _, row := range rows {
			if k := rule.ExtractOwnerKey(row); k != "" {
				keys = append(keys, k)
			}
		}
		if len(keys) > 0 {
			prefetched = e.lookupOwnerCodesBatch(ctx, rule.OwnerLookup, keys)
		}
	}

	for i, row := range rows {
		if i >= len(pkVals) {
			break
		}
		pk := pkVals[i]
		out[pk] = e.resolveRowOwnerForOp(ctx, rule, "", row, metaByPK[pk], false, prefetched)
	}
	return out
}

func (e *NodeEngine) batchLoadRowMeta(ctx context.Context, tableName string, pkVals []string) map[string]*conflict.RowMeta {
	out := make(map[string]*conflict.RowMeta, len(pkVals))
	if len(pkVals) == 0 {
		return out
	}
	if batchDB, ok := e.db.(storage.BatchCapableAdapter); ok {
		if mMap, err := batchDB.BatchGetRowMeta(ctx, tableName, pkVals); err == nil {
			return mMap
		}
	}
	for _, pk := range pkVals {
		if m, err := e.db.GetRowMeta(ctx, tableName, pk); err == nil && m != nil {
			out[pk] = m
		}
	}
	return out
}

// MakeBatchOwnerResolver builds a reconcile.BatchOwnerResolver callback bound to this NodeEngine
// so Merkle audit and scoped snapshots honor AUTO_ORIGIN sidecar ownership, LOOKUP dimension tables, and Node.BizCodes.
func (e *NodeEngine) MakeBatchOwnerResolver(rule *rules.SyncRule) func(ctx context.Context, rows []map[string]any, pkVals []string) map[string]string {
	if e == nil || rule == nil || rule.ScopeType != rules.ScopeSubtreeRouted {
		return nil
	}
	return func(ctx context.Context, rows []map[string]any, pkVals []string) map[string]string {
		return e.BatchResolveRowOwners(ctx, rule, rows, pkVals)
	}
}

// GetRowOwners resolves pk -> ownerNodeID for workbench inspection of a table's current page of rows.
// Returns nil for BROADCAST or unconfigured tables.
func (e *NodeEngine) GetRowOwners(ctx context.Context, tableName string, rows []map[string]any, pkVals []string) map[string]string {
	rule, ok := e.GetRule(tableName)
	if !ok || !rule.Enabled || rule.ScopeType != rules.ScopeSubtreeRouted {
		return nil
	}
	return e.BatchResolveRowOwners(ctx, rule, rows, pkVals)
}

// AssignRowOwner transfers ownership of a SUBTREE_ROUTED row entirely inside TreeSync's sidecar
// metadata (_sync_row_meta.owner_node_id) with ZERO modifications to any business table column.
// It atomically emits a scoped REVOKE_DELETE to the old subtree and a REPAIR_UPSERT to the new subtree.
func (e *NodeEngine) AssignRowOwner(ctx context.Context, tableName, pkVal, newOwnerNodeID string) (*model.SyncEvent, error) {
	tableName = strings.TrimSpace(tableName)
	pkVal = strings.TrimSpace(pkVal)
	newOwnerNodeID = strings.TrimSpace(newOwnerNodeID)
	if tableName == "" || pkVal == "" || newOwnerNodeID == "" {
		return nil, errors.New("table_name, pk_value, and owner_node_id are required")
	}
	cfg := e.Config()
	if cfg == nil || cfg.Topology == nil {
		return nil, errors.New("node engine has no active config")
	}
	if _, ok := cfg.Topology.Get(newOwnerNodeID); !ok {
		return nil, fmt.Errorf("target owner node %q does not exist in topology", newOwnerNodeID)
	}
	rule, ok := e.GetRule(tableName)
	if !ok || !rule.Enabled {
		return nil, fmt.Errorf("active sync rule not found for table %q", tableName)
	}
	if rule.ScopeType != rules.ScopeSubtreeRouted {
		return nil, fmt.Errorf("table %q is %s (ownership transfer requires SUBTREE_ROUTED)", tableName, rule.ScopeType)
	}
	if rule.EffectiveOwnerMode() == rules.OwnerModeColumn {
		return nil, fmt.Errorf("table %q uses COLUMN owner_mode (%s); edit the business column or switch rule to AUTO_ORIGIN/LOOKUP", tableName, rule.OwnerColumn)
	}

	// Drain pending local capture BEFORE locking & reading row/meta so we never invert HLC against an uncaptured write.
	if _, err := e.DrainLocalChanges(ctx, 500, 100); err != nil {
		return nil, fmt.Errorf("drain local changes before assign owner: %w", err)
	}

	unlock := e.lockApplyKeys([]string{tableName + "\x00" + pkVal})
	defer unlock()

	row, err := e.db.GetRowByPK(ctx, tableName, rule.PrimaryKey, pkVal)
	if err != nil {
		return nil, fmt.Errorf("load row %s[%s]: %w", tableName, pkVal, err)
	}
	if row == nil {
		return nil, fmt.Errorf("row %s[%s] not found on node %s", tableName, pkVal, e.nodeID)
	}

	// For LOOKUP mode, prevent sidecar/dimension-table split-brain: if the row's business FK currently
	// resolves to a valid topology node in the dimension table, that lookup is authoritative (subsequent
	// edits & Merkle audits follow it), whereas unmapped/NULL fallback rows may be assigned via sidecar.
	if rule.EffectiveOwnerMode() == rules.OwnerModeLookup && rule.OwnerLookup != nil && rule.OwnerLookup.Table != "" {
		if lookupKey := rule.ExtractOwnerKey(row); lookupKey != "" {
			if rawCode := e.lookupOwnerCodeSingle(ctx, rule.OwnerLookup, lookupKey); rawCode != "" {
				resolved := rule.ResolveOwnerCode(rawCode, cfg.Topology)
				if _, inTopo := cfg.Topology.Get(resolved); inTopo {
					return nil, fmt.Errorf(
						"table %q uses LOOKUP mode and %s=%q resolves dynamically to %q via %s.%s; update %s or %s.%s, or switch rule to AUTO_ORIGIN",
						tableName, rule.OwnerColumn, lookupKey, resolved,
						rule.OwnerLookup.Table, rule.OwnerLookup.ValueColumn,
						rule.OwnerColumn, rule.OwnerLookup.Table, rule.OwnerLookup.ValueColumn,
					)
				}
			}
		}
	}

	meta, err := e.db.GetRowMeta(ctx, tableName, pkVal)
	if err != nil {
		return nil, fmt.Errorf("load row meta %s[%s]: %w", tableName, pkVal, err)
	}
	oldOwner := e.ResolveRowOwner(ctx, rule, row, meta, false)
	if oldOwner == "" {
		oldOwner = e.nodeID
	}

	// Ensure monotonic HLC strictly greater than current row version so every node converges deterministically.
	clk := e.Clock()
	if meta != nil && !meta.LastHLC.IsZero() {
		clk.Update(meta.LastHLC)
	}
	myLevel := e.NodeLevel()
	projRow := rule.ProjectColumns(row)
	mig := rule.ComputeOwnershipMigration(cfg.Topology, oldOwner, newOwnerNodeID)
	newScope := rule.ComputeTargetScope(cfg.Topology, newOwnerNodeID)

	// 1. Prepare optional REVOKE_DELETE for nodes that belonged to oldScope but no longer belong to newScope.
	var revokeEvt *model.SyncEvent
	if oldOwner != newOwnerNodeID && len(mig.RevokeNodes) > 0 {
		revokeTargets := make([]string, 0, len(mig.RevokeNodes))
		for nid := range mig.RevokeNodes {
			if nid != e.nodeID {
				revokeTargets = append(revokeTargets, nid)
			}
		}
		sort.Strings(revokeTargets)
		if len(revokeTargets) > 0 {
			revTS := clk.Now()
			ev := model.SyncEvent{
				EventID:        "own-rev-" + uuid.NewString(),
				TableName:      tableName,
				Op:             model.OpRevokeDelete,
				PKColumn:       rule.PrimaryKey,
				PKValue:        pkVal,
				OwnerNodeID:    newOwnerNodeID,
				OldOwnerNodeID: oldOwner,
				TargetNodes:    revokeTargets,
				OriginNodeID:   e.nodeID,
				OriginLevel:    myLevel,
				Hops:           []string{e.nodeID},
				HLC:            revTS,
				BeforeData:     projRow,
				ConfigVersion:  cfg.Version,
				CreatedAt:      time.Now(),
			}
			revokeEvt = &ev
		}
	}

	// 2. Prepare authoritative REPAIR_UPSERT stamped with newOwnerNodeID to materialize/update row & sidecar meta on newScope.
	ts := clk.Now()
	var upsertTargets []string
	if rule.Direction != rules.DirectionBidirectional {
		for nid := range newScope {
			if nid != e.nodeID {
				upsertTargets = append(upsertTargets, nid)
			}
		}
		sort.Strings(upsertTargets)
	}
	upsertEvt := model.SyncEvent{
		EventID:        "own-set-" + uuid.NewString(),
		TableName:      tableName,
		Op:             model.OpRepairUpsert,
		PKColumn:       rule.PrimaryKey,
		PKValue:        pkVal,
		OwnerNodeID:    newOwnerNodeID,
		OldOwnerNodeID: oldOwner,
		TargetNodes:    upsertTargets,
		OriginNodeID:   e.nodeID,
		OriginLevel:    myLevel,
		Hops:           []string{e.nodeID},
		HLC:            ts,
		AfterData:      projRow,
		ChangedCols:    allKeys(projRow),
		ConfigVersion:  cfg.Version,
		CreatedAt:      time.Now(),
	}

	stamps := buildColStamps(projRow, ts, e.nodeID, myLevel)
	newMeta := &conflict.RowMeta{
		TableName:       tableName,
		PKValue:         pkVal,
		LastHLC:         ts,
		LastOriginNode:  e.nodeID,
		LastOriginLevel: myLevel,
		LastEventID:     upsertEvt.EventID,
		ColStamps:       stamps,
		OwnerNodeID:     newOwnerNodeID,
	}

	// 3. Commit revoke + upsert + metadata (+ local deletion when leaving scope) ATOMICALLY in ONE transaction!
	var localRev *model.SyncEvent
	var revMeta *conflict.RowMeta
	if !newScope[e.nodeID] {
		lr := model.SyncEvent{
			EventID:      "own-local-rev-" + uuid.NewString(),
			TableName:    tableName,
			Op:           model.OpRevokeDelete,
			PKColumn:     rule.PrimaryKey,
			PKValue:      pkVal,
			OwnerNodeID:  newOwnerNodeID,
			OriginNodeID: e.nodeID,
			OriginLevel:  myLevel,
			HLC:          ts,
			CreatedAt:    time.Now(),
		}
		localRev = &lr
		revMeta = &conflict.RowMeta{
			TableName:       tableName,
			PKValue:         pkVal,
			LastHLC:         ts,
			LastOriginNode:  e.nodeID,
			LastOriginLevel: myLevel,
			LastEventID:     localRev.EventID,
			ColStamps: map[string]conflict.ColStamp{
				conflict.DeletedMetaSentinel: {HLC: ts, OriginNode: e.nodeID, OriginLevel: myLevel},
			},
			OwnerNodeID: newOwnerNodeID,
		}
	}

	if err := e.withOutboxWrite(func() error {
		if batchDB, ok := e.db.(storage.BatchCapableAdapter); ok {
			items := make([]storage.BatchApplyItem, 0, 3)
			if revokeEvt != nil {
				items = append(items, storage.BatchApplyItem{
					Event:       *revokeEvt,
					Action:      "ORIGIN",
					ApplyStatus: "ORIGIN",
					RelayEvent:  revokeEvt,
				})
			}
			if newScope[e.nodeID] {
				items = append(items, storage.BatchApplyItem{
					Event:       upsertEvt,
					Action:      "ORIGIN",
					ApplyStatus: "ORIGIN",
					NewMeta:     newMeta,
					RelayEvent:  &upsertEvt,
				})
			} else {
				items = append(items,
					storage.BatchApplyItem{
						Event:       upsertEvt,
						Action:      "ORIGIN",
						ApplyStatus: "ORIGIN",
						RelayEvent:  &upsertEvt,
					},
					storage.BatchApplyItem{
						Event:       *localRev,
						Action:      string(conflict.ActionApplyRemote),
						ApplyStatus: string(conflict.ActionApplyRemote),
						NewMeta:     revMeta,
					},
				)
			}
			if _, bErr := batchDB.ApplyRemoteBatchTx(ctx, items); bErr != nil {
				return bErr
			}
			if revokeEvt != nil && revokeEvt.SeqID > 0 {
				e.outboxRing.Push(*revokeEvt)
			}
			if upsertEvt.SeqID > 0 {
				e.outboxRing.Push(upsertEvt)
			}
			return nil
		}
		// Fallback for non-batch custom adapters.
		if revokeEvt != nil {
			if _, outErr := e.db.AppendOutbox(ctx, revokeEvt); outErr != nil {
				return fmt.Errorf("append ownership revoke event: %w", outErr)
			}
			e.outboxRing.Push(*revokeEvt)
		}
		if newScope[e.nodeID] {
			if err := e.db.UpsertRowMeta(ctx, newMeta); err != nil {
				return fmt.Errorf("update local row owner meta: %w", err)
			}
			if _, outErr := e.db.AppendOutbox(ctx, &upsertEvt); outErr != nil {
				return fmt.Errorf("append ownership transfer event: %w", outErr)
			}
			e.outboxRing.Push(upsertEvt)
			if err := e.db.MarkEventApplied(ctx, upsertEvt, "ORIGIN"); err != nil {
				return fmt.Errorf("mark ownership transfer applied: %w", err)
			}
		} else {
			if _, outErr := e.db.AppendOutbox(ctx, &upsertEvt); outErr != nil {
				return fmt.Errorf("append ownership transfer event: %w", outErr)
			}
			e.outboxRing.Push(upsertEvt)
			if err := e.db.MarkEventApplied(ctx, upsertEvt, "ORIGIN"); err != nil {
				return fmt.Errorf("mark ownership transfer applied: %w", err)
			}
			if _, err := e.db.ApplyRemoteEventTx(ctx, *localRev, string(conflict.ActionApplyRemote), nil, revMeta); err != nil {
				return fmt.Errorf("revoke local out-of-scope copy: %w", err)
			}
		}
		return nil
	}); err != nil {
		return nil, fmt.Errorf("commit ownership transfer: %w", err)
	}

	if revokeEvt != nil {
		e.fireOutboxHook(*revokeEvt)
	}
	e.fireOutboxHook(upsertEvt)
	return &upsertEvt, nil
}
