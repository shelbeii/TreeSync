package engine

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

const scopeTransitionKey = "config_scope_transition"
const configActivationKey = "config_activation"
const capturedScopeRevokePrefix = "scope-remove-captured-"

func canApplyScopeRevoke(evt model.SyncEvent, meta *conflict.RowMeta) bool {
	if evt.Op != model.OpRevokeDelete || !strings.HasPrefix(evt.EventID, capturedScopeRevokePrefix) {
		return true
	}
	return meta != nil && meta.LastOriginNode == evt.OriginNodeID
}

type configActivation struct {
	Digest string
	At     time.Time
}

func (e *NodeEngine) persistConfigActivation(ctx context.Context, cfg *model.ClusterConfig, digest string) (time.Time, error) {
	version := cfg.Version
	oldVersion, raw, found, err := e.db.LoadConfig(ctx, configActivationKey)
	if err != nil {
		return time.Time{}, err
	}
	var activation configActivation
	if found && version == oldVersion {
		if err := json.Unmarshal(raw, &activation); err != nil {
			return time.Time{}, err
		}
		if !activation.At.IsZero() && model.MatchesStoredConfigDigest(cfg, digest, activation.Digest) {
			if activation.Digest == digest {
				return activation.At, nil
			}
		} else {
			activation.At = time.Time{}
		}
	}
	activation.Digest = digest
	if activation.At.IsZero() {
		activation.At = time.Now().UTC()
	}
	raw, err = json.Marshal(activation)
	if err != nil {
		return time.Time{}, err
	}
	if err := e.db.SaveConfig(ctx, configActivationKey, version, raw); err != nil {
		return time.Time{}, fmt.Errorf("persist activation for config v%d: %w", version, err)
	}
	return activation.At, nil
}

type scopeTransition struct {
	Before *model.ClusterConfig
	Digest string
	Table  int
	Cursor string
	Done   bool
}

func (e *NodeEngine) loadScopeTransition(ctx context.Context, before, after *model.ClusterConfig, digest string) (*scopeTransition, error) {
	v, raw, found, err := e.db.LoadConfig(ctx, scopeTransitionKey)
	if err != nil {
		return nil, err
	}
	if found && v == after.Version {
		var job scopeTransition
		if err := json.Unmarshal(raw, &job); err != nil {
			return nil, err
		}
		if !model.MatchesStoredConfigDigest(after, digest, job.Digest) {
			return nil, &model.ConfigConflictError{NodeID: e.nodeID, Version: v, ExistingDigest: job.Digest, IncomingDigest: digest}
		}
		if !job.Done {
			if job.Before == nil || job.Before.Topology == nil {
				return nil, fmt.Errorf("scope transition v%d has no previous configuration", v)
			}
			if err := job.Before.Topology.Recompute(); err != nil {
				return nil, err
			}
		}
		if job.Digest != digest {
			job.Digest = digest
			if err := e.saveScopeTransition(ctx, after.Version, &job); err != nil {
				return nil, err
			}
		}
		return &job, nil
	}
	if before == nil || before.Version >= after.Version || before.IsGraphMode() || before.Topology == nil {
		return nil, nil
	}
	job := &scopeTransition{Before: before, Digest: digest}
	return job, e.saveScopeTransition(ctx, after.Version, job)
}

func (e *NodeEngine) saveScopeTransition(ctx context.Context, version int64, job *scopeTransition) error {
	if job.Done {
		job.Before = nil
	}
	raw, err := json.Marshal(job)
	if err != nil {
		return err
	}
	return e.db.SaveConfig(ctx, scopeTransitionKey, version, raw)
}

func changesScope(a, b *rules.SyncRule) bool {
	return a.ScopeType != b.ScopeType || a.Direction != b.Direction ||
		a.EffectiveOwnerMode() != b.EffectiveOwnerMode() || a.OwnerColumn != b.OwnerColumn ||
		a.CascadeToDescendants != b.CascadeToDescendants ||
		!reflect.DeepEqual(a.OwnerLookup, b.OwnerLookup) || !reflect.DeepEqual(a.OwnerMapping, b.OwnerMapping) ||
		!reflect.DeepEqual(a.RowFilters, b.RowFilters)
}

func topologyRoutingChanged(before, after *topology.Topology) bool {
	if before == nil || after == nil {
		return false
	}
	if len(before.Nodes) != len(after.Nodes) {
		return true
	}
	for id, bn := range before.Nodes {
		an, ok := after.Nodes[id]
		if !ok || bn == nil || an == nil {
			return true
		}
		if bn.ParentID != an.ParentID || bn.Path != an.Path || !reflect.DeepEqual(bn.BizCodes, an.BizCodes) {
			return true
		}
	}
	return false
}

func (e *NodeEngine) queueScopeTransition(ctx context.Context, job *scopeTransition, next *model.ClusterConfig, active []*rules.SyncRule) error {
	if job == nil || job.Done {
		return nil
	}
	topoChanged := topologyRoutingChanged(job.Before.Topology, next.Topology)
	old, _, _, _, _ := e.expandRulesForLocalDB(ctx, job.Before.Rules)
	var changed []*rules.SyncRule
	for _, rule := range active {
		previous := old[rule.TableName]
		if previous == nil || !previous.Enabled || !rule.Enabled {
			continue
		}
		if changesScope(previous, rule) || (topoChanged && rule.ScopeType == rules.ScopeSubtreeRouted) {
			changed = append(changed, rule)
		}
	}
	sort.Slice(changed, func(i, j int) bool { return changed[i].TableName < changed[j].TableName })
	for job.Table < len(changed) {
		rule := changed[job.Table]
		cols, err := storage.ParsePrimaryKeys(rule.PrimaryKey)
		if err != nil {
			return err
		}
		rows, err := e.db.QueryRows(ctx, rule.TableName, rule.PrimaryKey, job.Cursor, 200)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			job.Table++
			job.Cursor = ""
		} else {
			keys := make([]string, len(rows))
			for i, row := range rows {
				keys[i] = storage.FormatRowPK(row, cols)
			}
			batch, ok := e.db.(storage.BatchCapableAdapter)
			if !ok {
				return fmt.Errorf("adapter %s cannot queue scope changes", e.db.DriverName())
			}
			metas, err := batch.BatchGetRowMeta(ctx, rule.TableName, keys)
			if err != nil {
				return err
			}
			var codes map[string]string
			if rule.ScopeType == rules.ScopeSubtreeRouted && rule.EffectiveOwnerMode() == rules.OwnerModeLookup && rule.OwnerLookup != nil {
				lookupKeys := make([]string, 0, len(rows))
				for i, row := range rows {
					meta := metas[keys[i]]
					if meta != nil && meta.LastOriginNode == e.nodeID && !conflict.IsDeletedRowMeta(meta) && rule.MatchesRow(row) {
						lookupKeys = append(lookupKeys, rule.ExtractOwnerKey(row))
					}
				}
				codes, err = e.lookupOwnerCodesBatchErr(ctx, rule.OwnerLookup, lookupKeys)
				if err != nil {
					return fmt.Errorf("resolve owners for scope transition on %s: %w", rule.TableName, err)
				}
			}
			var items []storage.BatchCaptureItem
			for i, row := range rows {
				meta := metas[keys[i]]
				if meta == nil || meta.LastOriginNode != e.nodeID || conflict.IsDeletedRowMeta(meta) {
					continue
				}
				items = append(items, e.scopeTransitionEvents(ctx, job.Before, next, old[rule.TableName], rule, cols, row, meta, codes)...)
			}
			if err := e.withOutboxWrite(func() error {
				if _, err := batch.CommitLocalCaptureBatchTx(ctx, items, 0); err != nil {
					return err
				}
				for _, it := range items {
					if it.Event != nil && it.Event.SeqID > 0 {
						e.outboxRing.Push(*it.Event)
					}
				}
				return nil
			}); err != nil {
				return err
			}
			job.Cursor = keys[len(keys)-1]
		}
		if err := e.saveScopeTransition(ctx, next.Version, job); err != nil {
			return err
		}
	}
	job.Done = true
	return e.saveScopeTransition(ctx, next.Version, job)
}

func (e *NodeEngine) scopeTransitionEvents(ctx context.Context, old, next *model.ClusterConfig, prevRule, rule *rules.SyncRule, cols []string, row map[string]any, meta *conflict.RowMeta, codes map[string]string) []storage.BatchCaptureItem {
	matchesPrevious := prevRule.MatchesRow(row)
	oldOwner := meta.OwnerNodeID
	if oldOwner == "" && matchesPrevious {
		oldOwner = prevRule.ResolveOwnerNodeWithTopo(row, old.Topology)
	}
	// A live row may already have changed while its CDC record is still queued.
	// The last captured owner identifies the prior recipients even if this image
	// fails the old filter. These candidates can only remove a replica of this origin.
	oldScope := prevRule.EffectiveTargetScope(old.Topology, oldOwner, e.nodeID)
	var newScope map[string]bool
	newOwner := ""
	if rule.MatchesRow(row) {
		newOwner = e.resolveRowOwnerWithTopology(ctx, next.Topology, rule, "", row, meta, false, codes)
		newScope = rule.EffectiveTargetScope(next.Topology, newOwner, e.nodeID)
	}
	var added, removed []string
	for id := range oldScope {
		if _, exists := next.Topology.Get(id); exists && id != e.nodeID && !newScope[id] {
			removed = append(removed, id)
		}
	}
	for id := range newScope {
		if id != e.nodeID && (!matchesPrevious || !oldScope[id]) {
			added = append(added, id)
		}
	}
	identity := sha256.Sum256([]byte(fmt.Sprintf("%d\x00%s\x00%s\x00%s", next.Version, e.nodeEpoch, rule.TableName, meta.PKValue)))
	base := model.SyncEvent{
		TableName: rule.TableName, PKColumn: rule.PrimaryKey, PKValue: meta.PKValue,
		OwnerNodeID: newOwner, OldOwnerNodeID: meta.OwnerNodeID, OriginNodeID: e.nodeID,
		OriginLevel: meta.LastOriginLevel, HLC: meta.LastHLC, ConfigVersion: next.Version,
		CreatedAt: time.Now(), Hops: []string{e.nodeID},
	}
	var updatedMeta *conflict.RowMeta
	if newOwner != "" && newOwner != meta.OwnerNodeID {
		cp := *meta
		cp.OwnerNodeID = newOwner
		updatedMeta = &cp
	}
	var events []storage.BatchCaptureItem
	if len(added) > 0 {
		sort.Strings(added)
		upsert := base
		upsert.EventID = fmt.Sprintf("scope-add-%x", identity[:16])
		upsert.Op, upsert.TargetNodes, upsert.AfterData = model.OpRepairUpsert, added, rule.ProjectColumns(row)
		events = append(events, storage.BatchCaptureItem{Event: &upsert, RowMeta: updatedMeta})
		updatedMeta = nil
	}
	if len(removed) > 0 {
		sort.Strings(removed)
		revoke := base
		revoke.EventID = fmt.Sprintf("scope-remove-%x", identity[:16])
		if !matchesPrevious {
			revoke.EventID = fmt.Sprintf("%s%x", capturedScopeRevokePrefix, identity[:16])
		}
		revoke.Op, revoke.TargetNodes = model.OpRevokeDelete, removed
		revoke.BeforeData = make(map[string]any, len(cols))
		for _, col := range cols {
			revoke.BeforeData[col] = row[col]
		}
		events = append(events, storage.BatchCaptureItem{Event: &revoke, RowMeta: updatedMeta})
		updatedMeta = nil
	}
	if updatedMeta != nil {
		events = append(events, storage.BatchCaptureItem{RowMeta: updatedMeta})
	}
	return events
}
