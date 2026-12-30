package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/reconcile"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

type incomingEdgeContextKey struct{}

// WithIncomingEdge attaches an incoming SyncEdge ID to ctx for ApplyBatchForEdge.
func WithIncomingEdge(ctx context.Context, edgeID string) context.Context {
	if edgeID == "" {
		return ctx
	}
	return context.WithValue(ctx, incomingEdgeContextKey{}, edgeID)
}

func incomingEdgeFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if v, ok := ctx.Value(incomingEdgeContextKey{}).(string); ok {
		return v
	}
	return ""
}

// NodePriority returns this node's configured graph authority priority (0 in legacy Tree mode).
func (e *NodeEngine) NodePriority() int {
	e.cfgMu.RLock()
	defer e.cfgMu.RUnlock()
	if e.cfg != nil && e.cfg.IsGraphMode() && e.cfg.Graph != nil {
		if n, ok := e.cfg.Graph.GetNode(e.nodeID); ok && n != nil {
			return n.Priority
		}
	}
	return 0
}

// EdgeRulesFor returns the resolved outgoing EdgeTableRules for edgeID on this node.
func (e *NodeEngine) EdgeRulesFor(edgeID string) []*rules.EdgeTableRule {
	e.cfgMu.RLock()
	defer e.cfgMu.RUnlock()
	if e.cfg == nil || !e.cfg.IsGraphMode() {
		return nil
	}
	if e.graphOutEdgeRules != nil {
		if rs, ok := e.graphOutEdgeRules[edgeID]; ok {
			return rs
		}
	}
	if e.graphInEdgeRules != nil {
		if rs, ok := e.graphInEdgeRules[edgeID]; ok {
			return rs
		}
	}
	return nil
}

// hotReloadGraphConfig atomically activates a graph-mode ClusterConfig on this node:
//   - Compiles the UNION of all outgoing edges' source tables into a single lossless CDC capture rule set
//     (so each business table installs at most ONE trigger / binlog filter regardless of fan-out count).
//   - Skips CDC trigger reconfiguration when only pure canvas UI layout (Node.Position / SubgraphGroup) changed.
//   - Caches per-edge outgoing and incoming resolved EdgeTableRules for zero-overhead runtime dispatch.
func (e *NodeEngine) hotReloadGraphConfig(ctx context.Context, newCfg *model.ClusterConfig) error {
	if newCfg == nil || newCfg.Graph == nil {
		return errors.New("graph config and graph topology cannot be nil")
	}
	e.reloadMu.Lock()
	defer e.reloadMu.Unlock()

	e.cfgMu.RLock()
	curCfg := e.cfg
	prevSyncDigest := e.graphSyncDigest
	e.cfgMu.RUnlock()

	if newCfg.Version <= 0 {
		return fmt.Errorf("invalid config version %d", newCfg.Version)
	}
	if curCfg != nil && curCfg.Version > 0 && newCfg.Version < curCfg.Version {
		return fmt.Errorf("rejected stale config version v%d (current active version is v%d)", newCfg.Version, curCfg.Version)
	}

	// Capture raw incoming CaptureMode BEFORE graphCopy.Recompute() defaults empty values to trigger_outbox!
	var rawIncomingCaptureMode topology.CaptureMode
	if rawMe, ok := newCfg.Graph.GetNode(e.nodeID); ok && rawMe != nil {
		rawIncomingCaptureMode = rawMe.DB.CaptureMode
	}

	// Preserve local DB credentials and edge Bastion secrets in memory (remote pushes strip secrets).
	e.cfgMu.RLock()
	var prevLocalDB topology.DBConfig
	prevEdgeBastions := make(map[string]topology.BastionConfig)
	prevTreeBastions := make(map[string]topology.BastionConfig)
	if e.cfg != nil && e.cfg.Graph != nil {
		if prevMe, ok := e.cfg.Graph.GetNode(e.nodeID); ok && prevMe != nil {
			prevLocalDB = prevMe.DB
		}
		for eid, pe := range e.cfg.Graph.Edges {
			if pe != nil {
				prevEdgeBastions[eid] = pe.Bastion
			}
		}
	} else if e.cfg != nil && e.cfg.Topology != nil {
		if prevMe, ok := e.cfg.Topology.Get(e.nodeID); ok && prevMe != nil {
			prevLocalDB = prevMe.DB
		}
		for nid, pn := range e.cfg.Topology.Nodes {
			if pn != nil && pn.Bastion.Enabled {
				prevTreeBastions[nid] = pn.Bastion
			}
		}
	}
	e.cfgMu.RUnlock()

	graphCopy := newCfg.Graph.Clone()
	if curMe, ok := graphCopy.GetNode(e.nodeID); ok && curMe != nil && rawIncomingCaptureMode == "" && prevLocalDB.CaptureMode != "" {
		curMe.DB.CaptureMode = prevLocalDB.CaptureMode
	}
	if err := graphCopy.Recompute(); err != nil {
		return fmt.Errorf("invalid graph topology: %w", err)
	}

	tplsCopy := make([]*rules.RuleTemplate, 0, len(newCfg.RuleTemplates))
	for _, t := range newCfg.RuleTemplates {
		if t == nil {
			continue
		}
		cp := t.DeepCopy()
		for _, r := range cp.TableRules {
			r.Normalize()
		}
		tplsCopy = append(tplsCopy, cp)
	}
	bindingsCopy := make(map[string]*rules.EdgeRuleBinding, len(newCfg.EdgeBindings))
	for eid, b := range newCfg.EdgeBindings {
		if b == nil {
			continue
		}
		cp := b.DeepCopy()
		if cp.EdgeID == "" {
			cp.EdgeID = eid
		}
		for _, r := range cp.TableRules {
			r.Normalize()
		}
		bindingsCopy[eid] = cp
	}

	cfgCopy := &model.ClusterConfig{
		Version:       newCfg.Version,
		Mode:          "graph",
		Graph:         graphCopy,
		RuleTemplates: tplsCopy,
		EdgeBindings:  bindingsCopy,
	}

	if curMe, ok := cfgCopy.Graph.GetNode(e.nodeID); ok && curMe != nil {
		if rawIncomingCaptureMode == "" && prevLocalDB.CaptureMode != "" {
			curMe.DB.CaptureMode = prevLocalDB.CaptureMode
		}
		if curCfg != nil && curMe.DB.CaptureMode != "" {
			currentMode := prevLocalDB.CaptureMode
			if currentMode == "" {
				currentMode = e.capture.Mode()
			}
			if curMe.DB.CaptureMode != currentMode {
				return fmt.Errorf("changing capture_mode from %s to %s on %s requires updating the node startup configuration and restarting", currentMode, curMe.DB.CaptureMode, e.nodeID)
			}
		}
		if curMe.DB.DSN == "" && prevLocalDB.DSN != "" {
			curMe.DB.DSN = prevLocalDB.DSN
		}
		if curMe.DB.Schema == "" && prevLocalDB.Schema != "" {
			curMe.DB.Schema = prevLocalDB.Schema
		}
		if curMe.DB.MetaDB == "" && prevLocalDB.MetaDB != "" {
			curMe.DB.MetaDB = prevLocalDB.MetaDB
		}
		if curMe.DB.Driver == "" && prevLocalDB.Driver != "" {
			curMe.DB.Driver = prevLocalDB.Driver
		}
	}
	for eid, ce := range cfgCopy.Graph.Edges {
		if ce == nil {
			continue
		}
		if prevB, ok := prevEdgeBastions[eid]; ok {
			topology.PreserveBastionSecretsIfSameTarget(&ce.Bastion, &prevB)
		} else if len(prevTreeBastions) > 0 && ce.Bastion.Enabled {
			for _, endpointID := range []string{ce.SourceNodeID, ce.TargetNodeID} {
				if prevB, ok := prevTreeBastions[endpointID]; ok {
					topology.PreserveBastionSecretsIfSameTarget(&ce.Bastion, &prevB)
				}
			}
		}
	}

	// Build resolved outgoing & incoming edge rule maps and compile Union Capture Rules for local CDC.
	outEdgeRules := make(map[string][]*rules.EdgeTableRule)
	inEdgeRules := make(map[string][]*rules.EdgeTableRule)
	unionCaptureDecl := compileUnionCaptureRules(e.nodeID, cfgCopy, outEdgeRules, inEdgeRules)

	ruleMap, concreteRules, wildcards, skippedNoPK, autoIncWarn := e.expandRulesForLocalDB(ctx, unionCaptureDecl)

	newDigest := model.ComputeConfigDigest(cfgCopy)
	newSyncDigest := model.ComputeGraphSyncDigest(cfgCopy)

	if curCfg != nil && e.persistedCfgVersion.Load() > curCfg.Version {
		pending := e.persistedCfgVersion.Load()
		if cfgCopy.Version < pending {
			return fmt.Errorf("rejected stale config version v%d (v%d is persisted pending activation)", cfgCopy.Version, pending)
		}
		if cfgCopy.Version == pending {
			version, raw, found, err := e.db.LoadConfig(ctx, "cluster_config")
			if err != nil {
				return fmt.Errorf("load pending cluster config v%d: %w", pending, err)
			}
			var saved model.ClusterConfig
			if !found || version != pending || json.Unmarshal(raw, &saved) != nil || !saved.IsGraphMode() || saved.Graph == nil {
				return fmt.Errorf("pending cluster config v%d is invalid", pending)
			}
			if persistedDigest := model.ComputeConfigDigest(&saved); persistedDigest != newDigest {
				return &model.ConfigConflictError{NodeID: e.nodeID, Version: pending, ExistingDigest: persistedDigest, IncomingDigest: newDigest}
			}
		}
	}
	if curCfg != nil && curCfg.Version > 0 && cfgCopy.Version == curCfg.Version {
		curDigest := model.ComputeConfigDigest(curCfg)
		if curDigest == newDigest && e.persistedCfgVersion.Load() >= cfgCopy.Version {
			return nil
		}
		if curDigest != newDigest && !isInitialGraphEndpointBootstrap(curCfg, cfgCopy) {
			return &model.ConfigConflictError{
				NodeID:         e.nodeID,
				Version:        cfgCopy.Version,
				ExistingDigest: curDigest,
				IncomingDigest: newDigest,
			}
		}
	}

	raw, marshalErr := json.Marshal(cfgCopy)
	if marshalErr != nil {
		return fmt.Errorf("marshal graph cluster_config v%d on %s: %w", cfgCopy.Version, e.nodeID, marshalErr)
	}
	if saveErr := e.db.SaveConfig(ctx, "cluster_config", cfgCopy.Version, raw); saveErr != nil {
		return fmt.Errorf("persist graph cluster_config v%d on %s: %w", cfgCopy.Version, e.nodeID, saveErr)
	}

	e.captureMu.Lock()
	defer e.captureMu.Unlock()
	e.persistedCfgVersion.Store(cfgCopy.Version)

	layoutOnlyChange := curCfg != nil && curCfg.IsGraphMode() && prevSyncDigest != "" && prevSyncDigest == newSyncDigest
	if !layoutOnlyChange {
		if err := e.capture.Configure(ctx, e.db, concreteRules); err != nil {
			return fmt.Errorf("reconfigure capture plugin on %s: %w", e.nodeID, err)
		}
		e.syncBinlogMarkerMode()
	}

	activatedAt, err := e.persistConfigActivation(ctx, cfgCopy, newDigest)
	if err != nil {
		return err
	}

	// Reset checkpoints (and in-memory pullAckCache/peerEpochCache) for permanently deleted edges AND
	// anchor newly activated directed outgoing views (InitMode == from_now) BEFORE publishing e.cfg = cfgCopy
	// so concurrent syncOnceGraph / incoming /pull requests can never race and replay pre-edge history!
	if curCfg != nil && !layoutOnlyChange {
		prevActiveOut := make(map[string]bool)
		if curCfg.IsGraphMode() && curCfg.Graph != nil {
			for prevEdgeID := range curCfg.Graph.Edges {
				if _, stillExists := cfgCopy.Graph.Edges[prevEdgeID]; !stillExists {
					ck := storage.EdgeCheckpointKey(prevEdgeID)
					_ = e.SetSyncCheckpoint(ctx, ck, "push", 0)
					_ = e.SetSyncCheckpoint(ctx, ck, "pull", 0)
					e.ResetPeerPullAck(ctx, ck, 0)
					_ = e.SetSyncCheckpoint(ctx, ck, "pull_floor", 0)
					e.pullAckMu.Lock()
					delete(e.pullAckCache, ck)
					delete(e.pullAckGen, ck)
					e.pullAckMu.Unlock()
					e.peerEpochMu.Lock()
					delete(e.peerEpochCache, ck)
					e.peerEpochMu.Unlock()
				}
			}
			for _, pv := range curCfg.Graph.LogicalOutEdges(e.nodeID) {
				if pv.Edge != nil && pv.Edge.Enabled {
					prevActiveOut[pv.Edge.ID+"->"+pv.ToNodeID] = true
				}
			}
		}

		maxSeq, mErr := e.db.MaxOutboxSeq(ctx)
		prunedThrough, _ := e.OutboxPrunedThrough(ctx)
		anchorSeq := max(maxSeq, prunedThrough)
		if mErr == nil && anchorSeq > 0 {
			for _, outView := range cfgCopy.Graph.LogicalOutEdges(e.nodeID) {
				if outView.Edge == nil || !outView.Edge.Enabled {
					continue
				}
				if outView.Edge.InitMode != topology.EdgeInitFromNow && outView.Edge.InitMode != topology.EdgeInitSnapshotAndCDC {
					continue
				}
				if prevActiveOut[outView.Edge.ID+"->"+outView.ToNodeID] {
					continue
				}
				ck := storage.EdgeCheckpointKey(outView.Edge.ID)
				curPush, _ := e.db.GetCheckpoint(ctx, ck, "push")
				curPullAck, _ := e.db.GetCheckpoint(ctx, ck, "peer_pull_ack")
				curFloor, _ := e.db.GetCheckpoint(ctx, ck, "pull_floor")
				// NEVER overwrite checkpoints for an edge that has ALREADY synced previously
				// (e.g. temporarily paused and re-enabled), otherwise normal GC would silently
				// drop events created during the pause!
				if curPush > 0 || curPullAck > 0 || curFloor > 0 {
					continue
				}
				if cfgCopy.Graph.ShouldNodeDialEdge(e.nodeID, outView.Edge) {
					_ = e.SetSyncCheckpoint(ctx, ck, "push", anchorSeq)
				} else {
					_ = e.SetSyncCheckpoint(ctx, ck, "pull_floor", anchorSeq)
				}
			}
		}
	}

	inEdgeIDs := make([]string, 0, len(inEdgeRules))
	for id := range inEdgeRules {
		inEdgeIDs = append(inEdgeIDs, id)
	}
	sort.Strings(inEdgeIDs)

	e.cfgMu.Lock()
	if e.cfg != nil && e.cfg.Version > 0 && cfgCopy.Version < e.cfg.Version {
		curV := e.cfg.Version
		e.cfgMu.Unlock()
		return fmt.Errorf("rejected stale config version v%d (current active version is v%d)", cfgCopy.Version, curV)
	}
	e.cfg = cfgCopy
	e.ruleByTable = ruleMap
	e.wildcardRules = wildcards
	e.lookupTables = make(map[string]bool)
	e.graphOutEdgeRules = outEdgeRules
	e.graphInEdgeRules = inEdgeRules
	e.graphInEdgeIDs = inEdgeIDs
	e.graphSyncDigest = newSyncDigest
	e.configDigest = newDigest
	e.configActivatedAt = activatedAt
	e.cfgMu.Unlock()
	if !layoutOnlyChange {
		e.clearPullFloorCache()
	}

	if len(ruleMap) > 0 || len(wildcards) > 0 || len(inEdgeRules) > 0 {
		e.rawCapturePausedNoRules.Store(false)
	} else if e.capture != nil && e.capture.Mode() == topology.CaptureTriggerOutbox {
		e.rawCapturePausedNoRules.Store(true)
	}

	e.schemaMu.Lock()
	e.skippedNoPK = skippedNoPK
	e.autoIncWarnTables = autoIncWarn
	e.schemaMu.Unlock()
	if !layoutOnlyChange {
		e.seedKnownSchemas(ctx, concreteRules)
		e.InvalidateSchemaCache()
	}
	e.openHistoryGaps.Store(int64(storage.CountOpenHistoryGaps(ctx, e.db)))
	return nil
}

func isInitialGraphEndpointBootstrap(cur, next *model.ClusterConfig) bool {
	if cur == nil || next == nil || !cur.IsGraphMode() || !next.IsGraphMode() || cur.Graph == nil || next.Graph == nil {
		return false
	}
	if len(cur.Graph.Nodes) != len(next.Graph.Nodes) {
		return false
	}
	hadEmpty := false
	masked := &model.ClusterConfig{
		Version:       next.Version,
		Mode:          "graph",
		Graph:         next.Graph.Clone(),
		RuleTemplates: next.RuleTemplates,
		EdgeBindings:  next.EdgeBindings,
	}
	for id, cn := range cur.Graph.Nodes {
		nn, ok := masked.Graph.Nodes[id]
		if !ok || cn == nil || nn == nil {
			return false
		}
		if cn.Endpoint == "" && nn.Endpoint != "" {
			nn.Endpoint = ""
			hadEmpty = true
		}
	}
	return hadEmpty && model.ComputeConfigDigest(cur) == model.ComputeConfigDigest(masked)
}

// compileUnionCaptureRules builds the lossless local CDC capture rule union across all outgoing edges of nodeID,
// while populating outEdgeRules and inEdgeRules caches.
// CRITICAL: Local capture NEVER applies per-edge row filters or destructive column exclusion so a single
// _sync_outbox event can feed N heterogeneous outgoing edges without multiplying triggers or disk writes.
func compileUnionCaptureRules(
	nodeID string,
	cfg *model.ClusterConfig,
	outEdgeRules map[string][]*rules.EdgeTableRule,
	inEdgeRules map[string][]*rules.EdgeTableRule,
) []*rules.SyncRule {
	if cfg == nil || cfg.Graph == nil {
		return nil
	}

	// 1. Resolve incoming edge rules (used by ApplyBatchForEdge on the receiver)
	for _, inView := range cfg.Graph.LogicalInEdges(nodeID) {
		if inView.Edge == nil || !inView.Edge.Enabled {
			continue
		}
		eff := rules.ResolveEffectiveEdgeRules(inView.Edge, cfg.RuleTemplates, cfg.EdgeBindings)
		inEdgeRules[inView.Edge.ID] = eff
	}

	// 2. Resolve outgoing edge rules and merge into a lossless per-source-table capture union
	unionBySource := make(map[string]*rules.SyncRule)
	var order []string

	for _, outView := range cfg.Graph.LogicalOutEdges(nodeID) {
		if outView.Edge == nil || !outView.Edge.Enabled {
			continue
		}
		eff := rules.ResolveEffectiveEdgeRules(outView.Edge, cfg.RuleTemplates, cfg.EdgeBindings)
		outEdgeRules[outView.Edge.ID] = eff
		for _, er := range eff {
			if er == nil || !er.Enabled || er.SourceTable == "" {
				continue
			}
			key := er.SourceTable
			dir := rules.DirectionUpOnly
			if outView.Edge.Bidirectional {
				dir = rules.DirectionBidirectional
			}
			effectiveSyncDDL := er.SyncDDL && (er.TargetTable == "" || er.TargetTable == er.SourceTable)
			existing, exists := unionBySource[key]
			if !exists {
				sr := &rules.SyncRule{
					ID:                   "union:" + key,
					Name:                 "Union capture for " + key,
					TableName:            key,
					ExcludeTables:        append([]string(nil), er.ExcludeTables...),
					Enabled:              true,
					PrimaryKey:           er.PrimaryKey,
					ScopeType:            rules.ScopeBroadcast,
					Direction:            dir,
					ConflictStrategy:     er.ConflictStrategy,
					SchemaMismatchPolicy: er.SchemaMismatchPolicy,
					SyncDDL:              effectiveSyncDDL,
					AutoDiscover:         er.AutoDiscover,
				}
				// Wildcard rules keep PrimaryKey empty for auto-detection; concrete rules default to "id" if unset.
				sr.Normalize()
				unionBySource[key] = sr
				order = append(order, key)
			} else {
				// Preserve broadest capability across all outgoing edges sharing this source table:
				if dir == rules.DirectionBidirectional {
					existing.Direction = rules.DirectionBidirectional
				}
				if er.ConflictStrategy == rules.ConflictFieldMerge {
					existing.ConflictStrategy = rules.ConflictFieldMerge
				}
				if effectiveSyncDDL {
					existing.SyncDDL = true
				}
				if er.AutoDiscover {
					existing.AutoDiscover = true
				}
				if (existing.PrimaryKey == "" || existing.PrimaryKey == "id") && er.PrimaryKey != "" && er.PrimaryKey != "id" {
					existing.PrimaryKey = er.PrimaryKey
				}
				// For ExcludeTables intersection: only exclude a table if ALL edges sharing this wildcard exclude it.
				if len(existing.ExcludeTables) > 0 {
					if len(er.ExcludeTables) == 0 {
						existing.ExcludeTables = nil
					} else {
						otherEx := make(map[string]bool, len(er.ExcludeTables))
						for _, ex := range er.ExcludeTables {
							otherEx[ex] = true
						}
						var inter []string
						for _, ex := range existing.ExcludeTables {
							if otherEx[ex] {
								inter = append(inter, ex)
							}
						}
						existing.ExcludeTables = inter
					}
				}
			}
		}
	}

	// Propagate FIELD_MERGE from incoming edges FIRST (before wildcard-to-concrete capability propagation)
	// so newly materialized concrete rules inherit SyncDDL/AutoDiscover/Bidirectional from ALL matching wildcards,
	// and overlapping wildcards (e.g. incoming `biz_*` FIELD_MERGE + outgoing `*` HLC_LWW) preserve FIELD_MERGE!
	for _, inRules := range inEdgeRules {
		for _, er := range inRules {
			if er == nil || !er.Enabled || er.ConflictStrategy != rules.ConflictFieldMerge {
				continue
			}
			inTarget := er.EffectiveTargetTable(er.SourceTable)
			for _, k := range order {
				sr := unionBySource[k]
				if sr == nil {
					continue
				}
				if !sr.IsWildcard() && er.MatchesTargetTable(sr.TableName) {
					sr.ConflictStrategy = rules.ConflictFieldMerge
				} else if sr.IsWildcard() {
					if er.SourceTable == sr.TableName || er.SourceTable == "*" {
						sr.ConflictStrategy = rules.ConflictFieldMerge
					} else if er.IsWildcard() {
						// Overlapping incoming wildcard (e.g. `biz_*`) with outgoing wildcard (`*`):
						// materialize a union wildcard rule for er.SourceTable with FIELD_MERGE so matching tables keep ColStamps.
						if _, exists := unionBySource[er.SourceTable]; !exists {
							cp := sr.DeepCopy()
							cp.ID = "union:" + er.SourceTable
							cp.Name = "Union capture for " + er.SourceTable
							cp.TableName = er.SourceTable
							cp.ExcludeTables = append([]string(nil), sr.ExcludeTables...)
							if cp.PrimaryKey == "" {
								cp.PrimaryKey = er.EffectiveTargetPKFor("")
							}
							cp.ConflictStrategy = rules.ConflictFieldMerge
							cp.Normalize()
							unionBySource[er.SourceTable] = cp
							order = append(order, er.SourceTable)
						} else {
							unionBySource[er.SourceTable].ConflictStrategy = rules.ConflictFieldMerge
						}
					} else if inTarget != "" && sr.MatchesTable(inTarget) {
						// Materialize a concrete FIELD_MERGE union rule when an incoming concrete FIELD_MERGE table
						// is matched by an outgoing wildcard (e.g. incoming `orders` + outgoing `*`).
						if _, exists := unionBySource[inTarget]; !exists {
							cp := sr.DeepCopy()
							cp.ID = "union:" + inTarget
							cp.Name = "Union capture for " + inTarget
							cp.TableName = inTarget
							cp.ExcludeTables = nil
							if cp.PrimaryKey == "" {
								cp.PrimaryKey = er.EffectiveTargetPKFor("")
							}
							cp.ConflictStrategy = rules.ConflictFieldMerge
							cp.Normalize()
							unionBySource[inTarget] = cp
							order = append(order, inTarget)
						} else {
							unionBySource[inTarget].ConflictStrategy = rules.ConflictFieldMerge
						}
					}
				}
			}
		}
	}

	// Propagate broadest capabilities (FIELD_MERGE ColStamps, SyncDDL, AutoDiscover, Bidirectional)
	// from matching wildcard union rules into concrete union rules so concrete rules on another edge
	// (including newly materialized FIELD_MERGE rules above) never strip ColStamps or SyncDDL!
	var wildcardUnions []*rules.SyncRule
	for _, k := range order {
		if sr := unionBySource[k]; sr != nil && sr.IsWildcard() {
			wildcardUnions = append(wildcardUnions, sr)
		}
	}
	if len(wildcardUnions) > 0 {
		for _, k := range order {
			sr := unionBySource[k]
			if sr == nil || sr.IsWildcard() {
				continue
			}
			for _, wr := range wildcardUnions {
				if !wr.MatchesTable(sr.TableName) {
					continue
				}
				if wr.ConflictStrategy == rules.ConflictFieldMerge {
					sr.ConflictStrategy = rules.ConflictFieldMerge
				}
				if wr.SyncDDL {
					sr.SyncDDL = true
				}
				if wr.AutoDiscover {
					sr.AutoDiscover = true
				}
				if wr.Direction == rules.DirectionBidirectional {
					sr.Direction = rules.DirectionBidirectional
				}
			}
		}
	}

	// Deterministic ordering: concrete rules first (sorted), then wildcards by descending specificity ("biz_*" before "*")
	// so broader wildcards like "*" NEVER shadow narrower wildcards like "biz_*"!
	sort.SliceStable(order, func(i, j int) bool {
		ri, rj := unionBySource[order[i]], unionBySource[order[j]]
		wi, wj := ri.IsWildcard(), rj.IsWildcard()
		if wi != wj {
			return !wi
		}
		if wi && wj {
			si, sj := rules.WildcardSpecificity(ri.TableName), rules.WildcardSpecificity(rj.TableName)
			if si != sj {
				return si > sj
			}
		}
		return order[i] < order[j]
	})
	out := make([]*rules.SyncRule, 0, len(order))
	for _, k := range order {
		out = append(out, unionBySource[k])
	}
	return out
}

// ProjectEventForEdge evaluates whether raw outbox event `evt` should be dispatched over `edgeID`
// from this node to `targetNodeID`, applying loop guards, RelayPolicy, edge-level row filtering
// (including dynamic filter-exit REVOKE_DELETE synthesis), column projection/masking/mapping,
// target table renaming, and EventID identity preservation vs deterministic edge derivation.
func (e *NodeEngine) ProjectEventForEdge(cfg *model.ClusterConfig, edgeID, targetNodeID string, evt model.SyncEvent) (model.SyncEvent, bool) {
	return e.projectEventForEdge(cfg, edgeID, targetNodeID, evt, false)
}

func (e *NodeEngine) projectEventForEdge(cfg *model.ClusterConfig, edgeID, targetNodeID string, evt model.SyncEvent, allowDisabled bool) (model.SyncEvent, bool) {
	if cfg == nil || !cfg.IsGraphMode() || cfg.Graph == nil {
		return model.SyncEvent{}, false
	}
	edge, ok := cfg.Graph.GetEdge(edgeID)
	if !ok || edge == nil || (!allowDisabled && !edge.Enabled) {
		return model.SyncEvent{}, false
	}
	// Verify direction is permitted on this edge
	canFlow := (edge.SourceNodeID == e.nodeID && edge.TargetNodeID == targetNodeID) ||
		(edge.Bidirectional && edge.TargetNodeID == e.nodeID && edge.SourceNodeID == targetNodeID)
	if !canFlow {
		return model.SyncEvent{}, false
	}

	// 1. Multi-layer loop prevention (never bounce back to self, origin, sender, incoming edge, or visited hops)
	if targetNodeID == "" || targetNodeID == e.nodeID || targetNodeID == evt.OriginNodeID || targetNodeID == evt.ReceivedFrom {
		return model.SyncEvent{}, false
	}
	if evt.SourceEdgeID != "" && evt.SourceEdgeID == edge.ID {
		return model.SyncEvent{}, false
	}
	if len(evt.Hops) > 0 {
		maxHops := len(cfg.Graph.Nodes) + 4
		if len(evt.Hops) >= maxHops {
			return model.SyncEvent{}, false
		}
		if slices.Contains(evt.Hops, targetNodeID) {
			return model.SyncEvent{}, false
		}
	}

	// 2. Explicit RelayPolicy enforcement for relayed events (OriginNodeID != local node)
	if evt.OriginNodeID != "" && evt.OriginNodeID != e.nodeID {
		switch edge.RelayPolicy {
		case topology.RelayLocalOnly:
			return model.SyncEvent{}, false
		case topology.RelayFromEdges:
			if evt.SourceEdgeID == "" || !slices.Contains(edge.RelayFromEdgeIDs, evt.SourceEdgeID) {
				return model.SyncEvent{}, false
			}
		default: // RelayAll
		}
	}

	// 3. Explicit targeted event routing (e.g. targeted REVOKE_DELETE / REPAIR_UPSERT)
	if len(evt.TargetNodes) > 0 && !slices.Contains(evt.TargetNodes, targetNodeID) {
		return model.SyncEvent{}, false
	}

	// 4. Resolve EdgeTableRule for this source table
	edgeRules := e.EdgeRulesFor(edge.ID)
	if len(edgeRules) == 0 {
		edgeRules = rules.ResolveEffectiveEdgeRules(edge, cfg.RuleTemplates, cfg.EdgeBindings)
	}
	edgeRule, matched := rules.MatchEdgeTableRule(edgeRules, evt.TableName)
	if !matched || edgeRule == nil || !edgeRule.Enabled {
		return model.SyncEvent{}, false
	}

	// 5. DDL events: only forward when SyncDDL is enabled on this edge's rule and table is not renamed
	if evt.Op == model.OpDDL {
		if !edgeRule.SyncDDL || (edgeRule.TargetTable != "" && edgeRule.TargetTable != evt.TableName) {
			return model.SyncEvent{}, false
		}
		out := evt
		out.EdgeID = edge.ID
		return out, true
	}

	// 6. Edge-level RowFilter evaluation + dynamic filter-exit REVOKE_DELETE / filter-entry INSERT promotion
	hasFilters := len(edgeRule.RowFilters) > 0
	beforeMatched := evt.BeforeData != nil && edgeRule.MatchesRow(evt.BeforeData)
	afterMatched := evt.AfterData != nil && edgeRule.MatchesRow(evt.AfterData)

	out := evt
	out.EdgeID = edge.ID
	synthesizedRevoke := false

	switch evt.Op {
	case model.OpDelete:
		if hasFilters && evt.BeforeData != nil && !beforeMatched {
			return model.SyncEvent{}, false
		}
	case model.OpRevokeDelete:
		// Always propagate explicit revokes along matching edges
	case model.OpRepairUpsert:
		if hasFilters && evt.AfterData != nil && !afterMatched {
			// If a manual conflict resolution or repair produced a row that does not match this edge's
			// filter (e.g. KEEP_LOCAL status='DRAFT'), synthesize REVOKE_DELETE so peers drop any stale copy.
			// Preserve BOTH source PK columns AND any source columns required by composite TargetPrimaryKey
			// (reverse-mapped through ColumnMapping) while dropping unrelated columns (like status).
			out.Op = model.OpRevokeDelete
			beforeImg := primaryKeyImage(evt.PKColumn, evt.AfterData)
			if edgeRule.TargetPrimaryKey != "" && evt.AfterData != nil {
				revMap := make(map[string]string, len(edgeRule.ColumnMapping))
				for src, dst := range edgeRule.ColumnMapping {
					if td := strings.TrimSpace(dst); td != "" {
						revMap[td] = src
					}
				}
				if beforeImg == nil {
					beforeImg = make(map[string]any)
				}
				for _, tcol := range splitTrimmedCSV(edgeRule.TargetPrimaryKey) {
					srcCol := tcol
					if orig, ok := revMap[tcol]; ok {
						srcCol = orig
					}
					if v, ok := evt.AfterData[srcCol]; ok {
						beforeImg[srcCol] = v
					}
				}
			}
			out.BeforeData = beforeImg
			out.AfterData = nil
			out.ChangedCols = nil
			synthesizedRevoke = true
		}
	case model.OpUpdate:
		if !hasFilters {
			// Without RowFilters, NEVER promote WatermarkPoll (BeforeData == nil) updates to OpInsert,
			// preserving ChangedCols / per-column FIELD_MERGE safety!
		} else if beforeMatched && !afterMatched {
			// Row exited this edge's filter predicate -> synthesize an edge-scoped REVOKE_DELETE!
			out.Op = model.OpRevokeDelete
			out.AfterData = nil
			out.ChangedCols = nil
			synthesizedRevoke = true
		} else if !beforeMatched && afterMatched {
			// Row entered this edge's filter predicate -> promote to full INSERT
			out.Op = model.OpInsert
		} else if !beforeMatched && !afterMatched {
			return model.SyncEvent{}, false
		}
	default: // INSERT
		if hasFilters && !afterMatched {
			return model.SyncEvent{}, false
		}
	}

	// 7. Column projection, deterministic masking/constants/SOURCE_NODE_TAG, column renaming & target table mapping
	origTable := evt.TableName
	// Always tag SOURCE_NODE_TAG with the sending edge endpoint (e.nodeID == edge.SourceNodeID) so
	// every Fan-In edge owns a strictly disjoint partition in target and matches CompareEdge/RepairEdge 1:1.
	sourceTag := e.nodeID
	var projBefore, projAfter map[string]any
	targetTable := edgeRule.EffectiveTargetTable(origTable)
	losslessPassThrough := len(edgeRule.IncludeColumns) == 0 && len(edgeRule.ExcludeColumns) == 0 &&
		len(edgeRule.ColumnTransforms) == 0 && len(edgeRule.ColumnMapping) == 0
	if losslessPassThrough {
		projBefore = out.BeforeData
		projAfter = out.AfterData
	} else {
		if out.BeforeData != nil {
			projBefore, targetTable = rules.ProjectAndTransformRowWithPK(edgeRule, out.BeforeData, origTable, sourceTag, evt.PKColumn)
		}
		if out.AfterData != nil {
			projAfter, targetTable = rules.ProjectAndTransformRowWithPK(edgeRule, out.AfterData, origTable, sourceTag, evt.PKColumn)
		}
	}

	// Skip no-op updates where only excluded columns changed on this edge
	if out.Op == model.OpUpdate && (beforeMatched || !hasFilters) && projBefore != nil && projAfter != nil {
		if losslessPassThrough && len(out.ChangedCols) > 0 {
			// Lossless pass-through preserves exact columns and precomputed ChangedCols without re-diffing.
		} else {
			changed := diffColumns(projBefore, projAfter)
			if len(changed) == 0 {
				return model.SyncEvent{}, false
			}
			out.ChangedCols = changed
		}
	} else if out.Op == model.OpUpdate && projBefore == nil && projAfter != nil && len(out.ChangedCols) > 0 {
		// Remap & filter ChangedCols for WatermarkPoll / partial updates without BeforeData
		// so ColumnMapping renames and ExcludeColumns never leave stale source column names in ChangedCols.
		remapped := make([]string, 0, len(out.ChangedCols))
		seenCol := make(map[string]bool, len(out.ChangedCols))
		for _, col := range out.ChangedCols {
			dst := col
			if mapped, ok := edgeRule.ColumnMapping[col]; ok && strings.TrimSpace(mapped) != "" {
				dst = strings.TrimSpace(mapped)
			}
			if _, present := projAfter[dst]; present && !seenCol[dst] {
				seenCol[dst] = true
				remapped = append(remapped, dst)
			}
		}
		if len(remapped) == 0 {
			return model.SyncEvent{}, false
		}
		out.ChangedCols = remapped
	} else if out.Op == model.OpInsert && projAfter != nil {
		out.ChangedCols = allKeys(projAfter)
	}

	out.BeforeData = projBefore
	out.AfterData = projAfter
	out.TableName = targetTable
	// Always stamp SourceTable so receiver MatchEdgeTargetRuleForSource can distinguish same-named wildcard
	// events from unrelated disabled/enabled concrete rename rules (e.g. orders_legacy -> orders).
	out.SourceTable = origTable

	// Recompute target PK column & value if column mapping or composite TargetPrimaryKey (e.g. SOURCE_NODE_TAG) is used.
	// Use EffectiveTargetPKFor(evt.PKColumn) so wildcard rules with non-"id" PKs + ColumnMapping never clobber PKColumn to "id".
	if edgeRule.TargetPrimaryKey != "" || len(edgeRule.ColumnMapping) > 0 {
		targetPKCol := edgeRule.EffectiveTargetPKFor(evt.PKColumn)
		if targetPKCol != "" {
			out.PKColumn = targetPKCol
			img := projAfter
			if out.Op == model.OpDelete || out.Op == model.OpRevokeDelete {
				img = projBefore
				if img == nil && evt.PKValue != "" {
					// Reconstruct synthetic PK image from evt.PKColumn/PKValue + transforms (e.g. SOURCE_NODE_TAG)
					srcPKCols := splitTrimmedCSV(evt.PKColumn)
					if vals, err := storage.SplitPKValue(evt.PKValue, srcPKCols); err == nil && len(vals) == len(srcPKCols) {
						synth := make(map[string]any, len(srcPKCols))
						for i, c := range srcPKCols {
							synth[c] = vals[i]
						}
						img, _ = rules.ProjectAndTransformRowWithPK(edgeRule, synth, origTable, sourceTag, evt.PKColumn)
						out.BeforeData = img
					}
				}
			}
			if img != nil {
				// Only overwrite PKValue when all target PK columns are non-nil in img
				tCols := splitTrimmedCSV(targetPKCol)
				allPresent := len(tCols) > 0
				for _, c := range tCols {
					if v, ok := img[c]; !ok || v == nil {
						allPresent = false
						break
					}
				}
				if allPresent {
					if pk := reconcile.ExtractPKValue(img, targetPKCol); pk != "" {
						out.PKValue = pk
					}
				}
			}
		}
	}

	// 8. EventID identity preservation vs deterministic edge/projection derivation:
	// - Lossless pass-through edges MUST keep the original EventID intact so Diamond Merges and
	//   multi-hop lossless cycles deduplicate cleanly in _sync_applied_events!
	// - Mutating/renamed/synthesized-revoke edges MUST derive a deterministic edge-scoped EventID so
	//   two distinct transforms of the same source row never collide on receiver _sync_applied_events!
	// - Unidirectional column-pruned edges (IncludeColumns / ExcludeColumns) derive a projection-signature
	//   EventID so identical-projection paths still deduplicate while divergent-projection diamonds merge cleanly!
	if synthesizedRevoke {
		out.EventID = deriveEdgeEventID("edge-revoke", edge.ID, evt.EventID)
	} else if edgeRule.IsMutatingOrLossy() {
		out.EventID = deriveEdgeEventID("edge", edge.ID, evt.EventID)
	} else if !edge.Bidirectional && (len(edgeRule.IncludeColumns) > 0 || len(edgeRule.ExcludeColumns) > 0) {
		if sig := rules.ProjectionSignature(edgeRule); sig != "" {
			out.EventID = deriveEdgeEventID("edge-proj", sig, evt.EventID)
		}
	}

	return out, true
}

func deriveEdgeEventID(prefix, edgeID, origEventID string) string {
	sum := sha256.Sum256([]byte(prefix + "\x00" + edgeID + "\x00" + origEventID))
	return fmt.Sprintf("%s-%s", prefix, hex.EncodeToString(sum[:16]))
}

// PullForEdge captures pending local changes and scans _sync_outbox after afterSeq,
// projecting and filtering events specifically for edgeID -> peerNodeID.
func (e *NodeEngine) PullForEdge(ctx context.Context, edgeID, peerNodeID string, afterSeq int64, limit int) (*model.PullResponse, error) {
	if _, err := e.CaptureLocalChanges(ctx, 500); err != nil && e.CaptureMode() == topology.CaptureMySQLBinlog {
		return nil, err
	}
	return e.readOutboxForEdge(ctx, edgeID, peerNodeID, afterSeq, limit)
}

// ReadPushBatchForEdge drains committed trigger outbox events for edgeID ahead of polling new local writes.
func (e *NodeEngine) ReadPushBatchForEdge(ctx context.Context, edgeID, peerNodeID string, afterSeq int64, limit int) (*model.PullResponse, error) {
	cfg := e.Config()
	if e.CaptureMode() == topology.CaptureTriggerOutbox && cfg != nil && e.PersistedConfigVersion() <= cfg.Version {
		batch, err := e.readOutboxForEdge(ctx, edgeID, peerNodeID, afterSeq, limit)
		if err != nil {
			return batch, err
		}
		if (batch.CursorReset || batch.LastSeqID != afterSeq) && e.Config() == cfg && e.PersistedConfigVersion() <= cfg.Version {
			return batch, nil
		}
	}
	return e.PullForEdge(ctx, edgeID, peerNodeID, afterSeq, limit)
}

func (e *NodeEngine) getCachedPullFloor(ctx context.Context, ck string) (int64, error) {
	e.pullFloorMu.RLock()
	if e.pullFloorCache != nil {
		if v, ok := e.pullFloorCache[ck]; ok {
			e.pullFloorMu.RUnlock()
			return v, nil
		}
	}
	e.pullFloorMu.RUnlock()

	floor, err := e.db.GetCheckpoint(ctx, ck, "pull_floor")
	if err != nil {
		return 0, err
	}
	e.pullFloorMu.Lock()
	if e.pullFloorCache == nil {
		e.pullFloorCache = make(map[string]int64)
	}
	e.pullFloorCache[ck] = floor
	e.pullFloorMu.Unlock()
	return floor, nil
}

func (e *NodeEngine) setCachedPullFloor(ck string, floor int64) {
	e.pullFloorMu.Lock()
	if e.pullFloorCache == nil {
		e.pullFloorCache = make(map[string]int64)
	}
	e.pullFloorCache[ck] = floor
	e.pullFloorMu.Unlock()
}

func (e *NodeEngine) clearPullFloorCache() {
	e.pullFloorMu.Lock()
	e.pullFloorCache = nil
	e.pullFloorMu.Unlock()
}

func (e *NodeEngine) readOutboxForEdge(ctx context.Context, edgeID, peerNodeID string, afterSeq int64, limit int) (*model.PullResponse, error) {
	if limit <= 0 {
		limit = 200
	}
	cfg := e.Config()
	if cfg == nil || !cfg.IsGraphMode() || cfg.Graph == nil {
		return &model.PullResponse{FromNodeID: e.nodeID, EdgeID: edgeID, NodeEpoch: e.nodeEpoch, LastSeqID: afterSeq}, nil
	}
	// Honor from_now pull_floor on a newly added edge's initial pull (afterSeq == 0) so pre-edge history is skipped cleanly,
	// even if GC already emptied _sync_outbox (compare against max(maxSeqNow, prunedThrough)).
	// Uses in-memory pullFloorCache so steady-state polls (cached == 0) execute ZERO extra DB queries!
	if edgeID != "" {
		ck := storage.EdgeCheckpointKey(edgeID)
		floor, fErr := e.getCachedPullFloor(ctx, ck)
		if fErr != nil {
			if afterSeq == 0 {
				return nil, fmt.Errorf("read pull_floor for edge %s: %w", edgeID, fErr)
			}
		} else if floor > 0 {
			if afterSeq == 0 {
				maxSeqNow, mErr := e.db.MaxOutboxSeq(ctx)
				prunedThrough, _ := e.OutboxPrunedThrough(ctx)
				bound := max(maxSeqNow, prunedThrough)
				if mErr == nil {
					if floor <= bound {
						afterSeq = floor
					} else {
						// Stale pull_floor exceeds the rebuilt/truncated outbox ceiling: clear it immediately
						// so outboxConfirmationGraph never counts unpulled new rows as confirmed for GC!
						_ = e.SetSyncCheckpoint(ctx, ck, "pull_floor", 0)
					}
				}
			} else if afterSeq >= floor {
				_ = e.SetSyncCheckpoint(ctx, ck, "pull_floor", 0)
			}
		}
	}
	rawEvents, effectiveAfterSeq, maxSeq, cursorReset, idle, err := e.readRawOutboxWindow(ctx, "edge:"+edgeID, afterSeq, limit)
	if err != nil {
		return nil, err
	}
	if idle {
		return &model.PullResponse{
			FromNodeID:   e.nodeID,
			EdgeID:       edgeID,
			NodeEpoch:    e.nodeEpoch,
			LastSeqID:    effectiveAfterSeq,
			MaxOutboxSeq: maxSeq,
		}, nil
	}

	lastSeq := effectiveAfterSeq
	filtered := make([]model.SyncEvent, 0, len(rawEvents))
	stoppedEarly := false
	for _, evt := range rawEvents {
		if evt.ConfigVersion > cfg.Version {
			stoppedEarly = true
			break
		}
		if evt.SeqID > lastSeq {
			lastSeq = evt.SeqID
		}
		if projEvt, ok := e.ProjectEventForEdge(cfg, edgeID, peerNodeID, evt); ok {
			filtered = append(filtered, projEvt)
		}
	}
	return &model.PullResponse{
		FromNodeID:   e.nodeID,
		EdgeID:       edgeID,
		NodeEpoch:    e.nodeEpoch,
		Events:       filtered,
		LastSeqID:    lastSeq,
		MaxOutboxSeq: maxSeq,
		CursorReset:  cursorReset,
		HasMore:      !stoppedEarly && len(rawEvents) >= limit,
	}, nil
}

// readRawOutboxWindow encapsulates the shared MVCC gap-free + hot outboxRing + stale-cursor auto-rewind scan.
func (e *NodeEngine) readRawOutboxWindow(ctx context.Context, consumerLabel string, afterSeq int64, limit int) (rawEvents []model.SyncEvent, effectiveAfterSeq int64, maxSeq int64, cursorReset bool, idle bool, err error) {
	genBeforeMax, waitersBeforeMax := e.outboxWriters.Snapshot()
	var maxErr error
	maxSeq, maxErr = e.db.MaxOutboxSeq(ctx)
	effectiveAfterSeq = afterSeq
	if maxErr == nil && afterSeq > 0 && maxSeq > 0 && afterSeq > maxSeq {
		effectiveAfterSeq = 0
		cursorReset = true
		e.outboxRing.Reset()
	}
	if maxErr == nil && !cursorReset && effectiveAfterSeq == maxSeq && len(waitersBeforeMax) == 0 {
		genAfterMax, waitersAfterMax := e.outboxWriters.Snapshot()
		if len(waitersAfterMax) == 0 && genAfterMax == genBeforeMax {
			return nil, effectiveAfterSeq, maxSeq, false, true, nil
		}
	}

	genBefore, waitersBefore := e.outboxWriters.Snapshot()
	// Detect outbox truncation/restore even when afterSeq <= maxSeq (e.g. afterSeq=0 after TRUNCATE reset seq_id):
	// if ring.MaxSeq() > maxSeq with zero overlapping writers, invalidate the stale ring before serving!
	if maxErr == nil && len(waitersBefore) == 0 && e.outboxRing.MaxSeq() > maxSeq {
		genCheck, wCheck := e.outboxWriters.Snapshot()
		if len(wCheck) == 0 && genCheck == genBefore {
			e.outboxRing.Reset()
		}
	}
	ringHit := false
	if maxErr == nil && !cursorReset && len(waitersBefore) == 0 && maxSeq > effectiveAfterSeq {
		if cached, ok := e.outboxRing.FetchContiguous(effectiveAfterSeq, limit, maxSeq); ok {
			genAfterRing, waitersAfterRing := e.outboxWriters.Snapshot()
			if len(waitersAfterRing) == 0 && genAfterRing == genBefore {
				rawEvents = cached
				ringHit = true
			}
		}
	}
	if !ringHit {
		rawEvents, err = e.db.FetchOutboxAfter(ctx, effectiveAfterSeq, limit)
		if err != nil {
			return nil, effectiveAfterSeq, maxSeq, cursorReset, false, err
		}
		genAfter, waitersAfter := e.outboxWriters.Snapshot()
		if len(rawEvents) > 0 && (len(waitersBefore) > 0 || len(waitersAfter) > 0 || genAfter != genBefore) {
			maxSeenSeq := rawEvents[len(rawEvents)-1].SeqID
			seenWaiter := make(map[chan struct{}]struct{}, len(waitersBefore)+len(waitersAfter))
			for _, list := range [][]chan struct{}{waitersBefore, waitersAfter} {
				for _, ch := range list {
					if _, dup := seenWaiter[ch]; dup {
						continue
					}
					seenWaiter[ch] = struct{}{}
					select {
					case <-ch:
					case <-ctx.Done():
						return nil, effectiveAfterSeq, maxSeq, cursorReset, false, ctx.Err()
					}
				}
			}
			if rangeDB, ok := e.db.(storage.OutboxRangeAdapter); ok {
				reRead, rErr := rangeDB.FetchOutboxRange(ctx, effectiveAfterSeq, maxSeenSeq)
				if rErr != nil {
					return nil, effectiveAfterSeq, maxSeq, cursorReset, false, fmt.Errorf("mvcc gap-free outbox re-read for %s (%d, %d]: %w", consumerLabel, effectiveAfterSeq, maxSeenSeq, rErr)
				}
				if len(reRead) > limit {
					reRead = reRead[:limit]
				}
				rawEvents = reRead
			}
		}
	}
	return rawEvents, effectiveAfterSeq, maxSeq, cursorReset, false, nil
}

// ApplyBatchForEdge applies a batch of events received along incoming graph edge `edgeID`.
func (e *NodeEngine) ApplyBatchForEdge(ctx context.Context, fromNodeID, edgeID string, events []model.SyncEvent) (*model.PushResponse, error) {
	if edgeID != "" {
		for i := range events {
			if events[i].EdgeID == "" {
				events[i].EdgeID = edgeID
			}
		}
	}
	return e.ApplyBatch(WithIncomingEdge(ctx, edgeID), fromNodeID, events)
}

// resolveApplyRule resolves the effective SyncRule for an incoming event in either Tree or Graph mode.
// SECURITY: When edgeID is explicitly supplied in Graph mode, ONLY rules bound to that exact incoming edge
// are matched — never falling back to unrelated edges or outgoing rules so disconnected subgraphs cannot inject rows!
func (e *NodeEngine) resolveApplyRule(ctx context.Context, cfg *model.ClusterConfig, evt model.SyncEvent) (*rules.SyncRule, bool) {
	if cfg == nil || !cfg.IsGraphMode() {
		return e.GetRule(evt.TableName)
	}
	edgeID := incomingEdgeFromContext(ctx)
	if edgeID == "" {
		edgeID = evt.EdgeID
	}

	e.cfgMu.RLock()
	inMap := e.graphInEdgeRules
	inIDs := e.graphInEdgeIDs
	e.cfgMu.RUnlock()

	if edgeID != "" {
		if inMap == nil {
			return nil, false
		}
		edgeRules, ok := inMap[edgeID]
		if !ok {
			return nil, false
		}
		if er, matched := rules.MatchEdgeTargetRuleForSource(edgeRules, evt.TableName, evt.SourceTable); matched && er != nil {
			return er.ToSyncRule(evt.TableName, evt.PKColumn), true
		}
		return nil, false
	}
	// Fallback ONLY when edgeID is empty (e.g., local snapshot or legacy replay without explicit edgeID)
	if inMap != nil {
		eids := inIDs
		if len(eids) != len(inMap) {
			eids = make([]string, 0, len(inMap))
			for id := range inMap {
				eids = append(eids, id)
			}
			sort.Strings(eids)
		}
		for _, id := range eids {
			if er, matched := rules.MatchEdgeTargetRuleForSource(inMap[id], evt.TableName, evt.SourceTable); matched && er != nil {
				return er.ToSyncRule(evt.TableName, evt.PKColumn), true
			}
		}
	}
	return e.GetRule(evt.TableName)
}

func splitTrimmedCSV(spec string) []string {
	parts := strings.Split(spec, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if c := strings.TrimSpace(p); c != "" {
			out = append(out, c)
		}
	}
	return out
}

// needsRelayForGraph reports whether any OTHER outgoing graph edge on this node will forward `evt`
// received from `fromNodeID` over `fromEdgeID`.
// Uses an allocation-free fast pre-check before falling back to full ProjectEventForEdge projection.
func (e *NodeEngine) needsRelayForGraph(cfg *model.ClusterConfig, fromEdgeID, fromNodeID string, evt model.SyncEvent) bool {
	if cfg == nil || !cfg.IsGraphMode() || cfg.Graph == nil {
		return false
	}
	outViews := cfg.Graph.LogicalOutEdges(e.nodeID)
	if len(outViews) == 0 {
		return false
	}
	maxHops := len(cfg.Graph.Nodes) + 4
	nextHopCount := len(evt.Hops) + 1
	if nextHopCount >= maxHops {
		return false
	}

	var probe *model.SyncEvent
	for _, outView := range outViews {
		edge := outView.Edge
		if edge == nil || !edge.Enabled || edge.ID == fromEdgeID {
			continue
		}
		if edge.RelayPolicy == topology.RelayLocalOnly {
			continue
		}
		if edge.RelayPolicy == topology.RelayFromEdges {
			if fromEdgeID == "" || !slices.Contains(edge.RelayFromEdgeIDs, fromEdgeID) {
				continue
			}
		}
		targetNodeID := outView.ToNodeID
		if targetNodeID == "" || targetNodeID == e.nodeID || targetNodeID == evt.OriginNodeID || targetNodeID == fromNodeID {
			continue
		}
		if slices.Contains(evt.Hops, targetNodeID) {
			continue
		}
		if len(evt.TargetNodes) > 0 && !slices.Contains(evt.TargetNodes, targetNodeID) {
			continue
		}
		edgeRules := e.EdgeRulesFor(edge.ID)
		if len(edgeRules) == 0 {
			edgeRules = rules.ResolveEffectiveEdgeRules(edge, cfg.RuleTemplates, cfg.EdgeBindings)
		}
		edgeRule, matched := rules.MatchEdgeTableRule(edgeRules, evt.TableName)
		if !matched || edgeRule == nil || !edgeRule.Enabled {
			continue
		}
		if evt.Op == model.OpDDL {
			if edgeRule.SyncDDL && (edgeRule.TargetTable == "" || edgeRule.TargetTable == evt.TableName) {
				return true
			}
			continue
		}
		// Allocation-free fast path: when there are no RowFilters and (not UPDATE with column pruning),
		// ProjectEventForEdge is guaranteed to emit the relayed event without running masking/SHA-256!
		if len(edgeRule.RowFilters) == 0 && (evt.Op != model.OpUpdate || (len(edgeRule.IncludeColumns) == 0 && len(edgeRule.ExcludeColumns) == 0)) {
			return true
		}
		if probe == nil {
			p := evt
			p.ReceivedFrom = fromNodeID
			p.SourceEdgeID = fromEdgeID
			p.EdgeID = ""
			p.Hops = append(append([]string(nil), evt.Hops...), e.nodeID)
			probe = &p
		}
		if _, ok := e.ProjectEventForEdge(cfg, edge.ID, targetNodeID, *probe); ok {
			return true
		}
	}
	return false
}

// outboxConfirmationGraph computes safe outbox confirmation watermarks across outgoing graph edges:
//   - minSeq / slowest: minimum confirmed seq among non-lag-exceeded edges (the strict upper bound for lag-isolation force pruning!)
//   - allMinSeq / allSlowest: true minimum confirmed seq across ALL tracked edges (used for normal non-force GC & backlog metrics!)
//   - totalTracked: count of tracked outgoing edges (0 == pure sink)
//   - lagCutoff: oldest safe force-prune cutoff permitted by lagging edges with MaxLagRetentionHours > 0
func (e *NodeEngine) outboxConfirmationGraph(ctx context.Context, cfg *model.ClusterConfig, confirmed map[string]int64) (minSeq int64, slowest string, allMinSeq int64, allSlowest string, totalTracked int, lagCutoff time.Time, err error) {
	if cfg == nil || cfg.Graph == nil {
		return 0, "", 0, "", 0, time.Time{}, errors.New("missing graph topology for outbox confirmation")
	}
	now := time.Now()
	hasAllMin := false
	for _, outView := range cfg.Graph.LogicalOutEdges(e.nodeID) {
		if outView.Edge == nil {
			continue
		}
		key := storage.EdgeCheckpointKey(outView.Edge.ID)
		push, err := e.db.GetCheckpoint(ctx, key, "push")
		if err != nil {
			return 0, "", 0, "", 0, time.Time{}, err
		}
		pull, err := e.db.GetCheckpoint(ctx, key, "peer_pull_ack")
		if err != nil {
			return 0, "", 0, "", 0, time.Time{}, err
		}
		pullFloor, err := e.db.GetCheckpoint(ctx, key, "pull_floor")
		if err != nil {
			return 0, "", 0, "", 0, time.Time{}, err
		}
		// Temporarily disabled edges that have already synced stay tracked so re-enabling them never silently loses data.
		if !outView.Edge.Enabled && push == 0 && pull == 0 && pullFloor == 0 {
			continue
		}
		totalTracked++
		seq := max(push, max(pull, pullFloor))
		if confirmed != nil {
			confirmed[key] = seq
		}
		if !hasAllMin || seq < allMinSeq || (seq == allMinSeq && key < allSlowest) {
			allMinSeq = seq
			allSlowest = key
			hasAllMin = true
		}
		// Slow-edge lag isolation: if this edge defines MaxLagRetentionHours and its oldest unconfirmed event
		// exceeded that bound, isolate it from minSeq and track the OLDEST (most conservative) lagCutoff so
		// one short-retention edge never violates another lagging edge's longer retention window!
		// Prefer timezone-immune OutboxStatsAdapter (UNIX_TIMESTAMP(MIN(created_at))) over raw FetchOutboxAfter.
		if outView.Edge.MaxLagRetentionHours > 0 {
			cutoff := now.Add(-time.Duration(outView.Edge.MaxLagRetentionHours) * time.Hour)
			var oldest time.Time
			if statsDB, ok := e.db.(storage.OutboxStatsAdapter); ok {
				if st, sErr := statsDB.UnconfirmedOutboxStats(ctx, seq); sErr == nil && st.Rows > 0 {
					oldest = st.Oldest
				}
			} else if unc, uErr := e.db.FetchOutboxAfter(ctx, seq, 1); uErr == nil && len(unc) > 0 {
				oldest = unc[0].CreatedAt
			}
			if !oldest.IsZero() && oldest.Before(cutoff) {
				if lagCutoff.IsZero() || cutoff.Before(lagCutoff) {
					lagCutoff = cutoff
				}
				continue
			}
		}
		if slowest == "" || seq < minSeq || (seq == minSeq && key < slowest) {
			minSeq, slowest = seq, key
		}
	}
	return minSeq, slowest, allMinSeq, allSlowest, totalTracked, lagCutoff, nil
}
