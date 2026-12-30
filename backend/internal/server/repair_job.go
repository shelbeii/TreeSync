package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/reconcile"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

const repairPageSize = 100

type repairJobOptions struct {
	MaxPages    int
	Phase       string
	GapRecovery bool
	Compact     bool
	BudgetGroup string
}

type repairOperation struct {
	Event      model.SyncEvent
	SourceHash string
	Status     string
}

type repairJob struct {
	ID         string
	Table      string
	Source     string
	Target     string
	Mode       model.ReconcileRepairMode
	Version    int64
	ToTarget   []repairOperation
	ToSource   []repairOperation
	Protected  int
	NoopReport *model.AuditReport `json:",omitempty"`
}

func (a *NodeAgent) executeRepairJob(ctx context.Context, table string, source, target *topology.Node, mode model.ReconcileRepairMode, id string, report *model.AuditReport, options ...repairJobOptions) (_ *model.AuditReport, _ model.RepairBreakdown, repairErr error) {
	var summary model.RepairBreakdown
	var opts repairJobOptions
	if len(options) > 0 {
		opts = options[0]
	}
	if source == nil || target == nil || source.ID == target.ID {
		return report, summary, fmt.Errorf("repair requires distinct source and target nodes")
	}
	mode, err := ValidateRepairMode(mode)
	if err != nil {
		return report, summary, err
	}
	ctx, leader := a.LeaderWriteContext(ctx)
	if !leader {
		return report, summary, storage.ErrLeaseFenced
	}
	id = strings.TrimSpace(id)
	if id == "" {
		id = uuid.NewString()
	}
	key, stripe := repairJobKey(id)
	mu := &a.repairJobs[int(stripe)%len(a.repairJobs)]
	mu.Lock()
	defer mu.Unlock()
	defer func() {
		if !errors.Is(repairErr, storage.ErrRepairQuota) {
			a.Engine.RecordSidecarCapacityError(repairErr)
		}
	}()

	cfg, rule, _ := a.Engine.SnapshotRule(table)
	if cfg == nil || cfg.Topology == nil || rule == nil || !rule.Enabled {
		return report, summary, fmt.Errorf("no active repair configuration for %s", table)
	}
	local, _ := cfg.Topology.Get(a.Engine.NodeID())
	job := repairManifest{
		Format: repairPlanFormat, Paged: true, ID: id, Table: table, Source: source.ID, Target: target.ID,
		Mode: mode, Version: cfg.Version, Phase: opts.Phase, GapRecovery: opts.GapRecovery,
		Summary: model.RepairBreakdown{RepairID: id, RepairMode: mode, SourceNodeID: source.ID, TargetNodeID: target.ID},
	}
	report, err = a.loadOrBuildRepairPlan(ctx, cfg, rule, local, source, target, key, report, &job,
		opts)
	if err != nil {
		return report, summary, err
	}
	if job.Format == repairExpiredFormat {
		if opts.Phase != "" {
			return report, job.Summary, nil
		}
		// An outer gap recovery may still need to verify current data.
		// It can re-read the comparison, using the compact counts only.
		return a.verifyRepairJob(ctx, cfg, source, target, key, report, &job, 0, opts.Compact)
	}
	if job.NoopReport != nil {
		job.Summary.Verified, job.Summary.VerifyStatus = true, "NOOP"
		if err := a.retainRepairReceipt(ctx, key); err != nil {
			return job.NoopReport, job.Summary, err
		}
		return job.NoopReport, job.Summary, nil
	}
	if job.Next[0] < job.PageCount[0] || job.Next[1] < job.PageCount[1] {
		if err := a.checkRepairCapacity(ctx); err != nil {
			return report, job.Summary, err
		}
	}

	pagesProcessed := 0
	scope := sharedAuditScopeNodeID(source, target)
	for dir, pair := range [2][2]*topology.Node{{source, target}, {target, source}} {
		for job.Next[dir] < job.PageCount[dir] {
			if opts.MaxPages > 0 && pagesProcessed >= opts.MaxPages {
				summary, err := readRepairSummary(ctx, a.Engine.DB(), key, &job, nil, nil)
				summary.PagesProcessed, summary.VerifyStatus = pagesProcessed, "REPAIR_PENDING"
				return report, summary, err
			}
			if err := a.checkRepairConfig(ctx, cfg); err != nil {
				// Mark superseded plan for expiry cleanup so config version bumps never permanently leak RepairNodeMaxMB!
				retainCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
				_ = a.retainRepairReceipt(retainCtx, key)
				cancel()
				return report, job.Summary, err
			}
			pageKey := repairPageKey(key, repairDirection(dir), job.Next[dir])
			page, err := loadRepairPlanPage(ctx, a.Engine.DB(), pageKey, &job)
			if err != nil {
				return report, job.Summary, err
			}
			if len(page.Operations) == 0 {
				return report, job.Summary, fmt.Errorf("repair %s has a receipt ahead of its checkpoint", job.ID)
			}
			if slices.ContainsFunc(page.Operations, func(op repairOperation) bool { return op.Status == "" }) {
				if err := a.runRepairPage(ctx, cfg, rule, local, pair[0], pair[1], scope, page.Operations); err != nil {
					return report, job.Summary, err
				}
				for _, op := range page.Operations {
					status, err := json.Marshal(op.Status)
					if err != nil || len(status)-2 > repairStatusBytes {
						return report, job.Summary, fmt.Errorf("invalid repair outcome status for %s", op.Event.EventID)
					}
				}
				// Record target outcomes before relaying. A retry no longer
				// depends on the target ledger after this write succeeds.
				raw, err := json.Marshal(page)
				if err != nil {
					return report, job.Summary, err
				}
				if err := a.Engine.DB().SaveConfig(ctx, pageKey, job.Version, raw); err != nil {
					return report, job.Summary, err
				}
			}
			if err := a.checkRepairConfig(ctx, cfg); err != nil {
				// Mark superseded plan for expiry cleanup so config version bumps never permanently leak RepairNodeMaxMB!
				retainCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
				_ = a.retainRepairReceipt(retainCtx, key)
				cancel()
				return report, job.Summary, err
			}
			if err := a.finishRepairRelay(ctx, cfg, rule, local, pair[0], pair[1], page.Operations); err != nil {
				return report, job.Summary, err
			}
			next := job
			outcomes := completeRepairPage(&next.Summary, pair[1].ID, page.Operations)
			next.Next[dir]++
			if err := a.checkRepairConfig(ctx, cfg); err != nil {
				// Mark superseded plan for expiry cleanup so config version bumps never permanently leak RepairNodeMaxMB!
				retainCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
				_ = a.retainRepairReceipt(retainCtx, key)
				cancel()
				return report, job.Summary, err
			}
			if err := saveRepairCheckpoint(ctx, a.Engine.DB(), key, pageKey, &next, outcomes); err != nil {
				return report, job.Summary, err
			}
			job = next
			pagesProcessed++
		}
	}
	if opts.Phase != "" {
		job.Summary.PagesProcessed = pagesProcessed
		if err := a.retainRepairReceipt(ctx, key); err != nil {
			return report, job.Summary, err
		}
		return report, job.Summary, nil
	}
	return a.verifyRepairJob(ctx, cfg, source, target, key, report, &job, pagesProcessed, opts.Compact)
}

func (a *NodeAgent) checkRepairConfig(ctx context.Context, cfg *model.ClusterConfig) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if a.Engine.Config() != cfg || a.Engine.PersistedConfigVersion() > cfg.Version {
		return fmt.Errorf("configuration changed during repair")
	}
	return nil
}

func repairJobKey(id string) (string, byte) {
	digest := sha256.Sum256([]byte(id))
	return storage.RepairJobKeyPrefix + hex.EncodeToString(digest[:]), digest[0]
}

func (a *NodeAgent) repairProbe(ctx context.Context, req transport.RepairProbeRequest) (transport.RepairProbeResponse, error) {
	var result transport.RepairProbeResponse
	if len(req.PKValues) > repairPageSize || len(req.EventIDs) > repairPageSize {
		return result, fmt.Errorf("repair probe exceeds %d rows", repairPageSize)
	}
	cfg := a.Engine.Config()
	if cfg == nil || cfg.Version != req.ConfigVersion {
		return result, fmt.Errorf("repair probe requires active configuration v%d", req.ConfigVersion)
	}
	rule, ok := a.Engine.GetRule(req.TableName)
	if !ok || !rule.Enabled {
		return result, fmt.Errorf("active rule missing for %s", req.TableName)
	}
	db := a.Engine.DB()
	if len(req.EventIDs) > 0 {
		ledger, ok := db.(storage.RepairStatusAdapter)
		if !ok {
			return result, fmt.Errorf("adapter %s cannot read repair results", db.DriverName())
		}
		var err error
		result.Statuses, err = ledger.RepairEventStatuses(ctx, req.TableName, req.EventIDs)
		if err != nil {
			return result, err
		}
	}
	if len(req.PKValues) > 0 {
		result.Hashes = make(map[string]string, len(req.PKValues))
		types := reconcile.ColumnTypeMap(ctx, db, req.TableName)
		var rows map[string]map[string]any
		if lookup, ok := db.(storage.BatchRowLookupAdapter); ok {
			var err error
			rows, err = lookup.BatchGetRowsByPK(ctx, req.TableName, rule.PrimaryKey, req.PKValues)
			if err != nil {
				return result, err
			}
		} else {
			rows = make(map[string]map[string]any, len(req.PKValues))
			for _, key := range req.PKValues {
				row, err := db.GetRowByPK(ctx, req.TableName, rule.PrimaryKey, key)
				if err != nil {
					return result, err
				}
				if row != nil {
					rows[key] = row
				}
			}
		}
		projectedRows := make([]map[string]any, 0, len(rows))
		keys := make([]string, 0, len(rows))
		for key, row := range rows {
			if rule.MatchesRow(row) {
				projectedRows, keys = append(projectedRows, row), append(keys, key)
			}
		}
		var owners map[string]string
		scoped := req.ScopeNodeID != "" && req.ScopeNodeID != a.Engine.NodeID()
		if scoped && rule.ScopeType == rules.ScopeSubtreeRouted {
			owners = a.Engine.BatchResolveRowOwners(ctx, rule, projectedRows, keys)
		}
		for i, row := range projectedRows {
			if scoped && !rule.IsNodeInRawScope(cfg.Topology, req.ScopeNodeID, owners[keys[i]]) {
				continue
			}
			result.Hashes[keys[i]] = reconcile.HashProjectedRowVersioned(rule.ProjectColumns(row), req.HashVersion, types)
		}
	}
	return result, nil
}

func (a *NodeAgent) handleRepairProbe(w http.ResponseWriter, r *http.Request) {
	body, ok := a.readVerifiedBody(w, r)
	if !ok {
		return
	}
	var req transport.RepairProbeRequest
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	out, err := a.repairProbe(r.Context(), req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	writeJSONForReq(w, r, http.StatusOK, out)
}

func (a *NodeAgent) probeRepairNode(ctx context.Context, cfg *model.ClusterConfig, local, node *topology.Node, req transport.RepairProbeRequest) (transport.RepairProbeResponse, error) {
	if node.ID == a.Engine.NodeID() {
		return a.repairProbe(ctx, req)
	}
	return a.Client.ProbeRepair(ctx, cfg.Topology, node, local, req)
}

func (a *NodeAgent) runRepairPage(ctx context.Context, cfg *model.ClusterConfig, rule *rules.SyncRule, local, source, target *topology.Node, scope string, page []repairOperation) error {
	req := transport.RepairProbeRequest{TableName: rule.TableName, ConfigVersion: cfg.Version}
	var pending []int
	for i := range page {
		if page[i].Status == "" {
			req.EventIDs = append(req.EventIDs, page[i].Event.EventID)
			pending = append(pending, i)
		}
	}
	if len(pending) == 0 {
		return nil
	}
	prior, err := a.probeRepairNode(ctx, cfg, local, target, req)
	if err != nil {
		return err
	}
	req.EventIDs = nil
	for _, i := range pending {
		op := &page[i]
		op.Status = prior.Statuses[op.Event.EventID]
		if op.Status == "" {
			req.PKValues = append(req.PKValues, op.Event.PKValue)
			req.HashVersion = op.Event.ExpectedHashVersion
		}
	}
	if len(req.PKValues) == 0 {
		return nil
	}
	req.ScopeNodeID = scope
	current, err := a.probeRepairNode(ctx, cfg, local, source, req)
	if err != nil {
		return err
	}
	var events []model.SyncEvent
	var sent []int
	req.PKValues = nil
	for _, i := range pending {
		op := &page[i]
		if op.Status != "" {
			continue
		}
		if current.Hashes[op.Event.PKValue] != op.SourceHash {
			op.Status = "SOURCE_CHANGED"
			continue
		}
		events = append(events, op.Event)
		req.EventIDs = append(req.EventIDs, op.Event.EventID)
		sent = append(sent, i)
	}
	if len(sent) == 0 {
		return nil
	}
	if _, err := a.deliverRepairEvents(ctx, cfg, local, target, source.ID, events); err != nil {
		return err
	}
	applied, err := a.probeRepairNode(ctx, cfg, local, target, req)
	if err != nil {
		return err
	}
	for _, i := range sent {
		op := &page[i]
		op.Status = applied.Statuses[op.Event.EventID]
		if op.Status == "" {
			op.Status = "TARGET_CHANGED"
		}
	}
	return nil
}

func (a *NodeAgent) finishRepairRelay(ctx context.Context, cfg *model.ClusterConfig, rule *rules.SyncRule, local, source, target *topology.Node, page []repairOperation) error {
	var committed []model.SyncEvent
	for _, op := range page {
		if op.Status == string(conflict.ActionApplyRemote) {
			committed = append(committed, op.Event)
		}
	}
	seeds := filterOriginRelaySeeds(cfg.Topology, rule, source, target, committed)
	if len(seeds) == 0 {
		return nil
	}
	// If target CAS-bumped HLC above seed.HLC (because target previously held a newer localMeta.LastHLC),
	// propagate the bumped HLC onto the CAS-stripped origin relay seeds so downstream neighbors do not
	// drop the relayed repair as stale ActionKeepLocal!
	pks := make([]string, len(seeds))
	for i := range seeds {
		pks[i] = seeds[i].PKValue
	}
	if targetMetas, mErr := a.repairNodeMetas(ctx, cfg, local, target, rule.TableName, pks); mErr == nil && len(targetMetas) > 0 {
		for i := range seeds {
			if tm := targetMetas[seeds[i].PKValue]; tm != nil && hlc.Compare(tm.LastHLC, seeds[i].HLC) > 0 {
				seeds[i].HLC = tm.LastHLC
			}
		}
	}
	_, err := a.deliverRepairEvents(ctx, cfg, local, source, target.ID, seeds)
	return err
}
