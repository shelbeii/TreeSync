package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/conflict"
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

func (a *NodeAgent) executeRepairJob(ctx context.Context, table string, source, target *topology.Node, mode model.ReconcileRepairMode, id string, report *model.AuditReport, options ...repairJobOptions) (*model.AuditReport, model.RepairBreakdown, error) {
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
	id = strings.TrimSpace(id)
	if id == "" {
		id = uuid.NewString()
	}
	key, stripe := repairJobKey(id)
	mu := &a.repairJobs[int(stripe)%len(a.repairJobs)]
	mu.Lock()
	defer mu.Unlock()

	cfg := a.Engine.Config()
	rule, ok := a.Engine.GetRule(table)
	if cfg == nil || cfg.Topology == nil || !ok || !rule.Enabled {
		return report, summary, fmt.Errorf("no active repair configuration for %s", table)
	}
	local, _ := cfg.Topology.Get(a.Engine.NodeID())
	job := repairJob{ID: id, Table: table, Source: source.ID, Target: target.ID, Mode: mode, Version: cfg.Version}
	_, raw, found, err := a.Engine.DB().LoadConfig(ctx, key)
	if err != nil {
		return report, summary, err
	}
	if found {
		if err := json.Unmarshal(raw, &job); err != nil {
			return report, summary, err
		}
		if job.Table != table || job.Source != source.ID || job.Target != target.ID ||
			job.Mode != mode || job.Version != cfg.Version {
			return report, summary, fmt.Errorf("repair %s belongs to a different table, direction, mode or configuration", id)
		}
	} else {
		if report == nil {
			report, err = a.CompareNodes(ctx, table, source, target)
			if err != nil {
				return report, summary, err
			}
		}
		if report.SourceNodeID != source.ID || report.TargetNodeID != target.ID {
			return report, summary, fmt.Errorf("repair report does not match the selected nodes")
		}
		planned := *report
		switch opts.Phase {
		case "upserts":
			planned.ExtraOnTarget = nil
		case "deletes":
			planned.MissingOnTarget, planned.MismatchedRows = nil, nil
		}
		if err := a.planRepair(ctx, cfg, rule, local, source, target, &planned, &job, opts); err != nil {
			return report, summary, err
		}
		if report.Consistent && opts.Phase == "" && len(job.ToTarget)+len(job.ToSource) == 0 {
			job.NoopReport = report
		}
		// Keep empty phase plans as well, so a retry cannot plan changes that
		// appeared after this repair originally found the table consistent.
		if err := a.saveRepairJob(ctx, key, &job); err != nil {
			return report, summary, err
		}
	}
	if job.NoopReport != nil {
		summary = repairSummary(&job, nil)
		summary.Verified, summary.VerifyStatus = true, "NOOP"
		return job.NoopReport, summary, nil
	}
	pagesProcessed := 0
	scope := sharedAuditScopeNodeID(source, target)
	for _, group := range []struct {
		source *topology.Node
		target *topology.Node
		ops    []repairOperation
	}{{source, target, job.ToTarget}, {target, source, job.ToSource}} {
		for start := 0; start < len(group.ops); start += repairPageSize {
			page := group.ops[start:min(start+repairPageSize, len(group.ops))]
			if slices.ContainsFunc(page, func(op repairOperation) bool { return op.Status == "" }) {
				if opts.MaxPages > 0 && pagesProcessed >= opts.MaxPages {
					summary := repairSummary(&job, nil)
					summary.PagesProcessed, summary.VerifyStatus = pagesProcessed, "REPAIR_PENDING"
					return report, summary, nil
				}
				if err := a.runRepairPage(ctx, cfg, rule, local, group.source, group.target, scope, page); err != nil {
					return report, repairSummary(&job, nil), err
				}
				if err := a.saveRepairJob(ctx, key, &job); err != nil {
					return report, repairSummary(&job, nil), err
				}
				pagesProcessed++
			}
			if err := a.finishRepairRelay(ctx, cfg, rule, local, group.source, group.target, page); err != nil {
				return report, repairSummary(&job, nil), err
			}
		}
	}
	if opts.Phase != "" {
		summary = repairSummary(&job, nil)
		summary.PagesProcessed = pagesProcessed
		return report, summary, nil
	}
	after, err := a.CompareNodes(ctx, table, source, target)
	if err != nil {
		summary = repairSummary(&job, nil)
		summary.VerifyStatus, summary.VerifyError = "VERIFY_FAILED", err.Error()
		summary.PagesProcessed = pagesProcessed
		if report == nil {
			report = &model.AuditReport{TableName: table, SourceNodeID: source.ID, TargetNodeID: target.ID}
		}
		return report, summary, nil
	}
	summary = repairSummary(&job, after)
	summary.PagesProcessed = pagesProcessed
	summary.Verified = true
	summary.VerifyStatus = "DRIFT_REMAINING"
	if after.Consistent {
		summary.VerifyStatus = "CONSISTENT"
	}
	return after, summary, nil
}

func (a *NodeAgent) planRepair(ctx context.Context, cfg *model.ClusterConfig, rule *rules.SyncRule, local, source, target *topology.Node, report *model.AuditReport, job *repairJob, opts repairJobOptions) error {
	hashVersion := max(report.HashVersion, reconcile.HashVersion1)
	addUpsert := func(ops *[]repairOperation, origin, dest *topology.Node, key string, row map[string]any, sourceHash, targetHash string) {
		evt := a.buildRepairEvent(ctx, cfg, rule, job.ID, job.Table, model.OpRepairUpsert, origin, dest, key, row)
		evt.ExpectedHashVersion, evt.ExpectedTargetHash, evt.ExpectedAbsent = hashVersion, targetHash, targetHash == ""
		*ops = append(*ops, repairOperation{Event: evt, SourceHash: sourceHash})
	}
	for _, diff := range report.MissingOnTarget {
		addUpsert(&job.ToTarget, source, target, diff.PKValue, diff.SourceRow, diff.SourceHash, "")
	}
	for _, diff := range report.MismatchedRows {
		if job.Mode == model.RepairModeMergeKeepTarget {
			addUpsert(&job.ToSource, target, source, diff.PKValue, diff.TargetRow, diff.TargetHash, diff.SourceHash)
		} else {
			addUpsert(&job.ToTarget, source, target, diff.PKValue, diff.SourceRow, diff.SourceHash, diff.TargetHash)
		}
	}
	if job.Mode == model.RepairModeSourceWins {
		for _, diff := range report.ExtraOnTarget {
			if a.isUnassignedLegacyAutoOriginRow(ctx, source, rule, diff.PKValue) {
				job.Protected++
				continue
			}
			evt := a.buildRepairEvent(ctx, cfg, rule, job.ID, job.Table, model.OpRevokeDelete, source, target, diff.PKValue, diff.TargetRow)
			evt.BeforeData, evt.ExpectedHashVersion, evt.ExpectedTargetHash = diff.TargetRow, hashVersion, diff.TargetHash
			job.ToTarget = append(job.ToTarget, repairOperation{Event: evt})
		}
		return nil
	}
	// A history gap can also have removed the source's tombstone. A target-only
	// row needs an authority decision before it can be recreated on the source.
	if opts.GapRecovery {
		job.Protected += len(report.ExtraOnTarget)
		return nil
	}
	for start := 0; start < len(report.ExtraOnTarget); start += repairPageSize {
		diffs := report.ExtraOnTarget[start:min(start+repairPageSize, len(report.ExtraOnTarget))]
		keys := make([]string, len(diffs))
		for i, diff := range diffs {
			keys[i] = diff.PKValue
		}
		var metas map[string]*conflict.RowMeta
		var err error
		if source.ID != a.Engine.NodeID() {
			metas, err = a.Client.FetchRowMetaBatch(ctx, cfg.Topology, source, local, job.Table, keys)
		} else if db, ok := a.Engine.DB().(storage.BatchCapableAdapter); ok {
			metas, err = db.BatchGetRowMeta(ctx, job.Table, keys)
		} else {
			return fmt.Errorf("source adapter cannot check deletion evidence")
		}
		if err != nil {
			return err
		}
		for _, diff := range diffs {
			if conflict.IsDeletedRowMeta(metas[diff.PKValue]) {
				job.Protected++
				continue
			}
			addUpsert(&job.ToSource, target, source, diff.PKValue, diff.TargetRow, diff.TargetHash, "")
		}
	}
	return nil
}

func repairJobKey(id string) (string, byte) {
	digest := sha256.Sum256([]byte(id))
	return "repair_job:" + hex.EncodeToString(digest[:]), digest[0]
}

func (a *NodeAgent) saveRepairJob(ctx context.Context, key string, job *repairJob) error {
	payload, err := json.Marshal(job)
	if err != nil {
		return err
	}
	return a.Engine.DB().SaveConfig(ctx, key, job.Version, payload)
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
	_, err := a.deliverRepairEvents(ctx, cfg, local, source, target.ID, seeds)
	return err
}

func repairSummary(job *repairJob, report *model.AuditReport) model.RepairBreakdown {
	out := model.RepairBreakdown{
		RepairID: job.ID, RepairMode: job.Mode, TombstoneProtectedCount: job.Protected,
		SourceNodeID: job.Source, TargetNodeID: job.Target,
	}
	drift := make(map[string]bool)
	if report != nil {
		for _, differences := range [][]model.AuditRowDiff{report.MissingOnTarget, report.MismatchedRows, report.ExtraOnTarget} {
			for _, diff := range differences {
				drift[diff.PKValue] = true
			}
		}
	}
	for _, group := range []struct {
		node string
		ops  []repairOperation
	}{{job.Target, job.ToTarget}, {job.Source, job.ToSource}} {
		for _, op := range group.ops {
			out.PlannedCount++
			verified := false
			switch op.Status {
			case string(conflict.ActionApplyRemote):
				out.AppliedCount++
				if op.Event.Op == model.OpRevokeDelete {
					out.DeletedRows++
				}
				if report != nil && !drift[op.Event.PKValue] && (report.Consistent || len(drift) > 0) {
					out.VerifiedCount++
					verified = true
				}
			case "SOURCE_CHANGED", "TARGET_CHANGED":
				out.ConcurrentSkippedCount++
			case "DLQ":
				out.DLQCount++
			case "":
				out.PendingCount++
			default:
				out.SkippedCount++
			}
			out.Rows = append(out.Rows, model.RepairRowOutcome{
				EventID: op.Event.EventID, NodeID: group.node, PKValue: op.Event.PKValue,
				Status: op.Status, Verified: verified,
			})
			if op.Event.Op != model.OpRevokeDelete {
				if group.node == job.Target {
					out.ToTargetRows++
				} else {
					out.ToSourceRows++
				}
			}
		}
	}
	out.TotalRepaired = out.AppliedCount
	return out
}
