package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

func (a *NodeAgent) verifyWholeRepairTable(ctx context.Context, table string, source, target *topology.Node) (*model.AuditReport, error) {
	ctx, cleanup, err := a.beginRepairTemp(ctx)
	if err != nil {
		return nil, repairTempError(err)
	}
	defer cleanup()

	report, err := a.CompareNodesWithDetails(ctx, table, source, target, nil)
	return report, repairTempError(err)
}

// DiscoverSchema runs immediate local table/column auto-discovery and safe additive DDL emission.
func (a *NodeAgent) DiscoverSchema(ctx context.Context) (model.SchemaDiscoveryReport, error) {
	return a.Engine.DiscoverAndSyncLocalSchema(ctx)
}

// WholeDBBootstrapOptions controls the scope, version safety, DDL sync, and narrowing policy of
// a whole-database or rule-scoped initialization push.
type WholeDBBootstrapOptions struct {
	SyncDDL        bool
	RuleID         string
	ConfigVersion  int64
	Tables         []string
	AllowNarrowing bool
}

func finalizeBootstrapReportStatus(rep *model.WholeDBBootstrapReport) {
	if rep == nil {
		return
	}
	rep.TablesRequested = len(rep.Tables)
	rep.TablesFailed = 0
	rep.FailedTables = nil
	for _, tb := range rep.Tables {
		if tb.Error != "" {
			rep.TablesFailed++
			rep.FailedTables = append(rep.FailedTables, tb.TableName)
		}
	}
	switch {
	case rep.TablesFailed == 0:
		rep.Status = model.BootstrapStatusSuccess
	case rep.TablesSynced > 0:
		rep.Status = model.BootstrapStatusPartialSuccess
	default:
		rep.Status = model.BootstrapStatusFailed
	}
}

func formatNarrowingSummary(issues []model.ColumnCompatibilityIssue) string {
	parts := make([]string, 0, len(issues))
	for _, iss := range issues {
		if iss.Kind == "nullability_narrowing" {
			continue
		}
		parts = append(parts, fmt.Sprintf("%s (%s -> %s)", iss.ColumnName, iss.SourceType, iss.TargetType))
	}
	if len(parts) == 0 {
		return "column type narrowing"
	}
	return strings.Join(parts, "; ")
}

func hasBlockingNarrowing(issues []model.ColumnCompatibilityIssue) bool {
	for _, iss := range issues {
		if iss.Kind != "nullability_narrowing" {
			return true
		}
	}
	return false
}

// PreviewBootstrapToTarget resolves the exact FK-ordered table scope (whole-DB or rule-scoped) and
// runs a non-destructive pre-write schema check against targetNode to surface missing tables, added columns,
// and per-column precision/length narrowing differences BEFORE any data is written.
func (a *NodeAgent) PreviewBootstrapToTarget(ctx context.Context, targetNode *topology.Node, opts WholeDBBootstrapOptions) (*model.WholeDBBootstrapPreview, error) {
	cfg := a.Engine.Config()
	if cfg == nil || cfg.Topology == nil {
		return nil, fmt.Errorf("missing cluster config")
	}
	me, ok := cfg.Topology.Get(a.Engine.NodeID())
	if !ok {
		return nil, fmt.Errorf("unknown local node")
	}
	scope, err := a.Engine.ResolveBootstrapScope(ctx, opts.RuleID, opts.ConfigVersion, opts.Tables)
	if err != nil {
		return nil, err
	}
	preview := &model.WholeDBBootstrapPreview{
		SourceNodeID:      a.Engine.NodeID(),
		TargetNodeID:      targetNode.ID,
		RuleID:            scope.RuleID,
		RuleName:          scope.RuleName,
		TablePattern:      scope.TablePattern,
		ConfigVersion:     scope.ConfigVersion,
		Tables:            scope.Tables,
		TablePreviews:     make([]model.BootstrapTablePreview, 0, len(scope.Tables)),
		SkippedNoPKTables: scope.SkippedNoPK,
		FKHasCycle:        scope.FKHasCycle,
	}
	for _, tbl := range scope.Tables {
		if ctx.Err() != nil {
			return preview, ctx.Err()
		}
		tp := model.BootstrapTablePreview{TableName: tbl}
		rule, _ := a.Engine.GetRule(tbl)
		tp.WillSyncDDL = opts.SyncDDL || (rule != nil && rule.SyncDDL)
		if sch := scope.Schemas[tbl]; sch != nil {
			chkRes, chkErr := a.Client.CheckTableSchema(ctx, cfg.Topology, targetNode, me, sch)
			if chkErr != nil {
				tp.PrecheckError = chkErr.Error()
			} else if chkRes != nil {
				if chkRes.Diff != nil {
					tp.MissingTable = chkRes.Diff.MissingTable
					for _, col := range chkRes.Diff.AddedColumns {
						tp.AddedColumns = append(tp.AddedColumns, col.Name)
					}
				}
				tp.ColumnIssues = chkRes.ColumnIssues
				tp.UnsafeChanges = chkRes.UnsafeChanges
				tp.HasNarrowing = hasBlockingNarrowing(chkRes.ColumnIssues)
				if tp.HasNarrowing {
					preview.HasNarrowingRisks = true
				}
			}
		}
		preview.TablePreviews = append(preview.TablePreviews, tp)
	}
	return preview, nil
}

// PushWholeDatabaseToTarget performs one-click firewall-compliant top-down whole-database bootstrap:
//  1. Discovers all active synced tables and sorts them in FK topological order (parents before children).
//  2. Pre-checks target schemas for precision/length narrowing before writing any row.
//  3. When syncDDL is true (or rule.SyncDDL is enabled), translates and applies CREATE TABLE / ADD COLUMN on target.
//  4. Streams scoped snapshot rows for every table in FK order.
func (a *NodeAgent) PushWholeDatabaseToTarget(ctx context.Context, targetNode *topology.Node, syncDDL bool) (*model.WholeDBBootstrapReport, error) {
	return a.PushWholeDatabaseToTargetWithOptions(ctx, targetNode, WholeDBBootstrapOptions{
		SyncDDL: syncDDL,
	})
}

// PushWholeDatabaseToTargetWithOptions performs whole-DB or rule-scoped top-down bootstrap with
// config-version verification, pre-write precision/length narrowing enforcement, and partial-failure reporting.
func (a *NodeAgent) PushWholeDatabaseToTargetWithOptions(ctx context.Context, targetNode *topology.Node, opts WholeDBBootstrapOptions) (*model.WholeDBBootstrapReport, error) {
	ctx, leader := a.LeaderWriteContext(ctx)
	if !leader {
		return nil, storage.ErrLeaseFenced
	}
	release, err := a.acquireWholeDBLock("push:" + targetNode.ID)
	if err != nil {
		return nil, err
	}
	defer release()

	start := time.Now()
	cfg := a.Engine.Config()
	if cfg == nil || cfg.Topology == nil {
		return nil, fmt.Errorf("missing cluster config")
	}
	me, ok := cfg.Topology.Get(a.Engine.NodeID())
	if !ok {
		return nil, fmt.Errorf("unknown local node")
	}
	scope, err := a.Engine.ResolveBootstrapScope(ctx, opts.RuleID, opts.ConfigVersion, opts.Tables)
	if err != nil {
		return nil, err
	}

	rep := &model.WholeDBBootstrapReport{
		SourceNodeID:      a.Engine.NodeID(),
		TargetNodeID:      targetNode.ID,
		RuleID:            scope.RuleID,
		ConfigVersion:     scope.ConfigVersion,
		SkippedNoPKTables: scope.SkippedNoPK,
		FKHasCycle:        scope.FKHasCycle,
		Tables:            make([]model.WholeDBTableBootstrap, 0, len(scope.Tables)),
	}

	for _, tbl := range scope.Tables {
		if ctx.Err() != nil {
			finalizeBootstrapReportStatus(rep)
			rep.DurationMS = time.Since(start).Milliseconds()
			return rep, ctx.Err()
		}
		tb := model.WholeDBTableBootstrap{TableName: tbl}
		rule, hasRule := a.Engine.GetRule(tbl)
		if !hasRule || !rule.Enabled {
			tb.Error = "the selected table no longer has an active rule"
			rep.Tables = append(rep.Tables, tb)
			continue
		}
		sch := scope.Schemas[tbl]

		// Consent to a known narrowing does not waive the schema precheck.
		chkRes, chkErr := a.Client.CheckTableSchema(ctx, cfg.Topology, targetNode, me, sch)
		if chkErr != nil {
			tb.Error = fmt.Sprintf("schema precheck: %v", chkErr)
			rep.Tables = append(rep.Tables, tb)
			continue
		}
		tb.ColumnIssues = chkRes.ColumnIssues
		tb.UnsafeChanges = chkRes.UnsafeChanges
		if hasBlockingNarrowing(chkRes.ColumnIssues) && !opts.AllowNarrowing {
			tb.Error = fmt.Sprintf("precheck blocked (precision/length narrowing): %s — adjust target table schema or confirm allow_narrowing to proceed", formatNarrowingSummary(chkRes.ColumnIssues))
			rep.Tables = append(rep.Tables, tb)
			continue
		}

		if opts.SyncDDL || rule.SyncDDL {
			if sch != nil {
				applyRes, err := a.Client.PushTableSchema(ctx, cfg.Topology, targetNode, me, sch)
				if err != nil {
					tb.Error = fmt.Sprintf("apply schema: %v", err)
					rep.Tables = append(rep.Tables, tb)
					continue
				}
				tb.TableCreated = applyRes.TableCreated
				tb.ColumnsAdded = applyRes.ColumnsAdded
				if len(applyRes.ColumnIssues) > 0 && len(tb.ColumnIssues) == 0 {
					tb.ColumnIssues = applyRes.ColumnIssues
					tb.UnsafeChanges = applyRes.UnsafeChanges
				}
				if applyRes.TableCreated {
					rep.TablesCreated++
				}
				rep.ColumnsAdded += applyRes.ColumnsAdded
			}
		}
		rowsApplied, err := a.PushSnapshotToTarget(ctx, tbl, targetNode)
		tb.RowsApplied = rowsApplied
		rep.TotalRowsApplied += rowsApplied
		if err != nil {
			tb.Error = fmt.Sprintf("push snapshot: %v", err)
		} else {
			rep.TablesSynced++
		}
		rep.Tables = append(rep.Tables, tb)
	}
	finalizeBootstrapReportStatus(rep)
	rep.DurationMS = time.Since(start).Milliseconds()
	return rep, nil
}

// BootstrapWholeDatabase pulls schemas and data for the entire synced database from sourceNode into this node
// in FK topological order (parents before children).
func (a *NodeAgent) BootstrapWholeDatabase(ctx context.Context, sourceNode *topology.Node, syncDDL bool) (*model.WholeDBBootstrapReport, error) {
	ctx, leader := a.LeaderWriteContext(ctx)
	if !leader {
		return nil, storage.ErrLeaseFenced
	}
	release, err := a.acquireWholeDBLock("pull:" + sourceNode.ID)
	if err != nil {
		return nil, err
	}
	defer release()

	start := time.Now()
	cfg := a.Engine.Config()
	if cfg == nil || cfg.Topology == nil {
		return nil, fmt.Errorf("missing cluster config")
	}
	me, ok := cfg.Topology.Get(a.Engine.NodeID())
	if !ok {
		return nil, fmt.Errorf("unknown local node")
	}
	srcSchemaResp, err := a.Client.FetchSchemas(ctx, cfg.Topology, sourceNode, me)
	if err != nil {
		return nil, fmt.Errorf("fetch schemas from %s: %w", sourceNode.ID, err)
	}

	schemaByName := make(map[string]*storage.TableSchema, len(srcSchemaResp.Schemas))
	tableNames := make([]string, 0, len(srcSchemaResp.Schemas))
	for _, s := range srcSchemaResp.Schemas {
		schemaByName[s.TableName] = s
		tableNames = append(tableNames, s.TableName)
	}
	ordered, hasCycle := storage.SortTablesByFKDeps(tableNames, srcSchemaResp.FKDeps)

	rep := &model.WholeDBBootstrapReport{
		SourceNodeID:      sourceNode.ID,
		TargetNodeID:      a.Engine.NodeID(),
		SkippedNoPKTables: srcSchemaResp.SkippedNoPK,
		FKHasCycle:        hasCycle,
		Tables:            make([]model.WholeDBTableBootstrap, 0, len(ordered)),
	}

	for _, tbl := range ordered {
		if ctx.Err() != nil {
			finalizeBootstrapReportStatus(rep)
			rep.DurationMS = time.Since(start).Milliseconds()
			return rep, ctx.Err()
		}
		tb := model.WholeDBTableBootstrap{TableName: tbl}
		sch := schemaByName[tbl]
		diff, dErr := a.Engine.DiffRemoteTableSchema(ctx, sch)
		if dErr != nil {
			tb.Error = fmt.Sprintf("schema precheck: %v", dErr)
			rep.Tables = append(rep.Tables, tb)
			continue
		}
		tb.ColumnIssues = diff.ColumnIssues
		tb.UnsafeChanges = diff.UnsafeChanges
		if hasBlockingNarrowing(diff.ColumnIssues) {
			tb.Error = fmt.Sprintf("precheck blocked (precision/length narrowing): %s — adjust target table schema to proceed", formatNarrowingSummary(diff.ColumnIssues))
			rep.Tables = append(rep.Tables, tb)
			continue
		}
		if syncDDL && sch != nil {
			created, colsAdded, err := a.Engine.ApplyRemoteTableSchema(ctx, sch)
			if err != nil {
				tb.Error = fmt.Sprintf("apply schema: %v", err)
				rep.Tables = append(rep.Tables, tb)
				continue
			}
			tb.TableCreated = created
			tb.ColumnsAdded = colsAdded
			if created {
				rep.TablesCreated++
			}
			rep.ColumnsAdded += colsAdded
		}
		rowsApplied, err := a.BootstrapTableSnapshot(ctx, tbl, sourceNode)
		tb.RowsApplied = rowsApplied
		rep.TotalRowsApplied += rowsApplied
		if err != nil {
			tb.Error = fmt.Sprintf("bootstrap snapshot: %v", err)
		} else {
			rep.TablesSynced++
		}
		rep.Tables = append(rep.Tables, tb)
	}
	finalizeBootstrapReportStatus(rep)
	rep.DurationMS = time.Since(start).Milliseconds()
	return rep, nil
}

// CompareWholeDatabaseBetween runs 16-bucket Merkle consistency verification across every active synced table
// in FK topological order between any reachable sourceNode and targetNode.
func (a *NodeAgent) CompareWholeDatabaseBetween(ctx context.Context, sourceNode, targetNode *topology.Node) (*model.WholeDBReconcileReport, error) {
	return a.compareWholeDatabaseBetween(ctx, sourceNode, targetNode, auditReportOutput{})
}

func (a *NodeAgent) CompareWholeDatabaseWithDetails(ctx context.Context, sourceNode, targetNode *topology.Node, details *AuditDetails) (*model.WholeDBReconcileReport, error) {
	return a.compareWholeDatabaseBetween(ctx, sourceNode, targetNode, auditReportOutput{compact: true, details: details})
}

func (a *NodeAgent) compareWholeDatabaseBetween(ctx context.Context, sourceNode, targetNode *topology.Node, output auditReportOutput) (*model.WholeDBReconcileReport, error) {
	start := time.Now()
	tables := a.Engine.ActiveSyncedTables(ctx)
	out := &model.WholeDBReconcileReport{
		SourceNodeID: sourceNode.ID,
		TargetNodeID: targetNode.ID,
		Consistent:   true,
		TotalTables:  len(tables),
		Reports:      make([]model.AuditReport, 0, len(tables)),
	}
	for _, tbl := range tables {
		if ctx.Err() != nil {
			return out, ctx.Err()
		}
		r, err := a.compareNodes(ctx, tbl, sourceNode, targetNode, output)
		if err != nil {
			return nil, fmt.Errorf("compare table %s: %w", tbl, err)
		}
		if r != nil {
			out.Reports = append(out.Reports, *r)
			out.TotalMatchedRows += r.MatchedCount
			if !r.Consistent {
				out.Consistent = false
				out.DriftedTables++
			}
		}
	}
	out.DurationMS = time.Since(start).Milliseconds()
	return out, nil
}

// CompareWholeDatabase runs 16-bucket Merkle consistency verification between this node and targetNode.
func (a *NodeAgent) CompareWholeDatabase(ctx context.Context, targetNode *topology.Node) (*model.WholeDBReconcileReport, error) {
	cfg := a.Engine.Config()
	if cfg == nil || cfg.Topology == nil {
		return nil, fmt.Errorf("missing cluster config")
	}
	me, ok := cfg.Topology.Get(a.Engine.NodeID())
	if !ok {
		return nil, fmt.Errorf("local node %q not found in topology", a.Engine.NodeID())
	}
	return a.CompareWholeDatabaseBetween(ctx, me, targetNode)
}

// RepairWholeDatabaseBetween reconciles and heals all drifted tables in FK topological order between sourceNode and targetNode
// using the requested RepairMode (SOURCE_WINS, MERGE_KEEP_SOURCE, or MERGE_KEEP_TARGET).
// In SOURCE_WINS mode, executes a 2-phase FK-safe pass:
//   - Phase 1 (Parents -> Children): Upsert missing & mismatched rows across all tables.
//   - Phase 2 (Children -> Parents, reverse FK order): Delete extra rows so child rows are removed before parent rows!
func (a *NodeAgent) RepairWholeDatabaseBetween(
	ctx context.Context,
	sourceNode, targetNode *topology.Node,
	mode model.ReconcileRepairMode,
) (*model.WholeDBReconcileReport, error) {
	return a.RepairWholeDatabaseBetweenWithID(ctx, sourceNode, targetNode, mode, "")
}

// RepairWholeDatabaseBetweenWithID runs RepairWholeDatabaseBetween with a stable repairID for idempotent retries
// and accurate applied / skipped / DLQ / verification telemetry.
func (a *NodeAgent) RepairWholeDatabaseBetweenWithID(
	ctx context.Context,
	sourceNode, targetNode *topology.Node,
	mode model.ReconcileRepairMode,
	repairID string,
) (*model.WholeDBReconcileReport, error) {
	release, err := a.acquireWholeDBLock("repair:" + sourceNode.ID + "->" + targetNode.ID)
	if err != nil {
		return nil, err
	}
	defer release()

	start := time.Now()
	validatedMode, err := ValidateRepairMode(mode)
	if err != nil {
		return nil, err
	}
	mode = validatedMode
	repairID = strings.TrimSpace(repairID)
	if repairID == "" {
		repairID = uuid.NewString()
	}
	releaseID, err := a.acquireWholeDBLock("repair-id:" + repairID)
	if err != nil {
		return nil, err
	}
	defer releaseID()
	ctx, leader := a.LeaderWriteContext(ctx)
	if !leader {
		return nil, storage.ErrLeaseFenced
	}
	cfg := a.Engine.Config()
	if cfg == nil {
		return nil, fmt.Errorf("no active configuration for whole-database repair")
	}
	key, _ := repairJobKey(repairID)
	group := "repair_whole:" + strings.TrimPrefix(key, storage.RepairJobKeyPrefix)
	key = "whole_db_noop:" + key
	version, raw, found, err := a.Engine.DB().LoadConfig(ctx, key)
	if err != nil {
		return nil, err
	}
	if found {
		var saved model.WholeDBReconcileReport
		if err := json.Unmarshal(raw, &saved); err != nil {
			return nil, err
		}
		if saved.SourceNodeID != sourceNode.ID || saved.TargetNodeID != targetNode.ID || saved.RepairMode != mode || version != cfg.Version {
			return nil, fmt.Errorf("repair %s belongs to a different direction, mode or configuration", repairID)
		}
		return &saved, nil
	}
	tables, err := a.bindWholeRepairTables(ctx, repairID, group, sourceNode.ID, targetNode.ID, mode, cfg.Version)
	if err != nil {
		return nil, err
	}
	out := &model.WholeDBReconcileReport{
		RepairID:     repairID,
		SourceNodeID: sourceNode.ID,
		TargetNodeID: targetNode.ID,
		RepairMode:   mode,
		Consistent:   true,
		Verified:     true,
		VerifyStatus: "CONSISTENT",
		TotalTables:  len(tables),
		Reports:      make([]model.AuditReport, 0, len(tables)),
	}
	finish := func() (*model.WholeDBReconcileReport, error) {
		out.DurationMS = time.Since(start).Milliseconds()
		if out.VerifyStatus == "NOOP" {
			raw, err := json.Marshal(out)
			if err != nil {
				return out, err
			}
			if err := a.saveWholeRepairRecord(ctx, key, group, cfg.Version, raw); err != nil {
				return out, err
			}
			_ = a.retainRepairReceipt(ctx, key)
		}
		if out.VerifyStatus == "NOOP" || out.VerifyStatus == "CONSISTENT" || out.VerifyStatus == "DRIFT_REMAINING" || out.VerifyStatus == "VERIFY_FAILED" {
			retainCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			_ = a.retainRepairReceipt(retainCtx, group)
			cancel()
		}
		return out, nil
	}

	if mode == model.RepairModeSourceWins && len(tables) > 1 {
		appliedByTable := make(map[string]int, len(tables))
		// Preserve FK order and let each phase resume its own durable operation plan.
		for _, phase := range []string{"upserts", "deletes"} {
			for i := range tables {
				if ctx.Err() != nil {
					return out, ctx.Err()
				}
				tbl := tables[i]
				if phase == "deletes" {
					tbl = tables[len(tables)-1-i]
				}
				phaseID := repairID + "/" + phase + "/" + tbl
				_, bd, err := a.executeRepairJob(ctx, tbl, sourceNode, targetNode, mode, phaseID, nil,
					repairJobOptions{Phase: phase, BudgetGroup: group})
				if err != nil {
					return out, fmt.Errorf("repair table %s (%s): %w", tbl, phase, err)
				}
				out.TotalPlannedRows += bd.PlannedCount
				out.TotalAppliedRows += bd.AppliedCount
				out.TotalRepairedRows += bd.TotalRepaired
				out.TotalSkippedRows += bd.SkippedCount
				out.TotalConcurrentSkipped += bd.ConcurrentSkippedCount
				out.TotalTombstoneProtected += bd.TombstoneProtectedCount
				out.TotalDLQRows += bd.DLQCount
				out.TotalToTargetRows += bd.ToTargetRows
				out.TotalToSourceRows += bd.ToSourceRows
				out.TotalDeletedRows += bd.DeletedRows
				appliedByTable[tbl] += bd.AppliedCount
			}
		}
		// Phase 3: Re-verify final consistency across all tables (record explicit VERIFY_FAILED instead of hiding committed writes)
		for _, tbl := range tables {
			if ctx.Err() != nil {
				out.Verified = false
				out.Consistent = false
				out.VerifyStatus = "VERIFY_FAILED"
				out.VerifyError = ctx.Err().Error()
				return finish()
			}
			afterRep, err := a.verifyWholeRepairTable(ctx, tbl, sourceNode, targetNode)
			if err != nil {
				out.Verified = false
				out.Consistent = false
				out.VerifyStatus = "VERIFY_FAILED"
				if out.VerifyError == "" {
					out.VerifyError = fmt.Sprintf("verify table %s: %v", tbl, err)
				}
				continue
			}
			if afterRep != nil {
				afterRep.DetailsTruncated = !afterRep.Consistent
				out.Reports = append(out.Reports, *afterRep)
				out.TotalMatchedRows += afterRep.MatchedCount
				if afterRep.Consistent {
					out.TotalVerifiedRows += appliedByTable[tbl]
				}
				if !afterRep.Consistent {
					out.Consistent = false
					out.DriftedTables++
				}
			}
		}
		if out.Verified {
			if out.Consistent {
				if out.TotalPlannedRows == 0 {
					out.VerifyStatus = "NOOP"
				} else {
					out.VerifyStatus = "CONSISTENT"
				}
			} else {
				out.VerifyStatus = "DRIFT_REMAINING"
			}
		}
		return finish()
	}

	for _, tbl := range tables {
		if ctx.Err() != nil {
			return out, ctx.Err()
		}
		afterRep, bd, err := a.executeRepairJob(ctx, tbl, sourceNode, targetNode, mode, repairID+"/table/"+tbl, nil,
			repairJobOptions{Compact: true, BudgetGroup: group})
		if err != nil {
			return nil, fmt.Errorf("repair table %s: %w", tbl, err)
		}
		out.TotalPlannedRows += bd.PlannedCount
		out.TotalAppliedRows += bd.AppliedCount
		out.TotalRepairedRows += bd.TotalRepaired
		out.TotalVerifiedRows += bd.VerifiedCount
		out.TotalSkippedRows += bd.SkippedCount
		out.TotalConcurrentSkipped += bd.ConcurrentSkippedCount
		out.TotalTombstoneProtected += bd.TombstoneProtectedCount
		out.TotalDLQRows += bd.DLQCount
		out.TotalToTargetRows += bd.ToTargetRows
		out.TotalToSourceRows += bd.ToSourceRows
		out.TotalDeletedRows += bd.DeletedRows
		if !bd.Verified {
			out.Verified = false
			out.Consistent = false
			out.VerifyStatus = "VERIFY_FAILED"
			if out.VerifyError == "" {
				out.VerifyError = fmt.Sprintf("verify table %s: %s", tbl, bd.VerifyError)
			}
		}
		if afterRep != nil {
			out.Reports = append(out.Reports, *afterRep)
			out.TotalMatchedRows += afterRep.MatchedCount
			if !afterRep.Consistent {
				out.Consistent = false
				out.DriftedTables++
			}
		}
	}
	if out.Verified {
		if out.Consistent {
			if out.TotalPlannedRows == 0 {
				out.VerifyStatus = "NOOP"
			} else {
				out.VerifyStatus = "CONSISTENT"
			}
		} else {
			out.VerifyStatus = "DRIFT_REMAINING"
		}
	}
	return finish()
}

// Bind a whole repair to its original table list. A retry after a child
// receipt was compacted cannot pick up a newly discovered table.
func (a *NodeAgent) bindWholeRepairTables(ctx context.Context, id, key, source, target string, mode model.ReconcileRepairMode, version int64) ([]string, error) {
	type binding struct {
		Source, Target string
		Mode           model.ReconcileRepairMode
		Tables         []string
	}
	db := a.Engine.DB()
	savedVersion, raw, exists, err := db.LoadConfig(ctx, key)
	if err != nil {
		return nil, err
	}
	if exists {
		var saved binding
		if err := json.Unmarshal(raw, &saved); err != nil {
			return nil, err
		}
		if savedVersion != version || saved.Source != source || saved.Target != target || saved.Mode != mode {
			return nil, repairPlanMismatch(id)
		}
		return saved.Tables, nil
	}
	tables := a.Engine.ActiveSyncedTables(ctx)
	raw, err = json.Marshal(binding{Source: source, Target: target, Mode: mode, Tables: tables})
	if err != nil {
		return nil, err
	}
	return tables, a.saveWholeRepairRecord(ctx, key, key, version, raw)
}

func (a *NodeAgent) saveWholeRepairRecord(ctx context.Context, key, group string, version int64, raw []byte) error {
	t := a.Tuning()
	return storage.SaveRepairConfigBatch(ctx, a.Engine.DB(), func(yield func(storage.RepairConfigRecord, error) bool) {
		yield(storage.RepairConfigRecord{Key: key, Version: version, Payload: raw, InsertOnly: true}, nil)
	}, storage.RepairPlanBudget{
		Key: key, Group: group, ReservedBytes: int64(len(raw)), JobLimitBytes: int64(t.RepairJobMaxMB) << 20,
		NodeLimitBytes: int64(t.RepairNodeMaxMB) << 20,
	})
}

// RepairWholeDatabase reconciles and heals all drifted tables in FK topological order (parents before children for upserts).
func (a *NodeAgent) RepairWholeDatabase(ctx context.Context, targetNode *topology.Node) (*model.WholeDBReconcileReport, error) {
	cfg := a.Engine.Config()
	if cfg == nil || cfg.Topology == nil {
		return nil, fmt.Errorf("missing cluster config")
	}
	me, ok := cfg.Topology.Get(a.Engine.NodeID())
	if !ok {
		return nil, fmt.Errorf("local node %q not found in topology", a.Engine.NodeID())
	}
	return a.RepairWholeDatabaseBetween(ctx, me, targetNode, model.RepairModeSourceWins)
}

// --- Data Plane Whole-DB Schema Endpoints ---

func (a *NodeAgent) handleGetSchema(w http.ResponseWriter, r *http.Request) {
	if !a.verifyInbound(w, r, nil) {
		return
	}
	var (
		schemas []*storage.TableSchema
		deps    map[string][]string
		err     error
	)
	if r.URL.Query().Get("all") == "1" {
		schemas, deps, err = a.Engine.ListAllBusinessSchemas(r.Context())
	} else {
		schemas, deps, err = a.Engine.ListLocalSchemas(r.Context())
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSONForReq(w, r, http.StatusOK, transport.SchemaSnapshotResponse{
		NodeID:      a.Engine.NodeID(),
		Schemas:     schemas,
		FKDeps:      deps,
		SkippedNoPK: a.Engine.SkippedNoPKTables(),
	})
}

func (a *NodeAgent) handleApplySchema(w http.ResponseWriter, r *http.Request) {
	body, ok := a.readVerifiedBody(w, r)
	if !ok {
		return
	}
	var req transport.SchemaApplyRequest
	if err := json.Unmarshal(body, &req); err != nil || req.Schema == nil {
		http.Error(w, "invalid schema apply payload", http.StatusBadRequest)
		return
	}
	if req.DryRun {
		diff, err := a.Engine.DiffRemoteTableSchema(r.Context(), req.Schema)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		writeJSON(w, http.StatusOK, transport.SchemaApplyResponse{
			Diff:          diff,
			ColumnIssues:  diff.ColumnIssues,
			UnsafeChanges: diff.UnsafeChanges,
		})
		return
	}
	created, added, diff, err := a.Engine.ApplyRemoteTableSchemaDetailed(r.Context(), req.Schema)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	resp := transport.SchemaApplyResponse{
		TableCreated: created,
		ColumnsAdded: added,
		Diff:         diff,
	}
	if diff != nil {
		resp.ColumnIssues = diff.ColumnIssues
		resp.UnsafeChanges = diff.UnsafeChanges
	}
	writeJSON(w, http.StatusOK, resp)
}

func (a *NodeAgent) handleSchemaDiscover(w http.ResponseWriter, r *http.Request) {
	if !a.verifyInbound(w, r, nil) {
		return
	}
	rep, err := a.DiscoverSchema(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, rep)
}
