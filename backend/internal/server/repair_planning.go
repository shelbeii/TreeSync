package server

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/reconcile"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func (a *NodeAgent) loadOrBuildRepairPlan(ctx context.Context, cfg *model.ClusterConfig, rule *rules.SyncRule,
	local, source, target *topology.Node, key string, report *model.AuditReport, job *repairManifest, opts repairJobOptions,
) (*model.AuditReport, error) {
	version, raw, found, err := a.Engine.DB().LoadConfig(ctx, key)
	if err != nil {
		return report, err
	}
	if found {
		var header struct{ Format int }
		if err := json.Unmarshal(raw, &header); err != nil {
			return report, err
		}
		if header.Format == repairExpiredFormat && opts.Phase == "" && !opts.GapRecovery && !opts.Compact {
			return report, ErrRepairReceiptExpired
		}
		if version != job.Version {
			return report, repairPlanMismatch(job.ID)
		}
		switch header.Format {
		case repairPlanFormat, repairExpiredFormat:
			var saved repairManifest
			if err := json.Unmarshal(raw, &saved); err != nil {
				return report, err
			}
			if (saved.Format == repairPlanFormat && !saved.Paged) || saved.ID != job.ID || saved.Table != job.Table || saved.Source != job.Source ||
				saved.Target != job.Target || saved.Mode != job.Mode || saved.Version != job.Version ||
				saved.Phase != job.Phase || saved.GapRecovery != job.GapRecovery {
				return report, repairPlanMismatch(job.ID)
			}
			for dir, next := range saved.Next {
				if next < 0 || next > saved.PageCount[dir] {
					return report, fmt.Errorf("invalid checkpoint for repair %s", job.ID)
				}
			}
			*job = saved
			return report, nil
		case 0:
			if err := a.checkRepairCapacity(ctx); err != nil {
				return report, err
			}
			return report, a.migrateInlineRepairPlan(ctx, cfg, key, job, raw, opts.BudgetGroup)
		default:
			return report, fmt.Errorf("unsupported repair plan format %d", header.Format)
		}
	}

	if err := a.checkRepairCapacity(ctx); err != nil {
		return report, err
	}
	workCtx, cleanup, err := a.beginRepairTemp(ctx)
	if err != nil {
		return report, repairTempError(err)
	}
	defer cleanup()
	return a.buildRepairPlan(workCtx, cfg, rule, local, source, target, key, report, job, opts.BudgetGroup)
}

func (a *NodeAgent) buildRepairPlan(ctx context.Context, cfg *model.ClusterConfig, rule *rules.SyncRule,
	local, source, target *topology.Node, key string, report *model.AuditReport, job *repairManifest, group string,
) (*model.AuditReport, error) {
	var details *AuditDetails
	var err error
	if report == nil {
		details, err = openAuditDetails(ctx, false)
		if err != nil {
			return nil, repairTempError(err)
		}
		defer details.Close()
		report, err = a.CompareNodesWithDetails(ctx, job.Table, source, target, details)
		if err != nil {
			return nil, repairTempError(err)
		}
		size, err := details.Seal()
		if err != nil {
			return nil, repairTempError(err)
		}
		repairWorkspace(ctx).sealed = size
		report.DetailsTruncated = !report.Consistent
	}
	if report.SourceNodeID != source.ID || report.TargetNodeID != target.ID {
		return report, fmt.Errorf("repair report does not match the selected nodes")
	}
	if details == nil && (report.DetailID != "" || report.DetailsTruncated || compactReportMissingRows(report)) {
		return report, fmt.Errorf("repair requires complete comparison evidence")
	}
	t := a.Tuning()
	staging, err := openRepairPlanStaging(ctx, job, int64(t.RepairJobMaxMB)<<20)
	if err != nil {
		return report, repairTempError(err)
	}
	defer staging.Close()
	if err := a.stageRepairRows(ctx, cfg, rule, local, source, target, report, details, staging); err != nil {
		return report, repairTempError(err)
	}
	if report.Consistent && job.Phase == "" && job.Summary.PlannedCount == 0 {
		job.NoopReport = report
	}
	if err := a.checkRepairConfig(ctx, cfg); err != nil {
		return report, err
	}
	return report, staging.publish(ctx, a.Engine.DB(), key, group, true, int64(t.RepairNodeMaxMB)<<20)
}

func compactReportMissingRows(report *model.AuditReport) bool {
	counts := report.DifferenceCounts
	return counts != nil && (counts.Missing != len(report.MissingOnTarget) || counts.Extra != len(report.ExtraOnTarget) ||
		counts.Mismatch != len(report.MismatchedRows))
}

func repairPlanMismatch(id string) error {
	return fmt.Errorf("repair %s belongs to a different table, direction, mode or configuration", id)
}

func (a *NodeAgent) migrateInlineRepairPlan(ctx context.Context, cfg *model.ClusterConfig, key string, job *repairManifest, raw []byte, group string) error {
	var old repairJob
	if err := model.DecodeJSONPreserveNumbers(raw, &old); err != nil {
		return err
	}
	if old.ID != job.ID || old.Table != job.Table || old.Source != job.Source || old.Target != job.Target || old.Mode != job.Mode || old.Version != job.Version {
		return repairPlanMismatch(job.ID)
	}
	job.NoopReport = old.NoopReport
	job.Summary.TombstoneProtectedCount = old.Protected
	ctx, cleanup, err := a.beginRepairTemp(ctx)
	if err != nil {
		return repairTempError(err)
	}
	defer cleanup()
	staging, err := openRepairPlanStaging(ctx, job, 0)
	if err != nil {
		return repairTempError(err)
	}
	defer staging.Close()
	for dir, ops := range [2][]repairOperation{old.ToTarget, old.ToSource} {
		for _, op := range ops {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := staging.add(repairDirection(dir), op); err != nil {
				return repairTempError(err)
			}
		}
	}
	if err := a.checkRepairConfig(ctx, cfg); err != nil {
		return err
	}
	return staging.publish(ctx, a.Engine.DB(), key, group, false, 0)
}

func (a *NodeAgent) stageRepairRows(ctx context.Context, cfg *model.ClusterConfig, rule *rules.SyncRule,
	local, source, target *topology.Node, report *model.AuditReport, details *AuditDetails, staging *repairPlanStaging,
) error {
	job := staging.job
	hashVersion := max(report.HashVersion, reconcile.HashVersion1)
	upsert := func(dir repairDirection, diff model.AuditRowDiff) error {
		origin, dest := source, target
		body, originHash, destHash := diff.SourceRow, diff.SourceHash, diff.TargetHash
		if dir == repairToSource {
			origin, dest = target, source
			body, originHash, destHash = diff.TargetRow, diff.TargetHash, diff.SourceHash
		}
		evt := a.buildRepairEvent(ctx, cfg, rule, job.ID, job.Table, model.OpRepairUpsert, origin, dest, diff.PKValue, body)
		evt.ExpectedHashVersion, evt.ExpectedTargetHash, evt.ExpectedAbsent = hashVersion, destHash, destHash == ""
		return staging.add(dir, repairOperation{Event: evt, SourceHash: originHash})
	}
	if job.Phase != "deletes" {
		if err := visitRepairDiffs(ctx, report, details, AuditMissing, false, func(diff model.AuditRowDiff, _ int) error {
			return upsert(repairToTarget, diff)
		}); err != nil {
			return err
		}
		dir := repairToTarget
		if job.Mode == model.RepairModeMergeKeepTarget {
			dir = repairToSource
		}
		if err := visitRepairDiffs(ctx, report, details, AuditMismatch, dir == repairToSource, func(diff model.AuditRowDiff, _ int) error {
			return upsert(dir, diff)
		}); err != nil {
			return err
		}
	}
	if job.Phase == "upserts" {
		return nil
	}
	if job.Mode == model.RepairModeSourceWins {
		return visitRepairDiffs(ctx, report, details, AuditExtra, true, func(diff model.AuditRowDiff, _ int) error {
			if a.isUnassignedLegacyAutoOriginRow(ctx, source, rule, diff.PKValue) {
				job.Summary.TombstoneProtectedCount++
				return nil
			}
			evt := a.buildRepairEvent(ctx, cfg, rule, job.ID, job.Table, model.OpRevokeDelete, source, target, diff.PKValue, diff.TargetRow)
			evt.BeforeData, evt.ExpectedHashVersion, evt.ExpectedTargetHash = diff.TargetRow, hashVersion, diff.TargetHash
			return staging.add(repairToTarget, repairOperation{Event: evt})
		})
	}
	// A history gap can also have removed the source's tombstone.
	if job.GapRecovery {
		if details == nil {
			job.Summary.TombstoneProtectedCount += len(report.ExtraOnTarget)
		} else {
			job.Summary.TombstoneProtectedCount += report.DifferenceCounts.Extra
		}
		return nil
	}
	var batch []model.AuditRowDiff
	var bytes int
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		keys := make([]string, len(batch))
		for i, diff := range batch {
			keys[i] = diff.PKValue
		}
		metas, err := a.repairSourceMetas(ctx, cfg, local, source, job.Table, keys)
		if err != nil {
			return err
		}
		for _, diff := range batch {
			if conflict.IsDeletedRowMeta(metas[diff.PKValue]) {
				job.Summary.TombstoneProtectedCount++
				continue
			}
			if err := upsert(repairToSource, diff); err != nil {
				return err
			}
		}
		clear(batch)
		batch, bytes = batch[:0], 0
		return nil
	}
	err := visitRepairDiffs(ctx, report, details, AuditExtra, true, func(diff model.AuditRowDiff, size int) error {
		if len(batch) == repairPageSize || (len(batch) > 0 && bytes+size > repairPlanPageBytes) {
			if err := flush(); err != nil {
				return err
			}
		}
		batch, bytes = append(batch, diff), bytes+size
		return nil
	})
	if err != nil {
		return err
	}
	return flush()
}

func (a *NodeAgent) repairSourceMetas(ctx context.Context, cfg *model.ClusterConfig, local, source *topology.Node, table string, keys []string) (map[string]*conflict.RowMeta, error) {
	if source.ID != a.Engine.NodeID() {
		return a.Client.FetchRowMetaBatch(ctx, cfg.Topology, source, local, table, keys)
	}
	if db, ok := a.Engine.DB().(storage.BatchCapableAdapter); ok {
		return db.BatchGetRowMeta(ctx, table, keys)
	}
	return nil, fmt.Errorf("source adapter cannot check deletion evidence")
}

func visitRepairDiffs(ctx context.Context, report *model.AuditReport, details *AuditDetails, kind AuditDifferenceKind, useTarget bool,
	visit func(model.AuditRowDiff, int) error,
) error {
	if details != nil {
		return details.visitRepairRows(ctx, report.TableName, kind, func(row AuditDetailRow) error {
			diff := model.AuditRowDiff{PKValue: row.PK, SourceHash: row.SourceHash, TargetHash: row.TargetHash}
			var err error
			if useTarget {
				diff.TargetRow, err = decodeAuditRow(row.TargetRow)
			} else {
				diff.SourceRow, err = decodeAuditRow(row.SourceRow)
			}
			if err != nil {
				return err
			}
			return visit(diff, len(row.PK)+len(row.SourceRow)+len(row.TargetRow))
		})
	}
	rows := [3][]model.AuditRowDiff{report.MissingOnTarget, report.MismatchedRows, report.ExtraOnTarget}
	for _, diff := range rows[kind-1] {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := visit(diff, 0); err != nil {
			return err
		}
	}
	return nil
}
