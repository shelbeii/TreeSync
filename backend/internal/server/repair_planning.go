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
	"github.com/treesync/treesync/internal/transport"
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
	needOriginOwnerMeta := rule != nil && rule.ScopeType == rules.ScopeSubtreeRouted && rule.EffectiveOwnerMode() != rules.OwnerModeColumn

	upsertWithMeta := func(dir repairDirection, diff model.AuditRowDiff, originMeta *conflict.RowMeta, hasMeta bool) error {
		origin, dest := source, target
		body, originHash, destHash := diff.SourceRow, diff.SourceHash, diff.TargetHash
		if dir == repairToSource {
			origin, dest = target, source
			body, originHash, destHash = diff.TargetRow, diff.TargetHash, diff.SourceHash
		}
		evt := a.buildRepairEventWithMeta(ctx, cfg, rule, job.ID, job.Table, model.OpRepairUpsert, origin, dest, diff.PKValue, body, originMeta, hasMeta)
		evt.ExpectedHashVersion, evt.ExpectedTargetHash, evt.ExpectedAbsent = hashVersion, destHash, destHash == ""
		return staging.add(dir, repairOperation{Event: evt, SourceHash: originHash})
	}
	emitUpsertsBatched := func(dir repairDirection, diffs []model.AuditRowDiff) error {
		if len(diffs) == 0 {
			return nil
		}
		var originMetas map[string]*conflict.RowMeta
		if needOriginOwnerMeta {
			origin := source
			if dir == repairToSource {
				origin = target
			}
			keys := make([]string, len(diffs))
			for i, d := range diffs {
				keys[i] = d.PKValue
			}
			// Best-effort batched prefetch from actual origin node (eliminating coordinator-DB ownership corruption & N+1 SQL).
			originMetas, _ = a.repairNodeMetas(ctx, cfg, local, origin, job.Table, keys)
		}
		for _, d := range diffs {
			var om *conflict.RowMeta
			if originMetas != nil {
				om = originMetas[d.PKValue]
			}
			if err := upsertWithMeta(dir, d, om, needOriginOwnerMeta); err != nil {
				return err
			}
		}
		return nil
	}
	if job.Phase != "deletes" {
		if job.Mode == model.RepairModeSourceWins {
			var batch []model.AuditRowDiff
			if err := visitRepairDiffs(ctx, report, details, AuditMissing, false, func(diff model.AuditRowDiff, _ int) error {
				batch = append(batch, diff)
				if len(batch) >= repairPageSize {
					if err := emitUpsertsBatched(repairToTarget, batch); err != nil {
						return err
					}
					batch = batch[:0]
				}
				return nil
			}); err != nil {
				return err
			}
			if err := emitUpsertsBatched(repairToTarget, batch); err != nil {
				return err
			}
		} else {
			// In MERGE_KEEP_SOURCE / MERGE_KEEP_TARGET (including background RunAutoReconcilePass),
			// check target's _sync_row_meta deletion tombstones before pushing AuditMissing rows so
			// rows intentionally deleted on target are never resurrected cluster-wide!
			var missingBatch []model.AuditRowDiff
			var missingBytes int
			flushMissing := func() error {
				if len(missingBatch) == 0 {
					return nil
				}
				keys := make([]string, len(missingBatch))
				for i, diff := range missingBatch {
					keys[i] = diff.PKValue
				}
				metas, err := a.repairNodeMetas(ctx, cfg, local, target, job.Table, keys)
				if err != nil {
					return err
				}
				live := make([]model.AuditRowDiff, 0, len(missingBatch))
				for _, diff := range missingBatch {
					if conflict.IsDeletedRowMeta(metas[diff.PKValue]) {
						job.Summary.TombstoneProtectedCount++
						continue
					}
					live = append(live, diff)
				}
				if err := emitUpsertsBatched(repairToTarget, live); err != nil {
					return err
				}
				clear(missingBatch)
				missingBatch, missingBytes = missingBatch[:0], 0
				return nil
			}
			if err := visitRepairDiffs(ctx, report, details, AuditMissing, false, func(diff model.AuditRowDiff, size int) error {
				if len(missingBatch) == repairPageSize || (len(missingBatch) > 0 && missingBytes+size > repairPlanPageBytes) {
					if err := flushMissing(); err != nil {
						return err
					}
				}
				missingBatch, missingBytes = append(missingBatch, diff), missingBytes+size
				return nil
			}); err != nil {
				return err
			}
			if err := flushMissing(); err != nil {
				return err
			}
		}
		dir := repairToTarget
		if job.Mode == model.RepairModeMergeKeepTarget {
			dir = repairToSource
		}
		var misBatch []model.AuditRowDiff
		if err := visitRepairDiffs(ctx, report, details, AuditMismatch, dir == repairToSource, func(diff model.AuditRowDiff, _ int) error {
			misBatch = append(misBatch, diff)
			if len(misBatch) >= repairPageSize {
				if err := emitUpsertsBatched(dir, misBatch); err != nil {
					return err
				}
				misBatch = misBatch[:0]
			}
			return nil
		}); err != nil {
			return err
		}
		if err := emitUpsertsBatched(dir, misBatch); err != nil {
			return err
		}
	}
	if job.Phase == "upserts" {
		return nil
	}
	if job.Mode == model.RepairModeSourceWins {
		needAutoOriginCheck := source != nil &&
			rule.ScopeType == rules.ScopeSubtreeRouted && rule.EffectiveOwnerMode() == rules.OwnerModeAutoOrigin
		if !needAutoOriginCheck {
			var delBatch []model.AuditRowDiff
			flushDel := func() error {
				if len(delBatch) == 0 {
					return nil
				}
				var originMetas map[string]*conflict.RowMeta
				if needOriginOwnerMeta {
					keys := make([]string, len(delBatch))
					for i, d := range delBatch {
						keys[i] = d.PKValue
					}
					originMetas, _ = a.repairNodeMetas(ctx, cfg, local, source, job.Table, keys)
				}
				for _, diff := range delBatch {
					var om *conflict.RowMeta
					if originMetas != nil {
						om = originMetas[diff.PKValue]
					}
					evt := a.buildRepairEventWithMeta(ctx, cfg, rule, job.ID, job.Table, model.OpRevokeDelete, source, target, diff.PKValue, diff.TargetRow, om, needOriginOwnerMeta)
					evt.BeforeData, evt.ExpectedHashVersion, evt.ExpectedTargetHash = diff.TargetRow, hashVersion, diff.TargetHash
					if err := staging.add(repairToTarget, repairOperation{Event: evt}); err != nil {
						return err
					}
				}
				delBatch = delBatch[:0]
				return nil
			}
			if err := visitRepairDiffs(ctx, report, details, AuditExtra, true, func(diff model.AuditRowDiff, _ int) error {
				delBatch = append(delBatch, diff)
				if len(delBatch) >= repairPageSize {
					return flushDel()
				}
				return nil
			}); err != nil {
				return err
			}
			return flushDel()
		}
		// Batch AUTO_ORIGIN legacy-row protection in repairPageSize (100) chunks (for BOTH local AND remote
		// sources, failing closed on DB/RPC errors!) so unassigned legacy rows physically present on source
		// are never destroyed via OpRevokeDelete during SOURCE_WINS repair!
		chunk := make([]model.AuditRowDiff, 0, repairPageSize)
		flushChunk := func() error {
			if len(chunk) == 0 {
				return nil
			}
			pks := make([]string, len(chunk))
			for i, d := range chunk {
				pks[i] = d.PKValue
			}
			var metas map[string]*conflict.RowMeta
			if source.ID == a.Engine.NodeID() {
				if batchDB, ok := a.Engine.DB().(storage.BatchCapableAdapter); ok {
					var err error
					metas, err = batchDB.BatchGetRowMeta(ctx, rule.TableName, pks)
					if err != nil {
						return fmt.Errorf("batch check AUTO_ORIGIN metadata for %s: %w", rule.TableName, err)
					}
				}
			} else {
				var err error
				metas, err = a.repairNodeMetas(ctx, cfg, local, source, rule.TableName, pks)
				if err != nil {
					return fmt.Errorf("batch check remote AUTO_ORIGIN metadata on %s for %s: %w", source.ID, rule.TableName, err)
				}
			}
			var unassignedPKs []string
			if metas != nil {
				for _, pk := range pks {
					if m := metas[pk]; m == nil || m.OwnerNodeID == "" {
						unassignedPKs = append(unassignedPKs, pk)
					}
				}
			}
			var existingRows map[string]map[string]any
			var remoteExistingHashes map[string]string
			if len(unassignedPKs) > 0 {
				if source.ID == a.Engine.NodeID() {
					if rowDB, ok := a.Engine.DB().(storage.BatchRowLookupAdapter); ok {
						var err error
						existingRows, err = rowDB.BatchGetRowsByPK(ctx, rule.TableName, rule.PrimaryKey, unassignedPKs)
						if err != nil {
							return fmt.Errorf("batch check AUTO_ORIGIN legacy rows for %s: %w", rule.TableName, err)
						}
					}
				} else {
					probeRes, pErr := a.Client.ProbeRepair(ctx, cfg.Topology, source, local, transport.RepairProbeRequest{
						TableName:     rule.TableName,
						ConfigVersion: cfg.Version,
						HashVersion:   hashVersion,
						PKValues:      unassignedPKs,
					})
					if pErr != nil {
						return fmt.Errorf("probe remote AUTO_ORIGIN legacy rows on %s for %s: %w", source.ID, rule.TableName, pErr)
					}
					remoteExistingHashes = probeRes.Hashes
				}
			}
			for _, diff := range chunk {
				var protected bool
				var srcMeta *conflict.RowMeta
				if metas != nil {
					srcMeta = metas[diff.PKValue]
					if srcMeta == nil || srcMeta.OwnerNodeID == "" {
						if source.ID != a.Engine.NodeID() {
							protected = remoteExistingHashes[diff.PKValue] != ""
						} else if existingRows != nil {
							protected = existingRows[diff.PKValue] != nil
						} else {
							row, rErr := a.Engine.DB().GetRowByPK(ctx, rule.TableName, rule.PrimaryKey, diff.PKValue)
							if rErr != nil {
								return fmt.Errorf("check AUTO_ORIGIN legacy row %s/%s: %w", rule.TableName, diff.PKValue, rErr)
							}
							protected = row != nil
						}
					}
				} else {
					var pErr error
					protected, pErr = a.isUnassignedLegacyAutoOriginRow(ctx, source, rule, diff.PKValue)
					if pErr != nil {
						return pErr
					}
				}
				if protected {
					job.Summary.TombstoneProtectedCount++
					continue
				}
				evt := a.buildRepairEventWithMeta(ctx, cfg, rule, job.ID, job.Table, model.OpRevokeDelete, source, target, diff.PKValue, diff.TargetRow, srcMeta, metas != nil)
				evt.BeforeData, evt.ExpectedHashVersion, evt.ExpectedTargetHash = diff.TargetRow, hashVersion, diff.TargetHash
				if err := staging.add(repairToTarget, repairOperation{Event: evt}); err != nil {
					return err
				}
			}
			chunk = chunk[:0]
			return nil
		}
		if err := visitRepairDiffs(ctx, report, details, AuditExtra, true, func(diff model.AuditRowDiff, _ int) error {
			chunk = append(chunk, diff)
			if len(chunk) >= repairPageSize {
				return flushChunk()
			}
			return nil
		}); err != nil {
			return err
		}
		return flushChunk()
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
		metas, err := a.repairNodeMetas(ctx, cfg, local, source, job.Table, keys)
		if err != nil {
			return err
		}
		live := make([]model.AuditRowDiff, 0, len(batch))
		for _, diff := range batch {
			if conflict.IsDeletedRowMeta(metas[diff.PKValue]) {
				job.Summary.TombstoneProtectedCount++
				continue
			}
			live = append(live, diff)
		}
		if err := emitUpsertsBatched(repairToSource, live); err != nil {
			return err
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

func (a *NodeAgent) repairNodeMetas(ctx context.Context, cfg *model.ClusterConfig, local, node *topology.Node, table string, keys []string) (map[string]*conflict.RowMeta, error) {
	if node.ID != a.Engine.NodeID() {
		return a.Client.FetchRowMetaBatch(ctx, cfg.Topology, node, local, table, keys)
	}
	if db, ok := a.Engine.DB().(storage.BatchCapableAdapter); ok {
		return db.BatchGetRowMeta(ctx, table, keys)
	}
	return nil, fmt.Errorf("adapter on %s cannot check deletion evidence", node.ID)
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
