package server

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

const repairOutcomePreviewBytes = 1 << 20

func completeRepairPage(summary *model.RepairBreakdown, node string, operations []repairOperation) []model.RepairRowOutcome {
	outcomes := make([]model.RepairRowOutcome, 0, len(operations))
	for _, op := range operations {
		switch op.Status {
		case string(conflict.ActionApplyRemote):
			summary.AppliedCount++
			if op.Event.Op == model.OpRevokeDelete {
				summary.DeletedRows++
			}
		case "SOURCE_CHANGED", "TARGET_CHANGED":
			summary.ConcurrentSkippedCount++
		case "DLQ":
			summary.DLQCount++
		default:
			summary.SkippedCount++
		}
		outcomes = append(outcomes, operationOutcome(node, op))
	}
	summary.PendingCount -= len(operations)
	summary.TotalRepaired = summary.AppliedCount
	return outcomes
}

func operationOutcome(node string, op repairOperation) model.RepairRowOutcome {
	return model.RepairRowOutcome{EventID: op.Event.EventID, NodeID: node, PKValue: op.Event.PKValue, Status: op.Status}
}

func readRepairSummary(ctx context.Context, db storage.DBAdapter, key string, job *repairManifest,
	report *model.AuditReport, details *AuditDetails,
) (model.RepairBreakdown, error) {
	summary := job.Summary
	consistent := report != nil && report.Consistent
	checkDrift := report != nil && !report.Consistent
	if consistent {
		summary.VerifiedCount = summary.AppliedCount
	} else if checkDrift {
		// Always reset before recounting verified rows from page outcomes so replaying a persisted
		// DRIFT_REMAINING manifest never adds on top of its previously persisted VerifiedCount.
		summary.VerifiedCount = 0
	}
	previewBytes := 0
	previewFull := false
	for dir, node := range [2]string{job.Target, job.Source} {
		for i := 0; i < job.PageCount[dir]; i++ {
			if previewFull && (!checkDrift || i >= job.Next[dir]) {
				break
			}
			page, err := loadRepairPlanPage(ctx, db, repairPageKey(key, repairDirection(dir), i), job)
			if err != nil {
				return job.Summary, err
			}
			if (i < job.Next[dir]) != (len(page.Outcomes) != 0) {
				return job.Summary, fmt.Errorf("repair %s has a page inconsistent with its checkpoint", job.ID)
			}
			var drift map[string]bool
			if checkDrift && len(page.Outcomes) > 0 {
				keys := make([]string, 0, len(page.Outcomes))
				for _, row := range page.Outcomes {
					if row.Status == string(conflict.ActionApplyRemote) {
						keys = append(keys, row.PKValue)
					}
				}
				drift, err = details.repairDriftKeys(ctx, job.Table, keys)
				if err != nil {
					return job.Summary, err
				}
			}
			for _, row := range page.Outcomes {
				if row.Status == string(conflict.ActionApplyRemote) && (consistent || (checkDrift && !drift[row.PKValue])) {
					row.Verified = true
					if checkDrift {
						summary.VerifiedCount++
					}
				}
				addRepairOutcomePreview(&summary, row, &previewBytes, &previewFull)
			}
			for _, op := range page.Operations {
				addRepairOutcomePreview(&summary, operationOutcome(node, op), &previewBytes, &previewFull)
				if previewFull {
					break
				}
			}
		}
	}
	summary.RowsTruncated = len(summary.Rows) < summary.PlannedCount
	return summary, nil
}

func addRepairOutcomePreview(summary *model.RepairBreakdown, row model.RepairRowOutcome, bytes *int, full *bool) {
	size := len(row.PKValue) + len(row.NodeID) + len(row.EventID) + len(row.Status)
	if *full || len(summary.Rows) >= repairPageSize || size > repairOutcomePreviewBytes-*bytes {
		*full = true
		return
	}
	summary.Rows = append(summary.Rows, row)
	*bytes += size
	*full = len(summary.Rows) == repairPageSize
}

func (a *NodeAgent) verifyRepairJob(ctx context.Context, cfg *model.ClusterConfig, source, target *topology.Node,
	key string, before *model.AuditReport, job *repairManifest, pages int, compact bool,
) (*model.AuditReport, model.RepairBreakdown, error) {
	report, summary, err := a.readRepairVerification(ctx, cfg, source, target, key, job, compact)
	summary.PagesProcessed = pages
	if err != nil {
		summary.Verified = false
		summary.VerifyStatus, summary.VerifyError = "VERIFY_FAILED", err.Error()
		// Start retention expiry window even on VERIFY_FAILED once all repair pages have committed
		// so transient verification failures never permanently leak RepairNodeMaxMB quota!
		if job.Format == repairPlanFormat && job.Next == job.PageCount && job.Summary.PendingCount == 0 {
			_ = a.persistRepairVerifyStatus(ctx, key, job, false, 0, "VERIFY_FAILED", err.Error())
			_ = a.retainRepairReceipt(ctx, key)
		}
		if before == nil {
			before = &model.AuditReport{TableName: job.Table, SourceNodeID: source.ID, TargetNodeID: target.ID}
		}
		return before, summary, nil
	}
	summary.Verified = true
	summary.VerifyStatus = "DRIFT_REMAINING"
	if report.Consistent {
		summary.VerifyStatus = "CONSISTENT"
	}
	// Persist observed verification status and start retention expiry window for ALL terminal completed plans
	// (both CONSISTENT and DRIFT_REMAINING) so compaction preserves accurate outcomes and never leaks RepairNodeMaxMB!
	if job.Format == repairPlanFormat && job.Next == job.PageCount && job.Summary.PendingCount == 0 {
		_ = a.persistRepairVerifyStatus(ctx, key, job, true, summary.VerifiedCount, summary.VerifyStatus, "")
		if err := a.retainRepairReceipt(ctx, key); err != nil {
			return report, summary, err
		}
	}
	return report, summary, nil
}

func (a *NodeAgent) persistRepairVerifyStatus(ctx context.Context, key string, job *repairManifest, verified bool, verifiedCount int, verifyStatus, verifyErr string) error {
	if job == nil || job.Format != repairPlanFormat {
		return nil
	}
	updated := *job
	updated.Summary.Verified = verified
	updated.Summary.VerifiedCount = verifiedCount
	updated.Summary.VerifyStatus = verifyStatus
	updated.Summary.VerifyError = verifyErr
	updated.Summary.Rows = nil
	updated.Summary.PagesProcessed = 0
	raw, err := json.Marshal(updated)
	if err != nil {
		return err
	}
	return a.Engine.DB().SaveConfig(ctx, key, updated.Version, raw)
}

func (a *NodeAgent) readRepairVerification(ctx context.Context, cfg *model.ClusterConfig, source, target *topology.Node,
	key string, job *repairManifest, compact bool,
) (_ *model.AuditReport, _ model.RepairBreakdown, verifyErr error) {
	if err := a.checkRepairConfig(ctx, cfg); err != nil {
		return nil, job.Summary, err
	}
	ctx, cleanup, err := a.beginRepairTemp(ctx)
	if err != nil {
		return nil, job.Summary, repairTempError(err)
	}
	defer cleanup()
	defer func() { verifyErr = repairTempError(verifyErr) }()
	details, err := openAuditDetails(ctx, false)
	if err != nil {
		return nil, job.Summary, err
	}
	defer details.Close()
	report, err := a.CompareNodesWithDetails(ctx, job.Table, source, target, details)
	if err != nil {
		return nil, job.Summary, err
	}
	if _, err := details.Seal(); err != nil {
		return nil, job.Summary, err
	}
	if err := a.checkRepairConfig(ctx, cfg); err != nil {
		return nil, job.Summary, err
	}
	summary, err := readRepairSummary(ctx, a.Engine.DB(), key, job, report, details)
	if err != nil {
		return nil, job.Summary, err
	}
	if !report.Consistent {
		if compact {
			report.DetailsTruncated = true
		} else if err := addRepairReportPreview(ctx, report, details); err != nil {
			return nil, job.Summary, err
		}
	}
	return report, summary, nil
}

func addRepairReportPreview(ctx context.Context, report *model.AuditReport, details *AuditDetails) error {
	remaining := repairPageSize
	for i, group := range []*[]model.AuditRowDiff{&report.MissingOnTarget, &report.MismatchedRows, &report.ExtraOnTarget} {
		if remaining == 0 {
			break
		}
		page, err := details.Page(ctx, report.TableName, AuditDifferenceKind(i+1), "", 1, remaining)
		if err != nil {
			return err
		}
		for _, item := range page.Items {
			if item.PreviewOmitted {
				continue
			}
			row := model.AuditRowDiff{PKValue: item.PK, SourceHash: item.SourceHash, TargetHash: item.TargetHash}
			if len(item.SourceRow) > 0 {
				row.SourceRow, err = decodeAuditRow(item.SourceRow)
				if err != nil {
					return err
				}
			}
			if len(item.TargetRow) > 0 {
				row.TargetRow, err = decodeAuditRow(item.TargetRow)
				if err != nil {
					return err
				}
			}
			*group = append(*group, row)
			remaining--
		}
	}
	report.DetailsTruncated = compactReportMissingRows(report)
	return nil
}
