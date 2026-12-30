package cluster

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/topology"
)

func gapRecoveryLink(topo *topology.Topology, gap *model.HistoryGapRecord) (string, string, error) {
	if gap.NodeID != "" && gap.PeerID != "" && gap.PeerID != gap.NodeID {
		if gap.Kind == model.GapKindOutboxReplay {
			return gap.PeerID, gap.NodeID, nil
		}
		return gap.NodeID, gap.PeerID, nil
	}
	if gap.Kind == model.GapKindBinlogPurged && gap.NodeID != "" && gap.PeerID == "" {
		if neighbors := topo.NeighborsOf(gap.NodeID); len(neighbors) == 1 {
			return gap.NodeID, neighbors[0].ID, nil
		}
		return "", "", fmt.Errorf("history gap %s has no recorded peer and does not identify a single link; verify all affected links before resolving manually", gap.GapID)
	}
	return "", "", fmt.Errorf("history gap %s does not identify its source and affected peer", gap.GapID)
}

func (m *Manager) catchUpRecovery(ctx context.Context) {
	syncCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	m.TriggerFullSync(syncCtx, 2)
}

func (m *Manager) verifyGapRecovery(ctx context.Context, root *server.NodeAgent, source, target *topology.Node, original *model.HistoryGapRecord, job *model.GapRecoveryJob) error {
	beforeSource, err := root.RecoveryFence(ctx, source, target.ID)
	if err != nil {
		return err
	}
	beforeTarget, err := root.RecoveryFence(ctx, target, source.ID)
	if err != nil {
		return err
	}
	if beforeSource.NodeEpoch != job.SourceEpoch || beforeTarget.NodeEpoch != job.TargetEpoch ||
		beforeSource.ConfigVersion != job.ConfigVersion || beforeTarget.ConfigVersion != job.ConfigVersion {
		return fmt.Errorf("recovery nodes changed configuration or database instance")
	}
	// On pull-driven links with an OPEN OUTBOX_FORCE_PRUNED gap where ConfirmedPeerSeq < RemovedThroughSeq,
	// handlePull intentionally blocks catch-up until the gap is resolved — allow verification once all tables
	// match under a stable (beforeSource, beforeTarget) == (afterSource, afterTarget) fence (matching OUTBOX_REPLAY_BLOCKED).
	pullBlockedForcePrune := original.Kind == model.GapKindOutboxForcePruned &&
		original.RemovedThroughSeq > 0 && beforeSource.ConfirmedPeerSeq < original.RemovedThroughSeq
	if original.Kind != model.GapKindOutboxReplay && !pullBlockedForcePrune && beforeSource.ConfirmedPeerSeq < beforeSource.OutboxSeq {
		return fmt.Errorf("目标确认游标 %d 尚未到达源端位点 %d", beforeSource.ConfirmedPeerSeq, beforeSource.OutboxSeq)
	}
	for _, table := range job.Tables {
		report, err := root.CompareRecoverySummary(ctx, table, source, target)
		if err != nil {
			return err
		}
		if !report.Consistent {
			job.CompletedTables = slices.DeleteFunc(job.CompletedTables, func(t string) bool { return t == table })
			job.Checkpoints[table]++
			job.CurrentTable = table
			return fmt.Errorf("完成复核时 %s 仍有差异，需要续跑", table)
		}
	}
	afterSource, err := root.RecoveryFence(ctx, source, target.ID)
	if err != nil {
		return err
	}
	afterTarget, err := root.RecoveryFence(ctx, target, source.ID)
	if err != nil {
		return err
	}
	if afterSource != beforeSource || afterTarget != beforeTarget {
		return fmt.Errorf("复核期间链路位点变化，需再次核对")
	}
	for _, gap := range m.ListHistoryGaps(ctx, original.NodeID) {
		if gap.GapID != original.GapID {
			continue
		}
		if gap.Revision != original.Revision || gap.ActualPos != original.ActualPos || gap.SourceEpoch != original.SourceEpoch ||
			gap.RemovedFromSeq != original.RemovedFromSeq || !slices.Equal(gap.AffectedTables, original.AffectedTables) {
			return fmt.Errorf("复核期间发现新的缺口证据，需要续跑")
		}
		cfg := m.Config()
		if cfg == nil || cfg.Topology == nil || cfg.Version != job.ConfigVersion {
			return fmt.Errorf("configuration changed before resolving gap %s", gap.GapID)
		}
		expectedSource, expectedTarget, err := gapRecoveryLink(cfg.Topology, &gap)
		if err != nil {
			return err
		}
		if source.ID != expectedSource || target.ID != expectedTarget {
			return fmt.Errorf("verified link %s -> %s differs from recorded gap link %s -> %s", source.ID, target.ID, expectedSource, expectedTarget)
		}
		job.SourceWatermark, job.PeerConfirmedWatermark = afterSource.OutboxSeq, afterSource.ConfirmedPeerSeq
		job.SourceCapturePosition = afterSource.CapturePosition
		return nil
	}
	return fmt.Errorf("无法重新读取缺口记录 %s", original.GapID)
}
