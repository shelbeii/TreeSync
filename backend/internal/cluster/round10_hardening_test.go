package cluster

import (
	"context"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/storage"
)

func TestRound10_GraphGapRecoveryReverseBidirectionalEdgePreservesTargetRows(t *testing.T) {
	dir := t.TempDir()
	mgr, err := NewGraphDemoClusterManager(dir, "graph-gap-r10-secret", 10*time.Second)
	if err != nil {
		t.Fatalf("NewGraphDemoClusterManager: %v", err)
	}
	defer mgr.Close()

	ctx := context.Background()
	mgr.TriggerFullSync(ctx, 2)

	// edge-bj-sz is bidirectional: SourceNodeID="dc-beijing", TargetNodeID="dc-shenzhen".
	// Simulate an OUTBOX_FORCE_PRUNED gap on dc-shenzhen (the edge's TargetNodeID!),
	// with an un-replicated row existing ONLY on dc-shenzhen!
	bj, ok := mgr.GetAgent("dc-beijing")
	if !ok {
		t.Fatalf("missing dc-beijing agent")
	}
	sz, ok := mgr.GetAgent("dc-shenzhen")
	if !ok {
		t.Fatalf("missing dc-shenzhen agent")
	}

	if err := sz.Engine.DB().DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{
		"order_id": "SZ-REVERSE-R10-1", "customer_name": "shenzhen-authoritative", "amount": 888.0, "status": "PAID", "notes": "reverse-gap",
	}); err != nil {
		t.Fatalf("DirectUpsertRow on dc-shenzhen: %v", err)
	}
	if err := sz.Engine.DB().ExecDDL(ctx, `
		DELETE FROM _sync_raw_capture WHERE pk_value = 'SZ-REVERSE-R10-1';
		DELETE FROM _sync_outbox WHERE pk_value = 'SZ-REVERSE-R10-1';
	`); err != nil {
		t.Fatalf("clear capture/outbox on dc-shenzhen: %v", err)
	}

	gap := model.HistoryGapRecord{
		GapID:          "gap-r10-reverse-sz",
		NodeID:         "dc-shenzhen",
		PeerID:         "dc-beijing",
		EdgeID:         "edge-bj-sz",
		Kind:           model.GapKindOutboxForcePruned,
		Status:         model.GapStatusOpen,
		SourceEpoch:    sz.Engine.NodeEpoch(),
		AffectedTables: []string{"biz_orders"},
		DetectedAt:     time.Now().UTC(),
	}
	if err := storage.RecordHistoryGap(ctx, sz.Engine.DB(), gap); err != nil {
		t.Fatalf("RecordHistoryGap: %v", err)
	}

	// RebuildHistoryGap MUST derive gapSrc="dc-shenzhen", gapTgt="dc-beijing", match dc-shenzhen's epoch,
	// repair dc-shenzhen -> dc-beijing (preserving SZ-REVERSE-R10-1!), verify before/after fences, and resolve!
	job, err := mgr.RebuildHistoryGap(ctx, "dc-shenzhen", gap.GapID, GapRebuildOptions{
		RepairMode: model.RepairModeSourceWins,
	})
	if err != nil {
		t.Fatalf("RebuildHistoryGap on reverse bidirectional edge failed: %v (job=%+v)", err, job)
	}
	if job == nil || job.Status != model.GapJobVerified || job.SourceNodeID != "dc-shenzhen" || job.TargetNodeID != "dc-beijing" {
		t.Fatalf("expected verified reverse recovery job dc-shenzhen -> dc-beijing, got %+v", job)
	}
	rowOnBJ, err := bj.Engine.DB().GetRowByPK(ctx, "biz_orders", "order_id", "SZ-REVERSE-R10-1")
	if err != nil || rowOnBJ == nil || rowOnBJ["customer_name"] != "shenzhen-authoritative" {
		t.Fatalf("expected SZ-REVERSE-R10-1 replicated to dc-beijing (not wiped on dc-shenzhen!), got row=%#v err=%v", rowOnBJ, err)
	}
}
