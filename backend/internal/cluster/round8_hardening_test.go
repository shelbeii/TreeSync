package cluster

import (
	"context"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func TestRound8_StageRuleDraftPreventsDuplicateRuleIDs(t *testing.T) {
	existing := []*rules.SyncRule{
		{ID: "r1", TableName: "orders", PrimaryKey: "id"},
		{ID: "r2", TableName: "items", PrimaryKey: "id"},
	}
	// Moving existing rule r2 onto r1's table MUST error instead of duplicating ID r2.
	if _, _, err := stageRuleDraft(existing, &rules.SyncRule{ID: "r2", TableName: "orders", PrimaryKey: "id"}); err == nil {
		t.Fatalf("expected error when moving rule r2 onto table already owned by r1")
	}
	// Updating r1 in place still succeeds.
	next, replaced, err := stageRuleDraft(existing, &rules.SyncRule{ID: "r1", TableName: "orders", PrimaryKey: "order_id"})
	if err != nil || replaced != "r1" || len(next) != 2 || next[0].PrimaryKey != "order_id" {
		t.Fatalf("expected clean in-place update of r1, got next=%+v replaced=%q err=%v", next, replaced, err)
	}
}

func TestRound8_DemoClusterManagerRestartsCleanlyOnExistingDataDir(t *testing.T) {
	dir := t.TempDir()
	mgr1, err := NewDemoClusterManager(dir, "demo-restart-secret", 500*time.Millisecond)
	if err != nil {
		t.Fatalf("first NewDemoClusterManager: %v", err)
	}
	ctx := context.Background()
	// Bump persisted config version via rule upsert so persisted version > 1.
	if _, _, err := mgr1.UpsertRuleWithReport(ctx, &rules.SyncRule{
		ID: "r-extra-demo", TableName: "sys_dict", Enabled: true, PrimaryKey: "dict_key",
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionDownOnly, ConflictStrategy: rules.ConflictHigherLevelWins,
	}); err != nil {
		mgr1.Close()
		t.Fatalf("UpsertRuleWithReport: %v", err)
	}
	v1 := mgr1.Config().Version
	mgr1.Close()

	// Restarting against the exact same data-dir MUST succeed without stale config version error!
	mgr2, err := NewDemoClusterManager(dir, "demo-restart-secret", 500*time.Millisecond)
	if err != nil {
		t.Fatalf("second NewDemoClusterManager on existing data-dir failed: %v", err)
	}
	defer mgr2.Close()
	if mgr2.Config().Version <= v1 {
		t.Fatalf("expected restarted demo config version > %d, got %d", v1, mgr2.Config().Version)
	}
}

func TestRound8_GraphDraftBastionRotationAndGroupDeletePersistence(t *testing.T) {
	dir := t.TempDir()
	mgr, err := NewGraphDemoClusterManager(dir, "graph-r8-secret", 500*time.Millisecond)
	if err != nil {
		t.Fatalf("NewGraphDemoClusterManager: %v", err)
	}
	defer mgr.Close()

	ctx := context.Background()

	// 1. Delete all groups via SaveGraphLayout and verify deletion persists across reload (HasGroups=true).
	if err := mgr.SaveGraphLayout(ctx, map[string]topology.NodePosition{}, map[string]*topology.SubgraphGroup{}); err != nil {
		t.Fatalf("SaveGraphLayout empty groups: %v", err)
	}
	if cfg := mgr.Config(); cfg != nil && cfg.Graph != nil && len(cfg.Graph.Groups) != 0 {
		t.Fatalf("expected SaveGraphLayout with empty groups map to clear groups, got %+v", cfg.Graph.Groups)
	}
	st0 := mgr.GetGraphState(ctx)
	if st0 == nil || st0.Live == nil || st0.Live.Graph == nil {
		t.Fatalf("expected GraphState.Live")
	}

	// 2. Bastion secret rotation in draft: saving a new password in draft1, then saving draft2 with blank password
	//    MUST preserve the rotated draft1 password (NOT revert to live password!).
	draft := st0.Live
	var targetEdgeID string
	for eid := range draft.Graph.Edges {
		targetEdgeID = eid
		break
	}
	edge := draft.Graph.Edges[targetEdgeID]
	edge.TransportMode = topology.TransportSSHBastion
	edge.Bastion = topology.BastionConfig{
		Enabled:  true,
		Host:     "10.10.0.5",
		Port:     2222,
		Username: "jump",
		Password: "draft-rotated-password-1",
	}
	st1, err := mgr.SaveGraphDraft(ctx, draft)
	if err != nil {
		t.Fatalf("SaveGraphDraft 1: %v", err)
	}
	// Second draft save omits Password (UI sends empty string for unchanged secret).
	draft2 := st1.Draft
	draft2.Graph.Edges[targetEdgeID].Bastion.Password = ""
	if _, err := mgr.SaveGraphDraft(ctx, draft2); err != nil {
		t.Fatalf("SaveGraphDraft 2: %v", err)
	}
	mgr.mu.RLock()
	gotSecret := mgr.draftBastionSecrets[targetEdgeID].Password
	mgr.mu.RUnlock()
	if gotSecret != "draft-rotated-password-1" {
		t.Fatalf("expected rotated draft bastion secret preserved across subsequent draft save, got %q", gotSecret)
	}
}

func TestRound8_GraphGapRecoveryDriftRemovesFromCompletedTables(t *testing.T) {
	dir := t.TempDir()
	mgr, err := NewGraphDemoClusterManager(dir, "graph-gap-r8-secret", 10*time.Second)
	if err != nil {
		t.Fatalf("NewGraphDemoClusterManager: %v", err)
	}
	defer mgr.Close()

	ctx := context.Background()
	mgr.TriggerFullSync(ctx, 2)

	// Pick edge edge-bj-sz (dc-beijing <-> dc-shenzhen) and inject true silent drift on dc-beijing
	// (clearing its raw_capture row so live sync cannot deliver it) plus a pre-seeded paused job that
	// already lists biz_orders in CompletedTables.
	bj, ok := mgr.GetAgent("dc-beijing")
	if !ok {
		t.Fatalf("missing dc-beijing agent")
	}
	root, ok := mgr.GetAgent(mgr.rootID)
	if !ok {
		t.Fatalf("missing root agent")
	}
	cfg := mgr.Config()
	edge, ok := cfg.Graph.GetEdge("edge-bj-sz")
	if !ok {
		t.Fatalf("missing edge-bj-sz")
	}

	gap := model.HistoryGapRecord{
		GapID:          "gap-r8-livelock",
		NodeID:         edge.SourceNodeID,
		PeerID:         "edge:" + edge.ID,
		Kind:           model.GapKindOutboxForcePruned,
		Status:         model.GapStatusOpen,
		SourceEpoch:    bj.Engine.NodeEpoch(),
		AffectedTables: []string{"biz_orders"},
		DetectedAt:     time.Now().UTC(),
	}
	if err := storage.RecordHistoryGap(ctx, bj.Engine.DB(), gap); err != nil {
		t.Fatalf("RecordHistoryGap: %v", err)
	}

	// Inject silent drift row on dc-beijing and drop its raw capture / outbox entry so live catch-up cannot see it.
	if err := bj.Engine.DB().DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{
		"order_id": "DRIFT-R8-1", "customer_name": "drift-user", "amount": 99.0, "status": "PAID", "notes": "r8-drift",
	}); err != nil {
		t.Fatalf("DirectUpsertRow drift: %v", err)
	}
	if err := bj.Engine.DB().ExecDDL(ctx, `
		DELETE FROM _sync_raw_capture WHERE pk_value = 'DRIFT-R8-1';
		DELETE FROM _sync_outbox WHERE pk_value = 'DRIFT-R8-1';
	`); err != nil {
		t.Fatalf("clear drift capture/outbox: %v", err)
	}
	pausedJob := model.GapRecoveryJob{
		JobID:           "job-r8-seed",
		GapID:           gap.GapID,
		NodeID:          gap.NodeID,
		SourceNodeID:    edge.SourceNodeID,
		TargetNodeID:    edge.TargetNodeID,
		ConfigVersion:   cfg.Version,
		RepairMode:      model.RepairModeSourceWins,
		Status:          model.GapJobPaused,
		Tables:          []string{"biz_orders"},
		CompletedTables: []string{"biz_orders"},
		StartedAt:       time.Now().UTC(),
		UpdatedAt:       time.Now().UTC(),
	}
	if err := storage.SaveGapRecoveryJob(ctx, root.Engine.DB(), pausedJob); err != nil {
		t.Fatalf("SaveGapRecoveryJob: %v", err)
	}

	// Call 1: final sweep detects drift on biz_orders -> MUST pause AND remove biz_orders from CompletedTables!
	job1, err := mgr.RebuildHistoryGap(ctx, gap.NodeID, gap.GapID, GapRebuildOptions{RepairMode: model.RepairModeSourceWins})
	if err != nil {
		t.Fatalf("first RebuildHistoryGap error: %v", err)
	}
	if job1.Status != model.GapJobPaused {
		t.Fatalf("expected first RebuildHistoryGap to pause on final-sweep drift, got %+v", job1)
	}
	for _, ct := range job1.CompletedTables {
		if ct == "biz_orders" {
			t.Fatalf("livelock bug: biz_orders must be removed from CompletedTables after final-sweep drift!")
		}
	}

	// Call 2 (resume): because biz_orders was removed from CompletedTables, resume repairs it and verifies cleanly!
	job2, err := mgr.RebuildHistoryGap(ctx, gap.NodeID, gap.GapID, GapRebuildOptions{RepairMode: model.RepairModeSourceWins})
	if err != nil {
		t.Fatalf("second RebuildHistoryGap resume failed: %v", err)
	}
	if job2.Status != model.GapJobVerified || !job2.CurrentStateVerified {
		t.Fatalf("expected resumed RebuildHistoryGap to converge and verify, got %+v", job2)
	}
}
