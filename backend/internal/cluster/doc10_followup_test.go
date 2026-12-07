package cluster

import (
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
)

func TestDoc10RebuildBindsRecordedLink(t *testing.T) {
	ctx, tree := setupFourNodeOwnershipCluster(t, []string{
		"CREATE TABLE gap_orders (id TEXT PRIMARY KEY, status TEXT)",
	}, []*rules.SyncRule{{
		ID: "gap-orders", TableName: "gap_orders", PrimaryKey: "id", Enabled: true,
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional,
	}}, nil, nil)

	cfg := tree.gEng.Config()
	manager := NewStandaloneManager(tree.gAgent, cfg)
	t.Cleanup(manager.Close)
	row := map[string]any{"id": "order-1", "status": "published"}
	if err := tree.gDB.DirectUpsertRow(ctx, "gap_orders", "id", row); err != nil {
		t.Fatal(err)
	}
	if _, err := tree.gEng.DrainLocalChanges(ctx, 100, 10); err != nil {
		t.Fatal(err)
	}
	// Seed only the other branch without generating a new locally captured write.
	resp, err := tree.zzEng.ApplyBatch(ctx, "group-hq", []model.SyncEvent{{
		EventID: "existing-zz-copy", TableName: "gap_orders", PKColumn: "id", PKValue: "order-1",
		Op: model.OpRepairUpsert, OriginNodeID: "group-hq", TargetNodes: []string{"branch-zz"},
		HLC: tree.gEng.Clock().Now(), ConfigVersion: cfg.Version, AfterData: row,
	}})
	if err != nil || resp.Applied != 1 {
		t.Fatalf("seed unrelated branch: %+v %v", resp, err)
	}
	if err := tree.gDB.ExecDDL(ctx, "UPDATE _sync_outbox SET created_at = '2020-01-01 00:00:00'"); err != nil {
		t.Fatal(err)
	}
	pruned, err := tree.gEng.PruneSidecarSafe(ctx, engine.SidecarRetentionConfig{
		OutboxRetention: time.Hour, OutboxMaxRetention: time.Hour, ChunkSize: 100,
	})
	if err != nil || pruned.OutboxDeleted != 1 {
		t.Fatalf("prune outbox: %+v %v", pruned, err)
	}
	gapForSMX := func() model.HistoryGapRecord {
		t.Helper()
		for _, gap := range manager.ListHistoryGaps(ctx, "group-hq") {
			if gap.PeerID == "branch-smx" {
				return gap
			}
		}
		t.Fatal("missing the forced-prune gap for branch-smx")
		return model.HistoryGapRecord{}
	}
	gap := gapForSMX()
	for _, opts := range []GapRebuildOptions{
		{TargetNodeID: "branch-zz"},
		{SourceNodeID: "branch-zz"},
		{SourceNodeID: "branch-smx", TargetNodeID: "group-hq"},
	} {
		if job, err := manager.RebuildHistoryGap(ctx, gap.NodeID, gap.GapID, opts); err == nil || job != nil {
			t.Fatalf("accepted unrelated or reversed link %+v: %+v %v", opts, job, err)
		}
	}
	if current := gapForSMX(); current.Status != model.GapStatusOpen {
		t.Fatalf("wrong pair changed gap state: %+v", current)
	}
	if prior, err := storage.GetGapRecoveryJobByGapID(ctx, tree.gDB, gap.NodeID, gap.GapID); prior != nil || err != nil {
		t.Fatalf("wrong pair created a job: %+v %v", prior, err)
	}
	// A checkpoint created before this fix must not block the correct link.
	if err := storage.SaveGapRecoveryJob(ctx, tree.gDB, model.GapRecoveryJob{
		JobID: "legacy-wrong-link", GapID: gap.GapID, NodeID: gap.NodeID, PeerID: gap.PeerID,
		SourceNodeID: gap.NodeID, TargetNodeID: "branch-zz", Status: model.GapJobPaused,
		CompletedTables: []string{"gap_orders"}, ConfigVersion: cfg.Version,
	}); err != nil {
		t.Fatal(err)
	}
	job, err := manager.RebuildHistoryGap(ctx, gap.NodeID, gap.GapID, GapRebuildOptions{RepairMode: model.RepairModeSourceWins})
	if err != nil || job == nil || job.Status != model.GapJobVerified || job.TargetNodeID != gap.PeerID || job.JobID == "legacy-wrong-link" {
		t.Fatalf("expected fresh verification of the recorded link, got %+v %v", job, err)
	}
	if current := gapForSMX(); current.Status != model.GapStatusResolved {
		t.Fatalf("correct verification did not resolve the gap: %+v", current)
	}
	if recovered, err := tree.smxDB.GetRowByPK(ctx, "gap_orders", "id", "order-1"); err != nil || recovered["status"] != "published" {
		t.Fatalf("recorded peer remains inconsistent: %v %v", recovered, err)
	}

	// A peerless Binlog gap at a branching node cannot be closed by verifying
	// just one neighbor, even when the operator explicitly selects it.
	binlogGap := model.HistoryGapRecord{
		GapID: "branching-binlog-gap", NodeID: "group-hq", Kind: model.GapKindBinlogPurged,
		ExpectedPos: "mysql-bin.000001:100", ActualPos: "mysql-bin.000003:4",
	}
	if err := tree.gEng.RecordHistoryGap(ctx, binlogGap); err != nil {
		t.Fatal(err)
	}
	if job, err := manager.RebuildHistoryGap(ctx, binlogGap.NodeID, binlogGap.GapID, GapRebuildOptions{TargetNodeID: "branch-zz"}); job != nil || err == nil {
		t.Fatalf("accepted partial recovery of a peerless source gap: %+v %v", job, err)
	}
}

func TestDoc10RepairNoopSurvivesControlPlaneRestart(t *testing.T) {
	ctx, tree := setupFourNodeOwnershipCluster(t, []string{
		"CREATE TABLE noop_orders (id TEXT PRIMARY KEY, status TEXT)",
		"CREATE TABLE noop_items (id TEXT PRIMARY KEY, status TEXT)",
	}, []*rules.SyncRule{
		{ID: "orders", TableName: "noop_orders", PrimaryKey: "id", Enabled: true, ScopeType: rules.ScopeBroadcast},
		{ID: "items", TableName: "noop_items", PrimaryKey: "id", Enabled: true, ScopeType: rules.ScopeBroadcast},
	}, nil, nil)

	topo := tree.gEng.Config().Topology
	source, target := topo.Nodes["group-hq"], topo.Nodes["branch-smx"]
	const mode = model.RepairModeSourceWins
	initial, first, err := tree.gAgent.RepairNodesWithID(ctx, "noop_orders", source, target, mode, "noop-single")
	if err != nil || initial == nil || first.VerifyStatus != "NOOP" {
		t.Fatalf("single-table no-op: %+v %+v %v", initial, first, err)
	}
	whole, err := tree.gAgent.RepairWholeDatabaseBetweenWithID(ctx, source, target, mode, "noop-whole")
	if err != nil || whole.VerifyStatus != "NOOP" || whole.TotalTables != 2 {
		t.Fatalf("whole-database no-op: %+v %v", whole, err)
	}
	for _, table := range []string{"noop_orders", "noop_items"} {
		if err := tree.gDB.DirectUpsertRow(ctx, table, "id", map[string]any{"id": "new", "status": "draft"}); err != nil {
			t.Fatal(err)
		}
	}
	// Use a fresh agent to prove the result came from the sidecar, not process memory.
	restarted := server.NewNodeAgent(tree.gEng, "ownership-sec", false, time.Second)
	report, replay, err := restarted.RepairNodesWithID(ctx, "noop_orders", source, target, mode, "noop-single")
	if err != nil || report == nil || !report.CheckedAt.Equal(initial.CheckedAt) || replay.VerifyStatus != "NOOP" || replay.AppliedCount != 0 {
		t.Fatalf("single-table replay: %+v %+v %v", report, replay, err)
	}
	wholeReplay, err := restarted.RepairWholeDatabaseBetweenWithID(ctx, source, target, mode, "noop-whole")
	if err != nil || wholeReplay.VerifyStatus != "NOOP" || wholeReplay.TotalAppliedRows != 0 || wholeReplay.DurationMS != whole.DurationMS {
		t.Fatalf("whole-database replay: %+v %v", wholeReplay, err)
	}
	for _, table := range []string{"noop_orders", "noop_items"} {
		if row, err := tree.smxDB.GetRowByPK(ctx, table, "id", "new"); err != nil || row != nil {
			t.Fatalf("replay changed %s: %v %v", table, row, err)
		}
	}
	_, fresh, err := restarted.RepairNodesWithID(ctx, "noop_orders", source, target, mode, "new-repair")
	if err != nil || fresh.AppliedCount != 1 || fresh.VerifyStatus != "CONSISTENT" {
		t.Fatalf("a new repair ID did not process new drift: %+v %v", fresh, err)
	}
}
