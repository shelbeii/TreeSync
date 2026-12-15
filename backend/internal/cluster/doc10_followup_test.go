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

func TestRebuildReceiverOutboxReplayGapBeforeResume(t *testing.T) {
	ctx, tree := setupFourNodeOwnershipCluster(t, []string{
		"CREATE TABLE replay_orders (id TEXT PRIMARY KEY, status TEXT)",
	}, []*rules.SyncRule{{
		ID: "replay-orders", TableName: "replay_orders", PrimaryKey: "id", Enabled: true,
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional,
	}}, nil, nil)
	cfg := tree.gEng.Config()
	manager := NewStandaloneManager(tree.gAgent, cfg)
	t.Cleanup(manager.Close)
	source, target := tree.gEng.NodeID(), tree.smxEng.NodeID()
	for _, id := range []string{"one", "two"} {
		if err := tree.gDB.DirectUpsertRow(ctx, "replay_orders", "id", map[string]any{"id": id, "status": "published"}); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := tree.gEng.DrainLocalChanges(ctx, 100, 10); err != nil || n != 2 {
		t.Fatalf("capture: %d %v", n, err)
	}
	// Represent a receiver restored before the source's durable acknowledgment.
	if err := tree.gDB.SetCheckpoint(ctx, target, "peer_pull_ack", 1); err != nil {
		t.Fatal(err)
	}
	gap := model.HistoryGapRecord{
		GapID: "receiver-replay-gap", Kind: model.GapKindOutboxReplay,
		NodeID: target, PeerID: source, SourceEpoch: tree.gEng.NodeEpoch(),
		ExpectedPos: "seq:0", ActualPos: "seq:1", RemovedThroughSeq: 1,
	}
	if err := tree.smxEng.RecordHistoryGap(ctx, gap); err != nil {
		t.Fatal(err)
	}
	job, err := manager.RebuildHistoryGap(ctx, target, gap.GapID, GapRebuildOptions{
		SourceNodeID: source, TargetNodeID: target, RepairMode: model.RepairModeSourceWins,
	})
	if err != nil || job == nil || job.Status != model.GapJobVerified || !job.CurrentStateVerified || job.HistoryComplete {
		t.Fatalf("verified rebuild could not resolve receiver gap: %+v %v", job, err)
	}
	for _, id := range []string{"one", "two"} {
		row, err := tree.smxDB.GetRowByPK(ctx, "replay_orders", "id", id)
		if err != nil || row["status"] != "published" {
			t.Fatalf("receiver row %s remains inconsistent: %v %v", id, row, err)
		}
	}
	gaps, err := tree.smxEng.HistoryGaps(ctx)
	if err != nil || len(gaps) != 1 || gaps[0].Status != model.GapStatusResolved {
		t.Fatalf("receiver gap remains open after verification: %+v %v", gaps, err)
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

func TestRepairWholeDBExpiredChildReceiptsKeepOriginalWork(t *testing.T) {
	ctx, tree := setupFourNodeOwnershipCluster(t, []string{
		"CREATE TABLE quota_orders (id TEXT PRIMARY KEY, status TEXT)",
		"CREATE TABLE quota_items (id TEXT PRIMARY KEY, status TEXT)",
	}, []*rules.SyncRule{
		{ID: "orders", TableName: "quota_orders", PrimaryKey: "id", Enabled: true, ScopeType: rules.ScopeBroadcast},
		{ID: "items", TableName: "quota_items", PrimaryKey: "id", Enabled: true, ScopeType: rules.ScopeBroadcast},
	}, nil, nil)
	topo := tree.gEng.Config().Topology
	source, target := topo.Nodes["group-hq"], topo.Nodes["branch-smx"]
	const id, mode = "whole-repair-expiry", model.RepairModeSourceWins
	for _, table := range []string{"quota_orders", "quota_items"} {
		if err := tree.gDB.DirectUpsertRow(ctx, table, "id", map[string]any{"id": "planned", "status": "draft"}); err != nil {
			t.Fatal(err)
		}
	}
	report, err := tree.gAgent.RepairWholeDatabaseBetweenWithID(ctx, source, target, mode, id)
	if err != nil || !report.Consistent || report.TotalAppliedRows != 2 {
		t.Fatalf("initial phased repair: %+v %v", report, err)
	}
	if err := tree.gDB.ExecDDL(ctx, "UPDATE _sync_config_store SET version=0 WHERE substr(config_key,1,14)='repair_expiry:'"); err != nil {
		t.Fatal(err)
	}
	if _, err := tree.gAgent.RunSidecarGC(ctx); err != nil {
		t.Fatal(err)
	}
	if err := tree.gDB.DirectUpsertRow(ctx, "quota_items", "id", map[string]any{"id": "new", "status": "draft"}); err != nil {
		t.Fatal(err)
	}
	restarted := server.NewNodeAgent(tree.gEng, "ownership-sec", false, time.Second)
	t.Cleanup(restarted.Stop)
	report, err = restarted.RepairWholeDatabaseBetweenWithID(ctx, source, target, mode, id)
	if err != nil || report.VerifyStatus != "DRIFT_REMAINING" || report.TotalAppliedRows != 2 {
		t.Fatalf("retry lost the original phase outcomes: %+v %v", report, err)
	}
	if row, err := tree.smxDB.GetRowByPK(ctx, "quota_items", "id", "new"); err != nil || row != nil {
		t.Fatalf("retry changed the new row: %v %v", row, err)
	}
}
