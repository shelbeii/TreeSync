package server

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func TestRound5_TreeMergeRepairRespectsTargetTombstone(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	source, target, base := snapshotAgents(t)
	addr, err := source.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	peer, err := target.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg := activateSnapshotEndpoints(t, source, target, base, addr, peer)
	hq, east := cfg.Topology.Nodes["hq"], cfg.Topology.Nodes["east"]

	// Source still has row "del-1", while Target intentionally deleted "del-1" (has deletion tombstone in _sync_row_meta).
	if err := source.Engine.DB().DirectUpsertRow(ctx, "orders", "id", map[string]any{"id": "del-1", "value": "should-not-resurrect"}); err != nil {
		t.Fatal(err)
	}
	if err := target.Engine.DB().UpsertRowMeta(ctx, &conflict.RowMeta{
		TableName:      "orders",
		PKValue:        "del-1",
		LastHLC:        target.Engine.Clock().Now(),
		LastOriginNode: "east",
		ColStamps: map[string]conflict.ColStamp{
			conflict.DeletedMetaSentinel: {HLC: target.Engine.Clock().Now(), OriginNode: "east"},
		},
	}); err != nil {
		t.Fatal(err)
	}

	// MERGE_KEEP_SOURCE repair MUST protect target's deletion tombstone and NOT resurrect "del-1"!
	_, bd, err := source.RepairNodesBatch(ctx, "orders", hq, east, model.RepairModeMergeKeepSource, "r5-tombstone-protect", 0)
	if err != nil {
		t.Fatalf("RepairNodesBatch: %v", err)
	}
	if bd.TombstoneProtectedCount < 1 {
		t.Fatalf("expected TombstoneProtectedCount >= 1, got %+v", bd)
	}
	row, err := target.Engine.DB().GetRowByPK(ctx, "orders", "id", "del-1")
	if err != nil || row != nil {
		t.Fatalf("tombstoned row was resurrected on target! row=%v err=%v", row, err)
	}
}

func TestRound5_EdgeReconcileTransformedNonStringColumnZeroFalseDrift(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dir := t.TempDir()
	srcDB, err := storage.NewSQLiteAdapter(filepath.Join(dir, "src.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer srcDB.Close()
	tgtDB, err := storage.NewSQLiteAdapter(filepath.Join(dir, "tgt.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer tgtDB.Close()

	// Source stores phone as BIGINT (INTEGER), target stores masked phone as TEXT!
	if err := srcDB.ExecDDL(ctx, `CREATE TABLE users (id INTEGER PRIMARY KEY, phone BIGINT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if err := tgtDB.ExecDDL(ctx, `CREATE TABLE users_masked (id INTEGER PRIMARY KEY, masked_phone TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}

	g, err := topology.NewGraphTopology(1,
		[]*topology.GraphNode{
			{ID: "src", Name: "Src", Online: true},
			{ID: "tgt", Name: "Tgt", Online: true},
		},
		[]*topology.SyncEdge{
			{ID: "e-mask", SourceNodeID: "src", TargetNodeID: "tgt", Enabled: true, DialDirection: topology.DialSourceToTarget},
		}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	bindings := map[string]*rules.EdgeRuleBinding{
		"e-mask": {
			EdgeID: "e-mask",
			TableRules: []*rules.EdgeTableRule{
				{
					ID:          "r-users",
					Enabled:     true,
					SourceTable: "users",
					TargetTable: "users_masked",
					PrimaryKey:  "id",
					ColumnTransforms: []rules.ColumnTransform{
						{Column: "phone", Type: rules.TransformMaskPhone},
					},
					ColumnMapping: map[string]string{"phone": "masked_phone"},
				},
			},
		},
	}
	cfg := &model.ClusterConfig{Version: 1, Mode: "graph", Graph: g, EdgeBindings: bindings}

	srcEng, err := engine.NewNodeEngine(ctx, "src", srcDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer srcEng.Close()
	tgtEng, err := engine.NewNodeEngine(ctx, "tgt", tgtDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer tgtEng.Close()

	srcAgent := NewNodeAgent(srcEng, "r5-edge-mask", false, time.Second)
	defer srcAgent.Stop()
	tgtAgent := NewNodeAgent(tgtEng, "r5-edge-mask", false, time.Second)
	defer tgtAgent.Stop()

	srcAddr, err := srcAgent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tgtAddr, err := tgtAgent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	g.Nodes["src"].Endpoint = srcAddr
	g.Nodes["tgt"].Endpoint = tgtAddr
	cfg2 := &model.ClusterConfig{Version: 2, Mode: "graph", Graph: g, EdgeBindings: bindings}
	if err := srcEng.HotReloadConfig(ctx, cfg2); err != nil {
		t.Fatal(err)
	}
	if err := tgtEng.HotReloadConfig(ctx, cfg2); err != nil {
		t.Fatal(err)
	}

	// Seed identical masked data: source BIGINT 13812345678 -> masked "138****5678" in target TEXT!
	if err := srcDB.DirectUpsertRow(ctx, "users", "id", map[string]any{"id": int64(1), "phone": int64(13812345678)}); err != nil {
		t.Fatal(err)
	}
	if err := tgtDB.DirectUpsertRow(ctx, "users_masked", "id", map[string]any{"id": int64(1), "masked_phone": "138****5678"}); err != nil {
		t.Fatal(err)
	}

	rep, err := srcAgent.CompareEdge(ctx, "e-mask", "users")
	if err != nil {
		t.Fatalf("CompareEdge: %v", err)
	}
	if !rep.Consistent {
		t.Fatalf("expected masked BIGINT -> TEXT column to be 100%% consistent (zero false drift!), got %+v", rep)
	}
}

func TestRound5_CronBatchBackoffAndUncaughtUpAnchor(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "cron.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	g, _ := topology.NewGraphTopology(1, []*topology.GraphNode{{ID: "a", Online: true}}, nil, nil, nil)
	eng, err := engine.NewNodeEngine(ctx, "a", db, topology.CaptureTriggerOutbox, &model.ClusterConfig{Version: 1, Mode: "graph", Graph: g})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	agent := NewNodeAgent(eng, "cron-secret", false, time.Second)
	defer agent.Stop()

	edge := &topology.SyncEdge{
		ID:       "e-nightly",
		SyncMode: topology.EdgeSyncCronBatch,
		CronExpr: "* * * * *",
	}
	past := time.Now().Add(-5 * time.Minute)
	agent.edgeSchedMu.Lock()
	agent.edgeCronExpr[edge.ID] = edge.CronExpr
	agent.edgeCronAnchor[edge.ID] = past
	agent.edgeSchedMu.Unlock()

	// 1. Failure triggers exponential retry backoff -> edge is NOT immediately due on the next 1.2s tick!
	agent.recordEdgeRunOutcome(edge, storage.EdgeCheckpointKey(edge.ID), false, errors.New("config stale"), false)
	if agent.isEdgeDueLocked(edge, time.Now()) {
		t.Fatalf("expected failed cron_batch edge to back off instead of spin-retrying immediately")
	}

	// 2. Partial success (caughtUp=false, e.g., >10,000 rows queued) MUST NOT advance edgeCronAnchor!
	agent.recordEdgeRunOutcome(edge, storage.EdgeCheckpointKey(edge.ID), false, nil, false)
	agent.edgeSchedMu.Lock()
	anchorAfterPartial := agent.edgeCronAnchor[edge.ID]
	agent.edgeSchedMu.Unlock()
	if !anchorAfterPartial.Equal(past) {
		t.Fatalf("expected uncaught-up cron run to preserve anchor %v, got %v", past, anchorAfterPartial)
	}
	if !agent.isEdgeDueLocked(edge, time.Now()) {
		t.Fatalf("expected uncaught-up cron edge to remain immediately due to drain remaining backlog")
	}

	// 3. Fully caught-up run advances edgeCronAnchor and clears backoff!
	agent.recordEdgeRunOutcome(edge, storage.EdgeCheckpointKey(edge.ID), true, nil, false)
	agent.edgeSchedMu.Lock()
	anchorAfterDone := agent.edgeCronAnchor[edge.ID]
	agent.edgeSchedMu.Unlock()
	if !anchorAfterDone.After(past) {
		t.Fatalf("expected caught-up cron run to advance anchor past %v, got %v", past, anchorAfterDone)
	}
}
