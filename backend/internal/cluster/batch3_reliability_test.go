package cluster

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

// TestBatch3_ConfigDigestConflictAndIdempotentActivation verifies TS-DOC-10 §1.1 & Acceptance Cases #1/#2:
// 1. Re-pushing identical version + canonical digest returns Idempotent=true and preserves ActivatedAt.
// 2. Pushing same version with DIFFERENT rules returns HTTP 409 CONFIG_CONFLICT (exempt from circuit breaker).
// 3. Manager.LatestPublishReport() persists to root _sync_config_store and survives Control Plane restarts with ActivatedAt.
func TestBatch3_ConfigDigestConflictAndIdempotentActivation(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	gDB, _ := storage.NewSQLiteAdapter(filepath.Join(tmp, "g.db"))
	defer gDB.Close()
	bDB, _ := storage.NewSQLiteAdapter(filepath.Join(tmp, "b.db"))
	defer bDB.Close()

	for _, db := range []*storage.SQLiteAdapter{gDB, bDB} {
		_ = db.ExecDDL(ctx, `CREATE TABLE cfg_tbl (id TEXT PRIMARY KEY, val TEXT)`)
	}

	nodes := []*topology.Node{
		{ID: "group-hq", Name: "集团", Role: "group", ParentID: "", Online: true},
		{ID: "branch-a", Name: "华东分公司", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
	}
	topo, _ := topology.NewTopology(1, nodes)
	r1 := []*rules.SyncRule{{
		ID: "r-cfg", TableName: "cfg_tbl", Enabled: true, PrimaryKey: "id",
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
	}}
	cfg1 := &model.ClusterConfig{Version: 1, Topology: topo, Rules: r1}

	gEng, _ := engine.NewNodeEngine(ctx, "group-hq", gDB, topology.CaptureTriggerOutbox, cfg1)
	bEng, _ := engine.NewNodeEngine(ctx, "branch-a", bDB, topology.CaptureTriggerOutbox, cfg1)

	const sec = "batch3-cfg-conflict-sec"
	gAgent := server.NewNodeAgent(gEng, sec, true, time.Hour)
	bAgent := server.NewNodeAgent(bEng, sec, true, time.Hour)
	gAddr, _ := gAgent.ListenAndServe("127.0.0.1:0")
	bAddr, _ := bAgent.ListenAndServe("127.0.0.1:0")
	defer gAgent.Stop()
	defer bAgent.Stop()

	cfgLive := &model.ClusterConfig{Version: 1, Topology: topo.Clone(), Rules: r1}
	cfgLive.Topology.Nodes["group-hq"].Endpoint = gAddr
	cfgLive.Topology.Nodes["branch-a"].Endpoint = bAddr
	if err := gEng.HotReloadConfig(ctx, cfgLive); err != nil {
		t.Fatal(err)
	}
	if err := bEng.HotReloadConfig(ctx, cfgLive); err != nil {
		t.Fatal(err)
	}

	// Publish v2 cleanly via Manager and verify receipts include ActivatedAt & ConfigDigest
	mgr := NewStandaloneManager(gAgent, cfgLive)
	defer mgr.Close()

	_, pub, err := mgr.UpsertRuleWithReport(ctx, &rules.SyncRule{
		ID: "r-cfg", TableName: "cfg_tbl", Enabled: true, PrimaryKey: "id",
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionDownOnly, ConflictStrategy: rules.ConflictHLCLWW,
	})
	if err != nil {
		t.Fatalf("UpsertRuleWithReport failed: %v", err)
	}
	if pub.ConfigVersion != 2 || pub.AppliedNodes != 2 || pub.ConfigDigest == "" {
		t.Fatalf("unexpected publish report: %+v", pub)
	}
	for _, ns := range pub.Nodes {
		if ns.ActivatedAt == nil || ns.ActivatedAt.IsZero() {
			t.Fatalf("expected ActivatedAt populated for node %s, got %+v", ns.NodeID, ns)
		}
	}

	// Re-pushing exact same v2 config to branch-a must succeed idempotently!
	v2Cfg := mgr.Config()
	gNode, _ := v2Cfg.Topology.Get("group-hq")
	bNode, _ := v2Cfg.Topology.Get("branch-a")
	rec1, err := gAgent.Client.PushConfigWithReceipt(ctx, v2Cfg.Topology, bNode, gNode, v2Cfg)
	if err != nil {
		t.Fatalf("idempotent re-push of v2 failed: %v", err)
	}
	if !rec1.Idempotent || rec1.ConfigDigest != pub.ConfigDigest {
		t.Fatalf("expected Idempotent=true and matching digest %s, got %+v", pub.ConfigDigest, rec1)
	}

	// Pushing a DIFFERENT rule payload under the SAME version v2 must return HTTP 409 CONFIG_CONFLICT!
	conflictingV2 := &model.ClusterConfig{
		Version:  v2Cfg.Version,
		Topology: v2Cfg.Topology.Clone(),
		Rules: []*rules.SyncRule{{
			ID: "r-cfg", TableName: "cfg_tbl", Enabled: true, PrimaryKey: "id",
			ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionUpOnly, ConflictStrategy: rules.ConflictHigherLevelWins,
		}},
	}
	_, conflictErr := gAgent.Client.PushConfigWithReceipt(ctx, v2Cfg.Topology, bNode, gNode, conflictingV2)
	if conflictErr == nil {
		t.Fatal("expected HTTP 409 CONFIG_CONFLICT for same-version different-digest config push")
	}
	if !transport.IsConfigConflictError(conflictErr) {
		t.Fatalf("expected IsConfigConflictError=true, got: %v", conflictErr)
	}
	if !transport.IsAuthOrConfigError(conflictErr) {
		t.Fatalf("expected CONFIG_CONFLICT to be exempt from availability circuit breaker")
	}

	// Simulate Control Plane restart -> LatestPublishReport must reload from _sync_config_store!
	mgrRestarted := NewStandaloneManager(gAgent, v2Cfg)
	defer mgrRestarted.Close()
	persistedPub := mgrRestarted.LatestPublishReport()
	if persistedPub == nil || persistedPub.ConfigVersion != 2 || persistedPub.ConfigDigest != pub.ConfigDigest {
		t.Fatalf("expected LatestPublishReport to survive restart, got %+v", persistedPub)
	}

	ahead := &model.ClusterConfig{Version: 3, Topology: v2Cfg.Topology.Clone(), Rules: v2Cfg.Rules}
	if err := gEng.HotReloadConfig(ctx, ahead); err != nil {
		t.Fatal(err)
	}
	blocked := mgr.propagateAndBuildPublishResult(ctx, gAgent, v2Cfg, map[string]*server.NodeAgent{"group-hq": gAgent})
	if blocked.AppliedNodes != 0 || blocked.PropagateErrors["group-hq"] == "" {
		t.Fatalf("stale publication should not report success: %+v", blocked)
	}
	for _, node := range blocked.Nodes {
		if node.NodeID == "branch-a" && (node.Status != "pending" || node.ActivatedAt != nil || node.ActiveVersion != 0) {
			t.Fatalf("fabricated a receipt for an uncontacted descendant: %+v", node)
		}
	}
}

// TestBatch3_OfflineScopeTighteningRevokesOldAndBlocksStaleBacklog verifies TS-DOC-10 §1.3 & Acceptance Case #3:
// When branch-east goes offline, old-scope v1 events accumulate on group-hq, then v2 tightens ownership
// (moving DEPT-A from branch-east -> branch-west) and adds row_filters (status='published').
// Upon branch-east reconnecting at v2:
//   - branch-west holds all valid new-scope published rows (ORD-1 & ORD-2), NOT filtered draft ORD-3
//   - branch-east's pre-offline copy of ORD-1 is REVOKED/DELETED
//   - stale v1 backlog ORD-2 & ORD-3 NEVER appear on branch-east!
func TestBatch3_OfflineScopeTighteningRevokesOldAndBlocksStaleBacklog(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	gDB, _ := storage.NewSQLiteAdapter(filepath.Join(tmp, "g.db"))
	defer gDB.Close()
	eDB, _ := storage.NewSQLiteAdapter(filepath.Join(tmp, "e.db"))
	defer eDB.Close()
	wDB, _ := storage.NewSQLiteAdapter(filepath.Join(tmp, "w.db"))
	defer wDB.Close()

	for _, db := range []*storage.SQLiteAdapter{gDB, eDB, wDB} {
		if err := db.ExecDDL(ctx, `CREATE TABLE scoped_orders (id TEXT PRIMARY KEY, dept_code TEXT, status TEXT, title TEXT)`); err != nil {
			t.Fatal(err)
		}
	}

	nodes := []*topology.Node{
		{ID: "group-hq", Name: "集团", Role: "group", ParentID: "", Online: true},
		{ID: "branch-east", Name: "华东", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
		{ID: "branch-west", Name: "华西", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
	}
	topo, _ := topology.NewTopology(1, nodes)
	ruleV1 := []*rules.SyncRule{{
		ID: "r-scoped", TableName: "scoped_orders", Enabled: true, PrimaryKey: "id",
		ScopeType: rules.ScopeSubtreeRouted, OwnerMode: rules.OwnerModeColumn, OwnerColumn: "dept_code",
		OwnerMapping:     map[string]string{"DEPT-A": "branch-east", "DEPT-B": "branch-west"},
		RowFilters:       []rules.FilterCondition{{Column: "status", Op: "in", Value: []any{"published", "draft"}}},
		Direction:        rules.DirectionBidirectional,
		ConflictStrategy: rules.ConflictHLCLWW,
	}}
	cfgV1 := &model.ClusterConfig{Version: 1, Topology: topo, Rules: ruleV1}

	gEng, _ := engine.NewNodeEngine(ctx, "group-hq", gDB, topology.CaptureTriggerOutbox, cfgV1)
	eEng, _ := engine.NewNodeEngine(ctx, "branch-east", eDB, topology.CaptureTriggerOutbox, cfgV1)
	wEng, _ := engine.NewNodeEngine(ctx, "branch-west", wDB, topology.CaptureTriggerOutbox, cfgV1)

	const sec = "batch3-scope-tighten-sec"
	gAgent := server.NewNodeAgent(gEng, sec, true, time.Hour)
	eAgent := server.NewNodeAgent(eEng, sec, true, time.Hour)
	wAgent := server.NewNodeAgent(wEng, sec, true, time.Hour)
	gAddr, _ := gAgent.ListenAndServe("127.0.0.1:0")
	eAddr, _ := eAgent.ListenAndServe("127.0.0.1:0")
	wAddr, _ := wAgent.ListenAndServe("127.0.0.1:0")
	defer gAgent.Stop()
	defer eAgent.Stop()
	defer wAgent.Stop()

	cfgV1Live := &model.ClusterConfig{Version: 1, Topology: topo.Clone(), Rules: ruleV1}
	cfgV1Live.Topology.Nodes["group-hq"].Endpoint = gAddr
	cfgV1Live.Topology.Nodes["branch-east"].Endpoint = eAddr
	cfgV1Live.Topology.Nodes["branch-west"].Endpoint = wAddr
	_ = gEng.HotReloadConfig(ctx, cfgV1Live)
	_ = eEng.HotReloadConfig(ctx, cfgV1Live)
	_ = wEng.HotReloadConfig(ctx, cfgV1Live)

	// 1. Sync ORD-1 (DEPT-A -> branch-east) while everyone is online at v1
	_ = gDB.DirectUpsertRow(ctx, "scoped_orders", "id", map[string]any{
		"id": "ORD-1", "dept_code": "DEPT-A", "status": "published", "title": "initial-v1",
	})
	for _, sample := range []struct{ id, status string }{
		{"ORD-QUIET", "published"},
		{"ORD-QUIET-DRAFT", "draft"},
		{"ORD-RAW-PENDING", "published"},
	} {
		if err := gDB.DirectUpsertRow(ctx, "scoped_orders", "id", map[string]any{
			"id": sample.id, "dept_code": "DEPT-A", "status": sample.status, "title": "no later event",
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := gAgent.SyncOnce(ctx); err != nil {
		t.Fatalf("initial sync failed: %v", err)
	}
	if r, _ := eDB.GetRowByPK(ctx, "scoped_orders", "id", "ORD-1"); r == nil {
		t.Fatal("expected branch-east to hold pre-offline copy of ORD-1 at v1")
	}

	for _, id := range []string{"ORD-QUIET", "ORD-QUIET-DRAFT", "ORD-RAW-PENDING"} {
		if r, err := eDB.GetRowByPK(ctx, "scoped_orders", "id", id); err != nil || r == nil {
			t.Fatalf("missing prior replica %s: %v %v", id, r, err)
		}
	}

	// 2. Simulate branch-east going offline; generate v1 backlog events on group-hq while still at v1!
	_ = gDB.DirectUpsertRow(ctx, "scoped_orders", "id", map[string]any{
		"id": "ORD-1", "dept_code": "DEPT-A", "status": "published", "title": "updated-while-east-offline",
	})
	_ = gDB.DirectUpsertRow(ctx, "scoped_orders", "id", map[string]any{
		"id": "ORD-2", "dept_code": "DEPT-A", "status": "published", "title": "new-v1-backlog",
	})
	_ = gDB.DirectUpsertRow(ctx, "scoped_orders", "id", map[string]any{
		"id": "ORD-3", "dept_code": "DEPT-A", "status": "draft", "title": "draft-to-be-filtered",
	})
	if err := gDB.DirectUpsertRow(ctx, "scoped_orders", "id", map[string]any{
		"id": "ORD-INDEPENDENT", "dept_code": "DEPT-A", "status": "draft", "title": "source copy never reached east",
	}); err != nil {
		t.Fatal(err)
	}
	if err := eDB.DirectUpsertRow(ctx, "scoped_orders", "id", map[string]any{
		"id": "ORD-INDEPENDENT", "dept_code": "DEPT-A", "status": "archived", "title": "independent east row",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := gEng.CaptureLocalChanges(ctx, 100); err != nil {
		t.Fatalf("CaptureLocalChanges v1 backlog: %v", err)
	}
	// This update remains in raw CDC during activation. The live row fails both
	// versions' filters, but east still holds the previously captured copy.
	if err := gDB.DirectUpsertRow(ctx, "scoped_orders", "id", map[string]any{
		"id": "ORD-RAW-PENDING", "dept_code": "DEPT-A", "status": "archived", "title": "not captured at activation",
	}); err != nil {
		t.Fatal(err)
	}
	if err := gDB.DirectUpsertRow(ctx, "scoped_orders", "id", map[string]any{
		"id": "ORD-INDEPENDENT", "dept_code": "DEPT-A", "status": "archived", "title": "also not captured at activation",
	}); err != nil {
		t.Fatal(err)
	}

	// 3. Tighten rule at v2 BEFORE branch-east drains backlog:
	//    - Reassign DEPT-A from branch-east -> branch-west
	//    - Filter out status != "published"
	ruleV2 := []*rules.SyncRule{{
		ID: "r-scoped", TableName: "scoped_orders", Enabled: true, PrimaryKey: "id",
		ScopeType: rules.ScopeSubtreeRouted, OwnerMode: rules.OwnerModeColumn, OwnerColumn: "dept_code",
		OwnerMapping: map[string]string{"DEPT-A": "branch-west", "DEPT-B": "branch-west"},
		RowFilters: []rules.FilterCondition{
			{Column: "status", Op: "=", Value: "published"},
		},
		Direction:        rules.DirectionBidirectional,
		ConflictStrategy: rules.ConflictHLCLWW,
	}}
	cfgV2 := &model.ClusterConfig{Version: 2, Topology: cfgV1Live.Topology.Clone(), Rules: ruleV2}
	for _, eng := range []*engine.NodeEngine{gEng, eEng, wEng} {
		if err := eng.HotReloadConfig(ctx, cfgV2); err != nil {
			t.Fatal(err)
		}
	}

	// 4. Branch-east reconnects and sync runs!
	if err := gAgent.SyncOnce(ctx); err != nil {
		t.Fatalf("post-tighten SyncOnce failed: %v", err)
	}

	// 5. Verify NEW scope (branch-west) received ORD-1 & ORD-2 (published) and NOT ORD-3 (draft filtered!)
	if r, _ := wDB.GetRowByPK(ctx, "scoped_orders", "id", "ORD-1"); r == nil || r["title"] != "updated-while-east-offline" {
		t.Fatalf("branch-west missing updated ORD-1 under tightened v2 scope: %+v", r)
	}
	if r, _ := wDB.GetRowByPK(ctx, "scoped_orders", "id", "ORD-2"); r == nil || r["title"] != "new-v1-backlog" {
		t.Fatalf("branch-west missing ORD-2 under tightened v2 scope: %+v", r)
	}
	if r, _ := wDB.GetRowByPK(ctx, "scoped_orders", "id", "ORD-3"); r != nil {
		t.Fatalf("branch-west must NOT receive filtered draft row ORD-3 from v1 backlog: %+v", r)
	}

	for _, id := range []string{"ORD-QUIET", "ORD-QUIET-DRAFT", "ORD-RAW-PENDING"} {
		old, err := eDB.GetRowByPK(ctx, "scoped_orders", "id", id)
		if err != nil || old != nil {
			t.Fatalf("old replica %s remains: %v %v", id, old, err)
		}
		newRow, err := wDB.GetRowByPK(ctx, "scoped_orders", "id", id)
		if err != nil || (newRow != nil) != (id == "ORD-QUIET") {
			t.Fatalf("unexpected new replica %s: %v %v", id, newRow, err)
		}
	}
	if local, err := gDB.GetRowByPK(ctx, "scoped_orders", "id", "ORD-RAW-PENDING"); err != nil || local["status"] != "archived" {
		t.Fatalf("scope revoke modified local business data: %v %v", local, err)
	}
	if independent, err := eDB.GetRowByPK(ctx, "scoped_orders", "id", "ORD-INDEPENDENT"); err != nil || independent["title"] != "independent east row" {
		t.Fatalf("scope revoke removed a row that was never a replica: %v %v", independent, err)
	}
	// 6. Verify OLD scope (branch-east): pre-offline ORD-1 was REVOKED/DELETED, and stale ORD-2/ORD-3 NEVER created!
	if r, _ := eDB.GetRowByPK(ctx, "scoped_orders", "id", "ORD-1"); r != nil {
		t.Fatalf("branch-east old copy of ORD-1 should have been revoked after scope tightening, still got: %+v", r)
	}
	if r, _ := eDB.GetRowByPK(ctx, "scoped_orders", "id", "ORD-2"); r != nil {
		t.Fatalf("branch-east must NOT receive out-of-scope v1 backlog ORD-2: %+v", r)
	}
	if r, _ := eDB.GetRowByPK(ctx, "scoped_orders", "id", "ORD-3"); r != nil {
		t.Fatalf("branch-east must NOT receive filtered v1 backlog ORD-3: %+v", r)
	}
}

// TestBatch3_ResumableGapRebuildAcrossRestartWithTombstoneSafety verifies TS-DOC-10 §2 & Acceptance Case #4:
//  1. Outbox force-prune with inserts/updates/deletes persists an OPEN OUTBOX_FORCE_PRUNED gap.
//  2. Starting RebuildHistoryGap with MaxTablesPerRun=1 completes table 1 and pauses cleanly with durable checkpoint.
//  3. Reconstructing a brand-new Control Plane Manager (simulating restart) resumes the SAME JobID from table 2,
//     verifies current state 100% consistent (deleted row NOT resurrected), records HistoryComplete=false honestly,
//     and automatically resolves the gap record!
func TestBatch3_ResumableGapRebuildAcrossRestartWithTombstoneSafety(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	gDB, _ := storage.NewSQLiteAdapter(filepath.Join(tmp, "g.db"))
	defer gDB.Close()
	bDB, _ := storage.NewSQLiteAdapter(filepath.Join(tmp, "b.db"))
	defer bDB.Close()

	for _, db := range []*storage.SQLiteAdapter{gDB, bDB} {
		_ = db.ExecDDL(ctx, `CREATE TABLE gap_orders (id TEXT PRIMARY KEY, val TEXT)`)
		_ = db.ExecDDL(ctx, `CREATE TABLE gap_items (id TEXT PRIMARY KEY, val TEXT)`)
	}

	nodes := []*topology.Node{
		{ID: "group-hq", Name: "集团", Role: "group", ParentID: "", Online: true},
		{ID: "branch-a", Name: "华东", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
	}
	topo, _ := topology.NewTopology(1, nodes)
	ruleList := []*rules.SyncRule{
		{ID: "r-ord", TableName: "gap_orders", Enabled: true, PrimaryKey: "id", ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW},
		{ID: "r-itm", TableName: "gap_items", Enabled: true, PrimaryKey: "id", ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW},
	}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: ruleList}

	gEng, _ := engine.NewNodeEngine(ctx, "group-hq", gDB, topology.CaptureTriggerOutbox, cfg)
	bEng, _ := engine.NewNodeEngine(ctx, "branch-a", bDB, topology.CaptureTriggerOutbox, cfg)

	const sec = "batch3-gap-rebuild-sec"
	gAgent := server.NewNodeAgent(gEng, sec, true, time.Hour)
	bAgent := server.NewNodeAgent(bEng, sec, true, time.Hour)
	gAddr, _ := gAgent.ListenAndServe("127.0.0.1:0")
	bAddr, _ := bAgent.ListenAndServe("127.0.0.1:0")
	defer gAgent.Stop()
	defer bAgent.Stop()

	cfgLive := &model.ClusterConfig{Version: 1, Topology: topo.Clone(), Rules: ruleList}
	cfgLive.Topology.Nodes["group-hq"].Endpoint = gAddr
	cfgLive.Topology.Nodes["branch-a"].Endpoint = bAddr
	_ = gEng.HotReloadConfig(ctx, cfgLive)
	_ = bEng.HotReloadConfig(ctx, cfgLive)

	// 1. Seed initial synced rows on both nodes
	_ = gDB.DirectUpsertRow(ctx, "gap_orders", "id", map[string]any{"id": "O-DEL", "val": "to-delete"})
	_ = gDB.DirectUpsertRow(ctx, "gap_orders", "id", map[string]any{"id": "O-UPD", "val": "v1"})
	_ = gDB.DirectUpsertRow(ctx, "gap_items", "id", map[string]any{"id": "I-1", "val": "item-v1"})
	if err := gAgent.SyncOnce(ctx); err != nil {
		t.Fatalf("initial sync failed: %v", err)
	}

	// 2. While branch-a is offline, perform INSERT, UPDATE, and physical DELETE on group-hq, then force-prune outbox!
	_ = gDB.DirectUpsertRow(ctx, "gap_orders", "id", map[string]any{"id": "O-NEW", "val": "inserted"})
	_ = gDB.DirectUpsertRow(ctx, "gap_orders", "id", map[string]any{"id": "O-UPD", "val": "v2-updated"})
	_ = gDB.DirectDeleteRow(ctx, "gap_orders", "id", "O-DEL")
	_ = gDB.DirectUpsertRow(ctx, "gap_items", "id", map[string]any{"id": "I-NEW", "val": "item-v2"})
	for i := 0; i < 120; i++ {
		id := fmt.Sprintf("I-PAGE-%03d", i)
		if err := gDB.DirectUpsertRow(ctx, "gap_items", "id", map[string]any{"id": id, "val": "lost in forced prune"}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := gEng.DrainLocalChanges(ctx, 100, 10); err != nil {
		t.Fatal(err)
	}
	if err := gDB.ExecDDL(ctx, `UPDATE _sync_outbox SET created_at = '2020-01-01 00:00:00'`); err != nil {
		t.Fatal(err)
	}
	rep, err := gEng.PruneSidecarSafe(ctx, engine.SidecarRetentionConfig{
		OutboxRetention:    time.Hour,
		OutboxMaxRetention: time.Hour,
		ChunkSize:          100,
	})
	if err != nil || rep.OutboxDeleted == 0 {
		t.Fatalf("expected forced outbox prune to record gap, rep=%+v err=%v", rep, err)
	}

	mgr1 := NewStandaloneManager(gAgent, cfgLive)
	defer mgr1.Close()

	gaps := mgr1.ListHistoryGaps(ctx, "group-hq")
	if len(gaps) != 1 || gaps[0].Kind != model.GapKindOutboxForcePruned || gaps[0].PeerID != "branch-a" {
		t.Fatalf("expected 1 OPEN OUTBOX_FORCE_PRUNED gap for branch-a, got %+v", gaps)
	}
	gapID := gaps[0].GapID

	// 3. Stop partway through the first table, then resume the stored row plan.
	page, err := mgr1.RebuildHistoryGap(ctx, "group-hq", gapID, GapRebuildOptions{
		RepairMode:     model.RepairModeSourceWins,
		MaxPagesPerRun: 1,
	})
	if err != nil || page.Status != model.GapJobPaused || page.CurrentTable != "gap_items" || len(page.CompletedTables) != 0 {
		t.Fatalf("expected page checkpoint, got %+v %v", page, err)
	}
	firstPageRows, err := bDB.QueryRows(ctx, "gap_items", "id", "", 500)
	if err != nil || len(firstPageRows) != 101 {
		t.Fatalf("target has %d rows after one repair page (want 101): %v", len(firstPageRows), err)
	}
	resumeManager := NewStandaloneManager(gAgent, cfgLive)
	defer resumeManager.Close()
	job1, err := resumeManager.RebuildHistoryGap(ctx, "group-hq", gapID, GapRebuildOptions{MaxTablesPerRun: 1})
	if err != nil {
		t.Fatalf("Phase A RebuildHistoryGap failed: %v", err)
	}
	if job1.Status != model.GapJobPaused || len(job1.CompletedTables) != 1 || len(job1.Tables) != 2 {
		t.Fatalf("expected PAUSED after 1/2 tables, got %+v", job1)
	}
	if job1.JobID != page.JobID || job1.RowsRepaired != 121 {
		t.Fatalf("resume must retain all uniquely repaired rows: %+v", job1)
	}
	if err := gDB.DirectUpsertRow(ctx, job1.CompletedTables[0], "id", map[string]any{"id": "LATE", "val": "after the table checkpoint"}); err != nil {
		t.Fatal(err)
	}
	if ov := mgr1.Overview(ctx); ov.OpenHistoryGaps != 1 {
		t.Fatalf("gap must stay OPEN while rebuild is only partially complete, got %d", ov.OpenHistoryGaps)
	}

	// 4. Phase B: Fresh Control Plane Manager (simulating process restart) resumes the SAME persisted job!
	mgr2 := NewStandaloneManager(gAgent, cfgLive)
	defer mgr2.Close()
	job2, err := mgr2.RebuildHistoryGap(ctx, "group-hq", gapID, GapRebuildOptions{})
	if err != nil {
		t.Fatalf("Phase B resume RebuildHistoryGap failed: %v", err)
	}
	if job2.JobID != job1.JobID {
		t.Fatalf("expected resume to continue JobID %s, got new %s", job1.JobID, job2.JobID)
	}
	if job2.Status != model.GapJobVerified || !job2.CurrentStateVerified || job2.HistoryComplete {
		t.Fatalf("expected VERIFIED with CurrentStateVerified=true & HistoryComplete=false, got %+v", job2)
	}
	if len(job2.CompletedTables) != 2 {
		t.Fatalf("expected all 2 tables completed, got %+v", job2.CompletedTables)
	}
	if row, err := bDB.GetRowByPK(ctx, job1.CompletedTables[0], "id", "LATE"); err != nil || row["val"] != "after the table checkpoint" {
		t.Fatalf("must catch and verify writes into completed tables before resolving: %v %v", row, err)
	}

	// 5. Independent SQL verification on branch-a & group-hq: insert, update, AND physical delete all exact!
	if r, _ := bDB.GetRowByPK(ctx, "gap_orders", "id", "O-NEW"); r == nil || r["val"] != "inserted" {
		t.Fatalf("branch-a missing O-NEW: %+v", r)
	}
	if r, _ := bDB.GetRowByPK(ctx, "gap_orders", "id", "O-UPD"); r == nil || r["val"] != "v2-updated" {
		t.Fatalf("branch-a O-UPD not updated: %+v", r)
	}
	if r, _ := bDB.GetRowByPK(ctx, "gap_orders", "id", "O-DEL"); r != nil {
		t.Fatalf("branch-a stale deleted row O-DEL should have been removed: %+v", r)
	}
	if r, _ := gDB.GetRowByPK(ctx, "gap_orders", "id", "O-DEL"); r != nil {
		t.Fatalf("group-hq deleted row O-DEL must NOT be resurrected: %+v", r)
	}
	if r, _ := bDB.GetRowByPK(ctx, "gap_items", "id", "I-NEW"); r == nil || r["val"] != "item-v2" {
		t.Fatalf("branch-a missing I-NEW: %+v", r)
	}

	// 6. Verify gap was automatically resolved with honest HistoryComplete=false metadata
	if ov := mgr2.Overview(ctx); ov.OpenHistoryGaps != 0 {
		t.Fatalf("expected OpenHistoryGaps=0 after verified rebuild, got %d", ov.OpenHistoryGaps)
	}
	afterGaps := mgr2.ListHistoryGaps(ctx, "group-hq")
	if len(afterGaps) != 1 || afterGaps[0].Status != model.GapStatusResolved || afterGaps[0].HistoryComplete == nil || *afterGaps[0].HistoryComplete {
		t.Fatalf("expected RESOLVED gap with HistoryComplete=false, got %+v", afterGaps)
	}
}

// TestBatch3_CompositePKWithDelimiterEndToEndSyncAndMerkle verifies TS-DOC-10 §3.3 & Acceptance Case #7:
// Rows with composite PKs containing literal '|' (("a|b", "c") vs ("a", "b|c")) plus legacy ("T1", "ORD-1")
// sync independently via trigger CDC, compare accurately via Merkle v2, and repair without cross-row collision!
func TestBatch3_CompositePKWithDelimiterEndToEndSyncAndMerkle(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	gDB, _ := storage.NewSQLiteAdapter(filepath.Join(tmp, "g.db"))
	defer gDB.Close()
	bDB, _ := storage.NewSQLiteAdapter(filepath.Join(tmp, "b.db"))
	defer bDB.Close()

	for _, db := range []*storage.SQLiteAdapter{gDB, bDB} {
		if err := db.ExecDDL(ctx, `CREATE TABLE cpk_orders (tenant_id TEXT NOT NULL, order_id TEXT NOT NULL, note TEXT, PRIMARY KEY (tenant_id, order_id))`); err != nil {
			t.Fatal(err)
		}
	}

	nodes := []*topology.Node{
		{ID: "group-hq", Name: "集团", Role: "group", ParentID: "", Online: true},
		{ID: "branch-a", Name: "华东", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
	}
	topo, _ := topology.NewTopology(1, nodes)
	ruleList := []*rules.SyncRule{{
		ID: "r-cpk", TableName: "cpk_orders", Enabled: true, PrimaryKey: "tenant_id,order_id",
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
	}}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: ruleList}

	gEng, _ := engine.NewNodeEngine(ctx, "group-hq", gDB, topology.CaptureTriggerOutbox, cfg)
	bEng, _ := engine.NewNodeEngine(ctx, "branch-a", bDB, topology.CaptureTriggerOutbox, cfg)

	const sec = "batch3-cpk-e2e-sec"
	gAgent := server.NewNodeAgent(gEng, sec, true, time.Hour)
	bAgent := server.NewNodeAgent(bEng, sec, true, time.Hour)
	gAddr, _ := gAgent.ListenAndServe("127.0.0.1:0")
	bAddr, _ := bAgent.ListenAndServe("127.0.0.1:0")
	defer gAgent.Stop()
	defer bAgent.Stop()

	cfgLive := &model.ClusterConfig{Version: 1, Topology: topo.Clone(), Rules: ruleList}
	cfgLive.Topology.Nodes["group-hq"].Endpoint = gAddr
	cfgLive.Topology.Nodes["branch-a"].Endpoint = bAddr
	_ = gEng.HotReloadConfig(ctx, cfgLive)
	_ = bEng.HotReloadConfig(ctx, cfgLive)

	// Insert colliding-delimiter pair + legacy normal key on group-hq
	_ = gDB.DirectUpsertRow(ctx, "cpk_orders", "tenant_id,order_id", map[string]any{"tenant_id": "a|b", "order_id": "c", "note": "row-ab-c"})
	_ = gDB.DirectUpsertRow(ctx, "cpk_orders", "tenant_id,order_id", map[string]any{"tenant_id": "a", "order_id": "b|c", "note": "row-a-bc"})
	_ = gDB.DirectUpsertRow(ctx, "cpk_orders", "tenant_id,order_id", map[string]any{"tenant_id": "T1", "order_id": "ORD-1", "note": "row-legacy"})

	if err := gAgent.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce failed: %v", err)
	}

	k1 := storage.EncodePKValues([]string{"a|b", "c"})
	k2 := storage.EncodePKValues([]string{"a", "b|c"})
	k3 := storage.EncodePKValues([]string{"T1", "ORD-1"})

	if r, _ := bDB.GetRowByPK(ctx, "cpk_orders", "tenant_id,order_id", k1); r == nil || r["note"] != "row-ab-c" {
		t.Fatalf("branch-a k1 mismatch: %+v", r)
	}
	if r, _ := bDB.GetRowByPK(ctx, "cpk_orders", "tenant_id,order_id", k2); r == nil || r["note"] != "row-a-bc" {
		t.Fatalf("branch-a k2 mismatch: %+v", r)
	}
	if r, _ := bDB.GetRowByPK(ctx, "cpk_orders", "tenant_id,order_id", k3); r == nil || r["note"] != "row-legacy" {
		t.Fatalf("branch-a k3 mismatch: %+v", r)
	}

	// Drift ONLY ("a|b", "c") on branch-a, drain its trigger so HLC predates repair, then verify Merkle v2 + repair!
	_ = bDB.DirectUpsertRow(ctx, "cpk_orders", "tenant_id,order_id", map[string]any{"tenant_id": "a|b", "order_id": "c", "note": "drifted-ab-c"})
	_, _ = bEng.CaptureLocalChanges(ctx, 100)
	time.Sleep(5 * time.Millisecond)

	gNode, _ := cfgLive.Topology.Get("group-hq")
	bNode, _ := cfgLive.Topology.Get("branch-a")
	rep, err := gAgent.CompareNodes(ctx, "cpk_orders", gNode, bNode)
	if err != nil {
		t.Fatalf("CompareNodes failed: %v", err)
	}
	if rep.Consistent || len(rep.MismatchedRows) != 1 || rep.MismatchedRows[0].PKValue != k1 {
		t.Fatalf("expected ONLY k1 (%s) mismatched, got consistent=%v mismatched=%+v", k1, rep.Consistent, rep.MismatchedRows)
	}

	afterRep, bd, err := gAgent.RepairNodesWithID(ctx, "cpk_orders", gNode, bNode, model.RepairModeSourceWins, "cpk-fix-1")
	if err != nil {
		t.Fatalf("RepairNodesWithID failed: %v", err)
	}
	if !afterRep.Consistent || bd.AppliedCount != 1 {
		t.Fatalf("expected consistent after repair with applied=1, got consistent=%v bd=%+v", afterRep.Consistent, bd)
	}
	if r, _ := bDB.GetRowByPK(ctx, "cpk_orders", "tenant_id,order_id", k2); r == nil || r["note"] != "row-a-bc" {
		t.Fatalf("sibling key k2 was unexpectedly altered during k1 repair: %+v", r)
	}

	legacy := model.SyncEvent{
		EventID: "legacy-cpk-delete", TableName: "cpk_orders", Op: model.OpDelete,
		PKColumn: "tenant_id,order_id", PKValue: "a|b|c", ConfigVersion: 1,
		OriginNodeID: "group-hq", HLC: bEng.Clock().Now(),
	}
	if result, err := bEng.ApplyBatch(ctx, "group-hq", []model.SyncEvent{legacy}); err != nil || result.DLQCount != 1 {
		t.Fatalf("ambiguous delete needs a complete before-image, got %+v %v", result, err)
	}
	legacyPrefix := legacy
	legacyPrefix.EventID = "legacy-prefixed-delete"
	legacyPrefix.PKValue = k1
	if result, err := bEng.ApplyBatch(ctx, "group-hq", []model.SyncEvent{legacyPrefix}); err != nil || result.DLQCount != 1 {
		t.Fatalf("legacy keys can resemble v2 and must also retain evidence: %+v %v", result, err)
	}
	for _, key := range []string{k1, k2} {
		if row, err := bDB.GetRowByPK(ctx, "cpk_orders", legacy.PKColumn, key); err != nil || row == nil {
			t.Fatalf("ambiguous delete removed %s: %v %v", key, row, err)
		}
	}
	legacy.EventID = "legacy-cpk-delete-with-image"
	legacy.BeforeData = map[string]any{"tenant_id": "a|b", "order_id": "c"}
	if result, err := bEng.ApplyBatch(ctx, "group-hq", []model.SyncEvent{legacy}); err != nil || result.Applied != 1 {
		t.Fatalf("expected recoverable old event to apply: %+v %v", result, err)
	}
	if row, err := bDB.GetRowByPK(ctx, "cpk_orders", legacy.PKColumn, k1); err != nil || row != nil {
		t.Fatalf("intended row was not removed: %v %v", row, err)
	}
	if row, err := bDB.GetRowByPK(ctx, "cpk_orders", legacy.PKColumn, k2); err != nil || row == nil {
		t.Fatalf("sibling row was removed: %v %v", row, err)
	}
}
