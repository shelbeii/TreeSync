package cluster

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

// TestBatch2_MerkleV2CompareNodesDistinguishesTextPrecision verifies end-to-end Merkle v2 protocol negotiation
// detects "1.10" vs "1.1" drift in TEXT columns while matching semantically equal numeric REAL/DECIMAL values.
func TestBatch2_MerkleV2CompareNodesDistinguishesTextPrecision(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	gDB, err := storage.NewSQLiteAdapter(filepath.Join(tmp, "g.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer gDB.Close()
	bDB, err := storage.NewSQLiteAdapter(filepath.Join(tmp, "b.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer bDB.Close()

	for _, db := range []*storage.SQLiteAdapter{gDB, bDB} {
		if err := db.ExecDDL(ctx, `CREATE TABLE docs_ver (id TEXT PRIMARY KEY, version_code TEXT, amount REAL)`); err != nil {
			t.Fatal(err)
		}
	}

	nodes := []*topology.Node{
		{ID: "group-hq", Name: "集团", Role: "group", ParentID: "", Online: true},
		{ID: "branch-a", Name: "分公司", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
	}
	topo, err := topology.NewTopology(1, nodes)
	if err != nil {
		t.Fatal(err)
	}
	ruleList := []*rules.SyncRule{{
		ID: "r-docs", TableName: "docs_ver", Enabled: true, PrimaryKey: "id",
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
	}}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: ruleList}

	gEng, err := engine.NewNodeEngine(ctx, "group-hq", gDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	bEng, err := engine.NewNodeEngine(ctx, "branch-a", bDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}

	const sec = "batch2-merkle-v2-sec"
	gAgent := server.NewNodeAgent(gEng, sec, true, time.Hour)
	bAgent := server.NewNodeAgent(bEng, sec, true, time.Hour)
	gAddr, err := gAgent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	bAddr, err := bAgent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer gAgent.Stop()
	defer bAgent.Stop()

	cfgLive := &model.ClusterConfig{Version: 1, Topology: topo.Clone(), Rules: ruleList}
	cfgLive.Topology.Nodes["group-hq"].Endpoint = gAddr
	cfgLive.Topology.Nodes["branch-a"].Endpoint = bAddr
	_ = gEng.HotReloadConfig(ctx, cfgLive)
	_ = bEng.HotReloadConfig(ctx, cfgLive)

	// Inject text-precision drift ("1.10" vs "1.1") with identical numeric amount
	if err := gDB.DirectUpsertRow(ctx, "docs_ver", "id", map[string]any{"id": "D1", "version_code": "1.10", "amount": 100.50}); err != nil {
		t.Fatal(err)
	}
	if err := bDB.DirectUpsertRow(ctx, "docs_ver", "id", map[string]any{"id": "D1", "version_code": "1.1", "amount": 100.5}); err != nil {
		t.Fatal(err)
	}

	gNode, _ := cfgLive.Topology.Get("group-hq")
	bNode, _ := cfgLive.Topology.Get("branch-a")
	rep, err := gAgent.CompareNodes(ctx, "docs_ver", gNode, bNode)
	if err != nil {
		t.Fatalf("CompareNodes failed: %v", err)
	}
	if rep.HashVersion != 2 {
		t.Fatalf("expected negotiated Merkle HashVersion=2, got %d", rep.HashVersion)
	}
	if rep.Consistent || len(rep.MismatchedRows) != 1 || rep.MismatchedRows[0].PKValue != "D1" {
		t.Fatalf("expected Merkle v2 to catch '1.10' vs '1.1' drift, got consistent=%v mismatched=%+v", rep.Consistent, rep.MismatchedRows)
	}

	// Align text column while keeping numeric value equivalent -> must now match 100%
	if err := bDB.DirectUpsertRow(ctx, "docs_ver", "id", map[string]any{"id": "D1", "version_code": "1.10", "amount": 100.5}); err != nil {
		t.Fatal(err)
	}
	rep2, err := gAgent.CompareNodes(ctx, "docs_ver", gNode, bNode)
	if err != nil {
		t.Fatalf("second CompareNodes failed: %v", err)
	}
	if !rep2.Consistent {
		t.Fatalf("expected consistent after aligning text column, got %+v", rep2)
	}
}

// TestBatch2_RepairCASProtectsConcurrentDirectWrites verifies that if a business writer modifies a mismatched row
// or inserts a previously missing row on target between CompareNodes and Repair execution, target-side CAS
// skips overwriting the live write, reports ConcurrentSkippedCount, and does NOT record _sync_applied_events.
func TestBatch2_RepairCASProtectsConcurrentDirectWrites(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	gDB, err := storage.NewSQLiteAdapter(filepath.Join(tmp, "g.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer gDB.Close()
	bDB, err := storage.NewSQLiteAdapter(filepath.Join(tmp, "b.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer bDB.Close()

	for _, db := range []*storage.SQLiteAdapter{gDB, bDB} {
		if err := db.ExecDDL(ctx, `CREATE TABLE cas_items (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
			t.Fatal(err)
		}
	}

	nodes := []*topology.Node{
		{ID: "group-hq", Name: "集团", Role: "group", ParentID: "", Online: true},
		{ID: "branch-a", Name: "分公司", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
	}
	topo, err := topology.NewTopology(1, nodes)
	if err != nil {
		t.Fatal(err)
	}
	ruleList := []*rules.SyncRule{{
		ID: "r-cas", TableName: "cas_items", Enabled: true, PrimaryKey: "id",
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
	}}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: ruleList}

	gEng, err := engine.NewNodeEngine(ctx, "group-hq", gDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	bEng, err := engine.NewNodeEngine(ctx, "branch-a", bDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}

	const sec = "batch2-cas-sec"
	gAgent := server.NewNodeAgent(gEng, sec, true, time.Hour)
	bAgent := server.NewNodeAgent(bEng, sec, true, time.Hour)
	gAddr, err := gAgent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	bAddr, err := bAgent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer gAgent.Stop()
	defer bAgent.Stop()

	cfgLive := &model.ClusterConfig{Version: 1, Topology: topo.Clone(), Rules: ruleList}
	cfgLive.Topology.Nodes["group-hq"].Endpoint = gAddr
	cfgLive.Topology.Nodes["branch-a"].Endpoint = bAddr
	_ = gEng.HotReloadConfig(ctx, cfgLive)
	_ = bEng.HotReloadConfig(ctx, cfgLive)

	// Setup initial drift:
	// M1: mismatched (hq="src_old", branch="tgt_old")
	// M2: missing on branch (hq="src_only")
	// M3: normal drifted row with no concurrent write (hq="src_ok", branch="tgt_stale") -> MUST be repaired!
	_ = gDB.DirectUpsertRow(ctx, "cas_items", "id", map[string]any{"id": "M1", "val": "src_old"})
	_ = bDB.DirectUpsertRow(ctx, "cas_items", "id", map[string]any{"id": "M1", "val": "tgt_old"})
	_ = gDB.DirectUpsertRow(ctx, "cas_items", "id", map[string]any{"id": "M2", "val": "src_only"})
	_ = gDB.DirectUpsertRow(ctx, "cas_items", "id", map[string]any{"id": "M3", "val": "src_ok"})
	_ = bDB.DirectUpsertRow(ctx, "cas_items", "id", map[string]any{"id": "M3", "val": "tgt_stale"})
	// Drain pre-existing drift triggers so initial drifted rows have older HLCs than the subsequent repair pass
	_, _ = gEng.CaptureLocalChanges(ctx, 100)
	_, _ = bEng.CaptureLocalChanges(ctx, 100)
	time.Sleep(5 * time.Millisecond)

	gNode, _ := cfgLive.Topology.Get("group-hq")
	bNode, _ := cfgLive.Topology.Get("branch-a")

	// Phase 1: Capture pre-repair comparison snapshot
	preReport, err := gAgent.CompareNodes(ctx, "cas_items", gNode, bNode)
	if err != nil {
		t.Fatalf("CompareNodes failed: %v", err)
	}
	if len(preReport.MismatchedRows) != 2 || len(preReport.MissingOnTarget) != 1 {
		t.Fatalf("unexpected pre-report counts: mismatched=%d missing=%d", len(preReport.MismatchedRows), len(preReport.MissingOnTarget))
	}

	// Phase 2: Concurrent live direct writes occur on branch-a BEFORE repair executes!
	if err := bDB.DirectUpsertRow(ctx, "cas_items", "id", map[string]any{"id": "M1", "val": "concurrent_live_update"}); err != nil {
		t.Fatal(err)
	}
	if err := bDB.DirectUpsertRow(ctx, "cas_items", "id", map[string]any{"id": "M2", "val": "concurrent_live_insert"}); err != nil {
		t.Fatal(err)
	}

	// Phase 3: Apply repair from stale preReport
	_, bd, err := gAgent.RepairFromReportWithID(ctx, preReport, gNode, bNode, model.RepairModeMergeKeepSource, "cas-guard-1")
	if err != nil {
		t.Fatalf("RepairFromReportWithID failed: %v", err)
	}
	if bd.ConcurrentSkippedCount != 2 {
		t.Fatalf("expected ConcurrentSkippedCount=2 (M1 & M2), got %d (breakdown=%+v)", bd.ConcurrentSkippedCount, bd)
	}
	if bd.AppliedCount != 1 {
		t.Fatalf("expected AppliedCount=1 (M3 only), got %d (breakdown=%+v)", bd.AppliedCount, bd)
	}

	// Verify live business writes on M1 & M2 were preserved untouched, while M3 was repaired!
	m1Row, _ := bDB.GetRowByPK(ctx, "cas_items", "id", "M1")
	if m1Row["val"] != "concurrent_live_update" {
		t.Fatalf("M1 concurrent live update was clobbered! got %v", m1Row["val"])
	}
	m2Row, _ := bDB.GetRowByPK(ctx, "cas_items", "id", "M2")
	if m2Row["val"] != "concurrent_live_insert" {
		t.Fatalf("M2 concurrent live insert was clobbered! got %v", m2Row["val"])
	}
	m3Row, _ := bDB.GetRowByPK(ctx, "cas_items", "id", "M3")
	if m3Row["val"] != "src_ok" {
		t.Fatalf("M3 should have been repaired to 'src_ok', got %v", m3Row["val"])
	}

	// Retry the same task and recover its original outcomes.
	_, bdReplay, err := gAgent.RepairFromReportWithID(ctx, preReport, gNode, bNode, model.RepairModeMergeKeepSource, "cas-guard-1")
	if err != nil {
		t.Fatalf("replay RepairFromReportWithID failed: %v", err)
	}
	if bdReplay.ConcurrentSkippedCount != 2 || bdReplay.AppliedCount != 1 || bdReplay.VerifiedCount != 1 {
		t.Fatalf("expected the repair ledger to retain the two skips and the committed row, got %+v", bdReplay)
	}

	freshReport, err := gAgent.CompareNodes(ctx, "cas_items", gNode, bNode)
	if err != nil {
		t.Fatal(err)
	}
	if err := gDB.DirectUpsertRow(ctx, "cas_items", "id", map[string]any{"id": "M1", "val": "new-source"}); err != nil {
		t.Fatal(err)
	}
	_, sourceChanged, err := gAgent.RepairFromReportWithID(ctx, freshReport, gNode, bNode, model.RepairModeSourceWins, "source-changed")
	if err != nil {
		t.Fatal(err)
	}
	row, err := bDB.GetRowByPK(ctx, "cas_items", "id", "M1")
	if err != nil || row["val"] != "concurrent_live_update" || sourceChanged.ConcurrentSkippedCount != 1 {
		t.Fatalf("stale source snapshot wrote the target: row=%v result=%+v err=%v", row, sourceChanged, err)
	}
}

// TestBatch2_RepairCASStrippedOnMultiHopRelay verifies that repairing group-hq -> branch-a attaches CAS only
// for direct target branch-a, and strips CAS fields when branch-a relays downstream to station-1 even if
// station-1 had a different stale value than branch-a.
func TestBatch2_RepairCASStrippedOnMultiHopRelay(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	gDB, _ := storage.NewSQLiteAdapter(filepath.Join(tmp, "g.db"))
	defer gDB.Close()
	bDB, _ := storage.NewSQLiteAdapter(filepath.Join(tmp, "b.db"))
	defer bDB.Close()
	sDB, _ := storage.NewSQLiteAdapter(filepath.Join(tmp, "s.db"))
	defer sDB.Close()

	for _, db := range []*storage.SQLiteAdapter{gDB, bDB, sDB} {
		if err := db.ExecDDL(ctx, `CREATE TABLE relay_items (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
			t.Fatal(err)
		}
	}

	nodes := []*topology.Node{
		{ID: "group-hq", Name: "集团", Role: "group", ParentID: "", Online: true},
		{ID: "branch-a", Name: "分公司", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
		{ID: "station-1", Name: "站级1", Role: "station", ParentID: "branch-a", TransportMode: topology.TransportDirectPushPull, Online: true},
	}
	topo, err := topology.NewTopology(1, nodes)
	if err != nil {
		t.Fatal(err)
	}
	ruleList := []*rules.SyncRule{{
		ID: "r-relay", TableName: "relay_items", Enabled: true, PrimaryKey: "id",
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
	}}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: ruleList}

	gEng, _ := engine.NewNodeEngine(ctx, "group-hq", gDB, topology.CaptureTriggerOutbox, cfg)
	bEng, _ := engine.NewNodeEngine(ctx, "branch-a", bDB, topology.CaptureTriggerOutbox, cfg)
	sEng, _ := engine.NewNodeEngine(ctx, "station-1", sDB, topology.CaptureTriggerOutbox, cfg)

	const sec = "batch2-relay-cas-sec"
	gAgent := server.NewNodeAgent(gEng, sec, true, time.Hour)
	bAgent := server.NewNodeAgent(bEng, sec, true, time.Hour)
	sAgent := server.NewNodeAgent(sEng, sec, true, time.Hour)
	gAddr, _ := gAgent.ListenAndServe("127.0.0.1:0")
	bAddr, _ := bAgent.ListenAndServe("127.0.0.1:0")
	sAddr, _ := sAgent.ListenAndServe("127.0.0.1:0")
	defer gAgent.Stop()
	defer bAgent.Stop()
	defer sAgent.Stop()

	cfgLive := &model.ClusterConfig{Version: 1, Topology: topo.Clone(), Rules: ruleList}
	cfgLive.Topology.Nodes["group-hq"].Endpoint = gAddr
	cfgLive.Topology.Nodes["branch-a"].Endpoint = bAddr
	cfgLive.Topology.Nodes["station-1"].Endpoint = sAddr
	_ = gEng.HotReloadConfig(ctx, cfgLive)
	_ = bEng.HotReloadConfig(ctx, cfgLive)
	_ = sEng.HotReloadConfig(ctx, cfgLive)

	// Three different stale values across the 3-tier tree!
	_ = gDB.DirectUpsertRow(ctx, "relay_items", "id", map[string]any{"id": "R1", "val": "hq-authoritative"})
	_ = bDB.DirectUpsertRow(ctx, "relay_items", "id", map[string]any{"id": "R1", "val": "branch-stale"})
	_ = sDB.DirectUpsertRow(ctx, "relay_items", "id", map[string]any{"id": "R1", "val": "station-completely-different"})
	// Drain pre-existing drift triggers before repair so station-1's stale row predates the repair HLC
	_, _ = gEng.CaptureLocalChanges(ctx, 100)
	_, _ = bEng.CaptureLocalChanges(ctx, 100)
	_, _ = sEng.CaptureLocalChanges(ctx, 100)
	time.Sleep(5 * time.Millisecond)

	gNode, _ := cfgLive.Topology.Get("group-hq")
	bNode, _ := cfgLive.Topology.Get("branch-a")

	// Repair group-hq -> branch-a (attaches ExpectedTargetHash matching branch-a's "branch-stale")
	_, bd, err := gAgent.RepairNodesWithID(ctx, "relay_items", gNode, bNode, model.RepairModeSourceWins, "relay-cas-1")
	if err != nil {
		t.Fatalf("RepairNodesWithID failed: %v", err)
	}
	if bd.AppliedCount != 1 {
		t.Fatalf("expected branch applied=1, got %+v", bd)
	}

	// Relay from branch-a to station-1: station-1 had a DIFFERENT hash, so it will converge ONLY if CAS was stripped on relay!
	if err := bAgent.SyncOnce(ctx); err != nil {
		t.Fatalf("bAgent.SyncOnce failed: %v", err)
	}
	if err := sAgent.SyncOnce(ctx); err != nil {
		t.Fatalf("sAgent.SyncOnce failed: %v", err)
	}

	sRow, err := sDB.GetRowByPK(ctx, "relay_items", "id", "R1")
	if err != nil || sRow == nil || sRow["val"] != "hq-authoritative" {
		t.Fatalf("expected station-1 to converge via stripped-CAS relay to 'hq-authoritative', got row=%v err=%v", sRow, err)
	}
}

// TestBatch2_BidirectionalMergeTombstonePreventsResurrection verifies that in MERGE_KEEP_SOURCE mode,
// a row deleted on source (leaving a $treesync_deleted tombstone in _sync_row_meta) is NOT resurrected
// back from target when target still holds the stale row.
func TestBatch2_BidirectionalMergeTombstonePreventsResurrection(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	gDB, _ := storage.NewSQLiteAdapter(filepath.Join(tmp, "g.db"))
	defer gDB.Close()
	bDB, _ := storage.NewSQLiteAdapter(filepath.Join(tmp, "b.db"))
	defer bDB.Close()

	for _, db := range []*storage.SQLiteAdapter{gDB, bDB} {
		if err := db.ExecDDL(ctx, `CREATE TABLE orders_tomb (id TEXT PRIMARY KEY, status TEXT)`); err != nil {
			t.Fatal(err)
		}
	}

	nodes := []*topology.Node{
		{ID: "group-hq", Name: "集团", Role: "group", ParentID: "", Online: true},
		{ID: "branch-a", Name: "分公司", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
	}
	topo, _ := topology.NewTopology(1, nodes)
	ruleList := []*rules.SyncRule{{
		ID: "r-tomb", TableName: "orders_tomb", Enabled: true, PrimaryKey: "id",
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
	}}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: ruleList}

	gEng, _ := engine.NewNodeEngine(ctx, "group-hq", gDB, topology.CaptureTriggerOutbox, cfg)
	bEng, _ := engine.NewNodeEngine(ctx, "branch-a", bDB, topology.CaptureTriggerOutbox, cfg)

	const sec = "batch2-tomb-sec"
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

	// 1. Insert two rows on group-hq and sync both to branch-a
	_ = gDB.DirectUpsertRow(ctx, "orders_tomb", "id", map[string]any{"id": "ORD-DEL", "status": "active"})
	_ = gDB.DirectUpsertRow(ctx, "orders_tomb", "id", map[string]any{"id": "ORD-KEEP", "status": "active"})
	if err := gAgent.SyncOnce(ctx); err != nil {
		t.Fatalf("initial SyncOnce failed: %v", err)
	}

	// 2. Also create a legitimate target-only row on branch-a (never deleted on group-hq!)
	_ = bDB.DirectUpsertRow(ctx, "orders_tomb", "id", map[string]any{"id": "ORD-LEGIT-EXTRA", "status": "branch-new"})

	// 3. Delete ORD-DEL locally on group-hq via normal business DELETE so trigger + CaptureLocalChanges records tombstone!
	if err := gDB.DirectDeleteRow(ctx, "orders_tomb", "id", "ORD-DEL"); err != nil {
		t.Fatalf("delete on group-hq failed: %v", err)
	}
	if _, err := gEng.CaptureLocalChanges(ctx, 100); err != nil {
		t.Fatalf("CaptureLocalChanges on group-hq failed: %v", err)
	}

	// Do NOT sync delete yet -> branch-a still has ORD-DEL (stale) and ORD-LEGIT-EXTRA (genuinely new on target).
	gNode, _ := cfgLive.Topology.Get("group-hq")
	bNode, _ := cfgLive.Topology.Get("branch-a")

	_, bd, err := gAgent.RepairNodesWithID(ctx, "orders_tomb", gNode, bNode, model.RepairModeMergeKeepSource, "tomb-guard-1")
	if err != nil {
		t.Fatalf("RepairNodesWithID failed: %v", err)
	}
	if bd.TombstoneProtectedCount != 1 {
		t.Fatalf("expected TombstoneProtectedCount=1 for ORD-DEL, got %d (breakdown=%+v)", bd.TombstoneProtectedCount, bd)
	}

	// ORD-DEL MUST remain deleted on group-hq (NOT resurrected!)
	delRow, err := gDB.GetRowByPK(ctx, "orders_tomb", "id", "ORD-DEL")
	if err != nil {
		t.Fatal(err)
	}
	if delRow != nil {
		t.Fatalf("ORD-DEL was resurrected on group-hq despite delete tombstone: %+v", delRow)
	}

	// Meanwhile, ORD-LEGIT-EXTRA (no tombstone on group-hq) MUST be safely backfilled to group-hq!
	extraRow, err := gDB.GetRowByPK(ctx, "orders_tomb", "id", "ORD-LEGIT-EXTRA")
	if err != nil {
		t.Fatal(err)
	}
	if extraRow == nil || extraRow["status"] != "branch-new" {
		t.Fatalf("legitimate extra row ORD-LEGIT-EXTRA should have been backfilled to group-hq, got %+v", extraRow)
	}
}

// TestBatch2_DurableHistoryGapTrackingAndResolve verifies:
// 1. Forced outbox GC with a lagging/offline peer durably persists an OPEN OUTBOX_FORCE_PRUNED gap in _sync_config_store.
// 2. RuntimeStats().OpenHistoryGaps and Manager.Overview().OpenHistoryGaps reflect the open gap count.
// 3. Manager.ListHistoryGaps returns the gap across local/remote nodes, and Manager.ResolveHistoryGap resolves it cleanly.
// 4. storage.RecordHistoryGap deduplicates identical BINLOG_PURGED records cleanly.
func TestBatch2_DurableHistoryGapTrackingAndResolve(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	mgr, err := NewDemoClusterManager(tmp, "batch2-gap-sec", time.Hour)
	if err != nil {
		t.Fatalf("NewDemoClusterManager failed: %v", err)
	}
	defer mgr.Close()

	rootAgent := mgr.RootAgent()
	if rootAgent == nil {
		t.Fatal("root agent is nil")
	}
	rootEng := rootAgent.Engine
	rootDB := rootEng.DB()

	// Find a neighbor peer of group-hq whose checkpoint we keep lagging
	cfg := mgr.Config()
	neighbors := cfg.Topology.NeighborsOf(rootEng.NodeID())
	if len(neighbors) == 0 {
		t.Fatal("expected at least one neighbor of group-hq")
	}
	laggingPeer := neighbors[0].ID

	// Create 2 outbox events on group-hq while laggingPeer stays at confirmedSeq = 0
	if err := rootDB.DirectUpsertRow(ctx, "sys_dict", "dict_key", map[string]any{
		"dict_key": "GAP-1", "dict_group": "test", "dict_value": "gap1", "remark": "1",
	}); err != nil {
		t.Fatalf("upsert GAP-1: %v", err)
	}
	if err := rootDB.DirectUpsertRow(ctx, "sys_dict", "dict_key", map[string]any{
		"dict_key": "GAP-2", "dict_group": "test", "dict_value": "gap2", "remark": "2",
	}); err != nil {
		t.Fatalf("upsert GAP-2: %v", err)
	}
	if _, err := rootEng.CaptureLocalChanges(ctx, 100); err != nil {
		t.Fatalf("CaptureLocalChanges: %v", err)
	}

	// Ensure laggingPeer confirmed checkpoint is 0 and backdate outbox timestamps deterministically
	_ = rootDB.SetCheckpoint(ctx, laggingPeer, "push", 0)
	_ = rootDB.SetCheckpoint(ctx, laggingPeer, "peer_pull_ack", 0)
	if err := rootDB.ExecDDL(ctx, `UPDATE _sync_outbox SET created_at = '2020-01-01 00:00:00'`); err != nil {
		t.Fatalf("backdate _sync_outbox: %v", err)
	}

	rep, err := rootEng.PruneSidecarSafe(ctx, engine.SidecarRetentionConfig{
		OutboxRetention:    time.Hour,
		OutboxMaxRetention: time.Hour,
		ChunkSize:          100,
	})
	if err != nil {
		t.Fatalf("PruneSidecarSafe failed: %v", err)
	}
	if rep.OutboxDeleted == 0 {
		t.Fatalf("expected forced outbox GC to delete unconfirmed rows, got report=%+v", rep)
	}

	// Verify open gap is persisted and reflected in RuntimeStats + Manager.Overview + Manager.ListHistoryGaps
	st := rootEng.RuntimeStats(ctx)
	if st.OpenHistoryGaps < 1 {
		t.Fatalf("expected RuntimeStats().OpenHistoryGaps >= 1, got %d", st.OpenHistoryGaps)
	}
	mgr.invalidateOverviewCache()
	ov := mgr.Overview(ctx)
	if ov.OpenHistoryGaps < 1 {
		t.Fatalf("expected Overview().OpenHistoryGaps >= 1, got %d", ov.OpenHistoryGaps)
	}

	gaps := mgr.ListHistoryGaps(ctx, "")
	var targetGap *model.HistoryGapRecord
	for i := range gaps {
		if gaps[i].Kind == model.GapKindOutboxForcePruned && gaps[i].PeerID == laggingPeer && gaps[i].Status == model.GapStatusOpen {
			targetGap = &gaps[i]
			break
		}
	}
	if targetGap == nil {
		t.Fatalf("expected OPEN OUTBOX_FORCE_PRUNED gap for peer %s, got gaps=%+v", laggingPeer, gaps)
	}

	// Verify BINLOG_PURGED deduplication in storage.RecordHistoryGap
	binlogGap := model.HistoryGapRecord{
		NodeID:      rootEng.NodeID(),
		Kind:        model.GapKindBinlogPurged,
		ExpectedPos: "mysql-bin.000010:420",
		ActualPos:   "mysql-bin.000015:154",
		Status:      model.GapStatusOpen,
		Message:     "binlog purged test",
	}
	if err := rootEng.RecordHistoryGap(ctx, binlogGap); err != nil {
		t.Fatalf("RecordHistoryGap(1): %v", err)
	}
	binlogGap.ActualPos = "mysql-bin.000016:200"
	if err := rootEng.RecordHistoryGap(ctx, binlogGap); err != nil {
		t.Fatalf("RecordHistoryGap(2 dedup): %v", err)
	}
	allNow := mgr.ListHistoryGaps(ctx, rootEng.NodeID())
	binlogCount := 0
	var binlogID string
	for _, g := range allNow {
		if g.Kind == model.GapKindBinlogPurged && g.Status == model.GapStatusOpen {
			binlogCount++
			binlogID = g.GapID
			if g.ActualPos != "mysql-bin.000016:200" {
				t.Fatalf("expected deduplicated gap to refresh ActualPos, got %s", g.ActualPos)
			}
		}
	}
	if binlogCount != 1 {
		t.Fatalf("expected exactly 1 deduplicated BINLOG_PURGED gap, got %d", binlogCount)
	}

	// Resolve all open gaps via Manager.ResolveHistoryGap and verify count drops to 0
	for _, g := range allNow {
		if g.Status == model.GapStatusOpen {
			if err := mgr.ResolveHistoryGap(ctx, g.NodeID, g.GapID); err != nil {
				t.Fatalf("ResolveHistoryGap(%s, %s) failed: %v", g.NodeID, g.GapID, err)
			}
		}
	}
	if binlogID == "" {
		t.Fatal("expected binlog gap ID")
	}
	ovAfter := mgr.Overview(ctx)
	if ovAfter.OpenHistoryGaps != 0 {
		t.Fatalf("expected OpenHistoryGaps=0 after resolving all gaps, got %d", ovAfter.OpenHistoryGaps)
	}
}

// TestBatch2_RemoteNodeHistoryGapFederation verifies Control Plane Manager federated listing and
// resolving of durable history gaps over HTTP Data Plane endpoints (/api/v1/sync/gaps & /resolve).
func TestBatch2_RemoteNodeHistoryGapFederation(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	gDB, _ := storage.NewSQLiteAdapter(filepath.Join(tmp, "g.db"))
	defer gDB.Close()
	bDB, _ := storage.NewSQLiteAdapter(filepath.Join(tmp, "b.db"))
	defer bDB.Close()

	nodes := []*topology.Node{
		{ID: "group-hq", Name: "集团", Role: "group", ParentID: "", Online: true},
		{ID: "branch-remote", Name: "远端分公司", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
	}
	topo, _ := topology.NewTopology(1, nodes)
	cfg := &model.ClusterConfig{Version: 1, Topology: topo}

	gEng, _ := engine.NewNodeEngine(ctx, "group-hq", gDB, topology.CaptureTriggerOutbox, cfg)
	bEng, _ := engine.NewNodeEngine(ctx, "branch-remote", bDB, topology.CaptureTriggerOutbox, cfg)

	const sec = "batch2-remote-gap-sec"
	gAgent := server.NewNodeAgent(gEng, sec, true, time.Hour)
	bAgent := server.NewNodeAgent(bEng, sec, true, time.Hour)
	gAddr, _ := gAgent.ListenAndServe("127.0.0.1:0")
	bAddr, _ := bAgent.ListenAndServe("127.0.0.1:0")
	defer gAgent.Stop()
	defer bAgent.Stop()

	cfgLive := &model.ClusterConfig{Version: 1, Topology: topo.Clone()}
	cfgLive.Topology.Nodes["group-hq"].Endpoint = gAddr
	cfgLive.Topology.Nodes["branch-remote"].Endpoint = bAddr
	_ = gEng.HotReloadConfig(ctx, cfgLive)
	_ = bEng.HotReloadConfig(ctx, cfgLive)

	// Record a BINLOG_PURGED gap directly on the remote branch node
	if err := bEng.RecordHistoryGap(ctx, model.HistoryGapRecord{
		Kind:        model.GapKindBinlogPurged,
		ExpectedPos: "mysql-bin.000003:1024",
		ActualPos:   "mysql-bin.000009:154",
		Message:     "remote binlog purged",
	}); err != nil {
		t.Fatalf("remote RecordHistoryGap: %v", err)
	}

	// Standalone Manager on group-hq knows branch-remote ONLY as a remote HTTP peer!
	mgr := NewStandaloneManager(gAgent, cfgLive)
	defer mgr.Close()

	ov := mgr.Overview(ctx)
	if ov.OpenHistoryGaps != 1 {
		t.Fatalf("expected federated Overview.OpenHistoryGaps=1 from remote branch, got %d", ov.OpenHistoryGaps)
	}
	gaps := mgr.ListHistoryGaps(ctx, "")
	if len(gaps) != 1 || gaps[0].NodeID != "branch-remote" || gaps[0].Kind != model.GapKindBinlogPurged {
		t.Fatalf("unexpected remote federated gaps: %+v", gaps)
	}

	// Resolve remote gap via Manager -> HTTP POST /api/v1/sync/gaps/resolve
	if err := mgr.ResolveHistoryGap(ctx, "branch-remote", gaps[0].GapID); err != nil {
		t.Fatalf("remote ResolveHistoryGap failed: %v", err)
	}
	if st := bEng.RuntimeStats(ctx); st.OpenHistoryGaps != 0 {
		t.Fatalf("expected remote branch OpenHistoryGaps=0 after resolve, got %d", st.OpenHistoryGaps)
	}
	ovAfter := mgr.Overview(ctx)
	if ovAfter.OpenHistoryGaps != 0 {
		t.Fatalf("expected federated Overview.OpenHistoryGaps=0 after resolve, got %d", ovAfter.OpenHistoryGaps)
	}
}
