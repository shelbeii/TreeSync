package engine

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/reconcile"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func TestRound6_ManualReviewBrownfieldBatchApplyAndSelfRefFKOrder(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "r6.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, `CREATE TABLE accounts (id INTEGER PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, `CREATE TABLE depts (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES depts(id), name TEXT)`); err != nil {
		t.Fatal(err)
	}
	// Pre-populate an unmanaged brownfield row (no _sync_row_meta!)
	if err := db.DirectUpsertRow(ctx, "accounts", "id", map[string]any{"id": 1, "name": "brownfield-local"}); err != nil {
		t.Fatal(err)
	}

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true},
		{ID: "br", Role: "branch", ParentID: "hq", Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules: []*rules.SyncRule{
			{ID: "r-acc", TableName: "accounts", PrimaryKey: "id", ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictManualReview, Enabled: true},
			{ID: "r-dept", TableName: "depts", PrimaryKey: "id", ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW, Enabled: true},
		},
	}
	eng, err := NewNodeEngine(ctx, "br", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// 1. Batch apply under MANUAL_REVIEW must queue brownfield row instead of silently overwriting
	resp, err := eng.ApplyBatch(ctx, "hq", []model.SyncEvent{
		{
			EventID:       "evt-brown-1",
			TableName:     "accounts",
			Op:            model.OpInsert,
			PKColumn:      "id",
			PKValue:       "1",
			OriginNodeID:  "hq",
			HLC:           hlc.Timestamp{PhysicalMS: time.Now().UnixMilli(), NodeID: "hq"},
			AfterData:     map[string]any{"id": 1, "name": "remote-overwrite"},
			ConfigVersion: 1,
		},
	})
	if err != nil {
		t.Fatalf("ApplyBatch: %v", err)
	}
	if resp.ConflictsQueued != 1 {
		t.Fatalf("expected brownfield row to queue 1 manual conflict, got resp=%+v", resp)
	}
	row, _ := db.GetRowByPK(ctx, "accounts", "id", "1")
	if row["name"] != "brownfield-local" {
		t.Fatalf("brownfield local row was overwritten: %+v", row)
	}

	// 2. Self-referencing FK parent(id=10) -> child(id=2) insert followed by child -> parent delete
	nowMS := time.Now().UnixMilli()
	insResp, err := eng.ApplyBatch(ctx, "hq", []model.SyncEvent{
		{
			EventID: "dept-p", TableName: "depts", Op: model.OpInsert, PKColumn: "id", PKValue: "10",
			OriginNodeID: "hq", HLC: hlc.Timestamp{PhysicalMS: nowMS, Logical: 1, NodeID: "hq"},
			AfterData: map[string]any{"id": 10, "parent_id": nil, "name": "root-dept"}, ConfigVersion: 1,
		},
		{
			EventID: "dept-c", TableName: "depts", Op: model.OpInsert, PKColumn: "id", PKValue: "2",
			OriginNodeID: "hq", HLC: hlc.Timestamp{PhysicalMS: nowMS, Logical: 2, NodeID: "hq"},
			AfterData: map[string]any{"id": 2, "parent_id": 10, "name": "sub-dept"}, ConfigVersion: 1,
		},
	})
	if err != nil || insResp.DLQCount != 0 || insResp.Applied != 2 {
		t.Fatalf("self-ref FK insert batch failed: resp=%+v err=%v", insResp, err)
	}
	delResp, err := eng.ApplyBatch(ctx, "hq", []model.SyncEvent{
		{
			EventID: "dept-del-c", TableName: "depts", Op: model.OpDelete, PKColumn: "id", PKValue: "2",
			OriginNodeID: "hq", HLC: hlc.Timestamp{PhysicalMS: nowMS + 10, Logical: 1, NodeID: "hq"}, ConfigVersion: 1,
		},
		{
			EventID: "dept-del-p", TableName: "depts", Op: model.OpDelete, PKColumn: "id", PKValue: "10",
			OriginNodeID: "hq", HLC: hlc.Timestamp{PhysicalMS: nowMS + 10, Logical: 2, NodeID: "hq"}, ConfigVersion: 1,
		},
	})
	if err != nil || delResp.DLQCount != 0 || delResp.Applied != 2 {
		t.Fatalf("self-ref FK delete batch failed: resp=%+v err=%v", delResp, err)
	}
}

func TestRound6_CASRepairHLCBumpAllowsSubsequentUnidirectionalSourceWrites(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "cas.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, `CREATE TABLE orders (id INTEGER PRIMARY KEY, status TEXT)`); err != nil {
		t.Fatal(err)
	}

	g, err := topology.NewGraphTopology(1,
		[]*topology.GraphNode{
			{ID: "src", Name: "Source", Priority: 100, Online: true},
			{ID: "dst", Name: "Target", Priority: 50, Online: true},
		},
		[]*topology.SyncEdge{
			{ID: "e-sd", SourceNodeID: "src", TargetNodeID: "dst", Enabled: true, Bidirectional: false},
		}, nil, nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{
		Version: 1,
		Mode:    "graph",
		Graph:   g,
		EdgeBindings: map[string]*rules.EdgeRuleBinding{
			"e-sd": {
				EdgeID: "e-sd",
				TableRules: []*rules.EdgeTableRule{
					{SourceTable: "orders", PrimaryKey: "id", ConflictStrategy: rules.ConflictSourceWins, Enabled: true},
				},
			},
		},
	}
	eng, err := NewNodeEngine(ctx, "dst", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// Seed receiver row with a future-skewed HLC (5 seconds ahead of source!)
	nowMS := time.Now().UnixMilli()
	targetSkewedHLC := hlc.Timestamp{PhysicalMS: nowMS + 5000, NodeID: "dst"}
	if err := db.DirectUpsertRow(ctx, "orders", "id", map[string]any{"id": 1, "status": "DRIFT"}); err != nil {
		t.Fatal(err)
	}
	if err := db.UpsertRowMeta(ctx, &conflict.RowMeta{
		TableName: "orders", PKValue: "1", LastHLC: targetSkewedHLC, LastOriginNode: "dst",
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Apply CAS REPAIR_UPSERT from source at source wall-clock (nowMS < targetSkewedHLC)
	driftHash := reconcile.HashProjectedRowV2(map[string]any{"id": int64(1), "status": "DRIFT"}, reconcile.ColumnTypeMap(ctx, db, "orders"))
	rep1, err := eng.ApplyBatchForEdge(ctx, "src", "e-sd", []model.SyncEvent{
		{
			EventID:             "rep-1",
			EdgeID:              "e-sd",
			TableName:           "orders",
			Op:                  model.OpRepairUpsert,
			PKColumn:            "id",
			PKValue:             "1",
			OriginNodeID:        "src",
			OriginPriority:      100,
			HLC:                 hlc.Timestamp{PhysicalMS: nowMS, NodeID: "src"},
			AfterData:           map[string]any{"id": 1, "status": "REPAIRED"},
			ExpectedTargetHash:  driftHash,
			ExpectedHashVersion: reconcile.HashVersion2,
			ConfigVersion:       1,
		},
	})
	if err != nil || rep1.Applied != 1 {
		t.Fatalf("expected CAS repair to apply, got resp=%+v err=%v", rep1, err)
	}

	// 2. Subsequent legitimate write from source at nowMS+100 (STILL < receiver's bumped HLC nowMS+5000!)
	// MUST NOT be silently dropped as same-origin stale under SOURCE_WINS!
	rep2, err := eng.ApplyBatchForEdge(ctx, "src", "e-sd", []model.SyncEvent{
		{
			EventID:        "upd-after-rep",
			EdgeID:         "e-sd",
			TableName:      "orders",
			Op:             model.OpUpdate,
			PKColumn:       "id",
			PKValue:        "1",
			OriginNodeID:   "src",
			OriginPriority: 100,
			HLC:            hlc.Timestamp{PhysicalMS: nowMS + 100, NodeID: "src"},
			BeforeData:     map[string]any{"id": 1, "status": "REPAIRED"},
			AfterData:      map[string]any{"id": 1, "status": "NEXT_WRITE"},
			ChangedCols:    []string{"status"},
			ConfigVersion:  1,
		},
	})
	if err != nil || rep2.KeptLocal != 0 {
		t.Fatalf("subsequent unidirectional source write was falsely dropped after CAS repair HLC bump: resp=%+v err=%v", rep2, err)
	}
	row, _ := db.GetRowByPK(ctx, "orders", "id", "1")
	if row["status"] != "NEXT_WRITE" {
		t.Fatalf("expected status=NEXT_WRITE, got %+v", row)
	}
}

func TestRound6_PullFloorCacheAndStaleFloorReset(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "pf.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	g, err := topology.NewGraphTopology(1,
		[]*topology.GraphNode{
			{ID: "a", Name: "A", Online: true},
			{ID: "b", Name: "B", Online: true},
		},
		[]*topology.SyncEdge{
			{ID: "e-ab", SourceNodeID: "a", TargetNodeID: "b", Enabled: true, DialDirection: topology.DialTargetToSource},
		}, nil, nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{
		Version: 1,
		Mode:    "graph",
		Graph:   g,
		EdgeBindings: map[string]*rules.EdgeRuleBinding{
			"e-ab": {EdgeID: "e-ab", TableRules: []*rules.EdgeTableRule{{SourceTable: "t1", PrimaryKey: "id", Enabled: true}}},
		},
	}
	eng, err := NewNodeEngine(ctx, "a", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// Seed a stale pull_floor=500 exceeding rebuilt outbox maxSeq=0
	ck := storage.EdgeCheckpointKey("e-ab")
	if err := eng.SetSyncCheckpoint(ctx, ck, "pull_floor", 500); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.readOutboxForEdge(ctx, "e-ab", "b", 0, 100); err != nil {
		t.Fatalf("readOutboxForEdge: %v", err)
	}
	// Stale pull_floor > bound must have been cleared back to 0 so GC never deletes unpulled rows!
	afterFloor, err := db.GetCheckpoint(ctx, ck, "pull_floor")
	if err != nil || afterFloor != 0 {
		t.Fatalf("expected stale pull_floor to be reset to 0, got %d (err=%v)", afterFloor, err)
	}
}

func TestRound6_MixedConflictBatchWithManualQueueAndPreserveOrder(t *testing.T) {
	ctx := context.Background()
	openNode := func(id string) (*storage.SQLiteAdapter, *NodeEngine) {
		db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), id+".db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		if err := db.InitSystemTables(ctx); err != nil {
			t.Fatal(err)
		}
		ddls := []string{
			`CREATE TABLE biz_work_orders (order_id TEXT PRIMARY KEY, station_id TEXT, status TEXT, notes TEXT)`,
			`CREATE TABLE biz_pricing_policy (policy_id TEXT PRIMARY KEY, org_id TEXT, unit_price REAL)`,
			`CREATE TABLE biz_device_telemetry (device_id TEXT PRIMARY KEY, station_id TEXT, metric_value REAL)`,
			`CREATE TABLE biz_station_notes (note_id TEXT PRIMARY KEY, station_id TEXT, content TEXT)`,
			`CREATE TABLE biz_finance_audit (audit_id TEXT PRIMARY KEY, station_id TEXT, amount REAL)`,
		}
		for _, d := range ddls {
			if err := db.ExecDDL(ctx, d); err != nil {
				t.Fatal(err)
			}
		}
		topo, err := topology.NewTopology(1, []*topology.Node{
			{ID: "group-hq", Role: "group", Online: true},
			{ID: "branch-east", Role: "branch", ParentID: "group-hq", Online: true},
			{ID: "station-e1", Role: "station", ParentID: "branch-east", Online: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		cfg := &model.ClusterConfig{
			Version:  1,
			Topology: topo,
			Rules: []*rules.SyncRule{
				{ID: "r-wo", TableName: "biz_work_orders", PrimaryKey: "order_id", ScopeType: rules.ScopeSubtreeRouted, OwnerColumn: "station_id", Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictFieldMerge, Enabled: true},
				{ID: "r-pr", TableName: "biz_pricing_policy", PrimaryKey: "policy_id", ScopeType: rules.ScopeSubtreeRouted, OwnerColumn: "org_id", CascadeToDescendants: true, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHigherLevelWins, Enabled: true},
				{ID: "r-dv", TableName: "biz_device_telemetry", PrimaryKey: "device_id", ScopeType: rules.ScopeSubtreeRouted, OwnerColumn: "station_id", Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictLowerLevelWins, Enabled: true},
				{ID: "r-nt", TableName: "biz_station_notes", PrimaryKey: "note_id", ScopeType: rules.ScopeSubtreeRouted, OwnerColumn: "station_id", Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW, Enabled: true},
				{ID: "r-fn", TableName: "biz_finance_audit", PrimaryKey: "audit_id", ScopeType: rules.ScopeSubtreeRouted, OwnerColumn: "station_id", Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictManualReview, Enabled: true},
			},
		}
		eng, err := NewNodeEngine(ctx, id, db, topology.CaptureTriggerOutbox, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = eng.Close() })
		return db, eng
	}

	dbGroup, engGroup := openNode("group-hq")
	dbBE, engBE := openNode("branch-east")
	dbSE1, engSE1 := openNode("station-e1")

	// Seed baseline rows on station-e1 and propagate to branch-east and group-hq
	seedSQL := []string{
		`INSERT INTO biz_work_orders VALUES ('WO-1', 'station-e1', 'OPEN', 'init')`,
		`INSERT INTO biz_pricing_policy VALUES ('POL-1', 'branch-east', 1.0)`,
		`INSERT INTO biz_device_telemetry VALUES ('DEV-1', 'station-e1', 45.0)`,
		`INSERT INTO biz_station_notes VALUES ('NOTE-1', 'station-e1', 'init')`,
		`INSERT INTO biz_finance_audit VALUES ('FIN-1', 'station-e1', 10000)`,
		`INSERT INTO biz_finance_audit VALUES ('FIN-DEL', 'station-e1', 20000)`,
	}
	for _, q := range seedSQL {
		if err := dbSE1.ExecDDL(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	syncLink := func(src, dst *NodeEngine, ck string) {
		seq, _ := dst.db.GetCheckpoint(ctx, ck, "pull")
		pr, err := src.readOutboxForPeer(ctx, dst.NodeID(), seq, 100)
		if err != nil {
			t.Fatalf("readOutboxForPeer %s->%s: %v", src.NodeID(), dst.NodeID(), err)
		}
		if pr == nil || len(pr.Events) == 0 {
			return
		}
		if _, err := dst.ApplyBatch(ctx, src.NodeID(), pr.Events); err != nil {
			t.Fatalf("ApplyBatch %s->%s: %v", src.NodeID(), dst.NodeID(), err)
		}
		_ = dst.SetSyncCheckpoint(ctx, ck, "pull", pr.Events[len(pr.Events)-1].SeqID)
	}
	if _, err := engSE1.CaptureLocalChanges(ctx, 100); err != nil {
		t.Fatal(err)
	}
	syncLink(engSE1, engBE, "station-e1")
	syncLink(engBE, engGroup, "branch-east")

	// Partition station-e1; concurrent edits on group-hq (including UPDATE + DELETE on biz_finance_audit -> sameTableMixed=true!)
	for _, q := range []string{
		`UPDATE biz_work_orders SET status = 'GROUP_MERGED' WHERE order_id = 'WO-1'`,
		`UPDATE biz_pricing_policy SET unit_price = 1.25 WHERE policy_id = 'POL-1'`,
		`UPDATE biz_device_telemetry SET metric_value = 50.0 WHERE device_id = 'DEV-1'`,
		`UPDATE biz_station_notes SET content = 'group-earlier-lww' WHERE note_id = 'NOTE-1'`,
		`UPDATE biz_finance_audit SET amount = 11000 WHERE audit_id = 'FIN-1'`,
		`DELETE FROM biz_finance_audit WHERE audit_id = 'FIN-DEL'`,
	} {
		if err := dbGroup.ExecDDL(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := engGroup.CaptureLocalChanges(ctx, 100); err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Millisecond)
	for _, q := range []string{
		`UPDATE biz_work_orders SET notes = 'STATION_MERGED' WHERE order_id = 'WO-1'`,
		`UPDATE biz_pricing_policy SET unit_price = 0.55 WHERE policy_id = 'POL-1'`,
		`UPDATE biz_device_telemetry SET metric_value = 88.8 WHERE device_id = 'DEV-1'`,
		`UPDATE biz_station_notes SET content = 'station-later-lww' WHERE note_id = 'NOTE-1'`,
		`UPDATE biz_finance_audit SET amount = 14500 WHERE audit_id = 'FIN-1'`,
		`UPDATE biz_finance_audit SET amount = 22000 WHERE audit_id = 'FIN-DEL'`,
	} {
		if err := dbSE1.ExecDDL(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := engSE1.CaptureLocalChanges(ctx, 100); err != nil {
		t.Fatal(err)
	}

	// Sync group -> branch-east -> station-e1 AND station-e1 -> branch-east -> group-hq
	syncLink(engGroup, engBE, "group-hq")
	syncLink(engBE, engSE1, "branch-east")
	syncLink(engSE1, engBE, "station-e1")
	syncLink(engBE, engGroup, "branch-east")

	for name, db := range map[string]*storage.SQLiteAdapter{"group": dbGroup, "branch": dbBE, "station": dbSE1} {
		wo, _ := db.GetRowByPK(ctx, "biz_work_orders", "order_id", "WO-1")
		pr, _ := db.GetRowByPK(ctx, "biz_pricing_policy", "policy_id", "POL-1")
		dv, _ := db.GetRowByPK(ctx, "biz_device_telemetry", "device_id", "DEV-1")
		nt, _ := db.GetRowByPK(ctx, "biz_station_notes", "note_id", "NOTE-1")
		if wo["status"] != "GROUP_MERGED" || wo["notes"] != "STATION_MERGED" {
			t.Fatalf("%s FIELD_MERGE mismatch: %+v", name, wo)
		}
		if pr["unit_price"] != float64(1.25) {
			t.Fatalf("%s HIGHER_LEVEL_WINS mismatch: %+v", name, pr)
		}
		if dv["metric_value"] != float64(88.8) {
			t.Fatalf("%s LOWER_LEVEL_WINS mismatch: %+v", name, dv)
		}
		if nt["content"] != "station-later-lww" {
			t.Fatalf("%s HLC_LWW mismatch: %+v", name, nt)
		}
	}
	// FIN-DEL must be preserved at 22000 on station-e1 while queued for MANUAL_REVIEW
	finDel, _ := dbSE1.GetRowByPK(ctx, "biz_finance_audit", "audit_id", "FIN-DEL")
	if finDel == nil || finDel["amount"] != float64(22000) {
		t.Fatalf("expected FIN-DEL preserved at 22000 on station-e1, got %+v", finDel)
	}
	conflicts, err := dbSE1.ListConflicts(ctx, "PENDING", 10)
	if err != nil || len(conflicts) != 2 {
		t.Fatalf("expected 2 PENDING manual conflicts on station-e1, got %d (err=%v)", len(conflicts), err)
	}
}
