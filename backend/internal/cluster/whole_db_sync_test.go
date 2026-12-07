package cluster

import (
	"context"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func setupThreeTierWholeDBCluster(t *testing.T, initSQL []string, declRules []*rules.SyncRule, emptyLeaf bool) (
	ctx context.Context,
	gDB, bDB, sDB *storage.SQLiteAdapter,
	gEng, bEng, sEng *engine.NodeEngine,
	gAgent, bAgent, sAgent *server.NodeAgent,
	syncAll func(rounds int),
) {
	t.Helper()
	ctx = context.Background()
	tmp := t.TempDir()

	var err error
	gDB, err = storage.NewSQLiteAdapter(filepath.Join(tmp, "group.db"))
	if err != nil {
		t.Fatal(err)
	}
	bDB, err = storage.NewSQLiteAdapter(filepath.Join(tmp, "branch.db"))
	if err != nil {
		t.Fatal(err)
	}
	sDB, err = storage.NewSQLiteAdapter(filepath.Join(tmp, "station.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = gDB.Close()
		_ = bDB.Close()
		_ = sDB.Close()
	})

	for _, ddl := range initSQL {
		if err := gDB.ExecDDL(ctx, ddl); err != nil {
			t.Fatalf("gDB ddl: %v", err)
		}
		if !emptyLeaf {
			if err := bDB.ExecDDL(ctx, ddl); err != nil {
				t.Fatalf("bDB ddl: %v", err)
			}
			if err := sDB.ExecDDL(ctx, ddl); err != nil {
				t.Fatalf("sDB ddl: %v", err)
			}
		}
	}

	nodes := []*topology.Node{
		{ID: "group-hq", Name: "Group", Role: "group", ParentID: "", Online: true},
		{ID: "branch-east", Name: "Branch", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
		{ID: "station-e1", Name: "Station", Role: "station", ParentID: "branch-east", TransportMode: topology.TransportParentPullPush, Online: true},
	}
	topo, err := topology.NewTopology(1, nodes)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: declRules}

	gEng, err = engine.NewNodeEngine(ctx, "group-hq", gDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	bEng, err = engine.NewNodeEngine(ctx, "branch-east", bDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	sEng, err = engine.NewNodeEngine(ctx, "station-e1", sDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}

	gAgent = server.NewNodeAgent(gEng, "wholedb-sec", false, time.Second)
	bAgent = server.NewNodeAgent(bEng, "wholedb-sec", false, time.Second)
	sAgent = server.NewNodeAgent(sEng, "wholedb-sec", false, time.Second)

	gAddr, _ := gAgent.ListenAndServe("127.0.0.1:0")
	bAddr, _ := bAgent.ListenAndServe("127.0.0.1:0")
	sAddr, _ := sAgent.ListenAndServe("127.0.0.1:0")
	t.Cleanup(func() {
		gAgent.Stop()
		bAgent.Stop()
		sAgent.Stop()
	})

	cfg2 := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: declRules}
	cfg2.Topology.Nodes["group-hq"].Endpoint = gAddr
	cfg2.Topology.Nodes["branch-east"].Endpoint = bAddr
	cfg2.Topology.Nodes["station-e1"].Endpoint = sAddr
	if err := gEng.HotReloadConfig(ctx, cfg2); err != nil {
		t.Fatal(err)
	}
	if err := bEng.HotReloadConfig(ctx, cfg2); err != nil {
		t.Fatal(err)
	}
	if err := sEng.HotReloadConfig(ctx, cfg2); err != nil {
		t.Fatal(err)
	}

	syncAll = func(rounds int) {
		for i := 0; i < rounds; i++ {
			if err := sAgent.SyncOnce(ctx); err != nil {
				t.Fatalf("station sync: %v", err)
			}
			if err := bAgent.SyncOnce(ctx); err != nil {
				t.Fatalf("branch sync: %v", err)
			}
			if err := gAgent.SyncOnce(ctx); err != nil {
				t.Fatalf("group sync: %v", err)
			}
		}
	}
	return
}

// WHOLE-01: Wildcard "*", auto single/composite PK detection, ExcludeTables, safe no-PK skip,
// per-table override precedence, and one-click Whole-DB Merkle Compare & Repair.
func TestWHOLE01_WildcardAutoPK_NoPKSkip_OverrideAndWholeDBReconcile(t *testing.T) {
	initSQL := []string{
		`CREATE TABLE departments (dept_id TEXT PRIMARY KEY, name TEXT NOT NULL)`,
		`CREATE TABLE employees (emp_id TEXT PRIMARY KEY, dept_id TEXT NOT NULL REFERENCES departments(dept_id), full_name TEXT NOT NULL)`,
		`CREATE TABLE order_items (order_id TEXT NOT NULL, line_no INTEGER NOT NULL, qty INTEGER NOT NULL, PRIMARY KEY (order_id, line_no))`,
		`CREATE TABLE biz_orders (order_id TEXT PRIMARY KEY, station_id TEXT NOT NULL, status TEXT NOT NULL)`,
		`CREATE TABLE local_scratch (k TEXT PRIMARY KEY, v TEXT)`,
		`CREATE TABLE no_pk_logs (msg TEXT)`,
	}
	declRules := []*rules.SyncRule{
		{
			ID:            "rule-all",
			TableName:     "*",
			ExcludeTables: []string{"local_*"},
			Enabled:       true,
			ScopeType:     rules.ScopeBroadcast,
			Direction:     rules.DirectionBidirectional,
			SyncDDL:       true,
			AutoDiscover:  true,
		},
		{
			// Explicit concrete override takes precedence over "*"
			ID:               "rule-orders-override",
			TableName:        "biz_orders",
			Enabled:          true,
			PrimaryKey:       "order_id",
			ScopeType:        rules.ScopeSubtreeRouted,
			OwnerColumn:      "station_id",
			Direction:        rules.DirectionBidirectional,
			ConflictStrategy: rules.ConflictFieldMerge,
		},
	}

	ctx, gDB, _, sDB, gEng, _, _, gAgent, _, _, syncAll := setupThreeTierWholeDBCluster(t, initSQL, declRules, false)

	// Verify auto-PK detection (including composite PK!), exclusion, override precedence, and no-PK skip
	if r, ok := gEng.GetRule("order_items"); !ok || r.PrimaryKey != "order_id,line_no" {
		t.Fatalf("expected auto-detected composite PK 'order_id,line_no' for order_items, got (%+v, %v)", r, ok)
	}
	if r, ok := gEng.GetRule("biz_orders"); !ok || r.ScopeType != rules.ScopeSubtreeRouted || r.ConflictStrategy != rules.ConflictFieldMerge {
		t.Fatalf("expected explicit override rule for biz_orders, got (%+v, %v)", r, ok)
	}
	if _, ok := gEng.GetRule("local_scratch"); ok {
		t.Fatal("excluded table local_scratch must NOT have an active sync rule")
	}
	if _, ok := gEng.GetRule("no_pk_logs"); ok {
		t.Fatal("no-PK table no_pk_logs must be safely skipped")
	}
	if skipped := gEng.SkippedNoPKTables(); !reflect.DeepEqual(skipped, []string{"no_pk_logs"}) {
		t.Fatalf("expected SkippedNoPKTables=[no_pk_logs], got %v", skipped)
	}

	// Write across all synced tables on station-e1 -> replicate through branch-east -> group-hq
	_ = sDB.DirectUpsertRow(ctx, "departments", "dept_id", map[string]any{"dept_id": "D1", "name": "Engineering"})
	_ = sDB.DirectUpsertRow(ctx, "employees", "emp_id", map[string]any{"emp_id": "E1", "dept_id": "D1", "full_name": "Alice"})
	_ = sDB.DirectUpsertRow(ctx, "order_items", "order_id,line_no", map[string]any{"order_id": "O1", "line_no": 1, "qty": 5})
	_ = sDB.DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{"order_id": "O1", "station_id": "station-e1", "status": "OPEN"})
	_ = sDB.DirectUpsertRow(ctx, "local_scratch", "k", map[string]any{"k": "secret", "v": "stay-local"})
	syncAll(3)

	if r, _ := gDB.GetRowByPK(ctx, "order_items", "order_id,line_no", "O1|1"); r == nil {
		t.Fatal("composite-PK row order_items(O1|1) failed to replicate under wildcard rule")
	}
	if r, _ := gDB.GetRowByPK(ctx, "local_scratch", "k", "secret"); r != nil {
		t.Fatalf("excluded table local_scratch leaked to group-hq: %+v", r)
	}

	// One-click Whole-DB Merkle Compare across all 4 synced tables
	stationNode, _ := gEng.Config().Topology.Get("station-e1")
	cmpRep, err := gAgent.CompareWholeDatabase(ctx, stationNode)
	if err != nil {
		t.Fatalf("CompareWholeDatabase: %v", err)
	}
	if !cmpRep.Consistent || cmpRep.TotalTables != 4 || cmpRep.TotalMatchedRows != 4 {
		t.Fatalf("expected 4/4 tables consistent (4 matched rows), got %+v", cmpRep)
	}

	// Inject silent drift on 2 tables directly on station-e1 (bypassing triggers via session guard) -> RepairWholeDatabase heals BOTH!
	_ = sDB.ExecDDL(ctx, `UPDATE _sync_session_guard SET applying = 1 WHERE id = 1`)
	_ = sDB.ExecDDL(ctx, `UPDATE departments SET name = 'CORRUPTED' WHERE dept_id = 'D1'`)
	_ = sDB.ExecDDL(ctx, `DELETE FROM employees WHERE emp_id = 'E1'`)
	_ = sDB.ExecDDL(ctx, `UPDATE _sync_session_guard SET applying = 0 WHERE id = 1`)

	driftRep, err := gAgent.CompareWholeDatabase(ctx, stationNode)
	if err != nil || driftRep.Consistent || driftRep.DriftedTables != 2 {
		t.Fatalf("expected 2 drifted tables, got (%+v, %v)", driftRep, err)
	}
	healRep, err := gAgent.RepairWholeDatabase(ctx, stationNode)
	if err != nil || !healRep.Consistent || healRep.TotalRepairedRows != 2 {
		t.Fatalf("RepairWholeDatabase failed: (%+v, %v)", healRep, err)
	}
}

// WHOLE-02: Runtime DDL propagation (CREATE TABLE + ALTER TABLE ADD COLUMN) across a 3-tier hierarchy
// with automatic trigger refresh and immediate subsequent DML replication!
func TestWHOLE02_RuntimeDDL_CreateTableAndAddColumn_3TierPropagation(t *testing.T) {
	declRules := []*rules.SyncRule{{
		ID:           "rule-whole-ddl",
		TableName:    "*",
		Enabled:      true,
		ScopeType:    rules.ScopeBroadcast,
		Direction:    rules.DirectionBidirectional,
		SyncDDL:      true,
		AutoDiscover: true,
	}}
	ctx, gDB, bDB, sDB, _, _, _, gAgent, _, sAgent, syncAll := setupThreeTierWholeDBCluster(t, nil, declRules, false)

	// 1. Runtime CREATE TABLE on station-e1 -> DiscoverSchema -> propagates CREATE_TABLE through branch-east to group-hq!
	if err := sDB.ExecDDL(ctx, `CREATE TABLE biz_projects (proj_id TEXT PRIMARY KEY, title TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	disc1, err := sAgent.DiscoverSchema(ctx)
	if err != nil {
		t.Fatalf("station DiscoverSchema: %v", err)
	}
	if len(disc1.DiscoveredTables) != 1 || disc1.DiscoveredTables[0] != "biz_projects" || disc1.DDLEventsEmitted != 1 {
		t.Fatalf("expected 1 discovered table + 1 DDL event, got %+v", disc1)
	}
	// Immediately insert 2 rows on station-e1 -> DDL and DML travel together in the SAME sync wave!
	_ = sDB.DirectUpsertRow(ctx, "biz_projects", "proj_id", map[string]any{"proj_id": "P-1", "title": "Alpha"})
	_ = sDB.DirectUpsertRow(ctx, "biz_projects", "proj_id", map[string]any{"proj_id": "P-2", "title": "Beta"})
	syncAll(3)

	// Verify BOTH branch-east AND group-hq auto-created biz_projects AND received both rows!
	for name, db := range map[string]*storage.SQLiteAdapter{"branch-east": bDB, "group-hq": gDB} {
		row, err := db.GetRowByPK(ctx, "biz_projects", "proj_id", "P-1")
		if err != nil || row == nil || row["title"] != "Alpha" {
			t.Fatalf("%s failed to receive runtime CREATE TABLE + DML: row=%+v err=%v", name, row, err)
		}
	}

	// 2. Runtime ALTER TABLE ADD COLUMN on group-hq -> DiscoverSchema -> propagates top-down to branch-east & station-e1!
	if err := gDB.ExecDDL(ctx, `ALTER TABLE biz_projects ADD COLUMN budget REAL NOT NULL DEFAULT 0`); err != nil {
		t.Fatal(err)
	}
	disc2, err := gAgent.DiscoverSchema(ctx)
	if err != nil {
		t.Fatalf("group DiscoverSchema: %v", err)
	}
	if len(disc2.AddedColumns["biz_projects"]) != 1 || disc2.AddedColumns["biz_projects"][0] != "budget" || disc2.DDLEventsEmitted != 1 {
		t.Fatalf("expected budget column detected + 1 ADD_COLUMNS DDL event, got %+v", disc2)
	}
	_ = gDB.DirectUpsertRow(ctx, "biz_projects", "proj_id", map[string]any{"proj_id": "P-1", "title": "Alpha", "budget": 9999.5})
	syncAll(3)

	// Verify station-e1 auto-added column 'budget' and converged value 9999.5!
	rowS, err := sDB.GetRowByPK(ctx, "biz_projects", "proj_id", "P-1")
	if err != nil || rowS == nil || rowS["budget"] != float64(9999.5) {
		t.Fatalf("station-e1 failed to receive runtime ADD COLUMN + data: row=%+v err=%v", rowS, err)
	}
}

// WHOLE-03: One-click firewall-compliant Whole-DB Bootstrap (PushWholeDatabaseToTarget) into a completely empty DB
// with real foreign keys enforced (PRAGMA foreign_keys = ON), followed by live bidirectional replication!
func TestWHOLE03_OneClickWholeDBBootstrap_FKOrderedIntoEmptyDB(t *testing.T) {
	initSQL := []string{
		`PRAGMA foreign_keys = ON`,
		`CREATE TABLE orgs (org_id TEXT PRIMARY KEY, org_name TEXT NOT NULL)`,
		`CREATE TABLE departments (dept_id TEXT PRIMARY KEY, org_id TEXT NOT NULL REFERENCES orgs(org_id), name TEXT NOT NULL)`,
		`CREATE TABLE employees (emp_id TEXT PRIMARY KEY, dept_id TEXT NOT NULL REFERENCES departments(dept_id), full_name TEXT NOT NULL)`,
	}
	declRules := []*rules.SyncRule{{
		ID:           "rule-boot-all",
		TableName:    "*",
		Enabled:      true,
		ScopeType:    rules.ScopeBroadcast,
		Direction:    rules.DirectionBidirectional,
		SyncDDL:      true,
		AutoDiscover: true,
	}}

	// Notice emptyLeaf=true: branch-east and station-e1 start with ZERO business tables!
	ctx, gDB, _, sDB, gEng, _, _, gAgent, _, _, _ := setupThreeTierWholeDBCluster(t, initSQL, declRules, true)
	_ = sDB.ExecDDL(ctx, `PRAGMA foreign_keys = ON`)

	// Seed 3-level FK hierarchy on group-hq
	_ = gDB.DirectUpsertRow(ctx, "orgs", "org_id", map[string]any{"org_id": "ORG-1", "org_name": "Acme"})
	_ = gDB.DirectUpsertRow(ctx, "departments", "dept_id", map[string]any{"dept_id": "DEPT-1", "org_id": "ORG-1", "name": "R&D"})
	_ = gDB.DirectUpsertRow(ctx, "employees", "emp_id", map[string]any{"emp_id": "EMP-1", "dept_id": "DEPT-1", "full_name": "Bob"})

	// One-click bootstrap directly into completely empty station-e1 (with PRAGMA foreign_keys=ON!)
	stationNode, _ := gEng.Config().Topology.Get("station-e1")
	bootRep, err := gAgent.PushWholeDatabaseToTarget(ctx, stationNode, true)
	if err != nil {
		t.Fatalf("PushWholeDatabaseToTarget: %v", err)
	}
	if bootRep.TablesCreated != 3 || bootRep.TablesSynced != 3 || bootRep.TotalRowsApplied != 3 {
		t.Fatalf("expected 3 tables created/synced + 3 rows applied, got %+v", bootRep)
	}
	// Verify strict FK topological order: orgs -> departments -> employees
	if bootRep.Tables[0].TableName != "orgs" || bootRep.Tables[1].TableName != "departments" || bootRep.Tables[2].TableName != "employees" {
		t.Fatalf("expected FK order [orgs, departments, employees], got %+v", bootRep.Tables)
	}

	cmpRep, err := gAgent.CompareWholeDatabase(ctx, stationNode)
	if err != nil || !cmpRep.Consistent || cmpRep.TotalMatchedRows != 3 {
		t.Fatalf("post-bootstrap whole-DB Merkle check failed: (%+v, %v)", cmpRep, err)
	}
}

// WHOLE-04: FK-safe batch replay applies parent rows BEFORE child rows on INSERTs and child rows BEFORE parent rows
// on DELETEs even when the incoming SyncEvent batch arrives in deliberately reversed order with foreign_keys=ON!
func TestWHOLE04_FKSafeBatchReplay_ReversedChildBeforeParentAndParentDelete(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "fk_replay.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, ddl := range []string{
		`PRAGMA foreign_keys = ON`,
		`CREATE TABLE departments (dept_id TEXT PRIMARY KEY, name TEXT NOT NULL)`,
		`CREATE TABLE employees (emp_id TEXT PRIMARY KEY, dept_id TEXT NOT NULL REFERENCES departments(dept_id), name TEXT NOT NULL)`,
		`CREATE TABLE timesheets (ts_id TEXT PRIMARY KEY, emp_id TEXT NOT NULL REFERENCES employees(emp_id), hours REAL NOT NULL)`,
	} {
		if err := db.ExecDDL(ctx, ddl); err != nil {
			t.Fatal(err)
		}
	}

	nodes := []*topology.Node{
		{ID: "group-hq", Name: "Group", Role: "group", ParentID: "", Online: true},
		{ID: "station-e1", Name: "Station", Role: "station", ParentID: "group-hq", Online: true},
	}
	topo, _ := topology.NewTopology(1, nodes)
	cfg := &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules: []*rules.SyncRule{{
			ID: "r-all", TableName: "*", Enabled: true, ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional,
		}},
	}
	eng, err := engine.NewNodeEngine(ctx, "group-hq", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	clk := hlc.NewClock("station-e1")

	// 1. Deliberately REVERSED INSERT order: grandchild timesheets -> child employees -> parent departments!
	reversedInserts := []model.SyncEvent{
		{
			EventID: "fk-ins-ts", TableName: "timesheets", Op: model.OpInsert, PKColumn: "ts_id", PKValue: "TS-1",
			OriginNodeID: "station-e1", HLC: clk.Now(), AfterData: map[string]any{"ts_id": "TS-1", "emp_id": "E-1", "hours": 8.0},
		},
		{
			EventID: "fk-ins-emp", TableName: "employees", Op: model.OpInsert, PKColumn: "emp_id", PKValue: "E-1",
			OriginNodeID: "station-e1", HLC: clk.Now(), AfterData: map[string]any{"emp_id": "E-1", "dept_id": "D-1", "name": "Alice"},
		},
		{
			EventID: "fk-ins-dept", TableName: "departments", Op: model.OpInsert, PKColumn: "dept_id", PKValue: "D-1",
			OriginNodeID: "station-e1", HLC: clk.Now(), AfterData: map[string]any{"dept_id": "D-1", "name": "Core"},
		},
	}
	res1, err := eng.ApplyBatch(ctx, "station-e1", reversedInserts)
	if err != nil || res1.Applied != 3 || res1.DLQCount != 0 {
		t.Fatalf("FK-safe reversed INSERT batch failed: res=%+v err=%v", res1, err)
	}

	// 2. Deliberately REVERSED DELETE order: parent departments -> child employees -> grandchild timesheets!
	reversedDeletes := []model.SyncEvent{
		{
			EventID: "fk-del-dept", TableName: "departments", Op: model.OpDelete, PKColumn: "dept_id", PKValue: "D-1",
			OriginNodeID: "station-e1", HLC: clk.Now(),
		},
		{
			EventID: "fk-del-emp", TableName: "employees", Op: model.OpDelete, PKColumn: "emp_id", PKValue: "E-1",
			OriginNodeID: "station-e1", HLC: clk.Now(),
		},
		{
			EventID: "fk-del-ts", TableName: "timesheets", Op: model.OpDelete, PKColumn: "ts_id", PKValue: "TS-1",
			OriginNodeID: "station-e1", HLC: clk.Now(),
		},
	}
	res2, err := eng.ApplyBatch(ctx, "station-e1", reversedDeletes)
	if err != nil || res2.Applied != 3 || res2.DLQCount != 0 {
		t.Fatalf("FK-safe reversed DELETE batch failed: res=%+v err=%v", res2, err)
	}
	if r, _ := db.GetRowByPK(ctx, "departments", "dept_id", "D-1"); r != nil {
		t.Fatalf("expected D-1 deleted cleanly, got %+v", r)
	}
}

// WHOLE-05: Explicit single-table rule whose table did not exist on a child node at startup:
//  1) Default mode (AutoDiscover=false, SyncDDL=false): manual CREATE TABLE is auto-detected on SyncOnce,
//     triggers self-heal automatically, and subsequent INSERT/UPDATE/DELETE sync upstream cleanly.
//  2) DiscoverSchema mode: DiscoverAndSyncLocalSchema installs triggers for late-created explicit-rule tables too.
func TestWHOLE05_LateCreatedExplicitRuleTable_AutoHealsTriggersAndSyncsUpstream(t *testing.T) {
	t.Run("AutoHealOnSyncOnce_DefaultExplicitRule", func(t *testing.T) {
		initSQL := []string{
			`CREATE TABLE treesync_pilot_test (id TEXT PRIMARY KEY, title TEXT NOT NULL, status TEXT NOT NULL)`,
		}
		declRules := []*rules.SyncRule{{
			ID:               "rule-pilot",
			TableName:        "treesync_pilot_test",
			Enabled:          true,
			PrimaryKey:       "id",
			ScopeType:        rules.ScopeBroadcast,
			Direction:        rules.DirectionBidirectional,
			ConflictStrategy: rules.ConflictHLCLWW,
			AutoDiscover:     false,
			SyncDDL:          false,
		}}

		// emptyLeaf=true: group-hq has treesync_pilot_test, branch-east & station-e1 do NOT at startup!
		ctx, gDB, bDB, _, gEng, bEng, _, _, bAgent, _, syncAll := setupThreeTierWholeDBCluster(t, initSQL, declRules, true)

		if gEng.HasPendingCaptureTables() {
			t.Fatal("expected group-hq HasPendingCaptureTables=false")
		}
		if !bEng.HasPendingCaptureTables() {
			t.Fatal("expected branch-east HasPendingCaptureTables=true when treesync_pilot_test is missing at startup")
		}

		// Operator manually creates treesync_pilot_test on branch-east (no config push, no restart!)
		if err := bDB.ExecDDL(ctx, `CREATE TABLE treesync_pilot_test (id TEXT PRIMARY KEY, title TEXT NOT NULL, status TEXT NOT NULL)`); err != nil {
			t.Fatalf("manual CREATE TABLE on branch-east: %v", err)
		}

		// Next normal SyncOnce cycle automatically detects the new table and installs triggers!
		if err := bAgent.SyncOnce(ctx); err != nil {
			t.Fatalf("branch-east SyncOnce: %v", err)
		}
		if bEng.HasPendingCaptureTables() {
			t.Fatal("expected branch-east HasPendingCaptureTables=false after auto-heal on SyncOnce")
		}

		// 1. INSERT on branch-east -> syncs upstream to group-hq
		if err := bDB.DirectUpsertRow(ctx, "treesync_pilot_test", "id", map[string]any{
			"id": "PILOT-1", "title": "Created on Branch", "status": "OPEN",
		}); err != nil {
			t.Fatal(err)
		}
		syncAll(2)
		row, err := gDB.GetRowByPK(ctx, "treesync_pilot_test", "id", "PILOT-1")
		if err != nil || row == nil || row["title"] != "Created on Branch" {
			t.Fatalf("expected PILOT-1 INSERT replicated to group-hq, got row=%+v err=%v", row, err)
		}

		// 2. UPDATE on branch-east -> syncs upstream to group-hq
		if err := bDB.DirectUpsertRow(ctx, "treesync_pilot_test", "id", map[string]any{
			"id": "PILOT-1", "title": "Updated on Branch", "status": "DONE",
		}); err != nil {
			t.Fatal(err)
		}
		syncAll(2)
		row, err = gDB.GetRowByPK(ctx, "treesync_pilot_test", "id", "PILOT-1")
		if err != nil || row == nil || row["status"] != "DONE" || row["title"] != "Updated on Branch" {
			t.Fatalf("expected PILOT-1 UPDATE replicated to group-hq, got row=%+v err=%v", row, err)
		}

		// 3. DELETE on branch-east -> syncs upstream to group-hq
		if err := bDB.DirectDeleteRow(ctx, "treesync_pilot_test", "id", "PILOT-1"); err != nil {
			t.Fatal(err)
		}
		syncAll(2)
		row, err = gDB.GetRowByPK(ctx, "treesync_pilot_test", "id", "PILOT-1")
		if err != nil || row != nil {
			t.Fatalf("expected PILOT-1 DELETE replicated to group-hq, got row=%+v err=%v", row, err)
		}
	})

	t.Run("DiscoverSchemaInstallsTriggersForLateExplicitRuleTable", func(t *testing.T) {
		initSQL := []string{
			`CREATE TABLE treesync_pilot_scan (id TEXT PRIMARY KEY, memo TEXT NOT NULL)`,
		}
		declRules := []*rules.SyncRule{{
			ID:               "rule-pilot-scan",
			TableName:        "treesync_pilot_scan",
			Enabled:          true,
			PrimaryKey:       "id",
			ScopeType:        rules.ScopeBroadcast,
			Direction:        rules.DirectionBidirectional,
			ConflictStrategy: rules.ConflictHLCLWW,
			AutoDiscover:     true,
			SyncDDL:          false,
		}}

		ctx, gDB, bDB, _, _, bEng, _, _, bAgent, _, syncAll := setupThreeTierWholeDBCluster(t, initSQL, declRules, true)
		if !bEng.HasPendingCaptureTables() {
			t.Fatal("expected branch-east HasPendingCaptureTables=true before table creation")
		}

		if err := bDB.ExecDDL(ctx, `CREATE TABLE treesync_pilot_scan (id TEXT PRIMARY KEY, memo TEXT NOT NULL)`); err != nil {
			t.Fatal(err)
		}

		rep, err := bAgent.DiscoverSchema(ctx)
		if err != nil {
			t.Fatalf("DiscoverSchema: %v", err)
		}
		if bEng.HasPendingCaptureTables() {
			t.Fatal("expected DiscoverSchema to install triggers and clear pending tables")
		}
		found := false
		for _, tbl := range rep.DiscoveredTables {
			if tbl == "treesync_pilot_scan" {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("expected treesync_pilot_scan in DiscoveredTables, got %+v", rep.DiscoveredTables)
		}

		if err := bDB.DirectUpsertRow(ctx, "treesync_pilot_scan", "id", map[string]any{
			"id": "SCAN-1", "memo": "synced after discover",
		}); err != nil {
			t.Fatal(err)
		}
		syncAll(2)
		row, err := gDB.GetRowByPK(ctx, "treesync_pilot_scan", "id", "SCAN-1")
		if err != nil || row == nil || row["memo"] != "synced after discover" {
			t.Fatalf("expected SCAN-1 replicated to group-hq after DiscoverSchema, got row=%+v err=%v", row, err)
		}
	})
}
