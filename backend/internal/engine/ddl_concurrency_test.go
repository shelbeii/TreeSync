package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

type racingDDLAdapter struct {
	*storage.SQLiteAdapter
	mu              sync.Mutex
	failColumnOnce  string
	simulatedErrStr string
	injected        bool
}

func (a *racingDDLAdapter) ExecDDL(ctx context.Context, ddl string) error {
	a.mu.Lock()
	target := a.failColumnOnce
	already := a.injected
	errStr := a.simulatedErrStr
	if target != "" && !already && strings.Contains(strings.ToLower(ddl), strings.ToLower(target)) {
		a.injected = true
		a.mu.Unlock()
		// Simulate an external concurrent migration adding the column just before our ALTER ran,
		// so the column genuinely exists on disk while ExecDDL returns MySQL Error 1060.
		if err := a.SQLiteAdapter.ExecDDL(ctx, ddl); err != nil {
			return err
		}
		return fmt.Errorf("%s", errStr)
	}
	a.mu.Unlock()
	return a.SQLiteAdapter.ExecDDL(ctx, ddl)
}

func TestDDLApplyConcurrentAddColumnsNoDuplicateDLQ(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "ddl_race.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.ExecDDL(ctx, `CREATE TABLE wt_plan_confirm_msg (msg_id TEXT PRIMARY KEY, title TEXT)`); err != nil {
		t.Fatal(err)
	}

	cfg := setupTestTwoNodeConfig(t, []*rules.SyncRule{
		{
			ID:           "r-confirm-msg",
			TableName:    "wt_plan_confirm_msg",
			PrimaryKey:   "msg_id",
			ScopeType:    rules.ScopeSubtreeRouted,
			OwnerMode:    rules.OwnerModeAutoOrigin,
			Direction:    rules.DirectionBidirectional,
			SyncDDL:      true,
			AutoDiscover: true,
			Enabled:      true,
		},
	})
	eng, err := NewNodeEngine(ctx, "branch-a", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	addedCols := []storage.ColumnSchema{
		{Name: "trigger_id", LogicalType: storage.LogicalString, RawType: "varchar(64)", MaxLen: 64, Nullable: true},
		{Name: "plan_category", LogicalType: storage.LogicalInt, RawType: "int", DefaultVal: "1", Nullable: false},
		{Name: "trigger_value", LogicalType: storage.LogicalDecimal, RawType: "decimal(18,4)", Precision: 18, Scale: 4, Nullable: true},
		{Name: "trigger_unit", LogicalType: storage.LogicalString, RawType: "varchar(32)", MaxLen: 32, Nullable: true},
		{Name: "threshold_down", LogicalType: storage.LogicalDecimal, RawType: "decimal(18,4)", Precision: 18, Scale: 4, Nullable: true},
		{Name: "threshold_up", LogicalType: storage.LogicalDecimal, RawType: "decimal(18,4)", Precision: 18, Scale: 4, Nullable: true},
	}
	ddlEvt := model.SyncEvent{
		EventID:      "ddl-station-zz-concurrent-1",
		TableName:    "wt_plan_confirm_msg",
		Op:           model.OpDDL,
		PKColumn:     "msg_id",
		PKValue:      "ADD_COLUMNS:wt_plan_confirm_msg",
		OriginNodeID: "group-hq",
		ReceivedFrom: "group-hq",
		Hops:         []string{"group-hq"},
		HLC:          eng.Clock().Now(),
		AfterData: map[string]any{
			"ddl_action":    ddlActionAddColumns,
			"added_columns": toGenericSlice(addedCols),
		},
	}

	// Simulate simultaneous Push/Tunnel + Pull delivering the exact same ADD_COLUMNS event
	// while background DiscoverAndSyncLocalSchema also ticks concurrently.
	start := make(chan struct{})
	const workers = 4
	resps := make([]*model.PushResponse, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			resps[idx], errs[idx] = eng.ApplyBatch(ctx, "group-hq", []model.SyncEvent{ddlEvt})
		}(i)
	}
	wg.Add(1)
	var discRep model.SchemaDiscoveryReport
	var discErr error
	go func() {
		defer wg.Done()
		<-start
		discRep, discErr = eng.DiscoverAndSyncLocalSchema(ctx)
	}()

	close(start)
	wg.Wait()

	if discErr != nil {
		t.Fatalf("DiscoverAndSyncLocalSchema failed: %v", discErr)
	}
	if discRep.DDLEventsEmitted != 0 {
		t.Fatalf("expected 0 spurious DDL emissions during concurrent remote DDL apply, got %d (%+v)", discRep.DDLEventsEmitted, discRep.AddedColumns)
	}

	totalApplied := 0
	totalSkipped := 0
	totalDLQ := 0
	for i := 0; i < workers; i++ {
		if errs[i] != nil {
			t.Fatalf("worker %d ApplyBatch failed: %v", i, errs[i])
		}
		totalApplied += resps[i].Applied
		totalSkipped += resps[i].SkippedIdemp
		totalDLQ += resps[i].DLQCount
	}
	if totalDLQ != 0 {
		t.Fatalf("expected 0 DLQ events under concurrent DDL delivery, got %d", totalDLQ)
	}
	if totalApplied != 1 || totalSkipped != workers-1 {
		t.Fatalf("expected exactly 1 applied and %d idempotent skips, got applied=%d skipped=%d", workers-1, totalApplied, totalSkipped)
	}

	dlqs, err := db.ListDLQ(ctx, "PENDING", 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(dlqs) != 0 {
		t.Fatalf("expected 0 pending DLQ rows, got %+v", dlqs)
	}

	cols, err := db.GetTableColumns(ctx, "wt_plan_confirm_msg")
	if err != nil {
		t.Fatal(err)
	}
	if len(cols) != 8 {
		t.Fatalf("expected all 8 columns (2 base + 6 added), got %d: %v", len(cols), cols)
	}
}

func TestApplyRemoteAddedColumnsToleratesExternalDuplicateColumn1060(t *testing.T) {
	ctx := context.Background()
	baseDB, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "ddl_1060.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer baseDB.Close()

	if err := baseDB.ExecDDL(ctx, `CREATE TABLE wt_plan_confirm_msg (msg_id TEXT PRIMARY KEY, title TEXT)`); err != nil {
		t.Fatal(err)
	}

	wrapped := &racingDDLAdapter{
		SQLiteAdapter:   baseDB,
		failColumnOnce:  "plan_category",
		simulatedErrStr: "Error 1060 (42S21): Duplicate column name 'plan_category'",
	}
	cfg := setupTestTwoNodeConfig(t, []*rules.SyncRule{
		{
			ID:           "r-confirm-msg",
			TableName:    "wt_plan_confirm_msg",
			PrimaryKey:   "msg_id",
			ScopeType:    rules.ScopeBroadcast,
			Direction:    rules.DirectionBidirectional,
			SyncDDL:      true,
			AutoDiscover: true,
			Enabled:      true,
		},
	})
	eng, err := NewNodeEngine(ctx, "branch-a", wrapped, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// Include a duplicate column name in the same payload plus trigger a simulated MySQL 1060 on plan_category.
	// Remaining columns (threshold_down, threshold_up) MUST still be added without aborting.
	cols := []storage.ColumnSchema{
		{Name: "trigger_id", LogicalType: storage.LogicalString, RawType: "varchar(64)", MaxLen: 64, Nullable: true},
		{Name: "plan_category", LogicalType: storage.LogicalInt, RawType: "int", DefaultVal: "1", Nullable: false},
		{Name: "PLAN_CATEGORY", LogicalType: storage.LogicalInt, RawType: "int", DefaultVal: "1", Nullable: false},
		{Name: "threshold_down", LogicalType: storage.LogicalDecimal, RawType: "decimal(18,4)", Precision: 18, Scale: 4, Nullable: true},
		{Name: "threshold_up", LogicalType: storage.LogicalDecimal, RawType: "decimal(18,4)", Precision: 18, Scale: 4, Nullable: true},
	}

	added, err := eng.ApplyRemoteAddedColumns(ctx, "wt_plan_confirm_msg", cols, []string{"msg_id"})
	if err != nil {
		t.Fatalf("ApplyRemoteAddedColumns must tolerate verified Error 1060 and finish remaining columns, got: %v", err)
	}
	if added != 3 {
		t.Fatalf("expected 3 newly added columns (trigger_id, threshold_down, threshold_up) after 1060-existing plan_category, got %d", added)
	}

	gotCols, err := baseDB.GetTableColumns(ctx, "wt_plan_confirm_msg")
	if err != nil {
		t.Fatal(err)
	}
	if len(gotCols) != 6 {
		t.Fatalf("expected all 6 columns present on disk, got %d: %v", len(gotCols), gotCols)
	}

	// DiscoverAndSyncLocalSchema must not re-emit any of these columns as brand-new local DDL.
	rep, err := eng.DiscoverAndSyncLocalSchema(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if rep.DDLEventsEmitted != 0 {
		t.Fatalf("expected 0 spurious local DDL emissions after ApplyRemoteAddedColumns, got %d", rep.DDLEventsEmitted)
	}
}

func TestStorageDDLDuplicateErrorClassifiers(t *testing.T) {
	dupColCases := []string{
		"Error 1060 (42S21): Duplicate column name 'plan_category'",
		"ERROR: column \"plan_category\" of relation \"wt_plan\" already exists (SQLSTATE 42701)",
		"SQL logic error: duplicate column name: need_manual_confirm",
	}
	for _, msg := range dupColCases {
		if !storage.IsDuplicateColumnError(fmt.Errorf("%s", msg)) {
			t.Fatalf("expected IsDuplicateColumnError=true for %q", msg)
		}
	}
	if storage.IsDuplicateColumnError(fmt.Errorf("Error 1146 (42S02): Table 'db.x' doesn't exist")) {
		t.Fatal("unexpected IsDuplicateColumnError=true for missing table")
	}

	dupTblCases := []string{
		"Error 1050 (42S01): Table 'wt_plan' already exists",
		"ERROR: relation \"wt_plan\" already exists (SQLSTATE 42P07)",
		"SQL logic error: table wt_plan already exists",
	}
	for _, msg := range dupTblCases {
		if !storage.IsTableAlreadyExistsError(fmt.Errorf("%s", msg)) {
			t.Fatalf("expected IsTableAlreadyExistsError=true for %q", msg)
		}
	}
}

func TestLocalDropColumnRebuildsTriggersAndClearsStaleSchema(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "ddl_drop_col.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.ExecDDL(ctx, `CREATE TABLE biz_drop_demo (id TEXT PRIMARY KEY, name TEXT, obsolete TEXT)`); err != nil {
		t.Fatal(err)
	}

	cfg := setupTestTwoNodeConfig(t, []*rules.SyncRule{
		{
			ID:           "r-drop-demo",
			TableName:    "biz_drop_demo",
			PrimaryKey:   "id",
			ScopeType:    rules.ScopeBroadcast,
			Direction:    rules.DirectionBidirectional,
			SyncDDL:      true,
			AutoDiscover: false,
			Enabled:      true,
		},
	})
	eng, err := NewNodeEngine(ctx, "branch-a", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// Simulate MySQL behavior where ALTER TABLE DROP COLUMN succeeds while triggers still reference NEW.obsolete:
	// in SQLite we drop triggers, drop the column, and recreate a stale trigger referencing NEW.obsolete.
	if err := db.DropTriggers(ctx, "biz_drop_demo"); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, `ALTER TABLE biz_drop_demo DROP COLUMN obsolete`); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, `CREATE TRIGGER _sync_trg_biz_drop_demo_ai AFTER INSERT ON "biz_drop_demo"
		WHEN (SELECT applying FROM _sync_session_guard WHERE id = 1) = 0
		BEGIN
			INSERT INTO _sync_raw_capture(table_name, op, pk_value, before_json, after_json)
			VALUES ('biz_drop_demo', 'INSERT', CAST(NEW."id" AS TEXT), '', json_object('id', NEW."id", 'name', NEW."name", 'obsolete', NEW."obsolete"));
		END`); err != nil {
		t.Fatal(err)
	}

	// Confirm the stale trigger currently breaks business writes (equivalent to MySQL Error 1054).
	if err := db.DirectUpsertRow(ctx, "biz_drop_demo", "id", map[string]any{"id": "1", "name": "before-heal"}); err == nil {
		t.Fatal("expected stale trigger referencing dropped column to fail business write before self-heal")
	}

	// DiscoverAndSyncLocalSchema MUST NOT broadcast destructive DROP COLUMN, MUST refresh knownSchemas,
	// and MUST rebuild local triggers so business writes immediately succeed again!
	rep, err := eng.DiscoverAndSyncLocalSchema(ctx)
	if err != nil {
		t.Fatalf("DiscoverAndSyncLocalSchema failed: %v", err)
	}
	if rep.DDLEventsEmitted != 0 {
		t.Fatalf("DROP COLUMN must never broadcast destructive OpDDL, got %d emitted", rep.DDLEventsEmitted)
	}

	if err := db.DirectUpsertRow(ctx, "biz_drop_demo", "id", map[string]any{"id": "1", "name": "after-heal"}); err != nil {
		t.Fatalf("business write after trigger self-heal failed: %v", err)
	}
	captured, err := eng.CaptureLocalChanges(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if captured != 1 {
		t.Fatalf("expected 1 captured local change after trigger rebuild, got %d", captured)
	}
}

func TestLocalDropAndRecreateTableHealsMissingTriggers(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "ddl_recreate.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.ExecDDL(ctx, `CREATE TABLE biz_recreate (id TEXT PRIMARY KEY, title TEXT)`); err != nil {
		t.Fatal(err)
	}
	cfg := setupTestTwoNodeConfig(t, []*rules.SyncRule{
		{
			ID:           "r-recreate",
			TableName:    "biz_recreate",
			PrimaryKey:   "id",
			ScopeType:    rules.ScopeBroadcast,
			Direction:    rules.DirectionBidirectional,
			SyncDDL:      false,
			AutoDiscover: false,
			Enabled:      true,
		},
	})
	eng, err := NewNodeEngine(ctx, "branch-a", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// Rapid DROP TABLE + CREATE TABLE with identical columns between two watch ticks:
	// triggers are wiped by DROP TABLE while knownSchemas still matches the column layout.
	if err := db.ExecDDL(ctx, `DROP TABLE biz_recreate`); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, `CREATE TABLE biz_recreate (id TEXT PRIMARY KEY, title TEXT)`); err != nil {
		t.Fatal(err)
	}

	covered, err := db.ListManagedTriggerTables(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if covered["biz_recreate"] {
		t.Fatal("expected triggers to be gone right after DROP+CREATE")
	}

	rep, err := eng.DiscoverAndSyncLocalSchema(ctx)
	if err != nil {
		t.Fatalf("DiscoverAndSyncLocalSchema failed: %v", err)
	}
	if len(rep.HealedTriggerTables) != 1 || rep.HealedTriggerTables[0] != "biz_recreate" {
		t.Fatalf("expected HealedTriggerTables=[biz_recreate], got %+v", rep.HealedTriggerTables)
	}

	if err := db.DirectUpsertRow(ctx, "biz_recreate", "id", map[string]any{"id": "10", "title": "reborn"}); err != nil {
		t.Fatal(err)
	}
	captured, err := eng.CaptureLocalChanges(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if captured != 1 {
		t.Fatalf("expected 1 captured event after trigger self-heal on recreated table, got %d", captured)
	}
}

func TestLocalManualAddColumnHealsTriggersWhenSyncDDLDisabled(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "ddl_manual_heal.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.ExecDDL(ctx, `CREATE TABLE biz_manual (id TEXT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatal(err)
	}
	cfg := setupTestTwoNodeConfig(t, []*rules.SyncRule{
		{
			ID:           "r-manual",
			TableName:    "biz_manual",
			PrimaryKey:   "id",
			ScopeType:    rules.ScopeBroadcast,
			Direction:    rules.DirectionBidirectional,
			SyncDDL:      false,
			AutoDiscover: false,
			Enabled:      true,
		},
	})
	eng, err := NewNodeEngine(ctx, "branch-a", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	if eng.HasSchemaWatchRules() {
		t.Fatal("expected HasSchemaWatchRules=false when SyncDDL and AutoDiscover are both false")
	}
	if !eng.NeedsLocalSchemaWatch() {
		t.Fatal("expected NeedsLocalSchemaWatch=true on trigger_outbox node with enabled rule")
	}

	if err := db.ExecDDL(ctx, `ALTER TABLE biz_manual ADD COLUMN extra_note TEXT`); err != nil {
		t.Fatal(err)
	}
	rep, err := eng.DiscoverAndSyncLocalSchema(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if rep.DDLEventsEmitted != 0 {
		t.Fatalf("expected 0 OpDDL emissions when SyncDDL=false, got %d", rep.DDLEventsEmitted)
	}
	if len(rep.AddedColumns["biz_manual"]) != 1 || rep.AddedColumns["biz_manual"][0] != "extra_note" {
		t.Fatalf("expected AddedColumns[biz_manual]=[extra_note], got %+v", rep.AddedColumns)
	}

	if err := db.DirectUpsertRow(ctx, "biz_manual", "id", map[string]any{"id": "1", "name": "a", "extra_note": "captured!"}); err != nil {
		t.Fatal(err)
	}
	if n, err := eng.CaptureLocalChanges(ctx, 10); err != nil || n != 1 {
		t.Fatalf("expected 1 captured change, got n=%d err=%v", n, err)
	}
	evts, err := db.FetchOutboxAfter(ctx, 0, 10)
	if err != nil || len(evts) != 1 {
		t.Fatalf("expected 1 outbox event, got len=%d err=%v", len(evts), err)
	}
	if evts[0].AfterData["extra_note"] != "captured!" {
		t.Fatalf("expected rebuilt trigger to capture newly added column extra_note, got %+v", evts[0].AfterData)
	}
}

type mockMySQLWidenAdapter struct {
	*storage.SQLiteAdapter
	mu             sync.Mutex
	virtualSchema  *storage.TableSchema
	executedModify []string
}

func (m *mockMySQLWidenAdapter) DriverName() string { return "mysql" }

func (m *mockMySQLWidenAdapter) GetTableSchema(ctx context.Context, tableName string) (*storage.TableSchema, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.virtualSchema != nil && m.virtualSchema.TableName == tableName {
		cp := *m.virtualSchema
		cp.Columns = append([]storage.ColumnSchema(nil), m.virtualSchema.Columns...)
		cp.PrimaryKeys = append([]string(nil), m.virtualSchema.PrimaryKeys...)
		return &cp, nil
	}
	return m.SQLiteAdapter.GetTableSchema(ctx, tableName)
}

func (m *mockMySQLWidenAdapter) BuildModifyColumnDDL(tableName string, targetCol, desiredCol storage.ColumnSchema) ([]string, error) {
	return m.BuildModifyColumnDDLWithSource("mysql", tableName, targetCol, desiredCol)
}

func (m *mockMySQLWidenAdapter) BuildAddColumnDDLWithSource(sourceDriver, tableName string, col storage.ColumnSchema) (string, error) {
	return storage.BuildMySQLAddColumnDDLWithSource(storage.DefaultMySQLServerInfo(), sourceDriver, tableName, col)
}

func (m *mockMySQLWidenAdapter) BuildModifyColumnDDLWithSource(sourceDriver, tableName string, targetCol, desiredCol storage.ColumnSchema) ([]string, error) {
	return storage.BuildMySQLModifyColumnDDL(storage.DefaultMySQLServerInfo(), sourceDriver, tableName, targetCol, desiredCol)
}

func (m *mockMySQLWidenAdapter) ExecDDL(ctx context.Context, ddl string) error {
	if strings.Contains(strings.ToUpper(ddl), "MODIFY COLUMN") {
		m.mu.Lock()
		m.executedModify = append(m.executedModify, ddl)
		if m.virtualSchema != nil {
			for i := range m.virtualSchema.Columns {
				if strings.EqualFold(m.virtualSchema.Columns[i].Name, "title") && strings.Contains(ddl, "VARCHAR(255)") {
					m.virtualSchema.Columns[i].RawType = "varchar(255)"
					m.virtualSchema.Columns[i].MaxLen = 255
					m.virtualSchema.Columns[i].Nullable = true
				}
			}
		}
		m.mu.Unlock()
		return nil
	}
	return m.SQLiteAdapter.ExecDDL(ctx, ddl)
}

func TestApplyModifyColumnsWideningIdempotentAndOutOfOrderSafe(t *testing.T) {
	ctx := context.Background()
	baseDB, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "ddl_widen.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer baseDB.Close()

	if err := baseDB.ExecDDL(ctx, `CREATE TABLE biz_widen (id TEXT PRIMARY KEY, title TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	mockDB := &mockMySQLWidenAdapter{
		SQLiteAdapter: baseDB,
		virtualSchema: &storage.TableSchema{
			TableName:    "biz_widen",
			SourceDriver: "mysql",
			PrimaryKeys:  []string{"id"},
			Columns: []storage.ColumnSchema{
				{Name: "id", LogicalType: storage.LogicalString, RawType: "varchar(64)", MaxLen: 64, Nullable: false},
				{Name: "title", LogicalType: storage.LogicalString, RawType: "varchar(32)", MaxLen: 32, Nullable: false},
			},
		},
	}

	cfg := setupTestTwoNodeConfig(t, []*rules.SyncRule{
		{
			ID:           "r-widen",
			TableName:    "biz_widen",
			PrimaryKey:   "id",
			ScopeType:    rules.ScopeBroadcast,
			Direction:    rules.DirectionBidirectional,
			SyncDDL:      true,
			AutoDiscover: false,
			Enabled:      true,
		},
	})
	eng, err := NewNodeEngine(ctx, "branch-a", mockDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// 1. Apply widening VARCHAR(32) NOT NULL -> VARCHAR(255) NULL
	widenEvt := model.SyncEvent{
		EventID:      "ddl-widen-255",
		TableName:    "biz_widen",
		Op:           model.OpDDL,
		PKColumn:     "id",
		PKValue:      "MODIFY_COLUMNS:biz_widen",
		OriginNodeID: "group-hq",
		ReceivedFrom: "group-hq",
		Hops:         []string{"group-hq"},
		HLC:          eng.Clock().Now(),
		AfterData: map[string]any{
			"ddl_action":    ddlActionModifyColumns,
			"source_driver": "mysql",
			"modified_columns": toGenericSlice([]storage.ColumnSchema{
				{Name: "title", LogicalType: storage.LogicalString, RawType: "varchar(255)", MaxLen: 255, Nullable: true},
			}),
		},
	}
	resp, err := eng.ApplyBatch(ctx, "group-hq", []model.SyncEvent{widenEvt})
	if err != nil || resp.Applied != 1 || resp.DLQCount != 0 {
		t.Fatalf("expected MODIFY_COLUMNS applied cleanly, resp=%+v err=%v", resp, err)
	}
	if len(mockDB.executedModify) != 1 || !strings.Contains(mockDB.executedModify[0], "MODIFY COLUMN `title` VARCHAR(255) NULL") {
		t.Fatalf("unexpected executed MODIFY DDL: %v", mockDB.executedModify)
	}

	// 2. Out-of-order narrower widening (VARCHAR(100)) arriving AFTER VARCHAR(255) MUST be a safe no-op (never narrow!)
	staleWidenEvt := widenEvt
	staleWidenEvt.EventID = "ddl-widen-100-stale"
	staleWidenEvt.AfterData = map[string]any{
		"ddl_action":    ddlActionModifyColumns,
		"source_driver": "mysql",
		"modified_columns": toGenericSlice([]storage.ColumnSchema{
			{Name: "title", LogicalType: storage.LogicalString, RawType: "varchar(100)", MaxLen: 100, Nullable: true},
		}),
	}
	resp2, err := eng.ApplyBatch(ctx, "group-hq", []model.SyncEvent{staleWidenEvt})
	if err != nil || resp2.DLQCount != 0 {
		t.Fatalf("expected stale narrower MODIFY_COLUMNS to succeed as no-op, resp=%+v err=%v", resp2, err)
	}
	if len(mockDB.executedModify) != 1 {
		t.Fatalf("out-of-order narrower MODIFY_COLUMNS must NOT execute DDL, got %v", mockDB.executedModify)
	}

	// 3. Local widening detection emits MODIFY_COLUMNS and updates knownSchemas
	mockDB.mu.Lock()
	mockDB.virtualSchema.Columns[1].RawType = "varchar(512)"
	mockDB.virtualSchema.Columns[1].MaxLen = 512
	mockDB.mu.Unlock()
	rep, err := eng.DiscoverAndSyncLocalSchema(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if rep.DDLEventsEmitted != 1 || len(rep.ModifiedColumns["biz_widen"]) != 1 || rep.ModifiedColumns["biz_widen"][0] != "title" {
		t.Fatalf("expected 1 emitted MODIFY_COLUMNS event for biz_widen.title, got %+v", rep)
	}
}

func TestRetryDLQFailedDDLDoesNotDuplicatePendingRecord(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "ddl_retry_dedup.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	cfg := setupTestTwoNodeConfig(t, []*rules.SyncRule{
		{
			ID:           "r-missing-tbl",
			TableName:    "nonexistent_tbl",
			PrimaryKey:   "id",
			ScopeType:    rules.ScopeBroadcast,
			Direction:    rules.DirectionBidirectional,
			SyncDDL:      true,
			AutoDiscover: false,
			Enabled:      true,
		},
	})
	eng, err := NewNodeEngine(ctx, "branch-a", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// ADD_COLUMNS targeting a table that does not exist and has no attached full schema -> deterministic failure -> DLQ.
	badEvt := model.SyncEvent{
		EventID:      "ddl-bad-addcol-1",
		TableName:    "nonexistent_tbl",
		Op:           model.OpDDL,
		PKColumn:     "id",
		PKValue:      "ADD_COLUMNS:nonexistent_tbl",
		OriginNodeID: "group-hq",
		ReceivedFrom: "group-hq",
		Hops:         []string{"group-hq"},
		HLC:          eng.Clock().Now(),
		AfterData: map[string]any{
			"ddl_action": ddlActionAddColumns,
			"added_columns": toGenericSlice([]storage.ColumnSchema{
				{Name: "extra_col", LogicalType: storage.LogicalString, RawType: "varchar(32)", MaxLen: 32, Nullable: true},
			}),
		},
	}
	resp, err := eng.ApplyBatch(ctx, "group-hq", []model.SyncEvent{badEvt})
	if err != nil || resp.DLQCount != 1 {
		t.Fatalf("expected initial bad DDL to quarantine to DLQ once, resp=%+v err=%v", resp, err)
	}

	pending, err := db.ListDLQ(ctx, "PENDING", 20)
	if err != nil || len(pending) != 1 {
		t.Fatalf("expected 1 PENDING DLQ record, got len=%d err=%v", len(pending), err)
	}
	dlqID := pending[0].DLQID

	// Retry twice while root cause is still unresolved: must fail AND must NOT clone duplicate PENDING records!
	for attempt := 1; attempt <= 2; attempt++ {
		if retryErr := eng.RetryDLQ(ctx, dlqID); retryErr == nil {
			t.Fatalf("attempt %d: expected RetryDLQ to fail while table is still missing", attempt)
		}
		after, err := db.ListDLQ(ctx, "PENDING", 20)
		if err != nil {
			t.Fatal(err)
		}
		if len(after) != 1 {
			t.Fatalf("attempt %d: RetryDLQ cloned duplicate PENDING DLQ records! got %d: %+v", attempt, len(after), after)
		}
		if after[0].DLQID != dlqID || after[0].RetryCount != attempt {
			t.Fatalf("attempt %d: expected original dlqID=%s with retry_count=%d, got id=%s retry_count=%d",
				attempt, dlqID, attempt, after[0].DLQID, after[0].RetryCount)
		}
	}

	// Now create the table and retry -> succeeds cleanly and marks original DLQ record RETRIED with 0 PENDING!
	if err := db.ExecDDL(ctx, `CREATE TABLE nonexistent_tbl (id TEXT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if err := eng.RetryDLQ(ctx, dlqID); err != nil {
		t.Fatalf("expected RetryDLQ to succeed after creating table, got: %v", err)
	}
	remaining, err := db.ListDLQ(ctx, "PENDING", 20)
	if err != nil || len(remaining) != 0 {
		t.Fatalf("expected 0 PENDING DLQ records after successful retry, got %d err=%v", len(remaining), err)
	}
}
