package cdc

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
)

func TestBinlogUsesPositionBoundColumnOrder(t *testing.T) {
	rule := &rules.SyncRule{TableName: "biz_review", Enabled: true, PrimaryKey: "id"}
	processor := newBinlogTxProcessor("biz", "meta", mysql.Position{Name: "mysql-bin.000001", Pos: 100}, map[string]*rules.SyncRule{"biz_review": rule}, nil)
	processor.columns = map[string][]string{"biz_review": {"id", "title"}}
	unnamed := makeTableMap("biz", "biz_review", nil)
	unnamed.ColumnCount = 2
	old := makeEvent(replication.WRITE_ROWS_EVENTv2, 110, &replication.RowsEvent{Table: unnamed, Rows: [][]any{{"1", "original title"}}})
	rows, _, err := processor.HandleEventErr(old)
	if err != nil || len(rows) != 1 || rows[0].AfterData["title"] != "original title" {
		t.Fatalf("decode row with checkpoint schema: rows=%v err=%v", rows, err)
	}
	ddl := makeEvent(replication.QUERY_EVENT, 120, &replication.QueryEvent{Schema: []byte("biz"), Query: []byte("ALTER TABLE biz_review RENAME COLUMN title TO note")})
	if _, _, err := processor.HandleEventErr(ddl); err != nil {
		t.Fatal(err)
	}
	rows, _, err = processor.HandleEventErr(old)
	if err != nil || len(rows) != 1 || rows[0].AfterData["note"] != "original title" {
		t.Fatalf("same-width DDL was not applied in binlog order: rows=%v err=%v", rows, err)
	}
	processor.columns = make(map[string][]string)
	if rows, _, err := processor.HandleEventErr(old); !errors.Is(err, errBinlogColumnOrder) || len(rows) != 0 {
		t.Fatalf("unproven schema emitted a row: rows=%v err=%v", rows, err)
	}
	named := makeTableMap("biz", "biz_review", []string{"id", "note"})
	newRow := makeEvent(replication.WRITE_ROWS_EVENTv2, 130, &replication.RowsEvent{Table: named, Rows: [][]any{{"2", "new note"}}})
	rows, _, err = processor.HandleEventErr(newRow)
	if err != nil || len(rows) != 1 || rows[0].AfterData["note"] != "new note" {
		t.Fatalf("decode row with event column names: rows=%v err=%v", rows, err)
	}
}

func TestBinlogRejectsMismatchedColumnCount(t *testing.T) {
	rule := &rules.SyncRule{TableName: "biz_review", Enabled: true, PrimaryKey: "id"}
	processor := newBinlogTxProcessor("biz", "meta", mysql.Position{Name: "mysql-bin.000001", Pos: 100}, map[string]*rules.SyncRule{"biz_review": rule}, nil)
	processor.columns = map[string][]string{"biz_review": {"id", "new_note", "title"}}
	table := makeTableMap("biz", "biz_review", nil)
	table.ColumnCount = 2
	event := makeEvent(replication.WRITE_ROWS_EVENTv2, 110, &replication.RowsEvent{Table: table, Rows: [][]any{{"1", "original title"}}})
	if rows, _, err := processor.HandleEventErr(event); !errors.Is(err, errBinlogColumnOrder) || len(rows) != 0 {
		t.Fatalf("ambiguous row image emitted changes: rows=%v err=%v", rows, err)
	}
}

func TestBinlogLegacyCheckpointCanResumeAtVerifiedCatalog(t *testing.T) {
	rule := &rules.SyncRule{TableName: "biz_review", Enabled: true, PrimaryKey: "id"}
	processor := newBinlogTxProcessor("biz", "meta", mysql.Position{Name: "mysql-bin.000001", Pos: 100}, map[string]*rules.SyncRule{"biz_review": rule}, nil)
	processor.columns = make(map[string][]string)
	processor.livePos = mysql.Position{Name: "mysql-bin.000001", Pos: 200}
	processor.liveCatalog = map[string][]string{"biz_review": {"id", "note"}}
	unnamed := makeTableMap("biz", "biz_review", nil)
	unnamed.ColumnCount = 2
	rowAt := func(pos uint32) *replication.BinlogEvent {
		return makeEvent(replication.WRITE_ROWS_EVENTv2, pos, &replication.RowsEvent{Table: unnamed, Rows: [][]any{{"1", "note"}}})
	}
	if rows, _, err := processor.HandleEventErr(rowAt(180)); !errors.Is(err, errBinlogColumnOrder) || len(rows) != 0 {
		t.Fatalf("current catalog cannot describe historical unnamed rows: rows=%v err=%v", rows, err)
	}
	rows, _, err := processor.HandleEventErr(rowAt(220))
	if err != nil || len(rows) != 1 || rows[0].AfterData["note"] != "note" {
		t.Fatalf("failed to adopt catalog after reaching its binlog position: rows=%v err=%v", rows, err)
	}
}

func makeTableMap(schema, table string, cols []string) *replication.TableMapEvent {
	colBytes := make([][]byte, len(cols))
	for i, c := range cols {
		colBytes[i] = []byte(c)
	}
	return &replication.TableMapEvent{
		Schema:      []byte(schema),
		Table:       []byte(table),
		ColumnCount: uint64(len(cols)),
		ColumnName:  colBytes,
	}
}

func makeEvent(evType replication.EventType, logPos uint32, body replication.Event) *replication.BinlogEvent {
	return &replication.BinlogEvent{
		Header: &replication.EventHeader{
			EventType: evType,
			LogPos:    logPos,
		},
		Event: body,
	}
}

func TestBinlogTxProcessor_CRUDAndTxMarkerLoopSuppression(t *testing.T) {
	activeRules := map[string]*rules.SyncRule{
		"biz_work_orders": {
			TableName:  "biz_work_orders",
			Enabled:    true,
			PrimaryKey: "order_id",
		},
	}

	ddlInvalidated := false
	resolver := func(table string, forceRefresh bool) ([]string, error) {
		if table == "" && forceRefresh {
			ddlInvalidated = true
			return nil, nil
		}
		if table == "biz_work_orders" {
			return []string{"order_id", "station_id", "status", "amount"}, nil
		}
		return nil, nil
	}

	proc := newBinlogTxProcessor(
		"treesync_biz",
		"treesync_meta",
		mysql.Position{Name: "mysql-bin.000001", Pos: 120},
		activeRules,
		resolver,
	)

	// 1. Rotate event updates current binlog filename
	proc.HandleEvent(makeEvent(replication.ROTATE_EVENT, 0, &replication.RotateEvent{
		NextLogName: []byte("mysql-bin.000002"),
		Position:    4,
	}))

	bizTM := makeTableMap("treesync_biz", "biz_work_orders", nil) // empty ColumnName -> tests resolver fallback!
	markerTM := makeTableMap("treesync_meta", "_sync_tx_marker", []string{"id", "last_event_id"})
	disabledTM := makeTableMap("treesync_biz", "local_audit_logs", []string{"log_id", "message"})

	// 2. Normal business transaction (INSERT + UPDATE + DELETE) -> must emit 3 changes on XID commit
	proc.HandleEvent(makeEvent(replication.QUERY_EVENT, 200, &replication.QueryEvent{Query: []byte("BEGIN")}))
	proc.HandleEvent(makeEvent(replication.WRITE_ROWS_EVENTv2, 260, &replication.RowsEvent{
		Table: bizTM,
		Rows:  [][]any{{"WO-1", "station-e1", "OPEN", int64(500)}},
	}))
	proc.HandleEvent(makeEvent(replication.UPDATE_ROWS_EVENTv2, 320, &replication.RowsEvent{
		Table: bizTM,
		Rows: [][]any{
			{"WO-1", "station-e1", "OPEN", int64(500)},
			{"WO-1", "station-e1", "APPROVED", int64(600)},
		},
	}))
	proc.HandleEvent(makeEvent(replication.DELETE_ROWS_EVENTv2, 380, &replication.RowsEvent{
		Table: bizTM,
		Rows:  [][]any{{"WO-OLD", "station-e1", "CLOSED", int64(100)}},
	}))
	// Unconfigured table inside same tx must be ignored
	proc.HandleEvent(makeEvent(replication.WRITE_ROWS_EVENTv2, 410, &replication.RowsEvent{
		Table: disabledTM,
		Rows:  [][]any{{"L-1", "ignored"}},
	}))

	committed, pos := proc.HandleEvent(makeEvent(replication.XID_EVENT, 450, &replication.XIDEvent{XID: 99}))
	if len(committed) != 3 {
		t.Fatalf("expected 3 committed raw changes, got %d", len(committed))
	}
	if pos.Name != "mysql-bin.000002" || pos.Pos != 450 {
		t.Fatalf("unexpected committed position: %+v", pos)
	}
	if committed[0].Op != model.OpInsert || committed[0].PKValue != "WO-1" || committed[0].AfterData["amount"] != int64(500) {
		t.Fatalf("unexpected INSERT change: %+v", committed[0])
	}
	if committed[1].Op != model.OpUpdate || committed[1].BeforeData["status"] != "OPEN" || committed[1].AfterData["status"] != "APPROVED" {
		t.Fatalf("unexpected UPDATE change: %+v", committed[1])
	}
	if committed[2].Op != model.OpDelete || committed[2].PKValue != "WO-OLD" || committed[2].BeforeData["status"] != "CLOSED" {
		t.Fatalf("unexpected DELETE change: %+v", committed[2])
	}

	// 3. Remote replay transaction touching treesync_meta._sync_tx_marker -> ENTIRE tx must be suppressed (zero loop!)
	proc.HandleEvent(makeEvent(replication.QUERY_EVENT, 500, &replication.QueryEvent{Query: []byte("BEGIN")}))
	proc.HandleEvent(makeEvent(replication.UPDATE_ROWS_EVENTv2, 540, &replication.RowsEvent{
		Table: markerTM,
		Rows: [][]any{
			{int8(1), "prev-evt"},
			{int8(1), "remote-evt-123"},
		},
	}))
	proc.HandleEvent(makeEvent(replication.WRITE_ROWS_EVENTv2, 600, &replication.RowsEvent{
		Table: bizTM,
		Rows:  [][]any{{"WO-REMOTE", "station-e1", "SYNCED", int64(999)}},
	}))
	suppressed, pos2 := proc.HandleEvent(makeEvent(replication.XID_EVENT, 640, &replication.XIDEvent{XID: 100}))
	if len(suppressed) != 0 {
		t.Fatalf("replay transaction marked by _sync_tx_marker MUST be suppressed, got %d leaked changes: %+v", len(suppressed), suppressed)
	}
	if pos2.Pos != 640 {
		t.Fatalf("expected position to advance to 640 even on suppressed tx, got %d", pos2.Pos)
	}

	// 4. MariaDB GTID transaction (no BEGIN QueryEvent!) with _sync_tx_marker must ALSO be suppressed!
	proc.HandleEvent(makeEvent(replication.MARIADB_GTID_EVENT, 700, &replication.MariadbGTIDEvent{Flags: 0}))
	proc.HandleEvent(makeEvent(replication.UPDATE_ROWS_EVENTv1, 740, &replication.RowsEvent{
		Table: markerTM,
		Rows:  [][]any{{int8(1), "a"}, {int8(1), "remote-maria-evt"}},
	}))
	proc.HandleEvent(makeEvent(replication.WRITE_ROWS_EVENTv1, 790, &replication.RowsEvent{
		Table: bizTM,
		Rows:  [][]any{{"WO-MARIA-REPLAY", "station-e1", "SYNCED", int64(123)}},
	}))
	mariaSuppressed, _ := proc.HandleEvent(makeEvent(replication.XID_EVENT, 820, &replication.XIDEvent{XID: 101}))
	if len(mariaSuppressed) != 0 {
		t.Fatalf("MariaDB GTID replay tx MUST be suppressed, got %d leaked changes", len(mariaSuppressed))
	}

	// 5. Rolled-back transaction must be discarded
	proc.HandleEvent(makeEvent(replication.QUERY_EVENT, 850, &replication.QueryEvent{Query: []byte("BEGIN")}))
	proc.HandleEvent(makeEvent(replication.WRITE_ROWS_EVENTv2, 880, &replication.RowsEvent{
		Table: bizTM,
		Rows:  [][]any{{"WO-ROLLBACK", "station-e1", "OPEN", int64(1)}},
	}))
	rbChanges, _ := proc.HandleEvent(makeEvent(replication.QUERY_EVENT, 900, &replication.QueryEvent{Query: []byte("ROLLBACK")}))
	if len(rbChanges) != 0 {
		t.Fatalf("rolled-back tx must emit 0 changes, got %d", len(rbChanges))
	}

	// 6. ALTER TABLE DDL must invalidate column metadata cache
	proc.HandleEvent(makeEvent(replication.QUERY_EVENT, 950, &replication.QueryEvent{
		Query: []byte("ALTER TABLE biz_work_orders ADD COLUMN extra_col VARCHAR(64)"),
	}))
	if !ddlInvalidated {
		t.Fatal("expected ALTER TABLE DDL to trigger column cache invalidation")
	}
}

func TestMySQLBinlogCapture_AckPersistsCheckpointAndFallbackOnSQLite(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "binlog-test.db")
	db, err := storage.NewSQLiteAdapter(dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatalf("init system tables: %v", err)
	}

	// 1. On SQLite, MySQLBinlogCapture must gracefully fall back to trigger_outbox
	capPlugin := NewMySQLBinlogCapture()
	if err := capPlugin.Configure(ctx, db, nil); err != nil {
		t.Fatalf("Configure on sqlite should gracefully fallback, got err: %v", err)
	}
	if capPlugin.IsStreamingBinlog() {
		t.Fatal("expected IsStreamingBinlog() == false on SQLite fallback")
	}

	// 2. Simulate active binlog mode & verify Ack persists binlog_checkpoint into _sync_config_store
	capPlugin.mu.Lock()
	capPlugin.useBinlog = true
	capPlugin.nextID = 2
	capPlugin.buffer = []bufferedBinlogChange{
		{
			change: model.RawChange{RawID: 1, TableName: "biz_work_orders", Op: model.OpInsert, PKValue: "WO-1"},
			pos:    mysql.Position{Name: "mysql-bin.000003", Pos: 1024},
		},
		{
			change: model.RawChange{RawID: 2, TableName: "biz_work_orders", Op: model.OpUpdate, PKValue: "WO-1"},
			pos:    mysql.Position{Name: "mysql-bin.000003", Pos: 2048},
		},
	}
	capPlugin.mu.Unlock()

	polled, err := capPlugin.Poll(ctx, db, 10)
	if err != nil || len(polled) != 2 {
		t.Fatalf("Poll returned (%d, %v), want 2", len(polled), err)
	}
	if err := capPlugin.Ack(ctx, db, 2); err != nil {
		t.Fatalf("Ack failed: %v", err)
	}

	ver, payload, found, err := db.LoadConfig(ctx, binlogCheckpointConfigKey)
	if err != nil || !found || ver != 1 {
		t.Fatalf("expected persisted binlog_checkpoint v1, got (ver=%d found=%v err=%v)", ver, found, err)
	}
	wantPayload := `{"file":"mysql-bin.000003","pos":2048}`
	if string(payload) != wantPayload {
		t.Fatalf("persisted binlog_checkpoint = %s, want %s", string(payload), wantPayload)
	}

	if err := capPlugin.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
}

func TestMySQLBinlogCapture_BoundedBackpressurePreventsOOM(t *testing.T) {
	capPlugin := NewMySQLBinlogCapture()
	capPlugin.SetMaxBuffer(3)

	// Fill buffer to high-water mark (3 events)
	for i := 1; i <= 3; i++ {
		capPlugin.PushBinlogChange(model.RawChange{TableName: "biz_work_orders", Op: model.OpInsert, PKValue: "P"})
	}
	if capPlugin.BufferLen() != 3 {
		t.Fatalf("expected BufferLen=3, got %d", capPlugin.BufferLen())
	}

	// Simulate producer hitting backpressure barrier while buffer is full
	capPlugin.mu.Lock()
	capPlugin.useBinlog = true
	capPlugin.running = true
	capPlugin.mu.Unlock()

	unblocked := make(chan struct{})
	go func() {
		capPlugin.mu.Lock()
		for capPlugin.maxBuffer > 0 && len(capPlugin.buffer) >= capPlugin.maxBuffer && capPlugin.running {
			capPlugin.spaceCond.Wait()
		}
		capPlugin.mu.Unlock()
		close(unblocked)
	}()

	// Must remain blocked while buffer is at capacity
	select {
	case <-unblocked:
		t.Fatal("producer must block when binlog buffer is at maxBuffer capacity")
	default:
	}

	// Draining via Ack must broadcast spaceCond and release the producer cleanly
	if err := capPlugin.Ack(context.Background(), nil, 2); err != nil {
		t.Fatalf("Ack failed: %v", err)
	}
	<-unblocked
	if capPlugin.BufferLen() != 1 {
		t.Fatalf("expected BufferLen=1 after acking up to 2, got %d", capPlugin.BufferLen())
	}
}

func TestMySQLBinlog_ExactInt64PKAndPartialTxCheckpointSafety(t *testing.T) {
	// 1. Large integer PK >= 1,000,000 and 64-bit Snowflake ID must NEVER corrupt to scientific notation ("1e+06")
	snowflake := int64(1900000000000000001)
	row := binlogRowToMap([]string{"id", "snowflake_id"}, []any{int64(1000000), snowflake})
	if pk := extractBinlogPK(row, []string{"id"}); pk != "1000000" {
		t.Fatalf("expected exact PK '1000000', got %q", pk)
	}
	if sf := extractBinlogPK(row, []string{"snowflake_id"}); sf != "1900000000000000001" {
		t.Fatalf("expected exact 64-bit Snowflake PK, got %q", sf)
	}

	// 2. Partial Poll/Ack of a multi-row tx (hasMoreInTx=true) MUST NOT advance persisted binlog checkpoint!
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "partial-tx.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}

	capPlugin := NewMySQLBinlogCapture()
	capPlugin.mu.Lock()
	capPlugin.useBinlog = true
	capPlugin.nextID = 2
	capPlugin.buffer = []bufferedBinlogChange{
		{
			change:      model.RawChange{RawID: 1, TableName: "biz_work_orders", Op: model.OpInsert, PKValue: "WO-1"},
			pos:         mysql.Position{Name: "mysql-bin.000009", Pos: 5000},
			hasMoreInTx: true, // first row of 2-row tx
		},
		{
			change:      model.RawChange{RawID: 2, TableName: "biz_work_orders", Op: model.OpInsert, PKValue: "WO-2"},
			pos:         mysql.Position{Name: "mysql-bin.000009", Pos: 5000},
			hasMoreInTx: false, // final row of 2-row tx
		},
	}
	capPlugin.mu.Unlock()

	// Ack only row 1 -> checkpoint MUST NOT be saved yet!
	if err := capPlugin.Ack(ctx, db, 1); err != nil {
		t.Fatal(err)
	}
	if _, _, found, _ := db.LoadConfig(ctx, binlogCheckpointConfigKey); found {
		t.Fatal("ZERO-LOSS FAILURE: binlog checkpoint advanced mid-transaction before final row was acked!")
	}
	// Ack row 2 -> now tx boundary is complete and checkpoint persists cleanly!
	if err := capPlugin.Ack(ctx, db, 2); err != nil {
		t.Fatal(err)
	}
	if _, payload, found, err := db.LoadConfig(ctx, binlogCheckpointConfigKey); err != nil || !found || string(payload) != `{"file":"mysql-bin.000009","pos":5000}` {
		t.Fatalf("expected persisted checkpoint after final tx row, got (found=%v payload=%s err=%v)", found, string(payload), err)
	}
}
