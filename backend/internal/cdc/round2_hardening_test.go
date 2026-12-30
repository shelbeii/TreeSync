package cdc

import (
	"context"
	"encoding/base64"
	"path/filepath"
	"testing"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
)

func TestTriggerOutboxCapture_RecanonicalizesCompositePKWithPipeAndPrefix(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "comp_pk.db"))
	if err != nil {
		t.Fatalf("NewSQLiteAdapter: %v", err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatalf("InitSystemTables: %v", err)
	}
	if err := db.ExecDDL(ctx, `CREATE TABLE tenant_items (tenant_id TEXT NOT NULL, item_id TEXT NOT NULL, val TEXT, PRIMARY KEY (tenant_id, item_id))`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}

	cap := NewTriggerOutboxCapture()
	rule := &rules.SyncRule{TableName: "tenant_items", PrimaryKey: "tenant_id,item_id", Enabled: true}
	if err := cap.Configure(ctx, db, []*rules.SyncRule{rule}); err != nil {
		t.Fatalf("Configure: %v", err)
	}

	if err := db.DirectUpsertRow(ctx, "tenant_items", "tenant_id,item_id", map[string]any{
		"tenant_id": "ts2:a|b",
		"item_id":   "x|y",
		"val":       "ok",
	}); err != nil {
		t.Fatalf("DirectUpsertRow: %v", err)
	}

	changes, err := cap.Poll(ctx, db, 10)
	if err != nil || len(changes) != 1 {
		t.Fatalf("Poll: len=%d err=%v", len(changes), err)
	}
	parts, err := storage.SplitPKValue(changes[0].PKValue, []string{"tenant_id", "item_id"})
	if err != nil {
		t.Fatalf("SplitPKValue(%q): %v", changes[0].PKValue, err)
	}
	if parts[0] != "ts2:a|b" || parts[1] != "x|y" {
		t.Fatalf("composite PK round-trip mismatch: got %v, want [ts2:a|b x|y]", parts)
	}
}

func TestBinlogProcessor_VirtualGeneratedSkippedColumnsAndBinaryEncoding(t *testing.T) {
	rule := &rules.SyncRule{TableName: "docs", PrimaryKey: "id", Enabled: true}
	p := newBinlogTxProcessor("biz", "meta", mysql.Position{Name: "bin.000001", Pos: 4}, map[string]*rules.SyncRule{"docs": rule}, nil)
	p.columns = map[string][]string{"docs": {"id", "raw_blob", "full_virt"}}
	p.virtualCols = map[string][]int{"docs": {2}}

	tme := &replication.TableMapEvent{
		Schema:         []byte("biz"),
		Table:          []byte("docs"),
		ColumnCount:    3,
		ColumnType:     []byte{mysql.MYSQL_TYPE_LONG, mysql.MYSQL_TYPE_BLOB, mysql.MYSQL_TYPE_VARCHAR},
		ColumnCharset:  []uint64{63, 45}, // col 1 = binary (63), col 2 = utf8mb4 (45)
	}
	rawBin := []byte{0xff, 0x00, 0xab, 0xcd}

	// 1. Virtual column index (2) in SkippedColumns MUST be accepted and excluded from AfterData,
	//    while binary column (1) encodes losslessly as base64:type252:...
	reOK := &replication.RowsEvent{
		Table:          tme,
		Rows:           [][]any{{int32(7), rawBin, nil}},
		SkippedColumns: [][]int{{2}},
	}
	if err := p.handleRowsEvent(replication.WRITE_ROWS_EVENTv2, 120, reOK); err != nil {
		t.Fatalf("expected virtual generated skipped column to be allowed, got err=%v", err)
	}
	if len(p.txPending) != 1 {
		t.Fatalf("expected 1 pending change, got %d", len(p.txPending))
	}
	after := p.txPending[0].AfterData
	if _, hasVirt := after["full_virt"]; hasVirt {
		t.Fatalf("expected virtual generated column omitted from AfterData, got %+v", after)
	}
	wantWire := "base64:type252:" + base64.StdEncoding.EncodeToString(rawBin)
	if after["raw_blob"] != wantWire {
		t.Fatalf("expected lossless binary wire encoding %q, got %#v", wantWire, after["raw_blob"])
	}

	// 2. Non-virtual column index (1) in SkippedColumns MUST STILL fail closed!
	reBad := &replication.RowsEvent{
		Table:          tme,
		Rows:           [][]any{{int32(8), nil, nil}},
		SkippedColumns: [][]int{{1}},
	}
	if err := p.handleRowsEvent(replication.WRITE_ROWS_EVENTv2, 200, reBad); err == nil {
		t.Fatal("expected non-virtual skipped column to fail closed")
	}

	// 3. DDL AST virtual column tracking across CREATE + ALTER TABLE ADD/DROP
	if !p.applyColumnDDL("CREATE TABLE vtest (id INT PRIMARY KEY, a INT, v INT GENERATED ALWAYS AS (a+1) VIRTUAL, s INT GENERATED ALWAYS AS (a+2) STORED)", "biz") {
		t.Fatal("expected CREATE TABLE DDL to apply")
	}
	if len(p.virtualCols["vtest"]) != 1 || p.virtualCols["vtest"][0] != 2 {
		t.Fatalf("expected virtual column index [2], got %v", p.virtualCols["vtest"])
	}
	if !p.applyColumnDDL("ALTER TABLE vtest DROP COLUMN a, ADD COLUMN v2 INT AS (id*2) VIRTUAL", "biz") {
		t.Fatal("expected ALTER TABLE DDL to apply")
	}
	// After DROP a: [id(0), v(1), s(2), v2(3)] -> virtuals at [1, 3]
	if len(p.virtualCols["vtest"]) != 2 || p.virtualCols["vtest"][0] != 1 || p.virtualCols["vtest"][1] != 3 {
		t.Fatalf("expected virtual column indexes [1, 3] after ALTER, got %v", p.virtualCols["vtest"])
	}
}
