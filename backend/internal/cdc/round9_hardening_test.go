package cdc

import (
	"context"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
)

func TestRound9_ExtractBinlogPKCaseInsensitive(t *testing.T) {
	if got := extractBinlogPK(map[string]any{"id": int64(99)}, []string{"ID"}); got != "99" {
		t.Fatalf("expected case-insensitive single PK '99', got %q", got)
	}
	gotComp := extractBinlogPK(map[string]any{"tenant_id": "T1", "order_id": int64(7)}, []string{"TENANT_ID", "ORDER_ID"})
	if want := storage.EncodePKValues([]string{"T1", "7"}); gotComp != want {
		t.Fatalf("expected composite PK %q, got %q", want, gotComp)
	}
}

func TestRound9_BinlogUTCTimestampAndEnumSetUnsigned(t *testing.T) {
	// 1. Naive UTC TIMESTAMP -> RFC3339 UTC "...Z" (preserving zero timestamps and already-Z strings).
	cases := map[string]string{
		"2026-06-01 12:34:56":        "2026-06-01T12:34:56Z",
		"2026-06-01 12:34:56.123456": "2026-06-01T12:34:56.123456Z",
		"0000-00-00 00:00:00":        "0000-00-00 00:00:00",
		"2026-06-01T12:34:56Z":       "2026-06-01T12:34:56Z",
	}
	for in, want := range cases {
		if got := formatBinlogUTCTimestamp(in); got != want {
			t.Fatalf("formatBinlogUTCTimestamp(%q) = %q, want %q", in, got, want)
		}
	}

	// 2. parseMySQLColumnTypeMeta parses ENUM (including escaped quotes), SET, and UNSIGNED/ZEROFILL.
	em, ok := parseMySQLColumnTypeMeta("enum('open','it''s','closed')")
	if !ok || !reflect.DeepEqual(em.EnumMembers, []string{"open", "it's", "closed"}) {
		t.Fatalf("unexpected ENUM parse: ok=%v meta=%+v", ok, em)
	}
	sm, ok := parseMySQLColumnTypeMeta("set('read','write','exec')")
	if !ok || !reflect.DeepEqual(sm.SetMembers, []string{"read", "write", "exec"}) {
		t.Fatalf("unexpected SET parse: ok=%v meta=%+v", ok, sm)
	}
	um, ok := parseMySQLColumnTypeMeta("int(10) unsigned zerofill")
	if !ok || !um.Unsigned {
		t.Fatalf("expected Unsigned=true for int(10) unsigned zerofill, got ok=%v meta=%+v", ok, um)
	}

	// 3. binlogRowToMapTypedWithMeta resolves ENUM ordinals, SET bitmasks, UNSIGNED ints (NO_LOG), and TIMESTAMP2 UTC.
	tme := &replication.TableMapEvent{
		ColumnType: []byte{
			mysql.MYSQL_TYPE_TINY,
			mysql.MYSQL_TYPE_LONG,
			mysql.MYSQL_TYPE_ENUM,
			mysql.MYSQL_TYPE_SET,
			mysql.MYSQL_TYPE_TIMESTAMP2,
		},
		// SignednessBitmap deliberately empty (simulating MySQL 5.6/5.7 or MariaDB NO_LOG).
	}
	colMeta := map[int]binlogColMeta{
		0: {Unsigned: true},
		1: {Unsigned: true},
		2: em,
		3: sm,
	}
	cols := []string{"u8", "u32", "status", "perms", "ts"}
	row := []any{int8(-1), int32(-1), int64(2), int64(5), "2026-06-01 08:15:30"}
	got := binlogRowToMapTypedWithMeta(tme, cols, row, nil, colMeta)

	if got["u8"] != int64(255) {
		t.Fatalf("expected UNSIGNED TINYINT -1 -> 255, got %#v", got["u8"])
	}
	if got["u32"] != int64(4294967295) {
		t.Fatalf("expected UNSIGNED INT -1 -> 4294967295, got %#v", got["u32"])
	}
	if got["status"] != "it's" {
		t.Fatalf("expected ENUM ordinal 2 -> \"it's\", got %#v", got["status"])
	}
	if got["perms"] != "read,exec" {
		t.Fatalf("expected SET bitmask 5 -> \"read,exec\", got %#v", got["perms"])
	}
	if got["ts"] != "2026-06-01T08:15:30Z" {
		t.Fatalf("expected TIMESTAMP2 UTC RFC3339, got %#v", got["ts"])
	}
}

func TestRound9_BinlogHotVirtualColsAndColMetaClearedOnDDL(t *testing.T) {
	p := &binlogTxProcessor{
		bizDB: "app",
		columns: map[string][]string{
			"orders": {"id", "note", "status", "vtotal"},
		},
		virtualCols: map[string][]int{
			"orders": {3},
		},
		colMeta: map[string]map[int]binlogColMeta{
			"orders": {
				2: {EnumMembers: []string{"new", "paid"}},
			},
		},
		hotColumns: map[string][]string{
			"orders": {"id", "note", "status", "vtotal"},
		},
		hotVirtualCols: map[string][]int{
			"orders": {3},
		},
		hotColMeta: map[string]map[int]binlogColMeta{
			"orders": {
				2: {EnumMembers: []string{"new", "paid"}},
			},
		},
	}

	if !p.applyColumnDDL("ALTER TABLE orders DROP COLUMN note", "app") {
		t.Fatalf("expected ALTER TABLE DROP COLUMN to be handled")
	}
	if _, leaked := p.hotVirtualCols["orders"]; leaked {
		t.Fatalf("expected hotVirtualCols['orders'] cleared on DDL")
	}
	if _, leaked := p.hotColMeta["orders"]; leaked {
		t.Fatalf("expected hotColMeta['orders'] cleared on DDL")
	}
	if want := []string{"id", "status", "vtotal"}; !reflect.DeepEqual(p.columns["orders"], want) {
		t.Fatalf("columns after DROP COLUMN = %v, want %v", p.columns["orders"], want)
	}
	if want := []int{2}; !reflect.DeepEqual(p.virtualCols["orders"], want) {
		t.Fatalf("virtualCols after DROP COLUMN = %v, want %v", p.virtualCols["orders"], want)
	}
	if got := p.colMeta["orders"][1].EnumMembers; !reflect.DeepEqual(got, []string{"new", "paid"}) {
		t.Fatalf("colMeta index after DROP COLUMN = %+v, want index 1 enum", p.colMeta["orders"])
	}
}

func TestRound9_WatermarkPollEvictsDeletedPKsWhenOtherRowsChange(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "r9_wm_evict.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, `CREATE TABLE items (id TEXT PRIMARY KEY, val TEXT, updated_at TEXT)`); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, `INSERT INTO items (id, val, updated_at) VALUES ('A', 'v1', '2026-01-01'), ('B', 'v1', '2026-01-01')`); err != nil {
		t.Fatal(err)
	}

	wm := NewWatermarkPollCapture("updated_at")
	activeRules := []*rules.SyncRule{{ID: "r1", TableName: "items", PrimaryKey: "id", Enabled: true}}
	if err := wm.Configure(ctx, db, activeRules); err != nil {
		t.Fatal(err)
	}

	// Poll 1 + Ack 1 seeds snapshot {A, B}.
	c1, err := wm.Poll(ctx, db, 100)
	if err != nil || len(c1) != 2 {
		t.Fatalf("Poll 1: len=%d err=%v", len(c1), err)
	}
	if err := wm.Ack(ctx, db, c1[len(c1)-1].RawID); err != nil {
		t.Fatal(err)
	}

	// Simultaneously DELETE A and UPDATE B in the same poll cycle.
	if err := db.ExecDDL(ctx, `DELETE FROM items WHERE id = 'A'; UPDATE items SET val = 'v2', updated_at = '2026-01-02' WHERE id = 'B'`); err != nil {
		t.Fatal(err)
	}

	c2, err := wm.Poll(ctx, db, 100)
	if err != nil {
		t.Fatalf("Poll 2: %v", err)
	}
	if len(c2) != 1 || c2[0].PKValue != "B" || c2[0].Op != "UPDATE" {
		t.Fatalf("Poll 2 expected single UPDATE for B, got %+v", c2)
	}
	if err := wm.Ack(ctx, db, c2[len(c2)-1].RawID); err != nil {
		t.Fatal(err)
	}

	// Verify deleted PK 'A' was evicted from confirmedSnapshot even though 'B' changed in the same sweep!
	wm.mu.Lock()
	_, stillPresent := wm.confirmedSnapshot["items"]["A"]
	wm.mu.Unlock()
	if stillPresent {
		t.Fatalf("expected deleted PK 'A' to be evicted from confirmedSnapshot after full sweep + Ack")
	}

	// Re-inserting 'A' with its ORIGINAL values must now be detected as a fresh INSERT (proving eviction persisted).
	if err := db.ExecDDL(ctx, `INSERT INTO items (id, val, updated_at) VALUES ('A', 'v1', '2026-01-01')`); err != nil {
		t.Fatal(err)
	}
	c3, err := wm.Poll(ctx, db, 100)
	if err != nil {
		t.Fatalf("Poll 3: %v", err)
	}
	if len(c3) != 1 || c3[0].PKValue != "A" || c3[0].Op != "INSERT" {
		t.Fatalf("Poll 3 expected fresh INSERT for re-inserted 'A', got %+v", c3)
	}
}
