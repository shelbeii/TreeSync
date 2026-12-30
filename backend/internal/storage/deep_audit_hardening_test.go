package storage

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/treesync/treesync/internal/rules"
)

func TestDeepAudit_PostgresTriggerSecurityDefinerAndLongIdentifier(t *testing.T) {
	longTable := "biz_very_long_enterprise_warehouse_settlement_ledger_table_name_2026_v2"
	ddls := BuildPostgresTriggerDDLs(longTable, "id", "public", "treesync_meta", DefaultPostgresServerInfo())
	joined := strings.Join(ddls, "\n")

	if !strings.Contains(joined, "SECURITY DEFINER SET search_path = pg_catalog") {
		t.Fatalf("expected SECURITY DEFINER SET search_path = pg_catalog in PG trigger function DDL:\n%s", joined)
	}
	fnName := pgTriggerFuncName(longTable)
	trName := pgTriggerName(longTable)
	if len(fnName) > 63 || len(trName) > 63 {
		t.Fatalf("PG trigger/function identifier exceeded 63 bytes: fn=%d(%s) tr=%d(%s)", len(fnName), fnName, len(trName), trName)
	}
	if fnName != pgTriggerFuncName(longTable) || trName != pgTriggerName(longTable) {
		t.Fatal("PG long identifier naming must be deterministic")
	}
}

func TestDeepAudit_MySQLLongTriggerNamesAndBangLikeEscape(t *testing.T) {
	longTable := "biz_very_long_enterprise_warehouse_settlement_ledger_table_name_2026_v2"
	ins, _ := mysqlTriggerNames(longTable, "ins")
	upd, _ := mysqlTriggerNames(longTable, "upd")
	del, _ := mysqlTriggerNames(longTable, "del")
	for _, name := range []string{ins, upd, del} {
		if len(name) > 64 {
			t.Fatalf("MySQL trigger name exceeded 64 chars: len=%d name=%s", len(name), name)
		}
	}
	if ins == upd || upd == del || ins == del {
		t.Fatalf("MySQL trigger names collided: %q %q %q", ins, upd, del)
	}
	escaped := EscapeLikePatternBang(`100%_test!ok`)
	if escaped != `%100!%!_test!!ok%` {
		t.Fatalf("EscapeLikePatternBang = %q, want %q", escaped, `%100!%!_test!!ok%`)
	}
}

func TestDeepAudit_SQLiteWideTableAndBlobTriggerSafe(t *testing.T) {
	ctx := context.Background()
	db, err := NewSQLiteAdapter(filepath.Join(t.TempDir(), "wide_blob.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	// Create a 55-column table (>48 json_object chunk threshold!) including a BLOB column
	cols := []string{"id TEXT PRIMARY KEY", "bin_data BLOB"}
	for i := 1; i <= 53; i++ {
		cols = append(cols, fmt.Sprintf("c%02d TEXT DEFAULT ''", i))
	}
	ddl := fmt.Sprintf("CREATE TABLE wide_blob_tbl (%s)", strings.Join(cols, ", "))
	if err := db.ExecDDL(ctx, ddl); err != nil {
		t.Fatalf("create wide table: %v", err)
	}
	if err := db.EnsureTriggers(ctx, &rules.SyncRule{TableName: "wide_blob_tbl", PrimaryKey: "id", Enabled: true}); err != nil {
		t.Fatalf("EnsureTriggers on 55-column BLOB table failed: %v", err)
	}

	rawBytes := []byte{0x00, 0x01, 0xfe, 0xff, 'A', 'B'}
	if err := db.DirectUpsertRow(ctx, "wide_blob_tbl", "id", map[string]any{
		"id":       "W-1",
		"bin_data": rawBytes,
		"c01":      "hello",
		"c53":      "tail-val",
	}); err != nil {
		t.Fatalf("insert wide row with BLOB failed: %v", err)
	}

	captured, err := db.FetchRawChanges(ctx, 0, 10)
	if err != nil || len(captured) != 1 {
		t.Fatalf("FetchRawChanges expected 1 row, got len=%d err=%v", len(captured), err)
	}
	if captured[0].AfterData["c53"] != "tail-val" {
		t.Fatalf("expected chunked json_patch to capture 55th col c53='tail-val', got %v", captured[0].AfterData["c53"])
	}
	wireBlob, ok := captured[0].AfterData["bin_data"].(string)
	if !ok || !strings.HasPrefix(wireBlob, "hex:sqlite:") {
		t.Fatalf("expected BLOB column captured as hex:sqlite: wire value, got %#v", captured[0].AfterData["bin_data"])
	}
	decoded, wasWire := decodeBinaryWireValue(wireBlob)
	if !wasWire || string(decoded) != string(rawBytes) {
		t.Fatalf("decodeBinaryWireValue round-trip mismatch: ok=%v got=%x want=%x", wasWire, decoded, rawBytes)
	}
}
