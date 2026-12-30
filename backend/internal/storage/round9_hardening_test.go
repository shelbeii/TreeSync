package storage

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/treesync/treesync/internal/rules"
)

func TestRound9_CaseInsensitiveAndMissingPKDedupAndMapping(t *testing.T) {
	// 1. Case-mismatched PK ("ID" vs "id") must keep all distinct rows, keep latest duplicate, and sort numerically.
	rows := []map[string]any{
		{"id": int64(30), "name": "thirty"},
		{"id": int64(10), "name": "ten"},
		{"id": int64(20), "name": "old-twenty"},
		{"ID": int64(20), "name": "new-twenty"},
	}
	got := dedupAndSortRowsByPK(rows, []string{"ID"})
	if len(got) != 3 {
		t.Fatalf("expected 3 deduplicated rows, got %d: %#v", len(got), got)
	}
	if v, _ := LookupRowField(got[0], "id"); v != int64(10) {
		t.Fatalf("expected row[0] id=10, got %v", v)
	}
	if got[1]["name"] != "new-twenty" {
		t.Fatalf("expected row[1] to retain latest duplicate 'new-twenty', got %v", got[1]["name"])
	}
	if v, _ := LookupRowField(got[2], "id"); v != int64(30) {
		t.Fatalf("expected row[2] id=30, got %v", v)
	}

	// 2. Rows with missing PK fields must NEVER coalesce under "" and silently drop N-1 rows.
	missingRows := []map[string]any{
		{"name": "a"},
		{"name": "b"},
		{"name": "c"},
	}
	gotMissing := dedupAndSortRowsByPK(missingRows, []string{"id"})
	if len(gotMissing) != 3 {
		t.Fatalf("expected all 3 missing-PK rows preserved, got %d", len(gotMissing))
	}

	// 3. mapBatchFetchedRows must match case-mismatched PKs AND cross-DB binary PK encodings.
	fetched := []map[string]any{
		{"id": int64(42), "v": "case-ok"},
		{"id": []byte{0x01, 0x02, 0x03}, "v": "bin-ok"},
	}
	for _, binKey := range []string{"base64:type252:AQID", "hex:sqlite:010203", `\x010203`} {
		out := make(map[string]map[string]any)
		mapBatchFetchedRows([]string{"42", binKey}, "ID", fetched, out)
		if out["42"] == nil || out["42"]["v"] != "case-ok" {
			t.Fatalf("expected case-mismatched PK '42' to resolve, got %#v", out["42"])
		}
		if out[binKey] == nil || out[binKey]["v"] != "bin-ok" {
			t.Fatalf("expected binary PK key %q to match []byte{1,2,3}, got %#v", binKey, out[binKey])
		}
	}

	// 4. FormatRowPK must resolve PK column case-insensitively.
	if pk := FormatRowPK(map[string]any{"tenant_id": "t1", "order_id": int64(7)}, []string{"TENANT_ID", "ORDER_ID"}); pk != EncodePKValues([]string{"t1", "7"}) {
		t.Fatalf("FormatRowPK case-insensitive mismatch: got %q", pk)
	}
}

func TestRound9_BinaryPKTriggersAndZerofillMySQLType(t *testing.T) {
	// 1. MySQL trigger on BINARY(16) PK must encode PK via TO_BASE64 (avoiding Error 1366 on utf8mb4 _sync_raw_capture.pk_value).
	ddls := BuildMySQLTriggerDDLsForInfo("uuids", "id", "", []ColumnInfo{
		{Name: "id", DataType: "binary"},
		{Name: "title", DataType: "varchar"},
	}, DefaultMySQLServerInfo())
	if len(ddls) == 0 {
		t.Fatalf("expected MySQL trigger DDLs")
	}
	joined := strings.Join(ddls, "\n")
	if !strings.Contains(joined, "base64:type252:") || !strings.Contains(joined, "TO_BASE64") {
		t.Fatalf("expected BINARY PK trigger DDL to use base64:type252: + TO_BASE64, got:\n%s", joined)
	}

	// 2. SQLite trigger PK expression must encode BLOB PKs as hex:sqlite: without corrupting UTF-8.
	expr := sqlitePKExpr("NEW", []string{"id"})
	if !strings.Contains(expr, "typeof(") || !strings.Contains(expr, "'hex:sqlite:'") {
		t.Fatalf("expected sqlitePKExpr to guard typeof(blob) with hex:sqlite:, got %q", expr)
	}

	// 3. sanitizeMySQLNativeType must preserve UNSIGNED while stripping ZEROFILL.
	gotType, ok := sanitizeMySQLNativeType(DefaultMySQLServerInfo(), "mysql", ColumnSchema{
		Name:        "code",
		RawType:     "int(10) unsigned zerofill",
		LogicalType: LogicalInt,
	}, false, false, 1)
	if !ok {
		t.Fatalf("expected sanitizeMySQLNativeType to accept int(10) unsigned zerofill")
	}
	if !strings.Contains(strings.ToUpper(gotType), "UNSIGNED") {
		t.Fatalf("expected UNSIGNED preserved on zerofill integer, got %q", gotType)
	}
	if strings.Contains(strings.ToUpper(gotType), "ZEROFILL") {
		t.Fatalf("expected deprecated ZEROFILL stripped, got %q", gotType)
	}
}

func TestRound9_PostgresGeneratedAlwaysIdentityAndCanonicalChunkDedup(t *testing.T) {
	// 1. Single-row upsert SQL emits OVERRIDING SYSTEM VALUE iff overridingSystem is true.
	withOverride := buildPostgresUpsertSQL("public", "items", "id", []string{"id", "name"}, true)
	if !strings.Contains(withOverride, "OVERRIDING SYSTEM VALUE") {
		t.Fatalf("expected OVERRIDING SYSTEM VALUE in single-row PG upsert, got: %s", withOverride)
	}
	withoutOverride := buildPostgresUpsertSQL("public", "items", "id", []string{"id", "name"}, false)
	if strings.Contains(withoutOverride, "OVERRIDING SYSTEM VALUE") {
		t.Fatalf("unexpected OVERRIDING SYSTEM VALUE when overridingSystem=false: %s", withoutOverride)
	}

	// 2. Multi-row INSERT emits OVERRIDING SYSTEM VALUE iff sentinel key marks an inserted column ALWAYS.
	rows := []map[string]any{{"id": int64(1), "name": "a"}}
	sqlAlways, _ := pgBuildMultiRowInsert(`"public"."items"`, []string{"id", "name"}, rows, map[string]string{
		"id":                "bigint",
		"name":              "text",
		"\x00pg_always_id:id": "ALWAYS",
	})
	if !strings.Contains(sqlAlways, "OVERRIDING SYSTEM VALUE") {
		t.Fatalf("expected OVERRIDING SYSTEM VALUE in multi-row PG insert, got: %s", sqlAlways)
	}
	sqlNormal, _ := pgBuildMultiRowInsert(`"public"."items"`, []string{"id", "name"}, rows, map[string]string{
		"id":   "bigint",
		"name": "text",
	})
	if strings.Contains(sqlNormal, "OVERRIDING SYSTEM VALUE") {
		t.Fatalf("unexpected OVERRIDING SYSTEM VALUE in normal multi-row PG insert: %s", sqlNormal)
	}

	// 3. normalizeBatchPKLookupKey canonicalizes equivalent UUID / NUMERIC spellings to prevent PG SQLSTATE 21000.
	if normalizeBatchPKLookupKey("550E8400-E29B-41D4-A716-446655440000") != normalizeBatchPKLookupKey("550e8400-e29b-41d4-a716-446655440000") {
		t.Fatalf("expected uppercase and lowercase UUIDs to share canonical lookup key")
	}
	if normalizeBatchPKLookupKey("10.50") != normalizeBatchPKLookupKey("10.5") {
		t.Fatalf("expected equivalent decimal PKs 10.50 and 10.5 to share canonical lookup key")
	}
}

func TestRound9_SQLiteBusyTimeoutFirstAndImmediateTxLock(t *testing.T) {
	ctx := context.Background()
	db, err := NewSQLiteAdapter(filepath.Join(t.TempDir(), "r9_sqlite_pragmas.db"))
	if err != nil {
		t.Fatalf("NewSQLiteAdapter: %v", err)
	}
	defer db.Close()

	busyIdx := strings.Index(db.dsn, "busy_timeout(10000)")
	vacIdx := strings.Index(db.dsn, "auto_vacuum(INCREMENTAL)")
	walIdx := strings.Index(db.dsn, "journal_mode(WAL)")
	if busyIdx < 0 || vacIdx < 0 || walIdx < 0 {
		t.Fatalf("expected busy_timeout, auto_vacuum, journal_mode in DSN, got %q", db.dsn)
	}
	if !(busyIdx < vacIdx && vacIdx < walIdx) {
		t.Fatalf("expected busy_timeout < auto_vacuum < journal_mode order in DSN, got %q", db.dsn)
	}
	if !strings.Contains(strings.ToLower(db.dsn), "_txlock=immediate") {
		t.Fatalf("expected _txlock=immediate in SQLite DSN, got %q", db.dsn)
	}

	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatalf("InitSystemTables: %v", err)
	}
	if err := db.ExecDDL(ctx, `CREATE TABLE docs (id TEXT PRIMARY KEY, body TEXT)`); err != nil {
		t.Fatalf("ExecDDL: %v", err)
	}
	if err := db.ExecDDL(ctx, `INSERT INTO docs (id, body) VALUES ('d1', 'ok')`); err != nil {
		t.Fatalf("ExecDDL insert: %v", err)
	}
	// Nil rule must return a clean error rather than panicking.
	if _, err := OpenAuditSnapshot(ctx, db, nil); err == nil {
		t.Fatalf("expected error on nil rule for OpenAuditSnapshot")
	}
	// Read-only audit snapshot must still work seamlessly with _txlock=immediate configured on DSN.
	snap, err := OpenAuditSnapshot(ctx, db, &rules.SyncRule{TableName: "docs", PrimaryKey: "id"})
	if err != nil {
		t.Fatalf("OpenAuditSnapshot: %v", err)
	}
	defer snap.Close()
	page, err := snap.ReadPage(ctx, "docs", "", 10)
	if err != nil || len(page) != 1 {
		t.Fatalf("ReadPage failed: len=%d err=%v", len(page), err)
	}
}
