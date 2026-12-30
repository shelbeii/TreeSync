package storage

import (
	"context"
	"encoding/base64"
	"path/filepath"
	"strings"
	"testing"
)

func TestRound5_ValidateMySQLEnumRejectsBackslashInjection(t *testing.T) {
	// Classic NO_BACKSLASH_ESCAPES DDL injection attempt MUST be rejected!
	evil := `enum('a\') , evil INT, y ENUM(', 'b')`
	if _, ok := validateMySQLEnumOrSet(evil); ok {
		t.Fatalf("expected backslash-laden ENUM to be rejected, but it passed!")
	}
	// Legitimate ANSI doubled-quote ENUM passes
	good := `enum('active', 'o''clock', 'closed')`
	out, ok := validateMySQLEnumOrSet(good)
	if !ok || !strings.HasPrefix(out, "ENUM(") {
		t.Fatalf("expected valid ANSI ENUM to pass, got ok=%v out=%q", ok, out)
	}
	// PG comment literal with backslash uses dollar-quoting (safe under standard_conforming_strings=off)
	pgLit := quotePGCommentLiteral(`path\to\file's`)
	if !strings.HasPrefix(pgLit, "$ts_c") || !strings.HasSuffix(pgLit, "$") {
		t.Fatalf("expected dollar-quoted PG comment for backslash input, got %q", pgLit)
	}
}

func TestRound5_SQLiteLeaseIncrementsTermOnSameHolderPostExpiry(t *testing.T) {
	ctx := context.Background()
	db, err := NewSQLiteAdapter(filepath.Join(t.TempDir(), "lease.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}

	// 1. Acquire at t=1000 with TTL=5000 -> term=1, expires=6000
	acq, term1, err := db.TryAcquireOrRenewLeaseAt(ctx, "node-a", "holder-A", 1000, 5000)
	if err != nil || !acq || term1 != 1 {
		t.Fatalf("initial acquire: acq=%t term=%d err=%v", acq, term1, err)
	}
	// 2. Unexpired renewal by same holder at t=3000 -> term stays 1!
	acq, term2, err := db.TryAcquireOrRenewLeaseAt(ctx, "node-a", "holder-A", 3000, 5000)
	if err != nil || !acq || term2 != 1 {
		t.Fatalf("unexpired renewal should keep term=1: acq=%t term=%d err=%v", acq, term2, err)
	}
	// 3. Lease expires (expires=8000). Same holder re-acquires AFTER expiry at t=9000 -> MUST increment term to 2!
	acq, term3, err := db.TryAcquireOrRenewLeaseAt(ctx, "node-a", "holder-A", 9000, 5000)
	if err != nil || !acq || term3 != 2 {
		t.Fatalf("post-expiry same-holder re-acquire MUST increment term to 2, got acq=%t term=%d err=%v", acq, term3, err)
	}
}

func TestRound5_SQLiteBlobPK_GetAndDirectDeleteWork(t *testing.T) {
	ctx := context.Background()
	db, err := NewSQLiteAdapter(filepath.Join(t.TempDir(), "blobpk.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, `CREATE TABLE bin_items (id BLOB PRIMARY KEY, label TEXT)`); err != nil {
		t.Fatal(err)
	}
	rawKey := []byte{0x00, 0x01, 0xfe, 0xff}
	wirePK := "base64:type252:" + base64.StdEncoding.EncodeToString(rawKey)
	if err := db.DirectUpsertRow(ctx, "bin_items", "id", map[string]any{"id": wirePK, "label": "alpha"}); err != nil {
		t.Fatalf("DirectUpsertRow: %v", err)
	}

	got, err := db.GetRowByPK(ctx, "bin_items", "id", wirePK)
	if err != nil || got == nil || got["label"] != "alpha" {
		t.Fatalf("GetRowByPK(BLOB) failed: row=%v err=%v", got, err)
	}
	if err := db.DirectDeleteRow(ctx, "bin_items", "id", wirePK); err != nil {
		t.Fatalf("DirectDeleteRow(BLOB): %v", err)
	}
	after, err := db.GetRowByPK(ctx, "bin_items", "id", wirePK)
	if err != nil || after != nil {
		t.Fatalf("expected BLOB row deleted, still got row=%v err=%v", after, err)
	}
}

func TestRound5_DDL_TimeBitPrecisionAndSQLiteAlterDefault(t *testing.T) {
	if lt, maxLen, _, _ := ClassifyRawSQLType("time(3)"); lt != LogicalString || maxLen < 16 {
		t.Fatalf("TIME(3) should not truncate to VARCHAR(3): got lt=%s maxLen=%d", lt, maxLen)
	}
	if lt, maxLen, _, _ := ClassifyRawSQLType("bit(1)"); lt != LogicalString || maxLen < 16 {
		t.Fatalf("BIT(1) should not truncate to VARCHAR(1): got lt=%s maxLen=%d", lt, maxLen)
	}

	// SQLite ALTER TABLE ADD COLUMN must never emit illegal DEFAULT CURRENT_TIMESTAMP
	ddl, err := BuildSQLiteAddColumnDDL("orders", ColumnSchema{
		Name:        "created_at",
		LogicalType: LogicalDateTime,
		Nullable:    false,
		DefaultVal:  "CURRENT_TIMESTAMP",
	})
	if err != nil {
		t.Fatalf("BuildSQLiteAddColumnDDL: %v", err)
	}
	if strings.Contains(strings.ToUpper(ddl), "CURRENT_TIMESTAMP") {
		t.Fatalf("SQLite ALTER ADD COLUMN emitted illegal non-constant default: %s", ddl)
	}

	// MySQL DATETIME(3) column aligns ON UPDATE CURRENT_TIMESTAMP -> CURRENT_TIMESTAMP(3)
	info := MySQLServerInfo{SupportsLargePrefix: true, SupportsJSONObject: true}
	myDDL, err := BuildMySQLAddColumnDDLWithSource(info, "mysql", "orders", ColumnSchema{
		Name:        "updated_at",
		LogicalType: LogicalDateTime,
		RawType:     "datetime(3)",
		Nullable:    false,
		DefaultVal:  "CURRENT_TIMESTAMP",
		OnUpdate:    "CURRENT_TIMESTAMP",
	})
	if err != nil {
		t.Fatalf("BuildMySQLAddColumnDDLWithSource: %v", err)
	}
	if !strings.Contains(myDDL, "DEFAULT CURRENT_TIMESTAMP(3)") || !strings.Contains(myDDL, "ON UPDATE CURRENT_TIMESTAMP(3)") {
		t.Fatalf("expected FSP-aligned CURRENT_TIMESTAMP(3) in MySQL DDL, got: %s", myDDL)
	}
}
