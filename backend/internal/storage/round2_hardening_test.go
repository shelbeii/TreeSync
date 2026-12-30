package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/rules"
)

func TestSQLiteWideTableTriggerPreservesNullColsBeyond48AndTextLiteralSafety(t *testing.T) {
	ctx := context.Background()
	db, err := NewSQLiteAdapter(filepath.Join(t.TempDir(), "wide_null.db"))
	if err != nil {
		t.Fatalf("NewSQLiteAdapter: %v", err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatalf("InitSystemTables: %v", err)
	}

	cols := []string{"id TEXT PRIMARY KEY", "raw_bin BLOB", "txt_note TEXT"}
	for i := 3; i < 60; i++ {
		cols = append(cols, fmt.Sprintf("c%02d TEXT", i))
	}
	if err := db.ExecDDL(ctx, fmt.Sprintf("CREATE TABLE wide_nulls (%s)", strings.Join(cols, ", "))); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if err := db.EnsureTriggers(ctx, &rules.SyncRule{TableName: "wide_nulls", PrimaryKey: "id", Enabled: true}); err != nil {
		t.Fatalf("EnsureTriggers: %v", err)
	}

	// Insert row where c55 is NULL, raw_bin has binary wire value, and txt_note contains literal "hex:sqlite:deadbeef"
	row := map[string]any{
		"id":       "w1",
		"raw_bin":  "hex:sqlite:deadbeef",
		"txt_note": "hex:sqlite:deadbeef",
		"c03":      "v3",
		"c54":      "v54",
		"c55":      nil,
	}
	if err := db.DirectUpsertRow(ctx, "wide_nulls", "id", row); err != nil {
		t.Fatalf("DirectUpsertRow: %v", err)
	}

	captured, err := db.FetchRawChanges(ctx, 0, 10)
	if err != nil || len(captured) != 1 {
		t.Fatalf("FetchRawChanges: len=%d err=%v", len(captured), err)
	}
	// Column 55 (>48 threshold!) MUST be explicitly present with nil value (json_patch used to strip it!).
	val55, has55 := captured[0].AfterData["c55"]
	if !has55 || val55 != nil {
		t.Fatalf("expected c55 key to exist with nil value in wide table capture, has55=%v val55=%#v", has55, val55)
	}

	// Read back: txt_note MUST remain the literal TEXT string (NOT coerced into BLOB!),
	// while raw_bin MUST have been stored as real BLOB bytes and scanned back losslessly!
	got, err := db.GetRowByPK(ctx, "wide_nulls", "id", "w1")
	if err != nil || got == nil {
		t.Fatalf("GetRowByPK: got=%v err=%v", got, err)
	}
	if got["txt_note"] != "hex:sqlite:deadbeef" {
		t.Fatalf("expected TEXT column txt_note to stay literal string, got %#v", got["txt_note"])
	}
	binWire, ok := got["raw_bin"].(string)
	if !ok {
		t.Fatalf("expected scanned BLOB column raw_bin to encode as wire string, got %#v", got["raw_bin"])
	}
	decoded, ok := decodeBinaryWireValue(binWire)
	if !ok || !bytes.Equal(decoded, []byte{0xde, 0xad, 0xbe, 0xef}) {
		t.Fatalf("expected raw_bin round-trip deadbeef, ok=%v decoded=%x", ok, decoded)
	}
}

func TestCoerceSQLiteValueForType_HighPrecisionAndBinaryDecoding(t *testing.T) {
	// High-precision >15 digit decimal json.Number must stay string instead of rounding via float64
	bigDec := json.Number("12345678901234567890.12345")
	if got := CoerceSQLiteValueForType(bigDec, "NUMERIC"); got != "12345678901234567890.12345" {
		t.Fatalf("expected exact high-precision string, got %#v", got)
	}
	// PG bytea \x hex wire format decodes on binary column, stays literal on TEXT column
	if b, ok := CoerceSQLiteValueForType(`\xdeadbeef`, "BLOB").([]byte); !ok || !bytes.Equal(b, []byte{0xde, 0xad, 0xbe, 0xef}) {
		t.Fatalf("expected \\xdeadbeef to decode on BLOB column, got %#v", CoerceSQLiteValueForType(`\xdeadbeef`, "BLOB"))
	}
	if s, ok := CoerceSQLiteValueForType(`\xdeadbeef`, "TEXT").(string); !ok || s != `\xdeadbeef` {
		t.Fatalf("expected \\xdeadbeef to remain literal string on TEXT column, got %#v", s)
	}
	// formatMySQLDateTime sub-microsecond must NOT leave trailing dot
	if got := formatMySQLDateTime(time.Date(2026, 6, 1, 12, 0, 0, 500, time.UTC)); got != "2026-06-01 12:00:00" {
		t.Fatalf("expected no trailing dot, got %q", got)
	}
}

func TestBuildPostgresModifyColumnDDL_UnconstrainedNumericAndPhysicalWidenings(t *testing.T) {
	// Unconstrained PG NUMERIC (Precision=0, Scale=0) must stay "NUMERIC", NOT narrow to "NUMERIC(18,4)"
	if got := postgresTypeForLogical(ColumnSchema{LogicalType: LogicalDecimal, Precision: 0, Scale: 0}); got != "NUMERIC" {
		t.Fatalf("expected unconstrained NUMERIC, got %q", got)
	}
	// SMALLINT -> INTEGER widening must emit ALTER COLUMN ... TYPE INTEGER
	stmts, err := BuildPostgresModifyColumnDDL("public", "orders",
		ColumnSchema{Name: "qty", LogicalType: LogicalInt, RawType: "smallint"},
		ColumnSchema{Name: "qty", LogicalType: LogicalInt, RawType: "integer"},
	)
	if err != nil || len(stmts) != 1 || !strings.Contains(stmts[0], "TYPE INTEGER") {
		t.Fatalf("expected SMALLINT->INTEGER ALTER TYPE, got stmts=%v err=%v", stmts, err)
	}
	// REAL -> DOUBLE PRECISION widening must emit ALTER COLUMN ... TYPE DOUBLE PRECISION
	stmtsF, err := BuildPostgresModifyColumnDDL("public", "orders",
		ColumnSchema{Name: "score", LogicalType: LogicalFloat, RawType: "real"},
		ColumnSchema{Name: "score", LogicalType: LogicalFloat, RawType: "double precision"},
	)
	if err != nil || len(stmtsF) != 1 || !strings.Contains(stmtsF[0], "TYPE DOUBLE PRECISION") {
		t.Fatalf("expected REAL->DOUBLE PRECISION ALTER TYPE, got stmts=%v err=%v", stmtsF, err)
	}
}

func TestNormalizeBatchPKLookupKey_StrictDecimalAndAmbiguousGuard(t *testing.T) {
	// Version strings like "v1.0" must NOT be mangled to "v1"
	if got := normalizeBatchPKLookupKey("v1.0"); got != "v1.0" {
		t.Fatalf("expected non-numeric version string v1.0 preserved, got %q", got)
	}
	// Pure decimals still normalize
	if got := normalizeBatchPKLookupKey("12.500"); got != "12.5" {
		t.Fatalf("expected decimal 12.500 -> 12.5, got %q", got)
	}
	// Ambiguous normalized keys ("1.0" and "1.00") must NOT cross-map to each other
	res := make(map[string]map[string]any)
	mapBatchFetchedRows([]string{"1.0", "1.00"}, "id", []map[string]any{{"id": "1"}}, res)
	if _, ok := res["1.0"]; ok {
		t.Fatalf("expected ambiguous normalized fallback skipped, got %+v", res)
	}
}

func TestAuthStore_ConcurrentAdminUpdatesPreserveLastAdminWithoutDeadlock(t *testing.T) {
	ctx := context.Background()
	db, err := NewSQLiteAdapter(filepath.Join(t.TempDir(), "auth_conc.db"))
	if err != nil {
		t.Fatalf("NewSQLiteAdapter: %v", err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatalf("InitSystemTables: %v", err)
	}
	store := NewAuthStore(db)
	a1, err := store.CreateUser(ctx, ConsoleUser{Username: "admin1", PasswordHash: "hash1", Role: RoleAdmin, Enabled: true})
	if err != nil {
		t.Fatalf("create admin1: %v", err)
	}
	a2, err := store.CreateUser(ctx, ConsoleUser{Username: "admin2", PasswordHash: "hash2", Role: RoleAdmin, Enabled: true})
	if err != nil {
		t.Fatalf("create admin2: %v", err)
	}

	var wg sync.WaitGroup
	disabled := false
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = store.UpdateUser(ctx, a1.UserID, UserUpdatePatch{Enabled: &disabled})
	}()
	go func() {
		defer wg.Done()
		_, _ = store.UpdateUser(ctx, a2.UserID, UserUpdatePatch{Enabled: &disabled})
	}()
	wg.Wait()

	users, err := store.ListUsers(ctx, "", "")
	if err != nil {
		t.Fatalf("ListUsers: %v", err)
	}
	enabledAdmins := 0
	for _, u := range users {
		if u.Role == RoleAdmin && u.Enabled {
			enabledAdmins++
		}
	}
	if enabledAdmins < 1 {
		t.Fatalf("expected at least 1 enabled admin preserved under concurrent disables, got %d", enabledAdmins)
	}
}
