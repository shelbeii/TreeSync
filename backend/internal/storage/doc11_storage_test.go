package storage

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestDoc11_CoerceMySQLValueForTypeInLoc(t *testing.T) {
	const isoInput = "2026-12-01T08:00:00+08:00"
	const isoFrac = "2026-12-01T08:00:00.123456+08:00"
	const isoEarly = "2026-12-01T01:30:00+08:00"
	shanghai := time.FixedZone("Asia/Shanghai", 8*3600)

	// 1. Text / VARCHAR / JSON / Bytes / unknown types MUST preserve strings byte-for-byte.
	for _, rawType := range []string{"varchar(64)", "varchar", "char(32)", "text", "longtext", "json", "blob", ""} {
		got := CoerceMySQLValueForTypeInLoc(isoInput, rawType, time.UTC)
		if got != isoInput {
			t.Fatalf("rawType=%q mutated string: got %#v, want %#v", rawType, got, isoInput)
		}
		gotDefault := CoerceMySQLValueForType(isoInput, rawType)
		if gotDefault != isoInput {
			t.Fatalf("CoerceMySQLValueForType(%q) mutated string: got %#v, want %#v", rawType, gotDefault, isoInput)
		}
	}

	// 2. DATETIME / TIMESTAMP convert RFC3339 according to target location (UTC default or configured loc).
	for _, rawType := range []string{"datetime", "datetime(6)", "timestamp", "timestamp(3)"} {
		if got := CoerceMySQLValueForTypeInLoc(isoInput, rawType, time.UTC); got != "2026-12-01 00:00:00" {
			t.Fatalf("UTC %s: got %#v, want 2026-12-01 00:00:00", rawType, got)
		}
		if got := CoerceMySQLValueForTypeInLoc(isoInput, rawType, shanghai); got != "2026-12-01 08:00:00" {
			t.Fatalf("Asia/Shanghai %s: got %#v, want 2026-12-01 08:00:00", rawType, got)
		}
		if got := CoerceMySQLValueForTypeInLoc(isoFrac, rawType, time.UTC); got != "2026-12-01 00:00:00.123456" {
			t.Fatalf("UTC fractional %s: got %#v, want 2026-12-01 00:00:00.123456", rawType, got)
		}
	}

	// 3. DATE respects target location when timezone offset crosses midnight.
	if got := CoerceMySQLValueForTypeInLoc(isoEarly, "date", time.UTC); got != "2026-11-30" {
		t.Fatalf("UTC date: got %#v, want 2026-11-30", got)
	}
	if got := CoerceMySQLValueForTypeInLoc(isoEarly, "date", shanghai); got != "2026-12-01" {
		t.Fatalf("Asia/Shanghai date: got %#v, want 2026-12-01", got)
	}

	// 4. json.Number for DECIMAL must stay an exact string without float64 precision loss.
	const decStr = "123456789012.345678"
	if got := CoerceMySQLValueForTypeInLoc(json.Number(decStr), "decimal(18,6)", time.UTC); got != decStr {
		t.Fatalf("decimal json.Number: got %#v, want %q", got, decStr)
	}
}

func TestDoc11_DiffTableSchemaNarrowingChecks(t *testing.T) {
	t.Run("decimal integer and scale narrowing", func(t *testing.T) {
		src := &TableSchema{
			TableName:   "biz_orders",
			PrimaryKeys: []string{"id"},
			Columns: []ColumnSchema{
				{Name: "id", LogicalType: LogicalString, MaxLen: 64, Nullable: false},
				{Name: "amount", LogicalType: LogicalDecimal, RawType: "decimal(18,6)", Precision: 18, Scale: 6, Nullable: false},
			},
		}
		dst := &TableSchema{
			TableName:   "biz_orders",
			PrimaryKeys: []string{"id"},
			Columns: []ColumnSchema{
				{Name: "id", LogicalType: LogicalString, MaxLen: 64, Nullable: false},
				{Name: "amount", LogicalType: LogicalDecimal, RawType: "decimal(10,2)", Precision: 10, Scale: 2, Nullable: false},
			},
		}
		diff := DiffTableSchema(src, dst)
		if !diff.HasNarrowingRisks() {
			t.Fatalf("expected HasNarrowingRisks=true, diff=%+v", diff)
		}
		kinds := map[string]bool{}
		for _, issue := range diff.ColumnIssues {
			kinds[issue.Kind] = true
		}
		if !kinds["decimal_integer_digits_narrowing"] || !kinds["decimal_scale_narrowing"] {
			t.Fatalf("expected decimal integer & scale narrowing issues, got %+v", diff.ColumnIssues)
		}
		if len(diff.UnsafeChanges) == 0 {
			t.Fatalf("expected UnsafeChanges populated for narrowing risks, diff=%+v", diff)
		}
	})

	t.Run("unconstrained postgres numeric to bounded decimal", func(t *testing.T) {
		src := &TableSchema{
			TableName:   "biz_ledger",
			PrimaryKeys: []string{"id"},
			Columns: []ColumnSchema{
				{Name: "id", LogicalType: LogicalString, MaxLen: 64},
				{Name: "total", LogicalType: LogicalDecimal, RawType: "numeric", Precision: 0, Scale: 0},
			},
		}
		dst := &TableSchema{
			TableName:   "biz_ledger",
			PrimaryKeys: []string{"id"},
			Columns: []ColumnSchema{
				{Name: "id", LogicalType: LogicalString, MaxLen: 64},
				{Name: "total", LogicalType: LogicalDecimal, RawType: "decimal(10,2)", Precision: 10, Scale: 2},
			},
		}
		diff := DiffTableSchema(src, dst)
		if !diff.HasNarrowingRisks() {
			t.Fatalf("expected narrowing risk for unconstrained numeric -> decimal(10,2), diff=%+v", diff)
		}
		found := false
		for _, issue := range diff.ColumnIssues {
			if issue.Kind == "decimal_precision_narrowing" {
				found = true
			}
		}
		if !found {
			t.Fatalf("expected decimal_precision_narrowing, got %+v", diff.ColumnIssues)
		}
	})

	t.Run("string integer nullability and type mismatch narrowing", func(t *testing.T) {
		src := &TableSchema{
			TableName:   "biz_items",
			PrimaryKeys: []string{"id"},
			Columns: []ColumnSchema{
				{Name: "id", LogicalType: LogicalBigInt, RawType: "bigint", Nullable: false},
				{Name: "title", LogicalType: LogicalString, RawType: "varchar(255)", MaxLen: 255, Nullable: true},
				{Name: "body", LogicalType: LogicalText, RawType: "text", Nullable: true},
				{Name: "code", LogicalType: LogicalString, RawType: "varchar(32)", MaxLen: 32, Nullable: false},
			},
		}
		dst := &TableSchema{
			TableName:   "biz_items",
			PrimaryKeys: []string{"id"},
			Columns: []ColumnSchema{
				{Name: "id", LogicalType: LogicalInt, RawType: "int", Nullable: false},
				{Name: "title", LogicalType: LogicalString, RawType: "varchar(64)", MaxLen: 64, Nullable: false},
				{Name: "body", LogicalType: LogicalString, RawType: "varchar(64)", MaxLen: 64, Nullable: true},
				{Name: "code", LogicalType: LogicalInt, RawType: "int", Nullable: false},
			},
		}
		diff := DiffTableSchema(src, dst)
		if !diff.HasNarrowingRisks() {
			t.Fatalf("expected narrowing risks, diff=%+v", diff)
		}
		kinds := map[string]bool{}
		for _, issue := range diff.ColumnIssues {
			kinds[issue.ColumnName+":"+issue.Kind] = true
		}
		for _, want := range []string{
			"id:integer_width_narrowing",
			"title:string_length_narrowing",
			"title:nullability_narrowing",
			"body:string_length_narrowing",
			"code:type_mismatch",
		} {
			if !kinds[want] {
				t.Fatalf("missing expected issue %q in %+v", want, diff.ColumnIssues)
			}
		}
	})

	t.Run("safe widenings emit zero issues", func(t *testing.T) {
		src := &TableSchema{
			TableName:   "biz_safe",
			PrimaryKeys: []string{"id"},
			Columns: []ColumnSchema{
				{Name: "id", LogicalType: LogicalInt, Nullable: false},
				{Name: "name", LogicalType: LogicalString, MaxLen: 64, Nullable: false},
				{Name: "amount", LogicalType: LogicalDecimal, Precision: 10, Scale: 2, Nullable: false},
			},
		}
		dst := &TableSchema{
			TableName:   "biz_safe",
			PrimaryKeys: []string{"id"},
			Columns: []ColumnSchema{
				{Name: "id", LogicalType: LogicalBigInt, Nullable: true},
				{Name: "name", LogicalType: LogicalText, Nullable: true},
				{Name: "amount", LogicalType: LogicalDecimal, Precision: 18, Scale: 6, Nullable: true},
			},
		}
		diff := DiffTableSchema(src, dst)
		if diff.HasNarrowingRisks() || len(diff.ColumnIssues) != 0 || len(diff.UnsafeChanges) != 0 {
			t.Fatalf("safe widenings should have zero narrowing issues, got %+v", diff)
		}
	})
}

func TestDoc11_MySQLTriggerCapabilityMatrix(t *testing.T) {
	cases := []struct {
		raw       string
		flavor    MySQLFlavor
		multi     bool
		orReplace bool
	}{
		{"5.6.51", FlavorMySQL, false, false},
		{"5.7.1", FlavorMySQL, false, false},
		{"5.7.2", FlavorMySQL, true, false},
		{"5.7.44-log", FlavorMySQL, true, false},
		{"8.0.36-28", FlavorMySQL, true, false},
		{"8.4.3", FlavorMySQL, true, false},
		{"9.1.0", FlavorMySQL, true, false},
		{"10.1.3-MariaDB", FlavorMariaDB, false, false},
		{"10.1.4-MariaDB", FlavorMariaDB, false, true},
		{"5.5.5-10.2.3-MariaDB-ubu2204", FlavorMariaDB, true, true},
		{"11.4.2-MariaDB", FlavorMariaDB, true, true},
	}
	for _, tc := range cases {
		got := ParseMySQLVersion(tc.raw)
		if got.Flavor != tc.flavor || got.SupportsMultiTriggers != tc.multi || got.SupportsCreateOrReplaceTrigger != tc.orReplace {
			t.Fatalf("ParseMySQLVersion(%q) = {Flavor:%s Multi:%v OrReplace:%v}, want {Flavor:%s Multi:%v OrReplace:%v}",
				tc.raw, got.Flavor, got.SupportsMultiTriggers, got.SupportsCreateOrReplaceTrigger,
				tc.flavor, tc.multi, tc.orReplace)
		}
	}
	// Verify default server info has MySQL 8+ multi-trigger support enabled.
	def := DefaultMySQLServerInfo()
	if !def.SupportsMultiTriggers || def.SupportsCreateOrReplaceTrigger || !strings.HasPrefix(def.RawVersion, "8.") {
		t.Fatalf("unexpected DefaultMySQLServerInfo: %+v", def)
	}
}
