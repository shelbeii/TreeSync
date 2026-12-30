package storage

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
)

func TestRound6_SQLiteDecimalTextAndBigIntUnsignedPrecision(t *testing.T) {
	ctx := context.Background()
	srcSchema := &TableSchema{
		TableName:    "ledger_exact",
		SourceDriver: "mysql",
		PrimaryKeys:  []string{"id"},
		Columns: []ColumnSchema{
			{Name: "id", LogicalType: LogicalBigInt, RawType: "bigint unsigned", Nullable: false, AutoInc: true},
			{Name: "amount", LogicalType: LogicalDecimal, RawType: "decimal(24,6)", Precision: 24, Scale: 6, Nullable: false},
		},
	}

	ddls, err := BuildSQLiteCreateTableDDL(srcSchema)
	if err != nil {
		t.Fatalf("BuildSQLiteCreateTableDDL: %v", err)
	}
	if !strings.Contains(ddls[0], `"amount" DECIMAL_TEXT NOT NULL`) {
		t.Fatalf("expected DECIMAL_TEXT column in SQLite DDL, got: %s", ddls[0])
	}
	if strings.Contains(ddls[0], "AUTOINCREMENT") {
		t.Fatalf("BIGINT UNSIGNED mapped to TEXT must not emit invalid AUTOINCREMENT: %s", ddls[0])
	}

	db, err := NewSQLiteAdapter(filepath.Join(t.TempDir(), "exact.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, stmt := range ddls {
		if err := db.ExecDDL(ctx, stmt); err != nil {
			t.Fatalf("exec SQLite DDL %s: %v", stmt, err)
		}
	}

	const exactUint64 = "18446744073709551615"
	const exactDecimal = "123456789012345678.901234"
	if err := db.DirectUpsertRow(ctx, "ledger_exact", "id", map[string]any{
		"id":     exactUint64,
		"amount": exactDecimal,
	}); err != nil {
		t.Fatalf("DirectUpsertRow: %v", err)
	}
	row, err := db.GetRowByPK(ctx, "ledger_exact", "id", exactUint64)
	if err != nil || row == nil {
		t.Fatalf("GetRowByPK: row=%+v err=%v", row, err)
	}
	if row["amount"] != exactDecimal {
		t.Fatalf("SQLite DECIMAL_TEXT lost precision: got %#v, want %q", row["amount"], exactDecimal)
	}

	tgtSchema, err := db.GetTableSchema(ctx, "ledger_exact")
	if err != nil {
		t.Fatal(err)
	}
	if lt, _, _, _ := ClassifyRawSQLType("decimal_text"); lt != LogicalDecimal {
		t.Fatalf("ClassifyRawSQLType(decimal_text) = %s, want LogicalDecimal", lt)
	}
	diff := DiffTableSchema(srcSchema, tgtSchema)
	for _, iss := range diff.ColumnIssues {
		if iss.Kind == "decimal_precision_narrowing" && iss.Severity == "error" {
			t.Fatalf("unexpected false decimal_precision_narrowing error on round-trip SQLite table: %+v", iss)
		}
	}
}

func TestRound6_MySQLCrossDialectDDLAndPGIndexGuards(t *testing.T) {
	mysql8 := DefaultMySQLServerInfo()
	mysql56 := LegacyMySQL56ServerInfo()

	// 1. LogicalBytes PK -> VARBINARY (never LONGBLOB); LogicalString(5000) PK -> VARCHAR(768)/(191) (never TEXT);
	//    DECIMAL(70,35) -> DECIMAL(65,30) (never invalid scale > 30); VARBINARY(1024) PK on MySQL 5.6 -> VARBINARY(767)
	sch := &TableSchema{
		TableName:    "cross_pk_test",
		SourceDriver: "postgres",
		PrimaryKeys:  []string{"bin_pk"},
		Columns: []ColumnSchema{
			{Name: "bin_pk", LogicalType: LogicalBytes, RawType: "bytea", Nullable: false},
			{Name: "wide_fk", LogicalType: LogicalString, RawType: "varchar(5000)", MaxLen: 5000, Nullable: false},
			{Name: "huge_dec", LogicalType: LogicalDecimal, RawType: "numeric(70,35)", Precision: 70, Scale: 35, Nullable: true},
		},
		ForeignKeys: []ForeignKeyRef{
			{ConstraintName: "fk_wide", Columns: []string{"wide_fk"}, RefTable: "other", RefColumns: []string{"id"}},
		},
	}
	ddls8, err := BuildMySQLCreateTableDDL(mysql8, sch)
	if err != nil {
		t.Fatalf("BuildMySQLCreateTableDDL(8.0): %v", err)
	}
	if !strings.Contains(ddls8[0], "`bin_pk` VARBINARY(255)") {
		t.Fatalf("expected VARBINARY PK on MySQL 8, got:\n%s", ddls8[0])
	}
	if !strings.Contains(ddls8[0], "`wide_fk` VARCHAR(768)") {
		t.Fatalf("expected capped VARCHAR(768) indexed FK on MySQL 8, got:\n%s", ddls8[0])
	}
	if !strings.Contains(ddls8[0], "`huge_dec` DECIMAL(65,30)") {
		t.Fatalf("expected clamped DECIMAL(65,30), got:\n%s", ddls8[0])
	}

	schBin56 := &TableSchema{
		TableName:    "bin_pk_56",
		SourceDriver: "mysql",
		PrimaryKeys:  []string{"id"},
		Columns: []ColumnSchema{
			{Name: "id", LogicalType: LogicalBytes, RawType: "varbinary(1024)", MaxLen: 1024, Nullable: false},
		},
	}
	ddls56, err := BuildMySQLCreateTableDDL(mysql56, schBin56)
	if err != nil {
		t.Fatalf("BuildMySQLCreateTableDDL(5.6): %v", err)
	}
	if !strings.Contains(ddls56[0], "`id` VARBINARY(767)") {
		t.Fatalf("expected MySQL 5.6 VARBINARY PK capped to 767, got:\n%s", ddls56[0])
	}

	// 2. NormalizeSafeDefault preserves `::` inside single-quoted string literals while stripping outer PG type casts
	if got := NormalizeSafeDefault("'foo::bar'::character varying", LogicalString); got != "'foo::bar'" {
		t.Fatalf("expected 'foo::bar', got %q", got)
	}
	if got := NormalizeSafeDefault("'ns::key'", LogicalString); got != "'ns::key'" {
		t.Fatalf("expected 'ns::key', got %q", got)
	}

	// 3. BuildPostgresCreateTableDDL skips FULLTEXT / SPATIAL / SubParts / MEDIUMTEXT B-Tree indexes (prevents 2704B SQLSTATE 54000)
	pgSrc := &TableSchema{
		TableName:    "docs",
		SourceDriver: "mysql",
		PrimaryKeys:  []string{"id"},
		Columns: []ColumnSchema{
			{Name: "id", LogicalType: LogicalInt, RawType: "int", Nullable: false},
			{Name: "code", LogicalType: LogicalString, RawType: "varchar(64)", MaxLen: 64, Nullable: false},
			{Name: "body", LogicalType: LogicalText, RawType: "mediumtext", Nullable: true},
		},
		Indexes: []IndexSchema{
			{Name: "idx_code", Columns: []string{"code"}, IndexType: "BTREE"},
			{Name: "ft_body", Columns: []string{"body"}, IndexType: "FULLTEXT"},
			{Name: "idx_body_prefix", Columns: []string{"body"}, IndexType: "BTREE", SubParts: []int{64}},
		},
	}
	pgDDLs, err := BuildPostgresCreateTableDDL("public", pgSrc)
	if err != nil {
		t.Fatal(err)
	}
	joinedPG := strings.Join(pgDDLs, "\n")
	if !strings.Contains(joinedPG, "idx_docs_idx_code") {
		t.Fatalf("expected normal BTREE index on varchar column to be kept:\n%s", joinedPG)
	}
	if strings.Contains(joinedPG, "ft_body") || strings.Contains(joinedPG, "idx_body_prefix") {
		t.Fatalf("expected FULLTEXT and prefix/MEDIUMTEXT indexes to be skipped for PG B-Tree safety:\n%s", joinedPG)
	}

	// 4. PG TIMESTAMP(0) -> TIMESTAMPTZ widening must emit ALTER TYPE
	stmts, err := BuildPostgresModifyColumnDDL(
		"public", "events",
		ColumnSchema{Name: "ts", LogicalType: LogicalDateTime, RawType: "timestamp(0) with time zone", Nullable: true},
		ColumnSchema{Name: "ts", LogicalType: LogicalDateTime, RawType: "datetime(6)", Nullable: true},
	)
	if err != nil || len(stmts) == 0 || !strings.Contains(stmts[0], `ALTER COLUMN "ts" TYPE TIMESTAMPTZ`) {
		t.Fatalf("expected PG timestamp(0) widening to emit ALTER TYPE TIMESTAMPTZ, got stmts=%v err=%v", stmts, err)
	}
}

func TestRound6_BuildMySQLJSONExprBinaryAndControlChars(t *testing.T) {
	cols := []ColumnInfo{
		{Name: "id", DataType: "int"},
		{Name: "raw_bin", DataType: "varbinary"},
		{Name: "flag_bit", DataType: "bit"},
		{Name: "note", DataType: "text"},
	}

	// Legacy MySQL 5.6: TO_BASE64 for binary/bit + NO_BACKSLASH_ESCAPES-safe CHAR(92 USING ascii)
	expr56 := buildMySQLJSONExpr("NEW", cols, LegacyMySQL56ServerInfo())
	if !strings.Contains(expr56, "TO_BASE64(NEW.`raw_bin`)") || !strings.Contains(expr56, "TO_BASE64(NEW.`flag_bit`)") {
		t.Fatalf("MySQL 5.6 trigger must base64-encode binary and bit columns: %s", expr56)
	}
	if !strings.Contains(expr56, "CHAR(92 USING ascii)") {
		t.Fatalf("MySQL 5.6 trigger must use CHAR(92 USING ascii) to resist NO_BACKSLASH_ESCAPES: %s", expr56)
	}

	// MariaDB 11.4 native JSON_OBJECT: must also wrap binary/bit columns in base64:type252:
	exprMaria := buildMySQLJSONExpr("NEW", cols, ParseMySQLVersion("11.4.2-MariaDB"))
	if !strings.Contains(exprMaria, "JSON_OBJECT(") || !strings.Contains(exprMaria, "CONCAT('base64:type252:', REPLACE(REPLACE(TO_BASE64(NEW.`raw_bin`)") {
		t.Fatalf("MariaDB JSON_OBJECT trigger must base64-encode binary columns: %s", exprMaria)
	}

	// Go unmarshalMap rescues raw ASCII control bytes (0x01..0x1F) from legacy triggers instead of returning nil
	rawWithCtrl := "{\"id\":1,\"note\":\"hello\x01\x1bworld\"}"
	decoded := unmarshalMap(rawWithCtrl)
	if decoded == nil || decoded["note"] != "hello\x01\x1bworld" {
		t.Fatalf("expected unmarshalMap to rescue raw control bytes inside string literal, got %#v", decoded)
	}
}
