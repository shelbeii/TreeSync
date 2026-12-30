package storage

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
)

func TestRound10_NormalizeSafeDefaultQuotesStringTrueAndLeadingZeros(t *testing.T) {
	if got := NormalizeSafeDefault("true", LogicalString); got != "'true'" {
		t.Fatalf("expected string default 'true' to stay single-quoted, got %q", got)
	}
	if got := NormalizeSafeDefault("007", LogicalString); got != "'007'" {
		t.Fatalf("expected string default '007' to stay single-quoted, got %q", got)
	}
	if got := NormalizeSafeDefault("true", LogicalBool); got != "true" {
		t.Fatalf("expected bool default true, got %q", got)
	}
	if got := NormalizeSafeDefault("42", LogicalInt); got != "42" {
		t.Fatalf("expected int default 42, got %q", got)
	}
}

func TestRound10_CrossDialectDateTimeFSPUniqueAndPGCharWidening(t *testing.T) {
	// 1. Cross-DB PG TIMESTAMPTZ(6) -> MySQL preserves DATETIME(6) FSP.
	colTS6 := ColumnSchema{Name: "ts", LogicalType: LogicalDateTime, RawType: "timestamp(6) with time zone"}
	if got := mysqlTypeForLogical(DefaultMySQLServerInfo(), colTS6, false, false, 1); got != "DATETIME(6)" {
		t.Fatalf("expected DATETIME(6) for PG timestamp(6), got %q", got)
	}

	// 2. Widening PG TIMESTAMP(6) -> MySQL TIMESTAMP preserves target TIMESTAMP family (TIMESTAMP(6)).
	tgtTS0 := ColumnSchema{Name: "ts", LogicalType: LogicalDateTime, RawType: "timestamp"}
	stmts, err := BuildMySQLModifyColumnDDL(DefaultMySQLServerInfo(), "postgres", "events", tgtTS0, colTS6)
	if err != nil || len(stmts) != 1 {
		t.Fatalf("BuildMySQLModifyColumnDDL: stmts=%v err=%v", stmts, err)
	}
	if !strings.Contains(strings.ToUpper(stmts[0]), "TIMESTAMP(6)") {
		t.Fatalf("expected MySQL TIMESTAMP(6) preserved on widening, got %q", stmts[0])
	}

	// 3. Cross-DB TEXT UNIQUE -> MySQL downgrades synthesized prefix UNIQUE KEY to non-unique KEY.
	myDDLs, err := BuildMySQLCreateTableDDL(DefaultMySQLServerInfo(), &TableSchema{
		TableName:    "links",
		SourceDriver: "postgres",
		Columns: []ColumnSchema{
			{Name: "id", LogicalType: LogicalInt},
			{Name: "url", LogicalType: LogicalText},
		},
		PrimaryKeys: []string{"id"},
		Indexes: []IndexSchema{
			{Name: "idx_url", Columns: []string{"url"}, Unique: true},
		},
	})
	if err != nil || len(myDDLs) == 0 {
		t.Fatalf("BuildMySQLCreateTableDDL: err=%v", err)
	}
	if strings.Contains(myDDLs[0], "UNIQUE KEY `idx_url`") {
		t.Fatalf("expected synthesized prefix UNIQUE on TEXT downgraded to non-unique KEY, got:\n%s", myDDLs[0])
	}

	// 4. Cross-DB MySQL prefix UNIQUE on LONGTEXT -> PostgreSQL skips B-Tree UNIQUE index (no SQLSTATE 54000).
	pgDDLs, err := BuildPostgresCreateTableDDL("public", &TableSchema{
		TableName:    "docs",
		SourceDriver: "mysql",
		Columns: []ColumnSchema{
			{Name: "id", LogicalType: LogicalInt},
			{Name: "payload", LogicalType: LogicalText, RawType: "longtext"},
		},
		PrimaryKeys: []string{"id"},
		Indexes: []IndexSchema{
			{Name: "idx_p", Columns: []string{"payload"}, SubParts: []int{64}, Unique: true},
		},
	})
	if err != nil {
		t.Fatalf("BuildPostgresCreateTableDDL: err=%v", err)
	}
	for _, s := range pgDDLs {
		if strings.Contains(strings.ToUpper(s), "CREATE UNIQUE INDEX") {
			t.Fatalf("expected PG to skip prefix/LOB UNIQUE index, got:\n%s", s)
		}
	}

	// 5. PostgreSQL CHAR(10) -> VARCHAR(10) widening emits ALTER COLUMN ... TYPE VARCHAR(10).
	pgWidening, err := BuildPostgresModifyColumnDDL("public", "codes",
		ColumnSchema{Name: "code", LogicalType: LogicalString, RawType: "character", MaxLen: 10},
		ColumnSchema{Name: "code", LogicalType: LogicalString, RawType: "character varying", MaxLen: 10},
	)
	if err != nil {
		t.Fatalf("BuildPostgresModifyColumnDDL: %v", err)
	}
	if len(pgWidening) != 1 || !strings.Contains(strings.ToUpper(pgWidening[0]), "TYPE VARCHAR(10)") {
		t.Fatalf("expected PG CHAR(10)->VARCHAR(10) ALTER TYPE statement, got %v", pgWidening)
	}
}

func TestRound10_ScanDynamicRowsFormatsDateWithoutMidnightTime(t *testing.T) {
	ctx := context.Background()
	db, err := NewSQLiteAdapter(filepath.Join(t.TempDir(), "r10_date_scan.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.ExecDDL(ctx, `CREATE TABLE reports (id INTEGER PRIMARY KEY, report_date DATE)`); err != nil {
		t.Fatal(err)
	}
	// modernc.org/sqlite scans ISO timestamp values in DATE-affinity columns as time.Time when formatted as RFC3339.
	if _, err := db.db.ExecContext(ctx, `INSERT INTO reports (id, report_date) VALUES (1, '2026-03-15T00:00:00Z')`); err != nil {
		t.Fatal(err)
	}
	rows, err := db.db.QueryContext(ctx, `SELECT id, report_date FROM reports`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	list, err := scanDynamicRows(rows)
	if err != nil || len(list) != 1 {
		t.Fatalf("scanDynamicRows: len=%d err=%v", len(list), err)
	}
	if got := list[0]["report_date"]; got != "2026-03-15" {
		t.Fatalf("expected DATE column formatted as '2026-03-15', got %#v", got)
	}
}
