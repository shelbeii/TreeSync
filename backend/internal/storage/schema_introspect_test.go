package storage

import (
	"context"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestClassifyRawSQLTypeAndNormalizeDefault(t *testing.T) {
	cases := []struct {
		raw   string
		lt    LogicalType
		maxL  int
		prec  int
		scale int
	}{
		{"tinyint(1)", LogicalBool, 0, 0, 0},
		{"boolean", LogicalBool, 0, 0, 0},
		{"bigint unsigned", LogicalBigInt, 0, 0, 0},
		{"int(11)", LogicalInt, 0, 0, 0},
		{"decimal(12,2)", LogicalDecimal, 0, 12, 2},
		{"numeric(10, 4)", LogicalDecimal, 0, 10, 4},
		{"double precision", LogicalFloat, 0, 0, 0},
		{"character varying(64)", LogicalString, 64, 0, 0},
		{"varchar(128)", LogicalString, 128, 0, 0},
		{"uuid", LogicalString, 36, 0, 0},
		{"jsonb", LogicalJSON, 0, 0, 0},
		{"bytea", LogicalBytes, 0, 0, 0},
		{"timestamp with time zone", LogicalDateTime, 0, 0, 0},
		{"date", LogicalDate, 0, 0, 0},
		{"longtext", LogicalText, 0, 0, 0},
	}
	for _, tc := range cases {
		lt, ml, p, s := ClassifyRawSQLType(tc.raw)
		if lt != tc.lt || ml != tc.maxL || p != tc.prec || s != tc.scale {
			t.Errorf("ClassifyRawSQLType(%q) = (%s,%d,%d,%d), want (%s,%d,%d,%d)",
				tc.raw, lt, ml, p, s, tc.lt, tc.maxL, tc.prec, tc.scale)
		}
	}

	// Safe default normalization
	if got := NormalizeSafeDefault("'OPEN'::character varying", LogicalString); got != "'OPEN'" {
		t.Fatalf("expected 'OPEN', got %q", got)
	}
	if got := NormalizeSafeDefault("nextval('seq_id'::regclass)", LogicalBigInt); got != "" {
		t.Fatalf("expected empty for nextval sequence, got %q", got)
	}
	if got := NormalizeSafeDefault("CURRENT_TIMESTAMP", LogicalDateTime); got != "CURRENT_TIMESTAMP" {
		t.Fatalf("expected CURRENT_TIMESTAMP, got %q", got)
	}
	if got := NormalizeSafeDefault("0.00", LogicalDecimal); got != "0.00" {
		t.Fatalf("expected 0.00, got %q", got)
	}
}

func TestSortTablesByFKDepsAndComputeFKLevels(t *testing.T) {
	deps := map[string][]string{
		"timesheets":  {"employees"},
		"employees":   {"departments"},
		"departments": {"orgs"},
		"orgs":        {"orgs"}, // self-reference must be ignored cleanly
	}
	ordered, hasCycle := SortTablesByFKDeps([]string{"timesheets", "standalone", "employees", "departments", "orgs"}, deps)
	if hasCycle {
		t.Fatal("expected acyclic DAG")
	}
	pos := map[string]int{}
	for i, tbl := range ordered {
		pos[tbl] = i
	}
	if !(pos["orgs"] < pos["departments"] && pos["departments"] < pos["employees"] && pos["employees"] < pos["timesheets"]) {
		t.Fatalf("unexpected FK topological order: %v", ordered)
	}

	levels := ComputeFKLevels(ordered, deps)
	if levels["orgs"] != 0 || levels["departments"] != 1 || levels["employees"] != 2 || levels["timesheets"] != 3 || levels["standalone"] != 0 {
		t.Fatalf("unexpected FK levels: %+v", levels)
	}

	// Cyclic FK must not hang and must report hasCycle=true
	cycDeps := map[string][]string{"a": {"b"}, "b": {"a"}}
	cycOrd, cyc := SortTablesByFKDeps([]string{"b", "a"}, cycDeps)
	if !cyc || len(cycOrd) != 2 {
		t.Fatalf("expected cyclic break with len=2, got hasCycle=%v ordered=%v", cyc, cycOrd)
	}
}

func TestSQLiteSchemaIntrospect_AndCrossDialectDDLTranslation(t *testing.T) {
	ctx := context.Background()
	src, err := NewSQLiteAdapter(filepath.Join(t.TempDir(), "src.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	_ = src.InitSystemTables(ctx)

	for _, ddl := range []string{
		`CREATE TABLE orgs (org_id TEXT PRIMARY KEY, name TEXT NOT NULL DEFAULT '')`,
		`CREATE TABLE employees (
			emp_id INTEGER PRIMARY KEY AUTOINCREMENT,
			org_id TEXT NOT NULL REFERENCES orgs(org_id),
			full_name VARCHAR(100) NOT NULL,
			salary REAL NOT NULL DEFAULT 0
		)`,
		`CREATE INDEX idx_emp_org ON employees(org_id)`,
		`CREATE TABLE order_lines (
			order_id VARCHAR(64) NOT NULL,
			line_no INTEGER NOT NULL,
			qty INTEGER NOT NULL DEFAULT 1,
			PRIMARY KEY (order_id, line_no)
		)`,
		`CREATE TABLE scratch_no_pk (msg TEXT)`,
	} {
		if err := src.ExecDDL(ctx, ddl); err != nil {
			t.Fatalf("seed ddl: %v", err)
		}
	}

	// 1. Primary key detection (single, composite, no-PK)
	if pks, err := src.GetTablePrimaryKeys(ctx, "order_lines"); err != nil || !reflect.DeepEqual(pks, []string{"order_id", "line_no"}) {
		t.Fatalf("expected composite PK [order_id line_no], got (%v, %v)", pks, err)
	}
	if pks, err := src.GetTablePrimaryKeys(ctx, "scratch_no_pk"); err != nil || len(pks) != 0 {
		t.Fatalf("expected empty PK for scratch_no_pk, got (%v, %v)", pks, err)
	}

	// 2. FK dependency graph
	deps, err := src.GetForeignKeyDeps(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(deps["employees"], []string{"orgs"}) {
		t.Fatalf("expected employees -> [orgs], got %+v", deps)
	}

	// 3. Full TableSchema introspection & cross-dialect DDL translation
	empSch, err := src.GetTableSchema(ctx, "employees")
	if err != nil || empSch == nil {
		t.Fatalf("GetTableSchema(employees): (%v, %v)", empSch, err)
	}
	if !empSch.HasAutoIncPK || len(empSch.ForeignKeys) != 1 || len(empSch.Indexes) != 1 {
		t.Fatalf("unexpected employees schema: %+v", empSch)
	}

	// Translate to MySQL 5.6 (767B clamped!), MySQL 8.4, PostgreSQL 17, and SQLite
	my56, err := BuildMySQLCreateTableDDL(MySQLServerInfo{Major: 5, Minor: 6, SupportsLargePrefix: false, SupportsJSONObject: false}, empSch)
	if err != nil || !strings.Contains(my56[0], "VARCHAR(191)") || !strings.Contains(my56[0], "FOREIGN KEY") {
		t.Fatalf("unexpected MySQL 5.6 DDL: err=%v sql=%v", err, my56)
	}
	pgDDLs, err := BuildPostgresCreateTableDDL("public", empSch)
	if err != nil || !strings.Contains(pgDDLs[0], "GENERATED BY DEFAULT AS IDENTITY") || !strings.Contains(strings.Join(pgDDLs, "\n"), "CREATE INDEX IF NOT EXISTS") {
		t.Fatalf("unexpected PG DDL: err=%v sql=%v", err, pgDDLs)
	}

	// Execute generated SQLite DDL live on a brand-new empty SQLite target DB in FK order!
	dst, err := NewSQLiteAdapter(filepath.Join(t.TempDir(), "dst.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer dst.Close()
	for _, tbl := range []string{"orgs", "employees", "order_lines"} {
		sch, err := src.GetTableSchema(ctx, tbl)
		if err != nil {
			t.Fatal(err)
		}
		stmts, err := dst.BuildCreateTableDDL(sch)
		if err != nil {
			t.Fatalf("BuildCreateTableDDL(%s): %v", tbl, err)
		}
		for _, stmt := range stmts {
			if err := dst.ExecDDL(ctx, stmt); err != nil {
				t.Fatalf("exec translated SQLite DDL for %s (%s): %v", tbl, stmt, err)
			}
		}
	}

	// Verify DiffTableSchema separates safe AddedColumns from unsafe DROP COLUMN / PK changes
	evolved := *empSch
	evolved.Columns = append(append([]ColumnSchema(nil), empSch.Columns...), ColumnSchema{
		Name: "dept_code", LogicalType: LogicalString, MaxLen: 32, Nullable: false,
	})
	diff := DiffTableSchema(&evolved, empSch)
	if !diff.HasSafeChanges() || len(diff.AddedColumns) != 1 || diff.AddedColumns[0].Name != "dept_code" {
		t.Fatalf("unexpected diff: %+v", diff)
	}
	addSQL, err := dst.BuildAddColumnDDL("employees", diff.AddedColumns[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := dst.ExecDDL(ctx, addSQL); err != nil {
		t.Fatalf("exec translated ADD COLUMN (%s): %v", addSQL, err)
	}
	revDiff := DiffTableSchema(empSch, &evolved)
	if revDiff.HasSafeChanges() || len(revDiff.UnsafeChanges) == 0 {
		t.Fatalf("expected unsafe DROP COLUMN warning with no safe changes, got %+v", revDiff)
	}
}

func TestNormalizeSafeDefault_BlocksDDLInjectionAndSQLiteListTablesEscape(t *testing.T) {
	// 1. Injection payloads MUST be rejected (return "")
	malicious := []string{
		"'; DROP TABLE users; --",
		"'ok'; DELETE FROM biz_orders",
		"'bad\\'; DROP TABLE x'",
		"'unclosed",
		"1; SELECT 1",
		"CURRENT_TIMESTAMP; DROP TABLE x",
	}
	for _, m := range malicious {
		if got := NormalizeSafeDefault(m, LogicalString); got != "" {
			t.Fatalf("SECURITY FAILURE: NormalizeSafeDefault(%q) returned %q, want empty", m, got)
		}
	}
	// Legitimate defaults remain allowed
	if got := NormalizeSafeDefault("'OPEN'", LogicalString); got != "'OPEN'" {
		t.Fatalf("expected 'OPEN', got %q", got)
	}
	if got := NormalizeSafeDefault("'O''Brien'", LogicalString); got != "'O''Brien'" {
		t.Fatalf("expected 'O''Brien', got %q", got)
	}
	if got := NormalizeSafeDefault("CURRENT_TIMESTAMP", LogicalDateTime); got != "CURRENT_TIMESTAMP" {
		t.Fatalf("expected CURRENT_TIMESTAMP, got %q", got)
	}

	// 2. SQLite ListTables must NOT hide business tables like `async_jobs` (underscore wildcard bug)
	ctx := context.Background()
	db, err := NewSQLiteAdapter(filepath.Join(t.TempDir(), "escape.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, `CREATE TABLE async_jobs (id TEXT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatal(err)
	}
	tables, err := db.ListTables(ctx)
	if err != nil {
		t.Fatal(err)
	}
	foundAsync := false
	for _, tbl := range tables {
		if tbl == "async_jobs" {
			foundAsync = true
		}
		if tbl == "_sync_outbox" {
			t.Fatalf("ListTables must still hide _sync_* sidecar tables, leaked %q", tbl)
		}
	}
	if !foundAsync {
		t.Fatalf("SQLite ListTables wrongly hid business table 'async_jobs', got %v", tables)
	}
}
