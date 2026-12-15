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

func TestMySQLHomogeneousTypeFidelity(t *testing.T) {
	mysql8 := MySQLServerInfo{Major: 8, Minor: 0, Patch: 36, SupportsLargePrefix: true, SupportsJSONObject: true}
	mysql56 := MySQLServerInfo{Major: 5, Minor: 6, Patch: 51, SupportsLargePrefix: false, SupportsJSONObject: false}

	sch := &TableSchema{
		TableName:    "tnl_site_rich",
		SourceDriver: "mysql",
		PrimaryKeys:  []string{"id"},
		Columns: []ColumnSchema{
			{Name: "id", LogicalType: LogicalBigInt, RawType: "bigint unsigned", Nullable: false, AutoInc: true},
			{Name: "site_code", LogicalType: LogicalString, RawType: "varchar(255)", MaxLen: 255, Nullable: false},
			{Name: "ld_gis", LogicalType: LogicalText, RawType: "longtext", Nullable: true},
			{Name: "summary", LogicalType: LogicalText, RawType: "mediumtext", Nullable: true},
			{Name: "seq_no", LogicalType: LogicalInt, RawType: "int unsigned", Nullable: false, DefaultVal: "0"},
			{Name: "status", LogicalType: LogicalString, RawType: "enum('OPEN','CLOSED')", Nullable: false, DefaultVal: "'OPEN'"},
			{Name: "flags", LogicalType: LogicalString, RawType: "set('A','B')", Nullable: true},
			{Name: "raw_hash", LogicalType: LogicalBytes, RawType: "binary(16)", MaxLen: 16, Nullable: true},
			{Name: "payload_bin", LogicalType: LogicalBytes, RawType: "varbinary(128)", MaxLen: 128, Nullable: true},
			{Name: "amount", LogicalType: LogicalDecimal, RawType: "decimal(18,4) unsigned", Precision: 18, Scale: 4, Nullable: false, DefaultVal: "0"},
			{Name: "updated_at", LogicalType: LogicalDateTime, RawType: "datetime(3)", Nullable: false, DefaultVal: "CURRENT_TIMESTAMP(3)", OnUpdate: "CURRENT_TIMESTAMP(3)"},
			{Name: "meta_json", LogicalType: LogicalJSON, RawType: "json", Nullable: true},
			{Name: "geom", LogicalType: LogicalText, RawType: "point", Nullable: true},
			{Name: "bit_mask", LogicalType: LogicalString, RawType: "bit(4)", Nullable: true},
			{Name: "created_year", LogicalType: LogicalString, RawType: "year(4)", Nullable: true},
			{Name: "shift_time", LogicalType: LogicalString, RawType: "time(3)", Nullable: true},
			// Unsafe injection in RawType must be rejected and safely fall back to logical type
			{Name: "evil_col", LogicalType: LogicalString, RawType: "varchar(32); DROP TABLE x; --", MaxLen: 32, Nullable: true},
		},
	}

	ddls8, err := BuildMySQLCreateTableDDL(mysql8, sch)
	if err != nil {
		t.Fatalf("BuildMySQLCreateTableDDL mysql8 failed: %v", err)
	}
	sql8 := ddls8[0]
	for _, want := range []string{
		"`id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT",
		"`ld_gis` LONGTEXT NULL",
		"`summary` MEDIUMTEXT NULL",
		"`seq_no` INT UNSIGNED NOT NULL DEFAULT 0",
		"`status` ENUM('OPEN','CLOSED') NOT NULL DEFAULT 'OPEN'",
		"`flags` SET('A','B') NULL",
		"`raw_hash` BINARY(16) NULL",
		"`payload_bin` VARBINARY(128) NULL",
		"`amount` DECIMAL(18,4) UNSIGNED NOT NULL DEFAULT 0",
		"`updated_at` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)",
		"`meta_json` JSON NULL",
		"`geom` POINT NULL",
		"`bit_mask` BIT(4) NULL",
		"`created_year` YEAR NULL",
		"`shift_time` TIME(3) NULL",
		"`evil_col` VARCHAR(32) NULL",
	} {
		if !strings.Contains(sql8, want) {
			t.Errorf("mysql8 DDL missing %q\nfull DDL:\n%s", want, sql8)
		}
	}
	if strings.Contains(sql8, "DROP TABLE") {
		t.Fatalf("SECURITY FAILURE: RawType injection leaked into DDL:\n%s", sql8)
	}

	// MySQL 5.6 compatibility: JSON -> LONGTEXT and indexed VARCHAR PK capped to 191
	sch56 := &TableSchema{
		TableName:    "legacy_tbl",
		SourceDriver: "mysql",
		PrimaryKeys:  []string{"code"},
		Columns: []ColumnSchema{
			{Name: "code", LogicalType: LogicalString, RawType: "varchar(255)", MaxLen: 255, Nullable: false},
			{Name: "doc", LogicalType: LogicalJSON, RawType: "json", Nullable: true},
		},
	}
	ddls56, err := BuildMySQLCreateTableDDL(mysql56, sch56)
	if err != nil {
		t.Fatalf("BuildMySQLCreateTableDDL mysql56 failed: %v", err)
	}
	if !strings.Contains(ddls56[0], "`code` VARCHAR(191) NOT NULL") || !strings.Contains(ddls56[0], "`doc` LONGTEXT NULL") {
		t.Fatalf("mysql56 compatibility fallback failed:\n%s", ddls56[0])
	}

	// ADD COLUMN with source driver preserves LONGTEXT and INT UNSIGNED
	addSQL, err := BuildMySQLAddColumnDDLWithSource(mysql8, "mysql", "tnl_site_rich", ColumnSchema{
		Name: "extra_gis", LogicalType: LogicalText, RawType: "longtext", Nullable: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(addSQL, "ADD COLUMN `extra_gis` LONGTEXT NULL") {
		t.Fatalf("expected LONGTEXT NULL (relaxed for ALTER), got: %s", addSQL)
	}
}

func TestMySQLIndexSubPartFulltextAndGeneratedColumns(t *testing.T) {
	mysql8 := MySQLServerInfo{Major: 8, Minor: 0, Patch: 36, SupportsLargePrefix: true, SupportsJSONObject: true}
	mysql56 := MySQLServerInfo{Major: 5, Minor: 6, Patch: 51, SupportsLargePrefix: false, SupportsJSONObject: false}

	sch := &TableSchema{
		TableName:    "docs_tbl",
		SourceDriver: "mysql",
		PrimaryKeys:  []string{"id"},
		Columns: []ColumnSchema{
			{Name: "id", LogicalType: LogicalBigInt, RawType: "bigint", Nullable: false},
			{Name: "body", LogicalType: LogicalText, RawType: "longtext", Nullable: true},
			{Name: "memo", LogicalType: LogicalText, RawType: "text", Nullable: true},
			{Name: "raw_blob", LogicalType: LogicalBytes, RawType: "longblob", Nullable: true},
			{Name: "meta", LogicalType: LogicalJSON, RawType: "json", Nullable: true},
			{Name: "gen_len", LogicalType: LogicalInt, RawType: "int", Nullable: true, Generated: true},
		},
		Indexes: []IndexSchema{
			{Name: "idx_memo_prefix", Columns: []string{"memo"}, SubParts: []int{64}, IndexType: "BTREE"},
			{Name: "idx_body_autoprefix", Columns: []string{"body"}, IndexType: "BTREE"},
			{Name: "idx_blob_autoprefix", Columns: []string{"raw_blob"}, IndexType: "BTREE"},
			{Name: "ft_body", Columns: []string{"body"}, IndexType: "FULLTEXT"},
			{Name: "idx_json_bad", Columns: []string{"meta"}, IndexType: "BTREE"},
			{Name: "idx_gen_skip", Columns: []string{"gen_len"}, IndexType: "BTREE"},
		},
	}

	ddls8, err := BuildMySQLCreateTableDDL(mysql8, sch)
	if err != nil {
		t.Fatal(err)
	}
	sql8 := ddls8[0]
	for _, want := range []string{
		"KEY `idx_memo_prefix` (`memo`(64))",
		"KEY `idx_body_autoprefix` (`body`(255))",
		"KEY `idx_blob_autoprefix` (`raw_blob`(255))",
		"FULLTEXT KEY `ft_body` (`body`)",
	} {
		if !strings.Contains(sql8, want) {
			t.Errorf("mysql8 index DDL missing %q\nfull DDL:\n%s", want, sql8)
		}
	}
	for _, forbid := range []string{"gen_len", "idx_json_bad", "idx_gen_skip"} {
		if strings.Contains(sql8, forbid) {
			t.Errorf("mysql8 DDL should have skipped %q\nfull DDL:\n%s", forbid, sql8)
		}
	}

	// MySQL 5.6 caps auto-prefix on TEXT/BLOB to 191
	ddls56, err := BuildMySQLCreateTableDDL(mysql56, sch)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(ddls56[0], "KEY `idx_body_autoprefix` (`body`(191))") {
		t.Fatalf("expected 191 prefix cap on mysql56, got:\n%s", ddls56[0])
	}

	// PostgreSQL and SQLite also skip generated columns cleanly
	pgDDLs, err := BuildPostgresCreateTableDDL("public", sch)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(strings.Join(pgDDLs, "\n"), "gen_len") {
		t.Fatalf("postgres DDL should skip generated column:\n%s", strings.Join(pgDDLs, "\n"))
	}
	sqDDLs, err := BuildSQLiteCreateTableDDL(sch)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(strings.Join(sqDDLs, "\n"), "gen_len") {
		t.Fatalf("sqlite DDL should skip generated column:\n%s", strings.Join(sqDDLs, "\n"))
	}
}

func TestDiffTableSchemaSafeWideningAndModifyDDL(t *testing.T) {
	mysql8 := MySQLServerInfo{Major: 8, Minor: 0, Patch: 36, SupportsLargePrefix: true, SupportsJSONObject: true}

	safeCases := []struct {
		name string
		tgt  ColumnSchema
		src  ColumnSchema
	}{
		{
			name: "varchar widen",
			tgt:  ColumnSchema{Name: "title", LogicalType: LogicalString, RawType: "varchar(32)", MaxLen: 32, Nullable: false},
			src:  ColumnSchema{Name: "title", LogicalType: LogicalString, RawType: "varchar(255)", MaxLen: 255, Nullable: false},
		},
		{
			name: "char to varchar widen",
			tgt:  ColumnSchema{Name: "code", LogicalType: LogicalString, RawType: "char(16)", MaxLen: 16, Nullable: false},
			src:  ColumnSchema{Name: "code", LogicalType: LogicalString, RawType: "varchar(32)", MaxLen: 32, Nullable: false},
		},
		{
			name: "varchar to mediumtext",
			tgt:  ColumnSchema{Name: "note", LogicalType: LogicalString, RawType: "varchar(500)", MaxLen: 500, Nullable: true},
			src:  ColumnSchema{Name: "note", LogicalType: LogicalText, RawType: "mediumtext", Nullable: true},
		},
		{
			name: "text to longtext",
			tgt:  ColumnSchema{Name: "gis", LogicalType: LogicalText, RawType: "text", Nullable: true},
			src:  ColumnSchema{Name: "gis", LogicalType: LogicalText, RawType: "longtext", Nullable: true},
		},
		{
			name: "int to bigint",
			tgt:  ColumnSchema{Name: "cnt", LogicalType: LogicalInt, RawType: "int", Nullable: false},
			src:  ColumnSchema{Name: "cnt", LogicalType: LogicalBigInt, RawType: "bigint", Nullable: false},
		},
		{
			name: "int unsigned to bigint signed",
			tgt:  ColumnSchema{Name: "seq", LogicalType: LogicalInt, RawType: "int unsigned", Nullable: false},
			src:  ColumnSchema{Name: "seq", LogicalType: LogicalBigInt, RawType: "bigint", Nullable: false},
		},
		{
			name: "float to double",
			tgt:  ColumnSchema{Name: "ratio", LogicalType: LogicalFloat, RawType: "float", Nullable: true},
			src:  ColumnSchema{Name: "ratio", LogicalType: LogicalFloat, RawType: "double", Nullable: true},
		},
		{
			name: "decimal precision and scale widen",
			tgt:  ColumnSchema{Name: "amt", LogicalType: LogicalDecimal, RawType: "decimal(10,2)", Precision: 10, Scale: 2, Nullable: false},
			src:  ColumnSchema{Name: "amt", LogicalType: LogicalDecimal, RawType: "decimal(18,4)", Precision: 18, Scale: 4, Nullable: false},
		},
		{
			name: "datetime fsp widen",
			tgt:  ColumnSchema{Name: "ts", LogicalType: LogicalDateTime, RawType: "datetime", Nullable: true},
			src:  ColumnSchema{Name: "ts", LogicalType: LogicalDateTime, RawType: "datetime(3)", Nullable: true},
		},
		{
			name: "not null to null relax",
			tgt:  ColumnSchema{Name: "memo", LogicalType: LogicalString, RawType: "varchar(64)", MaxLen: 64, Nullable: false},
			src:  ColumnSchema{Name: "memo", LogicalType: LogicalString, RawType: "varchar(64)", MaxLen: 64, Nullable: true},
		},
	}
	for _, tc := range safeCases {
		if !IsSafeColumnWidening(tc.src, tc.tgt, false) {
			t.Errorf("case %q: expected IsSafeColumnWidening=true", tc.name)
		}
		// Reverse must ALWAYS be false (out-of-order protection)
		if IsSafeColumnWidening(tc.tgt, tc.src, false) {
			t.Errorf("case %q: reverse narrowing must return false", tc.name)
		}
		// PK column must NEVER auto-widen
		if IsSafeColumnWidening(tc.src, tc.tgt, true) {
			t.Errorf("case %q: PK column must return false", tc.name)
		}
		myStmts, err := BuildMySQLModifyColumnDDL(mysql8, "mysql", "biz_t", tc.tgt, tc.src)
		if err != nil || len(myStmts) != 1 || !strings.Contains(myStmts[0], "ALTER TABLE `biz_t` MODIFY COLUMN") {
			t.Errorf("case %q: unexpected MySQL modify DDL: stmts=%v err=%v", tc.name, myStmts, err)
		}
	}

	unsafeCases := []struct {
		name string
		tgt  ColumnSchema
		src  ColumnSchema
	}{
		{
			name: "signed to unsigned",
			tgt:  ColumnSchema{Name: "x", LogicalType: LogicalInt, RawType: "int", Nullable: false},
			src:  ColumnSchema{Name: "x", LogicalType: LogicalInt, RawType: "int unsigned", Nullable: false},
		},
		{
			name: "cross family varchar to int",
			tgt:  ColumnSchema{Name: "x", LogicalType: LogicalString, RawType: "varchar(32)", MaxLen: 32, Nullable: true},
			src:  ColumnSchema{Name: "x", LogicalType: LogicalInt, RawType: "int", Nullable: true},
		},
		{
			name: "decimal integer digits narrowed",
			tgt:  ColumnSchema{Name: "x", LogicalType: LogicalDecimal, RawType: "decimal(10,2)", Precision: 10, Scale: 2},
			src:  ColumnSchema{Name: "x", LogicalType: LogicalDecimal, RawType: "decimal(10,4)", Precision: 10, Scale: 4},
		},
		{
			name: "timestamp to datetime blocked",
			tgt:  ColumnSchema{Name: "x", LogicalType: LogicalDateTime, RawType: "timestamp", Nullable: true},
			src:  ColumnSchema{Name: "x", LogicalType: LogicalDateTime, RawType: "datetime(3)", Nullable: true},
		},
		{
			name: "varchar to char blocked",
			tgt:  ColumnSchema{Name: "x", LogicalType: LogicalString, RawType: "varchar(32)", MaxLen: 32, Nullable: true},
			src:  ColumnSchema{Name: "x", LogicalType: LogicalString, RawType: "char(64)", MaxLen: 64, Nullable: true},
		},
		{
			name: "enum change blocked",
			tgt:  ColumnSchema{Name: "x", LogicalType: LogicalString, RawType: "enum('A','B')", Nullable: false},
			src:  ColumnSchema{Name: "x", LogicalType: LogicalString, RawType: "enum('A','B','C')", Nullable: false},
		},
	}
	for _, tc := range unsafeCases {
		if IsSafeColumnWidening(tc.src, tc.tgt, false) {
			t.Errorf("unsafe case %q: expected IsSafeColumnWidening=false", tc.name)
		}
		if stmts, err := BuildMySQLModifyColumnDDL(mysql8, "mysql", "biz_t", tc.tgt, tc.src); err != nil || len(stmts) != 0 {
			t.Errorf("unsafe case %q: expected no modify DDL, got stmts=%v err=%v", tc.name, stmts, err)
		}
	}

	// Verify PostgreSQL BuildPostgresModifyColumnDDL emits TYPE + DROP NOT NULL
	pgStmts, err := BuildPostgresModifyColumnDDL("public", "biz_t",
		ColumnSchema{Name: "title", LogicalType: LogicalString, RawType: "character varying", MaxLen: 32, Nullable: false},
		ColumnSchema{Name: "title", LogicalType: LogicalString, RawType: "character varying", MaxLen: 255, Nullable: true},
	)
	if err != nil || len(pgStmts) != 2 {
		t.Fatalf("expected 2 PG alter statements (TYPE + DROP NOT NULL), got %v err=%v", pgStmts, err)
	}
	if !strings.Contains(pgStmts[0], `ALTER COLUMN "title" TYPE VARCHAR(255)`) || !strings.Contains(pgStmts[1], `ALTER COLUMN "title" DROP NOT NULL`) {
		t.Fatalf("unexpected PG alter statements: %v", pgStmts)
	}
}
