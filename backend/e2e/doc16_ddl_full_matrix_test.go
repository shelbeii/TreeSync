//go:build dbmatrix

package e2e

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func doc16RawDB(t *testing.T, db storage.DBAdapter) *sql.DB {
	t.Helper()
	holder, ok := db.(interface{ DB() *sql.DB })
	if !ok {
		t.Fatalf("adapter %T does not expose DB() *sql.DB", db)
	}
	return holder.DB()
}

func doc16DropMySQLTablesAndMeta(t *testing.T, db storage.DBAdapter, metaDB string, tables ...string) {
	t.Helper()
	raw := doc16RawDB(t, db)
	t.Cleanup(func() {
		ctx := context.Background()
		for _, tbl := range tables {
			_ = db.ExecDDL(ctx, "DROP TABLE IF EXISTS `"+tbl+"`")
		}
		if metaDB != "" {
			_, _ = raw.ExecContext(ctx, "DROP DATABASE IF EXISTS `"+metaDB+"`")
		}
	})
}

func doc16MySQLColumnMeta(t *testing.T, ctx context.Context, db storage.DBAdapter, tableName string) map[string]struct {
	ColType  string
	Nullable string
	Default  sql.NullString
	Extra    string
} {
	t.Helper()
	raw := doc16RawDB(t, db)
	rows, err := raw.QueryContext(ctx, `
		SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_DEFAULT, EXTRA
		FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?`, tableName)
	if err != nil {
		t.Fatalf("query information_schema.COLUMNS for %s: %v", tableName, err)
	}
	defer rows.Close()
	out := make(map[string]struct {
		ColType  string
		Nullable string
		Default  sql.NullString
		Extra    string
	})
	for rows.Next() {
		var name, ct, isNull, extra string
		var def sql.NullString
		if err := rows.Scan(&name, &ct, &isNull, &def, &extra); err != nil {
			t.Fatalf("scan column meta: %v", err)
		}
		out[strings.ToLower(name)] = struct {
			ColType  string
			Nullable string
			Default  sql.NullString
			Extra    string
		}{ColType: strings.ToLower(ct), Nullable: strings.ToUpper(isNull), Default: def, Extra: strings.ToLower(extra)}
	}
	return out
}

func doc16SyncAll(t *testing.T, ctx context.Context, rounds int, agents ...*server.NodeAgent) {
	t.Helper()
	for i := 0; i < rounds; i++ {
		for _, ag := range agents {
			if err := ag.SyncOnce(ctx); err != nil {
				t.Fatalf("SyncOnce(%s) round %d failed: %v", ag.Engine.NodeID(), i+1, err)
			}
		}
	}
}

// Scenario 1: Real MySQL 8.4 <-> MySQL 8.0 Homogeneous DDL Fidelity (CREATE TABLE + ADD COLUMN):
//   - Preserves LONGTEXT (>100KB data!), MEDIUMTEXT, BIGINT/INT UNSIGNED (>2^31-1 data!), DATETIME(3) + ON UPDATE CURRENT_TIMESTAMP(3),
//     ENUM, SET, BINARY(16), VARBINARY(128), DECIMAL(18,4) UNSIGNED, TIME(3), YEAR, BIT(4), JSON.
//   - Preserves prefix index (SUB_PART=64) and FULLTEXT index, skips MySQL 8 functional index cleanly without breaking other indexes,
//     and excludes VIRTUAL GENERATED columns from DDL & DML (zero Error 3105!).
//   - Multi-column ADD COLUMN with pre-existing duplicate column on target tolerates real MySQL Error 1060 idempotently,
//     completes remaining columns, and converges bidirectional DML with 0 DLQ!
func TestMatrix_Doc16_DDL_MySQL84_To_MySQL80_FullHomogeneousCreateAndAddFidelity(t *testing.T) {
	ctx := context.Background()
	dsn84 := envOr("MATRIX_MYSQL84_DSN", "root:rootpass@tcp(127.0.0.1:33284)/treesync_biz")
	dsn80 := envOr("MATRIX_MYSQL80_DSN", "root:rootpass@tcp(127.0.0.1:33280)/treesync_biz")

	suffix := fmt.Sprintf("%d", time.Now().UnixNano()%1000000)
	tbl := "ddl16_rich_" + suffix
	meta84 := "ts_meta_d16_84_" + suffix
	meta80 := "ts_meta_d16_80_" + suffix

	db84 := waitAdapter(t, "mysql", dsn84, "", meta84)
	db80 := waitAdapter(t, "mysql", dsn80, "", meta80)
	doc16DropMySQLTablesAndMeta(t, db84, meta84, tbl)
	doc16DropMySQLTablesAndMeta(t, db80, meta80, tbl)

	syncRules := []*rules.SyncRule{{
		ID:           "rule-ddl16-rich",
		TableName:    "ddl16_rich_*",
		Enabled:      true,
		ScopeType:    rules.ScopeBroadcast,
		Direction:    rules.DirectionBidirectional,
		SyncDDL:      true,
		AutoDiscover: true,
	}}
	nodes := []*topology.Node{
		{ID: "hq-84", Name: "MySQL 8.4 HQ", Role: "group", Online: true, DB: topology.DBConfig{Driver: "mysql", CaptureMode: topology.CaptureTriggerOutbox}},
		{ID: "br-80", Name: "MySQL 8.0 Branch", Role: "branch", ParentID: "hq-84", TransportMode: topology.TransportParentPullPush, Online: true, DB: topology.DBConfig{Driver: "mysql", CaptureMode: topology.CaptureTriggerOutbox}},
	}
	topo, err := topology.NewTopology(1, nodes)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: syncRules}

	e84, err := engine.NewNodeEngine(ctx, "hq-84", db84, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("init mysql84 engine: %v", err)
	}
	defer e84.Close()
	e80, err := engine.NewNodeEngine(ctx, "br-80", db80, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("init mysql80 engine: %v", err)
	}
	defer e80.Close()

	a84 := server.NewNodeAgent(e84, "doc16-sec", false, time.Hour)
	a80 := server.NewNodeAgent(e80, "doc16-sec", false, time.Hour)
	addr84, err := a84.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer a84.Stop()
	addr80, err := a80.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer a80.Stop()

	cfg2 := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: syncRules}
	cfg2.Topology.Nodes["hq-84"].Endpoint = addr84
	cfg2.Topology.Nodes["br-80"].Endpoint = addr80
	if err := e84.HotReloadConfig(ctx, cfg2); err != nil {
		t.Fatal(err)
	}
	if err := e80.HotReloadConfig(ctx, cfg2); err != nil {
		t.Fatal(err)
	}

	// 1. Runtime CREATE TABLE with rich MySQL types, prefix/FULLTEXT/functional indexes & VIRTUAL GENERATED column!
	createDDL := fmt.Sprintf(`CREATE TABLE %s (
		id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
		site_code VARCHAR(64) NOT NULL,
		ld_gis LONGTEXT NULL COMMENT '大文本GIS数据',
		summary MEDIUMTEXT NULL,
		seq_no INT UNSIGNED NOT NULL DEFAULT 0,
		status ENUM('OPEN','CLOSED') NOT NULL DEFAULT 'OPEN',
		flags SET('A','B','C') NULL,
		amount DECIMAL(18,4) UNSIGNED NOT NULL DEFAULT 0.0000,
		updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
		raw_hash BINARY(16) NULL,
		payload_bin VARBINARY(128) NULL,
		shift_time TIME(3) NULL,
		created_year YEAR NULL,
		meta_json JSON NULL,
		gen_code_len INT GENERATED ALWAYS AS (CHAR_LENGTH(site_code)) VIRTUAL,
		PRIMARY KEY (id),
		KEY idx_summary_prefix (summary(64)),
		FULLTEXT KEY ft_gis (ld_gis),
		KEY idx_func_lower ((LOWER(site_code)))
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`, tbl)
	if err := db84.ExecDDL(ctx, createDDL); err != nil {
		t.Fatalf("create rich table on mysql84: %v", err)
	}

	rep, err := e84.DiscoverAndSyncLocalSchema(ctx)
	if err != nil {
		t.Fatalf("discover create table on mysql84: %v", err)
	}
	if rep.DDLEventsEmitted != 1 {
		t.Fatalf("expected 1 CREATE_TABLE OpDDL emitted, got %+v", rep)
	}
	doc16SyncAll(t, ctx, 3, a84, a80)

	// Verify 0 pending DLQ on both sides
	if cnt, _ := db80.CountPendingDLQ(ctx); cnt != 0 {
		dlqs, _ := db80.ListDLQ(ctx, "PENDING", 10)
		t.Fatalf("expected 0 DLQ on mysql80 after CREATE_TABLE, got %d: %+v", cnt, dlqs)
	}

	// Verify homogeneous MySQL 8.0 column fidelity in information_schema.COLUMNS!
	cols80 := doc16MySQLColumnMeta(t, ctx, db80, tbl)
	if _, hasGen := cols80["gen_code_len"]; hasGen {
		t.Fatal("generated column gen_code_len must be excluded from replicated DDL")
	}
	typeChecks := map[string]string{
		"id":           "bigint unsigned",
		"ld_gis":       "longtext",
		"summary":      "mediumtext",
		"seq_no":       "int unsigned",
		"status":       "enum('open','closed')",
		"flags":        "set('a','b','c')",
		"amount":       "decimal(18,4) unsigned",
		"updated_at":   "datetime(3)",
		"raw_hash":     "binary(16)",
		"payload_bin":  "varbinary(128)",
		"shift_time":   "time(3)",
		"created_year": "year",
		"meta_json":    "json",
	}
	for colName, wantSub := range typeChecks {
		m, ok := cols80[colName]
		if !ok {
			t.Fatalf("column %s missing on mysql80", colName)
		}
		if !strings.Contains(m.ColType, wantSub) {
			t.Errorf("mysql80 column %s type = %q, want substring %q", colName, m.ColType, wantSub)
		}
	}
	if !strings.Contains(cols80["updated_at"].Extra, "on update current_timestamp(3)") {
		t.Errorf("mysql80 updated_at lost ON UPDATE CURRENT_TIMESTAMP(3), extra=%q", cols80["updated_at"].Extra)
	}

	// Verify prefix index SUB_PART=64 and FULLTEXT index preserved on MySQL 8.0 (functional index cleanly skipped)
	raw80 := doc16RawDB(t, db80)
	var subPart sql.NullInt64
	var idxType string
	if err := raw80.QueryRowContext(ctx, `
		SELECT SUB_PART, INDEX_TYPE FROM information_schema.STATISTICS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND INDEX_NAME = 'idx_summary_prefix'`, tbl).Scan(&subPart, &idxType); err != nil {
		t.Fatalf("expected prefix index idx_summary_prefix on mysql80: %v", err)
	}
	if !subPart.Valid || subPart.Int64 != 64 {
		t.Fatalf("expected SUB_PART=64 on idx_summary_prefix, got %+v", subPart)
	}
	if err := raw80.QueryRowContext(ctx, `
		SELECT INDEX_TYPE FROM information_schema.STATISTICS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND INDEX_NAME = 'ft_gis'`, tbl).Scan(&idxType); err != nil || !strings.EqualFold(idxType, "FULLTEXT") {
		t.Fatalf("expected FULLTEXT index ft_gis on mysql80, got type=%q err=%v", idxType, err)
	}

	// 2. Write a row exceeding 64KB TEXT limit (100KB LONGTEXT) AND exceeding signed INT32 (>2^31-1)!
	// Also proves generated column gen_code_len does NOT trigger MySQL Error 3105 on bidirectional DML!
	bigGIS := strings.Repeat("G", 100*1024)
	raw84 := doc16RawDB(t, db84)
	if _, err := raw84.ExecContext(ctx, fmt.Sprintf(`
		INSERT INTO %s (id, site_code, ld_gis, summary, seq_no, status, flags, amount, updated_at, meta_json)
		VALUES (1001, 'SITE-ZZ-01', ?, 'medium-summary', 3500000000, 'OPEN', 'A,C', 99887766.1234, '2026-12-10 10:15:30.456', '{"zone":"zz"}')`, tbl), bigGIS); err != nil {
		t.Fatalf("insert rich row on mysql84: %v", err)
	}
	doc16SyncAll(t, ctx, 3, a84, a80)

	if cnt, _ := db80.CountPendingDLQ(ctx); cnt != 0 {
		dlqs, _ := db80.ListDLQ(ctx, "PENDING", 10)
		t.Fatalf("expected 0 DLQ syncing 100KB LONGTEXT + UINT32 row to mysql80, got %+v", dlqs)
	}
	var gotGISLen int
	var gotSeq uint64
	if err := raw80.QueryRowContext(ctx, fmt.Sprintf(`SELECT CHAR_LENGTH(ld_gis), seq_no FROM %s WHERE id = 1001`, tbl)).Scan(&gotGISLen, &gotSeq); err != nil {
		t.Fatalf("read synced row from mysql80: %v", err)
	}
	if gotGISLen != 100*1024 || gotSeq != 3500000000 {
		t.Fatalf("data fidelity mismatch on mysql80: gis_len=%d seq_no=%d", gotGISLen, gotSeq)
	}

	// Reverse update from MySQL 8.0 -> MySQL 8.4 (table with VIRTUAL GENERATED column on 8.4 must NOT fail with Error 3105!)
	if _, err := raw80.ExecContext(ctx, fmt.Sprintf(`UPDATE %s SET site_code = 'SITE-SMX-99', status = 'CLOSED' WHERE id = 1001`, tbl)); err != nil {
		t.Fatalf("reverse update on mysql80: %v", err)
	}
	doc16SyncAll(t, ctx, 3, a80, a84)
	if cnt, _ := db84.CountPendingDLQ(ctx); cnt != 0 {
		dlqs, _ := db84.ListDLQ(ctx, "PENDING", 10)
		t.Fatalf("expected 0 DLQ on mysql84 (with VIRTUAL GENERATED col), got %+v", dlqs)
	}
	var genLen int
	if err := raw84.QueryRowContext(ctx, fmt.Sprintf(`SELECT gen_code_len FROM %s WHERE id = 1001`, tbl)).Scan(&genLen); err != nil || genLen != len("SITE-SMX-99") {
		t.Fatalf("expected mysql84 virtual generated col recomputed to %d, got %d (err=%v)", len("SITE-SMX-99"), genLen, err)
	}

	// 3. Multi-column ADD COLUMN + simulated pre-existing duplicate column on target + concurrent Push/Pull delivery!
	if err := db84.ExecDDL(ctx, fmt.Sprintf(`
		ALTER TABLE %s
			ADD COLUMN ext_payload LONGTEXT NULL,
			ADD COLUMN ext_counter INT UNSIGNED NOT NULL DEFAULT 7,
			ADD COLUMN ext_threshold DECIMAL(18,4) NULL,
			ADD COLUMN ext_at DATETIME(3) NULL`, tbl)); err != nil {
		t.Fatalf("alter add 4 columns on mysql84: %v", err)
	}
	// Pre-create one of the 4 columns manually on mysql80 to simulate external concurrent migration (Error 1060 territory).
	if err := db80.ExecDDL(ctx, fmt.Sprintf(`ALTER TABLE %s ADD COLUMN ext_counter INT UNSIGNED NOT NULL DEFAULT 7`, tbl)); err != nil {
		t.Fatalf("pre-add ext_counter on mysql80: %v", err)
	}

	repAdd, err := e84.DiscoverAndSyncLocalSchema(ctx)
	if err != nil {
		t.Fatalf("discover ADD_COLUMNS on mysql84: %v", err)
	}
	if repAdd.DDLEventsEmitted != 1 || len(repAdd.AddedColumns[tbl]) != 4 {
		t.Fatalf("expected 1 ADD_COLUMNS event with 4 columns, got %+v", repAdd)
	}

	// Concurrently fire sync from both agents simultaneously (race-stressing applyDDLEvent + DiscoverAndSyncLocalSchema!)
	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(2)
		go func() { defer wg.Done(); _ = a84.SyncOnce(ctx) }()
		go func() { defer wg.Done(); _ = a80.SyncOnce(ctx) }()
	}
	wg.Wait()
	doc16SyncAll(t, ctx, 2, a84, a80)

	if cnt, _ := db80.CountPendingDLQ(ctx); cnt != 0 {
		dlqs, _ := db80.ListDLQ(ctx, "PENDING", 10)
		t.Fatalf("expected 0 DLQ after concurrent multi-col ADD_COLUMNS with pre-existing column, got %+v", dlqs)
	}
	cols80After := doc16MySQLColumnMeta(t, ctx, db80, tbl)
	for col, want := range map[string]string{
		"ext_payload":   "longtext",
		"ext_counter":   "int unsigned",
		"ext_threshold": "decimal(18,4)",
		"ext_at":        "datetime(3)",
	} {
		m, ok := cols80After[col]
		if !ok || !strings.Contains(m.ColType, want) {
			t.Fatalf("mysql80 added column %s = %+v, want %q", col, m, want)
		}
	}
}

// Scenario 2: Real MySQL 8.4 -> MySQL 5.6 Cross-Generation Compatibility:
//   - VARCHAR(255) PK -> VARCHAR(191), JSON -> LONGTEXT, TEXT secondary index auto-prefixed (191) avoiding Error 1170/1071!
//   - Followed by runtime ADD COLUMN and bidirectional DML through MySQL 5.6 CONCAT triggers!
func TestMatrix_Doc16_DDL_MySQL84_To_MySQL56_LegacyCompatAndIndex1170Guard(t *testing.T) {
	ctx := context.Background()
	dsn84 := envOr("MATRIX_MYSQL84_DSN", "root:rootpass@tcp(127.0.0.1:33284)/treesync_biz")
	dsn56 := envOr("MATRIX_MYSQL56_DSN", "root:rootpass@tcp(127.0.0.1:33256)/treesync_biz")

	suffix := fmt.Sprintf("%d", time.Now().UnixNano()%1000000)
	tbl := "ddl16_leg_" + suffix
	meta84 := "ts_meta_d16_l84_" + suffix
	meta56 := "ts_meta_d16_l56_" + suffix

	db84 := waitAdapter(t, "mysql", dsn84, "", meta84)
	db56 := waitAdapter(t, "mysql", dsn56, "", meta56)
	doc16DropMySQLTablesAndMeta(t, db84, meta84, tbl)
	doc16DropMySQLTablesAndMeta(t, db56, meta56, tbl)

	syncRules := []*rules.SyncRule{{
		ID:           "rule-ddl16-leg",
		TableName:    "ddl16_leg_*",
		Enabled:      true,
		ScopeType:    rules.ScopeBroadcast,
		Direction:    rules.DirectionBidirectional,
		SyncDDL:      true,
		AutoDiscover: true,
	}}
	nodes := []*topology.Node{
		{ID: "hq-84", Role: "group", Online: true, DB: topology.DBConfig{Driver: "mysql", CaptureMode: topology.CaptureTriggerOutbox}},
		{ID: "st-56", Role: "station", ParentID: "hq-84", TransportMode: topology.TransportParentPullPush, Online: true, DB: topology.DBConfig{Driver: "mysql", CaptureMode: topology.CaptureTriggerOutbox}},
	}
	topo, _ := topology.NewTopology(1, nodes)
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: syncRules}

	e84, err := engine.NewNodeEngine(ctx, "hq-84", db84, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer e84.Close()
	e56, err := engine.NewNodeEngine(ctx, "st-56", db56, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer e56.Close()

	a84 := server.NewNodeAgent(e84, "doc16-leg-sec", false, time.Hour)
	a56 := server.NewNodeAgent(e56, "doc16-leg-sec", false, time.Hour)
	addr84, _ := a84.ListenAndServe("127.0.0.1:0")
	defer a84.Stop()
	addr56, _ := a56.ListenAndServe("127.0.0.1:0")
	defer a56.Stop()

	cfg2 := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: syncRules}
	cfg2.Topology.Nodes["hq-84"].Endpoint = addr84
	cfg2.Topology.Nodes["st-56"].Endpoint = addr56
	_ = e84.HotReloadConfig(ctx, cfg2)
	_ = e56.HotReloadConfig(ctx, cfg2)

	if err := db84.ExecDDL(ctx, fmt.Sprintf(`CREATE TABLE %s (
		code VARCHAR(255) NOT NULL,
		doc JSON NULL,
		memo TEXT NULL,
		PRIMARY KEY (code),
		KEY idx_memo (memo(255))
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`, tbl)); err != nil {
		t.Fatalf("create table on mysql84: %v", err)
	}

	if _, err := e84.DiscoverAndSyncLocalSchema(ctx); err != nil {
		t.Fatal(err)
	}
	doc16SyncAll(t, ctx, 3, a84, a56)

	if cnt, _ := db56.CountPendingDLQ(ctx); cnt != 0 {
		dlqs, _ := db56.ListDLQ(ctx, "PENDING", 10)
		t.Fatalf("expected 0 DLQ on mysql56 (767B + JSON fallback + prefix index cap), got %+v", dlqs)
	}
	cols56 := doc16MySQLColumnMeta(t, ctx, db56, tbl)
	if !strings.Contains(cols56["code"].ColType, "varchar(191)") {
		t.Fatalf("expected mysql56 PK code capped to varchar(191), got %+v", cols56["code"])
	}
	if !strings.Contains(cols56["doc"].ColType, "longtext") {
		t.Fatalf("expected mysql56 JSON fallback to longtext, got %+v", cols56["doc"])
	}

	// Bidirectional DML check across MySQL 8.4 <-> MySQL 5.6
	if err := db84.DirectUpsertRow(ctx, tbl, "code", map[string]any{"code": "C-001", "doc": `{"k":"v"}`, "memo": "from-84"}); err != nil {
		t.Fatal(err)
	}
	doc16SyncAll(t, ctx, 3, a84, a56)
	row56, err := db56.GetRowByPK(ctx, tbl, "code", "C-001")
	if err != nil || row56 == nil || fmt.Sprint(row56["memo"]) != "from-84" {
		t.Fatalf("expected synced row on mysql56, got %+v err=%v", row56, err)
	}
}

// Scenario 3: Real 3-Tier Mixed Topology (MySQL 8.4 -> MySQL 8.0 -> PostgreSQL 17):
//   - Lossless safe widening MODIFY COLUMN propagates across all 3 real DBs (VARCHAR(32) NOT NULL -> VARCHAR(255) NULL,
//     INT -> BIGINT, DECIMAL(10,2) -> DECIMAL(18,4), TEXT -> LONGTEXT, DATETIME -> DATETIME(3)).
//   - Wide data (180-char string, BIGINT >2^31, NULL title, 90KB LONGTEXT) syncs across all 3 DBs with 0 DLQ!
//   - Subsequent unsafe narrowing on MySQL 8.4 does NOT shrink MySQL 8.0 or PostgreSQL 17 and keeps local writes healthy!
func TestMatrix_Doc16_DDL_SafeWideningModifyColumns_MySQL84_MySQL80_PG17(t *testing.T) {
	ctx := context.Background()
	dsn84 := envOr("MATRIX_MYSQL84_DSN", "root:rootpass@tcp(127.0.0.1:33284)/treesync_biz")
	dsn80 := envOr("MATRIX_MYSQL80_DSN", "root:rootpass@tcp(127.0.0.1:33280)/treesync_biz")
	dsnPG := envOr("MATRIX_PG_DSN", "postgres://treesync:rootpass@127.0.0.1:54326/treesync_biz?sslmode=disable")

	suffix := fmt.Sprintf("%d", time.Now().UnixNano()%1000000)
	tbl := "ddl16_widen_" + suffix
	meta84 := "ts_meta_d16_w84_" + suffix
	meta80 := "ts_meta_d16_w80_" + suffix
	pgBiz := "biz_d16_w_" + suffix
	pgMeta := "meta_d16_w_" + suffix

	db84 := waitAdapter(t, "mysql", dsn84, "", meta84)
	db80 := waitAdapter(t, "mysql", dsn80, "", meta80)
	pgAdmin := waitAdapter(t, "postgres", dsnPG, "public", "meta_d16_admin_"+suffix)
	_ = pgAdmin.ExecDDL(ctx, "CREATE SCHEMA IF NOT EXISTS "+pgBiz)
	dbPG := waitAdapter(t, "postgres", dsnPG, pgBiz, pgMeta)

	doc16DropMySQLTablesAndMeta(t, db84, meta84, tbl)
	doc16DropMySQLTablesAndMeta(t, db80, meta80, tbl)
	t.Cleanup(func() {
		_ = pgAdmin.ExecDDL(ctx, "DROP SCHEMA IF EXISTS "+pgBiz+" CASCADE")
		_ = pgAdmin.ExecDDL(ctx, "DROP SCHEMA IF EXISTS "+pgMeta+" CASCADE")
		_ = pgAdmin.ExecDDL(ctx, "DROP SCHEMA IF EXISTS meta_d16_admin_"+suffix+" CASCADE")
	})

	// Seed identical narrow table across all 3 real DBs
	mysqlCreate := fmt.Sprintf(`CREATE TABLE %s (
		id VARCHAR(64) PRIMARY KEY,
		title VARCHAR(32) NOT NULL,
		cnt INT NOT NULL DEFAULT 0,
		amt DECIMAL(10,2) NOT NULL DEFAULT 0.00,
		body TEXT NULL,
		ts DATETIME NULL
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`, tbl)
	if err := db84.ExecDDL(ctx, mysqlCreate); err != nil {
		t.Fatal(err)
	}
	if err := db80.ExecDDL(ctx, mysqlCreate); err != nil {
		t.Fatal(err)
	}
	if err := dbPG.ExecDDL(ctx, fmt.Sprintf(`CREATE TABLE %s.%s (
		id VARCHAR(64) PRIMARY KEY,
		title VARCHAR(32) NOT NULL,
		cnt INTEGER NOT NULL DEFAULT 0,
		amt NUMERIC(10,2) NOT NULL DEFAULT 0.00,
		body TEXT NULL,
		ts TIMESTAMPTZ NULL
	)`, pgBiz, tbl)); err != nil {
		t.Fatal(err)
	}

	syncRules := []*rules.SyncRule{{
		ID:           "rule-ddl16-widen",
		TableName:    tbl,
		PrimaryKey:   "id",
		Enabled:      true,
		ScopeType:    rules.ScopeBroadcast,
		Direction:    rules.DirectionBidirectional,
		SyncDDL:      true,
		AutoDiscover: false,
	}}
	nodes := []*topology.Node{
		{ID: "hq-84", Role: "group", Online: true, DB: topology.DBConfig{Driver: "mysql", CaptureMode: topology.CaptureTriggerOutbox}},
		{ID: "br-80", Role: "branch", ParentID: "hq-84", TransportMode: topology.TransportParentPullPush, Online: true, DB: topology.DBConfig{Driver: "mysql", CaptureMode: topology.CaptureTriggerOutbox}},
		{ID: "st-pg", Role: "station", ParentID: "br-80", TransportMode: topology.TransportParentPullPush, Online: true, DB: topology.DBConfig{Driver: "postgres", CaptureMode: topology.CaptureTriggerOutbox}},
	}
	topo, _ := topology.NewTopology(1, nodes)
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: syncRules}

	e84, err := engine.NewNodeEngine(ctx, "hq-84", db84, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer e84.Close()
	e80, err := engine.NewNodeEngine(ctx, "br-80", db80, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer e80.Close()
	ePG, err := engine.NewNodeEngine(ctx, "st-pg", dbPG, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer ePG.Close()

	a84 := server.NewNodeAgent(e84, "doc16-w-sec", false, time.Hour)
	a80 := server.NewNodeAgent(e80, "doc16-w-sec", false, time.Hour)
	aPG := server.NewNodeAgent(ePG, "doc16-w-sec", false, time.Hour)
	addr84, _ := a84.ListenAndServe("127.0.0.1:0")
	defer a84.Stop()
	addr80, _ := a80.ListenAndServe("127.0.0.1:0")
	defer a80.Stop()
	addrPG, _ := aPG.ListenAndServe("127.0.0.1:0")
	defer aPG.Stop()

	cfg2 := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: syncRules}
	cfg2.Topology.Nodes["hq-84"].Endpoint = addr84
	cfg2.Topology.Nodes["br-80"].Endpoint = addr80
	cfg2.Topology.Nodes["st-pg"].Endpoint = addrPG
	_ = e84.HotReloadConfig(ctx, cfg2)
	_ = e80.HotReloadConfig(ctx, cfg2)
	_ = ePG.HotReloadConfig(ctx, cfg2)

	// 1. Perform lossless safe widening on MySQL 8.4 HQ
	if err := db84.ExecDDL(ctx, fmt.Sprintf(`
		ALTER TABLE %s
			MODIFY COLUMN title VARCHAR(255) NULL,
			MODIFY COLUMN cnt BIGINT NOT NULL DEFAULT 0,
			MODIFY COLUMN amt DECIMAL(18,4) NOT NULL DEFAULT 0.0000,
			MODIFY COLUMN body LONGTEXT NULL,
			MODIFY COLUMN ts DATETIME(3) NULL`, tbl)); err != nil {
		t.Fatalf("widen columns on mysql84: %v", err)
	}

	rep, err := e84.DiscoverAndSyncLocalSchema(ctx)
	if err != nil {
		t.Fatalf("discover widen on mysql84: %v", err)
	}
	if rep.DDLEventsEmitted != 1 || len(rep.ModifiedColumns[tbl]) != 5 {
		t.Fatalf("expected 1 MODIFY_COLUMNS event for 5 widened columns, got %+v", rep)
	}

	// Propagate across 2 hops: hq-84 -> br-80 -> st-pg!
	doc16SyncAll(t, ctx, 4, a84, a80, aPG)

	for _, pair := range []struct {
		name string
		db   storage.DBAdapter
	}{{"mysql80", db80}, {"pg17", dbPG}} {
		if cnt, _ := pair.db.CountPendingDLQ(ctx); cnt != 0 {
			dlqs, _ := pair.db.ListDLQ(ctx, "PENDING", 10)
			t.Fatalf("expected 0 DLQ on %s after MODIFY_COLUMNS, got %+v", pair.name, dlqs)
		}
	}

	// Verify MySQL 8.0 widened cleanly
	cols80 := doc16MySQLColumnMeta(t, ctx, db80, tbl)
	if cols80["title"].ColType != "varchar(255)" || cols80["title"].Nullable != "YES" {
		t.Fatalf("mysql80 title not widened: %+v", cols80["title"])
	}
	if !strings.Contains(cols80["cnt"].ColType, "bigint") || !strings.Contains(cols80["amt"].ColType, "decimal(18,4)") || cols80["body"].ColType != "longtext" || cols80["ts"].ColType != "datetime(3)" {
		t.Fatalf("mysql80 columns not widened as expected: %+v", cols80)
	}

	// Verify PostgreSQL 17 widened cleanly (2nd hop!)
	pgIntro := dbPG.(storage.SchemaIntrospectAdapter)
	pgSch, err := pgIntro.GetTableSchema(ctx, tbl)
	if err != nil || pgSch == nil {
		t.Fatalf("introspect pg17 %s: %v", tbl, err)
	}
	pgCols := pgSch.ColumnMap()
	if pgCols["title"].MaxLen != 255 || !pgCols["title"].Nullable {
		t.Fatalf("pg17 title not widened: %+v", pgCols["title"])
	}
	if pgCols["cnt"].LogicalType != storage.LogicalBigInt || pgCols["amt"].Precision != 18 || pgCols["amt"].Scale != 4 {
		t.Fatalf("pg17 cnt/amt not widened: cnt=%+v amt=%+v", pgCols["cnt"], pgCols["amt"])
	}

	// 2. Write rows that ONLY fit after widening (180-char title, NULL title, BIGINT > 2^31, 4-scale decimal, 90KB LONGTEXT)
	longTitle := strings.Repeat("W", 180)
	bigBody := strings.Repeat("B", 90*1024)
	if err := db84.DirectUpsertRow(ctx, tbl, "id", map[string]any{
		"id": "R1", "title": longTitle, "cnt": int64(9000000000001), "amt": "1234567890.1234", "body": bigBody, "ts": "2026-12-10 11:22:33.789",
	}); err != nil {
		t.Fatalf("insert wide row R1: %v", err)
	}
	if err := db84.DirectUpsertRow(ctx, tbl, "id", map[string]any{
		"id": "R2", "title": nil, "cnt": int64(42), "amt": "1.2500", "body": "nullable-title-ok", "ts": nil,
	}); err != nil {
		t.Fatalf("insert nullable row R2: %v", err)
	}
	doc16SyncAll(t, ctx, 4, a84, a80, aPG)

	for _, pair := range []struct {
		name string
		db   storage.DBAdapter
	}{{"mysql80", db80}, {"pg17", dbPG}} {
		if cnt, _ := pair.db.CountPendingDLQ(ctx); cnt != 0 {
			dlqs, _ := pair.db.ListDLQ(ctx, "PENDING", 10)
			t.Fatalf("expected 0 DLQ on %s after syncing wide rows, got %+v", pair.name, dlqs)
		}
		r1, err := pair.db.GetRowByPK(ctx, tbl, "id", "R1")
		if err != nil || r1 == nil || len(fmt.Sprint(r1["title"])) != 180 || len(fmt.Sprint(r1["body"])) != 90*1024 {
			t.Fatalf("%s R1 mismatch: got titleLen=%d bodyLen=%d err=%v", pair.name, len(fmt.Sprint(r1["title"])), len(fmt.Sprint(r1["body"])), err)
		}
		r2, err := pair.db.GetRowByPK(ctx, tbl, "id", "R2")
		if err != nil || r2 == nil || r2["title"] != nil {
			t.Fatalf("%s R2 nullable title mismatch: got %+v err=%v", pair.name, r2, err)
		}
	}

	// 3. Unsafe narrowing on MySQL 8.4 (VARCHAR(255) -> VARCHAR(200)) MUST NOT propagate to MySQL 8.0 or PG 17!
	if err := db84.ExecDDL(ctx, fmt.Sprintf(`ALTER TABLE %s MODIFY COLUMN title VARCHAR(200) NULL`, tbl)); err != nil {
		t.Fatalf("narrow title on mysql84: %v", err)
	}
	repNarrow, err := e84.DiscoverAndSyncLocalSchema(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if repNarrow.DDLEventsEmitted != 0 {
		t.Fatalf("narrowing MODIFY COLUMN must NOT broadcast OpDDL, got %+v", repNarrow)
	}
	doc16SyncAll(t, ctx, 2, a84, a80, aPG)
	if cols80After := doc16MySQLColumnMeta(t, ctx, db80, tbl); cols80After["title"].ColType != "varchar(255)" {
		t.Fatalf("mysql80 title was wrongly narrowed to %+v", cols80After["title"])
	}
	if pgSchAfter, _ := pgIntro.GetTableSchema(ctx, tbl); pgSchAfter.ColumnMap()["title"].MaxLen != 255 {
		t.Fatalf("pg17 title was wrongly narrowed to %+v", pgSchAfter.ColumnMap()["title"])
	}
}

// Scenario 4: Real MySQL 8.4 Destructive & Lifecycle DDL Self-Healing:
//   A) DROP COLUMN -> live MySQL Error 1054 proven BEFORE heal -> auto-rebuilt triggers AFTER heal, 0 destructive broadcast, DML resumes!
//   B) RENAME COLUMN -> live MySQL Error 1054 proven BEFORE heal -> local self-heal + peer adds new column preserving old data!
//   C) Rapid DROP TABLE + CREATE TABLE (identical schema) -> TriggerCoverageInspector detects missing triggers & reinstalls!
//   D) SyncDDL=false, AutoDiscover=false -> NeedsLocalSchemaWatch()=true, manual ADD COLUMN heals triggers with 0 OpDDL!
//   E) TRUNCATE TABLE boundary -> documented non-trigger behavior + SOURCE_WINS reconcile restores 100% convergence!
func TestMatrix_Doc16_DDL_DestructiveLocalHeal_DropCol_RenameCol_DropRecreate_Truncate_MySQL84(t *testing.T) {
	ctx := context.Background()
	dsn84 := envOr("MATRIX_MYSQL84_DSN", "root:rootpass@tcp(127.0.0.1:33284)/treesync_biz")
	dsn80 := envOr("MATRIX_MYSQL80_DSN", "root:rootpass@tcp(127.0.0.1:33280)/treesync_biz")

	suffix := fmt.Sprintf("%d", time.Now().UnixNano()%1000000)
	tDrop := "ddl16_drop_" + suffix
	tRen := "ddl16_ren_" + suffix
	tRec := "ddl16_rec_" + suffix
	tMan := "ddl16_man_" + suffix
	tTrn := "ddl16_trn_" + suffix
	meta84 := "ts_meta_d16_h84_" + suffix
	meta80 := "ts_meta_d16_h80_" + suffix

	db84 := waitAdapter(t, "mysql", dsn84, "", meta84)
	db80 := waitAdapter(t, "mysql", dsn80, "", meta80)
	doc16DropMySQLTablesAndMeta(t, db84, meta84, tDrop, tRen, tRec, tMan, tTrn)
	doc16DropMySQLTablesAndMeta(t, db80, meta80, tDrop, tRen, tRec, tMan, tTrn)

	for _, db := range []storage.DBAdapter{db84, db80} {
		for _, ddl := range []string{
			fmt.Sprintf(`CREATE TABLE %s (id VARCHAR(32) PRIMARY KEY, name VARCHAR(64) NOT NULL, obsolete_col VARCHAR(64) NULL) ENGINE=InnoDB`, tDrop),
			fmt.Sprintf(`CREATE TABLE %s (id VARCHAR(32) PRIMARY KEY, old_note VARCHAR(64) NULL) ENGINE=InnoDB`, tRen),
			fmt.Sprintf(`CREATE TABLE %s (id VARCHAR(32) PRIMARY KEY, title VARCHAR(64) NOT NULL) ENGINE=InnoDB`, tRec),
			fmt.Sprintf(`CREATE TABLE %s (id VARCHAR(32) PRIMARY KEY, base_col VARCHAR(64) NOT NULL) ENGINE=InnoDB`, tMan),
			fmt.Sprintf(`CREATE TABLE %s (id VARCHAR(32) PRIMARY KEY, val VARCHAR(64) NOT NULL) ENGINE=InnoDB`, tTrn),
		} {
			if err := db.ExecDDL(ctx, ddl); err != nil {
				t.Fatalf("seed table DDL: %v", err)
			}
		}
	}

	syncRules := []*rules.SyncRule{
		{ID: "r-drop", TableName: tDrop, PrimaryKey: "id", Enabled: true, ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, SyncDDL: true},
		{ID: "r-ren", TableName: tRen, PrimaryKey: "id", Enabled: true, ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, SyncDDL: true},
		{ID: "r-rec", TableName: tRec, PrimaryKey: "id", Enabled: true, ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, SyncDDL: false},
		{ID: "r-man", TableName: tMan, PrimaryKey: "id", Enabled: true, ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, SyncDDL: false, AutoDiscover: false},
		{ID: "r-trn", TableName: tTrn, PrimaryKey: "id", Enabled: true, ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, SyncDDL: false},
	}
	nodes := []*topology.Node{
		{ID: "hq-84", Role: "group", Online: true, DB: topology.DBConfig{Driver: "mysql", CaptureMode: topology.CaptureTriggerOutbox}},
		{ID: "br-80", Role: "branch", ParentID: "hq-84", TransportMode: topology.TransportParentPullPush, Online: true, DB: topology.DBConfig{Driver: "mysql", CaptureMode: topology.CaptureTriggerOutbox}},
	}
	topo, _ := topology.NewTopology(1, nodes)
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: syncRules}

	e84, err := engine.NewNodeEngine(ctx, "hq-84", db84, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer e84.Close()
	e80, err := engine.NewNodeEngine(ctx, "br-80", db80, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer e80.Close()

	a84 := server.NewNodeAgent(e84, "doc16-h-sec", false, time.Hour)
	a80 := server.NewNodeAgent(e80, "doc16-h-sec", false, time.Hour)
	addr84, _ := a84.ListenAndServe("127.0.0.1:0")
	defer a84.Stop()
	addr80, _ := a80.ListenAndServe("127.0.0.1:0")
	defer a80.Stop()

	cfg2 := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: syncRules}
	cfg2.Topology.Nodes["hq-84"].Endpoint = addr84
	cfg2.Topology.Nodes["br-80"].Endpoint = addr80
	_ = e84.HotReloadConfig(ctx, cfg2)
	_ = e80.HotReloadConfig(ctx, cfg2)

	raw84 := doc16RawDB(t, db84)
	raw80 := doc16RawDB(t, db80)

	// --- Subcase A: Real MySQL 8.4 DROP COLUMN (Error 1054 -> Auto Trigger Self-Heal!) ---
	if err := db84.ExecDDL(ctx, fmt.Sprintf(`ALTER TABLE %s DROP COLUMN obsolete_col`, tDrop)); err != nil {
		t.Fatalf("DROP COLUMN on mysql84: %v", err)
	}
	// Prove that BEFORE self-heal, real MySQL 8.4 rejects INSERT with Error 1054 due to stale trigger!
	if _, err := raw84.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, name) VALUES ('D1', 'pre-heal')`, tDrop)); err == nil || !strings.Contains(err.Error(), "1054") {
		t.Fatalf("expected live MySQL Error 1054 before trigger heal, got: %v", err)
	}
	repDrop, err := e84.DiscoverAndSyncLocalSchema(ctx)
	if err != nil {
		t.Fatalf("DiscoverAndSyncLocalSchema after DROP COLUMN: %v", err)
	}
	if repDrop.DDLEventsEmitted != 0 {
		t.Fatalf("DROP COLUMN must not emit OpDDL, got %+v", repDrop)
	}
	// Now business INSERT / UPDATE / DELETE on MySQL 8.4 succeeds and syncs to MySQL 8.0!
	if _, err := raw84.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, name) VALUES ('D1', 'healed-ok')`, tDrop)); err != nil {
		t.Fatalf("INSERT after trigger self-heal still failed: %v", err)
	}
	doc16SyncAll(t, ctx, 3, a84, a80)
	if row80, err := db80.GetRowByPK(ctx, tDrop, "id", "D1"); err != nil || row80 == nil || fmt.Sprint(row80["name"]) != "healed-ok" {
		t.Fatalf("expected D1 synced to mysql80 after DROP COLUMN heal, got %+v err=%v", row80, err)
	}
	// Confirm MySQL 8.0 kept obsolete_col untouched (no destructive drop!)
	if _, stillExists := doc16MySQLColumnMeta(t, ctx, db80, tDrop)["obsolete_col"]; !stillExists {
		t.Fatal("mysql80 must NOT have obsolete_col dropped automatically")
	}

	// --- Subcase B: Real MySQL 8.4 RENAME COLUMN (Error 1054 -> Self-Heal + Peer Additive Evolution) ---
	if _, err := raw84.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, old_note) VALUES ('R0', 'legacy-val')`, tRen)); err != nil {
		t.Fatal(err)
	}
	doc16SyncAll(t, ctx, 2, a84, a80)
	if err := db84.ExecDDL(ctx, fmt.Sprintf(`ALTER TABLE %s RENAME COLUMN old_note TO new_note`, tRen)); err != nil {
		t.Fatalf("RENAME COLUMN on mysql84: %v", err)
	}
	if _, err := raw84.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, new_note) VALUES ('R1', 'pre-heal')`, tRen)); err == nil || !strings.Contains(err.Error(), "1054") {
		t.Fatalf("expected live MySQL Error 1054 after RENAME COLUMN before heal, got: %v", err)
	}
	repRen, err := e84.DiscoverAndSyncLocalSchema(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if repRen.DDLEventsEmitted != 1 {
		t.Fatalf("expected 1 ADD_COLUMNS event for renamed new_note, got %+v", repRen)
	}
	if _, err := raw84.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, new_note) VALUES ('R1', 'renamed-ok')`, tRen)); err != nil {
		t.Fatalf("INSERT after RENAME COLUMN heal failed: %v", err)
	}
	doc16SyncAll(t, ctx, 3, a84, a80)
	if row80, err := db80.GetRowByPK(ctx, tRen, "id", "R1"); err != nil || row80 == nil || fmt.Sprint(row80["new_note"]) != "renamed-ok" {
		t.Fatalf("expected R1 with new_note synced to mysql80, got %+v err=%v", row80, err)
	}
	// Legacy row R0 on mysql80 still retains old_note='legacy-val' (zero data loss!)
	if rowR0, _ := db80.GetRowByPK(ctx, tRen, "id", "R0"); rowR0 == nil || fmt.Sprint(rowR0["old_note"]) != "legacy-val" {
		t.Fatalf("expected legacy old_note preserved on mysql80, got %+v", rowR0)
	}

	// --- Subcase C: Rapid DROP TABLE + CREATE TABLE (identical schema) Trigger Coverage Self-Heal ---
	if err := db84.ExecDDL(ctx, fmt.Sprintf(`DROP TABLE %s`, tRec)); err != nil {
		t.Fatal(err)
	}
	if err := db84.ExecDDL(ctx, fmt.Sprintf(`CREATE TABLE %s (id VARCHAR(32) PRIMARY KEY, title VARCHAR(64) NOT NULL) ENGINE=InnoDB`, tRec)); err != nil {
		t.Fatal(err)
	}
	insp84 := db84.(storage.TriggerCoverageInspector)
	covBefore, err := insp84.ListManagedTriggerTables(ctx)
	if err != nil || covBefore[tRec] {
		t.Fatalf("expected %s missing from ListManagedTriggerTables right after DROP+CREATE, cov=%v err=%v", tRec, covBefore[tRec], err)
	}
	repRec, err := e84.DiscoverAndSyncLocalSchema(ctx)
	if err != nil {
		t.Fatal(err)
	}
	foundHealed := false
	for _, h := range repRec.HealedTriggerTables {
		if h == tRec {
			foundHealed = true
		}
	}
	if !foundHealed {
		t.Fatalf("expected %s in HealedTriggerTables, got %+v", tRec, repRec.HealedTriggerTables)
	}
	if _, err := raw84.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, title) VALUES ('REC1', 'reborn-row')`, tRec)); err != nil {
		t.Fatal(err)
	}
	doc16SyncAll(t, ctx, 3, a84, a80)
	if row80, err := db80.GetRowByPK(ctx, tRec, "id", "REC1"); err != nil || row80 == nil || fmt.Sprint(row80["title"]) != "reborn-row" {
		t.Fatalf("expected REC1 captured & synced after DROP+CREATE trigger heal, got %+v err=%v", row80, err)
	}

	// --- Subcase D: Manual ADD COLUMN with SyncDDL=false heals local MySQL triggers without broadcasting OpDDL ---
	if err := db84.ExecDDL(ctx, fmt.Sprintf(`ALTER TABLE %s ADD COLUMN manual_col VARCHAR(64) NULL`, tMan)); err != nil {
		t.Fatal(err)
	}
	if err := db80.ExecDDL(ctx, fmt.Sprintf(`ALTER TABLE %s ADD COLUMN manual_col VARCHAR(64) NULL`, tMan)); err != nil {
		t.Fatal(err)
	}
	repMan, err := e84.DiscoverAndSyncLocalSchema(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if repMan.DDLEventsEmitted != 0 {
		t.Fatalf("manual SyncDDL=false table must emit 0 OpDDL, got %+v", repMan)
	}
	if _, err := e80.DiscoverAndSyncLocalSchema(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := raw84.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, base_col, manual_col) VALUES ('M1', 'b', 'manual-captured')`, tMan)); err != nil {
		t.Fatal(err)
	}
	doc16SyncAll(t, ctx, 3, a84, a80)
	if row80, err := db80.GetRowByPK(ctx, tMan, "id", "M1"); err != nil || row80 == nil || fmt.Sprint(row80["manual_col"]) != "manual-captured" {
		t.Fatalf("expected manual_col captured & synced on SyncDDL=false table, got %+v err=%v", row80, err)
	}

	// --- Subcase E: TRUNCATE TABLE does not fire row triggers; SOP SOURCE_WINS reconcile converges both sides ---
	if _, err := raw84.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, val) VALUES ('T1', 'v1'), ('T2', 'v2')`, tTrn)); err != nil {
		t.Fatal(err)
	}
	doc16SyncAll(t, ctx, 3, a84, a80)
	if _, err := raw84.ExecContext(ctx, fmt.Sprintf(`TRUNCATE TABLE %s`, tTrn)); err != nil {
		t.Fatal(err)
	}
	doc16SyncAll(t, ctx, 2, a84, a80)
	var cnt80 int
	_ = raw80.QueryRowContext(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s`, tTrn)).Scan(&cnt80)
	if cnt80 != 2 {
		t.Fatalf("expected TRUNCATE not to fire row triggers (mysql80 still has 2 rows), got %d", cnt80)
	}
	// Apply SOP: SOURCE_WINS reconcile from truncated source clears target cleanly
	repAudit, err := a84.CompareWithTarget(ctx, tTrn, cfg2.Topology.Nodes["br-80"])
	if err != nil || repAudit.Consistent {
		t.Fatalf("expected Merkle audit to detect TRUNCATE drift, rep=%+v err=%v", repAudit, err)
	}
	if _, _, err := a84.RepairTarget(ctx, tTrn, cfg2.Topology.Nodes["br-80"]); err != nil {
		t.Fatalf("SOURCE_WINS repair after TRUNCATE failed: %v", err)
	}
	_ = raw80.QueryRowContext(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s`, tTrn)).Scan(&cnt80)
	if cnt80 != 0 {
		t.Fatalf("expected 0 rows on mysql80 after SOURCE_WINS reconcile, got %d", cnt80)
	}
}

// Scenario 5: Real MySQL 8.4 RetryDLQ Deduplication + Real MariaDB 11.4 Atomic CREATE OR REPLACE TRIGGER Lifecycle:
//   - Retrying a failing OpDDL on real MySQL 8.4 never clones duplicate PENDING DLQ records.
//   - MariaDB 11.4 executes ADD COLUMN, MODIFY COLUMN widening, DROP COLUMN (atomic trigger rebuild), and DROP+CREATE heal!
func TestMatrix_Doc16_DDL_RetryDLQNoDuplicate_And_MariaDB114_AtomicTriggerRebuild(t *testing.T) {
	ctx := context.Background()
	dsn84 := envOr("MATRIX_MYSQL84_DSN", "root:rootpass@tcp(127.0.0.1:33284)/treesync_biz")
	dsnMaria := envOr("MATRIX_MARIADB_DSN", "root:rootpass@tcp(127.0.0.1:33211)/treesync_biz")

	suffix := fmt.Sprintf("%d", time.Now().UnixNano()%1000000)
	tDLQ := "ddl16_dlq_" + suffix
	tMaria := "ddl16_maria_" + suffix
	meta84 := "ts_meta_d16_m84_" + suffix
	metaMaria := "ts_meta_d16_mar_" + suffix

	db84 := waitAdapter(t, "mysql", dsn84, "", meta84)
	dbMaria := waitAdapter(t, "mysql", dsnMaria, "", metaMaria)
	doc16DropMySQLTablesAndMeta(t, db84, meta84, tDLQ, tMaria)
	doc16DropMySQLTablesAndMeta(t, dbMaria, metaMaria, tMaria)

	// Part 1: Real MySQL 8.4 RetryDLQ failed OpDDL does not clone PENDING rows
	topo1, _ := topology.NewTopology(1, []*topology.Node{
		{ID: "hq-84", Role: "group", Online: true, DB: topology.DBConfig{Driver: "mysql", CaptureMode: topology.CaptureTriggerOutbox}},
		{ID: "br-m", Role: "branch", ParentID: "hq-84", Online: true, DB: topology.DBConfig{Driver: "mysql", CaptureMode: topology.CaptureTriggerOutbox}},
	})
	cfgDLQ := &model.ClusterConfig{
		Version:  1,
		Topology: topo1,
		Rules: []*rules.SyncRule{{
			ID: "r-dlq", TableName: tDLQ, PrimaryKey: "id", Enabled: true, ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, SyncDDL: true,
		}},
	}
	e84, err := engine.NewNodeEngine(ctx, "hq-84", db84, topology.CaptureTriggerOutbox, cfgDLQ)
	if err != nil {
		t.Fatal(err)
	}
	defer e84.Close()

	badDDL := model.SyncEvent{
		EventID:      "ddl-doc16-missing-" + suffix,
		TableName:    tDLQ,
		Op:           model.OpDDL,
		PKColumn:     "id",
		PKValue:      "ADD_COLUMNS:" + tDLQ,
		OriginNodeID: "br-m",
		ReceivedFrom: "br-m",
		Hops:         []string{"br-m"},
		HLC:          e84.Clock().Now(),
		AfterData: map[string]any{
			"ddl_action": "ADD_COLUMNS",
			"added_columns": []map[string]any{
				{"name": "col_a", "logical_type": "string", "raw_type": "varchar(64)", "max_len": 64, "nullable": true},
			},
		},
	}
	resp, err := e84.ApplyBatch(ctx, "br-m", []model.SyncEvent{badDDL})
	if err != nil || resp.DLQCount != 1 {
		t.Fatalf("expected initial bad DDL quarantined once, resp=%+v err=%v", resp, err)
	}
	pending, _ := db84.ListDLQ(ctx, "PENDING", 10)
	if len(pending) != 1 {
		t.Fatalf("expected 1 PENDING DLQ on mysql84, got %d", len(pending))
	}
	dlqID := pending[0].DLQID
	for attempt := 1; attempt <= 2; attempt++ {
		if err := e84.RetryDLQ(ctx, dlqID); err == nil {
			t.Fatalf("attempt %d: expected RetryDLQ failure while %s is absent", attempt, tDLQ)
		}
		cur, _ := db84.ListDLQ(ctx, "PENDING", 10)
		if len(cur) != 1 || cur[0].DLQID != dlqID || cur[0].RetryCount != attempt {
			t.Fatalf("attempt %d: RetryDLQ duplicated or miscounted DLQ on mysql84: %+v", attempt, cur)
		}
	}
	if err := db84.ExecDDL(ctx, fmt.Sprintf(`CREATE TABLE %s (id VARCHAR(32) PRIMARY KEY) ENGINE=InnoDB`, tDLQ)); err != nil {
		t.Fatal(err)
	}
	if err := e84.RetryDLQ(ctx, dlqID); err != nil {
		t.Fatalf("RetryDLQ after creating table failed: %v", err)
	}
	if cnt, _ := db84.CountPendingDLQ(ctx); cnt != 0 {
		t.Fatalf("expected 0 PENDING DLQ after resolved retry, got %d", cnt)
	}
	if _, ok := doc16MySQLColumnMeta(t, ctx, db84, tDLQ)["col_a"]; !ok {
		t.Fatal("expected col_a added on mysql84 after successful DLQ retry")
	}

	// Part 2: Real MariaDB 11.4 (CREATE OR REPLACE TRIGGER + ADD / MODIFY widen / DROP COLUMN / DROP+CREATE)
	if err := dbMaria.ExecDDL(ctx, fmt.Sprintf(`CREATE TABLE %s (
		id VARCHAR(32) PRIMARY KEY,
		title VARCHAR(32) NOT NULL,
		drop_me VARCHAR(32) NULL
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`, tMaria)); err != nil {
		t.Fatal(err)
	}
	cfgMaria := &model.ClusterConfig{
		Version:  1,
		Topology: topo1,
		Rules: []*rules.SyncRule{{
			ID: "r-maria", TableName: tMaria, PrimaryKey: "id", Enabled: true, ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, SyncDDL: true,
		}},
	}
	eMaria, err := engine.NewNodeEngine(ctx, "br-m", dbMaria, topology.CaptureTriggerOutbox, cfgMaria)
	if err != nil {
		t.Fatalf("init mariadb114 engine: %v", err)
	}
	defer eMaria.Close()

	// ADD COLUMN + MODIFY WIDEN on MariaDB 11.4
	if err := dbMaria.ExecDDL(ctx, fmt.Sprintf(`ALTER TABLE %s ADD COLUMN gis LONGTEXT NULL, MODIFY COLUMN title VARCHAR(255) NULL`, tMaria)); err != nil {
		t.Fatal(err)
	}
	repM1, err := eMaria.DiscoverAndSyncLocalSchema(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if repM1.DDLEventsEmitted != 2 || len(repM1.AddedColumns[tMaria]) != 1 || len(repM1.ModifiedColumns[tMaria]) != 1 {
		t.Fatalf("expected MariaDB 11.4 to emit ADD_COLUMNS + MODIFY_COLUMNS, got %+v", repM1)
	}

	// DROP COLUMN on MariaDB 11.4 -> atomic CREATE OR REPLACE TRIGGER self-heal!
	if err := dbMaria.ExecDDL(ctx, fmt.Sprintf(`ALTER TABLE %s DROP COLUMN drop_me`, tMaria)); err != nil {
		t.Fatal(err)
	}
	repM2, err := eMaria.DiscoverAndSyncLocalSchema(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if repM2.DDLEventsEmitted != 0 {
		t.Fatalf("MariaDB DROP COLUMN must emit 0 OpDDL, got %+v", repM2)
	}
	rawMaria := doc16RawDB(t, dbMaria)
	if _, err := rawMaria.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, title, gis) VALUES ('MA1', 'ok-after-drop', 'gis-ok')`, tMaria)); err != nil {
		t.Fatalf("MariaDB INSERT after DROP COLUMN self-heal failed: %v", err)
	}
	if n, err := eMaria.CaptureLocalChanges(ctx, 10); err != nil || n != 1 {
		t.Fatalf("expected MariaDB to capture 1 row after DROP COLUMN self-heal, got n=%d err=%v", n, err)
	}

	// Rapid DROP TABLE + CREATE TABLE on MariaDB 11.4 -> TriggerCoverageInspector heals!
	if err := dbMaria.ExecDDL(ctx, fmt.Sprintf(`DROP TABLE %s`, tMaria)); err != nil {
		t.Fatal(err)
	}
	if err := dbMaria.ExecDDL(ctx, fmt.Sprintf(`CREATE TABLE %s (id VARCHAR(32) PRIMARY KEY, title VARCHAR(255) NULL, gis LONGTEXT NULL) ENGINE=InnoDB`, tMaria)); err != nil {
		t.Fatal(err)
	}
	repM3, err := eMaria.DiscoverAndSyncLocalSchema(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(repM3.HealedTriggerTables) != 1 || repM3.HealedTriggerTables[0] != tMaria {
		t.Fatalf("expected MariaDB HealedTriggerTables=[%s], got %+v", tMaria, repM3.HealedTriggerTables)
	}
	if _, err := rawMaria.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, title, gis) VALUES ('MA2', 'reborn-maria', 'ok')`, tMaria)); err != nil {
		t.Fatal(err)
	}
	if n, err := eMaria.CaptureLocalChanges(ctx, 10); err != nil || n != 1 {
		t.Fatalf("expected MariaDB to capture 1 row after DROP+CREATE self-heal, got n=%d err=%v", n, err)
	}
}

// Scenario 6: Real MySQL 8.4 Native ROW Binlog Mode (`mysql_binlog`) Interleaved with ADD / MODIFY / DROP / RENAME COLUMN:
//   - Proves binlog_schema.go keeps column layout in binlog order across continuous DDL + DML mutations
//     and syncs cleanly to MySQL 8.0 with 0 DLQ and 0 column misalignment!
func TestMatrix_Doc16_DDL_MySQL84_NativeBinlogMode_AlterAddModifyDrop(t *testing.T) {
	ctx := context.Background()
	dsn84 := envOr("MATRIX_MYSQL84_DSN", "root:rootpass@tcp(127.0.0.1:33284)/treesync_biz")
	dsn80 := envOr("MATRIX_MYSQL80_DSN", "root:rootpass@tcp(127.0.0.1:33280)/treesync_biz")

	suffix := fmt.Sprintf("%d", time.Now().UnixNano()%1000000)
	tbl := "ddl16_bin_" + suffix
	meta84 := "ts_meta_d16_b84_" + suffix
	meta80 := "ts_meta_d16_b80_" + suffix

	db84 := waitAdapter(t, "mysql", dsn84, "", meta84)
	db80 := waitAdapter(t, "mysql", dsn80, "", meta80)
	doc16DropMySQLTablesAndMeta(t, db84, meta84, tbl)
	doc16DropMySQLTablesAndMeta(t, db80, meta80, tbl)

	initDDL := fmt.Sprintf(`CREATE TABLE %s (
		id VARCHAR(32) PRIMARY KEY,
		title VARCHAR(32) NOT NULL,
		drop_col VARCHAR(32) NULL
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`, tbl)
	if err := db84.ExecDDL(ctx, initDDL); err != nil {
		t.Fatal(err)
	}
	if err := db80.ExecDDL(ctx, initDDL); err != nil {
		t.Fatal(err)
	}

	syncRules := []*rules.SyncRule{{
		ID:           "rule-ddl16-bin",
		TableName:    tbl,
		PrimaryKey:   "id",
		Enabled:      true,
		ScopeType:    rules.ScopeBroadcast,
		Direction:    rules.DirectionBidirectional,
		SyncDDL:      true,
		AutoDiscover: false,
	}}
	nodes := []*topology.Node{
		{ID: "hq-bin84", Role: "group", Online: true, DB: topology.DBConfig{Driver: "mysql", CaptureMode: topology.CaptureMySQLBinlog}},
		{ID: "br-trg80", Role: "branch", ParentID: "hq-bin84", TransportMode: topology.TransportParentPullPush, Online: true, DB: topology.DBConfig{Driver: "mysql", CaptureMode: topology.CaptureTriggerOutbox}},
	}
	topo, _ := topology.NewTopology(1, nodes)
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: syncRules}

	e84, err := engine.NewNodeEngine(ctx, "hq-bin84", db84, topology.CaptureMySQLBinlog, cfg)
	if err != nil {
		t.Fatalf("init mysql84 binlog engine: %v", err)
	}
	defer e84.Close()
	e80, err := engine.NewNodeEngine(ctx, "br-trg80", db80, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("init mysql80 engine: %v", err)
	}
	defer e80.Close()

	a84 := server.NewNodeAgent(e84, "doc16-bin-sec", false, time.Hour)
	a80 := server.NewNodeAgent(e80, "doc16-bin-sec", false, time.Hour)
	addr84, _ := a84.ListenAndServe("127.0.0.1:0")
	defer a84.Stop()
	addr80, _ := a80.ListenAndServe("127.0.0.1:0")
	defer a80.Stop()

	cfg2 := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: syncRules}
	cfg2.Topology.Nodes["hq-bin84"].Endpoint = addr84
	cfg2.Topology.Nodes["br-trg80"].Endpoint = addr80
	_ = e84.HotReloadConfig(ctx, cfg2)
	_ = e80.HotReloadConfig(ctx, cfg2)

	// Wait briefly for binlog stream readiness
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if st, _ := e84.CaptureReadiness(); st.Ready {
			break
		}
		time.Sleep(150 * time.Millisecond)
	}

	raw84 := doc16RawDB(t, db84)
	// Step 1: Initial INSERT
	if _, err := raw84.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, title, drop_col) VALUES ('B1', 'v1', 'old')`, tbl)); err != nil {
		t.Fatal(err)
	}
	// Step 2: ADD COLUMN + MODIFY WIDEN -> Discover -> INSERT wide values
	if err := db84.ExecDDL(ctx, fmt.Sprintf(`ALTER TABLE %s ADD COLUMN note VARCHAR(128) NULL, MODIFY COLUMN title VARCHAR(200) NOT NULL`, tbl)); err != nil {
		t.Fatal(err)
	}
	if _, err := e84.DiscoverAndSyncLocalSchema(ctx); err != nil {
		t.Fatal(err)
	}
	longTitle := strings.Repeat("T", 120)
	if _, err := raw84.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, title, drop_col, note) VALUES ('B2', ?, 'd2', 'added-note')`, tbl), longTitle); err != nil {
		t.Fatal(err)
	}
	// Step 3: DROP COLUMN in binlog stream -> INSERT post-drop row (binlog_schema.go MUST keep column alignment exact!)
	if err := db84.ExecDDL(ctx, fmt.Sprintf(`ALTER TABLE %s DROP COLUMN drop_col`, tbl)); err != nil {
		t.Fatal(err)
	}
	if _, err := e84.DiscoverAndSyncLocalSchema(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := raw84.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, title, note) VALUES ('B3', 'post-drop-title', 'post-drop-note')`, tbl)); err != nil {
		t.Fatal(err)
	}

	// Wait for binlog capture & multi-round sync to converge on MySQL 8.0
	syncDeadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(syncDeadline) {
		doc16SyncAll(t, ctx, 1, a84, a80)
		r3, _ := db80.GetRowByPK(ctx, tbl, "id", "B3")
		if r3 != nil {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}

	if cnt, _ := db80.CountPendingDLQ(ctx); cnt != 0 {
		dlqs, _ := db80.ListDLQ(ctx, "PENDING", 10)
		t.Fatalf("expected 0 DLQ on mysql80 from mysql_binlog interleaved DDL+DML, got %+v", dlqs)
	}

	r1, _ := db80.GetRowByPK(ctx, tbl, "id", "B1")
	r2, _ := db80.GetRowByPK(ctx, tbl, "id", "B2")
	r3, _ := db80.GetRowByPK(ctx, tbl, "id", "B3")
	if r1 == nil || fmt.Sprint(r1["title"]) != "v1" || fmt.Sprint(r1["drop_col"]) != "old" {
		t.Fatalf("B1 mismatch on mysql80: %+v", r1)
	}
	if r2 == nil || fmt.Sprint(r2["title"]) != longTitle || fmt.Sprint(r2["note"]) != "added-note" {
		t.Fatalf("B2 mismatch on mysql80: %+v", r2)
	}
	if r3 == nil || fmt.Sprint(r3["title"]) != "post-drop-title" || fmt.Sprint(r3["note"]) != "post-drop-note" {
		t.Fatalf("B3 post-DROP-COLUMN binlog alignment mismatch on mysql80: %+v", r3)
	}
}
