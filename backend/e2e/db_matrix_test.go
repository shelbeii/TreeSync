//go:build dbmatrix

package e2e

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/reconcile"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func waitAdapter(t *testing.T, driver, dsn, bizSchema, metaDB string) storage.DBAdapter {
	t.Helper()
	var lastErr error
	deadline := time.Now().Add(45 * time.Second)
	for time.Now().Before(deadline) {
		db, err := storage.OpenAdapterWithConfig(driver, dsn, bizSchema, metaDB)
		if err == nil {
			t.Cleanup(func() { _ = db.Close() })
			return db
		}
		lastErr = err
		time.Sleep(1 * time.Second)
	}
	t.Fatalf("failed to connect %s (%s): %v", driver, dsn, lastErr)
	return nil
}

func matrixRule() []*rules.SyncRule {
	return []*rules.SyncRule{
		{
			ID:                   "rule-matrix-wo",
			Name:                 "Matrix Work Orders",
			TableName:            "biz_matrix_orders",
			Enabled:              true,
			PrimaryKey:           "order_id",
			ScopeType:            rules.ScopeSubtreeRouted,
			OwnerColumn:          "station_id",
			Direction:            rules.DirectionBidirectional,
			ConflictStrategy:     rules.ConflictFieldMerge,
			SchemaMismatchPolicy: rules.SchemaIgnoreExtraCols,
		},
	}
}

func createMySQLMatrixTable(t *testing.T, ctx context.Context, db storage.DBAdapter) {
	t.Helper()
	_ = db.ExecDDL(ctx, `DROP TABLE IF EXISTS biz_matrix_orders`)
	ddl := `CREATE TABLE biz_matrix_orders (
		order_id VARCHAR(64) PRIMARY KEY,
		station_id VARCHAR(64) NOT NULL,
		title VARCHAR(255) NOT NULL,
		status VARCHAR(32) NOT NULL,
		amount DOUBLE NOT NULL DEFAULT 0,
		notes TEXT
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`
	if err := db.ExecDDL(ctx, ddl); err != nil {
		t.Fatalf("create mysql biz_matrix_orders: %v", err)
	}
}

func createPostgresMatrixTable(t *testing.T, ctx context.Context, db storage.DBAdapter) {
	t.Helper()
	_ = db.ExecDDL(ctx, `DROP TABLE IF EXISTS public.biz_matrix_orders`)
	ddl := `CREATE TABLE public.biz_matrix_orders (
		order_id VARCHAR(64) PRIMARY KEY,
		station_id VARCHAR(64) NOT NULL,
		title VARCHAR(255) NOT NULL,
		status VARCHAR(32) NOT NULL,
		amount DOUBLE PRECISION NOT NULL DEFAULT 0,
		notes TEXT NOT NULL DEFAULT ''
	)`
	if err := db.ExecDDL(ctx, ddl); err != nil {
		t.Fatalf("create postgres biz_matrix_orders: %v", err)
	}
}

// runTwoNodePairSync boots two real NodeAgents (group-hq <-> station-e1), tests bidirectional INSERT/UPDATE/DELETE
// with special characters/escaping, verifies zero echo loops, and checks 16-bucket Merkle 100% consistency.
func runTwoNodePairSync(
	t *testing.T,
	label string,
	groupDB storage.DBAdapter, groupCapture topology.CaptureMode,
	stationDB storage.DBAdapter, stationCapture topology.CaptureMode,
) {
	t.Helper()
	ctx := context.Background()

	nodes := []*topology.Node{
		{
			ID: "group-hq", Name: "Group HQ", Role: "group", ParentID: "", Online: true,
			DB: topology.DBConfig{Driver: groupDB.DriverName(), CaptureMode: groupCapture},
		},
		{
			ID: "station-e1", Name: "Station E1", Role: "station", ParentID: "group-hq",
			TransportMode: topology.TransportParentPullPush, Online: true,
			DB: topology.DBConfig{Driver: stationDB.DriverName(), CaptureMode: stationCapture},
		},
	}
	topo, err := topology.NewTopology(1, nodes)
	if err != nil {
		t.Fatalf("[%s] topology: %v", label, err)
	}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: matrixRule()}

	gEng, err := engine.NewNodeEngine(ctx, "group-hq", groupDB, groupCapture, cfg)
	if err != nil {
		t.Fatalf("[%s] init group engine: %v", label, err)
	}
	defer gEng.Close()
	sEng, err := engine.NewNodeEngine(ctx, "station-e1", stationDB, stationCapture, cfg)
	if err != nil {
		t.Fatalf("[%s] init station engine: %v", label, err)
	}
	defer sEng.Close()

	gAgent := server.NewNodeAgent(gEng, "matrix-secret", false, 500*time.Millisecond)
	sAgent := server.NewNodeAgent(sEng, "matrix-secret", false, 500*time.Millisecond)
	gAddr, err := gAgent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatalf("[%s] group listen: %v", label, err)
	}
	defer gAgent.Stop()
	sAddr, err := sAgent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatalf("[%s] station listen: %v", label, err)
	}
	defer sAgent.Stop()

	// Update endpoints in config
	cfg2 := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: matrixRule()}
	cfg2.Topology.Nodes["group-hq"].Endpoint = gAddr
	cfg2.Topology.Nodes["station-e1"].Endpoint = sAddr
	if err := gEng.HotReloadConfig(ctx, cfg2); err != nil {
		t.Fatalf("[%s] group reload: %v", label, err)
	}
	if err := sEng.HotReloadConfig(ctx, cfg2); err != nil {
		t.Fatalf("[%s] station reload: %v", label, err)
	}

	syncPair := func(rounds int) {
		for i := 0; i < rounds; i++ {
			if err := sAgent.SyncOnce(ctx); err != nil {
				t.Fatalf("[%s] station sync: %v", label, err)
			}
			if err := gAgent.SyncOnce(ctx); err != nil {
				t.Fatalf("[%s] group sync: %v", label, err)
			}
			time.Sleep(150 * time.Millisecond)
		}
	}

	// 1. Station INSERT with quotes, backslashes, newlines & Chinese characters (stresses MySQL 5.6 CONCAT escaping too!)
	specialNote := "line1 \"quoted\" \\ backslash\nline2 中文备注"
	if err := stationDB.DirectUpsertRow(ctx, "biz_matrix_orders", "order_id", map[string]any{
		"order_id":   "MX-001",
		"station_id": "station-e1",
		"title":      "站点工单-" + label,
		"status":     "OPEN",
		"amount":     125.5,
		"notes":      specialNote,
	}); err != nil {
		t.Fatalf("[%s] station insert: %v", label, err)
	}

	// Allow binlog stream a moment to deliver event before polling
	time.Sleep(300 * time.Millisecond)
	syncPair(3)

	gotGroup, err := groupDB.GetRowByPK(ctx, "biz_matrix_orders", "order_id", "MX-001")
	if err != nil || gotGroup == nil {
		t.Fatalf("[%s] expected MX-001 synced to group, got (%v, %v)", label, gotGroup, err)
	}
	if fmt.Sprint(gotGroup["notes"]) != specialNote {
		t.Fatalf("[%s] special note mismatch on group:\ngot:  %q\nwant: %q", label, gotGroup["notes"], specialNote)
	}

	// 2. Group UPDATE -> must sync down to Station
	if err := groupDB.DirectUpsertRow(ctx, "biz_matrix_orders", "order_id", map[string]any{
		"order_id":   "MX-001",
		"station_id": "station-e1",
		"title":      "集团审批更新-" + label,
		"status":     "APPROVED",
		"amount":     250,
		"notes":      specialNote,
	}); err != nil {
		t.Fatalf("[%s] group update: %v", label, err)
	}
	time.Sleep(300 * time.Millisecond)
	syncPair(3)

	gotStation, err := stationDB.GetRowByPK(ctx, "biz_matrix_orders", "order_id", "MX-001")
	if err != nil || gotStation == nil {
		t.Fatalf("[%s] expected MX-001 on station, got (%v, %v)", label, gotStation, err)
	}
	if fmt.Sprint(gotStation["status"]) != "APPROVED" {
		t.Fatalf("[%s] expected APPROVED on station, got %v", label, gotStation["status"])
	}

	// 3. Zero-loop proof: 4 idle sync rounds must produce 0 new outbox events on both sides
	gSeqBefore, _ := groupDB.MaxOutboxSeq(ctx)
	sSeqBefore, _ := stationDB.MaxOutboxSeq(ctx)
	syncPair(4)
	gSeqAfter, _ := groupDB.MaxOutboxSeq(ctx)
	sSeqAfter, _ := stationDB.MaxOutboxSeq(ctx)
	if gSeqAfter != gSeqBefore || sSeqAfter != sSeqBefore {
		t.Fatalf("[%s] ECHO LOOP DETECTED! group outbox %d->%d, station outbox %d->%d",
			label, gSeqBefore, gSeqAfter, sSeqBefore, sSeqAfter)
	}

	// 4. Station INSERT second row then DELETE -> Group must delete cleanly
	if err := stationDB.DirectUpsertRow(ctx, "biz_matrix_orders", "order_id", map[string]any{
		"order_id":   "MX-DEL",
		"station_id": "station-e1",
		"title":      "to-delete",
		"status":     "OPEN",
		"amount":     10,
		"notes":      "",
	}); err != nil {
		t.Fatalf("[%s] insert MX-DEL: %v", label, err)
	}
	time.Sleep(250 * time.Millisecond)
	syncPair(3)
	if err := stationDB.DirectDeleteRow(ctx, "biz_matrix_orders", "order_id", "MX-DEL"); err != nil {
		t.Fatalf("[%s] delete MX-DEL: %v", label, err)
	}
	time.Sleep(250 * time.Millisecond)
	syncPair(3)
	deletedOnGroup, err := groupDB.GetRowByPK(ctx, "biz_matrix_orders", "order_id", "MX-DEL")
	if err != nil || deletedOnGroup != nil {
		t.Fatalf("[%s] expected MX-DEL deleted on group, got (%v, %v)", label, deletedOnGroup, err)
	}

	// 5. 16-bucket Merkle consistency check
	rule := matrixRule()[0]
	sb, sr, err := reconcile.ComputeScopedBuckets(ctx, groupDB, cfg2.Topology, rule, "station-e1", true)
	if err != nil {
		t.Fatalf("[%s] group buckets: %v", label, err)
	}
	tb, tr, err := reconcile.ComputeScopedBuckets(ctx, stationDB, cfg2.Topology, rule, "station-e1", true)
	if err != nil {
		t.Fatalf("[%s] station buckets: %v", label, err)
	}
	report := reconcile.CompareBuckets("group-hq", "station-e1", rule.TableName, sb, sr, tb, tr)
	if !report.Consistent {
		t.Fatalf("[%s] Merkle audit inconsistent! missing=%d extra=%d mismatch=%d",
			label, len(report.MissingOnTarget), len(report.ExtraOnTarget), len(report.MismatchedRows))
	}
	t.Logf("[%s] PASS: bidirectional CRUD + escaping + zero echo loop + 16-bucket Merkle 100%% consistent!", label)
}

func TestMatrix_MySQL56_LegacyTriggerAnd767Limit(t *testing.T) {
	dsn := envOr("MATRIX_MYSQL56_DSN", "root:rootpass@tcp(127.0.0.1:33256)/treesync_biz")
	db := waitAdapter(t, "mysql", dsn, "", "treesync_meta_56")
	m := db.(*storage.MySQLAdapter)
	si := m.ServerInfo()
	t.Logf("Connected MySQL 5.6: %+v", si)
	if si.Major != 5 || si.Minor != 6 || si.SupportsJSONObject || si.SupportsUpsertRowAlias {
		t.Fatalf("unexpected MySQL 5.6 serverInfo: %+v", si)
	}

	ctx := context.Background()
	createMySQLMatrixTable(t, ctx, db)

	peer, err := storage.NewSQLiteAdapter(t.TempDir() + "/peer56.db")
	if err != nil {
		t.Fatalf("sqlite peer: %v", err)
	}
	defer peer.Close()
	_ = peer.ExecDDL(ctx, `CREATE TABLE biz_matrix_orders (order_id TEXT PRIMARY KEY, station_id TEXT, title TEXT, status TEXT, amount REAL, notes TEXT)`)

	runTwoNodePairSync(t, "MySQL-5.6-Trigger", peer, topology.CaptureTriggerOutbox, db, topology.CaptureTriggerOutbox)
}

func TestMatrix_MySQL57_TriggerAndBinlog(t *testing.T) {
	dsn := envOr("MATRIX_MYSQL57_DSN", "root:rootpass@tcp(127.0.0.1:33257)/treesync_biz")
	db := waitAdapter(t, "mysql", dsn, "", "treesync_meta_57")
	m := db.(*storage.MySQLAdapter)
	si := m.ServerInfo()
	t.Logf("Connected MySQL 5.7: %+v", si)
	if si.Major != 5 || si.Minor != 7 || !si.SupportsJSONObject || si.SupportsUpsertRowAlias {
		t.Fatalf("unexpected MySQL 5.7 serverInfo: %+v", si)
	}

	ctx := context.Background()
	createMySQLMatrixTable(t, ctx, db)

	peer, _ := storage.NewSQLiteAdapter(t.TempDir() + "/peer57.db")
	defer peer.Close()
	_ = peer.ExecDDL(ctx, `CREATE TABLE biz_matrix_orders (order_id TEXT PRIMARY KEY, station_id TEXT, title TEXT, status TEXT, amount REAL, notes TEXT)`)

	runTwoNodePairSync(t, "MySQL-5.7-Trigger", peer, topology.CaptureTriggerOutbox, db, topology.CaptureTriggerOutbox)

	// Re-run with NATIVE MySQL 5.7 ROW Binlog mode (verifies zero-trigger binlog capture on MySQL 5.7!)
	_ = db.DropTriggers(ctx, "biz_matrix_orders")
	binlogDB := waitAdapter(t, "mysql", dsn, "", "treesync_meta_57_binlog")
	createMySQLMatrixTable(t, ctx, binlogDB)
	peerBinlog, _ := storage.NewSQLiteAdapter(t.TempDir() + "/peer57_binlog.db")
	defer peerBinlog.Close()
	_ = peerBinlog.ExecDDL(ctx, `CREATE TABLE biz_matrix_orders (order_id TEXT PRIMARY KEY, station_id TEXT, title TEXT, status TEXT, amount REAL, notes TEXT)`)
	runTwoNodePairSync(t, "MySQL-5.7-NativeBinlog", peerBinlog, topology.CaptureTriggerOutbox, binlogDB, topology.CaptureMySQLBinlog)

	var trgCount int
	if err := m.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = DATABASE() AND EVENT_OBJECT_TABLE = 'biz_matrix_orders'`).Scan(&trgCount); err != nil || trgCount != 0 {
		t.Fatalf("MySQL 5.7 binlog mode expected 0 triggers, got count=%d err=%v", trgCount, err)
	}
}

func TestMatrix_MySQL80_RowAliasZeroWarnings(t *testing.T) {
	dsn := envOr("MATRIX_MYSQL80_DSN", "root:rootpass@tcp(127.0.0.1:33280)/treesync_biz")
	db := waitAdapter(t, "mysql", dsn, "", "treesync_meta_80")
	m := db.(*storage.MySQLAdapter)
	si := m.ServerInfo()
	t.Logf("Connected MySQL 8.0: %+v", si)
	if si.Major != 8 || si.Minor != 0 || !si.SupportsUpsertRowAlias {
		t.Fatalf("unexpected MySQL 8.0 serverInfo: %+v", si)
	}

	ctx := context.Background()
	createMySQLMatrixTable(t, ctx, db)

	// Explicitly prove zero Deprecated 1287 warnings when upserting on MySQL 8.0.20+
	conn, err := m.DB().Conn(ctx)
	if err != nil {
		t.Fatalf("conn: %v", err)
	}
	defer conn.Close()
	q := storage.BuildMySQLUpsertSQL("biz_matrix_orders", "order_id", []string{"amount", "notes", "order_id", "station_id", "status", "title"}, true)
	if _, err := conn.ExecContext(ctx, q, 100.0, "ok", "WARN-CHECK", "station-e1", "OPEN", "test"); err != nil {
		t.Fatalf("upsert warn check: %v", err)
	}
	var warnCount int
	if err := conn.QueryRowContext(ctx, `SELECT @@warning_count`).Scan(&warnCount); err != nil {
		t.Fatalf("query warning_count: %v", err)
	}
	if warnCount != 0 {
		t.Fatalf("expected 0 SQL warnings on MySQL 8.0 row-alias upsert, got %d", warnCount)
	}
	_ = db.DirectDeleteRow(ctx, "biz_matrix_orders", "order_id", "WARN-CHECK")

	peer, _ := storage.NewSQLiteAdapter(t.TempDir() + "/peer80.db")
	defer peer.Close()
	_ = peer.ExecDDL(ctx, `CREATE TABLE biz_matrix_orders (order_id TEXT PRIMARY KEY, station_id TEXT, title TEXT, status TEXT, amount REAL, notes TEXT)`)

	runTwoNodePairSync(t, "MySQL-8.0-Trigger", peer, topology.CaptureTriggerOutbox, db, topology.CaptureTriggerOutbox)
}

func TestMatrix_MySQL84_NativeBinlogZeroTriggerBidirectional(t *testing.T) {
	dsn := envOr("MATRIX_MYSQL84_DSN", "root:rootpass@tcp(127.0.0.1:33284)/treesync_biz")
	db := waitAdapter(t, "mysql", dsn, "", "treesync_meta_84_binlog")
	m := db.(*storage.MySQLAdapter)
	si := m.ServerInfo()
	t.Logf("Connected MySQL 8.4: %+v", si)
	if si.Major != 8 || si.Minor != 4 || !si.UseShowBinaryLogStatus || !si.SupportsUpsertRowAlias {
		t.Fatalf("unexpected MySQL 8.4 serverInfo: %+v", si)
	}

	ctx := context.Background()
	createMySQLMatrixTable(t, ctx, db)

	peer, _ := storage.NewSQLiteAdapter(t.TempDir() + "/peer84.db")
	defer peer.Close()
	_ = peer.ExecDDL(ctx, `CREATE TABLE biz_matrix_orders (order_id TEXT PRIMARY KEY, station_id TEXT, title TEXT, status TEXT, amount REAL, notes TEXT)`)

	// Station runs in NATIVE mysql_binlog mode (ZERO triggers installed on biz_matrix_orders!)
	runTwoNodePairSync(t, "MySQL-8.4-NativeBinlog", peer, topology.CaptureTriggerOutbox, db, topology.CaptureMySQLBinlog)

	// Verify ZERO triggers were installed on MySQL 8.4
	var trgCount int
	if err := m.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = DATABASE() AND EVENT_OBJECT_TABLE = 'biz_matrix_orders'`).Scan(&trgCount); err != nil {
		t.Fatalf("check trigger count: %v", err)
	}
	if trgCount != 0 {
		t.Fatalf("expected 0 triggers in native mysql_binlog mode, found %d", trgCount)
	}
	// Verify binlog_checkpoint was persisted into _sync_config_store
	_, payload, found, err := db.LoadConfig(ctx, "binlog_checkpoint")
	if err != nil || !found || len(payload) == 0 {
		t.Fatalf("expected persisted binlog_checkpoint in _sync_config_store, got (found=%v payload=%s err=%v)", found, string(payload), err)
	}
	t.Logf("MySQL 8.4 Native Binlog persisted checkpoint: %s", string(payload))

	// Deep Production Binlog Resilience Proof:
	//   1. 64-bit Snowflake BIGINT PK (> 2^53) in multi-row atomic transaction
	//   2. Simulated crash (Close engine) -> offline writes -> brand-new engine resumes from binlog_checkpoint (zero loss/dup!)
	//   3. Online ALTER TABLE ADD COLUMN during live Binlog streaming!
	_ = db.ExecDDL(ctx, `DROP TABLE IF EXISTS biz_binlog_snowflake`)
	if err := db.ExecDDL(ctx, `CREATE TABLE biz_binlog_snowflake (
		id BIGINT PRIMARY KEY,
		station_id VARCHAR(64) NOT NULL,
		label VARCHAR(128) NOT NULL
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`); err != nil {
		t.Fatalf("create biz_binlog_snowflake: %v", err)
	}
	peer2, _ := storage.NewSQLiteAdapter(t.TempDir() + "/peer84_resilience.db")
	defer peer2.Close()
	_ = peer2.ExecDDL(ctx, `CREATE TABLE biz_binlog_snowflake (id INTEGER PRIMARY KEY, station_id TEXT, label TEXT)`)

	resRules := []*rules.SyncRule{{
		ID: "rule-binlog-sf", TableName: "biz_binlog_snowflake", Enabled: true, PrimaryKey: "id",
		ScopeType: rules.ScopeSubtreeRouted, OwnerColumn: "station_id", Direction: rules.DirectionBidirectional,
		ConflictStrategy: rules.ConflictHLCLWW, SchemaMismatchPolicy: rules.SchemaIgnoreExtraCols,
	}}
	nodes := []*topology.Node{
		{ID: "group-hq", Name: "Group", Role: "group", Online: true, DB: topology.DBConfig{Driver: "sqlite", CaptureMode: topology.CaptureTriggerOutbox}},
		{ID: "station-e1", Name: "MySQL84-Binlog", Role: "station", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true, DB: topology.DBConfig{Driver: "mysql", CaptureMode: topology.CaptureMySQLBinlog}},
	}
	topo, _ := topology.NewTopology(1, nodes)
	bootPair := func(resDB storage.DBAdapter) (*engine.NodeEngine, *server.NodeAgent, *engine.NodeEngine, *server.NodeAgent) {
		cfg := &model.ClusterConfig{Version: 1, Topology: topo.Clone(), Rules: resRules}
		gE, err := engine.NewNodeEngine(ctx, "group-hq", peer2, topology.CaptureTriggerOutbox, cfg)
		if err != nil {
			t.Fatalf("group engine: %v", err)
		}
		sE, err := engine.NewNodeEngine(ctx, "station-e1", resDB, topology.CaptureMySQLBinlog, cfg)
		if err != nil {
			t.Fatalf("station binlog engine: %v", err)
		}
		gA := server.NewNodeAgent(gE, "bl-sec", false, 300*time.Millisecond)
		sA := server.NewNodeAgent(sE, "bl-sec", false, 300*time.Millisecond)
		gAddr, _ := gA.ListenAndServe("127.0.0.1:0")
		sAddr, _ := sA.ListenAndServe("127.0.0.1:0")
		nextVersion := max(gE.Config().Version, sE.Config().Version) + 1
		cfg2 := &model.ClusterConfig{Version: nextVersion, Topology: topo.Clone(), Rules: resRules}
		cfg2.Topology.Nodes["group-hq"].Endpoint = gAddr
		cfg2.Topology.Nodes["station-e1"].Endpoint = sAddr
		if err := gE.HotReloadConfig(ctx, cfg2); err != nil {
			t.Fatalf("publish group endpoints: %v", err)
		}
		if err := sE.HotReloadConfig(ctx, cfg2); err != nil {
			t.Fatalf("publish station endpoints: %v", err)
		}
		return gE, gA, sE, sA
	}

	const baseSnowflake int64 = 1845678901234567891 // strictly > 2^53 (9007199254740992)!
	dbRes1 := waitAdapter(t, "mysql", dsn, "", "treesync_meta_84_bl_res")
	gE1, gA1, sE1, sA1 := bootPair(dbRes1)

	// Multi-row atomic transaction: insert first 10 64-bit Snowflake BIGINT rows
	tx, err := dbRes1.(*storage.MySQLAdapter).DB().BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	for i := int64(0); i < 10; i++ {
		if _, err := tx.ExecContext(ctx, `INSERT INTO biz_binlog_snowflake(id, station_id, label) VALUES (?, 'station-e1', ?)`,
			baseSnowflake+i, fmt.Sprintf("tx1-row-%d", i)); err != nil {
			t.Fatalf("tx1 insert %d: %v", i, err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit tx1: %v", err)
	}
	time.Sleep(400 * time.Millisecond)
	for i := 0; i < 3; i++ {
		_ = sA1.SyncOnce(ctx)
		_ = gA1.SyncOnce(ctx)
		time.Sleep(150 * time.Millisecond)
	}

	// Simulate abrupt crash of station binlog engine (Close engine & agent!)
	sA1.Stop()
	_ = sE1.Close()
	gA1.Stop()
	_ = gE1.Close()

	// Write 10 MORE 64-bit Snowflake rows directly to MySQL 8.4 while TreeSync agent is STOPPED!
	for i := int64(10); i < 20; i++ {
		if _, err := m.DB().ExecContext(ctx, `INSERT INTO biz_binlog_snowflake(id, station_id, label) VALUES (?, 'station-e1', ?)`,
			baseSnowflake+i, fmt.Sprintf("offline-row-%d", i)); err != nil {
			t.Fatalf("offline insert %d: %v", i, err)
		}
	}

	// Restart brand-new NodeEngine against the same meta_db -> MUST resume from persisted binlog_checkpoint!
	dbRes2 := waitAdapter(t, "mysql", dsn, "", "treesync_meta_84_bl_res")
	gE2, gA2, sE2, sA2 := bootPair(dbRes2)
	defer gA2.Stop()
	defer gE2.Close()
	defer sA2.Stop()
	defer sE2.Close()

	time.Sleep(500 * time.Millisecond)
	for i := 0; i < 4; i++ {
		_ = sA2.SyncOnce(ctx)
		_ = gA2.SyncOnce(ctx)
		time.Sleep(150 * time.Millisecond)
	}

	// Verify ALL 20 64-bit Snowflake rows arrived with exact precision (no float64 rounding!)
	for i := int64(0); i < 20; i++ {
		pkStr := fmt.Sprintf("%d", baseSnowflake+i)
		row, err := peer2.GetRowByPK(ctx, "biz_binlog_snowflake", "id", pkStr)
		if err != nil || row == nil {
			t.Fatalf("Binlog crash-resumption lost 64-bit Snowflake row %s (err=%v)", pkStr, err)
		}
	}

	// Online ALTER TABLE ADD COLUMN during live Binlog streaming!
	if err := dbRes2.ExecDDL(ctx, `ALTER TABLE biz_binlog_snowflake ADD COLUMN extra_tag VARCHAR(64) NOT NULL DEFAULT ''`); err != nil {
		t.Fatalf("mysql online ALTER TABLE during binlog: %v", err)
	}
	if err := peer2.ExecDDL(ctx, `ALTER TABLE biz_binlog_snowflake ADD COLUMN extra_tag TEXT NOT NULL DEFAULT ''`); err != nil {
		t.Fatalf("peer ALTER TABLE: %v", err)
	}
	if _, err := m.DB().ExecContext(ctx, `INSERT INTO biz_binlog_snowflake(id, station_id, label, extra_tag) VALUES (?, 'station-e1', 'after-ddl', 'live-binlog-col')`,
		baseSnowflake+20); err != nil {
		t.Fatalf("insert after ALTER TABLE: %v", err)
	}
	time.Sleep(400 * time.Millisecond)
	for i := 0; i < 3; i++ {
		_ = sA2.SyncOnce(ctx)
		_ = gA2.SyncOnce(ctx)
		time.Sleep(150 * time.Millisecond)
	}
	ddlRow, err := peer2.GetRowByPK(ctx, "biz_binlog_snowflake", "id", fmt.Sprintf("%d", baseSnowflake+20))
	if err != nil || ddlRow == nil || fmt.Sprint(ddlRow["extra_tag"]) != "live-binlog-col" {
		t.Fatalf("Online ALTER TABLE during live Binlog failed to capture new column extra_tag: (%+v, %v)", ddlRow, err)
	}
}

func TestMatrix_MySQL9_InnovationCompatibility(t *testing.T) {
	dsn := envOr("MATRIX_MYSQL9_DSN", "root:rootpass@tcp(127.0.0.1:33290)/treesync_biz")
	db := waitAdapter(t, "mysql", dsn, "", "treesync_meta_9")
	m := db.(*storage.MySQLAdapter)
	si := m.ServerInfo()
	t.Logf("Connected MySQL 9.x: %+v", si)
	if si.Major != 9 || !si.UseShowBinaryLogStatus || !si.SupportsUpsertRowAlias {
		t.Fatalf("unexpected MySQL 9 serverInfo: %+v", si)
	}

	ctx := context.Background()
	createMySQLMatrixTable(t, ctx, db)

	peer, _ := storage.NewSQLiteAdapter(t.TempDir() + "/peer9.db")
	defer peer.Close()
	_ = peer.ExecDDL(ctx, `CREATE TABLE biz_matrix_orders (order_id TEXT PRIMARY KEY, station_id TEXT, title TEXT, status TEXT, amount REAL, notes TEXT)`)

	runTwoNodePairSync(t, "MySQL-9.x-Trigger", peer, topology.CaptureTriggerOutbox, db, topology.CaptureTriggerOutbox)

	// Also verify MySQL 9.x SHOW BINARY LOG STATUS native ROW Binlog compatibility!
	_ = db.DropTriggers(ctx, "biz_matrix_orders")
	binlogDB := waitAdapter(t, "mysql", dsn, "", "treesync_meta_9_binlog")
	createMySQLMatrixTable(t, ctx, binlogDB)
	peer9Binlog, _ := storage.NewSQLiteAdapter(t.TempDir() + "/peer9_binlog.db")
	defer peer9Binlog.Close()
	_ = peer9Binlog.ExecDDL(ctx, `CREATE TABLE biz_matrix_orders (order_id TEXT PRIMARY KEY, station_id TEXT, title TEXT, status TEXT, amount REAL, notes TEXT)`)
	runTwoNodePairSync(t, "MySQL-9.x-NativeBinlog", peer9Binlog, topology.CaptureTriggerOutbox, binlogDB, topology.CaptureMySQLBinlog)
}

func TestMatrix_MariaDB_TriggerAndGTIDBinlog(t *testing.T) {
	dsn := envOr("MATRIX_MARIADB_DSN", "root:rootpass@tcp(127.0.0.1:33211)/treesync_biz")
	db := waitAdapter(t, "mariadb", dsn, "", "treesync_meta_maria")
	m := db.(*storage.MySQLAdapter)
	si := m.ServerInfo()
	t.Logf("Connected MariaDB: %+v", si)
	if si.Flavor != storage.FlavorMariaDB || !si.SupportsJSONObject || si.SupportsUpsertRowAlias {
		t.Fatalf("unexpected MariaDB serverInfo: %+v", si)
	}

	ctx := context.Background()
	createMySQLMatrixTable(t, ctx, db)

	peer1, _ := storage.NewSQLiteAdapter(t.TempDir() + "/peermaria1.db")
	defer peer1.Close()
	_ = peer1.ExecDDL(ctx, `CREATE TABLE biz_matrix_orders (order_id TEXT PRIMARY KEY, station_id TEXT, title TEXT, status TEXT, amount REAL, notes TEXT)`)
	runTwoNodePairSync(t, "MariaDB-Trigger", peer1, topology.CaptureTriggerOutbox, db, topology.CaptureTriggerOutbox)

	// Re-run with native MariaDB ROW Binlog mode (verifies MariadbGTIDEvent loop suppression!)
	_ = db.DropTriggers(ctx, "biz_matrix_orders")
	binlogDB := waitAdapter(t, "mariadb", dsn, "", "treesync_meta_maria_binlog")
	createMySQLMatrixTable(t, ctx, binlogDB)
	peer2, _ := storage.NewSQLiteAdapter(t.TempDir() + "/peermaria2.db")
	defer peer2.Close()
	_ = peer2.ExecDDL(ctx, `CREATE TABLE biz_matrix_orders (order_id TEXT PRIMARY KEY, station_id TEXT, title TEXT, status TEXT, amount REAL, notes TEXT)`)
	runTwoNodePairSync(t, "MariaDB-NativeBinlog", peer2, topology.CaptureTriggerOutbox, binlogDB, topology.CaptureMySQLBinlog)
}

func TestMatrix_Postgres_DedicatedMetaSchemaAndCrossDBSyncWithMySQL84(t *testing.T) {
	pgDSN := envOr("MATRIX_PG_DSN", "postgres://treesync:rootpass@127.0.0.1:54326/treesync_biz?sslmode=disable")
	mysql84DSN := envOr("MATRIX_MYSQL84_DSN", "root:rootpass@tcp(127.0.0.1:33284)/treesync_biz")

	pgDB := waitAdapter(t, "postgres", pgDSN, "public", "treesync_meta_pg")
	pg := pgDB.(*storage.PostgresAdapter)
	si := pg.ServerInfo()
	t.Logf("Connected PostgreSQL: %+v (bizSchema=%s metaSchema=%s)", si, pg.BizSchema(), pg.MetaSchema())
	if si.Major < 10 || !si.UseExecuteFunction {
		t.Fatalf("unexpected PG serverInfo: %+v", si)
	}

	mysqlDB := waitAdapter(t, "mysql", mysql84DSN, "", "treesync_meta_84_cross")

	ctx := context.Background()
	createPostgresMatrixTable(t, ctx, pgDB)
	createMySQLMatrixTable(t, ctx, mysqlDB)

	// Heterogeneous bidirectional sync: PostgreSQL (Group HQ) <-> MySQL 8.4 (Station E1)!
	runTwoNodePairSync(t, "CrossDB-PG-vs-MySQL84", pgDB, topology.CaptureTriggerOutbox, mysqlDB, topology.CaptureTriggerOutbox)
	t.Run("PostgresRepairQuotaRetention", func(t *testing.T) { verifyMatrixRepairRetention(t, ctx, pgDB) })
	t.Run("MySQL84RepairQuotaRetention", func(t *testing.T) { verifyMatrixRepairRetention(t, ctx, mysqlDB) })

	// Verify dedicated meta schema kept PostgreSQL public schema completely clean of _sync_* tables
	tables, err := pgDB.ListTables(ctx)
	if err != nil {
		t.Fatalf("pg ListTables: %v", err)
	}
	for _, tbl := range tables {
		if strings.HasPrefix(tbl, "_sync_") {
			t.Fatalf("PostgreSQL public schema leaked sidecar table %q despite meta_db=treesync_meta_pg", tbl)
		}
	}
}

func verifyMatrixRepairRetention(t *testing.T, ctx context.Context, db storage.DBAdapter) {
	t.Helper()
	first := storage.RepairJobKeyPrefix + fmt.Sprintf("%064x", 101)
	second := storage.RepairJobKeyPrefix + fmt.Sprintf("%064x", 102)
	group := "repair_whole:matrix"
	save := func(key, group string) error {
		return storage.SaveRepairConfigBatch(ctx, db, func(yield func(storage.RepairConfigRecord, error) bool) {
			for _, recordKey := range []string{key, key + ":000000"} {
				if !yield(storage.RepairConfigRecord{Key: recordKey, Version: 1, Payload: []byte("{}")}, nil) {
					return
				}
			}
		}, storage.RepairPlanBudget{Key: key, Group: group, ReservedBytes: 700 << 10, JobLimitBytes: 1 << 20, NodeLimitBytes: 1 << 20})
	}
	if err := save(first, group); err != nil {
		t.Fatal(err)
	}
	if err := save(second, group); !errors.Is(err, storage.ErrRepairQuota) || !strings.Contains(err.Error(), "whole repair holds") {
		t.Fatalf("whole repair exceeded shared job budget: %v", err)
	}
	if err := save(second, ""); !errors.Is(err, storage.ErrRepairQuota) || !strings.Contains(err.Error(), "node holds") {
		t.Fatalf("node limit accepted a second reservation: %v", err)
	}
	if err := storage.RetainRepairReceipt(ctx, db, first, 0); err != nil {
		t.Fatal(err)
	}
	due, err := storage.ExpiredRepairReceipts(ctx, db)
	if err != nil || len(due) != 1 || due[0] != first {
		t.Fatalf("due repair receipts = %v, err = %v", due, err)
	}
	if err := storage.CompactRepairReceipt(ctx, db, storage.RepairConfigRecord{Key: first, Version: 2, Payload: []byte("{\"expired\":true}")}); err != nil {
		t.Fatal(err)
	}
	version, payload, found, err := db.LoadConfig(ctx, first)
	if err != nil || !found || version != 2 || !strings.Contains(string(payload), "\"expired\"") {
		t.Fatalf("terminal receipt version=%d payload=%s err=%v", version, payload, err)
	}
	_, payload, found, err = db.LoadConfig(ctx, first+":000000")
	if err != nil || found {
		t.Fatalf("expired page payload=%s err=%v", payload, err)
	}
	if err := save(second, group); err != nil {
		t.Fatalf("reclaimed quota did not allow another plan: %v", err)
	}
}

func TestMatrix_Postgres_RichTypesAndCRDTFieldMerge(t *testing.T) {
	pgDSN := envOr("MATRIX_PG_DSN", "postgres://treesync:rootpass@127.0.0.1:54326/treesync_biz?sslmode=disable")
	mysql84DSN := envOr("MATRIX_MYSQL84_DSN", "root:rootpass@tcp(127.0.0.1:33284)/treesync_biz")

	pgDB := waitAdapter(t, "postgres", pgDSN, "public", "treesync_meta_pg_rich")
	mysqlDB := waitAdapter(t, "mysql", mysql84DSN, "", "treesync_meta_84_rich")
	ctx := context.Background()

	_ = pgDB.ExecDDL(ctx, `DROP TABLE IF EXISTS public.biz_rich_types`)
	if err := pgDB.ExecDDL(ctx, `CREATE TABLE public.biz_rich_types (
		item_id VARCHAR(64) PRIMARY KEY,
		station_id VARCHAR(64) NOT NULL,
		seq_no BIGINT NOT NULL DEFAULT 0,
		is_active BOOLEAN NOT NULL DEFAULT FALSE,
		amount_dec NUMERIC(18,4) NOT NULL DEFAULT 0,
		opt_note TEXT NULL,
		event_ts TIMESTAMP(3) NULL,
		payload_json JSONB NULL,
		status VARCHAR(32) NOT NULL DEFAULT 'INIT',
		remark TEXT NOT NULL DEFAULT ''
	)`); err != nil {
		t.Fatalf("create pg biz_rich_types: %v", err)
	}

	_ = mysqlDB.ExecDDL(ctx, `DROP TABLE IF EXISTS biz_rich_types`)
	if err := mysqlDB.ExecDDL(ctx, `CREATE TABLE biz_rich_types (
		item_id VARCHAR(64) PRIMARY KEY,
		station_id VARCHAR(64) NOT NULL,
		seq_no BIGINT NOT NULL DEFAULT 0,
		is_active TINYINT(1) NOT NULL DEFAULT 0,
		amount_dec DECIMAL(18,4) NOT NULL DEFAULT 0.0000,
		opt_note TEXT NULL,
		event_ts DATETIME(3) NULL,
		payload_json JSON NULL,
		status VARCHAR(32) NOT NULL DEFAULT 'INIT',
		remark TEXT
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`); err != nil {
		t.Fatalf("create mysql biz_rich_types: %v", err)
	}

	richRules := []*rules.SyncRule{
		{
			ID:                   "rule-rich",
			TableName:            "biz_rich_types",
			Enabled:              true,
			PrimaryKey:           "item_id",
			ScopeType:            rules.ScopeSubtreeRouted,
			OwnerColumn:          "station_id",
			Direction:            rules.DirectionBidirectional,
			ConflictStrategy:     rules.ConflictFieldMerge,
			SchemaMismatchPolicy: rules.SchemaIgnoreExtraCols,
		},
	}

	nodes := []*topology.Node{
		{ID: "group-hq", Name: "PG Group", Role: "group", ParentID: "", Online: true, DB: topology.DBConfig{Driver: "postgres", CaptureMode: topology.CaptureTriggerOutbox}},
		{ID: "station-e1", Name: "MySQL Station", Role: "station", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true, DB: topology.DBConfig{Driver: "mysql", CaptureMode: topology.CaptureTriggerOutbox}},
	}
	topo, _ := topology.NewTopology(1, nodes)
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: richRules}

	gEng, err := engine.NewNodeEngine(ctx, "group-hq", pgDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("pg group engine: %v", err)
	}
	defer gEng.Close()
	sEng, err := engine.NewNodeEngine(ctx, "station-e1", mysqlDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("mysql station engine: %v", err)
	}
	defer sEng.Close()

	gAgent := server.NewNodeAgent(gEng, "rich-secret", false, 500*time.Millisecond)
	sAgent := server.NewNodeAgent(sEng, "rich-secret", false, 500*time.Millisecond)
	gAddr, _ := gAgent.ListenAndServe("127.0.0.1:0")
	defer gAgent.Stop()
	sAddr, _ := sAgent.ListenAndServe("127.0.0.1:0")
	defer sAgent.Stop()

	cfg2 := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: richRules}
	cfg2.Topology.Nodes["group-hq"].Endpoint = gAddr
	cfg2.Topology.Nodes["station-e1"].Endpoint = sAddr
	_ = gEng.HotReloadConfig(ctx, cfg2)
	_ = sEng.HotReloadConfig(ctx, cfg2)

	syncAll := func() {
		for i := 0; i < 3; i++ {
			if err := sAgent.SyncOnce(ctx); err != nil {
				t.Fatalf("station sync: %v", err)
			}
			if err := gAgent.SyncOnce(ctx); err != nil {
				t.Fatalf("group sync: %v", err)
			}
		}
	}

	// 1. MySQL inserts TRUE 64-bit Snowflake BIGINT (> 2^53) + TINYINT(1)=1 + DECIMAL(18,4) + SQL NULL + DATETIME(3) + JSON + 4-byte Emoji!
	const snowflakeID int64 = 1845678901234567891 // exceeds IEEE-754 float64 exact range (2^53 = 9007199254740992)!
	if err := mysqlDB.DirectUpsertRow(ctx, "biz_rich_types", "item_id", map[string]any{
		"item_id":      "RICH-1",
		"station_id":   "station-e1",
		"seq_no":       snowflakeID,
		"is_active":    1,
		"amount_dec":   "123456.7890",
		"opt_note":     nil, // SQL NULL MUST survive as NULL (never coerced to "")!
		"event_ts":     "2026-12-03 14:30:45.125",
		"payload_json": `{"emoji":"🚀中文","ok":true}`,
		"status":       "OPEN",
		"remark":       "initial-🚀🔥",
	}); err != nil {
		t.Fatalf("mysql insert rich: %v", err)
	}
	syncAll()

	pgRow, err := pgDB.GetRowByPK(ctx, "biz_rich_types", "item_id", "RICH-1")
	if err != nil || pgRow == nil {
		t.Fatalf("expected RICH-1 on PG, got (%v, %v)", pgRow, err)
	}
	if pgRow["is_active"] != true {
		t.Fatalf("expected PG BOOLEAN true from MySQL TINYINT(1)=1, got %T(%v)", pgRow["is_active"], pgRow["is_active"])
	}
	if fmt.Sprint(pgRow["seq_no"]) != "1845678901234567891" {
		t.Fatalf("64-BIT SNOWFLAKE PRECISION LOSS on PG BIGINT: want 1845678901234567891, got %T(%v)", pgRow["seq_no"], pgRow["seq_no"])
	}
	if pgRow["opt_note"] != nil {
		t.Fatalf("SQL NULL CORRUPTED on PG: expected opt_note=nil, got %T(%#v)", pgRow["opt_note"], pgRow["opt_note"])
	}
	if reconcile.CanonicalValue(pgRow["amount_dec"]) != "123456.789" {
		t.Fatalf("DECIMAL(18,4) mismatch on PG: got %T(%v)", pgRow["amount_dec"], pgRow["amount_dec"])
	}
	if fmt.Sprint(pgRow["remark"]) != "initial-🚀🔥" {
		t.Fatalf("4-byte UTF-8 Emoji mismatch on PG: got %q", pgRow["remark"])
	}

	// 2. Concurrent non-overlapping edits (PG edits status, MySQL edits remark) -> CRDT FIELD_MERGE preserves BOTH
	//    AND keeps Snowflake BIGINT, SQL NULL, and DECIMAL intact!
	if err := pgDB.DirectUpsertRow(ctx, "biz_rich_types", "item_id", map[string]any{
		"item_id":      "RICH-1",
		"station_id":   "station-e1",
		"seq_no":       snowflakeID,
		"is_active":    true,
		"amount_dec":   "123456.7890",
		"opt_note":     nil,
		"event_ts":     "2026-12-03 14:30:45.125",
		"payload_json": `{"emoji":"🚀中文","ok":true}`,
		"status":       "APPROVED_BY_PG",
		"remark":       "initial-🚀🔥",
	}); err != nil {
		t.Fatalf("pg concurrent update: %v", err)
	}
	if err := mysqlDB.DirectUpsertRow(ctx, "biz_rich_types", "item_id", map[string]any{
		"item_id":      "RICH-1",
		"station_id":   "station-e1",
		"seq_no":       snowflakeID,
		"is_active":    1,
		"amount_dec":   "123456.7890",
		"opt_note":     nil,
		"event_ts":     "2026-12-03 14:30:45.125",
		"payload_json": `{"emoji":"🚀中文","ok":true}`,
		"status":       "OPEN",
		"remark":       "field_note_from_mysql_🚀",
	}); err != nil {
		t.Fatalf("mysql concurrent update: %v", err)
	}
	syncAll()

	pgMerged, _ := pgDB.GetRowByPK(ctx, "biz_rich_types", "item_id", "RICH-1")
	myMerged, _ := mysqlDB.GetRowByPK(ctx, "biz_rich_types", "item_id", "RICH-1")
	if fmt.Sprint(pgMerged["status"]) != "APPROVED_BY_PG" || fmt.Sprint(pgMerged["remark"]) != "field_note_from_mysql_🚀" || fmt.Sprint(pgMerged["seq_no"]) != "1845678901234567891" || pgMerged["opt_note"] != nil {
		t.Fatalf("PG FIELD_MERGE failed: %+v", pgMerged)
	}
	if fmt.Sprint(myMerged["status"]) != "APPROVED_BY_PG" || fmt.Sprint(myMerged["remark"]) != "field_note_from_mysql_🚀" || fmt.Sprint(myMerged["seq_no"]) != "1845678901234567891" || myMerged["opt_note"] != nil {
		t.Fatalf("MySQL FIELD_MERGE failed: %+v", myMerged)
	}

	// 3. Post-FIELD_MERGE sequential same-origin write (PG updates status again -> MUST propagate to MySQL!)
	if err := pgDB.ExecDDL(ctx, `UPDATE public.biz_rich_types SET status = 'FINAL_PG_V2' WHERE item_id = 'RICH-1'`); err != nil {
		t.Fatalf("pg post-merge update: %v", err)
	}
	syncAll()
	myFinal, _ := mysqlDB.GetRowByPK(ctx, "biz_rich_types", "item_id", "RICH-1")
	if myFinal == nil || fmt.Sprint(myFinal["status"]) != "FINAL_PG_V2" {
		t.Fatalf("Post-FIELD_MERGE sequential same-origin update failed on MySQL: %+v", myFinal)
	}
	t.Logf("[CrossDB-RichTypes-CRDT] PASS: 64-bit Snowflake BIGINT, NULL, DECIMAL(18,4), DATETIME(3), JSONB, Emoji + FIELD_MERGE + post-merge write converged!")
}

func TestMatrix_CrossDB_CompositePK_StressAndSafeGC(t *testing.T) {
	pgDSN := envOr("MATRIX_PG_DSN", "postgres://treesync:rootpass@127.0.0.1:54326/treesync_biz?sslmode=disable")
	mysql84DSN := envOr("MATRIX_MYSQL84_DSN", "root:rootpass@tcp(127.0.0.1:33284)/treesync_biz")

	fixtureID := time.Now().UnixNano()
	pgMeta, mysqlMeta := fmt.Sprintf("treesync_meta_pg_cpk_%d", fixtureID), fmt.Sprintf("treesync_meta_84_cpk_%d", fixtureID)
	pgDB := waitAdapter(t, "postgres", pgDSN, "public", pgMeta)
	mysqlDB := waitAdapter(t, "mysql", mysql84DSN, "", mysqlMeta)
	ctx := context.Background()
	t.Cleanup(func() {
		_ = pgDB.ExecDDL(ctx, "DROP TABLE IF EXISTS public.biz_cpk_stress")
		_ = mysqlDB.ExecDDL(ctx, "DROP TABLE IF EXISTS biz_cpk_stress")
		_ = pgDB.ExecDDL(ctx, "DROP SCHEMA IF EXISTS "+pgMeta+" CASCADE")
		_ = mysqlDB.ExecDDL(ctx, "DROP DATABASE IF EXISTS "+mysqlMeta)
	})

	_ = pgDB.ExecDDL(ctx, `DROP TABLE IF EXISTS public.biz_cpk_stress`)
	if err := pgDB.ExecDDL(ctx, `CREATE TABLE public.biz_cpk_stress (
		tenant_id VARCHAR(32) NOT NULL,
		order_id VARCHAR(64) NOT NULL,
		station_id VARCHAR(64) NOT NULL,
		status VARCHAR(32) NOT NULL,
		amount DOUBLE PRECISION NOT NULL DEFAULT 0,
		PRIMARY KEY (tenant_id, order_id)
	)`); err != nil {
		t.Fatalf("create pg biz_cpk_stress: %v", err)
	}

	_ = mysqlDB.ExecDDL(ctx, `DROP TABLE IF EXISTS biz_cpk_stress`)
	if err := mysqlDB.ExecDDL(ctx, `CREATE TABLE biz_cpk_stress (
		tenant_id VARCHAR(32) NOT NULL,
		order_id VARCHAR(64) NOT NULL,
		station_id VARCHAR(64) NOT NULL,
		status VARCHAR(32) NOT NULL,
		amount DOUBLE NOT NULL DEFAULT 0,
		PRIMARY KEY (tenant_id, order_id)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`); err != nil {
		t.Fatalf("create mysql biz_cpk_stress: %v", err)
	}

	cpkRules := []*rules.SyncRule{{
		ID:                   "rule-cpk-stress",
		TableName:            "biz_cpk_stress",
		Enabled:              true,
		PrimaryKey:           "tenant_id,order_id",
		ScopeType:            rules.ScopeSubtreeRouted,
		OwnerColumn:          "station_id",
		Direction:            rules.DirectionBidirectional,
		ConflictStrategy:     rules.ConflictFieldMerge,
		SchemaMismatchPolicy: rules.SchemaIgnoreExtraCols,
	}}

	nodes := []*topology.Node{
		{ID: "group-hq", Name: "PG Group", Role: "group", ParentID: "", Online: true, DB: topology.DBConfig{Driver: "postgres", CaptureMode: topology.CaptureTriggerOutbox}},
		{ID: "station-e1", Name: "MySQL Station", Role: "station", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true, DB: topology.DBConfig{Driver: "mysql", CaptureMode: topology.CaptureTriggerOutbox}},
	}
	topo, _ := topology.NewTopology(1, nodes)
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: cpkRules}

	gEng, err := engine.NewNodeEngine(ctx, "group-hq", pgDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("pg group engine: %v", err)
	}
	defer gEng.Close()
	sEng, err := engine.NewNodeEngine(ctx, "station-e1", mysqlDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("mysql station engine: %v", err)
	}
	defer sEng.Close()

	gAgent := server.NewNodeAgent(gEng, "cpk-matrix-sec", false, 500*time.Millisecond)
	sAgent := server.NewNodeAgent(sEng, "cpk-matrix-sec", false, 500*time.Millisecond)
	gAddr, _ := gAgent.ListenAndServe("127.0.0.1:0")
	defer gAgent.Stop()
	sAddr, _ := sAgent.ListenAndServe("127.0.0.1:0")
	defer sAgent.Stop()

	cfg2 := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: cpkRules}
	cfg2.Topology.Nodes["group-hq"].Endpoint = gAddr
	cfg2.Topology.Nodes["station-e1"].Endpoint = sAddr
	_ = gEng.HotReloadConfig(ctx, cfg2)
	_ = sEng.HotReloadConfig(ctx, cfg2)

	// 1. Concurrent burst write: 10 goroutines * 40 rows = 400 composite-PK rows directly into MySQL 8.4!
	const totalRows = 400
	errCh := make(chan error, 10)
	for w := 0; w < 10; w++ {
		wid := w
		go func() {
			for j := 0; j < 40; j++ {
				if err := mysqlDB.DirectUpsertRow(ctx, "biz_cpk_stress", "tenant_id,order_id", map[string]any{
					"tenant_id":  fmt.Sprintf("T%02d", wid),
					"order_id":   fmt.Sprintf("ORD-%03d", j),
					"station_id": "station-e1",
					"status":     "OPEN",
					"amount":     float64(wid*100 + j),
				}); err != nil {
					errCh <- err
					return
				}
			}
			errCh <- nil
		}()
	}
	var writeErr error
	for range 10 {
		writeErr = errors.Join(writeErr, <-errCh)
	}
	if writeErr != nil {
		t.Fatalf("concurrent mysql write failed: %v", writeErr)
	}

	// 2. Single adaptive drain cycle syncs all 400 rows MySQL 8.4 -> PostgreSQL 17!
	startSync := time.Now()
	if err := sAgent.SyncOnce(ctx); err != nil {
		t.Fatalf("station sync: %v", err)
	}
	if err := gAgent.SyncOnce(ctx); err != nil {
		t.Fatalf("group sync: %v", err)
	}
	syncDur := time.Since(startSync)

	// 3. Selective delete of one composite-PK row from PostgreSQL -> syncs down to MySQL 8.4
	if err := pgDB.DirectDeleteRow(ctx, "biz_cpk_stress", "tenant_id,order_id", "T00|ORD-000"); err != nil {
		t.Fatalf("pg composite delete: %v", err)
	}
	_ = gAgent.SyncOnce(ctx)
	_ = sAgent.SyncOnce(ctx)
	deletedOnMySQL, _ := mysqlDB.GetRowByPK(ctx, "biz_cpk_stress", "tenant_id,order_id", "T00|ORD-000")
	keptOnMySQL, _ := mysqlDB.GetRowByPK(ctx, "biz_cpk_stress", "tenant_id,order_id", "T01|ORD-000")
	if deletedOnMySQL != nil || keptOnMySQL == nil {
		t.Fatalf("cross-DB composite PK selective delete failed: T00=%+v T01=%+v", deletedOnMySQL, keptOnMySQL)
	}

	// 4. 16-bucket Merkle consistency check on all 399 remaining composite-PK rows across MySQL 8.4 <-> PostgreSQL 17!
	sb, sr, err := reconcile.ComputeScopedBuckets(ctx, pgDB, cfg2.Topology, cpkRules[0], "station-e1", true)
	if err != nil {
		t.Fatalf("pg buckets: %v", err)
	}
	tb, tr, err := reconcile.ComputeScopedBuckets(ctx, mysqlDB, cfg2.Topology, cpkRules[0], "station-e1", true)
	if err != nil {
		t.Fatalf("mysql buckets: %v", err)
	}
	rep := reconcile.CompareBuckets("group-hq", "station-e1", "biz_cpk_stress", sb, sr, tb, tr)
	if !rep.Consistent || rep.MatchedCount != totalRows-1 {
		t.Fatalf("cross-DB composite PK Merkle failed: consistent=%v matched=%d missing=%d extra=%d mismatch=%d",
			rep.Consistent, rep.MatchedCount, len(rep.MissingOnTarget), len(rep.ExtraOnTarget), len(rep.MismatchedRows))
	}

	// 5. Verify full chunked 5-table PruneSidecarSafe (outbox, applied, conflicts, DLQ, and deleted-row tombstone T00|ORD-000)
	//    on BOTH real Docker PostgreSQL 17 and real Docker MySQL 8.4!
	oldTS := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	verifyRealDBBoundedGC := func(label string, eng *engine.NodeEngine, db storage.DBAdapter, metaPrefix string) {
		// Seed 1 PENDING + 1 RESOLVED conflict and 1 PENDING + 1 DISMISSED DLQ item aged to 2020
		if err := db.SaveConflict(ctx, model.ConflictRecord{
			ConflictID: "mx-c-pend", EventID: "mx-e1", TableName: "biz_cpk_stress", PKColumn: "tenant_id,order_id",
			PKValue: "T01|ORD-000", Status: "PENDING", CreatedAt: oldTS,
		}); err != nil {
			t.Fatalf("%s SaveConflict pending: %v", label, err)
		}
		if err := db.SaveConflict(ctx, model.ConflictRecord{
			ConflictID: "mx-c-res", EventID: "mx-e2", TableName: "biz_cpk_stress", PKColumn: "tenant_id,order_id",
			PKValue: "T01|ORD-000", Status: "RESOLVED", CreatedAt: oldTS, ResolvedAt: &oldTS,
		}); err != nil {
			t.Fatalf("%s SaveConflict resolved: %v", label, err)
		}
		if err := db.SaveDLQ(ctx, model.DLQRecord{
			DLQID: "mx-d-pend", EventID: "mx-de1", TableName: "biz_cpk_stress", PKValue: "T01|ORD-000",
			Status: "PENDING", CreatedAt: oldTS,
		}); err != nil {
			t.Fatalf("%s SaveDLQ pending: %v", label, err)
		}
		if err := db.SaveDLQ(ctx, model.DLQRecord{
			DLQID: "mx-d-dis", EventID: "mx-de2", TableName: "biz_cpk_stress", PKValue: "T01|ORD-000",
			Status: "DISMISSED", CreatedAt: oldTS,
		}); err != nil {
			t.Fatalf("%s SaveDLQ dismissed: %v", label, err)
		}

		// Backdate sidecar timestamps so chunked delete loops (ChunkSize=50 over 400+ rows!) fire cleanly
		for _, stmt := range []string{
			fmt.Sprintf(`UPDATE %s._sync_outbox SET created_at = '2020-01-01 00:00:00'`, metaPrefix),
			fmt.Sprintf(`UPDATE %s._sync_applied_events SET applied_at = '2020-01-01 00:00:00'`, metaPrefix),
			fmt.Sprintf(`UPDATE %s._sync_row_meta SET updated_at = '2020-01-01 00:00:00'`, metaPrefix),
		} {
			if err := db.ExecDDL(ctx, stmt); err != nil {
				t.Fatalf("%s backdate %q: %v", label, stmt, err)
			}
		}

		statsDB := db.(storage.OutboxStatsAdapter)
		latestSeq, err := db.MaxOutboxSeq(ctx)
		if err != nil || latestSeq == 0 {
			t.Fatalf("%s expected a nonempty outbox before GC: %d %v", label, latestSeq, err)
		}
		oldest, err := statsDB.UnconfirmedOutboxStats(ctx, latestSeq-1)
		if err != nil || oldest.Rows != 1 || !oldest.Oldest.Equal(time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)) {
			t.Fatalf("%s unexpected populated outbox aggregate: %+v %v", label, oldest, err)
		}
		empty, err := statsDB.UnconfirmedOutboxStats(ctx, latestSeq)
		if err != nil || empty.Rows != 0 || !empty.Oldest.IsZero() {
			t.Fatalf("%s unexpected empty outbox aggregate: %+v %v", label, empty, err)
		}
		gcRep, err := eng.PruneSidecarSafe(ctx, engine.SidecarRetentionConfig{
			OutboxRetention:    24 * time.Hour,
			AppliedRetention:   24 * time.Hour,
			ConflictRetention:  24 * time.Hour,
			DLQRetention:       24 * time.Hour,
			TombstoneRetention: 24 * time.Hour,
			ChunkSize:          50,
		})
		if err != nil {
			t.Fatalf("%s PruneSidecarSafe failed: %v", label, err)
		}
		if gcRep.ConflictsDeleted != 1 || gcRep.DLQDeleted != 1 || gcRep.TombstonesDeleted != 1 {
			t.Fatalf("%s unexpected PruneSidecarSafe counts (want conflicts=1 dlq=1 tombstones=1): %+v", label, gcRep)
		}
		if label == "MySQL84" && gcRep.OutboxDeleted == 0 {
			t.Fatalf("%s expected multi-chunk outbox deletion > 0 for 400 written rows, got %+v", label, gcRep)
		}
		if label == "PG17" && gcRep.AppliedDeleted == 0 {
			t.Fatalf("%s expected multi-chunk applied_events deletion > 0 for 400 received rows, got %+v", label, gcRep)
		}
		rangeDB := db.(storage.OutboxReplayRangeAdapter)
		if gcRep.OutboxDeleted > 0 {
			boundary, _, found, err := db.LoadConfig(ctx, storage.OutboxPrunedThroughKey)
			if err != nil || !found || boundary <= 0 || boundary > latestSeq {
				t.Fatalf("%s expected durable Outbox boundary: %d %t %v", label, boundary, found, err)
			}
			if rows, err := rangeDB.CountOutboxRange(ctx, boundary-1, boundary); err != nil || rows != 0 {
				t.Fatalf("%s boundary does not identify a deleted row: %d %v", label, rows, err)
			}
		}
		if pendC, _ := db.CountPendingConflicts(ctx); pendC != 1 {
			t.Fatalf("%s PENDING conflict must survive GC, got %d", label, pendC)
		}
		if pendD, _ := db.CountPendingDLQ(ctx); pendD != 1 {
			t.Fatalf("%s PENDING DLQ must survive GC, got %d", label, pendD)
		}
		if mDel, _ := db.GetRowMeta(ctx, "biz_cpk_stress", "T00|ORD-000"); mDel != nil {
			t.Fatalf("%s deleted tombstone T00|ORD-000 should be pruned, got %+v", label, mDel)
		}
		if mAct, _ := db.GetRowMeta(ctx, "biz_cpk_stress", "T01|ORD-000"); mAct == nil {
			t.Fatalf("%s active row_meta T01|ORD-000 must NEVER be pruned!", label)
		}
		t.Logf("[%s BoundedGC] PASS: outbox=-%d applied=-%d conflicts=-%d dlq=-%d tombstones=-%d backlog=%d",
			label, gcRep.OutboxDeleted, gcRep.AppliedDeleted, gcRep.ConflictsDeleted, gcRep.DLQDeleted, gcRep.TombstonesDeleted, gcRep.OutboxBacklogRows)
	}
	verifyRealDBBoundedGC("PG17", gEng, pgDB, pgMeta)
	verifyRealDBBoundedGC("MySQL84", sEng, mysqlDB, mysqlMeta)

	t.Logf("[CrossDB-CompositePK-Stress-GC] PASS: %d concurrent composite-PK rows synced MySQL8.4<->PG17 in %v (%.0f rows/sec), selective delete & Merkle 100%% consistent, full 5-table chunked PruneSidecarSafe verified on BOTH PG17 & MySQL84!",
		totalRows, syncDur, float64(totalRows)/syncDur.Seconds())
}

// TestMatrix_HighThroughput_2000Rows_And_PGDuplicatePK_BatchTX verifies:
//  1. Sustained 2,000-row cross-DB throughput (MySQL 8.4 -> PostgreSQL 17) with Batch-TX + 8 parallel shards.
//  2. Duplicate-PK multiple updates inside the SAME batch into PostgreSQL 17 (zero SQLSTATE 21000 errors!).
//  3. Cross-DB DECIMAL(12,2) ("100.50") <-> DOUBLE PRECISION (100.5) Merkle hash 100% equality!
func TestMatrix_HighThroughput_2000Rows_And_PGDuplicatePK_BatchTX(t *testing.T) {
	ctx := context.Background()
	pgDSN := envOr("MATRIX_PG_DSN", "postgres://treesync:rootpass@127.0.0.1:54326/treesync_biz?sslmode=disable")
	mysqlDSN := envOr("MATRIX_MYSQL84_DSN", "root:rootpass@tcp(127.0.0.1:33284)/treesync_biz")

	pgDB := waitAdapter(t, "postgres", pgDSN, "public", "treesync_meta_bench")
	mysqlDB := waitAdapter(t, "mysql", mysqlDSN, "", "treesync_meta_bench")

	_ = pgDB.ExecDDL(ctx, `DROP TABLE IF EXISTS biz_bench_2k`)
	if err := pgDB.ExecDDL(ctx, `CREATE TABLE biz_bench_2k (
		order_id VARCHAR(64) PRIMARY KEY,
		station_id VARCHAR(64) NOT NULL,
		status VARCHAR(32) NOT NULL,
		amount DOUBLE PRECISION NOT NULL DEFAULT 0
	)`); err != nil {
		t.Fatalf("create pg biz_bench_2k: %v", err)
	}

	_ = mysqlDB.ExecDDL(ctx, `DROP TABLE IF EXISTS biz_bench_2k`)
	if err := mysqlDB.ExecDDL(ctx, `CREATE TABLE biz_bench_2k (
		order_id VARCHAR(64) PRIMARY KEY,
		station_id VARCHAR(64) NOT NULL,
		status VARCHAR(32) NOT NULL,
		amount DECIMAL(12,2) NOT NULL DEFAULT 0.00
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`); err != nil {
		t.Fatalf("create mysql biz_bench_2k: %v", err)
	}

	benchRules := []*rules.SyncRule{{
		ID:                   "rule-bench-2k",
		TableName:            "biz_bench_2k",
		Enabled:              true,
		PrimaryKey:           "order_id",
		ScopeType:            rules.ScopeSubtreeRouted,
		OwnerColumn:          "station_id",
		Direction:            rules.DirectionBidirectional,
		ConflictStrategy:     rules.ConflictHLCLWW,
		SchemaMismatchPolicy: rules.SchemaIgnoreExtraCols,
	}}

	nodes := []*topology.Node{
		{ID: "group-hq", Name: "PG Group", Role: "group", ParentID: "", Online: true, DB: topology.DBConfig{Driver: "postgres", CaptureMode: topology.CaptureTriggerOutbox}},
		{ID: "station-e1", Name: "MySQL Station", Role: "station", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true, DB: topology.DBConfig{Driver: "mysql", CaptureMode: topology.CaptureTriggerOutbox}},
	}
	topo, _ := topology.NewTopology(1, nodes)
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: benchRules}

	gEng, err := engine.NewNodeEngine(ctx, "group-hq", pgDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("pg group engine: %v", err)
	}
	defer gEng.Close()
	sEng, err := engine.NewNodeEngine(ctx, "station-e1", mysqlDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("mysql station engine: %v", err)
	}
	defer sEng.Close()

	gAgent := server.NewNodeAgent(gEng, "bench-sec", false, 500*time.Millisecond)
	sAgent := server.NewNodeAgent(sEng, "bench-sec", false, 500*time.Millisecond)
	gAddr, _ := gAgent.ListenAndServe("127.0.0.1:0")
	defer gAgent.Stop()
	sAddr, _ := sAgent.ListenAndServe("127.0.0.1:0")
	defer sAgent.Stop()

	cfg2 := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: benchRules}
	cfg2.Topology.Nodes["group-hq"].Endpoint = gAddr
	cfg2.Topology.Nodes["station-e1"].Endpoint = sAddr
	_ = gEng.HotReloadConfig(ctx, cfg2)
	_ = sEng.HotReloadConfig(ctx, cfg2)

	// 1. Bulk-insert 2,000 rows into MySQL 8.4 (with DECIMAL values like 100.50 & 200.00!)
	//    PLUS 10 rapid sequential updates to the SAME PK ("B-0001") in the same pending capture window!
	const totalRows = 2000
	const insertChunk = 200
	for start := 0; start < totalRows; start += insertChunk {
		var sb strings.Builder
		sb.WriteString(`INSERT INTO biz_bench_2k (order_id, station_id, status, amount) VALUES `)
		for i := 0; i < insertChunk; i++ {
			id := start + i + 1
			if i > 0 {
				sb.WriteByte(',')
			}
			amt := fmt.Sprintf("%.2f", float64(id)+0.50)
			if id%2 == 0 {
				amt = fmt.Sprintf("%.2f", float64(id)) // e.g. "2.00" vs PG float64(2)
			}
			sb.WriteString(fmt.Sprintf("('B-%04d','station-e1','OPEN',%s)", id, amt))
		}
		if err := mysqlDB.ExecDDL(ctx, sb.String()); err != nil {
			t.Fatalf("bulk insert mysql rows %d..%d: %v", start, start+insertChunk, err)
		}
	}
	// Multiple sequential updates to B-0001 inside ONE batch -> stress-tests PG SQLSTATE 21000 duplicate-PK guard!
	for step := 1; step <= 10; step++ {
		if err := mysqlDB.ExecDDL(ctx, fmt.Sprintf(`UPDATE biz_bench_2k SET status = 'STEP_%d', amount = %.2f WHERE order_id = 'B-0001'`, step, float64(step)*10.50)); err != nil {
			t.Fatalf("update B-0001 step %d: %v", step, err)
		}
	}

	// 2. Sync all 2,010 events (2,000 inserts + 10 same-PK updates) MySQL 8.4 -> PostgreSQL 17!
	startSync := time.Now()
	if err := sAgent.SyncOnce(ctx); err != nil {
		t.Fatalf("station capture SyncOnce: %v", err)
	}
	if err := gAgent.SyncOnce(ctx); err != nil {
		t.Fatalf("group pull/apply SyncOnce: %v", err)
	}
	syncDur := time.Since(startSync)

	// Verify B-0001 converged to final STEP_10 without PG SQLSTATE 21000 error!
	b1, err := pgDB.GetRowByPK(ctx, "biz_bench_2k", "order_id", "B-0001")
	if err != nil || b1 == nil || b1["status"] != "STEP_10" {
		t.Fatalf("expected B-0001=STEP_10 on PG 17 after 10 same-batch updates, got (%+v, %v)", b1, err)
	}

	// 3. 16-bucket Merkle audit across all 2,000 DECIMAL(12,2) <-> DOUBLE PRECISION rows!
	sb, sr, err := reconcile.ComputeScopedBuckets(ctx, pgDB, cfg2.Topology, benchRules[0], "station-e1", true)
	if err != nil {
		t.Fatalf("pg buckets: %v", err)
	}
	tb, tr, err := reconcile.ComputeScopedBuckets(ctx, mysqlDB, cfg2.Topology, benchRules[0], "station-e1", true)
	if err != nil {
		t.Fatalf("mysql buckets: %v", err)
	}
	rep := reconcile.CompareBuckets("group-hq", "station-e1", "biz_bench_2k", sb, sr, tb, tr)
	if !rep.Consistent || rep.MatchedCount != totalRows {
		t.Fatalf("2000-row DECIMAL<->DOUBLE Merkle audit failed: consistent=%v matched=%d missing=%d extra=%d mismatch=%d",
			rep.Consistent, rep.MatchedCount, len(rep.MissingOnTarget), len(rep.ExtraOnTarget), len(rep.MismatchedRows))
	}
	t.Logf("[HighThroughput-2000Rows-PGDupPK-DecimalMerkle] PASS: %d rows (+10 same-PK batch updates) synced MySQL8.4->PG17 in %v (%.0f rows/sec), DECIMAL<->DOUBLE 16-bucket Merkle 100%% consistent!",
		totalRows, syncDur, float64(totalRows)/syncDur.Seconds())
}

// MX-11: Real Docker Heterogeneous Whole-Database Synchronization (MySQL 8.4.13 <-> PostgreSQL 17.12):
//  1. Wildcard rule ("wdb_*") with auto-PK detection (single + composite PK) & safe no-PK skip.
//  2. One-click FK-ordered Whole-DB Bootstrap from MySQL 8.4 into a COMPLETELY EMPTY PostgreSQL 17 schema
//     (translates MySQL BIGINT/VARCHAR/DECIMAL/TINYINT(1)/JSON/FK/COMMENT -> PG BIGINT/VARCHAR/NUMERIC/BOOLEAN/JSONB/FK/COMMENT ON COLUMN!).
//  3. Runtime heterogeneous ALTER TABLE ADD COLUMN (MySQL 8.4 -> PG 17) + immediate data convergence!
//  4. Runtime heterogeneous CREATE TABLE (PG 17 BOOLEAN/JSONB/DOUBLE -> MySQL 8.4 TINYINT(1)/JSON/DOUBLE!) + data convergence!
//  5. Cross-DB FK-enforced parent+child INSERT and child+parent DELETE + One-Click Whole-DB Merkle 100% consistency!
func TestMatrix_WholeDB_HeterogeneousDDL_FKOrder_MySQL84_To_PG17(t *testing.T) {
	ctx := context.Background()
	pgDSN := envOr("MATRIX_PG_DSN", "postgres://treesync:rootpass@127.0.0.1:54326/treesync_biz?sslmode=disable")
	mysqlDSN := envOr("MATRIX_MYSQL84_DSN", "root:rootpass@tcp(127.0.0.1:33284)/treesync_biz")

	// Prepare a brand-new completely empty PostgreSQL business schema `biz_wholedb_pg`
	pgAdmin := waitAdapter(t, "postgres", pgDSN, "public", "treesync_meta_wdb_admin")
	_ = pgAdmin.ExecDDL(ctx, `DROP SCHEMA IF EXISTS biz_wholedb_pg CASCADE`)
	if err := pgAdmin.ExecDDL(ctx, `CREATE SCHEMA biz_wholedb_pg`); err != nil {
		t.Fatalf("create empty PG schema biz_wholedb_pg: %v", err)
	}

	pgDB := waitAdapter(t, "postgres", pgDSN, "biz_wholedb_pg", "treesync_meta_wdb_pg")
	mysqlDB := waitAdapter(t, "mysql", mysqlDSN, "", "treesync_meta_wdb_my")

	// Clean any prior wdb_* tables on MySQL 8.4 (children before parents)
	for _, tbl := range []string{"wdb_audit_notes", "wdb_staff_tags", "wdb_staff", "wdb_depts", "wdb_orgs", "wdb_no_pk_tmp"} {
		_ = mysqlDB.ExecDDL(ctx, "DROP TABLE IF EXISTS `"+tbl+"`")
	}

	// Seed 4 real FK-linked + composite-PK MySQL 8.4 tables + 1 no-PK table (must be safely skipped!)
	for _, ddl := range []string{
		`CREATE TABLE wdb_orgs (
			org_id VARCHAR(64) PRIMARY KEY,
			org_name VARCHAR(128) NOT NULL COMMENT '组织名称',
			is_active TINYINT(1) NOT NULL DEFAULT 1
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE wdb_depts (
			dept_id VARCHAR(64) PRIMARY KEY,
			org_id VARCHAR(64) NOT NULL,
			dept_name VARCHAR(128) NOT NULL,
			FOREIGN KEY (org_id) REFERENCES wdb_orgs(org_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE wdb_staff (
			staff_id VARCHAR(64) PRIMARY KEY,
			dept_id VARCHAR(64) NOT NULL,
			full_name VARCHAR(128) NOT NULL,
			salary DECIMAL(12,2) NOT NULL DEFAULT 0.00,
			meta_json JSON NULL,
			FOREIGN KEY (dept_id) REFERENCES wdb_depts(dept_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE wdb_staff_tags (
			staff_id VARCHAR(64) NOT NULL,
			tag_key VARCHAR(64) NOT NULL,
			tag_val VARCHAR(128) NOT NULL,
			PRIMARY KEY (staff_id, tag_key),
			FOREIGN KEY (staff_id) REFERENCES wdb_staff(staff_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE wdb_no_pk_tmp (note TEXT) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
	} {
		if err := mysqlDB.ExecDDL(ctx, ddl); err != nil {
			t.Fatalf("seed MySQL 8.4 wdb DDL: %v", err)
		}
	}

	wdbRules := []*rules.SyncRule{{
		ID:           "rule-wdb-all",
		TableName:    "wdb_*",
		Enabled:      true,
		ScopeType:    rules.ScopeBroadcast,
		Direction:    rules.DirectionBidirectional,
		SyncDDL:      true,
		AutoDiscover: true,
	}}
	nodes := []*topology.Node{
		{ID: "group-hq", Name: "MySQL84 Group", Role: "group", ParentID: "", Online: true, DB: topology.DBConfig{Driver: "mysql", CaptureMode: topology.CaptureTriggerOutbox}},
		{ID: "station-e1", Name: "PG17 Station", Role: "station", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true, DB: topology.DBConfig{Driver: "postgres", CaptureMode: topology.CaptureTriggerOutbox}},
	}
	topo, _ := topology.NewTopology(1, nodes)
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: wdbRules}

	gEng, err := engine.NewNodeEngine(ctx, "group-hq", mysqlDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("mysql group engine: %v", err)
	}
	defer gEng.Close()
	sEng, err := engine.NewNodeEngine(ctx, "station-e1", pgDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("pg station engine: %v", err)
	}
	defer sEng.Close()

	gAgent := server.NewNodeAgent(gEng, "wdb-matrix-sec", false, 500*time.Millisecond)
	sAgent := server.NewNodeAgent(sEng, "wdb-matrix-sec", false, 500*time.Millisecond)
	gAddr, _ := gAgent.ListenAndServe("127.0.0.1:0")
	defer gAgent.Stop()
	sAddr, _ := sAgent.ListenAndServe("127.0.0.1:0")
	defer sAgent.Stop()

	cfg2 := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: wdbRules}
	cfg2.Topology.Nodes["group-hq"].Endpoint = gAddr
	cfg2.Topology.Nodes["station-e1"].Endpoint = sAddr
	_ = gEng.HotReloadConfig(ctx, cfg2)
	_ = sEng.HotReloadConfig(ctx, cfg2)

	// Verify MySQL auto-detected composite PK & safely skipped wdb_no_pk_tmp
	if r, ok := gEng.GetRule("wdb_staff_tags"); !ok || r.PrimaryKey != "staff_id,tag_key" {
		t.Fatalf("expected auto composite PK staff_id,tag_key, got (%+v, %v)", r, ok)
	}
	if _, ok := gEng.GetRule("wdb_no_pk_tmp"); ok {
		t.Fatal("wdb_no_pk_tmp (no PK) must be skipped")
	}

	// Seed initial FK-linked rows on MySQL 8.4
	_ = mysqlDB.DirectUpsertRow(ctx, "wdb_orgs", "org_id", map[string]any{"org_id": "O1", "org_name": "HQ Corp", "is_active": 1})
	_ = mysqlDB.DirectUpsertRow(ctx, "wdb_depts", "dept_id", map[string]any{"dept_id": "D1", "org_id": "O1", "dept_name": "Platform"})
	_ = mysqlDB.DirectUpsertRow(ctx, "wdb_staff", "staff_id", map[string]any{"staff_id": "S1", "dept_id": "D1", "full_name": "Alice", "salary": 12500.50, "meta_json": `{"level":7}`})
	_ = mysqlDB.DirectUpsertRow(ctx, "wdb_staff_tags", "staff_id,tag_key", map[string]any{"staff_id": "S1", "tag_key": "role", "tag_val": "architect"})

	// 1. One-Click Whole-DB Bootstrap from MySQL 8.4 -> COMPLETELY EMPTY PostgreSQL 17 schema!
	pgNode, _ := cfg2.Topology.Get("station-e1")
	bootRep, err := gAgent.PushWholeDatabaseToTarget(ctx, pgNode, true)
	if err != nil {
		t.Fatalf("PushWholeDatabaseToTarget MySQL84->PG17 failed: %v", err)
	}
	if bootRep.TablesCreated != 4 || bootRep.TablesSynced != 4 || bootRep.TotalRowsApplied != 4 {
		t.Fatalf("expected 4 tables created & 4 rows applied on PG17, got %+v", bootRep)
	}

	// Verify PG 17 translated TINYINT(1) -> BOOLEAN true and preserved composite PK row
	pgOrg, err := pgDB.GetRowByPK(ctx, "wdb_orgs", "org_id", "O1")
	if err != nil || pgOrg == nil || pgOrg["is_active"] != true {
		t.Fatalf("expected PG wdb_orgs.is_active=true (BOOLEAN), got (%+v, %v)", pgOrg, err)
	}

	syncBoth := func() {
		for i := 0; i < 3; i++ {
			if err := gAgent.SyncOnce(ctx); err != nil {
				t.Fatalf("mysql group sync: %v", err)
			}
			if err := sAgent.SyncOnce(ctx); err != nil {
				t.Fatalf("pg station sync: %v", err)
			}
		}
	}

	// 2. Runtime Heterogeneous ALTER TABLE ADD COLUMN (MySQL 8.4 -> PG 17)
	if err := mysqlDB.ExecDDL(ctx, `ALTER TABLE wdb_staff ADD COLUMN bonus DECIMAL(10,2) NOT NULL DEFAULT 0.00`); err != nil {
		t.Fatalf("mysql alter add column: %v", err)
	}
	if _, err := gAgent.DiscoverSchema(ctx); err != nil {
		t.Fatalf("mysql DiscoverSchema: %v", err)
	}
	if err := mysqlDB.ExecDDL(ctx, `UPDATE wdb_staff SET bonus = 550.25 WHERE staff_id = 'S1'`); err != nil {
		t.Fatalf("mysql update bonus: %v", err)
	}
	syncBoth()

	pgStaff, err := pgDB.GetRowByPK(ctx, "wdb_staff", "staff_id", "S1")
	if err != nil || pgStaff == nil || reconcile.CanonicalValue(pgStaff["bonus"]) != "550.25" {
		t.Fatalf("PG 17 failed to receive runtime ADD COLUMN bonus=550.25: (%+v, %v)", pgStaff, err)
	}

	// 3. Reverse Runtime Heterogeneous CREATE TABLE (PG 17 -> MySQL 8.4: BOOLEAN/JSONB/DOUBLE -> TINYINT(1)/JSON/DOUBLE!)
	if err := pgDB.ExecDDL(ctx, `CREATE TABLE biz_wholedb_pg.wdb_audit_notes (
		note_id VARCHAR(64) PRIMARY KEY,
		is_pinned BOOLEAN NOT NULL DEFAULT FALSE,
		score DOUBLE PRECISION NOT NULL DEFAULT 0,
		detail TEXT NOT NULL DEFAULT ''
	)`); err != nil {
		t.Fatalf("pg create wdb_audit_notes: %v", err)
	}
	if _, err := sAgent.DiscoverSchema(ctx); err != nil {
		t.Fatalf("pg DiscoverSchema: %v", err)
	}
	if err := pgDB.DirectUpsertRow(ctx, "wdb_audit_notes", "note_id", map[string]any{
		"note_id": "N-PG-1", "is_pinned": true, "score": 98.5, "detail": "created-on-pg17",
	}); err != nil {
		t.Fatalf("pg insert wdb_audit_notes: %v", err)
	}
	syncBoth()

	myNote, err := mysqlDB.GetRowByPK(ctx, "wdb_audit_notes", "note_id", "N-PG-1")
	if err != nil || myNote == nil || fmt.Sprint(myNote["detail"]) != "created-on-pg17" || reconcile.CanonicalValue(myNote["score"]) != "98.5" {
		t.Fatalf("MySQL 8.4 failed to auto-create wdb_audit_notes from PG 17 + sync row: (%+v, %v)", myNote, err)
	}

	// 4. Live FK-enforced parent+child INSERT on PG 17 -> replicates to MySQL 8.4 in FK order
	_ = pgDB.DirectUpsertRow(ctx, "wdb_orgs", "org_id", map[string]any{"org_id": "O2", "org_name": "Branch Corp", "is_active": true})
	_ = pgDB.DirectUpsertRow(ctx, "wdb_depts", "dept_id", map[string]any{"dept_id": "D2", "org_id": "O2", "dept_name": "Ops"})
	syncBoth()
	if r, err := mysqlDB.GetRowByPK(ctx, "wdb_depts", "dept_id", "D2"); err != nil || r == nil {
		t.Fatalf("MySQL 8.4 did not receive FK child D2 from PG 17: (%+v, %v)", r, err)
	}

	// 4b. Live FK-enforced child+parent DELETE on PG 17 -> replicates cleanly to MySQL 8.4 without FK Error 1451!
	if err := pgDB.DirectDeleteRow(ctx, "wdb_depts", "dept_id", "D2"); err != nil {
		t.Fatalf("pg delete child D2: %v", err)
	}
	if err := pgDB.DirectDeleteRow(ctx, "wdb_orgs", "org_id", "O2"); err != nil {
		t.Fatalf("pg delete parent O2: %v", err)
	}
	syncBoth()
	if r, _ := mysqlDB.GetRowByPK(ctx, "wdb_depts", "dept_id", "D2"); r != nil {
		t.Fatalf("MySQL 8.4 failed FK child delete D2: still exists %+v", r)
	}
	if r, _ := mysqlDB.GetRowByPK(ctx, "wdb_orgs", "org_id", "O2"); r != nil {
		t.Fatalf("MySQL 8.4 failed FK parent delete O2: still exists %+v", r)
	}

	// 5. One-Click Whole-DB Merkle Consistency Audit + Drift Repair across ALL 5 heterogeneous synced tables!
	cmpRep, err := gAgent.CompareWholeDatabase(ctx, pgNode)
	if err != nil {
		t.Fatalf("CompareWholeDatabase MySQL84<->PG17: %v", err)
	}
	if !cmpRep.Consistent || cmpRep.TotalTables != 5 {
		t.Fatalf("Whole-DB heterogeneous Merkle mismatch across 5 tables: %+v", cmpRep)
	}

	// Inject silent drift on PG 17 bypassing triggers, then verify CompareWholeDatabase + RepairWholeDatabaseBetween (SOURCE_WINS)!
	if err := pgDB.ExecDDL(ctx, `BEGIN; SET LOCAL treesync.applying = '1'; UPDATE biz_wholedb_pg.wdb_staff SET full_name = 'PG_SILENT_CORRUPTION' WHERE staff_id = 'S1'; COMMIT;`); err != nil {
		t.Fatalf("pg silent drift inject: %v", err)
	}
	driftRep, err := gAgent.CompareWholeDatabase(ctx, pgNode)
	if err != nil || driftRep.Consistent {
		t.Fatalf("CompareWholeDatabase failed to detect PG silent drift: (rep=%+v, err=%v)", driftRep, err)
	}
	srcNode, _ := cfg2.Topology.Get("group-hq")
	repRes, err := gAgent.RepairWholeDatabaseBetween(ctx, srcNode, pgNode, model.RepairModeSourceWins)
	if err != nil || repRes == nil || !repRes.Consistent || repRes.TotalRepairedRows < 1 {
		t.Fatalf("RepairWholeDatabaseBetween SOURCE_WINS MySQL84->PG17 failed: (res=%+v, err=%v)", repRes, err)
	}
	healedStaff, _ := pgDB.GetRowByPK(ctx, "wdb_staff", "staff_id", "S1")
	if healedStaff == nil || fmt.Sprint(healedStaff["full_name"]) != "Alice" {
		t.Fatalf("expected PG wdb_staff.full_name restored to Alice after whole-DB repair, got %+v", healedStaff)
	}
	t.Logf("[WholeDB-Heterogeneous-MySQL84<->PG17] PASS: %d tables bootstrapped/auto-created (FK INSERT+DELETE + runtime ADD COLUMN + reverse CREATE TABLE + Whole-DB Merkle & Repair)!",
		cmpRep.TotalTables)
}
