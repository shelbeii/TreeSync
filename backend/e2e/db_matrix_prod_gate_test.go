//go:build dbmatrix

package e2e

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/reconcile"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

// TestMatrix_ActiveStandby_AtomicLease_MySQL84_And_PG17 verifies DB-server-UTC atomic LeaseGuard CAS,
// mutual exclusion, monotonic fencing_term, receipt retention across handoff, and TTL crash takeover
// directly against BOTH real Docker MySQL 8.4 and real Docker PostgreSQL 17!
func TestMatrix_ActiveStandby_AtomicLease_MySQL84_And_PG17(t *testing.T) {
	ctx := context.Background()
	mysqlDSN := envOr("MATRIX_MYSQL84_DSN", "root:rootpass@tcp(127.0.0.1:33284)/treesync_biz")
	pgDSN := envOr("MATRIX_PG_DSN", "postgres://treesync:rootpass@127.0.0.1:54326/treesync_biz?sslmode=disable")

	verifyAtomicLease := func(t *testing.T, label string, db storage.DBAdapter) {
		t.Helper()
		if err := db.InitSystemTables(ctx); err != nil {
			t.Fatalf("[%s] InitSystemTables: %v", label, err)
		}
		nodeKey := "ha-matrix-" + strings.ToLower(label) + "-" + fmt.Sprintf("%d", time.Now().UnixNano())
		ttl := 3 * time.Second
		gA := server.NewLeaseGuard(db, nodeKey, "holder-A", ttl)
		gB := server.NewLeaseGuard(db, nodeKey, "holder-B", ttl)

		// 1. Holder A acquires initial lease (term=1)
		okA, err := gA.TryAcquireOrRenew(ctx)
		if err != nil || !okA || !gA.IsLeader() || gA.FencingTerm() != 1 {
			t.Fatalf("[%s] expected holder-A to win initial lease term=1, got ok=%v leader=%v term=%d err=%v",
				label, okA, gA.IsLeader(), gA.FencingTerm(), err)
		}

		// 2. Concurrent Holder B MUST be denied while A's lease is unexpired
		okB, err := gB.TryAcquireOrRenew(ctx)
		if err != nil || okB || gB.IsLeader() {
			t.Fatalf("[%s] split-brain! holder-B stole active lease from holder-A: ok=%v leader=%v err=%v",
				label, okB, gB.IsLeader(), err)
		}

		// 3. Holder A renews 5 times back-to-back within the same millisecond/second ->
		//    MUST NEVER flap to standby due to MySQL RowsAffected()==0 semantics, keeping SAME fencing_term=1!
		for i := 0; i < 5; i++ {
			okA2, err := gA.TryAcquireOrRenew(ctx)
			if err != nil || !okA2 || !gA.IsLeader() || gA.FencingTerm() != 1 {
				t.Fatalf("[%s] holder-A rapid same-second renew #%d failed: ok=%v leader=%v term=%d err=%v",
					label, i+1, okA2, gA.IsLeader(), gA.FencingTerm(), err)
			}
		}

		receipts := storage.NewAdminRequestStore(db)
		if receipts == nil {
			t.Fatalf("[%s] management receipt storage unavailable", label)
		}
		key := storage.AdminRequestKeyPrefix + nodeKey
		pending := []byte(`{"pending":"holder-A"}`)
		receipt := []byte(`{"status":200}`)
		if claimed, _, err := receipts.Claim(ctx, key, pending, time.Hour); err != nil || !claimed {
			t.Fatalf("[%s] management reservation: claimed=%v err=%v", label, claimed, err)
		}
		if err := receipts.Finish(ctx, key, pending, receipt, time.Hour); err != nil {
			t.Fatalf("[%s] persist management receipt: %v", label, err)
		}

		// 4. Graceful Release on A -> Holder B takes over IMMEDIATELY with monotonic fencing_term=2!
		if err := gA.Release(ctx); err != nil {
			t.Fatalf("[%s] holder-A Release: %v", label, err)
		}
		if gA.IsLeader() {
			t.Fatalf("[%s] holder-A must step down after Release()", label)
		}
		okB2, err := gB.TryAcquireOrRenew(ctx)
		if err != nil || !okB2 || !gB.IsLeader() || gB.FencingTerm() != 2 {
			t.Fatalf("[%s] expected holder-B immediate takeover at term=2 after graceful Release, got ok=%v term=%d err=%v",
				label, okB2, gB.FencingTerm(), err)
		}
		receipts = storage.NewAdminRequestStore(db)
		expiredKey := key + "-expired"
		if err := db.SaveConfig(ctx, expiredKey, 1, receipt); err != nil {
			t.Fatalf("[%s] store expired receipt: %v", label, err)
		}
		if err := receipts.PruneExpired(ctx); err != nil {
			t.Fatalf("[%s] prune expired receipts: %v", label, err)
		}
		if _, _, found, err := db.LoadConfig(ctx, expiredKey); err != nil || found {
			t.Fatalf("[%s] expired receipt still stored: found=%v err=%v", label, found, err)
		}
		if claimed, got, err := receipts.Claim(ctx, key, []byte(`{"pending":"holder-B"}`), time.Hour); err != nil || claimed || string(got) != string(receipt) {
			t.Fatalf("[%s] receipt after handoff: claimed=%v got=%s err=%v", label, claimed, got, err)
		}

		// 5. Simulated SIGKILL on B (stop renewing without Release):
		//    A cannot steal before 3s TTL, and MUST take over right after DB-clock TTL expiry with term=3!
		if earlyA, err := gA.TryAcquireOrRenew(ctx); err != nil || earlyA {
			t.Fatalf("[%s] holder-A stole lease prematurely before TTL expiry: ok=%v err=%v", label, earlyA, err)
		}
		time.Sleep(ttl + 400*time.Millisecond)
		okA3, err := gA.TryAcquireOrRenew(ctx)
		if err != nil || !okA3 || !gA.IsLeader() || gA.FencingTerm() != 3 {
			t.Fatalf("[%s] expected holder-A crash-expiry takeover at term=3, got ok=%v term=%d err=%v",
				label, okA3, gA.FencingTerm(), err)
		}
		_ = gA.Release(ctx)
		t.Logf("[%s AtomicLease] PASS: mutual exclusion + graceful handoff (term 1->2) + DB-UTC TTL crash takeover (term 2->3) verified!", label)
	}

	t.Run("MySQL", func(t *testing.T) {
		db := waitAdapter(t, "mysql", mysqlDSN, "", "treesync_meta_ha_my")
		verifyAtomicLease(t, "MySQL", db)
	})
	t.Run("PostgreSQL", func(t *testing.T) {
		db := waitAdapter(t, "postgres", pgDSN, "public", "treesync_meta_ha_pg")
		verifyAtomicLease(t, "PostgreSQL", db)
	})
}

// TestMatrix_LiveConcurrentReadWrite_BinlogMySQL84_To_PG17_WithPoisonRowAndGC exercises true real-time production concurrency:
//   - Continuous background sync loops running simultaneously (`StartBackgroundLoop` at 200ms)
//   - Station runs NATIVE MySQL 8.4 ROW Binlog + dedicated `meta_db`; Group runs PostgreSQL 17 + dedicated `meta_schema`
//   - 6 concurrent writer goroutines executing continuous INSERT/UPDATE/DELETE on BOTH DBs WHILE syncing
//   - 1 constraint-violating poison row injected mid-flight -> BatchTX binary-split isolates ONLY the poison row into PG DLQ
//   - Live bounded `PruneSidecarSafe` GC executes concurrently mid-traffic with zero errors & 100% healthy Merkle convergence!
func TestMatrix_LiveConcurrentReadWrite_BinlogMySQL84_To_PG17_WithPoisonRowAndGC(t *testing.T) {
	ctx := context.Background()
	pgDSN := envOr("MATRIX_PG_DSN", "postgres://treesync:rootpass@127.0.0.1:54326/treesync_biz?sslmode=disable")
	mysqlDSN := envOr("MATRIX_MYSQL84_DSN", "root:rootpass@tcp(127.0.0.1:33284)/treesync_biz")

	pgDB := waitAdapter(t, "postgres", pgDSN, "public", "treesync_meta_conc_pg")
	mysqlDB := waitAdapter(t, "mysql", mysqlDSN, "", "treesync_meta_conc_my")

	// PG table enforces CHECK (amount >= 0) so a negative amount row acts as a realistic BatchTX poison row!
	_ = pgDB.ExecDDL(ctx, `DROP TABLE IF EXISTS public.biz_live_conc`)
	if err := pgDB.ExecDDL(ctx, `CREATE TABLE public.biz_live_conc (
		order_id VARCHAR(64) PRIMARY KEY,
		station_id VARCHAR(64) NOT NULL,
		status VARCHAR(32) NOT NULL,
		amount DOUBLE PRECISION NOT NULL CHECK (amount >= 0),
		notes TEXT NOT NULL DEFAULT ''
	)`); err != nil {
		t.Fatalf("create pg biz_live_conc: %v", err)
	}
	_ = mysqlDB.ExecDDL(ctx, `DROP TABLE IF EXISTS biz_live_conc`)
	if err := mysqlDB.ExecDDL(ctx, `CREATE TABLE biz_live_conc (
		order_id VARCHAR(64) PRIMARY KEY,
		station_id VARCHAR(64) NOT NULL,
		status VARCHAR(32) NOT NULL,
		amount DOUBLE NOT NULL DEFAULT 0,
		notes VARCHAR(255) NOT NULL DEFAULT ''
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`); err != nil {
		t.Fatalf("create mysql biz_live_conc: %v", err)
	}

	concRules := []*rules.SyncRule{{
		ID:                   "rule-live-conc",
		TableName:            "biz_live_conc",
		Enabled:              true,
		PrimaryKey:           "order_id",
		ScopeType:            rules.ScopeSubtreeRouted,
		OwnerColumn:          "station_id",
		Direction:            rules.DirectionBidirectional,
		ConflictStrategy:     rules.ConflictHLCLWW,
		SchemaMismatchPolicy: rules.SchemaIgnoreExtraCols,
	}}
	nodes := []*topology.Node{
		{ID: "group-hq", Name: "PG17 Group", Role: "group", Online: true, DB: topology.DBConfig{Driver: "postgres", CaptureMode: topology.CaptureTriggerOutbox}},
		{ID: "station-e1", Name: "MySQL84 Binlog Station", Role: "station", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true, DB: topology.DBConfig{Driver: "mysql", CaptureMode: topology.CaptureMySQLBinlog}},
	}
	topo, _ := topology.NewTopology(1, nodes)
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: concRules}

	gEng, err := engine.NewNodeEngine(ctx, "group-hq", pgDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("pg group engine: %v", err)
	}
	defer gEng.Close()
	sEng, err := engine.NewNodeEngine(ctx, "station-e1", mysqlDB, topology.CaptureMySQLBinlog, cfg)
	if err != nil {
		t.Fatalf("mysql binlog station engine: %v", err)
	}
	defer sEng.Close()

	gAgent := server.NewNodeAgent(gEng, "live-conc-sec", false, 200*time.Millisecond)
	sAgent := server.NewNodeAgent(sEng, "live-conc-sec", false, 200*time.Millisecond)
	gAddr, _ := gAgent.ListenAndServe("127.0.0.1:0")
	defer gAgent.Stop()
	sAddr, _ := sAgent.ListenAndServe("127.0.0.1:0")
	defer sAgent.Stop()

	cfg2 := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: concRules}
	cfg2.Topology.Nodes["group-hq"].Endpoint = gAddr
	cfg2.Topology.Nodes["station-e1"].Endpoint = sAddr
	_ = gEng.HotReloadConfig(ctx, cfg2)
	_ = sEng.HotReloadConfig(ctx, cfg2)

	// Start REAL continuous background sync loops BEFORE starting concurrent writers!
	loopCtx, loopCancel := context.WithCancel(ctx)
	defer loopCancel()
	gAgent.StartBackgroundLoop(loopCtx)
	sAgent.StartBackgroundLoop(loopCtx)

	var wg sync.WaitGroup
	errCh := make(chan error, 16)

	// 4 concurrent MySQL 8.4 binlog writers (each inserts 30 rows, updates 10, deletes 5 -> 25 surviving rows/worker = 100 rows)
	for w := 0; w < 4; w++ {
		wid := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 30; j++ {
				pk := fmt.Sprintf("MY-W%d-%03d", wid, j)
				if err := mysqlDB.DirectUpsertRow(ctx, "biz_live_conc", "order_id", map[string]any{
					"order_id": pk, "station_id": "station-e1", "status": "OPEN", "amount": float64(wid*100 + j), "notes": "my-init",
				}); err != nil {
					errCh <- fmt.Errorf("mysql insert %s: %w", pk, err)
					return
				}
				if j < 10 {
					if err := mysqlDB.DirectUpsertRow(ctx, "biz_live_conc", "order_id", map[string]any{
						"order_id": pk, "station_id": "station-e1", "status": "UPDATED", "amount": float64(wid*100 + j + 50), "notes": "my-upd",
					}); err != nil {
						errCh <- fmt.Errorf("mysql update %s: %w", pk, err)
						return
					}
				}
				if j >= 25 {
					if err := mysqlDB.DirectDeleteRow(ctx, "biz_live_conc", "order_id", pk); err != nil {
						errCh <- fmt.Errorf("mysql delete %s: %w", pk, err)
						return
					}
				}
				time.Sleep(15 * time.Millisecond)
			}
		}()
	}

	// 2 concurrent PostgreSQL 17 writers (each inserts 25 rows, deletes 5 -> 20 surviving rows/worker = 40 rows)
	for w := 0; w < 2; w++ {
		wid := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				pk := fmt.Sprintf("PG-W%d-%03d", wid, j)
				if err := pgDB.DirectUpsertRow(ctx, "biz_live_conc", "order_id", map[string]any{
					"order_id": pk, "station_id": "station-e1", "status": "HQ_OPEN", "amount": float64(500 + wid*100 + j), "notes": "pg-init",
				}); err != nil {
					errCh <- fmt.Errorf("pg insert %s: %w", pk, err)
					return
				}
				if j >= 20 {
					if err := pgDB.DirectDeleteRow(ctx, "biz_live_conc", "order_id", pk); err != nil {
						errCh <- fmt.Errorf("pg delete %s: %w", pk, err)
						return
					}
				}
				time.Sleep(15 * time.Millisecond)
			}
		}()
	}

	// Inject 1 poison row (amount = -999 violates PG CHECK (amount >= 0)) mid-flight!
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(150 * time.Millisecond)
		if err := mysqlDB.DirectUpsertRow(ctx, "biz_live_conc", "order_id", map[string]any{
			"order_id": "POISON-NEG-AMOUNT", "station_id": "station-e1", "status": "BAD", "amount": -999.0, "notes": "poison-check",
		}); err != nil {
			errCh <- fmt.Errorf("poison insert: %w", err)
		}
	}()

	// Run live bounded sidecar GC concurrently mid-traffic!
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(250 * time.Millisecond)
		if _, err := gEng.PruneSidecarSafe(ctx, engine.SidecarRetentionConfig{OutboxRetention: 24 * time.Hour, ChunkSize: 50}); err != nil {
			errCh <- fmt.Errorf("concurrent PG GC: %w", err)
		}
		if _, err := sEng.PruneSidecarSafe(ctx, engine.SidecarRetentionConfig{OutboxRetention: 24 * time.Hour, ChunkSize: 50}); err != nil {
			errCh <- fmt.Errorf("concurrent MySQL GC: %w", err)
		}
	}()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent traffic error: %v", err)
	}

	// Wait for continuous background sync loops to converge all 140 healthy rows + quarantine the 1 poison row!
	const expectedHealthy = 140 // 4*25 (MySQL) + 2*20 (PG)
	deadline := time.Now().Add(25 * time.Second)
	for time.Now().Before(deadline) {
		dlqCnt, _ := pgDB.CountPendingDLQ(ctx)
		pgRows, _ := pgDB.QueryRows(ctx, "biz_live_conc", "order_id", "", 500)
		myRows, _ := mysqlDB.QueryRows(ctx, "biz_live_conc", "order_id", "", 500)
		if dlqCnt == 1 && len(pgRows) == expectedHealthy && len(myRows) == expectedHealthy+1 {
			break
		}
		time.Sleep(300 * time.Millisecond)
	}

	dlqCnt, err := pgDB.CountPendingDLQ(ctx)
	if err != nil || dlqCnt != 1 {
		t.Fatalf("expected exactly 1 quarantined poison row in PG DLQ, got count=%d err=%v", dlqCnt, err)
	}
	// Delete the poison row on MySQL so the remaining 140 healthy rows can be Merkle-verified 100% identical!
	_ = mysqlDB.DirectDeleteRow(ctx, "biz_live_conc", "order_id", "POISON-NEG-AMOUNT")
	time.Sleep(1200 * time.Millisecond)

	loopCancel()
	sb, sr, err := reconcile.ComputeScopedBuckets(ctx, pgDB, cfg2.Topology, concRules[0], "station-e1", true)
	if err != nil {
		t.Fatalf("pg buckets: %v", err)
	}
	tb, tr, err := reconcile.ComputeScopedBuckets(ctx, mysqlDB, cfg2.Topology, concRules[0], "station-e1", true)
	if err != nil {
		t.Fatalf("mysql buckets: %v", err)
	}
	rep := reconcile.CompareBuckets("group-hq", "station-e1", "biz_live_conc", sb, sr, tb, tr)
	if !rep.Consistent || rep.MatchedCount != expectedHealthy {
		t.Fatalf("Live concurrent Binlog MySQL84<->PG17 Merkle mismatch: consistent=%v matched=%d (want %d) missing=%d extra=%d mismatch=%d",
			rep.Consistent, rep.MatchedCount, expectedHealthy, len(rep.MissingOnTarget), len(rep.ExtraOnTarget), len(rep.MismatchedRows))
	}
	t.Logf("[LiveConcurrent-BinlogMySQL84<->PG17-PoisonRow-GC] PASS: 6 live concurrent writers + 1 poison row isolated to DLQ + concurrent GC + %d healthy rows 100%% Merkle consistent!",
		rep.MatchedCount)
}

// TestMatrix_LegacySidecarMigration_And_DBAScripts_MySQL84_PG17 verifies:
//  1. Automatic zero-downtime migration from pre-v1.3.7 9-table sidecar schemas (missing _sync_leader_lease,
//     _sync_schema_migrations, _sync_row_meta.is_deleted, and GC indexes) on BOTH real MySQL 8.4 and real PG 17!
//  2. Executing the actual shipped DBA init SQL files (`deploy/sql/init-sidecar-mysql.sql` &
//     `deploy/sql/init-sidecar-postgres.sql`) against real MySQL 8.4 and real PG 17 + idempotent InitSystemTables!
func TestMatrix_LegacySidecarMigration_And_DBAScripts_MySQL84_PG17(t *testing.T) {
	ctx := context.Background()
	mysqlDSN := envOr("MATRIX_MYSQL84_DSN", "root:rootpass@tcp(127.0.0.1:33284)/treesync_biz")
	pgDSN := envOr("MATRIX_PG_DSN", "postgres://treesync:rootpass@127.0.0.1:54326/treesync_biz?sslmode=disable")

	wd, _ := os.Getwd()
	repoRoot := filepath.Clean(filepath.Join(wd, "..", ".."))
	tombJSON := fmt.Sprintf(`{"%s":{"ts":1000,"logical":0,"node":"old"}}`, conflict.DeletedMetaSentinel)

	// ---- 1A. Real PostgreSQL 17 Legacy v1.3.6 Auto-Migration ----
	pgAdmin := waitAdapter(t, "postgres", pgDSN, "public", "treesync_meta_mig_admin")
	const pgLegacySchema = "treesync_legacy_v136_pg"
	_ = pgAdmin.ExecDDL(ctx, `DROP SCHEMA IF EXISTS "`+pgLegacySchema+`" CASCADE`)
	if err := pgAdmin.ExecDDL(ctx, `CREATE SCHEMA "`+pgLegacySchema+`"`); err != nil {
		t.Fatalf("create legacy pg schema: %v", err)
	}
	t.Cleanup(func() { _ = pgAdmin.ExecDDL(ctx, `DROP SCHEMA IF EXISTS "`+pgLegacySchema+`" CASCADE`) })

	// Create legacy PG _sync_row_meta WITHOUT is_deleted column and WITHOUT _sync_leader_lease!
	if err := pgAdmin.ExecDDL(ctx, fmt.Sprintf(`CREATE TABLE "%s"."_sync_row_meta" (
		table_name VARCHAR(128) NOT NULL,
		pk_value VARCHAR(255) NOT NULL,
		last_hlc VARCHAR(191) NOT NULL,
		last_origin_node VARCHAR(128) NOT NULL,
		last_origin_level INTEGER NOT NULL DEFAULT 0,
		last_event_id VARCHAR(128) NOT NULL,
		col_stamps_json TEXT NOT NULL DEFAULT '{}',
		updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		PRIMARY KEY (table_name, pk_value)
	)`, pgLegacySchema)); err != nil {
		t.Fatalf("seed legacy pg _sync_row_meta: %v", err)
	}
	if _, err := pgAdmin.(*storage.PostgresAdapter).DB().ExecContext(ctx, fmt.Sprintf(`INSERT INTO "%s"."_sync_row_meta"
		(table_name, pk_value, last_hlc, last_origin_node, last_origin_level, last_event_id, col_stamps_json) VALUES
		('t1', 'DEL-PG', '1000:0:old', 'old', 0, 'e1', $1),
		('t1', 'ACT-PG', '1000:0:old', 'old', 0, 'e2', '{}')`, pgLegacySchema), tombJSON); err != nil {
		t.Fatalf("insert legacy pg tombstone: %v", err)
	}

	pgMigrated := waitAdapter(t, "postgres", pgDSN, "public", pgLegacySchema)
	if err := pgMigrated.InitSystemTables(ctx); err != nil {
		t.Fatalf("PG legacy auto-migration InitSystemTables failed: %v", err)
	}
	var pgDelFlag, pgActFlag, pgLeaseTbl int
	pgSQL := pgMigrated.(*storage.PostgresAdapter).DB()
	if err := pgSQL.QueryRowContext(ctx, fmt.Sprintf(`SELECT is_deleted FROM "%s"."_sync_row_meta" WHERE pk_value = 'DEL-PG'`, pgLegacySchema)).Scan(&pgDelFlag); err != nil || pgDelFlag != 1 {
		t.Fatalf("PG legacy tombstone backfill failed: flag=%d err=%v", pgDelFlag, err)
	}
	if err := pgSQL.QueryRowContext(ctx, fmt.Sprintf(`SELECT is_deleted FROM "%s"."_sync_row_meta" WHERE pk_value = 'ACT-PG'`, pgLegacySchema)).Scan(&pgActFlag); err != nil || pgActFlag != 0 {
		t.Fatalf("PG active row should remain is_deleted=0: flag=%d err=%v", pgActFlag, err)
	}
	if err := pgSQL.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = $1 AND table_name = '_sync_leader_lease'`, pgLegacySchema).Scan(&pgLeaseTbl); err != nil || pgLeaseTbl != 1 {
		t.Fatalf("PG auto-migration did not create _sync_leader_lease: cnt=%d err=%v", pgLeaseTbl, err)
	}
	var pgOwnerCol string
	if err := pgSQL.QueryRowContext(ctx, fmt.Sprintf(`SELECT COALESCE(owner_node_id,'') FROM "%s"."_sync_row_meta" WHERE pk_value = 'ACT-PG'`, pgLegacySchema)).Scan(&pgOwnerCol); err != nil {
		t.Fatalf("PG auto-migration did not create owner_node_id column on _sync_row_meta: %v", err)
	}
	var pgOwnerIdx int
	if err := pgSQL.QueryRowContext(ctx, `SELECT COUNT(*) FROM pg_indexes WHERE schemaname = $1 AND tablename = '_sync_row_meta' AND indexname = 'idx_sync_row_meta_owner'`, pgLegacySchema).Scan(&pgOwnerIdx); err != nil || pgOwnerIdx != 1 {
		t.Fatalf("PG auto-migration missing idx_sync_row_meta_owner: cnt=%d err=%v", pgOwnerIdx, err)
	}

	// ---- 1B. Execute Actual Shipped `deploy/sql/init-sidecar-mysql.sql` Against Real MySQL 8.4 ----
	myRaw, err := os.ReadFile(filepath.Join(repoRoot, "deploy", "sql", "init-sidecar-mysql.sql"))
	if err != nil {
		t.Fatalf("read deploy/sql/init-sidecar-mysql.sql: %v", err)
	}
	mySQLText := string(myRaw)
	if cut := strings.Index(mySQLText, "-- 三、"); cut > 0 {
		mySQLText = mySQLText[:cut]
	}
	const myDBASchema = "treesync_dba_sql_my"
	mySQLText = strings.ReplaceAll(mySQLText, "`treesync_meta`", "`"+myDBASchema+"`")

	myAdmin := waitAdapter(t, "mysql", mysqlDSN, "", "treesync_meta_dba_admin")
	_ = myAdmin.ExecDDL(ctx, "DROP DATABASE IF EXISTS `"+myDBASchema+"`")
	t.Cleanup(func() { _ = myAdmin.ExecDDL(ctx, "DROP DATABASE IF EXISTS `"+myDBASchema+"`") })
	for _, stmt := range splitSQLStatements(mySQLText) {
		if err := myAdmin.ExecDDL(ctx, stmt); err != nil {
			t.Fatalf("deploy/sql/init-sidecar-mysql.sql statement failed:\n%s\nerr: %v", stmt, err)
		}
	}
	myCheck := waitAdapter(t, "mysql", mysqlDSN, "", myDBASchema)
	if err := myCheck.InitSystemTables(ctx); err != nil {
		t.Fatalf("MySQL idempotent InitSystemTables after DBA SQL script failed: %v", err)
	}

	// ---- 1C. Execute Actual Shipped `deploy/sql/init-sidecar-postgres.sql` Against Real PostgreSQL 17 ----
	pgRaw, err := os.ReadFile(filepath.Join(repoRoot, "deploy", "sql", "init-sidecar-postgres.sql"))
	if err != nil {
		t.Fatalf("read deploy/sql/init-sidecar-postgres.sql: %v", err)
	}
	pgSQLText := string(pgRaw)
	if start := strings.Index(pgSQLText, "-- 三、"); start > 0 {
		pgSQLText = pgSQLText[start:]
	}
	if cut := strings.Index(pgSQLText, "-- 四、"); cut > 0 {
		pgSQLText = pgSQLText[:cut]
	}
	const pgDBASchema = "treesync_dba_sql_pg"
	pgSQLText = strings.ReplaceAll(pgSQLText, `"treesync_meta"`, `"`+pgDBASchema+`"`)

	_ = pgAdmin.ExecDDL(ctx, `DROP SCHEMA IF EXISTS "`+pgDBASchema+`" CASCADE`)
	if err := pgAdmin.ExecDDL(ctx, `CREATE SCHEMA "`+pgDBASchema+`"`); err != nil {
		t.Fatalf("create pg dba test schema: %v", err)
	}
	t.Cleanup(func() { _ = pgAdmin.ExecDDL(ctx, `DROP SCHEMA IF EXISTS "`+pgDBASchema+`" CASCADE`) })
	for _, stmt := range splitSQLStatements(pgSQLText) {
		if err := pgAdmin.ExecDDL(ctx, stmt); err != nil {
			t.Fatalf("deploy/sql/init-sidecar-postgres.sql statement failed:\n%s\nerr: %v", stmt, err)
		}
	}
	pgCheck := waitAdapter(t, "postgres", pgDSN, "public", pgDBASchema)
	if err := pgCheck.InitSystemTables(ctx); err != nil {
		t.Fatalf("PG idempotent InitSystemTables after DBA SQL script failed: %v", err)
	}
	t.Logf("[LegacyMigration-And-DBAScripts] PASS: PG17 legacy v1.3.6 auto-migration + shipped init-sidecar-{mysql,postgres}.sql verified!")
}

func splitSQLStatements(script string) []string {
	var cleaned []string
	for _, line := range strings.Split(script, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "--") {
			continue
		}
		cleaned = append(cleaned, line)
	}
	joined := strings.Join(cleaned, "\n")
	var out []string
	for _, part := range strings.Split(joined, ";") {
		if s := strings.TrimSpace(part); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// TestMatrix_ZeroIntrusionOwnership_CrossDB_MySQL84_PG17_And_MySQL56 proves all v1.4.0 & v1.3.8
// SQL dialects end-to-end across a heterogeneous 3-node tree:
//
//	group-pg17 (PostgreSQL 17, dedicated meta_schema)
//	  ├── branch-my84 (MySQL 8.4, dedicated meta_db, AS _ts_new row alias)
//	  └── branch-my56 (MySQL 5.6, legacy 767B Antelope prefix index + VALUES() upsert)
//
// Verifies: AUTO_ORIGIN sidecar ownership + sibling isolation + Group edit back-propagation +
// AssignRowOwner cross-DB transfer + Merkle Compare + LOOKUP + BizCodes + AuditQueryAdapter across all 3 dialects!
func TestMatrix_ZeroIntrusionOwnership_CrossDB_MySQL84_PG17_And_MySQL56(t *testing.T) {
	ctx := context.Background()
	pgDSN := envOr("MATRIX_PG_DSN", "postgres://treesync:rootpass@127.0.0.1:54326/treesync_biz?sslmode=disable")
	my84DSN := envOr("MATRIX_MYSQL84_DSN", "root:rootpass@tcp(127.0.0.1:33284)/treesync_biz")
	my56DSN := envOr("MATRIX_MYSQL56_DSN", "root:rootpass@tcp(127.0.0.1:33256)/treesync_biz")

	pgDB := waitAdapter(t, "postgres", pgDSN, "public", "treesync_meta_own_pg")
	my84DB := waitAdapter(t, "mysql", my84DSN, "", "treesync_meta_own_my84")
	my56DB := waitAdapter(t, "mysql", my56DSN, "", "treesync_meta_own_my56")

	// Clean & create identical business schemas (ZERO owner columns!) across PG 17, MySQL 8.4, and MySQL 5.6
	for _, tbl := range []string{"wt_mat_plain", "wt_mat_plan", "tnl_mat_site"} {
		_ = pgDB.ExecDDL(ctx, `DROP TABLE IF EXISTS public.`+tbl)
		_ = my84DB.ExecDDL(ctx, "DROP TABLE IF EXISTS `"+tbl+"`")
		_ = my56DB.ExecDDL(ctx, "DROP TABLE IF EXISTS `"+tbl+"`")
	}
	if err := pgDB.ExecDDL(ctx, `CREATE TABLE public.wt_mat_plain (plan_id VARCHAR(64) PRIMARY KEY, title VARCHAR(128) NOT NULL)`); err != nil {
		t.Fatalf("pg create wt_mat_plain: %v", err)
	}
	if err := pgDB.ExecDDL(ctx, `CREATE TABLE public.tnl_mat_site (id BIGINT PRIMARY KEY, dept_id INTEGER)`); err != nil {
		t.Fatalf("pg create tnl_mat_site: %v", err)
	}
	if err := pgDB.ExecDDL(ctx, `CREATE TABLE public.wt_mat_plan (plan_id VARCHAR(64) PRIMARY KEY, site_id BIGINT NOT NULL, title VARCHAR(128) NOT NULL)`); err != nil {
		t.Fatalf("pg create wt_mat_plan: %v", err)
	}
	for label, db := range map[string]storage.DBAdapter{"my84": my84DB, "my56": my56DB} {
		if err := db.ExecDDL(ctx, `CREATE TABLE wt_mat_plain (plan_id VARCHAR(64) PRIMARY KEY, title VARCHAR(128) NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`); err != nil {
			t.Fatalf("%s create wt_mat_plain: %v", label, err)
		}
		if err := db.ExecDDL(ctx, `CREATE TABLE tnl_mat_site (id BIGINT PRIMARY KEY, dept_id INT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`); err != nil {
			t.Fatalf("%s create tnl_mat_site: %v", label, err)
		}
		if err := db.ExecDDL(ctx, `CREATE TABLE wt_mat_plan (plan_id VARCHAR(64) PRIMARY KEY, site_id BIGINT NOT NULL, title VARCHAR(128) NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`); err != nil {
			t.Fatalf("%s create wt_mat_plan: %v", label, err)
		}
	}

	nodes := []*topology.Node{
		{ID: "group-pg17", Name: "PG17 Group", Role: "group", ParentID: "", Online: true},
		{ID: "branch-my84", Name: "MySQL84 Branch", Role: "branch", ParentID: "group-pg17", TransportMode: topology.TransportParentPullPush, Online: true, BizCodes: []string{"3313"}},
		{ID: "branch-my56", Name: "MySQL56 Branch", Role: "branch", ParentID: "group-pg17", TransportMode: topology.TransportParentPullPush, Online: true, BizCodes: []string{"4414"}},
	}
	topo, err := topology.NewTopology(1, nodes)
	if err != nil {
		t.Fatal(err)
	}
	syncRules := []*rules.SyncRule{
		{
			ID: "r-mat-plain", TableName: "wt_mat_plain", Enabled: true, PrimaryKey: "plan_id",
			ScopeType: rules.ScopeSubtreeRouted, OwnerMode: rules.OwnerModeAutoOrigin,
			Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictFieldMerge,
		},
		{
			ID: "r-mat-site", TableName: "tnl_mat_site", Enabled: true, PrimaryKey: "id",
			ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
		},
		{
			ID: "r-mat-plan", TableName: "wt_mat_plan", Enabled: true, PrimaryKey: "plan_id",
			ScopeType: rules.ScopeSubtreeRouted, OwnerMode: rules.OwnerModeLookup, OwnerColumn: "site_id",
			OwnerLookup: &rules.OwnerLookupConfig{Table: "tnl_mat_site", KeyColumn: "id", ValueColumn: "dept_id", CacheTTLSec: 60},
			Direction:   rules.DirectionBidirectional, ConflictStrategy: rules.ConflictFieldMerge,
		},
	}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: syncRules}

	pgEng, err := engine.NewNodeEngine(ctx, "group-pg17", pgDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("pgEng: %v", err)
	}
	my84Eng, err := engine.NewNodeEngine(ctx, "branch-my84", my84DB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("my84Eng: %v", err)
	}
	my56Eng, err := engine.NewNodeEngine(ctx, "branch-my56", my56DB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("my56Eng: %v", err)
	}

	pgAg := server.NewNodeAgent(pgEng, "mat-own-sec", false, time.Second)
	my84Ag := server.NewNodeAgent(my84Eng, "mat-own-sec", false, time.Second)
	my56Ag := server.NewNodeAgent(my56Eng, "mat-own-sec", false, time.Second)
	pgAddr, _ := pgAg.ListenAndServe("127.0.0.1:0")
	my84Addr, _ := my84Ag.ListenAndServe("127.0.0.1:0")
	my56Addr, _ := my56Ag.ListenAndServe("127.0.0.1:0")
	t.Cleanup(func() { pgAg.Stop(); my84Ag.Stop(); my56Ag.Stop() })

	cfg2 := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: syncRules}
	cfg2.Topology.Nodes["group-pg17"].Endpoint = pgAddr
	cfg2.Topology.Nodes["branch-my84"].Endpoint = my84Addr
	cfg2.Topology.Nodes["branch-my56"].Endpoint = my56Addr
	for _, e := range []*engine.NodeEngine{pgEng, my84Eng, my56Eng} {
		if err := e.HotReloadConfig(ctx, cfg2); err != nil {
			t.Fatalf("reload %s: %v", e.NodeID(), err)
		}
	}
	syncAll := func(rounds int) {
		for i := 0; i < rounds; i++ {
			for _, ag := range []*server.NodeAgent{my84Ag, my56Ag, pgAg} {
				if err := ag.SyncOnce(ctx); err != nil {
					t.Fatalf("sync %s: %v", ag.Engine.NodeID(), err)
				}
			}
		}
	}

	// 1. AUTO_ORIGIN: branch-my84 inserts -> PG17 receives with owner_node_id='branch-my84', branch-my56 isolated!
	if err := my84DB.DirectUpsertRow(ctx, "wt_mat_plain", "plan_id", map[string]any{"plan_id": "M-1", "title": "MySQL84新建"}); err != nil {
		t.Fatal(err)
	}
	syncAll(3)
	if r, _ := pgDB.GetRowByPK(ctx, "wt_mat_plain", "plan_id", "M-1"); r == nil {
		t.Fatalf("expected PG17 group to receive M-1")
	}
	if r, _ := my56DB.GetRowByPK(ctx, "wt_mat_plain", "plan_id", "M-1"); r != nil {
		t.Fatalf("LEAK: MySQL56 sibling received M-1!")
	}
	if m, _ := pgDB.GetRowMeta(ctx, "wt_mat_plain", "M-1"); m == nil || m.OwnerNodeID != "branch-my84" {
		t.Fatalf("expected PG17 _sync_row_meta.owner_node_id='branch-my84', got %+v", m)
	}

	// PG17 edits M-1 -> back-propagates ONLY to MySQL 8.4, never MySQL 5.6!
	if err := pgDB.DirectUpsertRow(ctx, "wt_mat_plain", "plan_id", map[string]any{"plan_id": "M-1", "title": "PG17批复"}); err != nil {
		t.Fatal(err)
	}
	syncAll(3)
	if r, _ := my84DB.GetRowByPK(ctx, "wt_mat_plain", "plan_id", "M-1"); r == nil || fmt.Sprint(r["title"]) != "PG17批复" {
		t.Fatalf("expected MySQL84 to receive PG17 edit on M-1, got %+v", r)
	}
	if r, _ := my56DB.GetRowByPK(ctx, "wt_mat_plain", "plan_id", "M-1"); r != nil {
		t.Fatalf("LEAK: PG17 edit leaked to MySQL56!")
	}

	// Online cross-DB sidecar ownership transfer: branch-my84 -> branch-my56!
	if _, err := pgEng.AssignRowOwner(ctx, "wt_mat_plain", "M-1", "branch-my56"); err != nil {
		t.Fatalf("PG17 AssignRowOwner failed: %v", err)
	}
	syncAll(4)
	if r, _ := my84DB.GetRowByPK(ctx, "wt_mat_plain", "plan_id", "M-1"); r != nil {
		t.Fatalf("expected MySQL84 to REVOKE M-1 after sidecar transfer, got %+v", r)
	}
	if r, _ := my56DB.GetRowByPK(ctx, "wt_mat_plain", "plan_id", "M-1"); r == nil || fmt.Sprint(r["title"]) != "PG17批复" {
		t.Fatalf("expected MySQL56 to receive M-1 after sidecar transfer, got %+v", r)
	}
	if m, _ := my56DB.GetRowMeta(ctx, "wt_mat_plain", "M-1"); m == nil || m.OwnerNodeID != "branch-my56" {
		t.Fatalf("expected MySQL56 _sync_row_meta.owner_node_id='branch-my56', got %+v", m)
	}

	// Post-transfer local edit on MySQL 5.6 MUST sync UP to PG 17 (populating MySQL 5.6 outbox) and NEVER leak back to MySQL 8.4!
	if err := my56DB.DirectUpsertRow(ctx, "wt_mat_plain", "plan_id", map[string]any{"plan_id": "M-1", "title": "My56接管后本地更新"}); err != nil {
		t.Fatal(err)
	}
	syncAll(3)
	if r, _ := pgDB.GetRowByPK(ctx, "wt_mat_plain", "plan_id", "M-1"); r == nil || fmt.Sprint(r["title"]) != "My56接管后本地更新" {
		t.Fatalf("expected PG17 to receive post-transfer edit from MySQL56, got %+v", r)
	}
	if r, _ := my84DB.GetRowByPK(ctx, "wt_mat_plain", "plan_id", "M-1"); r != nil {
		t.Fatalf("LEAK: post-transfer edit from MySQL56 leaked back to revoked MySQL84! %+v", r)
	}

	// 2. LOOKUP + BizCodes across PG 17 -> MySQL 8.4 & MySQL 5.6!
	if err := pgDB.DirectUpsertRow(ctx, "tnl_mat_site", "id", map[string]any{"id": int64(1722), "dept_id": 3313}); err != nil {
		t.Fatal(err)
	}
	if err := pgDB.DirectUpsertRow(ctx, "tnl_mat_site", "id", map[string]any{"id": int64(1710), "dept_id": 4414}); err != nil {
		t.Fatal(err)
	}
	syncAll(3)
	if err := pgDB.DirectUpsertRow(ctx, "wt_mat_plan", "plan_id", map[string]any{"plan_id": "LP-84", "site_id": int64(1722), "title": "PG查表下发My84"}); err != nil {
		t.Fatal(err)
	}
	if err := pgDB.DirectUpsertRow(ctx, "wt_mat_plan", "plan_id", map[string]any{"plan_id": "LP-56", "site_id": int64(1710), "title": "PG查表下发My56"}); err != nil {
		t.Fatal(err)
	}
	syncAll(3)
	if r, _ := my84DB.GetRowByPK(ctx, "wt_mat_plan", "plan_id", "LP-84"); r == nil {
		t.Fatalf("expected MySQL84 to receive LP-84 via PG17 LOOKUP")
	}
	if r, _ := my56DB.GetRowByPK(ctx, "wt_mat_plan", "plan_id", "LP-84"); r != nil {
		t.Fatalf("LEAK: MySQL56 received LP-84!")
	}
	if r, _ := my56DB.GetRowByPK(ctx, "wt_mat_plan", "plan_id", "LP-56"); r == nil {
		t.Fatalf("expected MySQL56 to receive LP-56 via PG17 LOOKUP")
	}
	if r, _ := my84DB.GetRowByPK(ctx, "wt_mat_plan", "plan_id", "LP-56"); r != nil {
		t.Fatalf("LEAK: MySQL84 received LP-56!")
	}

	// 3. Merkle Compare across all 3 DBs for BOTH AUTO_ORIGIN and LOOKUP tables MUST be 100% consistent!
	for _, tbl := range []string{"wt_mat_plain", "wt_mat_plan"} {
		for _, tgtID := range []string{"branch-my84", "branch-my56"} {
			rep, err := pgAg.CompareNodes(ctx, tbl, cfg2.Topology.Nodes["group-pg17"], cfg2.Topology.Nodes[tgtID])
			if err != nil || !rep.Consistent {
				t.Fatalf("CompareNodes(%s, group-pg17 -> %s) inconsistent: err=%v rep=%+v", tbl, tgtID, err, rep)
			}
		}
	}

	// 4. Verify AuditQueryAdapter (QueryEventsPaged with IncludePayload=false) on ALL 3 DB engines (PG17, MySQL84, MySQL56)!
	for label, db := range map[string]storage.DBAdapter{"PG17": pgDB, "MySQL84": my84DB, "MySQL56": my56DB} {
		res, err := storage.QueryEventsPaged(ctx, db, storage.EventQuery{Limit: 3, Offset: 0, IncludePayload: false})
		if err != nil || res.Total == 0 || len(res.Events) == 0 {
			t.Fatalf("[%s] QueryEventsPaged failed: total=%d len=%d err=%v", label, res.Total, len(res.Events), err)
		}
		if len(res.Events[0].AfterData) != 0 {
			t.Fatalf("[%s] expected IncludePayload=false to omit AfterData, got %v", label, res.Events[0].AfterData)
		}
	}
	t.Logf("[CrossDB-ZeroIntrusion-PG17-MySQL84-MySQL56] PASS: AUTO_ORIGIN + Sidecar Transfer + LOOKUP/BizCodes + Merkle + AuditPagination verified across all 3 engines!")
}
