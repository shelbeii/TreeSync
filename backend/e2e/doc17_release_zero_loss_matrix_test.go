//go:build dbmatrix

package e2e

import (
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/cluster"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func doc17AllocPortAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("alloc ephemeral tcp port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func doc17EnsureMySQLTableAndResetMeta(t *testing.T, ctx context.Context, dsn, metaDB string, createDDLs ...string) storage.DBAdapter {
	t.Helper()
	admin := waitAdapter(t, "mysql", dsn, "", "")
	raw := doc16RawDB(t, admin)
	if metaDB != "" {
		if _, err := raw.ExecContext(ctx, "DROP DATABASE IF EXISTS `"+metaDB+"`"); err != nil {
			t.Fatalf("drop old meta db %s: %v", metaDB, err)
		}
		if _, err := raw.ExecContext(ctx, "CREATE DATABASE `"+metaDB+"` DEFAULT CHARSET utf8mb4"); err != nil {
			t.Fatalf("create meta db %s: %v", metaDB, err)
		}
	}
	for _, ddl := range createDDLs {
		if _, err := raw.ExecContext(ctx, ddl); err != nil {
			t.Fatalf("exec ddl (%s): %v", ddl, err)
		}
	}
	return admin
}

// TestMatrix_Doc17_ReleaseZeroLoss_RollingRestartAndGuards_MySQL84_MySQL80_MySQL57 verifies TS-DOC-17
// release hardening against real MySQL 8.4 (group-hq) <-> MySQL 8.0 (branch-smx, reverse_ws_tunnel)
// <-> MySQL 5.7 (station-s1, direct_push_pull + allow_direct_failover) with dedicated meta_db:
//   - REL-01: Standalone cluster.Manager.Close() rolling restart across all 3 real MySQL nodes while
//     business writes continue on both restarting and surviving MySQL instances -> 0 lost rows, 0 DLQ,
//     100% 16-bucket Merkle convergence.
//   - REL-02: trigger_outbox startup with rules=[] pauses _sync_raw_capture draining and preserves real
//     MySQL trigger writes until cluster rules arrive; active rules distinguish disabled vs orphan trigger tables.
//   - REL-03: IGNORE_EXTRA_COLS increments SchemaExtraColsDroppedTotal on real MySQL 8.0 target missing
//     a newly added column, then auto-recovers within 3s (<< 30s schemaCacheTTL) after target ALTER TABLE ADD COLUMN.
func TestMatrix_Doc17_ReleaseZeroLoss_RollingRestartAndGuards_MySQL84_MySQL80_MySQL57(t *testing.T) {
	ctx := context.Background()
	dsn84 := envOr("MATRIX_MYSQL84_DSN", "root:rootpass@tcp(127.0.0.1:33284)/treesync_biz")
	dsn80 := envOr("MATRIX_MYSQL80_DSN", "root:rootpass@tcp(127.0.0.1:33280)/treesync_biz")
	dsn57 := envOr("MATRIX_MYSQL57_DSN", "root:rootpass@tcp(127.0.0.1:33257)/treesync_biz")

	const (
		tblRolling   = "doc17_rolling_biz"
		tblEmptyRule = "doc17_empty_rule_tbl"
		tblOrphan    = "doc17_orphan_tbl"
		metaHQ       = "doc17_meta_hq"
		metaBR       = "doc17_meta_br"
		metaST       = "doc17_meta_st"
		metaEmpty    = "doc17_meta_empty"
	)

	createRollingDDL := fmt.Sprintf(`CREATE TABLE %s (
		id VARCHAR(64) PRIMARY KEY,
		station_id VARCHAR(64) NOT NULL,
		title VARCHAR(255) NOT NULL,
		val INT NOT NULL DEFAULT 0
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`, tblRolling)

	// Separate business connections simulate external application writes independent of TreeSync lifecycle.
	bizHQ := doc17EnsureMySQLTableAndResetMeta(t, ctx, dsn84, metaHQ, "DROP TABLE IF EXISTS `"+tblRolling+"`", createRollingDDL)
	bizBR := doc17EnsureMySQLTableAndResetMeta(t, ctx, dsn80, metaBR, "DROP TABLE IF EXISTS `"+tblRolling+"`", createRollingDDL)
	bizST := doc17EnsureMySQLTableAndResetMeta(t, ctx, dsn57, metaST, "DROP TABLE IF EXISTS `"+tblRolling+"`", createRollingDDL)
	doc16DropMySQLTablesAndMeta(t, bizHQ, metaHQ, tblRolling)
	doc16DropMySQLTablesAndMeta(t, bizBR, metaBR, tblRolling)
	doc16DropMySQLTablesAndMeta(t, bizST, metaST, tblRolling)

	addrHQ := doc17AllocPortAddr(t)
	addrBR := doc17AllocPortAddr(t)
	addrST := doc17AllocPortAddr(t)

	buildCfg := func(ver int64) *model.ClusterConfig {
		topo, err := topology.NewTopology(ver, []*topology.Node{
			{
				ID: "group-hq", Name: "Group HQ (MySQL 8.4)", Role: "group", ParentID: "",
				Endpoint: "http://" + addrHQ, Online: true,
				DB: topology.DBConfig{Driver: "mysql", DSN: dsn84, MetaDB: metaHQ, CaptureMode: topology.CaptureTriggerOutbox},
			},
			{
				ID: "branch-smx", Name: "Branch SMX (MySQL 8.0)", Role: "branch", ParentID: "group-hq",
				Endpoint: "http://" + addrBR, TransportMode: topology.TransportReverseWSTunnel, Online: true,
				DB: topology.DBConfig{Driver: "mysql", DSN: dsn80, MetaDB: metaBR, CaptureMode: topology.CaptureTriggerOutbox},
			},
			{
				ID: "station-s1", Name: "Station S1 (MySQL 5.7)", Role: "station", ParentID: "branch-smx",
				Endpoint: "http://" + addrST, TransportMode: topology.TransportDirectPushPull, AllowDirectFailover: true, Online: true,
				DB: topology.DBConfig{Driver: "mysql", DSN: dsn57, MetaDB: metaST, CaptureMode: topology.CaptureTriggerOutbox},
			},
		})
		if err != nil {
			t.Fatalf("NewTopology: %v", err)
		}
		return &model.ClusterConfig{
			Version:  ver,
			Topology: topo,
			Rules: []*rules.SyncRule{
				{
					ID:                   "rule-doc17-rolling",
					Name:                 "Doc17 Rolling Release Biz",
					TableName:            tblRolling,
					Enabled:              true,
					PrimaryKey:           "id",
					ScopeType:            rules.ScopeSubtreeRouted,
					OwnerColumn:          "station_id",
					Direction:            rules.DirectionBidirectional,
					ConflictStrategy:     rules.ConflictFieldMerge,
					SchemaMismatchPolicy: rules.SchemaIgnoreExtraCols,
				},
			},
		}
	}

	type nodeSpec struct {
		id     string
		dsn    string
		metaDB string
		addr   string
		bizDB  storage.DBAdapter
	}
	specs := map[string]nodeSpec{
		"group-hq":   {id: "group-hq", dsn: dsn84, metaDB: metaHQ, addr: addrHQ, bizDB: bizHQ},
		"branch-smx": {id: "branch-smx", dsn: dsn80, metaDB: metaBR, addr: addrBR, bizDB: bizBR},
		"station-s1": {id: "station-s1", dsn: dsn57, metaDB: metaST, addr: addrST, bizDB: bizST},
	}

	type liveProc struct {
		mgr   *cluster.Manager
		agent *server.NodeAgent
		eng   *engine.NodeEngine
	}
	live := make(map[string]*liveProc, 3)

	const secret = "doc17-real-mysql-secret"
	startNode := func(id string, fallbackVer int64) *liveProc {
		sp := specs[id]
		db, err := storage.OpenAdapterWithConfig("mysql", sp.dsn, "", sp.metaDB)
		if err != nil {
			t.Fatalf("open mysql adapter for %s: %v", id, err)
		}
		resolvedCfg, _ := engine.ResolveStartupConfig(ctx, id, db, buildCfg(fallbackVer))
		eng, err := engine.NewNodeEngine(ctx, id, db, topology.CaptureTriggerOutbox, resolvedCfg)
		if err != nil {
			_ = db.Close()
			t.Fatalf("NewNodeEngine(%s): %v", id, err)
		}
		ag := server.NewNodeAgent(eng, secret, true, 120*time.Millisecond)
		if _, err := ag.ListenAndServe(sp.addr); err != nil {
			_ = eng.Close()
			_ = db.Close()
			t.Fatalf("ListenAndServe(%s, %s): %v", id, sp.addr, err)
		}
		mgr := cluster.NewStandaloneManager(ag, resolvedCfg)
		proc := &liveProc{mgr: mgr, agent: ag, eng: eng}
		live[id] = proc
		return proc
	}

	t.Cleanup(func() {
		for _, p := range live {
			if p != nil && p.mgr != nil {
				p.mgr.Close()
			}
		}
	})

	startNode("group-hq", 1)
	startNode("branch-smx", 1)
	startNode("station-s1", 1)

	insertBizRow := func(id string, rowID, title string, val int) {
		raw := doc16RawDB(t, specs[id].bizDB)
		if _, err := raw.ExecContext(ctx,
			fmt.Sprintf("INSERT INTO `%s` (id, station_id, title, val) VALUES (?, 'station-s1', ?, ?)", tblRolling),
			rowID, title, val,
		); err != nil {
			t.Fatalf("business INSERT on %s (%s): %v", id, rowID, err)
		}
	}

	// Phase A: Baseline writes + sequential rolling restart (group-hq -> branch-smx -> station-s1)
	// with live business writes hitting BOTH the stopped MySQL database and surviving MySQL databases.
	insertBizRow("group-hq", "BASE-HQ-1", "baseline-hq", 1)
	insertBizRow("branch-smx", "BASE-BR-1", "baseline-br", 2)
	insertBizRow("station-s1", "BASE-ST-1", "baseline-st", 3)

	waitConverged := func(expectedCount int) {
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			okAll := true
			for _, id := range []string{"group-hq", "branch-smx", "station-s1"} {
				rows, err := specs[id].bizDB.QueryRows(ctx, tblRolling, "id", "", 100)
				if err != nil || len(rows) != expectedCount {
					okAll = false
					break
				}
			}
			if okAll {
				return
			}
			time.Sleep(150 * time.Millisecond)
		}
		for _, id := range []string{"group-hq", "branch-smx", "station-s1"} {
			rows, _ := specs[id].bizDB.QueryRows(ctx, tblRolling, "id", "", 100)
			t.Logf("convergence check: node=%s rows=%d expected=%d", id, len(rows), expectedCount)
		}
		t.Fatalf("3-node MySQL cluster did not converge to %d rows before timeout", expectedCount)
	}
	waitConverged(3)

	expectedTotal := 3
	for idx, targetID := range []string{"group-hq", "branch-smx", "station-s1"} {
		// Trigger an active sync and close cleanly via Manager.Close() (REL-01 graceful drain)
		live[targetID].mgr.Close()
		live[targetID] = nil

		// Write directly to the DOWN node's MySQL (trigger stays installed in MySQL!)
		// AND to a surviving node's MySQL while targetID is completely offline.
		insertBizRow(targetID, fmt.Sprintf("DOWN-%d-SELF-1", idx), "written-while-down", 100+idx)
		insertBizRow(targetID, fmt.Sprintf("DOWN-%d-SELF-2", idx), "written-while-down-2", 200+idx)
		peerID := "station-s1"
		if targetID == "station-s1" {
			peerID = "group-hq"
		}
		insertBizRow(peerID, fmt.Sprintf("DOWN-%d-PEER-1", idx), "peer-written-while-down", 300+idx)
		expectedTotal += 3

		// Also update an existing row on the down node during restart downtime
		rawDown := doc16RawDB(t, specs[targetID].bizDB)
		if _, err := rawDown.ExecContext(ctx,
			fmt.Sprintf("UPDATE `%s` SET title = ? WHERE id = ?", tblRolling),
			fmt.Sprintf("updated-during-restart-%d", idx), "BASE-ST-1",
		); err != nil {
			t.Fatalf("business UPDATE on stopped node %s: %v", targetID, err)
		}

		// Restart targetID with the same config version (restores persisted cluster_config & HLC floor)
		startNode(targetID, 1)
		waitConverged(expectedTotal)
	}

	// Verify 100% 16-bucket Merkle consistency, 0 DLQ, 0 history gaps across real MySQL 8.4 / 8.0 / 5.7
	hqAgent := live["group-hq"].agent
	cfgNow := hqAgent.Engine.Config()
	for _, peerID := range []string{"branch-smx", "station-s1"} {
		peerNode, _ := cfgNow.Topology.Get(peerID)
		rep, err := hqAgent.CompareWithTarget(ctx, tblRolling, peerNode)
		if err != nil {
			t.Fatalf("CompareWithTarget(%s): %v", peerID, err)
		}
		if !rep.Consistent {
			t.Fatalf("Merkle drift between group-hq (MySQL 8.4) and %s after rolling restart: missing=%d extra=%d mismatch=%d",
				peerID, len(rep.MissingOnTarget), len(rep.ExtraOnTarget), len(rep.MismatchedRows))
		}
	}
	for _, id := range []string{"group-hq", "branch-smx", "station-s1"} {
		st := live[id].eng.RuntimeStats(ctx)
		if st.PendingDLQ != 0 || st.OpenHistoryGaps != 0 {
			t.Fatalf("node %s unexpected errors after rolling restart: dlq=%d gaps=%d", id, st.PendingDLQ, st.OpenHistoryGaps)
		}
	}

	// Phase C (REL-03): IGNORE_EXTRA_COLS dropped-column metric + 3s fast recovery after real MySQL 8.0 DDL
	if _, err := doc16RawDB(t, bizHQ).ExecContext(ctx,
		fmt.Sprintf("ALTER TABLE `%s` ADD COLUMN extra_v2 VARCHAR(64) NULL", tblRolling),
	); err != nil {
		t.Fatalf("MySQL 8.4 ADD COLUMN extra_v2: %v", err)
	}
	if _, err := live["group-hq"].eng.DiscoverAndSyncLocalSchema(ctx); err != nil {
		t.Fatalf("group-hq DiscoverAndSyncLocalSchema: %v", err)
	}
	if _, err := doc16RawDB(t, bizHQ).ExecContext(ctx,
		fmt.Sprintf("INSERT INTO `%s` (id, station_id, title, val, extra_v2) VALUES ('DDL-LAG-1', 'station-s1', 'lag-row', 41, 'dropped-before-ddl')", tblRolling),
	); err != nil {
		t.Fatalf("insert DDL-LAG-1 on MySQL 8.4: %v", err)
	}
	expectedTotal++
	waitConverged(expectedTotal)

	droppedAfterLag := live["branch-smx"].eng.SchemaExtraColsDroppedTotal()
	if droppedAfterLag == 0 {
		t.Fatalf("expected MySQL 8.0 branch-smx SchemaExtraColsDroppedTotal > 0 when target lacks extra_v2, got 0")
	}

	// Now apply ALTER TABLE ADD COLUMN on MySQL 8.0 target and verify fast recheck (<= 3.5s, << 30s TTL)
	if _, err := doc16RawDB(t, bizBR).ExecContext(ctx,
		fmt.Sprintf("ALTER TABLE `%s` ADD COLUMN extra_v2 VARCHAR(64) NULL", tblRolling),
	); err != nil {
		t.Fatalf("MySQL 8.0 ADD COLUMN extra_v2: %v", err)
	}
	time.Sleep(3500 * time.Millisecond)

	if _, err := doc16RawDB(t, bizHQ).ExecContext(ctx,
		fmt.Sprintf("INSERT INTO `%s` (id, station_id, title, val, extra_v2) VALUES ('DDL-FAST-2', 'station-s1', 'fast-recover-row', 42, 'preserved-within-3s')", tblRolling),
	); err != nil {
		t.Fatalf("insert DDL-FAST-2 on MySQL 8.4: %v", err)
	}
	expectedTotal++
	waitConverged(expectedTotal)

	var gotExtra string
	if err := doc16RawDB(t, bizBR).QueryRowContext(ctx,
		fmt.Sprintf("SELECT COALESCE(extra_v2, '') FROM `%s` WHERE id = 'DDL-FAST-2'", tblRolling),
	).Scan(&gotExtra); err != nil {
		t.Fatalf("query DDL-FAST-2 on MySQL 8.0: %v", err)
	}
	if gotExtra != "preserved-within-3s" {
		t.Fatalf("expected MySQL 8.0 fast schema recheck to persist extra_v2='preserved-within-3s', got %q", gotExtra)
	}
	if gotDropped := live["branch-smx"].eng.SchemaExtraColsDroppedTotal(); gotDropped != droppedAfterLag {
		t.Fatalf("expected no additional dropped column count after target ADD COLUMN recovery (want %d, got %d)", droppedAfterLag, gotDropped)
	}

	// Phase B (REL-02): Real MySQL 8.0 trigger_outbox with rules=[] preserves _sync_raw_capture until rules arrive,
	// and tracks orphan trigger table discards once rules are active.
	bizEmpty := doc17EnsureMySQLTableAndResetMeta(t, ctx, dsn80, metaEmpty,
		"DROP TABLE IF EXISTS `"+tblEmptyRule+"`",
		"DROP TABLE IF EXISTS `"+tblOrphan+"`",
		fmt.Sprintf("CREATE TABLE `%s` (id VARCHAR(64) PRIMARY KEY, payload VARCHAR(128)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4", tblEmptyRule),
		fmt.Sprintf("CREATE TABLE `%s` (id VARCHAR(64) PRIMARY KEY, payload VARCHAR(128)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4", tblOrphan),
	)
	doc16DropMySQLTablesAndMeta(t, bizEmpty, metaEmpty, tblEmptyRule, tblOrphan)

	emptyAdapter := waitAdapter(t, "mysql", dsn80, "", metaEmpty)
	if err := emptyAdapter.InitSystemTables(ctx); err != nil {
		t.Fatalf("InitSystemTables(metaEmpty): %v", err)
	}
	// Pre-install real MySQL triggers on tblEmptyRule and tblOrphan (simulating previously configured tables).
	if err := emptyAdapter.EnsureTriggers(ctx, &rules.SyncRule{
		ID: "pre-empty", TableName: tblEmptyRule, Enabled: true, PrimaryKey: "id",
	}); err != nil {
		t.Fatalf("EnsureTriggers(%s): %v", tblEmptyRule, err)
	}
	if err := emptyAdapter.EnsureTriggers(ctx, &rules.SyncRule{
		ID: "pre-orphan", TableName: tblOrphan, Enabled: true, PrimaryKey: "id",
	}); err != nil {
		t.Fatalf("EnsureTriggers(%s): %v", tblOrphan, err)
	}

	emptyTopo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "branch-zz", Name: "Branch ZZ", Role: "group", ParentID: "", Online: true,
			DB: topology.DBConfig{Driver: "mysql", DSN: dsn80, MetaDB: metaEmpty, CaptureMode: topology.CaptureTriggerOutbox}},
	})
	if err != nil {
		t.Fatalf("emptyTopo: %v", err)
	}
	emptyEng, err := engine.NewNodeEngine(ctx, "branch-zz", emptyAdapter, topology.CaptureTriggerOutbox, &model.ClusterConfig{
		Version: 1, Topology: emptyTopo, Rules: []*rules.SyncRule{},
	})
	if err != nil {
		t.Fatalf("NewNodeEngine(rules=[]): %v", err)
	}
	t.Cleanup(func() { _ = emptyEng.Close() })

	// Write 2 rows via real MySQL while rules=[] -> triggers write into doc17_meta_empty._sync_raw_capture.
	rawEmpty := doc16RawDB(t, bizEmpty)
	for i := 1; i <= 2; i++ {
		if _, err := rawEmpty.ExecContext(ctx,
			fmt.Sprintf("INSERT INTO `%s` (id, payload) VALUES (?, ?)", tblEmptyRule),
			fmt.Sprintf("HOLD-%d", i), "must-not-be-deleted",
		); err != nil {
			t.Fatalf("insert into %s while rules=[]: %v", tblEmptyRule, err)
		}
	}

	emitted, err := emptyEng.CaptureLocalChanges(ctx, 50)
	if err != nil {
		t.Fatalf("CaptureLocalChanges(rules=[]): %v", err)
	}
	if emitted != 0 || !emptyEng.RawCapturePausedNoRules() {
		t.Fatalf("expected paused raw capture with 0 emitted when rules=[], got emitted=%d paused=%v",
			emitted, emptyEng.RawCapturePausedNoRules())
	}
	var rawCount int
	if err := rawEmpty.QueryRowContext(ctx, fmt.Sprintf("SELECT COUNT(*) FROM `%s`.`_sync_raw_capture` WHERE table_name = ?", metaEmpty), tblEmptyRule).Scan(&rawCount); err != nil {
		t.Fatalf("count _sync_raw_capture: %v", err)
	}
	if rawCount != 2 {
		t.Fatalf("expected 2 preserved rows in real MySQL _sync_raw_capture while rules=[], got %d", rawCount)
	}

	// Deliver cluster rules via HotReloadConfig(v2) -> paused clears and both preserved rows emit to outbox!
	if err := emptyEng.HotReloadConfig(ctx, &model.ClusterConfig{
		Version:  2,
		Topology: emptyTopo,
		Rules: []*rules.SyncRule{
			{
				ID: "rule-doc17-empty-restored", TableName: tblEmptyRule, Enabled: true,
				PrimaryKey: "id", ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional,
				ConflictStrategy: rules.ConflictHLCLWW,
			},
		},
	}); err != nil {
		t.Fatalf("HotReloadConfig(v2): %v", err)
	}
	if emptyEng.RawCapturePausedNoRules() {
		t.Fatalf("expected RawCapturePausedNoRules=false once rule is active")
	}
	emitted, err = emptyEng.CaptureLocalChanges(ctx, 50)
	if err != nil || emitted != 2 {
		t.Fatalf("expected 2 preserved real MySQL rows emitted after rules arrive, got emitted=%d err=%v", emitted, err)
	}

	// Write 2 rows to unconfigured orphan trigger table -> discarded with explicit counter increment!
	for i := 1; i <= 2; i++ {
		if _, err := rawEmpty.ExecContext(ctx,
			fmt.Sprintf("INSERT INTO `%s` (id, payload) VALUES (?, ?)", tblOrphan),
			fmt.Sprintf("ORPHAN-%d", i), "orphan-trigger",
		); err != nil {
			t.Fatalf("insert orphan row: %v", err)
		}
	}
	if _, err := emptyEng.CaptureLocalChanges(ctx, 50); err != nil {
		t.Fatalf("CaptureLocalChanges(orphan): %v", err)
	}
	if got := emptyEng.RawCaptureUnmatchedDiscardedTotal(); got != 2 {
		t.Fatalf("expected RawCaptureUnmatchedDiscardedTotal=2 on real MySQL orphan trigger, got %d", got)
	}
}

// TestMatrix_Doc17_MySQL84_HALeaseGracefulReleaseOnManagerClose verifies REL-01 on real MySQL 8.4:
// when tuning.enable_leader_lease=true (with dedicated MySQL lease pool & mysql_ha_source),
// cluster.Manager.Close() drains in-flight work BEFORE cancelling context and cleanly releases
// the MySQL lease so a replacement release process acquires leadership immediately (<< 20s TTL).
func TestMatrix_Doc17_MySQL84_HALeaseGracefulReleaseOnManagerClose(t *testing.T) {
	ctx := context.Background()
	dsn84 := envOr("MATRIX_MYSQL84_DSN", "root:rootpass@tcp(127.0.0.1:33284)/treesync_biz")
	const (
		tblHA  = "doc17_ha_lease_tbl"
		metaHA = "doc17_meta_ha_close"
	)

	admin := doc17EnsureMySQLTableAndResetMeta(t, ctx, dsn84, metaHA,
		"DROP TABLE IF EXISTS `"+tblHA+"`",
		fmt.Sprintf("CREATE TABLE `%s` (id VARCHAR(64) PRIMARY KEY, name VARCHAR(64)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4", tblHA),
	)
	doc16DropMySQLTablesAndMeta(t, admin, metaHA, tblHA)

	db1, err := storage.OpenAdapterWithConfig("mysql", dsn84, "", metaHA)
	if err != nil {
		t.Fatalf("open mysql 8.4 adapter 1: %v", err)
	}
	topo, err := topology.NewTopology(1, []*topology.Node{
		{
			ID: "group-hq", Name: "Group HQ HA", Role: "group", ParentID: "", Online: true,
			DB: topology.DBConfig{Driver: "mysql", DSN: dsn84, MetaDB: metaHA, CaptureMode: topology.CaptureTriggerOutbox},
		},
	})
	if err != nil {
		_ = db1.Close()
		t.Fatalf("NewTopology: %v", err)
	}
	cfg := &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules: []*rules.SyncRule{
			{
				ID: "rule-doc17-ha", TableName: tblHA, Enabled: true, PrimaryKey: "id",
				ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
			},
		},
	}

	eng1, err := engine.NewNodeEngineWithOptions(ctx, "group-hq", db1, topology.CaptureTriggerOutbox, cfg, true)
	if err != nil {
		_ = db1.Close()
		t.Fatalf("NewNodeEngineWithOptions: %v", err)
	}
	ag1 := server.NewNodeAgent(eng1, "doc17-ha-secret", false, 150*time.Millisecond)
	tuning := server.DefaultRuntimeTuning()
	tuning.EnableLeaderLease = true
	tuning.LeaseTTLSec = 20 // Long 20s TTL: if Release() were skipped due to premature cancel, takeover would stall 20s!
	ag1.SetTuning(tuning)
	leaseDB1, err := storage.OpenAdapterWithConfig("mysql", dsn84, "", metaHA)
	if err != nil {
		_ = eng1.Close()
		_ = db1.Close()
		t.Fatalf("open dedicated leaseDB1: %v", err)
	}
	t.Cleanup(func() { _ = leaseDB1.Close() })
	ag1.SetLeaseDB(leaseDB1)

	mgr1 := cluster.NewStandaloneManager(ag1, cfg)

	// Wait until old release acquires leadership on real MySQL 8.4
	deadline := time.Now().Add(8 * time.Second)
	for !ag1.IsLeader() && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if !ag1.IsLeader() {
		mgr1.Close()
		t.Fatalf("old release agent failed to acquire MySQL 8.4 HA leader lease")
	}

	// Graceful release via Manager.Close() must drain cleanly and release the MySQL lease row immediately!
	closeStart := time.Now()
	mgr1.Close()
	if elapsed := time.Since(closeStart); elapsed > 6*time.Second {
		t.Fatalf("Manager.Close() took too long (%v)", elapsed)
	}

	// Replacement release process connects to the same real MySQL 8.4 DB and must acquire leadership immediately (<< 20s TTL)
	leaseDB2 := waitAdapter(t, "mysql", dsn84, "", metaHA)
	guard2 := server.NewLeaseGuard(leaseDB2, "group-hq", "group-hq-new-release", 20*time.Second)
	acquired, err := guard2.TryAcquireOrRenew(ctx)
	if err != nil || !acquired {
		t.Fatalf("replacement release could not acquire MySQL 8.4 HA lease immediately after Manager.Close() (acquired=%v err=%v)", acquired, err)
	}
	if term := guard2.FencingTerm(); term < 2 {
		t.Fatalf("expected fencing_term >= 2 on MySQL 8.4 replacement release, got %d", term)
	}
	if !strings.Contains(guard2.HolderID(), "new-release") {
		t.Fatalf("unexpected holder id: %s", guard2.HolderID())
	}
	_ = guard2.Release(ctx)
}
