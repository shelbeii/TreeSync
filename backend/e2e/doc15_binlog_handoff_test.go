//go:build dbmatrix

package e2e

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/cdc"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func TestMatrix_Doc15OfflineBinlogHandoff(t *testing.T) {
	t.Run("abort", func(t *testing.T) { exerciseMySQLHandoff(t, false, false) })
	t.Run("commit", func(t *testing.T) { exerciseMySQLHandoff(t, true, false) })
}

func TestMatrix_Doc15MySQLHALeaseHandoff(t *testing.T) {
	exerciseMySQLHandoff(t, true, true)
}

const oldHandoffHolder = "previous-ha-holder"
const oldHandoffTerm = 1

func exerciseMySQLHandoff(t *testing.T, commit, ha bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	fixture := coldMySQLFixture{ctx: ctx, t: t}
	network := "treesync-offline-handoff-" + uuid.NewString()
	fixture.docker("network", "create", network)
	fixture.cleanup("network", "rm", network)
	originalVolume := fixture.volume("handoff-source")
	original, originalContainer := fixture.boot(originalVolume, "--gtid-mode=ON", "--enforce-gtid-consistency=ON")
	fixture.docker("network", "connect", "--alias", "source", network, originalContainer)
	resetGTIDFixture(fixture, originalContainer)
	exec := func(db *storage.MySQLAdapter, statements ...string) {
		t.Helper()
		for _, sql := range statements {
			if err := db.ExecDDL(ctx, sql); err != nil {
				t.Fatal(err)
			}
		}
	}
	exec(original, "CREATE TABLE orders (id INT PRIMARY KEY)",
		"CREATE USER 'gtid_probe'@'%' IDENTIFIED BY 'gtid-probe-private'",
		"GRANT REPLICATION SLAVE ON *.* TO 'gtid_probe'@'%'")
	if commit {
		exec(original, "CREATE USER 'handoff_writer'@'%' IDENTIFIED BY 'handoff-fixture-writer'",
			"GRANT INSERT ON treesync_biz.orders TO 'handoff_writer'@'%'")
	}
	const node = "handoff-hq"
	topo, err := topology.NewTopology(1, []*topology.Node{{ID: node, Role: "group", Online: true}})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: []*rules.SyncRule{{
		ID: "handoff-orders", TableName: "orders", PrimaryKey: "id", Enabled: true,
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
	}}}
	path := filepath.Join(t.TempDir(), "handoff.sqlite")
	if err := cdc.InitializeBinlogRecoveryWatermark(ctx, path, node); err != nil {
		t.Fatal(err)
	}
	open := func() *cdc.BinlogRecoveryWatermark {
		t.Helper()
		w, err := cdc.OpenBinlogRecoveryWatermark(ctx, path, node)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Close() })
		return w
	}
	start := func(w *cdc.BinlogRecoveryWatermark, eventKeys bool) *engine.NodeEngine {
		t.Helper()
		e, err := engine.NewNodeEngineWithBinlogRecoveryWatermark(ctx, node, original, cfg, w, eventKeys)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = e.Close() })
		return e
	}
	stop := func(e *engine.NodeEngine, w *cdc.BinlogRecoveryWatermark) {
		t.Helper()
		if err := errors.Join(e.Close(), w.Close()); err != nil {
			t.Fatal(err)
		}
	}
	w := open()
	e := start(w, false)
	exec(original, "FLUSH BINARY LOGS", "INSERT INTO orders VALUES (1)")
	captureGTIDFixtureBatch(t, ctx, e, 1, 1)
	stop(e, w)
	w = open()
	e = start(w, true)
	if ha {
		ok, term, err := original.TryAcquireOrRenewLeaseAt(ctx, "leader_lease_"+node, oldHandoffHolder, time.Now().Add(-time.Minute).UnixMilli(), 1000)
		if err != nil || !ok || term != oldHandoffTerm {
			t.Fatalf("seed expired original lease: granted=%t term=%d err=%v", ok, term, err)
		}
	}
	exec(original, "INSERT INTO orders VALUES (2)")
	captureGTIDFixtureBatch(t, ctx, e, 1, 1)
	if commit {
		exec(original, "INSERT INTO orders VALUES (3),(4)")
		captureGTIDFixtureBatch(t, ctx, e, 1, 1)
	}
	stop(e, w)
	version, checkpoint, found, err := original.LoadConfig(ctx, "binlog_checkpoint")
	if err != nil || !found {
		t.Fatalf("missing original checkpoint: %v", err)
	}

	replacement, replacementContainer := fixture.boot(fixture.volume("handoff-replacement"),
		"--server-id=303", "--gtid-mode=ON", "--enforce-gtid-consistency=ON", "--log-replica-updates=ON", "--skip-replica-start=ON")
	fixture.docker("network", "connect", network, replacementContainer)
	resetGTIDFixture(fixture, replacementContainer)
	exec(replacement, "FLUSH BINARY LOGS", "FLUSH BINARY LOGS")
	replacementLog := currentGTIDFixtureLog(t, ctx, replacement)
	probe := func(db *storage.MySQLAdapter) *storage.MySQLAdapter {
		t.Helper()
		p, err := storage.NewMySQLAdapterWithOptions(db.DSN(), db.MetaDB())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Close() })
		return p
	}
	oldPools := cdc.BinlogHandoffPools{Business: original, Probe: probe(original)}
	newPools := cdc.BinlogHandoffPools{Business: replacement, Probe: probe(replacement)}
	var replacementUUID string
	if err := replacement.DB().QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&replacementUUID); err != nil {
		t.Fatal(err)
	}
	executed := func() string {
		t.Helper()
		var gtids string
		if err := original.DB().QueryRowContext(ctx, "SELECT @@GLOBAL.gtid_executed").Scan(&gtids); err != nil {
			t.Fatal(err)
		}
		return gtids
	}
	wait := func(gtids string) {
		t.Helper()
		var ready int
		if err := replacement.DB().QueryRowContext(ctx, "SELECT WAIT_FOR_EXECUTED_GTID_SET(?, 20)", gtids).Scan(&ready); err != nil || ready != 0 {
			t.Fatalf("SQL replication did not reach the frozen GTIDs: code=%d error=%v", ready, err)
		}
	}
	exec(replacement, "CHANGE REPLICATION SOURCE TO SOURCE_HOST='source', SOURCE_USER='gtid_probe', SOURCE_PASSWORD='gtid-probe-private', SOURCE_AUTO_POSITION=1, GET_SOURCE_PUBLIC_KEY=1", "START REPLICA")
	wait(executed())
	exec(replacement, "STOP REPLICA", "SET PERSIST super_read_only=ON")
	if commit {
		exec(original, "INSERT INTO orders VALUES (5)")
	} else {
		exec(original, "INSERT INTO orders VALUES (3)")
	}
	exec(original, "SET GLOBAL super_read_only=ON")

	w = open()
	wantFailure := func(pools cdc.BinlogHandoffPools, target, want string) {
		t.Helper()
		if _, err := w.PrepareMySQLHandoff(ctx, oldPools, pools, target); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("expected preparation to report %q, got %v", want, err)
		}
	}
	wantFailure(newPools, replacementUUID, "requires persistent super_read_only")
	if err := w.CheckCaptureAllowed(ctx); err != nil {
		t.Fatalf("an unverified original fence suspended capture: %v", err)
	}
	exec(original, "SET PERSIST super_read_only=ON")
	exec(original, "SET PERSIST_ONLY read_only=OFF")
	wantFailure(newPools, replacementUUID, "requires persistent super_read_only")
	if err := w.CheckCaptureAllowed(ctx); err != nil {
		t.Fatalf("conflicting persisted settings suspended capture: %v", err)
	}
	exec(original, "RESET PERSIST read_only")
	cutoff := executed()
	wantFailure(cdc.BinlogHandoffPools{Business: replacement, Probe: oldPools.Probe}, replacementUUID, "liveness/lease pool")
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// A process may exit after recording the fence but before checking the
	// replacement. The same file must suspend capture on the next process.
	w = open()
	if err := w.CheckCaptureAllowed(ctx); err == nil || !strings.Contains(err.Error(), "fenced") {
		t.Fatalf("reopen lost the durable startup interlock: %v", err)
	}
	wantFailure(newPools, uuid.NewString(), "already pinned to replacement")
	wantFailure(newPools, replacementUUID, "replacement GTID continuity failed")
	rejectedEngine, err := engine.NewNodeEngineWithBinlogRecoveryWatermark(ctx, node, original, cfg, w, false)
	if err == nil {
		_ = rejectedEngine.Close()
		t.Fatal("capture started while handoff was pending")
	}
	if !strings.Contains(err.Error(), "capture is suspended") {
		t.Fatalf("engine reached startup DB writes before the interlock: %v", err)
	}

	fixture.docker("rm", "-f", originalContainer)
	original, originalContainer = fixture.boot(originalVolume, "--gtid-mode=ON", "--enforce-gtid-consistency=ON")
	fixture.docker("network", "connect", "--alias", "source", network, originalContainer)
	oldPools = cdc.BinlogHandoffPools{Business: original, Probe: probe(original)}
	var readOnly *mysqldriver.MySQLError
	if err := original.ExecDDL(ctx, "INSERT INTO orders VALUES (99)"); !errors.As(err, &readOnly) || readOnly.Number != 1290 {
		t.Fatalf("restarted original did not enforce the persisted fence: %v", err)
	}
	if err := original.SaveConfig(ctx, "fence-write-probe", 1, []byte("fenced")); !errors.As(err, &readOnly) || readOnly.Number != 1290 {
		t.Fatalf("restarted original accepted a sidecar write: %v", err)
	}
	exec(replacement, "START REPLICA")
	wait(cutoff)
	wantFailure(newPools, replacementUUID, "stopped replication channels")
	exec(replacement, "STOP REPLICA")
	report, err := w.PrepareMySQLHandoff(ctx, oldPools, newPools, replacementUUID)
	if err != nil || report.Status != "verified" || report.CheckpointVersion != version {
		t.Fatalf("resumed preparation did not verify the same checkpoint: %+v %v", report, err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	w = open()
	if err := w.CheckCaptureAllowed(ctx); err == nil || !strings.Contains(err.Error(), "verified") {
		t.Fatalf("verification must persist the interlock: %v", err)
	}
	if commit {
		exerciseMySQLHandoffCommit(t, ctx, open, w, oldPools, newPools, replacementUUID, replacementLog, path, node, cfg, version, checkpoint, ha)
		return
	}
	for _, expected := range []string{"aborted", "no_handoff"} {
		report, err = w.AbortMySQLHandoff(ctx, oldPools)
		if err != nil || report.Status != expected {
			t.Fatalf("expected abort status %q, got %+v %v", expected, report, err)
		}
	}
	for _, db := range []*storage.MySQLAdapter{original, replacement} {
		v, raw, _, err := db.LoadConfig(ctx, "binlog_checkpoint")
		if err != nil || v != version || string(raw) != string(checkpoint) {
			t.Fatalf("handoff preparation or abort rewrote the checkpoint: %d %s %v", v, raw, err)
		}
	}
	exec(original, "SET PERSIST super_read_only=OFF", "SET GLOBAL read_only=OFF")
	e = start(w, false)
	captureGTIDFixtureBatch(t, ctx, e, 1, 1)
	rows, err := original.FetchOutboxAfter(ctx, 0, 10)
	if err != nil || len(rows) != 3 || rows[2].PKValue != "3" {
		t.Fatalf("resume lost or duplicated the pending row: %+v %v", rows, err)
	}
	t.Log("persisted fence survived restart; retry pinned the original cutoff; abort resumed capture without rewriting either checkpoint")
}

func exerciseMySQLHandoffCommit(t *testing.T, ctx context.Context, open func() *cdc.BinlogRecoveryWatermark, w *cdc.BinlogRecoveryWatermark,
	original, replacement cdc.BinlogHandoffPools, target, file, path, node string, cfg *model.ClusterConfig, version int64, checkpoint []byte, ha bool,
) {
	t.Helper()
	exec := func(db *storage.MySQLAdapter, query string) {
		t.Helper()
		if err := db.ExecDDL(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	unloggedFixtureDDL := func(query string) {
		t.Helper()
		conn, err := replacement.Business.DB().Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		for _, stmt := range []string{"SET SESSION sql_log_bin=OFF", query, "SET SESSION sql_log_bin=ON"} {
			if _, err := conn.ExecContext(ctx, stmt); err != nil {
				t.Fatal(err)
			}
		}
	}
	localFixtureDDL := func(query string) {
		t.Helper()
		db, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		if _, err := db.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	assertVersion := func(db *storage.MySQLAdapter, want int64, identical bool) {
		t.Helper()
		v, raw, _, err := db.LoadConfig(ctx, "binlog_checkpoint")
		if err != nil || v != want || (string(raw) == string(checkpoint)) != identical {
			t.Fatalf("checkpoint at version %d, want %d (identical=%t): %s %v", v, want, identical, raw, err)
		}
	}
	wantCommitFailure := func(reason string) {
		t.Helper()
		if _, err := w.CommitMySQLHandoff(ctx, original, replacement, target); err == nil || !strings.Contains(err.Error(), reason) {
			t.Fatalf("expected commit to fail with %q, got %v", reason, err)
		}
	}
	exec(replacement.Business, "FLUSH BINARY LOGS")
	newest := currentGTIDFixtureLog(t, ctx, replacement.Business)
	if _, err := w.StageMySQLHandoff(ctx, original, replacement, target, newest); err == nil || !strings.Contains(err.Error(), "starts at or after") {
		t.Fatalf("replacement file past the confirmation point was accepted: %v", err)
	}
	staged, err := w.StageMySQLHandoff(ctx, original, replacement, target, file)
	if err != nil || staged.Status != "staged" || staged.File != file || staged.Pos <= 4 || staged.CheckpointVersion != version+1 {
		t.Fatalf("could not stage the replacement coordinate: %+v %v", staged, err)
	}
	assertVersion(replacement.Business, version, true)
	if ha {
		if staged.LeaseTermFloor != oldHandoffTerm+1 {
			t.Fatalf("staged handoff did not include the old term: %+v", staged)
		}
		if ok, _, err := replacement.Probe.TryAcquireOrRenewLeaseAt(ctx, "leader_lease_"+node, "too-early", 0, 30000); ok || err == nil {
			t.Fatalf("replacement accepted an early lease: granted=%t err=%v", ok, err)
		}
	}
	wantCommitFailure("controlled checkpoint write window")
	exec(replacement.Business, "SET GLOBAL super_read_only=OFF")
	dsn, err := mysqldriver.ParseDSN(replacement.Business.DSN())
	if err != nil {
		t.Fatal(err)
	}
	dsn.User, dsn.Passwd = "handoff_writer", "handoff-fixture-writer"
	writer, err := sql.Open("mysql", dsn.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	var readOnly *mysqldriver.MySQLError
	if _, err := writer.ExecContext(ctx, "INSERT INTO orders VALUES (99)"); !errors.As(err, &readOnly) || readOnly.Number != 1290 {
		t.Fatalf("business account bypassed the checkpoint write window: %v", err)
	}
	exec(replacement.Business, "SET GLOBAL innodb_flush_log_at_trx_commit=2")
	wantCommitFailure("innodb_flush_log_at_trx_commit=1")
	assertVersion(replacement.Business, version, true)
	exec(replacement.Business, "SET GLOBAL innodb_flush_log_at_trx_commit=1")
	unloggedFixtureDDL(`CREATE TRIGGER treesync_meta.reject_handoff_checkpoint BEFORE UPDATE ON treesync_meta._sync_config_store
		FOR EACH ROW BEGIN
			IF NEW.config_key = 'binlog_checkpoint' THEN
				SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'stop before replacement checkpoint';
			END IF;
		END`)
	wantCommitFailure("stop before replacement checkpoint")
	assertVersion(replacement.Business, version, true)
	if _, err := w.AbortMySQLHandoff(ctx, original); err == nil || !strings.Contains(err.Error(), "may have committed") {
		t.Fatalf("issued checkpoint write was still abortable: %v", err)
	}
	unloggedFixtureDDL("DROP TRIGGER treesync_meta.reject_handoff_checkpoint")
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	triggerCondition := "json_extract(OLD.state, '$.format') = 3 AND json_extract(NEW.state, '$.format') = 1"
	if ha {
		triggerCondition = "COALESCE(json_extract(OLD.state, '$.handoff.transfer.finalizing'), 0) = 0 AND json_extract(NEW.state, '$.handoff.transfer.finalizing') = 1"
	}
	localFixtureDDL(`CREATE TRIGGER fail_handoff_finalize BEFORE UPDATE ON recovery_watermark WHEN ` + triggerCondition +
		` BEGIN SELECT RAISE(FAIL, 'stop before watermark finalization'); END`)
	w = open()
	wantCommitFailure("stop before watermark finalization")
	assertVersion(replacement.Business, version+1, false)
	assertVersion(original.Business, version, true)
	if err := w.CheckCaptureAllowed(ctx); err == nil || !strings.Contains(err.Error(), "committing") {
		t.Fatalf("startup was admitted before durable finalization: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	localFixtureDDL("DROP TRIGGER fail_handoff_finalize")
	if ha {
		exerciseMySQLHAPublication(t, ctx, open, localFixtureDDL, unloggedFixtureDDL, original, replacement, target, node, cfg, staged)
		return
	}
	exec(replacement.Business, "SET GLOBAL super_read_only=ON")
	w = open()
	committed, err := w.CommitMySQLHandoff(ctx, original, replacement, target)
	if err != nil || committed.Status != "committed" || committed.Pos != staged.Pos || committed.File != staged.File {
		t.Fatalf("retry did not adopt the committed replacement checkpoint: %+v %v", committed, err)
	}
	retried, err := w.CommitMySQLHandoff(ctx, original, replacement, target)
	if err != nil || retried != committed {
		t.Fatalf("lost reply retry changed the commit receipt: %+v %v", retried, err)
	}
	var binaryLogging bool
	if err := replacement.Business.DB().QueryRowContext(ctx, "SELECT @@SESSION.sql_log_bin").Scan(&binaryLogging); err != nil || !binaryLogging {
		t.Fatalf("checkpoint write changed a pooled session's binary logging: %t %v", binaryLogging, err)
	}
	assertVersion(replacement.Business, version+1, false)
	old, err := engine.NewNodeEngineWithBinlogRecoveryWatermark(ctx, node, original.Business, cfg, w, false)
	var mismatch *storage.BinlogSourceMismatch
	if !errors.As(err, &mismatch) {
		if old != nil {
			_ = old.Close()
		}
		t.Fatalf("old database should fail startup source binding: %v", err)
	}
	exec(replacement.Business, "SET GLOBAL read_only=OFF")
	e, err := engine.NewNodeEngineWithBinlogRecoveryWatermark(ctx, node, replacement.Business, cfg, w, false)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	captureGTIDFixtureBatch(t, ctx, e, 2, 1)
	captureGTIDFixtureBatch(t, ctx, e, 1, 1)
	rows, err := replacement.Business.FetchOutboxAfter(ctx, 0, 10)
	if err != nil || len(rows) != 5 || rows[2].PKValue != "3" || rows[3].PKValue != "4" || rows[4].PKValue != "5" {
		t.Fatalf("replacement replay lost or duplicated pending rows: %+v err=%v", rows, err)
	}
	t.Logf("verified position %s:%d, recovered both interrupted writes, deduplicated row 3 and appended rows 4 and 5", committed.File, committed.Pos)
}

func exerciseMySQLHAPublication(t *testing.T, ctx context.Context, open func() *cdc.BinlogRecoveryWatermark,
	localDDL, targetDDL func(string), original, replacement cdc.BinlogHandoffPools, target, node string, cfg *model.ClusterConfig, staged cdc.BinlogHandoffReport,
) {
	t.Helper()
	leaseKey := "leader_lease_" + node
	pending := func() {
		t.Helper()
		if granted, _, err := replacement.Probe.TryAcquireOrRenewLeaseAt(ctx, leaseKey, "early-ha", 0, 30000); granted || !errors.Is(err, storage.ErrMySQLHATransferPending) {
			t.Fatalf("unpublished authority accepted a lease: %t %v", granted, err)
		}
		e, err := engine.NewNodeEngineWithOptions(ctx, node, replacement.Business, topology.CaptureMySQLBinlog, cfg, true)
		if e != nil {
			_ = e.Close()
		}
		if !errors.Is(err, storage.ErrMySQLHATransferPending) {
			t.Fatalf("HA engine admitted while authority is pending: %v", err)
		}
	}
	pending()
	targetDDL(`CREATE TRIGGER treesync_meta.reject_ha_publication BEFORE UPDATE ON treesync_meta._sync_config_store
		FOR EACH ROW BEGIN IF NEW.config_key = 'mysql_ha_source' AND JSON_UNQUOTE(JSON_EXTRACT(NEW.payload_json, '$.active')) = 'true' THEN
			SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'stop before HA publication'; END IF; END`)
	w := open()
	if _, err := w.CommitMySQLHandoff(ctx, original, replacement, target); err == nil || !strings.Contains(err.Error(), "stop before HA publication") {
		t.Fatalf("expected blocked HA publication, got %v", err)
	}
	pending()
	earlyPool := cdc.BinlogHandoffPools{Business: replacement.Business, Probe: original.Probe}
	var mismatch *storage.BinlogSourceMismatch
	if _, err := w.CommitMySQLHandoff(ctx, original, earlyPool, target); !errors.As(err, &mismatch) {
		t.Fatalf("publication resumed with a misdirected lease pool: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	targetDDL("DROP TRIGGER treesync_meta.reject_ha_publication")
	localDDL(`CREATE TRIGGER fail_ha_receipt BEFORE UPDATE ON recovery_watermark
		WHEN json_extract(OLD.state, '$.format') = 4 AND json_extract(NEW.state, '$.format') = 1
		BEGIN SELECT RAISE(FAIL, 'stop after durable HA publication'); END`)
	w = open()
	if _, err := w.CommitMySQLHandoff(ctx, original, replacement, target); err == nil || !strings.Contains(err.Error(), "stop after durable HA publication") {
		t.Fatalf("expected lost local receipt after HA publication, got %v", err)
	}
	if granted, _, err := original.Probe.TryAcquireOrRenewLeaseAt(ctx, leaseKey, "returning-old-agent", 0, 30000); granted || err == nil {
		t.Fatalf("fenced original granted a lease: %t %v", granted, err)
	}
	if err := replacement.Business.ExecDDL(ctx, "SET GLOBAL read_only=OFF"); err != nil {
		t.Fatal(err)
	}
	e, err := engine.NewNodeEngineWithOptions(ctx, node, replacement.Business, topology.CaptureMySQLBinlog, cfg, true)
	if err != nil {
		t.Fatal(err)
	}
	a := server.NewNodeAgent(e, "handoff-ha-fixture", false, time.Hour)
	t.Cleanup(a.Stop)
	a.SetLeaseDB(original.Probe)
	guard := a.EnableActiveStandbyLease("replacement-agent", 20*time.Second)
	if granted, err := guard.TryAcquireOrRenew(ctx); granted || !errors.As(err, &mismatch) {
		t.Fatalf("target business pool trusted the original lease pool: %t %v", granted, err)
	}
	a.SetLeaseDB(replacement.Probe)
	if err := a.SyncOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if guard.FencingTerm() <= staged.LeaseTermFloor {
		t.Fatalf("first target lease did not advance past the retired term: %d", guard.FencingTerm())
	}
	writeCtx, allowed := a.LeaderWriteContext(ctx)
	if !allowed {
		t.Fatal("both target pools did not admit the new term")
	}
	if _, err := e.CaptureLocalChanges(ctx, 2); !errors.Is(err, storage.ErrLeaseFenced) {
		t.Fatalf("shared checkpoint capture was not fenced without a lease context: %v", err)
	}
	stale := storage.WithLeaderFence(ctx, leaseKey, oldHandoffHolder, oldHandoffTerm, 0, replacement.Probe)
	if err := replacement.Business.SaveConfig(stale, "stale_handoff_write", 1, []byte("rejected")); !errors.Is(err, storage.ErrLeaseFenced) {
		t.Fatalf("the retired term could still commit: %v", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		_, captureErr := e.CaptureLocalChanges(writeCtx, 2)
		if captureErr != nil {
			t.Fatal(captureErr)
		}
		rows, err := replacement.Business.FetchOutboxAfter(writeCtx, 0, 10)
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) == 5 && rows[2].PKValue == "3" && rows[3].PKValue == "4" && rows[4].PKValue == "5" {
			break
		}
		if len(rows) > 5 || time.Now().After(deadline) {
			t.Fatalf("target did not deduplicate and resume the pending rows: %+v", rows)
		}
		time.Sleep(50 * time.Millisecond)
	}
	liveVersion, _, _, err := replacement.Business.LoadConfig(writeCtx, "binlog_checkpoint")
	if err != nil || liveVersion <= staged.CheckpointVersion {
		t.Fatalf("shared checkpoint did not advance after publication: %d %v", liveVersion, err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	localDDL("DROP TRIGGER fail_ha_receipt")
	w = open()
	receipt, err := w.CommitMySQLHandoff(ctx, original, replacement, target)
	if err != nil || receipt.Status != "committed" || receipt.LeaseTermFloor != staged.LeaseTermFloor {
		t.Fatalf("did not recover the published HA receipt: %+v %v", receipt, err)
	}
	retry, err := w.CommitMySQLHandoff(ctx, original, replacement, target)
	if err != nil || retry != receipt {
		t.Fatalf("repeating HA commit changed its receipt: %+v %v", retry, err)
	}
	t.Logf("pending authority rejected early admission; source stayed fenced and target resumed at term %d before local receipt recovery", guard.FencingTerm())
}
