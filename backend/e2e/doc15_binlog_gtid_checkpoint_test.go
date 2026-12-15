//go:build dbmatrix

package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/cdc"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func TestMatrix_Doc15MySQLGTIDCheckpoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	fixture := coldMySQLFixture{ctx: ctx, t: t}
	network := "treesync-gtid-checkpoint-" + uuid.NewString()
	fixture.docker("network", "create", network)
	fixture.cleanup("network", "rm", network)
	db, sourceID := fixture.boot(fixture.volume("gtid"), "--gtid-mode=ON", "--enforce-gtid-consistency=ON")
	fixture.docker("network", "connect", "--alias", "source", network, sourceID)
	resetGTIDFixture(fixture, sourceID)
	for _, ddl := range []string{
		"CREATE TABLE orders (id INT PRIMARY KEY, note VARCHAR(4096) NOT NULL DEFAULT '')",
		"CREATE TABLE audit_notes (id INT PRIMARY KEY)",
		"CREATE USER 'gtid_probe'@'%' IDENTIFIED BY 'gtid-probe-private'",
		"GRANT REPLICATION SLAVE ON *.* TO 'gtid_probe'@'%'",
	} {
		if err := db.ExecDDL(ctx, ddl); err != nil {
			t.Fatal(err)
		}
	}
	const node = "gtid-hq"
	topo, err := topology.NewTopology(1, []*topology.Node{{ID: node, Role: "group", Online: true}})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: []*rules.SyncRule{{
		ID: "gtid-orders", TableName: "orders", PrimaryKey: "id", Enabled: true,
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
	}}}
	watermarkPath := filepath.Join(t.TempDir(), "gtid.sqlite")
	if err := cdc.InitializeBinlogRecoveryWatermark(ctx, watermarkPath, node); err != nil {
		t.Fatal(err)
	}
	start := func() (*engine.NodeEngine, *cdc.BinlogRecoveryWatermark) {
		t.Helper()
		w, err := cdc.OpenBinlogRecoveryWatermark(ctx, watermarkPath, node)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Close() })
		eng, err := engine.NewNodeEngineWithBinlogRecoveryWatermark(ctx, node, db, cfg, w, false)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = eng.Close() })
		return eng, w
	}
	read := func() (int64, *string) {
		t.Helper()
		version, raw, found, err := db.LoadConfig(ctx, "binlog_checkpoint")
		var decoded struct {
			MySQLGTIDs *string `json:"mysql_gtid_set"`
		}
		if !found || err != nil || json.Unmarshal(raw, &decoded) != nil {
			t.Fatalf("missing or invalid source checkpoint: %s %v", raw, err)
		}
		return version, decoded.MySQLGTIDs
	}
	gtidsAtCurrentEnd := func() string {
		t.Helper()
		var result string
		if err := db.DB().QueryRowContext(ctx, "SELECT @@GLOBAL.gtid_executed").Scan(&result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	assertCheckpoint := func(wantVersion int64, expected string) string {
		t.Helper()
		version, set := read()
		if version != wantVersion || set == nil {
			t.Fatalf("expected GTID checkpoint at version %d, got %d and %v", wantVersion, version, set)
		}
		var equal bool
		if err := db.DB().QueryRowContext(ctx, "SELECT GTID_SUBSET(?, ?) AND GTID_SUBSET(?, ?)", *set, expected, expected, *set).Scan(&equal); err != nil || !equal {
			t.Fatalf("incorrect acknowledged GTIDs: got %s want %s, err=%v", *set, expected, err)
		}
		return *set
	}
	eng, w := start()
	initial, oldSet := read()
	if oldSet != nil {
		t.Fatalf("arbitrary live position was seeded with %q", *oldSet)
	}
	for _, stmt := range []string{"FLUSH BINARY LOGS", "ALTER TABLE audit_notes ADD COLUMN detail INT NULL", "INSERT INTO audit_notes VALUES (1, 2)", "INSERT INTO orders (id) VALUES (1),(2)"} {
		if err := db.ExecDDL(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	firstGTIDs := gtidsAtCurrentEnd()
	conn, err := db.DB().Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, stmt := range []string{"INSERT INTO audit_notes VALUES (2, 3)", "SET SESSION binlog_transaction_compression=ON", "INSERT INTO orders VALUES (3, REPEAT('x', 2048))", "SET SESSION binlog_transaction_compression=OFF"} {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	lastGTIDs := gtidsAtCurrentEnd()
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if firstGTIDs == lastGTIDs {
		t.Fatal("fixture must have a later already committed transaction")
	}
	captureGTIDFixtureBatch(t, ctx, eng, 1, 1)
	if version, partial := read(); version != initial || partial != nil {
		t.Fatalf("partial transaction advanced the checkpoint: version=%d set=%v", version, partial)
	}
	if err := errors.Join(eng.Close(), w.Close()); err != nil {
		t.Fatal(err)
	}
	eng, w = start()
	captureGTIDFixtureBatch(t, ctx, eng, 2, 1)
	firstSaved := assertCheckpoint(initial+1, firstGTIDs)
	assertGTIDSubscriptionSkipsAcknowledgedRows(t, ctx, db, firstSaved, true)
	t.Run("replacement", func(t *testing.T) {
		replacementGTIDProbe(t, ctx, fixture, db, network, firstSaved, gtidsAtCurrentEnd())
	})
	// Restart at the saved mid-file GTID boundary. The next compressed
	// transaction must retain the full prior set without another rotation.
	if err := errors.Join(eng.Close(), w.Close()); err != nil {
		t.Fatal(err)
	}
	eng, w = start()
	if err := db.ExecDDL(ctx, `CREATE TRIGGER treesync_meta.reject_gtid_checkpoint BEFORE UPDATE ON treesync_meta._sync_config_store
		FOR EACH ROW BEGIN IF NEW.config_key='binlog_checkpoint' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='GTID checkpoint fixture rejected'; END IF; END`); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		_, err := eng.CaptureLocalChanges(ctx, 1)
		if err != nil && strings.Contains(err.Error(), "GTID checkpoint fixture rejected") {
			break
		}
		if err != nil || time.Now().After(deadline) {
			t.Fatalf("expected rejected checkpoint write, got %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	assertCheckpoint(initial+1, firstGTIDs)
	if err := errors.Join(eng.Close(), w.Close()); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, "DROP TRIGGER treesync_meta.reject_gtid_checkpoint"); err != nil {
		t.Fatal(err)
	}
	eng, _ = start()
	deadline = time.Now().Add(10 * time.Second)
	for {
		if count, err := eng.CaptureLocalChanges(ctx, 1); err != nil || count != 0 {
			t.Fatalf("recovery replayed an already queued GTID: count=%d err=%v", count, err)
		}
		if version, _ := read(); version == initial+2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("restart did not finish the interrupted GTID checkpoint")
		}
		time.Sleep(50 * time.Millisecond)
	}
	lastSaved := assertCheckpoint(initial+2, lastGTIDs)
	rows, err := db.FetchOutboxAfter(ctx, 0, 10)
	if err != nil || len(rows) != 3 {
		t.Fatalf("restart lost or duplicated outbox rows: %+v %v", rows, err)
	}
	for i, record := range rows {
		if record.PKValue != strconv.Itoa(i+1) {
			t.Fatalf("unexpected delivered row: %+v", record)
		}
	}
	t.Logf("durable GTID boundaries first=%s last=%s, outbox=%d", firstSaved, lastSaved, len(rows))
}

func captureGTIDFixtureBatch(t *testing.T, ctx context.Context, eng *engine.NodeEngine, size, want int) {
	t.Helper()
	limit := time.After(12 * time.Second)
	for {
		n, err := eng.CaptureLocalChanges(ctx, size)
		var unavailable *cdc.CaptureUnavailableError
		if err != nil && (!errors.As(err, &unavailable) || unavailable.Status.Code != cdc.BinlogStartingCode) {
			t.Fatal(err)
		}
		if n > 0 {
			if n != want {
				t.Fatalf("outbox emitted %d rows, expected %d", n, want)
			}
			return
		}
		select {
		case <-limit:
			t.Fatal("did not capture the expected transaction")
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func assertGTIDSubscriptionSkipsAcknowledgedRows(t *testing.T, ctx context.Context, db *storage.MySQLAdapter, acknowledged string, requireCompressed bool) {
	t.Helper()
	syncer, stream, err := startFixtureGTIDStream(t, db, acknowledged)
	defer syncer.Close()
	if err != nil {
		t.Fatal(err)
	}
	wait, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	for {
		event, err := stream.GetEvent(wait)
		if err != nil {
			t.Fatal(err)
		}
		payload, compressed := event.Event.(*replication.TransactionPayloadEvent)
		members := []*replication.BinlogEvent{event}
		if compressed {
			members = payload.Events
		}
		for _, member := range members {
			rows, ok := member.Event.(*replication.RowsEvent)
			if !ok || string(rows.Table.Table) != "orders" {
				continue
			}
			if len(rows.Rows) != 1 || rows.Rows[0][0] != int32(3) || requireCompressed && !compressed {
				t.Fatalf("GTID stream selected the wrong business rows: %+v compressed=%v", rows.Rows, compressed)
			}
			return
		}
	}
}

func startFixtureGTIDStream(t *testing.T, db *storage.MySQLAdapter, acknowledged string) (*replication.BinlogSyncer, *replication.BinlogStreamer, error) {
	t.Helper()
	dsn, err := mysqldriver.ParseDSN(db.DSN())
	if err != nil {
		t.Fatal(err)
	}
	host, port, err := net.SplitHostPort(dsn.Addr)
	if err != nil {
		t.Fatal(err)
	}
	number, err := strconv.ParseUint(port, 10, 16)
	if err != nil {
		t.Fatal(err)
	}
	set, err := mysql.ParseGTIDSet(mysql.MySQLFlavor, acknowledged)
	if err != nil {
		t.Fatal(err)
	}
	syncer := replication.NewBinlogSyncer(replication.BinlogSyncerConfig{
		ServerID: 302, Flavor: mysql.MySQLFlavor, Host: host, Port: uint16(number),
		User: dsn.User, Password: dsn.Passwd, DisableRetrySync: true,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	stream, err := syncer.StartSyncGTID(set)
	return syncer, stream, err
}

func resetGTIDFixture(fixture coldMySQLFixture, containerID string) {
	fixture.docker("exec", "-e", "MYSQL_PWD="+coldMySQLFixturePassword, containerID,
		"mysql", "-uroot", "-e", "RESET BINARY LOGS AND GTIDS")
}

func replacementGTIDProbe(t *testing.T, ctx context.Context, fixture coldMySQLFixture, source *storage.MySQLAdapter, network, acknowledged, frozen string) {
	t.Helper()
	fixture.t = t
	if err := source.ExecDDL(ctx, "SET GLOBAL super_read_only=ON"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := source.ExecDDL(context.Background(), "SET GLOBAL super_read_only=OFF"); err != nil {
			t.Errorf("could not release fixture write freeze: %v", err)
		}
	})
	replacement, containerID := fixture.boot(fixture.volume("replacement"), "--server-id=303", "--gtid-mode=ON", "--enforce-gtid-consistency=ON", "--log-replica-updates=ON")
	fixture.docker("network", "connect", network, containerID)
	resetGTIDFixture(fixture, containerID)
	for _, stmt := range []string{
		"FLUSH BINARY LOGS", "FLUSH BINARY LOGS", "FLUSH BINARY LOGS", "FLUSH BINARY LOGS",
		"CHANGE REPLICATION SOURCE TO SOURCE_HOST='source', SOURCE_USER='gtid_probe', SOURCE_PASSWORD='gtid-probe-private', SOURCE_AUTO_POSITION=1, GET_SOURCE_PUBLIC_KEY=1",
		"START REPLICA",
	} {
		if err := replacement.ExecDDL(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	var wait int
	if err := replacement.DB().QueryRowContext(ctx, "SELECT WAIT_FOR_EXECUTED_GTID_SET(?, 20)", frozen).Scan(&wait); err != nil || wait != 0 {
		t.Fatalf("replacement did not reach the frozen cutoff: code=%d err=%v", wait, err)
	}
	if err := replacement.ExecDDL(ctx, "STOP REPLICA"); err != nil {
		t.Fatal(err)
	}
	var sourceID, replacementID string
	if err := source.DB().QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&sourceID); err != nil {
		t.Fatal(err)
	}
	if err := replacement.DB().QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&replacementID); err != nil || replacementID == sourceID {
		t.Fatalf("expected a distinct replacement UUID: old=%s new=%s err=%v", sourceID, replacementID, err)
	}
	var missingAck, missingCutoff, purged, unexpected string
	if err := replacement.DB().QueryRowContext(ctx, `SELECT GTID_SUBTRACT(?, @@GLOBAL.gtid_executed),
		GTID_SUBTRACT(?, @@GLOBAL.gtid_executed), GTID_SUBTRACT(@@GLOBAL.gtid_purged, ?),
		GTID_SUBTRACT(@@GLOBAL.gtid_executed, ?)`, acknowledged, frozen, acknowledged, frozen).
		Scan(&missingAck, &missingCutoff, &purged, &unexpected); err != nil || missingAck != "" || missingCutoff != "" || purged != "" || unexpected != "" {
		t.Fatalf("invalid replacement history: ack=%q cutoff=%q purged=%q unexpected=%q err=%v", missingAck, missingCutoff, purged, unexpected, err)
	}
	assertGTIDSubscriptionSkipsAcknowledgedRows(t, ctx, replacement, acknowledged, false)
	file := currentGTIDFixtureLog(t, ctx, replacement)
	if file == currentGTIDFixtureLog(t, ctx, source) {
		t.Fatal("replacement did not move the outstanding transaction to a different file series index")
	}
	t.Logf("replacement %s has the frozen source set in %s and returned only the outstanding monitored transaction", replacementID, file)
	t.Run("missing_history", func(t *testing.T) {
		if err := replacement.ExecDDL(ctx, "FLUSH BINARY LOGS"); err != nil {
			t.Fatal(err)
		}
		freshFile := currentGTIDFixtureLog(t, ctx, replacement)
		if err := replacement.ExecDDL(ctx, fmt.Sprintf("PURGE BINARY LOGS TO '%s'", freshFile)); err != nil {
			t.Fatal(err)
		}
		var missing string
		if err := replacement.DB().QueryRowContext(ctx, "SELECT GTID_SUBTRACT(@@GLOBAL.gtid_purged, ?)", acknowledged).Scan(&missing); err != nil || missing == "" {
			t.Fatalf("purge did not remove needed history: %q %v", missing, err)
		}
		syncer, stream, err := startFixtureGTIDStream(t, replacement, acknowledged)
		defer syncer.Close()
		wait, cancel := context.WithTimeout(ctx, 6*time.Second)
		defer cancel()
		for err == nil {
			_, err = stream.GetEvent(wait)
		}
		var server *mysql.MyError
		if !errors.As(err, &server) || server.Code != mysql.ER_MASTER_FATAL_ERROR_READING_BINLOG || !strings.Contains(strings.ToLower(server.Message), "purged") {
			t.Fatalf("expected MySQL 1236 for the independently confirmed checkpoint, got %v", err)
		}
		t.Logf("replacement refused GTID subscription after required history was purged: %s", missing)
	})
}

func currentGTIDFixtureLog(t *testing.T, ctx context.Context, db *storage.MySQLAdapter) string {
	t.Helper()
	var file, include, exclude, set string
	var pos int64
	if err := db.DB().QueryRowContext(ctx, "SHOW BINARY LOG STATUS").Scan(&file, &pos, &include, &exclude, &set); err != nil {
		t.Fatal(err)
	}
	index, ok := strings.CutPrefix(file, "mysql-bin.")
	if _, err := strconv.ParseUint(index, 10, 64); !ok || err != nil {
		t.Fatalf("invalid isolated fixture log name %q", file)
	}
	return file
}
