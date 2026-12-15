//go:build dbmatrix

package cdc

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/testutil"
)

func TestDoc15BinlogRejectsReusedCoordinates(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 75*time.Second)
	defer cancel()
	// Reset is destructive and must only ever run inside the container owned by this test.
	password := "lineage-fixture"
	container, err := exec.CommandContext(ctx, "docker", "run", "-d", "--rm", "-p", "127.0.0.1::3306",
		"-e", "MYSQL_ROOT_PASSWORD="+password, "-e", "MYSQL_DATABASE=treesync_biz", "mysql:8.4",
		"--server-id=184", "--log-bin=mysql-bin", "--binlog-expire-logs-seconds=0").Output()
	if err != nil {
		t.Fatalf("start disposable MySQL: %v", err)
	}
	id := strings.TrimSpace(string(container))
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cleanupCancel()
		if out, err := exec.CommandContext(cleanupCtx, "docker", "rm", "-f", "-v", id).CombinedOutput(); err != nil {
			t.Errorf("clean disposable MySQL: %v %s", err, out)
		}
	})
	addr, err := exec.CommandContext(ctx, "docker", "port", id, "3306/tcp").CombinedOutput()
	if err != nil {
		t.Fatalf("find fixture port: %v %s", err, addr)
	}
	dsn := fmt.Sprintf("root:%s@tcp(%s)/treesync_biz?timeout=1s", password, strings.TrimSpace(string(addr)))
	probe, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close()
	for probe.PingContext(ctx) != nil {
		select {
		case <-time.After(200 * time.Millisecond):
		case <-ctx.Done():
			t.Fatal("disposable MySQL did not become ready")
		}
	}
	db, err := storage.NewMySQLAdapterWithOptions(dsn, "treesync_meta")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, "CREATE TABLE orders (id INT PRIMARY KEY, note CHAR(3) NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	reset := func() {
		t.Helper()
		out, err := exec.CommandContext(ctx, "docker", "exec", "-e", "MYSQL_PWD="+password, id, "mysql", "-uroot", "-e", "RESET BINARY LOGS AND GTIDS").CombinedOutput()
		if err != nil {
			t.Fatalf("reset disposable binlog: %v %s", err, out)
		}
	}
	reset()
	rule := &rules.SyncRule{TableName: "orders", PrimaryKey: "id", Enabled: true}
	capture := NewMySQLBinlogCapture()
	defer capture.Close()
	if err := capture.Configure(ctx, db, []*rules.SyncRule{rule}); err != nil || !capture.IsStreamingBinlog() {
		t.Fatalf("start capture: %v", err)
	}
	if err := capture.Close(); err != nil {
		t.Fatal(err)
	}
	// Remove the first checkpoint's own metadata write from both histories.
	// Restart from the persisted empty-file position before writing the test row.
	reset()
	if err := capture.Configure(ctx, db, []*rules.SyncRule{rule}); err != nil || !capture.IsStreamingBinlog() {
		t.Fatalf("start from the empty-file checkpoint: %v", err)
	}
	if _, err := db.DB().ExecContext(ctx, "INSERT INTO orders VALUES (1, 'old')"); err != nil {
		t.Fatal(err)
	}
	ackLineageFixtureRow(t, ctx, capture, db, "1")
	if err := capture.Close(); err != nil {
		t.Fatal(err)
	}
	version, saved, found, err := db.LoadConfig(ctx, binlogCheckpointConfigKey)
	var checkpoint binlogCheckpoint
	if err != nil || !found || json.Unmarshal(saved, &checkpoint) != nil || checkpoint.Anchor == nil {
		t.Fatalf("missing original checkpoint: %s %v", saved, err)
	}
	if err := db.ExecDDL(ctx, "FLUSH BINARY LOGS"); err != nil {
		t.Fatal(err)
	}
	proxy := testutil.StartSwitchingTCPProxy(t, strings.TrimSpace(string(addr)))
	viaProxy, err := storage.NewMySQLAdapterWithOptions(strings.Replace(dsn, strings.TrimSpace(string(addr)), proxy.Addr(), 1), "treesync_meta")
	if err != nil {
		t.Fatal(err)
	}
	defer viaProxy.Close()
	if err := capture.Configure(ctx, viaProxy, []*rules.SyncRule{rule}); err != nil || !capture.IsStreamingBinlog() {
		t.Fatalf("original transaction verification after log rotation: %v", err)
	}
	if rows, err := capture.Poll(ctx, viaProxy, 10); err != nil || len(rows) != 0 {
		t.Fatalf("original anchor was replayed into CDC: rows=%+v err=%v", rows, err)
	}
	waitState := func(expected string) {
		t.Helper()
		limit := time.After(12 * time.Second)
		for {
			status, _ := capture.Readiness()
			if status.Code == expected {
				return
			}
			select {
			case <-time.After(30 * time.Millisecond):
			case <-limit:
				t.Fatalf("capture did not reach %q: %+v", expected, status)
			}
		}
	}
	proxy.SwitchTo("")
	waitState(BinlogReconnectingCode)
	reset()
	if _, err := db.DB().ExecContext(ctx, "INSERT INTO orders VALUES (2, 'new')"); err != nil {
		t.Fatal(err)
	}
	pos, err := queryCurrentBinlogPosition(ctx, db.DB(), db.ServerInfo())
	if err != nil || pos.Name != checkpoint.File || pos.Pos != checkpoint.Pos {
		t.Fatalf("fixture did not recreate exact coordinates: old=%s:%d new=%s err=%v", checkpoint.File, checkpoint.Pos, pos, err)
	}
	source, err := storage.ReadMySQLBinlogSource(ctx, db.DB())
	if err != nil || source != checkpoint.Source {
		t.Fatalf("fixture changed source identity: old=%s new=%s err=%v", checkpoint.Source, source, err)
	}
	t.Logf("same identity and coordinates after reset: %s %s", source, pos)
	proxy.SwitchTo(strings.TrimSpace(string(addr)))
	waitState(BinlogHistoryChangedCode)
	if rows, err := capture.Poll(ctx, viaProxy, 10); !errors.Is(err, errBinlogHistoryChanged) || len(rows) != 0 {
		t.Fatalf("runtime reconnection read the reset log: rows=%+v err=%v", rows, err)
	}
	restart := NewMySQLBinlogCapture()
	defer restart.Close()
	if err := restart.Configure(ctx, db, []*rules.SyncRule{rule}); !errors.Is(err, errBinlogHistoryChanged) || restart.IsStreamingBinlog() {
		t.Fatalf("capture accepted a different transaction at its original checkpoint: %v", err)
	}
	if state, _ := restart.Readiness(); state.Code != BinlogHistoryChangedCode {
		t.Fatalf("restart published the wrong rejection reason: %+v", state)
	}
	actualVersion, actual, found, err := db.LoadConfig(ctx, binlogCheckpointConfigKey)
	if err != nil || !found || actualVersion != version || string(actual) != string(saved) {
		t.Fatalf("rejected start changed saved checkpoint: %s %v", actual, err)
	}
	if gaps, err := storage.LoadHistoryGaps(ctx, db); err != nil || len(gaps) != 0 {
		t.Fatalf("reused log coordinates were classified as a purge: %+v %v", gaps, err)
	}
	t.Run("compressed_transaction", func(t *testing.T) {
		db, err := storage.NewMySQLAdapterWithOptions(dsn, "treesync_meta_compressed")
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		if err := db.InitSystemTables(ctx); err != nil {
			t.Fatal(err)
		}
		capture := NewMySQLBinlogCapture()
		defer capture.Close()
		if err := capture.Configure(ctx, db, []*rules.SyncRule{rule}); err != nil {
			t.Fatal(err)
		}
		conn, err := db.DB().Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if _, err := conn.ExecContext(ctx, "SET SESSION binlog_transaction_compression=ON"); err != nil {
			t.Fatal(err)
		}
		if _, err := conn.ExecContext(ctx, "INSERT INTO orders VALUES (3, 'zip')"); err != nil {
			t.Fatal(err)
		}
		ackLineageFixtureRow(t, ctx, capture, db, "3")
		_, raw, found, err := db.LoadConfig(ctx, binlogCheckpointConfigKey)
		var saved binlogCheckpoint
		if err != nil || !found || json.Unmarshal(raw, &saved) != nil || saved.Anchor == nil {
			t.Fatalf("compressed transaction did not persist an anchor: %s %v", raw, err)
		}
		if err := capture.Close(); err != nil {
			t.Fatal(err)
		}
		if err := capture.Configure(ctx, db, []*rules.SyncRule{rule}); err != nil {
			t.Fatalf("could not verify compressed transaction at %s:%d: %v", saved.File, saved.Pos, err)
		}
		if rows, err := capture.Poll(ctx, db, 10); err != nil || len(rows) != 0 {
			t.Fatalf("compressed anchor was replayed: rows=%+v err=%v", rows, err)
		}
		if _, err := conn.ExecContext(ctx, "INSERT INTO orders VALUES (4, 'zip')"); err != nil {
			t.Fatal(err)
		}
		ackLineageFixtureRow(t, ctx, capture, db, "4")
	})
}

func ackLineageFixtureRow(t *testing.T, ctx context.Context, capture *MySQLBinlogCapture, db *storage.MySQLAdapter, pk string) string {
	t.Helper()
	limit := time.After(10 * time.Second)
	for {
		rows, err := capture.Poll(ctx, db, 10)
		var unavailable *CaptureUnavailableError
		if err != nil && (!errors.As(err, &unavailable) || unavailable.Status.Code != BinlogStartingCode) {
			t.Fatal(err)
		}
		if len(rows) != 0 {
			if len(rows) != 1 || rows[0].PKValue != pk {
				t.Fatalf("expected only row %s, got %+v", pk, rows)
			}
			if err := capture.Ack(ctx, db, rows[0].RawID); err != nil {
				t.Fatal(err)
			}
			return rows[0].SourceEventKey
		}
		select {
		case <-time.After(50 * time.Millisecond):
		case <-limit:
			t.Fatalf("fixture did not capture row %s", pk)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

func TestDoc15MariaDBBinlogTransactionAnchor(t *testing.T) {
	dsn := os.Getenv("MATRIX_MARIADB_DSN")
	if dsn == "" {
		t.Skip("isolated MariaDB matrix DSN missing")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	suffix := fmt.Sprint(time.Now().UnixNano())
	meta := "doc15_lineage_" + suffix
	table := "doc15_lineage_rows_" + suffix
	db, err := storage.NewMySQLAdapterWithOptions(dsn, meta)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		_, _ = db.DB().ExecContext(cleanup, "DROP TABLE IF EXISTS "+table)
		_, _ = db.DB().ExecContext(cleanup, "DROP DATABASE IF EXISTS "+meta)
	}()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, "CREATE TABLE "+table+" (id INT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	rule := &rules.SyncRule{TableName: table, PrimaryKey: "id", Enabled: true}
	capture := NewMySQLBinlogCapture()
	defer capture.Close()
	if err := capture.Configure(ctx, db, []*rules.SyncRule{rule}); err != nil || !capture.IsStreamingBinlog() {
		t.Fatalf("start MariaDB capture: %v", err)
	}
	_, initialRaw, found, err := db.LoadConfig(ctx, binlogCheckpointConfigKey)
	var initial binlogCheckpoint
	if err != nil || !found || json.Unmarshal(initialRaw, &initial) != nil {
		t.Fatalf("missing initial MariaDB checkpoint: %s %v", initialRaw, err)
	}
	if _, err := db.DB().ExecContext(ctx, "INSERT INTO "+table+" VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	key := ackLineageFixtureRow(t, ctx, capture, db, "1")
	if legacyKey := legacyMariaDBFixtureKey(t, ctx, db, initial, rule); key == "" || key != legacyKey {
		t.Fatalf("reconstructing MariaDB positions changed the outbox event key: new=%s old=%s", key, legacyKey)
	}
	_, raw, found, err := db.LoadConfig(ctx, binlogCheckpointConfigKey)
	var saved binlogCheckpoint
	if err != nil || !found || json.Unmarshal(raw, &saved) != nil || saved.Anchor == nil {
		t.Fatalf("MariaDB transaction did not persist an anchor: %s %v", raw, err)
	}
	if err := capture.Close(); err != nil {
		t.Fatal(err)
	}
	if err := capture.Configure(ctx, db, []*rules.SyncRule{rule}); err != nil || !capture.IsStreamingBinlog() {
		t.Fatalf("verify MariaDB transaction at %s:%d: %v", saved.File, saved.Pos, err)
	}
	if rows, err := capture.Poll(ctx, db, 10); err != nil || len(rows) != 0 {
		t.Fatalf("MariaDB anchor was replayed: rows=%+v err=%v", rows, err)
	}
	if _, err := db.DB().ExecContext(ctx, "INSERT INTO "+table+" VALUES (2)"); err != nil {
		t.Fatal(err)
	}
	ackLineageFixtureRow(t, ctx, capture, db, "2")
}

func legacyMariaDBFixtureKey(t *testing.T, ctx context.Context, db *storage.MySQLAdapter, initial binlogCheckpoint, rule *rules.SyncRule) string {
	t.Helper()
	dsn, err := mysqldriver.ParseDSN(db.DSN())
	if err != nil {
		t.Fatal(err)
	}
	host, port, err := net.SplitHostPort(dsn.Addr)
	if err != nil {
		t.Fatal(err)
	}
	portNumber, err := strconv.ParseUint(port, 10, 16)
	if err != nil {
		t.Fatal(err)
	}
	pos := mysql.Position{Name: initial.File, Pos: initial.Pos}
	stream, err := openBinlogStream(ctx, replication.BinlogSyncerConfig{
		ServerID: 971, Flavor: mysql.MariaDBFlavor, Host: host, Port: uint16(portNumber),
		User: dsn.User, Password: dsn.Passwd, ReadTimeout: 5 * time.Second,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}, initial.Source, pos, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.close()
	legacy := newBinlogTxProcessor(dsn.DBName, db.MetaDB(), pos, map[string]*rules.SyncRule{rule.TableName: rule},
		func(string, bool) ([]string, error) { return []string{"id"}, nil })
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for {
		event, err := stream.streamer.GetEvent(ctx)
		if err != nil {
			t.Fatal(err)
		}
		rows, _, err := legacy.HandleEventErr(event)
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) > 0 {
			return rows[0].SourceEventKey
		}
	}
}
