//go:build dbmatrix

package e2e

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/cdc"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func TestMatrix_Doc15BinlogRecoveryWatermark(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	fixture := coldMySQLFixture{ctx: ctx, t: t}
	primary := fixture.volume("primary")
	backup := fixture.volume("backup")
	const node = "watermark-hq"
	path := filepath.Join(t.TempDir(), "watermark.sqlite")
	if err := cdc.InitializeBinlogRecoveryWatermark(ctx, path, node); err != nil {
		t.Fatal(err)
	}
	openWatermark := func() *cdc.BinlogRecoveryWatermark {
		t.Helper()
		w, err := cdc.OpenBinlogRecoveryWatermark(ctx, path, node)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Close() })
		return w
	}
	topo, err := topology.NewTopology(1, []*topology.Node{{ID: node, Role: "group", Online: true}})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: []*rules.SyncRule{{
		ID: "watermark-orders", TableName: "orders", PrimaryKey: "id", Enabled: true,
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
	}}}
	start := func(db *storage.MySQLAdapter, w *cdc.BinlogRecoveryWatermark) *engine.NodeEngine {
		t.Helper()
		eng, err := engine.NewNodeEngineWithBinlogRecoveryWatermark(ctx, node, db, cfg, w, false)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = eng.Close() })
		return eng
	}
	checkpoint := func(db *storage.MySQLAdapter) (int64, string) {
		t.Helper()
		version, raw, found, err := db.LoadConfig(ctx, "binlog_checkpoint")
		if !found || err != nil {
			t.Fatalf("read checkpoint: found=%v err=%v", found, err)
		}
		return version, string(raw)
	}
	stop := func(eng *engine.NodeEngine, db *storage.MySQLAdapter, w *cdc.BinlogRecoveryWatermark, id string) {
		t.Helper()
		if err := errors.Join(eng.Close(), db.Close(), w.Close()); err != nil {
			t.Fatal(err)
		}
		fixture.docker("stop", "-t", "20", id)
	}

	db, id := fixture.boot(primary)
	if err := db.ExecDDL(ctx, "CREATE TABLE orders (id INT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	w := openWatermark()
	eng := start(db, w)
	if _, err := db.DB().ExecContext(ctx, "INSERT INTO orders VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	waitForWatermarkCommit(t, ctx, eng)
	oldVersion, oldRaw := checkpoint(db)
	epoch := eng.NodeEpoch()
	source, err := storage.ReadMySQLBinlogSource(ctx, db.DB())
	if err != nil {
		t.Fatal(err)
	}
	stop(eng, db, w, id)
	fixture.docker("run", "--rm", "--entrypoint", "sh",
		"--mount", "type=volume,source="+primary+",target=/from,readonly",
		"--mount", "type=volume,source="+backup+",target=/to", "mysql:8.4", "-c", "cp -a /from/. /to/")

	db, id = fixture.boot(primary)
	w = openWatermark()
	eng = start(db, w)
	if err := db.ExecDDL(ctx, `CREATE TRIGGER treesync_meta.reject_checkpoint BEFORE UPDATE ON treesync_meta._sync_config_store
		FOR EACH ROW BEGIN IF NEW.config_key='binlog_checkpoint' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='watermark fixture checkpoint failure'; END IF; END`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.DB().ExecContext(ctx, "INSERT INTO orders VALUES (2)"); err != nil {
		t.Fatal(err)
	}
	until := time.Now().Add(12 * time.Second)
	for {
		_, err := eng.DrainLocalChanges(ctx, 10, 4)
		if err != nil && strings.Contains(err.Error(), "watermark fixture checkpoint failure") {
			break
		}
		if err != nil || time.Now().After(until) {
			t.Fatalf("expected an injected checkpoint write failure: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if version, raw := checkpoint(db); version != oldVersion || raw != oldRaw {
		t.Fatalf("failed source write changed the checkpoint: %d %s", version, raw)
	}
	if state, _ := eng.CaptureReadiness(); state.Ready || state.Code != cdc.BinlogWatermarkUnavailableCode {
		t.Fatalf("checkpoint write failure did not block capture: %+v", state)
	}
	if err := errors.Join(eng.Close(), w.Close()); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, "DROP TRIGGER treesync_meta.reject_checkpoint"); err != nil {
		t.Fatal(err)
	}
	w = openWatermark()
	eng = start(db, w)
	until = time.Now().Add(12 * time.Second)
	for {
		if count, err := eng.DrainLocalChanges(ctx, 10, 4); err != nil || count != 0 {
			t.Fatalf("recovery re-enqueued the previously durable outbox event: count=%d err=%v", count, err)
		}
		if version, _ := checkpoint(db); version == oldVersion+1 {
			break
		}
		if time.Now().After(until) {
			t.Fatal("recovery did not acknowledge the already durable event")
		}
		time.Sleep(50 * time.Millisecond)
	}
	newVersion, newRaw := checkpoint(db)
	if newVersion != oldVersion+1 || newRaw == oldRaw {
		t.Fatalf("new transaction did not advance the checkpoint: %d -> %d", oldVersion, newVersion)
	}
	if _, err := db.DB().ExecContext(ctx, "UPDATE treesync_meta._sync_outbox SET created_at=DATE_SUB(UTC_TIMESTAMP(), INTERVAL 2 DAY)"); err != nil {
		t.Fatal(err)
	}
	pruned, err := eng.PruneSidecarSafe(ctx, engine.SidecarRetentionConfig{OutboxRetention: time.Hour})
	if err != nil || pruned.OutboxDeleted != 2 {
		t.Fatalf("expected two delivered outbox rows to expire: %+v %v", pruned, err)
	}
	if max, err := db.MaxOutboxSeq(ctx); err != nil || max != 0 {
		t.Fatalf("test must resume with an empty outbox: %d %v", max, err)
	}
	stop(eng, db, w, id)

	db, id = fixture.boot(primary)
	w = openWatermark()
	eng = start(db, w)
	if version, raw := checkpoint(db); version != newVersion || raw != newRaw {
		t.Fatalf("normal restart after pruning changed checkpoint: %d %s", version, raw)
	}
	stop(eng, db, w, id)

	restored, _ := fixture.boot(backup)
	actualSource, err := storage.ReadMySQLBinlogSource(ctx, restored.DB())
	if err != nil || actualSource != source {
		t.Fatalf("physical restore must preserve the UUID: %s %v", actualSource, err)
	}
	_, restoredEpoch, found, err := restored.LoadConfig(ctx, "node_epoch")
	if err != nil || !found || string(restoredEpoch) != epoch {
		t.Fatalf("physical restore must preserve the epoch: %s %v", restoredEpoch, err)
	}
	var rows int
	if err := restored.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM orders").Scan(&rows); err != nil || rows != 1 {
		t.Fatalf("expected the old backup to contain one business row: %d %v", rows, err)
	}
	w = openWatermark()
	if rejected, err := engine.NewNodeEngineWithBinlogRecoveryWatermark(ctx, node, restored, cfg, w, false); err == nil || !strings.Contains(err.Error(), "binlog checkpoint disagrees with recovery watermark") {
		if rejected != nil {
			_ = rejected.Close()
		}
		t.Fatalf("old business data, logs and checkpoint were accepted: %v", err)
	} else {
		t.Logf("rollback refused on same UUID and epoch: %v", err)
	}
	if version, raw := checkpoint(restored); version != oldVersion || raw != oldRaw {
		t.Fatalf("rejected restore changed the checkpoint: %d %s", version, raw)
	}
}

func waitForWatermarkCommit(t *testing.T, ctx context.Context, eng *engine.NodeEngine) {
	t.Helper()
	timeout := time.After(12 * time.Second)
	for {
		count, err := eng.DrainLocalChanges(ctx, 10, 4)
		var unavailable *cdc.CaptureUnavailableError
		if err != nil && (!errors.As(err, &unavailable) || unavailable.Status.Code != cdc.BinlogStartingCode) {
			t.Fatal(err)
		}
		if count == 1 {
			return
		}
		if count != 0 {
			t.Fatalf("expected one captured row, got %d", count)
		}
		select {
		case <-time.After(50 * time.Millisecond):
		case <-timeout:
			t.Fatal("business row did not finish capture and checkpoint acknowledgement")
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

type coldMySQLFixture struct {
	ctx context.Context
	t   *testing.T
}

const coldMySQLFixturePassword = "watermark-fixture"

func (f coldMySQLFixture) docker(args ...string) string {
	f.t.Helper()
	out, err := exec.CommandContext(f.ctx, "docker", args...).CombinedOutput()
	if err != nil {
		f.t.Fatalf("docker %s: %v %s", args[0], err, out)
	}
	return strings.TrimSpace(string(out))
}

func (f coldMySQLFixture) cleanup(args ...string) {
	f.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
		if err != nil && !strings.Contains(string(out), "No such container") {
			f.t.Errorf("fixture cleanup: %v %s", err, out)
		}
	})
}

func (f coldMySQLFixture) volume(role string) string {
	name := "treesync-watermark-" + role + "-" + uuid.NewString()
	f.docker("volume", "create", name)
	f.cleanup("volume", "rm", name)
	return name
}

func (f coldMySQLFixture) boot(volume string, options ...string) (*storage.MySQLAdapter, string) {
	f.t.Helper()
	const password = coldMySQLFixturePassword
	args := []string{"run", "--rm", "-d", "-p", "127.0.0.1::3306", "-e", "MYSQL_ROOT_PASSWORD=" + password,
		"-e", "MYSQL_DATABASE=treesync_biz", "--mount", "type=volume,source=" + volume + ",target=/var/lib/mysql",
		"mysql:8.4", "--server-id=301", "--log-bin=mysql-bin", "--binlog-expire-logs-seconds=0"}
	id := f.docker(append(args, options...)...)
	f.cleanup("rm", "-f", id)
	addr := f.docker("port", id, "3306/tcp")
	dsn := fmt.Sprintf("root:%s@tcp(%s)/treesync_biz?timeout=1s", password, addr)
	probe, err := sql.Open("mysql", dsn)
	if err != nil {
		f.t.Fatal(err)
	}
	defer probe.Close()
	limit := time.After(45 * time.Second)
	for probe.PingContext(f.ctx) != nil {
		select {
		case <-limit:
			f.t.Fatalf("MySQL did not become ready: %s", f.docker("logs", "--tail", "30", id))
		case <-f.ctx.Done():
			f.t.Fatal(f.ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
	db, err := storage.NewMySQLAdapterWithOptions(dsn, "treesync_meta")
	if err != nil {
		f.t.Fatal(err)
	}
	f.t.Cleanup(func() { _ = db.Close() })
	return db, id
}
