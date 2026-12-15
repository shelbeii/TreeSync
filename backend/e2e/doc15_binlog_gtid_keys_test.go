//go:build dbmatrix

package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/cdc"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func TestMatrix_Doc15GTIDEventKeysAcrossSources(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	fixture := coldMySQLFixture{ctx: ctx, t: t}
	network := "treesync-gtid-keys-" + uuid.NewString()
	fixture.docker("network", "create", network)
	fixture.cleanup("network", "rm", network)
	source, sourceID := fixture.boot(fixture.volume("gtid-keys"), "--gtid-mode=ON", "--enforce-gtid-consistency=ON")
	fixture.docker("network", "connect", "--alias", "source", network, sourceID)
	resetGTIDFixture(fixture, sourceID)
	exec := func(db *storage.MySQLAdapter, stmts ...string) {
		t.Helper()
		for _, stmt := range stmts {
			if err := db.ExecDDL(ctx, stmt); err != nil {
				t.Fatal(err)
			}
		}
	}
	exec(source, "CREATE TABLE orders (id INT PRIMARY KEY, note VARCHAR(4096) NOT NULL DEFAULT '')",
		"CREATE USER 'gtid_probe'@'%' IDENTIFIED BY 'gtid-probe-private'",
		"GRANT REPLICATION SLAVE ON *.* TO 'gtid_probe'@'%'")
	const node = "gtid-keys-hq"
	topo, err := topology.NewTopology(1, []*topology.Node{{ID: node, Role: "group", Online: true}})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: []*rules.SyncRule{{
		ID: "gtid-keys-orders", TableName: "orders", PrimaryKey: "id", Enabled: true,
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
	}}}
	newWatermarkPath := func(name string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), name+".sqlite")
		if err := cdc.InitializeBinlogRecoveryWatermark(ctx, path, node); err != nil {
			t.Fatal(err)
		}
		return path
	}
	open := func(db *storage.MySQLAdapter, path string, requestKeys bool) (*engine.NodeEngine, func()) {
		t.Helper()
		w, err := cdc.OpenBinlogRecoveryWatermark(ctx, path, node)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Close() })
		eng, err := engine.NewNodeEngineWithBinlogRecoveryWatermark(ctx, node, db, cfg, w, requestKeys)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = eng.Close() })
		return eng, func() {
			t.Helper()
			if err := errors.Join(eng.Close(), w.Close()); err != nil {
				t.Fatal(err)
			}
		}
	}
	type coordinate struct {
		File string `json:"file"`
		Pos  uint32 `json:"pos"`
	}
	type checkpoint struct {
		coordinate
		Source        string              `json:"source"`
		Columns       map[string][]string `json:"columns"`
		MySQLGTIDs    *string             `json:"mysql_gtid_set,omitempty"`
		GTIDKeysAfter *coordinate         `json:"gtid_keys_after,omitempty"`
	}
	read := func(db *storage.MySQLAdapter) (int64, checkpoint, []byte) {
		t.Helper()
		version, raw, found, err := db.LoadConfig(ctx, "binlog_checkpoint")
		var decoded checkpoint
		if !found || err != nil || json.Unmarshal(raw, &decoded) != nil {
			t.Fatalf("invalid checkpoint: %s err=%v", raw, err)
		}
		return version, decoded, raw
	}
	outbox := func(db *storage.MySQLAdapter, want int) []model.SyncEvent {
		t.Helper()
		rows, err := db.FetchOutboxAfter(ctx, 0, 10)
		if err != nil || len(rows) != want {
			t.Fatalf("expected %d outbox rows, got %+v err=%v", want, rows, err)
		}
		for i, row := range rows {
			if row.PKValue != strconv.Itoa(i+1) || (i >= 3) != strings.HasPrefix(row.EventID, "cap-gtid-") || len(row.EventID) > 128 {
				t.Fatalf("unexpected outbox row %d: pk=%s event=%s", i, row.PKValue, row.EventID)
			}
		}
		return rows
	}
	gtidSet := func(db *storage.MySQLAdapter) string {
		t.Helper()
		var set string
		if err := db.DB().QueryRowContext(ctx, "SELECT @@GLOBAL.gtid_executed").Scan(&set); err != nil {
			t.Fatal(err)
		}
		return set
	}

	sourceWatermark := newWatermarkPath("source")
	eng, stop := open(source, sourceWatermark, true)
	if _, initial, _ := read(source); initial.GTIDKeysAfter != nil {
		t.Fatal("enabled GTID event keys before a checkpoint had physical GTID proof")
	}
	exec(source, "FLUSH BINARY LOGS", "INSERT INTO orders (id) VALUES (1)")
	captureGTIDFixtureBatch(t, ctx, eng, 1, 1)
	baseVersion, base, _ := read(source)
	if base.GTIDKeysAfter != nil || base.MySQLGTIDs == nil {
		t.Fatalf("expected a legacy checkpoint with GTID proof: %+v", base)
	}
	exec(source, "INSERT INTO orders (id) VALUES (2),(3)")
	captureGTIDFixtureBatch(t, ctx, eng, 1, 1)
	oldRow := outbox(source, 2)[1]
	stop()

	eng, stop = open(source, sourceWatermark, true)
	activationVersion, activation, _ := read(source)
	if activationVersion != baseVersion+1 || activation.coordinate != base.coordinate ||
		activation.GTIDKeysAfter == nil || *activation.GTIDKeysAfter == base.coordinate {
		t.Fatalf("activation must persist its boundary without acknowledging the legacy tail: version=%d checkpoint=%+v", activationVersion, activation)
	}
	captureGTIDFixtureBatch(t, ctx, eng, 2, 1)
	if outbox(source, 3)[1].EventID != oldRow.EventID {
		t.Fatal("activation changed the already queued legacy event")
	}
	stop()
	t.Log("activation preserved the partial legacy transaction identity and appended only its tail")

	replacement, replacementID := fixture.boot(fixture.volume("gtid-keys-replacement"),
		"--server-id=303", "--gtid-mode=ON", "--enforce-gtid-consistency=ON", "--log-replica-updates=ON")
	fixture.docker("network", "connect", network, replacementID)
	resetGTIDFixture(fixture, replacementID)
	waitForReplica := func(set string) {
		t.Helper()
		var result int
		if err := replacement.DB().QueryRowContext(ctx, "SELECT WAIT_FOR_EXECUTED_GTID_SET(?,20)", set).Scan(&result); err != nil || result != 0 {
			t.Fatalf("replacement did not reach source GTID set: result=%d err=%v", result, err)
		}
	}
	exec(replacement, "CHANGE REPLICATION SOURCE TO SOURCE_HOST='source', SOURCE_USER='gtid_probe', SOURCE_PASSWORD='gtid-probe-private', SOURCE_AUTO_POSITION=1, GET_SOURCE_PUBLIC_KEY=1", "START REPLICA")
	waitForReplica(gtidSet(source))
	exec(replacement, "STOP REPLICA", "FLUSH BINARY LOGS", "FLUSH BINARY LOGS", "FLUSH BINARY LOGS")
	replacementFile := currentGTIDFixtureLog(t, ctx, replacement)
	if replacementFile == currentGTIDFixtureLog(t, ctx, source) {
		t.Fatal("test must replay different physical log coordinates")
	}
	exec(replacement, "START REPLICA")

	// Turning off the request cannot change the key format after activation.
	eng, stop = open(source, sourceWatermark, false)
	_, stableBase, _ := read(source)
	if stableBase.GTIDKeysAfter == nil || *stableBase.GTIDKeysAfter != *activation.GTIDKeysAfter {
		t.Fatal("saved activation boundary changed on restart")
	}
	conn, err := source.DB().Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, stmt := range []string{"SET SESSION binlog_transaction_compression=ON", "INSERT INTO orders VALUES (4, REPEAT('a',2048)),(5, REPEAT('b',2048))", "SET SESSION binlog_transaction_compression=OFF"} {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	captureGTIDFixtureBatch(t, ctx, eng, 1, 1)
	stableRow := outbox(source, 4)[3]
	_, partial, _ := read(source)
	if partial.coordinate != stableBase.coordinate || partial.MySQLGTIDs == nil || stableBase.MySQLGTIDs == nil ||
		*partial.MySQLGTIDs != *stableBase.MySQLGTIDs {
		t.Fatal("first row advanced the stable transaction checkpoint")
	}
	stop()

	exec(source, "SET GLOBAL super_read_only=ON")
	frozen := gtidSet(source)
	assertWriteFenced := func(err error) {
		t.Helper()
		var server *mysqldriver.MySQLError
		if !errors.As(err, &server) || server.Number != 1290 {
			t.Fatalf("old source accepted a write after freeze: %v", err)
		}
	}
	assertWriteFenced(source.ExecDDL(ctx, "INSERT INTO orders (id) VALUES (99)"))
	assertWriteFenced(source.SaveConfig(ctx, "old-writer-probe", 1, []byte("fenced")))
	waitForReplica(frozen)
	exec(replacement, "STOP REPLICA")
	var missing, extra, purged string
	err = replacement.DB().QueryRowContext(ctx, `SELECT GTID_SUBTRACT(?, @@GLOBAL.gtid_executed),
		GTID_SUBTRACT(@@GLOBAL.gtid_executed, ?), GTID_SUBTRACT(@@GLOBAL.gtid_purged, ?)`,
		frozen, frozen, *stableBase.MySQLGTIDs).Scan(&missing, &extra, &purged)
	if err != nil || missing != "" || extra != "" || purged != "" {
		t.Fatalf("replacement set does not match the fenced source: missing=%q extra=%q purged=%q err=%v", missing, extra, purged, err)
	}
	copied := outbox(replacement, 4)[3]
	applied, err := replacement.BatchCheckApplied(ctx, []string{stableRow.EventID})
	if err != nil || copied.EventID != stableRow.EventID || !applied[stableRow.EventID] {
		t.Fatalf("replacement is missing the partial transaction's durable outbox or ledger: %+v err=%v", applied, err)
	}

	// A replicated checkpoint still names the old UUID. Verify that normal
	// startup refuses it, even when a different independent file was provisioned.
	replacementWatermark := newWatermarkPath("replacement")
	w, err := cdc.OpenBinlogRecoveryWatermark(ctx, replacementWatermark, node)
	if err != nil {
		t.Fatal(err)
	}
	if rejected, err := engine.NewNodeEngineWithBinlogRecoveryWatermark(ctx, node, replacement, cfg, w, false); err == nil {
		_ = rejected.Close()
		_ = w.Close()
		t.Fatal("replacement unexpectedly adopted a different bound source")
	} else {
		var mismatch *storage.BinlogSourceMismatch
		if !errors.As(err, &mismatch) {
			_ = w.Close()
			t.Fatalf("expected the source identity to be rejected, got %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// Fixture only. This log was rotated immediately before the only pending
	// business transaction, with the acknowledged GTIDs in its verified header.
	// A production process has no equivalent automatic rebind.
	identity, err := storage.ReadMySQLBinlogSource(ctx, replacement.DB())
	if err != nil || identity == stableBase.Source {
		t.Fatalf("expected a distinct replacement source, got %q err=%v", identity, err)
	}
	replacementVersion, _, _ := read(replacement)
	start := coordinate{File: replacementFile, Pos: 4}
	lab, err := json.Marshal(checkpoint{
		coordinate: start, Source: identity, Columns: stableBase.Columns, GTIDKeysAfter: &start,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := replacement.SaveConfig(ctx, "binlog_checkpoint", replacementVersion+1, lab); err != nil {
		t.Fatal(err)
	}
	eng, stop = open(replacement, replacementWatermark, false)
	captureGTIDFixtureBatch(t, ctx, eng, 2, 1)
	entries := outbox(replacement, 5)
	if entries[3].EventID != stableRow.EventID || entries[4].EventID == stableRow.EventID {
		t.Fatal("replacement did not preserve the old event while emitting the pending row")
	}
	_, finished, _ := read(replacement)
	if finished.File != replacementFile || finished.Pos <= 4 || finished.MySQLGTIDs == nil {
		t.Fatalf("replacement did not acknowledge its own completed transaction: %+v", finished)
	}
	stop()
	t.Logf("old source rejected business and sidecar writes; replay from %s appended only row 5", replacementFile)

	// GTID disablement after activation must stop capture without changing
	// the saved checkpoint or falling back to the old identity format.
	_, _, before := read(replacement)
	assertBlocked := func(reason string) {
		t.Helper()
		w, err := cdc.OpenBinlogRecoveryWatermark(ctx, replacementWatermark, node)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if rejected, err := engine.NewNodeEngineWithBinlogRecoveryWatermark(ctx, node, replacement, cfg, w, false); err == nil {
			_ = rejected.Close()
			t.Fatalf("active GTID event keys ignored %s", reason)
		} else if !strings.Contains(err.Error(), reason) {
			t.Fatal(err)
		}
		if _, _, after := read(replacement); string(before) != string(after) {
			t.Fatal("blocked startup rewrote the saved checkpoint")
		}
	}
	exec(replacement, "SET GLOBAL gtid_mode=ON_PERMISSIVE")
	assertBlocked("requires GTID_MODE=ON")
	exec(replacement, "SET GLOBAL gtid_mode=ON", "FLUSH BINARY LOGS")
	exec(replacement, "PURGE BINARY LOGS TO '"+currentGTIDFixtureLog(t, ctx, replacement)+"'")
	assertBlocked("was purged")
	gaps, err := storage.LoadHistoryGaps(ctx, replacement)
	if err != nil || len(gaps) != 1 || gaps[0].Kind != model.GapKindBinlogPurged || gaps[0].ActualPos != "" {
		t.Fatalf("expected a recorded gap without a new position, got %+v err=%v", gaps, err)
	}
}
