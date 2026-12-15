//go:build dbmatrix

package e2e

import (
	"context"
	"errors"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/testutil"
	"github.com/treesync/treesync/internal/topology"
)

func TestMatrix_Doc15MySQLHALeaseSourceFence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	fixture := coldMySQLFixture{ctx: ctx, t: t}
	original, _ := fixture.boot(fixture.volume("ha-source"))
	replacement, _ := fixture.boot(fixture.volume("ha-replacement"), "--server-id=303")
	for _, db := range []*storage.MySQLAdapter{original, replacement} {
		if err := db.InitSystemTables(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db.ExecDDL(ctx, "CREATE TABLE orders (id INT PRIMARY KEY, value INT NOT NULL) ENGINE=MyISAM"); err != nil {
			t.Fatal(err)
		}
	}
	const node = "ha-source"
	topo, err := topology.NewTopology(1, []*topology.Node{{ID: node, Role: "group", Online: true}})
	if err != nil {
		t.Fatal(err)
	}
	config := &model.ClusterConfig{Version: 1, Topology: topo}
	originalDSN, err := mysqldriver.ParseDSN(original.DSN())
	if err != nil {
		t.Fatal(err)
	}
	replacementDSN, err := mysqldriver.ParseDSN(replacement.DSN())
	if err != nil {
		t.Fatal(err)
	}
	proxyPool := func(zone string) (*testutil.SwitchingTCPProxy, *storage.MySQLAdapter) {
		t.Helper()
		proxy := testutil.StartSwitchingTCPProxy(t, originalDSN.Addr)
		dsn := originalDSN.Clone()
		dsn.Addr = proxy.Addr()
		if dsn.Params == nil {
			dsn.Params = make(map[string]string)
		}
		dsn.Params["time_zone"] = "'" + zone + "'"
		pool, err := storage.NewMySQLAdapterWithOptions(dsn.FormatDSN(), original.MetaDB())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = pool.Close() })
		return proxy, pool
	}
	businessRoute, businessPool := proxyPool("-05:00")
	leaseRoute, leasePool := proxyPool("+08:00")
	e, err := engine.NewNodeEngineWithOptions(ctx, node, businessPool, topology.CaptureMySQLBinlog, config, true)
	if err != nil {
		t.Fatal(err)
	}
	a := server.NewNodeAgent(e, "local-ha-source-fixture", false, time.Hour)
	t.Cleanup(a.Stop)
	a.SetLeaseDB(leasePool)
	const holder = "source-fixture-holder"
	const leaseKey = "leader_lease_" + node
	guard := a.EnableActiveStandbyLease(holder, 20*time.Second)
	acquire := func(g *server.LeaseGuard) int64 {
		t.Helper()
		acquired, err := g.TryAcquireOrRenew(ctx)
		if err != nil || !acquired {
			t.Fatalf("expected original authority to grant a lease: %t %v", acquired, err)
		}
		return g.FencingTerm()
	}
	term := acquire(guard)
	writeCtx, leader := a.LeaderWriteContext(ctx)
	if !leader {
		t.Fatal("original source did not admit the leader")
	}
	type leaseRow struct {
		holder string
		term   int64
		expiry int64
	}
	readLease := func(db *storage.MySQLAdapter) leaseRow {
		t.Helper()
		var row leaseRow
		if err := db.DB().QueryRowContext(ctx, "SELECT holder_id, fencing_term, expires_at_ms FROM treesync_meta._sync_leader_lease WHERE lease_key=?", leaseKey).
			Scan(&row.holder, &row.term, &row.expiry); err != nil {
			t.Fatal(err)
		}
		return row
	}
	// A writable backup can contain identical lease and authority rows.
	// Matching only holder and term cannot distinguish the two instances.
	copied := readLease(original)
	var dbNow int64
	if err := original.DB().QueryRowContext(ctx, "SELECT UNIX_TIMESTAMP() * 1000").Scan(&dbNow); err != nil ||
		copied.expiry-dbNow < 5000 || copied.expiry-dbNow > 25000 {
		t.Fatalf("lease expiry was shifted by the connection time zone: expiry=%d server clock=%d err=%v", copied.expiry, dbNow, err)
	}
	if _, err := replacement.DB().ExecContext(ctx, "INSERT INTO treesync_meta._sync_leader_lease (lease_key,holder_id,fencing_term,expires_at_ms) VALUES (?,?,?,?)",
		leaseKey, copied.holder, copied.term, copied.expiry); err != nil {
		t.Fatal(err)
	}
	authVersion, raw, found, err := original.LoadConfig(ctx, "mysql_ha_source")
	if err != nil || !found {
		t.Fatalf("original did not persist its HA authority: %s %v", raw, err)
	}
	if err := replacement.SaveConfig(ctx, "mysql_ha_source", authVersion, raw); err != nil {
		t.Fatal(err)
	}
	assertMismatch := func(err error, action string) {
		t.Helper()
		var mismatch *storage.BinlogSourceMismatch
		if !errors.As(err, &mismatch) || mismatch.Expected == mismatch.Actual {
			t.Fatalf("%s: expected physical source mismatch, got %v", action, err)
		}
	}
	assertCopyUnchanged := func() {
		t.Helper()
		if got := readLease(replacement); got != copied {
			t.Fatalf("replacement lease changed from %+v to %+v", copied, got)
		}
		if v, got, _, err := replacement.LoadConfig(ctx, "mysql_ha_source"); err != nil || v != authVersion || string(got) != string(raw) {
			t.Fatalf("replacement authority changed: %d %s %v", v, got, err)
		}
	}

	leaseRoute.SwitchTo(replacementDSN.Addr)
	held, err := guard.TryAcquireOrRenew(ctx)
	assertMismatch(err, "renew via a misdirected lease pool")
	if held || guard.IsLeader() {
		t.Fatal("identity mismatch retained local leadership")
	}
	assertCopyUnchanged()
	leaseRoute.SwitchTo(originalDSN.Addr)
	if got := acquire(guard); got != term {
		t.Fatalf("same-source recovery changed term from %d to %d", term, got)
	}
	leaseRoute.SwitchTo(replacementDSN.Addr)
	assertMismatch(guard.Release(ctx), "release via a misdirected lease pool")
	assertCopyUnchanged()
	leaseRoute.SwitchTo(originalDSN.Addr)
	acquire(guard)

	a.SetLeaseDB(replacement)
	if _, admitted := a.LeaderWriteContext(ctx); admitted {
		t.Fatal("swapping the lease adapter kept admitting writes before election")
	}
	held, err = guard.TryAcquireOrRenew(ctx)
	assertMismatch(err, "acquire via a replacement lease adapter")
	if held {
		t.Fatal("acquired the cloned lease")
	}
	a.SetLeaseDB(leasePool)
	acquire(guard)

	businessRoute.SwitchTo(replacementDSN.Addr)
	err = storage.RetryTransient(ctx, 3, func() error {
		return businessPool.SaveConfig(writeCtx, "ha_wrong_config", 1, []byte("changed"))
	})
	assertMismatch(err, "configuration write")
	assertMismatch(businessPool.DirectUpsertRow(writeCtx, "orders", "id", map[string]any{"id": 9, "value": 9}), "business write")
	assertMismatch(businessPool.ExecDDL(writeCtx, "CREATE TABLE wrong_instance_table (id INT PRIMARY KEY)"), "DDL write")
	_, err = businessPool.FetchOutboxAfter(writeCtx, 0, 1)
	assertMismatch(err, "outbox read")
	_, err = businessPool.GetCheckpoint(writeCtx, node, "pull")
	assertMismatch(err, "checkpoint read")
	if _, _, found, err := replacement.LoadConfig(ctx, "ha_wrong_config"); err != nil || found {
		t.Fatalf("wrong instance received configuration: %t %v", found, err)
	}
	if row, err := replacement.GetRowByPK(ctx, "orders", "id", "9"); err != nil || row != nil {
		t.Fatalf("wrong instance received business row: %+v %v", row, err)
	}
	var tables int
	if err := replacement.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='wrong_instance_table'").Scan(&tables); err != nil || tables != 0 {
		t.Fatalf("wrong instance received DDL: %d %v", tables, err)
	}

	leaseRoute.SwitchTo(replacementDSN.Addr)
	held, err = guard.TryAcquireOrRenew(ctx)
	assertMismatch(err, "renew with both pools misdirected")
	if held {
		t.Fatal("both pools misdirected acquired leadership")
	}
	assertCopyUnchanged()
	clone, err := engine.NewNodeEngineWithOptions(ctx, node, replacement, topology.CaptureMySQLBinlog, config, true)
	if clone != nil {
		_ = clone.Close()
	}
	assertMismatch(err, "cold startup on the copied authority")

	leaseRoute.SwitchTo(originalDSN.Addr)
	businessRoute.SwitchTo(originalDSN.Addr)
	acquire(guard)
	if err := guard.Release(ctx); err != nil {
		t.Fatal(err)
	}
	successor := server.NewLeaseGuard(leasePool, node, "source-fixture-successor", 20*time.Second)
	nextTerm := acquire(successor)
	if nextTerm <= term {
		t.Fatalf("takeover term %d did not advance from %d", nextTerm, term)
	}
	err = storage.RetryTransient(ctx, 3, func() error {
		return businessPool.SaveConfig(writeCtx, "ha_old_term", 1, []byte("stale"))
	})
	if !errors.Is(err, storage.ErrLeaseFenced) {
		t.Fatalf("old term admitted a stale write: %v", err)
	}
	if _, _, found, err := original.LoadConfig(ctx, "ha_old_term"); err != nil || found {
		t.Fatalf("stale work committed against the original source: %t %v", found, err)
	}
	assertCopyUnchanged()
	t.Logf("two writable instances and a copied lease at term %d; mismatch writes were rejected and original authority advanced to %d", term, nextTerm)
}
