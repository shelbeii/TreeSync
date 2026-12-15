//go:build dbmatrix

package e2e

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/topology"
)

func TestMatrix_Doc15ControlledCaptureSwitch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	fixture := coldMySQLFixture{ctx: ctx, t: t}
	db, _ := fixture.boot(fixture.volume("capture-switch"), "--binlog-format=ROW", "--binlog-row-image=FULL")
	const table = "capture_switch_orders"
	if err := db.ExecDDL(ctx, "CREATE TABLE "+table+" (id BIGINT PRIMARY KEY, payload VARCHAR(30) NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	rule := &rules.SyncRule{ID: table, TableName: table, PrimaryKey: "id", Enabled: true,
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW}
	config := func(version int64, mode topology.CaptureMode) *model.ClusterConfig {
		t.Helper()
		topo, err := topology.NewTopology(version, []*topology.Node{
			{ID: "hq", Role: "group", Online: true, DB: topology.DBConfig{Driver: "mysql", CaptureMode: mode}},
		})
		if err != nil {
			t.Fatal(err)
		}
		return &model.ClusterConfig{Version: version, Topology: topo, Rules: []*rules.SyncRule{rule}}
	}
	boot := func(version int64, mode topology.CaptureMode) *engine.NodeEngine {
		t.Helper()
		eng, err := engine.NewNodeEngine(ctx, "hq", db, mode, config(version, mode))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = eng.Close() })
		return eng
	}
	trigger := boot(1, topology.CaptureTriggerOutbox)
	if err := trigger.HotReloadConfig(ctx, config(2, topology.CaptureMySQLBinlog)); err == nil {
		t.Fatal("live capture mode switch was accepted")
	}
	if err := db.ExecDDL(ctx, "INSERT INTO "+table+" VALUES (1,'before'), (2,'to delete')"); err != nil {
		t.Fatal(err)
	}
	captureGTIDFixtureBatch(t, ctx, trigger, 10, 2)
	if raw, err := db.FetchRawChanges(ctx, 0, 10); err != nil || len(raw) != 0 {
		t.Fatalf("old trigger capture is not drained: %v %v", raw, err)
	}
	if err := trigger.Close(); err != nil {
		t.Fatal(err)
	}

	// This is the first native checkpoint. The fixture does not write while swapping collectors.
	if _, _, found, err := db.LoadConfig(ctx, "binlog_checkpoint"); err != nil || found {
		t.Fatalf("unexpected checkpoint before initial native switch: found=%t %v", found, err)
	}
	if err := db.DropTriggers(ctx, table); err != nil {
		t.Fatal(err)
	}
	binlog := boot(2, topology.CaptureMySQLBinlog)
	tx, err := db.DB().BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for _, sql := range []string{
		"UPDATE " + table + " SET payload='binlog' WHERE id=1",
		"DELETE FROM " + table + " WHERE id=2",
		"INSERT INTO " + table + " VALUES (3,'binlog')",
	} {
		if _, err := tx.ExecContext(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	captureGTIDFixtureBatch(t, ctx, binlog, 10, 3)
	if status, _ := binlog.CaptureReadiness(); !status.Ready || status.State != "streaming" {
		t.Fatalf("native capture fell back: %+v", status)
	}
	if raw, err := db.FetchRawChanges(ctx, 0, 10); err != nil || len(raw) != 0 {
		t.Fatalf("trigger capture continued during the native epoch: %v %v", raw, err)
	}
	version, checkpoint, found, err := db.LoadConfig(ctx, "binlog_checkpoint")
	if err != nil || !found {
		t.Fatalf("native checkpoint missing at handoff: found=%t %v", found, err)
	}
	if err := binlog.Close(); err != nil {
		t.Fatal(err)
	}
	trigger = boot(3, topology.CaptureTriggerOutbox)
	if err := db.ExecDDL(ctx, "INSERT INTO "+table+" VALUES (4,'trigger again')"); err != nil {
		t.Fatal(err)
	}
	captureGTIDFixtureBatch(t, ctx, trigger, 10, 1)
	events, err := db.FetchOutboxAfter(ctx, 0, 10)
	wantKeys := []string{"1", "2", "1", "2", "3", "4"}
	wantOps := []string{model.OpInsert, model.OpInsert, model.OpUpdate, model.OpDelete, model.OpInsert, model.OpInsert}
	if err != nil || len(events) != len(wantKeys) {
		t.Fatalf("expected exactly six changes across capture modes: %v %v", events, err)
	}
	for i, evt := range events {
		if evt.PKValue != wantKeys[i] || evt.Op != wantOps[i] || evt.TableName != table {
			t.Fatalf("outbox[%d]=%+v", i, evt)
		}
	}
	if v, saved, found, err := db.LoadConfig(ctx, "binlog_checkpoint"); err != nil || !found || v != version || !bytes.Equal(saved, checkpoint) {
		t.Fatalf("trigger epoch changed the native checkpoint: version=%d found=%t %v", v, found, err)
	}
	t.Logf("capture sequence trigger -> native binlog -> trigger, verified %d outbox events, preserved native checkpoint version %d", len(events), version)
}
