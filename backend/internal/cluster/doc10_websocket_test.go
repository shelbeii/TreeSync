package cluster

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func TestDoc10WebSocketStaleConfigSurvivesReceiverRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	dir := t.TempDir()
	open := func(name string) *storage.SQLiteAdapter {
		t.Helper()
		db, err := storage.NewSQLiteAdapter(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	hqDB, branchDB := open("hq.db"), open("branch.db")
	for _, db := range []*storage.SQLiteAdapter{hqDB, branchDB} {
		for _, table := range []string{"biz_existing", "biz_new_rule"} {
			if err := db.ExecDDL(ctx, "CREATE TABLE "+table+" (id TEXT PRIMARY KEY, name TEXT)"); err != nil {
				t.Fatal(err)
			}
		}
	}
	const secret = "doc10-ws-test"
	boot := func(id string, db storage.DBAdapter, cfg *model.ClusterConfig, listen string) (*server.NodeAgent, string) {
		t.Helper()
		e, err := engine.NewNodeEngine(ctx, id, db, topology.CaptureTriggerOutbox, cfg)
		if err != nil {
			t.Fatal(err)
		}
		agent := server.NewNodeAgent(e, secret, true, time.Hour)
		addr, err := agent.ListenAndServe(listen)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(agent.Stop)
		return agent, addr
	}
	hq, hqAddr := boot("hq", hqDB, nil, "127.0.0.1:0")
	branch, branchAddr := boot("branch", branchDB, nil, "127.0.0.1:0")
	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Name: "HQ", Role: "group", Endpoint: hqAddr, Online: true},
		{ID: "branch", Name: "Branch", Role: "branch", ParentID: "hq", Endpoint: branchAddr, TransportMode: topology.TransportReverseWSTunnel, Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	makeRule := func(table string) *rules.SyncRule {
		return &rules.SyncRule{ID: table, TableName: table, Enabled: true, PrimaryKey: "id", ScopeType: rules.ScopeBroadcast}
	}
	v1 := &model.ClusterConfig{Version: 1, Topology: topo, Rules: []*rules.SyncRule{makeRule("biz_existing")}}
	if err := branch.Engine.HotReloadConfig(ctx, v1); err != nil {
		t.Fatal(err)
	}
	v2 := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: []*rules.SyncRule{v1.Rules[0], makeRule("biz_new_rule")}}
	if err := hq.Engine.HotReloadConfig(ctx, v2); err != nil {
		t.Fatal(err)
	}
	if err := hq.Tunnel.DialChild(ctx, "branch", branchAddr); err != nil {
		t.Fatal(err)
	}
	if err := hqDB.DirectUpsertRow(ctx, "biz_new_rule", "id", map[string]any{"id": "new-rule", "name": "recover"}); err != nil {
		t.Fatal(err)
	}
	if _, err := hq.Engine.CaptureLocalChanges(ctx, 100); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for hq.Tunnel.FramesSent() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if hq.Tunnel.FramesSent() == 0 {
		t.Fatal("new rule event was never sent over WebSocket")
	}
	acks := make(chan int64, 2)
	hq.Tunnel.SetOnAck(func(_ string, seq int64) { acks <- seq })
	marker := model.SyncEvent{SeqID: 2, EventID: "known-v1", TableName: "biz_existing", PKColumn: "id", PKValue: "marker",
		Op: model.OpInsert, OriginNodeID: "hq", ConfigVersion: 1, HLC: hq.Engine.Clock().Now(), AfterData: map[string]any{"id": "marker", "name": "valid"}}
	if !hq.Tunnel.PushIfConnected("branch", []model.SyncEvent{marker}) {
		t.Fatal("failed to queue WebSocket control event")
	}
	select {
	case seq := <-acks:
		if seq != marker.SeqID {
			t.Fatalf("unprocessed frame acknowledged: %d", seq)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("did not receive ACK for the valid frame")
	}
	if cursor, err := hqDB.GetCheckpoint(ctx, "branch", "push"); err != nil || hq.Tunnel.AcksReceived() != 1 || cursor != 0 {
		t.Fatalf("durable cursor advanced past the stale frame: cursor=%d acks=%d err=%v", cursor, hq.Tunnel.AcksReceived(), err)
	}
	branch.Stop()
	if err := branchDB.Close(); err != nil {
		t.Fatal(err)
	}
	branchDB = open("branch.db")
	restarted, _ := boot("branch", branchDB, v1, strings.TrimPrefix(branchAddr, "http://"))
	for i := 0; i < 2; i++ {
		if err := hq.SyncOnce(ctx); err != nil {
			t.Fatal(err)
		}
	}
	row, err := branchDB.GetRowByPK(ctx, "biz_new_rule", "id", "new-rule")
	if err != nil || row["name"] != "recover" || restarted.Engine.Config().Version != 2 {
		t.Fatalf("new rule event did not recover after restart: row=%v err=%v", row, err)
	}
	if applied, err := branchDB.CountAppliedEvents(ctx); err != nil || applied != 2 {
		t.Fatalf("expected exactly one marker and one replayed event: applied=%d err=%v", applied, err)
	}
	if cursor, err := hqDB.GetCheckpoint(ctx, "branch", "push"); err != nil || cursor != 1 {
		t.Fatalf("durable cursor did not advance after recovery: cursor=%d err=%v", cursor, err)
	}
}
