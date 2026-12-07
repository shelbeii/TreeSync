package cluster

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func TestDoc13PushRequiresActualApplicationReceipt(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	root := t.TempDir()
	open := func(name string) *storage.SQLiteAdapter {
		db, err := storage.NewSQLiteAdapter(filepath.Join(root, name+".db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		if err := db.ExecDDL(ctx, "CREATE TABLE orders (id TEXT PRIMARY KEY, name TEXT)"); err != nil {
			t.Fatal(err)
		}
		return db
	}
	hqDB, brDB := open("hq"), open("br")
	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true},
		{ID: "branch", ParentID: "hq", Role: "branch", TransportMode: topology.TransportParentPullPush, Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: []*rules.SyncRule{
		{ID: "orders", TableName: "orders", PrimaryKey: "id", Enabled: true, ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional},
	}}
	newAgent := func(id string, db *storage.SQLiteAdapter) *server.NodeAgent {
		eng, err := engine.NewNodeEngine(ctx, id, db, topology.CaptureTriggerOutbox, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { eng.Close() })
		a := server.NewNodeAgent(eng, "local-reliability-check", false, time.Second)
		t.Cleanup(func() { a.Stop() })
		return a
	}
	hq, branch := newAgent("hq", hqDB), newAgent("branch", brDB)
	branchHandler := http.NewServeMux()
	branch.RegisterDataPlaneRoutes(branchHandler)
	var emptyResponse atomic.Bool
	var intercepted atomic.Int32
	emptyResponse.Store(true)
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/sync/push" && emptyResponse.Load() {
			intercepted.Add(1)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		branchHandler.ServeHTTP(w, r)
	}))
	defer endpoint.Close()
	topo2 := topo.Clone()
	topo2.Nodes["branch"].Endpoint = endpoint.URL
	cfg2 := &model.ClusterConfig{Version: 2, Topology: topo2, Rules: cfg.Rules}
	if err := hq.Engine.HotReloadConfig(ctx, cfg2); err != nil {
		t.Fatal(err)
	}
	if err := branch.Engine.HotReloadConfig(ctx, cfg2); err != nil {
		t.Fatal(err)
	}
	if err := hqDB.DirectUpsertRow(ctx, "orders", "id", map[string]any{"id": "N1", "name": "new order"}); err != nil {
		t.Fatal(err)
	}
	firstErr := hq.SyncOnce(ctx)
	checkpoint, err := hqDB.GetCheckpoint(ctx, "branch", "push")
	if err != nil {
		t.Fatal(err)
	}
	before, err := brDB.GetRowByPK(ctx, "orders", "id", "N1")
	if err != nil {
		t.Fatal(err)
	}
	emptyResponse.Store(false)
	nextErr := hq.SyncOnce(ctx)
	after, err := brDB.GetRowByPK(ctx, "orders", "id", "N1")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("first cycle err=%v checkpoint=%d target_before=%+v 204_count=%d restored cycle err=%v target_after=%+v", firstErr, checkpoint, before, intercepted.Load(), nextErr, after)
	if intercepted.Load() == 0 {
		t.Fatal("setup did not exercise push")
	}
	if checkpoint != 0 || before != nil || after == nil {
		t.Fatal("an incomplete push response must leave the event eligible for retry")
	}
}
