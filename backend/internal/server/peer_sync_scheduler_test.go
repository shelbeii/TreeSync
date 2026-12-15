package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func TestBackgroundSyncHealthyPeerContinuesWhileSiblingPushIsBlocked(t *testing.T) {
	source, east, cfg := snapshotAgents(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	westDB, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "west.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = westDB.Close() })
	if err := westDB.ExecDDL(ctx, "CREATE TABLE orders (id TEXT PRIMARY KEY, value TEXT)"); err != nil {
		t.Fatal(err)
	}
	eng, err := engine.NewNodeEngine(ctx, "west", westDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	west := NewNodeAgent(eng, snapshotSecret, false, time.Hour)
	t.Cleanup(west.Stop)
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	var westPushes atomic.Int64
	mux := http.NewServeMux()
	west.RegisterDataPlaneRoutes(mux)
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/sync/push" {
			if westPushes.Add(1) == 1 {
				close(entered)
			}
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		mux.ServeHTTP(w, r)
	}))
	defer endpoint.Close()
	defer unblock()
	eastAddr, err := east.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	topo := cfg.Topology.Clone()
	topo.Version++
	topo.Nodes["east"].Endpoint = eastAddr
	topo.Nodes["west"].Endpoint = endpoint.URL
	cfg = &model.ClusterConfig{Version: topo.Version, Topology: topo, Rules: cfg.Rules}
	for _, agent := range []*NodeAgent{source, east, west} {
		if err := agent.Engine.HotReloadConfig(ctx, cfg); err != nil {
			t.Fatal(err)
		}
	}
	source.interval = 20 * time.Millisecond
	tuning := source.Tuning()
	tuning.MaxConcurrency = 2
	source.SetTuning(tuning)
	db := source.Engine.DB()
	putSnapshotRow(t, db, "a", "first")
	source.StartBackgroundLoop(ctx)
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("west did not receive its first push")
	}
	putSnapshotRow(t, db, "b", "second")
	waitForPushCheckpoint(t, ctx, db, "east", 2)
	if cp, err := db.GetCheckpoint(ctx, "west", "push"); cp != 0 || err != nil || westPushes.Load() != 1 {
		t.Fatalf("blocked west should have one active push and no acknowledgement: requests=%d checkpoint=%d err=%v", westPushes.Load(), cp, err)
	}
	// Explicit sync shares the same turn and can cancel its wait without queuing another push.
	manualCtx, stopManual := context.WithTimeout(ctx, 100*time.Millisecond)
	defer stopManual()
	manual := make(chan error, 1)
	go func() { manual <- source.SyncOnce(manualCtx) }()
	select {
	case <-manual:
	case <-ctx.Done():
		t.Fatal("explicit sync could not cancel while west held its turn")
	}
	if n := westPushes.Load(); n != 1 {
		t.Fatalf("explicit sync dispatched a second push while west held its turn: %d", n)
	}
	unblock()
	waitForPushCheckpoint(t, ctx, db, "west", 2)
	for _, agent := range []*NodeAgent{east, west} {
		row, err := agent.Engine.DB().GetRowByPK(ctx, "orders", "id", "b")
		if err != nil || row["value"] != "second" {
			t.Fatalf("%s row b = %v, err = %v", agent.Engine.NodeID(), row, err)
		}
	}
}

func waitForPushCheckpoint(t *testing.T, ctx context.Context, db storage.DBAdapter, peer string, want int64) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		cp, err := db.GetCheckpoint(ctx, peer, "push")
		if err != nil {
			t.Fatal(err)
		}
		if cp >= want {
			return
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("%s checkpoint %d did not reach %d", peer, cp, want)
		}
	}
}

func TestPeerSyncAdmissionPreservesActiveTurnsWhenLimitShrinks(t *testing.T) {
	source, _, _ := snapshotAgents(t)
	ctx := context.Background()
	tuning := source.Tuning()
	tuning.MaxConcurrency = 2
	source.SetTuning(tuning)
	if !source.reservePeerSync(ctx, "east", false) || source.reservePeerSync(ctx, "east", false) || !source.reservePeerSync(ctx, "west", false) {
		t.Fatal("expected one turn per peer within the two-peer limit")
	}
	tuning.MaxConcurrency = 1
	source.SetTuning(tuning)
	source.releasePeerSync("east")
	if source.reservePeerSync(ctx, "north", false) {
		t.Fatal("admitted a third peer while west still occupied the reduced limit")
	}
	source.releasePeerSync("west")
	if !source.reservePeerSync(ctx, "north", false) {
		t.Fatal("slot was not reusable after the active turn finished")
	}
	source.releasePeerSync("north")
}

func TestBackgroundSyncRotatesPeersWhenCapacityIsOne(t *testing.T) {
	source, _, _ := snapshotAgents(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tuning := source.Tuning()
	tuning.MaxConcurrency = 1
	source.SetTuning(tuning)
	served := make(chan string, 2)
	permit := make(chan struct{})
	endpoint := func(id string) string {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case served <- id:
			case <-r.Context().Done():
				return
			}
			select {
			case <-permit:
			case <-r.Context().Done():
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{}`))
		}))
		t.Cleanup(srv.Close)
		return srv.URL
	}
	cfg := source.Engine.Config()
	topo := cfg.Topology.Clone()
	topo.Nodes["east"].Endpoint, topo.Nodes["west"].Endpoint = endpoint("east"), endpoint("west")
	jobs := source.childSyncJobs(topo, topo.Nodes["hq"])
	for _, want := range []string{"east", "west"} {
		source.schedulePeerSyncJobs(ctx, cfg, jobs)
		select {
		case got := <-served:
			if got != want {
				t.Fatalf("scheduled %q while %q was next", got, want)
			}
		case <-ctx.Done():
			t.Fatalf("peer %q did not get its turn", want)
		}
		select {
		case permit <- struct{}{}:
		case <-ctx.Done():
			t.Fatalf("peer %q did not complete its request", want)
		}
		if !source.reservePeerSync(ctx, "test-wait", true) {
			t.Fatal("peer did not release its turn")
		}
		source.releasePeerSync("test-wait")
	}
}
