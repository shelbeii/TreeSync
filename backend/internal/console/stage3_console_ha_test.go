package console

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/cluster"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func TestStage3_ControlPlaneStandbyRejectsWritesAndExposesStage3Metrics(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "ha-console.db")
	db, err := storage.NewSQLiteAdapter(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "group-hq", Name: "HQ", Role: "group", Level: 0, Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo}

	// Simulate another live active instance already holding the DB leader lease so our local agent stays warm standby!
	peerGuard := server.NewLeaseGuard(db, "group-hq", "peer-active-leader", 30*time.Second)
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	if ok, err := peerGuard.TryAcquireOrRenew(ctx); err != nil || !ok {
		t.Fatalf("peer leader acquire failed: ok=%v err=%v", ok, err)
	}

	eng, err := engine.NewNodeEngineWithOptions(ctx, "group-hq", db, topology.CaptureTriggerOutbox, cfg, true)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	agent := server.NewNodeAgent(eng, "sec", false, time.Second)
	localGuard := agent.EnableActiveStandbyLease("local-standby", 15*time.Second)
	mgr := cluster.NewStandaloneManager(agent, cfg)
	defer mgr.Close()

	srv := NewServer(mgr)
	h := srv.Handler()

	// 1. While warm standby: /readyz returns 503 AND mutating /api/v1/* endpoints MUST return 503!
	recReady := httptest.NewRecorder()
	h.ServeHTTP(recReady, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if recReady.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected warm standby /readyz=503, got %d (%s)", recReady.Code, recReady.Body.String())
	}

	for _, path := range []string{"/api/v1/gc/run", "/api/v1/sync/trigger", "/api/v1/rules"} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{}`))
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected warm standby POST %s -> 503, got %d (%s)", path, rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), "warm standby") {
			t.Fatalf("expected warm standby message on POST %s, got %s", path, rec.Body.String())
		}
	}

	// Read-only diagnostics (/api/v1/cluster/runtime and /metrics) MUST still return 200 on standby!
	recRun := httptest.NewRecorder()
	h.ServeHTTP(recRun, httptest.NewRequest(http.MethodGet, "/api/v1/cluster/runtime", nil))
	if recRun.Code != http.StatusOK {
		t.Fatalf("expected GET /api/v1/cluster/runtime=200 on standby, got %d", recRun.Code)
	}

	// 2. Active leader releases lease -> local agent acquires leadership -> /readyz=200, writes succeed, metrics exposed!
	if err := peerGuard.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if ok, err := localGuard.TryAcquireOrRenew(ctx); err != nil || !ok {
		t.Fatalf("local agent takeover failed: ok=%v err=%v", ok, err)
	}

	recReady2 := httptest.NewRecorder()
	h.ServeHTTP(recReady2, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if recReady2.Code != http.StatusOK {
		t.Fatalf("expected active leader /readyz=200, got %d (%s)", recReady2.Code, recReady2.Body.String())
	}

	recGC := httptest.NewRecorder()
	h.ServeHTTP(recGC, httptest.NewRequest(http.MethodPost, "/api/v1/gc/run", strings.NewReader(`{}`)))
	if recGC.Code != http.StatusOK {
		t.Fatalf("expected active leader POST /api/v1/gc/run=200, got %d (%s)", recGC.Code, recGC.Body.String())
	}

	// Verify /metrics and /api/v1/cluster/runtime expose all new Stage 3 telemetry
	recMet := httptest.NewRecorder()
	h.ServeHTTP(recMet, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if recMet.Code != http.StatusOK {
		t.Fatalf("expected /metrics=200, got %d", recMet.Code)
	}
	metricsBody := recMet.Body.String()
	for _, m := range []string{
		"treesync_ha_fencing_term",
		"treesync_circuit_breaker_open_peers",
		"treesync_outbox_ring_hits_total",
		"treesync_outbox_ring_misses_total",
		"treesync_ws_dedup_skipped_total",
		"treesync_apply_shards_in_use",
		"treesync_db_pool_open_conns",
		"treesync_db_pool_in_use_conns",
		"treesync_db_pool_wait_total",
	} {
		if !strings.Contains(metricsBody, m) {
			t.Fatalf("Control Plane /metrics missing Stage 3 metric %q", m)
		}
	}

	recRun2 := httptest.NewRecorder()
	h.ServeHTTP(recRun2, httptest.NewRequest(http.MethodGet, "/api/v1/cluster/runtime", nil))
	var rt map[string]any
	if err := json.Unmarshal(recRun2.Body.Bytes(), &rt); err != nil {
		t.Fatal(err)
	}
	if _, hasPool := rt["db_pool"]; !hasPool {
		t.Fatalf("expected /api/v1/cluster/runtime to contain db_pool, got %+v", rt)
	}
	if term, _ := rt["fencing_term"].(float64); term < 2 {
		t.Fatalf("expected fencing_term >= 2 after handoff, got %v", rt["fencing_term"])
	}
}
