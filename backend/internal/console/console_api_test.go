package console

import (
	"bytes"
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
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

// REG-13: Control Plane HTTP API (API-Only), DSN Redaction, Prometheus Metrics & Data-Plane HMAC Auth Verification
func TestREG13_ControlPlaneAPIAndHMACSecurity(t *testing.T) {
	mgr, err := cluster.NewDemoClusterManager(t.TempDir(), "api-secret", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	srv := NewServer(mgr)
	handler := srv.Handler()

	// 0. Root `/` returns pure JSON API metadata (no embedded/hosted frontend HTML)
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"mode":"api-only"`) {
		t.Fatalf("expected API-only JSON root, got HTTP %d body=%s", rec.Code, rec.Body.String())
	}

	// 1. /healthz
	req = httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("healthz HTTP %d", rec.Code)
	}

	// 2. /metrics (Prometheus text format)
	req = httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "treesync_nodes_online 6") {
		t.Fatalf("unexpected metrics response: code=%d body=%s", rec.Code, rec.Body.String())
	}

	// 3. Overview API & Topology DSN Redaction Check
	req = httptest.NewRequest(http.MethodGet, "/api/v1/cluster/overview", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	var ov cluster.ClusterOverview
	if err := json.Unmarshal(rec.Body.Bytes(), &ov); err != nil {
		t.Fatal(err)
	}
	if ov.TotalNodes != 6 || ov.OnlineNodes != 6 {
		t.Fatalf("expected 6/6 online nodes, got %d/%d", ov.OnlineNodes, ov.TotalNodes)
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/topology/nodes", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("list nodes HTTP %d", rec.Code)
	}
	if strings.Contains(rec.Body.String(), `"dsn"`) {
		t.Fatalf("SECURITY FAILURE: /api/v1/topology/nodes leaked DB DSN: %s", rec.Body.String())
	}

	// 3b. Manual config sync endpoint
	req = httptest.NewRequest(http.MethodPost, "/api/v1/topology/config/sync", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"status":"synced"`) {
		t.Fatalf("config sync HTTP %d: %s", rec.Code, rec.Body.String())
	}

	// 4. Workbench Upsert via Control Plane -> replicates to Group HQ
	payload, _ := json.Marshal(map[string]any{
		"order_id": "WO-API-01", "station_id": "station-w1", "title": "Created via REST API",
		"status": "OPEN", "amount": 3333, "notes": "api-test", "local_cache_tag": "ignored", "updated_by": "station-w1",
	})
	req = httptest.NewRequest(http.MethodPost, "/api/v1/workbench/station-w1/tables/biz_work_orders/rows", bytes.NewReader(payload))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("workbench upsert HTTP %d: %s", rec.Code, rec.Body.String())
	}

	// Query Group HQ via Workbench API -> must contain WO-API-01
	req = httptest.NewRequest(http.MethodGet, "/api/v1/workbench/group-hq/tables/biz_work_orders/rows", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if !strings.Contains(rec.Body.String(), "WO-API-01") {
		t.Fatalf("expected WO-API-01 on group-hq via API, body=%s", rec.Body.String())
	}

	// 5. Data-Plane HMAC-SHA256 Auth Check: unsigned request to a node's /api/v1/sync/pull MUST return 401!
	grpAgent := mgr.RootAgent()
	resp, err := http.Get(grpAgent.Endpoint() + "/api/v1/sync/pull?for_node=branch-east&after_seq=0")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("SECURITY FAILURE: unsigned Data-Plane request returned HTTP %d, want 401", resp.StatusCode)
	}
}

// REG-14: Verify higher-version persisted cluster config in DB is restored on restart while preserving local DB DSN.
func TestREG14_PersistedConfigRestoreAndDSNPreservation(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "persist.db")
	db, err := storage.OpenAdapter("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	baseTopo, err := topology.NewTopology(1, []*topology.Node{
		{
			ID: "group-hq", Name: "Group", Role: "group", Endpoint: "http://127.0.0.1:27310", Online: true,
			DB: topology.DBConfig{Driver: "sqlite", DSN: dbPath, CaptureMode: topology.CaptureTriggerOutbox},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	yamlCfg := &model.ClusterConfig{Version: 1, Topology: baseTopo}

	eng, err := engine.NewNodeEngine(ctx, "group-hq", db, topology.CaptureTriggerOutbox, yamlCfg)
	if err != nil {
		t.Fatal(err)
	}

	// Simulate UI adding a remote branch node (version bumps to 2 and persists to DB without DSN)
	v2Topo, err := topology.NewTopology(2, []*topology.Node{
		{
			ID: "group-hq", Name: "Group", Role: "group", Endpoint: "http://127.0.0.1:27310", Online: true,
			DB: topology.DBConfig{Driver: "sqlite", DSN: dbPath, CaptureMode: topology.CaptureTriggerOutbox},
		},
		{
			ID: "branch-north", Name: "华北分公司", Role: "branch", ParentID: "group-hq",
			Endpoint: "http://10.10.2.21:27310", TransportMode: topology.TransportReverseWSTunnel, Online: true,
			DB: topology.DBConfig{Driver: "mysql", CaptureMode: topology.CaptureTriggerOutbox},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.HotReloadConfig(ctx, &model.ClusterConfig{Version: 2, Topology: v2Topo}); err != nil {
		t.Fatal(err)
	}

	// Verify DB stored payload does NOT contain plaintext DSN
	ver, raw, found, err := db.LoadConfig(ctx, "cluster_config")
	if err != nil || !found || ver != 2 {
		t.Fatalf("expected persisted config v2, got ver=%d found=%v err=%v", ver, found, err)
	}
	if strings.Contains(string(raw), dbPath) {
		t.Fatalf("SECURITY FAILURE: persisted DB config leaked local DSN: %s", string(raw))
	}

	// Simulate service restart: ResolveStartupConfig with v1 YAML must restore v2 and re-attach local DSN!
	restoredCfg, restored := engine.ResolveStartupConfig(ctx, "group-hq", db, yamlCfg)
	if !restored || restoredCfg.Version != 2 {
		t.Fatalf("expected restored v2 config, got restored=%v ver=%d", restored, restoredCfg.Version)
	}
	if _, ok := restoredCfg.Topology.Get("branch-north"); !ok {
		t.Fatalf("expected dynamically added node branch-north to survive restart")
	}
	me, ok := restoredCfg.Topology.Get("group-hq")
	if !ok || me.DB.DSN != dbPath {
		t.Fatalf("expected local DSN %q to be preserved after restore, got %+v", dbPath, me)
	}
}
