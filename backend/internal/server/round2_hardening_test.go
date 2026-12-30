package server

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

func TestCircuitBreaker_MarkForcedOfflineFalseDoesNotWipeActiveBackoff(t *testing.T) {
	cb := NewPeerCircuitBreaker(2, 5*time.Second, 30*time.Second)
	cb.RecordFailure("peer-1", errors.New("dial timeout"))
	cb.RecordFailure("peer-1", errors.New("dial timeout"))
	if !cb.IsOffline("peer-1") {
		t.Fatal("expected peer-1 circuit to be OPEN after 2 failures")
	}
	// Routine sync cycles calling MarkForcedOffline(peer, false) for an online peer MUST NOT wipe CircuitOpen!
	cb.MarkForcedOffline("peer-1", false)
	if !cb.IsOffline("peer-1") {
		t.Fatal("MarkForcedOffline(false) unexpectedly wiped active CircuitOpen state!")
	}
	// Explicit forced offline -> forced online transition DOES reset cleanly.
	cb.MarkForcedOffline("peer-1", true)
	cb.MarkForcedOffline("peer-1", false)
	if cb.IsOffline("peer-1") {
		t.Fatal("expected explicit forced-offline -> online transition to clear circuit state")
	}
}

func TestDataPlaneHardening_AuthFenceTunnelAndMonotonicEdgeCheckpoint(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := storage.NewSQLiteAdapter(filepath.Join(dir, "east.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.ExecDDL(ctx, `CREATE TABLE items (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatal(err)
	}

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Name: "HQ", Role: "group", Online: true},
		{ID: "branch-east", Name: "East", Role: "branch", ParentID: "hq", Online: true},
		{ID: "branch-west", Name: "West", Role: "branch", ParentID: "hq", Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules: []*rules.SyncRule{
			{ID: "r1", TableName: "items", PrimaryKey: "id", ScopeType: rules.ScopeBroadcast, Enabled: true},
		},
	}
	eng, err := engine.NewNodeEngine(ctx, "branch-east", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	const sec = "r2-secret"
	agent := NewNodeAgent(eng, sec, true, time.Hour)
	mux := http.NewServeMux()
	agent.RegisterDataPlaneRoutes(mux)

	doReq := func(method, path, caller string, body []byte) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, "http://node"+path, bytes.NewReader(body))
		transport.SignRequest(req, sec, caller, body)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}

	// 1. Cross-branch sibling (branch-west) MUST be denied (403) on /events, /dlq, /schema, /row-meta/batch
	for _, p := range []string{"/api/v1/sync/events", "/api/v1/sync/dlq", "/api/v1/sync/schema"} {
		if rec := doReq(http.MethodGet, p, "branch-west", nil); rec.Code != http.StatusForbidden {
			t.Fatalf("expected 403 for sibling branch-west on %s, got %d", p, rec.Code)
		}
	}
	// Parent hq MUST be allowed (200)
	if rec := doReq(http.MethodGet, "/api/v1/sync/schema", "hq", nil); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for ancestor hq on /api/v1/sync/schema, got %d (%s)", rec.Code, rec.Body.String())
	}

	// 2. Tree-mode node MUST reject non-empty ?edge_id= on /api/v1/sync/tunnel
	if rec := doReq(http.MethodGet, "/api/v1/sync/tunnel?peer_id=hq&edge_id=e1", "hq", nil); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for edge_id tunnel in tree mode, got %d", rec.Code)
	}

	// 3. Warm standby MUST reject /api/v1/sync/recovery/fence with HTTP 503
	agent.EnableActiveStandbyLease("standby-pod", 10*time.Second)
	fenceBody := []byte(`{"peer_id":"hq"}`)
	if rec := doReq(http.MethodPost, transport.RecoveryFencePath, "hq", fenceBody); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 from warm standby on recovery/fence, got %d (%s)", rec.Code, rec.Body.String())
	}
	// Disable lease again for Graph monotonic checkpoint test
	agent.SetTuning(DefaultRuntimeTuning())

	// 4. Graph mode: handleRemoteEdgeCheckpoint must NOT rewind seq unless force=true
	g, err := topology.NewGraphTopology(2,
		[]*topology.GraphNode{
			{ID: "hq", Name: "HQ", Online: true},
			{ID: "branch-east", Name: "East", Online: true},
			{ID: "isolated", Name: "Isolated", Online: true},
		},
		[]*topology.SyncEdge{
			{ID: "e-hq-east", SourceNodeID: "hq", TargetNodeID: "branch-east", Enabled: true},
		}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	g.ControlPlaneNodeID = "hq"
	gCfg := &model.ClusterConfig{
		Version: 2,
		Mode:    "graph",
		Graph:   g,
		EdgeBindings: map[string]*rules.EdgeRuleBinding{
			"e-hq-east": {EdgeID: "e-hq-east", TableRules: []*rules.EdgeTableRule{{ID: "r1", Enabled: true, SourceTable: "items", PrimaryKey: "id"}}},
		},
	}
	if err := eng.HotReloadConfig(ctx, gCfg); err != nil {
		t.Fatal(err)
	}
	// Disconnected subgraph node "isolated" MUST be denied (403) on /api/v1/sync/schema
	if rec := doReq(http.MethodGet, "/api/v1/sync/schema", "isolated", nil); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for disconnected graph node on /schema, got %d", rec.Code)
	}
	// Set checkpoint to 10, then attempt rewind to 5 -> must remain 10!
	cp10 := []byte(`{"edge_id":"e-hq-east","direction":"push","seq":10}`)
	req10 := httptest.NewRequest(http.MethodPost, "http://node/api/v1/sync/edge/checkpoint", bytes.NewReader(cp10))
	req10.Header.Set(transport.HeaderRequestID, "req-cp-10")
	transport.SignRequest(req10, sec, "hq", cp10)
	rec10 := httptest.NewRecorder()
	mux.ServeHTTP(rec10, req10)
	if rec10.Code != http.StatusOK {
		t.Fatalf("expected 200 setting cp=10, got %d (%s)", rec10.Code, rec10.Body.String())
	}
	cp5 := []byte(`{"edge_id":"e-hq-east","direction":"push","seq":5}`)
	req5 := httptest.NewRequest(http.MethodPost, "http://node/api/v1/sync/edge/checkpoint", bytes.NewReader(cp5))
	req5.Header.Set(transport.HeaderRequestID, "req-cp-5")
	transport.SignRequest(req5, sec, "hq", cp5)
	rec5 := httptest.NewRecorder()
	mux.ServeHTTP(rec5, req5)
	if rec5.Code != http.StatusOK {
		t.Fatalf("expected 200 on non-forced lower cp=5, got %d", rec5.Code)
	}
	gotSeq, err := db.GetCheckpoint(ctx, storage.EdgeCheckpointKey("e-hq-east"), "push")
	if err != nil || gotSeq != 10 {
		t.Fatalf("expected monotonic edge checkpoint to stay at 10, got %d (err=%v)", gotSeq, err)
	}
}

func TestAdminWriteReplay_GzipReceiptReplaysCleanlyToPlainCaller(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "replay_gz.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	topo, _ := topology.NewTopology(1, []*topology.Node{{ID: "hq", Name: "HQ", Online: true}})
	eng, err := engine.NewNodeEngine(ctx, "hq", db, topology.CaptureTriggerOutbox, &model.ClusterConfig{Version: 1, Topology: topo})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	const sec = "gz-replay-sec"
	agent := NewNodeAgent(eng, sec, true, time.Hour)
	calls := 0
	handler := agent.guardAdminWriteReplay(func(w http.ResponseWriter, r *http.Request) {
		calls++
		payload := map[string]any{"ok": true, "blob": strings.Repeat("treesync-gzip-payload-", 120)}
		writeJSONForReq(w, r, http.StatusOK, payload)
	})

	body := []byte(`{"action":"test"}`)
	// First request accepts gzip -> response is gzip-encoded and stored in receipt
	req1 := httptest.NewRequest(http.MethodPost, "http://node/api/v1/sync/trigger", bytes.NewReader(body))
	req1.Header.Set("Accept-Encoding", "gzip")
	req1.Header.Set(transport.HeaderRequestID, "req-gz-1")
	transport.SignRequest(req1, sec, "hq", body)
	rec1 := httptest.NewRecorder()
	handler(rec1, req1)
	if rec1.Code != http.StatusOK || rec1.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("expected 200 gzip on first call, code=%d enc=%q", rec1.Code, rec1.Header().Get("Content-Encoding"))
	}

	// Retry WITHOUT Accept-Encoding: gzip MUST receive valid uncompressed JSON (not raw gzip binary)!
	req2 := httptest.NewRequest(http.MethodPost, "http://node/api/v1/sync/trigger", bytes.NewReader(body))
	req2.Header.Set(transport.HeaderRequestID, "req-gz-1")
	transport.SignRequest(req2, sec, "hq", body)
	rec2 := httptest.NewRecorder()
	handler(rec2, req2)
	if calls != 1 {
		t.Fatalf("expected idempotent replay without re-executing handler, calls=%d", calls)
	}
	if rec2.Code != http.StatusOK || rec2.Header().Get("Content-Encoding") != "" {
		t.Fatalf("expected plain 200 replay for non-gzip caller, code=%d enc=%q", rec2.Code, rec2.Header().Get("Content-Encoding"))
	}
	if !strings.Contains(rec2.Body.String(), `"ok":true`) {
		t.Fatalf("expected decompressed JSON body on replay, got %q", rec2.Body.String()[:min(80, rec2.Body.Len())])
	}

	// Retry WITH Accept-Encoding: gzip MUST receive valid gzipped JSON with Content-Encoding: gzip!
	req3 := httptest.NewRequest(http.MethodPost, "http://node/api/v1/sync/trigger", bytes.NewReader(body))
	req3.Header.Set("Accept-Encoding", "gzip")
	req3.Header.Set(transport.HeaderRequestID, "req-gz-1")
	transport.SignRequest(req3, sec, "hq", body)
	rec3 := httptest.NewRecorder()
	handler(rec3, req3)
	if rec3.Code != http.StatusOK || rec3.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("expected gzip 200 replay for gzip caller, code=%d enc=%q", rec3.Code, rec3.Header().Get("Content-Encoding"))
	}
	gr, err := gzip.NewReader(bytes.NewReader(rec3.Body.Bytes()))
	if err != nil {
		t.Fatalf("gzip.NewReader on replayed body: %v", err)
	}
	plain, _ := io.ReadAll(gr)
	_ = gr.Close()
	if !strings.Contains(string(plain), `"ok":true`) {
		t.Fatalf("unexpected gunzipped replay body: %q", string(plain)[:min(80, len(plain))])
	}
}

func TestLoadNodeFileConfig_MultiBytePasswordRuneLengthCheck(t *testing.T) {
	// "密码123" has 9 UTF-8 bytes (>= 8) but only 5 runes (< 8) -> MUST be rejected!
	cfgYAML := `
node_id: "hq"
cluster_secret: "secret-123"
console_admin_password: "密码123"
topology:
  version: 1
  nodes:
    - id: "hq"
      name: "HQ"
      role: "group"
      online: true
      db:
        driver: "sqlite"
        dsn: ":memory:"
`
	p := filepath.Join(t.TempDir(), "node.yaml")
	if err := os.WriteFile(p, []byte(cfgYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := LoadNodeFileConfig(p); err == nil {
		t.Fatal("expected 5-character multi-byte UTF-8 password to fail minimum rune length check")
	}
}
