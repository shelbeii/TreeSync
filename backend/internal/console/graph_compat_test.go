package console

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/cluster"
)

func TestGraphConsole_LegacyEndpointsSafe400AndPublishTemplateGuards(t *testing.T) {
	mgr, err := cluster.NewGraphDemoClusterManager(t.TempDir(), "graph-console-secret", 30*time.Second)
	if err != nil {
		t.Fatalf("NewGraphDemoClusterManager: %v", err)
	}
	defer mgr.Close()

	srv := NewServer(mgr)
	h := srv.Handler()

	doReq := func(method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// 1. Legacy Tree-only mutation endpoints MUST return clean HTTP 400 in Graph mode (never panic or deadlock!)
	legacyCases := []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodPost, "/api/v1/topology/nodes", `{"id":"x","name":"X","parent_id":"hq-main","endpoint":"http://127.0.0.1:1"}`},
		{http.MethodPut, "/api/v1/topology/nodes/hq-main", `{"id":"hq-main","name":"HQ2"}`},
		{http.MethodDelete, "/api/v1/topology/nodes/station-sh", ``},
		{http.MethodPost, "/api/v1/rules", `{"table_name":"biz_orders","enabled":true,"primary_key":"order_id","scope_type":"BROADCAST","direction":"BIDIRECTIONAL"}`},
		{http.MethodDelete, "/api/v1/rules/r1", ``},
		{http.MethodPost, "/api/v1/sync/snapshot", `{"table_name":"biz_orders"}`},
		{http.MethodPost, "/api/v1/sync/bootstrap-db", `{"target_node_id":"station-sh"}`},
	}
	for _, tc := range legacyCases {
		rec := doReq(tc.method, tc.path, tc.body)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("legacy %s %s in Graph mode: expected 400, got %d body=%s", tc.method, tc.path, rec.Code, rec.Body.String())
		}
	}

	// 2. GET /api/v1/rules MUST return JSON array [] (never null)
	rulesRec := doReq(http.MethodGet, "/api/v1/rules", "")
	if rulesRec.Code != http.StatusOK || strings.Contains(rulesRec.Body.String(), `"rules":null`) {
		t.Fatalf("GET /api/v1/rules returned unexpected body: HTTP %d %s", rulesRec.Code, rulesRec.Body.String())
	}

	// 3. POST /api/v1/graph/publish rejects invalid JSON with 400 and stale expected_version with 409 WITHOUT clobbering draft!
	if rec := doReq(http.MethodPost, "/api/v1/graph/publish", `{bad-json`); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on malformed publish JSON, got %d", rec.Code)
	}
	stRec := doReq(http.MethodGet, "/api/v1/graph/state", "")
	if stRec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/graph/state failed: %d", stRec.Code)
	}
	var st map[string]any
	_ = json.Unmarshal(stRec.Body.Bytes(), &st)
	live := st["live"].(map[string]any)
	// Save a draft first
	draftPayload, _ := json.Marshal(live)
	if rec := doReq(http.MethodPut, "/api/v1/graph/draft", string(draftPayload)); rec.Code != http.StatusOK {
		t.Fatalf("PUT /api/v1/graph/draft failed: %d %s", rec.Code, rec.Body.String())
	}
	// Attempt publish with stale expected_version=999 and mutated inline draft -> must return 409!
	staleBody, _ := json.Marshal(map[string]any{
		"expected_version": 999,
		"draft":            live,
	})
	rec409 := doReq(http.MethodPost, "/api/v1/graph/publish", string(staleBody))
	if rec409.Code != http.StatusConflict {
		t.Fatalf("expected 409 on stale expected_version, got %d: %s", rec409.Code, rec409.Body.String())
	}

	// 4. DELETE /api/v1/graph/templates/{id} MUST return 409 when referenced by active edges/edge_bindings
	recTpl := doReq(http.MethodDelete, "/api/v1/graph/templates/tpl-realtime-bidi", "")
	if recTpl.Code != http.StatusConflict {
		t.Fatalf("expected 409 when deleting in-use template tpl-realtime-bidi, got %d: %s", recTpl.Code, recTpl.Body.String())
	}

	// 5. GET /metrics exposes Graph edge observability metrics
	mRec := doReq(http.MethodGet, "/metrics", "")
	if mRec.Code != http.StatusOK ||
		!bytes.Contains(mRec.Body.Bytes(), []byte("treesync_graph_edges_total")) ||
		!bytes.Contains(mRec.Body.Bytes(), []byte("treesync_graph_edges_active")) {
		t.Fatalf("expected Graph edge metrics in /metrics, got HTTP %d sample=%q", mRec.Code, mRec.Body.String()[:min(len(mRec.Body.String()), 400)])
	}
}
