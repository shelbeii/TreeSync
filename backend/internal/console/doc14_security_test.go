package console

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/cluster"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

// TS-DOC-14 P1-1:
// 1) /metrics MUST reject URL query parameter ?token=... for all token roles.
// 2) Authorization: Bearer / X-TreeSync-Token headers work for admin, readonly, and dedicated metrics tokens.
// 3) MetricsToken is strictly scoped to GET/HEAD /metrics and gets 403 on all console APIs and non-GET /metrics.
// 4) /api/v1/auth/status reports authenticated=false for MetricsToken so it cannot log into the Web Console.
func TestDoc14_P1_1_MetricsAuthHeaderOnlyAndDedicatedToken(t *testing.T) {
	mgr, err := cluster.NewDemoClusterManager(t.TempDir(), "doc14-auth-secret", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	const metricsTok = "prom-metrics-only-2026"

	srv := NewServerWithOptions(mgr, ServerOptions{
		DefaultAdminUsername:           "admin",
		DefaultAdminPassword:           "AdminPass#2026",
		DefaultAdminMustChangePassword: boolPtr(false),
		MetricsToken:                   metricsTok,
	})
	handler := srv.Handler()

	adminTok, _ := testLogin(t, handler, "admin", "AdminPass#2026")
	roTok, _ := testCreateAndLoginUser(t, handler, adminTok, "viewer1", "ViewerInit#1", "ViewerPass#2026", "viewer")

	// 1. Unauthenticated /metrics -> 401
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthenticated /metrics, got %d body=%s", rec.Code, rec.Body.String())
	}

	// 2. Query-string ?token=... MUST be rejected for admin, readonly, and metrics tokens alike!
	for _, tok := range []string{adminTok, roTok, metricsTok} {
		rec = httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics?token="+tok, nil))
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("SECURITY FAILURE: /metrics?token=%s must return 401, got %d", tok, rec.Code)
		}
		rec = httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/cluster/overview?token="+tok, nil))
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("SECURITY FAILURE: /api/v1/cluster/overview?token=%s must return 401, got %d", tok, rec.Code)
		}
	}

	// 3. Header-based auth succeeds on GET /metrics for admin, readonly, and metrics tokens.
	for _, tc := range []struct {
		name   string
		header string
		value  string
	}{
		{"admin_bearer", "Authorization", "Bearer " + adminTok},
		{"readonly_bearer", "Authorization", "Bearer " + roTok},
		{"metrics_bearer", "Authorization", "Bearer " + metricsTok},
		{"metrics_custom_header", "X-TreeSync-Token", metricsTok},
	} {
		req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		req.Header.Set(tc.header, tc.value)
		rec = httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: expected 200 on GET /metrics, got %d body=%s", tc.name, rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		for _, metric := range []string{
			"treesync_nodes_total 6",
			"treesync_nodes_online 6",
			"treesync_nodes_observable 6",
			"treesync_nodes_policy_restricted 0",
			"treesync_nodes_unreachable 0",
		} {
			if !strings.Contains(body, metric) {
				t.Fatalf("%s: /metrics missing %q", tc.name, metric)
			}
		}
	}

	// 4. MetricsToken MUST receive 403 on every non-/metrics endpoint and on mutating /metrics.
	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/api/v1/cluster/overview"},
		{http.MethodGet, "/api/v1/topology/nodes"},
		{http.MethodGet, "/api/v1/rules"},
		{http.MethodGet, "/api/v1/events"},
		{http.MethodPost, "/api/v1/cluster/sync"},
		{http.MethodPost, "/metrics"},
	} {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		req.Header.Set("Authorization", "Bearer "+metricsTok)
		rec = httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("MetricsToken %s %s expected 403, got %d body=%s", tc.method, tc.path, rec.Code, rec.Body.String())
		}
	}

	// 5. /api/v1/auth/status MUST NOT treat MetricsToken as console-authenticated.
	checkAuthStatus := func(tok string, wantAuth bool, wantRole string) {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/auth/status", nil)
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("auth/status HTTP %d", rec.Code)
		}
		var st struct {
			AuthRequired  bool   `json:"auth_required"`
			Authenticated bool   `json:"authenticated"`
			Role          string `json:"role"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &st); err != nil {
			t.Fatal(err)
		}
		if !st.AuthRequired || st.Authenticated != wantAuth || st.Role != wantRole {
			t.Fatalf("tok=%q got auth_required=%t authenticated=%t role=%q, want authenticated=%t role=%q",
				tok, st.AuthRequired, st.Authenticated, st.Role, wantAuth, wantRole)
		}
	}
	checkAuthStatus(metricsTok, false, "")
	checkAuthStatus(roTok, true, "viewer")
	checkAuthStatus(adminTok, true, "admin")

	// 6. Metrics-only mode (DisableAuth + MetricsToken): /metrics requires header token while console APIs remain open,
	// and presenting MetricsToken to console APIs is still explicitly forbidden (403).
	metricsOnlySrv := NewServerWithOptions(mgr, ServerOptions{DisableAuth: true, MetricsToken: metricsTok}).Handler()
	rec = httptest.NewRecorder()
	metricsOnlySrv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("metrics-only mode: unauthenticated /metrics expected 401, got %d", rec.Code)
	}
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.Header.Set("Authorization", "Bearer "+metricsTok)
	rec = httptest.NewRecorder()
	metricsOnlySrv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics-only mode: bearer MetricsToken /metrics expected 200, got %d", rec.Code)
	}
	req = httptest.NewRequest(http.MethodGet, "/api/v1/cluster/overview", nil)
	req.Header.Set("Authorization", "Bearer "+metricsTok)
	rec = httptest.NewRecorder()
	metricsOnlySrv.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("metrics-only mode: MetricsToken on /api/v1/cluster/overview expected 403, got %d", rec.Code)
	}
}

// TS-DOC-14 P2-5:
// Editing or deleting a node MUST return persisted per-node ConfigPublishResult receipts (including failed
// surviving nodes & error reasons) instead of returning a bare success status that masks propagation failures;
// once the offline node recovers, /api/v1/topology/config/sync converges and updates the receipt to applied.
func TestDoc14_P2_5_NodeUpdateAndDeletePublishReceiptsAndSyncRecovery(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	const secret = "doc14-publish-secret"

	makeDB := func(name string) storage.DBAdapter {
		db, err := storage.NewSQLiteAdapter(filepath.Join(tmp, name+".db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	hqDB := makeDB("hq")
	aDB := makeDB("branch_a")
	bDB := makeDB("branch_b")
	tempDB := makeDB("branch_temp")

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "group-hq", Name: "Group HQ", Role: "group", Online: true},
		{ID: "branch-a", Name: "Branch A", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
		{ID: "branch-b", Name: "Branch B", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
		{ID: "branch-temp", Name: "Branch Temp", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg1 := &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules: []*rules.SyncRule{
			{ID: "r-orders", TableName: "biz_orders", PrimaryKey: "id", Enabled: true, ScopeType: rules.ScopeBroadcast},
		},
	}

	makeAgent := func(nodeID string, db storage.DBAdapter) (*engine.NodeEngine, *server.NodeAgent, string) {
		eng, err := engine.NewNodeEngine(ctx, nodeID, db, topology.CaptureTriggerOutbox, cfg1)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = eng.Close() })
		ag := server.NewNodeAgent(eng, secret, false, time.Hour)
		addr, err := ag.ListenAndServe("127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ag.Stop)
		return eng, ag, addr
	}

	hqEng, hqAgent, hqAddr := makeAgent("group-hq", hqDB)
	aEng, _, aAddr := makeAgent("branch-a", aDB)
	bEng, _, bAddr := makeAgent("branch-b", bDB)
	tempEng, _, tempAddr := makeAgent("branch-temp", tempDB)

	// Wrap branch-b behind a toggleable proxy so we can deterministically simulate outage & recovery on the exact same URL.
	bURL, err := url.Parse(bAddr)
	if err != nil {
		t.Fatal(err)
	}
	bProxy := httputil.NewSingleHostReverseProxy(bURL)
	var bDown atomic.Bool
	bGateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if bDown.Load() {
			http.Error(w, "branch-b simulated network outage", http.StatusServiceUnavailable)
			return
		}
		bProxy.ServeHTTP(w, r)
	}))
	defer bGateway.Close()

	topo2 := topo.Clone()
	topo2.Nodes["group-hq"].Endpoint = hqAddr
	topo2.Nodes["branch-a"].Endpoint = aAddr
	topo2.Nodes["branch-b"].Endpoint = bGateway.URL
	topo2.Nodes["branch-temp"].Endpoint = tempAddr
	cfg2 := &model.ClusterConfig{Version: 2, Topology: topo2, Rules: cfg1.Rules}
	for _, eng := range []*engine.NodeEngine{hqEng, aEng, bEng, tempEng} {
		if err := eng.HotReloadConfig(ctx, cfg2); err != nil {
			t.Fatal(err)
		}
	}

	mgr := cluster.NewStandaloneManager(hqAgent, cfg2)
	defer mgr.Close()
	handler := NewServer(mgr).Handler()

	// Take branch-b offline before editing branch-a.
	bDown.Store(true)

	updateBody, _ := json.Marshal(map[string]any{
		"name":      "Branch A Renamed",
		"biz_codes": []string{"EAST-01"},
	})
	req := httptest.NewRequest(http.MethodPut, "/api/v1/topology/nodes/branch-a", bytes.NewReader(updateBody))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT /api/v1/topology/nodes/branch-a HTTP %d: %s", rec.Code, rec.Body.String())
	}

	var updateResp struct {
		ID              string                     `json:"id"`
		Name            string                     `json:"name"`
		ConfigVersion   int64                      `json:"config_version"`
		Publish         *model.ConfigPublishResult `json:"publish"`
		PropagateErrors map[string]string          `json:"propagate_errors"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &updateResp); err != nil {
		t.Fatalf("decode update response: %v", err)
	}
	if updateResp.ID != "branch-a" || updateResp.Name != "Branch A Renamed" {
		t.Fatalf("expected backward-compatible flat node fields, got id=%q name=%q", updateResp.ID, updateResp.Name)
	}
	if updateResp.Publish == nil {
		t.Fatalf("expected non-nil publish report on node update")
	}
	if updateResp.Publish.AppliedNodes >= updateResp.Publish.TotalNodes {
		t.Fatalf("expected partial publish while branch-b is down, got applied=%d total=%d",
			updateResp.Publish.AppliedNodes, updateResp.Publish.TotalNodes)
	}
	if updateResp.PropagateErrors["branch-b"] == "" {
		t.Fatalf("expected propagate_errors for branch-b, got %+v", updateResp.PropagateErrors)
	}
	nodeStatusMap := map[string]model.NodePublishStatus{}
	for _, ns := range updateResp.Publish.Nodes {
		nodeStatusMap[ns.NodeID] = ns
	}
	if nodeStatusMap["branch-a"].Status != "applied" {
		t.Fatalf("expected branch-a applied, got %+v", nodeStatusMap["branch-a"])
	}
	if nodeStatusMap["branch-b"].Status != "failed" || nodeStatusMap["branch-b"].Error == "" {
		t.Fatalf("expected branch-b failed with error reason, got %+v", nodeStatusMap["branch-b"])
	}

	// Verify /api/v1/topology/config/publish-status persists this receipt.
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/topology/config/publish-status", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"branch-b"`) {
		t.Fatalf("publish-status HTTP %d body=%s", rec.Code, rec.Body.String())
	}

	// Now delete branch-temp while branch-b is STILL offline -> delete response MUST also return publish receipts!
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodDelete, "/api/v1/topology/nodes/branch-temp", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("DELETE /api/v1/topology/nodes/branch-temp HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var delResp struct {
		Deleted         string                     `json:"deleted"`
		ConfigVersion   int64                      `json:"config_version"`
		Publish         *model.ConfigPublishResult `json:"publish"`
		PropagateErrors map[string]string          `json:"propagate_errors"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &delResp); err != nil {
		t.Fatalf("decode delete response: %v", err)
	}
	if delResp.Deleted != "branch-temp" || delResp.Publish == nil {
		t.Fatalf("expected deleted=branch-temp and publish report, got %+v", delResp)
	}
	if delResp.Publish.TotalNodes != 3 || delResp.Publish.AppliedNodes != 2 {
		t.Fatalf("expected 2/3 applied after deleting branch-temp with branch-b down, got %d/%d",
			delResp.Publish.AppliedNodes, delResp.Publish.TotalNodes)
	}
	if delResp.PropagateErrors["branch-b"] == "" {
		t.Fatalf("expected propagate_errors for surviving offline branch-b on delete, got %+v", delResp.PropagateErrors)
	}

	// Bring branch-b back online and trigger config/sync -> receipt MUST converge to 3/3 applied!
	bDown.Store(false)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/topology/config/sync", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/topology/config/sync HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var syncResp struct {
		Status  string                     `json:"status"`
		Publish *model.ConfigPublishResult `json:"publish"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &syncResp); err != nil {
		t.Fatal(err)
	}
	if syncResp.Publish == nil || syncResp.Publish.AppliedNodes != 3 || syncResp.Publish.TotalNodes != 3 {
		t.Fatalf("expected full convergence 3/3 after recovery sync, got %+v", syncResp.Publish)
	}
	for _, ns := range syncResp.Publish.Nodes {
		if ns.Status != "applied" {
			t.Fatalf("expected node %s applied after recovery sync, got %+v", ns.NodeID, ns)
		}
	}
}
