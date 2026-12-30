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

func TestDeepAudit_ConsoleSecurityHeadersBastionPathsEndpointSSRFAndGuards(t *testing.T) {
	mgr, err := cluster.NewDemoClusterManager(t.TempDir(), "deep-audit-console-secret", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	srv := NewServerWithOptions(mgr, ServerOptions{
		DefaultAdminUsername:           "admin",
		DefaultAdminPassword:           "AdminPass#2026",
		DefaultAdminMustChangePassword: boolPtr(false),
	})
	h := srv.Handler()
	adminTok, adminUser := testLogin(t, h, "admin", "AdminPass#2026")

	doAuthReq := func(method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+adminTok)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// 1. Security headers present on /api/v1/* responses
	rec := doAuthReq(http.MethodGet, "/api/v1/cluster/overview", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("overview HTTP %d: %s", rec.Code, rec.Body.String())
	}
	for k, want := range map[string]string{
		"X-Content-Type-Options": "nosniff",
		"X-Frame-Options":        "DENY",
		"Referrer-Policy":        "no-referrer",
		"Cache-Control":          "no-store",
	} {
		if got := rec.Header().Get(k); got != want {
			t.Fatalf("security header %s = %q, want %q", k, got, want)
		}
	}

	// 2. Reject server-local filesystem paths in bastion config via REST API
	bastionFilePayload, _ := json.Marshal(map[string]any{
		"id":             "node-evil-1",
		"name":           "Evil Node",
		"parent_id":      "group-hq",
		"endpoint":       "http://10.0.0.5:27310",
		"transport_mode": "ssh_bastion",
		"bastion": map[string]any{
			"enabled":          true,
			"host":             "10.0.0.10",
			"port":             22,
			"username":         "root",
			"private_key_path": "/etc/passwd",
		},
	})
	if rec := doAuthReq(http.MethodPost, "/api/v1/topology/nodes", string(bastionFilePayload)); rec.Code != http.StatusBadRequest {
		t.Fatalf("SECURITY FAILURE: bastion.private_key_path via REST API must return 400, got %d: %s", rec.Code, rec.Body.String())
	}

	// 3. Strict endpoint URL validation (reject userinfo, non-root path, query string)
	for _, badEP := range []string{
		"http://user:pass@10.0.0.5:27310",
		"http://10.0.0.5:27310/internal/admin",
		"http://10.0.0.5:27310?x=1",
		"file:///etc/passwd",
	} {
		payload, _ := json.Marshal(map[string]any{
			"id":        "node-bad-ep",
			"name":      "Bad EP",
			"parent_id": "group-hq",
			"endpoint":  badEP,
		})
		if rec := doAuthReq(http.MethodPost, "/api/v1/topology/nodes", string(payload)); rec.Code != http.StatusBadRequest {
			t.Fatalf("SECURITY FAILURE: invalid endpoint %q must return 400, got %d: %s", badEP, rec.Code, rec.Body.String())
		}
	}

	// 4. Unknown node_id on POST /api/v1/gc/run returns HTTP 404 (never silently GCs root!)
	if rec := doAuthReq(http.MethodPost, "/api/v1/gc/run", `{"node_id":"nonexistent-node-xyz"}`); rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 on unknown gc node_id, got %d: %s", rec.Code, rec.Body.String())
	}

	// 5. Admin cannot self-reset password via /api/v1/users/{selfId}/reset-password
	if rec := doAuthReq(http.MethodPost, "/api/v1/users/"+adminUser.ID+"/reset-password", `{"password":"NewReset#2026"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on admin self-reset-password, got %d: %s", rec.Code, rec.Body.String())
	}

	// 6. Password validation counts UTF-8 runes (3 Chinese chars = 9 bytes must still be rejected as <8 runes!)
	if rec := doAuthReq(http.MethodPost, "/api/v1/users", `{"username":"utf8user","password":"密码短","role":"viewer"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for 3-rune multi-byte password, got %d: %s", rec.Code, rec.Body.String())
	}

	// 7. Graph mode: reject invalid repair_mode (400), unknown template delete (404), and bastion file path in draft (400)
	gMgr, err := cluster.NewGraphDemoClusterManager(t.TempDir(), "deep-audit-graph-secret", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer gMgr.Close()
	gh := NewServer(gMgr).Handler()

	doGraphReq := func(method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, bytes.NewReader([]byte(body)))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		gh.ServeHTTP(rec, req)
		return rec
	}
	if rec := doGraphReq(http.MethodDelete, "/api/v1/graph/templates/does-not-exist", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 deleting nonexistent template, got %d: %s", rec.Code, rec.Body.String())
	}
	if rec := doGraphReq(http.MethodPost, "/api/v1/graph/edges/edge-hq-east/repair", `{"table_name":"biz_work_orders","repair_mode":"DROP_ALL"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid graph repair_mode, got %d: %s", rec.Code, rec.Body.String())
	}
	badDraft := `{"base_version":1,"graph":{"version":1,"nodes":{"hq-main":{"id":"hq-main","name":"HQ","endpoint":"http://127.0.0.1:18080/badpath"}},"edges":{"e1":{"id":"e1","source_node_id":"hq-main","target_node_id":"hq-main","bastion":{"enabled":true,"host":"1.1.1.1","known_hosts_path":"/etc/hosts"}}}}}`
	if rec := doGraphReq(http.MethodPut, "/api/v1/graph/draft", badDraft); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for bad endpoint/bastion path in graph draft, got %d: %s", rec.Code, rec.Body.String())
	}
}
