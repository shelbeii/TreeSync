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

func boolPtr(v bool) *bool { return &v }

// testLogin logs in via POST /api/v1/auth/login and returns the Bearer session token + user payload.
func testLogin(t *testing.T, handler http.Handler, username, password string) (string, consoleUserDTO) {
	t.Helper()
	body, _ := json.Marshal(map[string]string{"username": username, "password": password})
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", bytes.NewReader(body)))
	if rec.Code != http.StatusOK {
		t.Fatalf("login(%s) expected 200, got %d: %s", username, rec.Code, rec.Body.String())
	}
	var resp struct {
		Token string         `json:"token"`
		User  consoleUserDTO `json:"user"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Token == "" {
		t.Fatalf("login(%s) returned empty token", username)
	}
	return resp.Token, resp.User
}

// testCreateAndLoginUser creates a user as admin, logs in, completes forced password change, and returns the active token + user ID.
func testCreateAndLoginUser(t *testing.T, handler http.Handler, adminTok, username, initialPassword, finalPassword, role string) (string, string) {
	t.Helper()
	createBody, _ := json.Marshal(map[string]any{
		"username":     username,
		"display_name": username,
		"password":     initialPassword,
		"role":         role,
	})
	req := httptest.NewRequest(http.MethodPost, "/api/v1/users", bytes.NewReader(createBody))
	req.Header.Set("Authorization", "Bearer "+adminTok)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create user %s expected 201, got %d: %s", username, rec.Code, rec.Body.String())
	}
	var created struct {
		User consoleUserDTO `json:"user"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	tok, user := testLogin(t, handler, username, initialPassword)
	if !user.MustChangePassword {
		t.Fatalf("newly created user %s expected must_change_password=true", username)
	}
	chgBody, _ := json.Marshal(map[string]string{
		"current_password": initialPassword,
		"new_password":     finalPassword,
	})
	chgReq := httptest.NewRequest(http.MethodPost, "/api/v1/auth/change-password", bytes.NewReader(chgBody))
	chgReq.Header.Set("Authorization", "Bearer "+tok)
	chgRec := httptest.NewRecorder()
	handler.ServeHTTP(chgRec, chgReq)
	if chgRec.Code != http.StatusOK {
		t.Fatalf("change-password(%s) expected 200, got %d: %s", username, chgRec.Code, chgRec.Body.String())
	}
	var chgResp struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(chgRec.Body.Bytes(), &chgResp); err != nil {
		t.Fatal(err)
	}
	return chgResp.Token, created.User.ID
}

func TestAccountLoginForcedPasswordChangeAndRBAC(t *testing.T) {
	mgr, err := cluster.NewDemoClusterManager(t.TempDir(), "auth-rbac-secret", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	srv := NewServerWithOptions(mgr, ServerOptions{
		EnableDemoEndpoints: false,
		MetricsToken:        "prom-scrape-2026",
	})
	handler := srv.Handler()

	doReq := func(method, path, token, body string) *httptest.ResponseRecorder {
		var rdr *bytes.Reader
		if body != "" {
			rdr = bytes.NewReader([]byte(body))
		} else {
			rdr = bytes.NewReader(nil)
		}
		req := httptest.NewRequest(method, path, rdr)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	// 1. Unauthenticated /api/v1/auth/status reports account mode & unauthenticated
	rec := doReq(http.MethodGet, "/api/v1/auth/status", "", "")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"auth_mode":"account"`) || !strings.Contains(rec.Body.String(), `"authenticated":false`) {
		t.Fatalf("unexpected unauth status: %d %s", rec.Code, rec.Body.String())
	}

	// 2. Default admin login works and triggers forced password change gate
	tempAdminTok, adminUser := testLogin(t, handler, DefaultAdminUsername, DefaultAdminPassword)
	if !adminUser.MustChangePassword || adminUser.Role != "admin" {
		t.Fatalf("expected seeded admin must_change_password=true, got %+v", adminUser)
	}
	// Operational APIs MUST be blocked with 403 + must_change_password=true until password is changed
	rec = doReq(http.MethodGet, "/api/v1/cluster/overview", tempAdminTok, "")
	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), `"must_change_password":true`) {
		t.Fatalf("expected 403 must_change_password gate on overview, got %d %s", rec.Code, rec.Body.String())
	}
	rec = doReq(http.MethodGet, "/api/v1/users", tempAdminTok, "")
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 must_change_password gate on /api/v1/users, got %d", rec.Code)
	}

	// 3. Completing password change rotates token, invalidates old token, and unlocks console APIs
	rec = doReq(http.MethodPost, "/api/v1/auth/change-password", tempAdminTok,
		`{"current_password":"Admin@123","new_password":"NewAdmin#2026"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on change-password, got %d %s", rec.Code, rec.Body.String())
	}
	var chg struct {
		Token string         `json:"token"`
		User  consoleUserDTO `json:"user"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &chg); err != nil {
		t.Fatal(err)
	}
	if chg.Token == "" || chg.Token == tempAdminTok || chg.User.MustChangePassword {
		t.Fatalf("expected rotated token & must_change_password=false, got %+v", chg)
	}
	adminTok := chg.Token

	// Old token must be invalidated immediately
	if rec := doReq(http.MethodGet, "/api/v1/cluster/overview", tempAdminTok, ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected old token 401 after password change, got %d", rec.Code)
	}
	// New token accesses cluster overview & users
	if rec := doReq(http.MethodGet, "/api/v1/cluster/overview", adminTok, ""); rec.Code != http.StatusOK {
		t.Fatalf("expected new admin token 200 on overview, got %d %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(http.MethodGet, "/api/v1/users", adminTok, ""); rec.Code != http.StatusOK {
		t.Fatalf("expected admin 200 on GET /api/v1/users, got %d %s", rec.Code, rec.Body.String())
	}

	// 4. Self-protection & last-admin protection
	if rec := doReq(http.MethodDelete, "/api/v1/users/"+adminUser.ID, adminTok, ""); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 deleting self, got %d %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(http.MethodPatch, "/api/v1/users/"+adminUser.ID, adminTok, `{"enabled":false}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 disabling self, got %d %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(http.MethodPatch, "/api/v1/users/"+adminUser.ID, adminTok, `{"role":"operator"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 demoting self, got %d %s", rec.Code, rec.Body.String())
	}

	// 5. Admin creates operator & viewer accounts and verifies 3-tier RBAC boundaries
	opTok, opID := testCreateAndLoginUser(t, handler, adminTok, "ops_alice", "InitOps@123", "OpsAlice#2026", "operator")
	viewerTok, viewerID := testCreateAndLoginUser(t, handler, adminTok, "view_bob", "InitView@123", "ViewBob#2026", "viewer")

	// Operator can run operational writes (e.g. trigger sync), but MUST get 403 on ALL /api/v1/users* endpoints!
	if rec := doReq(http.MethodPost, "/api/v1/sync/trigger", opTok, `{}`); rec.Code != http.StatusOK {
		t.Fatalf("expected operator 200 on POST /api/v1/sync/trigger, got %d %s", rec.Code, rec.Body.String())
	}
	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/api/v1/users"},
		{http.MethodPost, "/api/v1/users"},
		{http.MethodPatch, "/api/v1/users/" + viewerID},
		{http.MethodPost, "/api/v1/users/" + viewerID + "/reset-password"},
		{http.MethodPost, "/api/v1/users/" + viewerID + "/unlock"},
		{http.MethodDelete, "/api/v1/users/" + viewerID},
	} {
		if rec := doReq(tc.method, tc.path, opTok, `{}`); rec.Code != http.StatusForbidden {
			t.Fatalf("SECURITY FAILURE: operator %s %s expected 403, got %d %s", tc.method, tc.path, rec.Code, rec.Body.String())
		}
	}

	// Viewer can GET overview & /metrics, cannot write, and cannot access /api/v1/users*
	if rec := doReq(http.MethodGet, "/api/v1/cluster/overview", viewerTok, ""); rec.Code != http.StatusOK {
		t.Fatalf("expected viewer 200 on GET overview, got %d", rec.Code)
	}
	if rec := doReq(http.MethodGet, "/metrics", viewerTok, ""); rec.Code != http.StatusOK {
		t.Fatalf("expected viewer 200 on GET /metrics, got %d", rec.Code)
	}
	if rec := doReq(http.MethodPost, "/api/v1/sync/trigger", viewerTok, `{}`); rec.Code != http.StatusForbidden {
		t.Fatalf("expected viewer 403 on POST sync/trigger, got %d", rec.Code)
	}
	if rec := doReq(http.MethodGet, "/api/v1/users", viewerTok, ""); rec.Code != http.StatusForbidden {
		t.Fatalf("expected viewer 403 on GET /api/v1/users, got %d", rec.Code)
	}

	// 6. Disabling operator immediately revokes active sessions and blocks future login
	if rec := doReq(http.MethodPatch, "/api/v1/users/"+opID, adminTok, `{"enabled":false}`); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 disabling operator, got %d %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(http.MethodGet, "/api/v1/cluster/overview", opTok, ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected disabled operator's active token 401, got %d", rec.Code)
	}
	if rec := doReq(http.MethodPost, "/api/v1/auth/login", "", `{"username":"ops_alice","password":"OpsAlice#2026"}`); rec.Code != http.StatusForbidden {
		t.Fatalf("expected disabled operator login 403, got %d %s", rec.Code, rec.Body.String())
	}

	// 7. Re-enable, brute-force lockout after 5 wrong passwords, and admin unlock
	if rec := doReq(http.MethodPatch, "/api/v1/users/"+opID, adminTok, `{"enabled":true}`); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 re-enabling operator, got %d", rec.Code)
	}
	for i := 1; i <= 4; i++ {
		rec := doReq(http.MethodPost, "/api/v1/auth/login", "", `{"username":"ops_alice","password":"WrongPassword!"}`)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("attempt %d expected 401, got %d %s", i, rec.Code, rec.Body.String())
		}
	}
	// 5th attempt triggers lock (429)
	if rec := doReq(http.MethodPost, "/api/v1/auth/login", "", `{"username":"ops_alice","password":"WrongPassword!"}`); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("5th failure expected 429 lockout, got %d %s", rec.Code, rec.Body.String())
	}
	// Even correct password is rejected while locked
	if rec := doReq(http.MethodPost, "/api/v1/auth/login", "", `{"username":"ops_alice","password":"OpsAlice#2026"}`); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("locked account with valid password expected 429, got %d", rec.Code)
	}
	// Admin unlocks user -> login succeeds again
	if rec := doReq(http.MethodPost, "/api/v1/users/"+opID+"/unlock", adminTok, `{}`); rec.Code != http.StatusOK {
		t.Fatalf("admin unlock expected 200, got %d %s", rec.Code, rec.Body.String())
	}
	opTok2, _ := testLogin(t, handler, "ops_alice", "OpsAlice#2026")

	// 8. Admin resets operator password -> existing session revoked + must_change_password re-enabled
	if rec := doReq(http.MethodPost, "/api/v1/users/"+opID+"/reset-password", adminTok, `{"password":"ResetOps@999"}`); rec.Code != http.StatusOK {
		t.Fatalf("admin reset-password expected 200, got %d %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(http.MethodGet, "/api/v1/cluster/overview", opTok2, ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected old session 401 after admin password reset, got %d", rec.Code)
	}
	_, resetUser := testLogin(t, handler, "ops_alice", "ResetOps@999")
	if !resetUser.MustChangePassword {
		t.Fatalf("expected must_change_password=true after admin password reset")
	}

	// 9. Logout revokes session
	if rec := doReq(http.MethodPost, "/api/v1/auth/logout", viewerTok, `{}`); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on logout, got %d", rec.Code)
	}
	if rec := doReq(http.MethodGet, "/api/v1/cluster/overview", viewerTok, ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected logged-out token 401, got %d", rec.Code)
	}

	// 10. Admin deletes viewer cleanly
	if rec := doReq(http.MethodDelete, "/api/v1/users/"+viewerID, adminTok, ""); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 deleting viewer, got %d %s", rec.Code, rec.Body.String())
	}
}
