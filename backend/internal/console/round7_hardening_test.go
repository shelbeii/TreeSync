package console

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/treesync/treesync/internal/cluster"
	"github.com/treesync/treesync/internal/storage"
	"golang.org/x/crypto/bcrypt"
)

// TestRound7_ChangePasswordLockoutAndAtomicTOCTOU verifies:
//  1. Repeated wrong current_password attempts on /api/v1/auth/password record login failures,
//     lock the account at maxFailedLoginAttempts, revoke the session, and return 429.
//  2. ChangePasswordAndRotateSession atomically rejects a stale expectedOldPasswordHash if an
//     admin resets the user's password concurrently (preventing TOCTOU resurrection of an old password flow).
func TestRound7_ChangePasswordLockoutAndAtomicTOCTOU(t *testing.T) {
	mgr, err := cluster.NewDemoClusterManager(t.TempDir(), "r7-pwd-lockout-secret", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	srv := NewServerWithOptions(mgr, ServerOptions{})
	handler := srv.Handler()

	// Step 1: Log in as default admin
	loginBody, _ := json.Marshal(map[string]string{
		"username": DefaultAdminUsername,
		"password": DefaultAdminPassword,
	})
	loginReq := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", bytes.NewReader(loginBody))
	loginReq.RemoteAddr = "10.99.0.1:44444"
	loginRec := httptest.NewRecorder()
	handler.ServeHTTP(loginRec, loginReq)
	if loginRec.Code != http.StatusOK {
		t.Fatalf("login failed: %d %s", loginRec.Code, loginRec.Body.String())
	}
	var loginResp struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(loginRec.Body.Bytes(), &loginResp); err != nil || loginResp.Token == "" {
		t.Fatalf("parse login token: %v body=%s", err, loginRec.Body.String())
	}

	// Step 2: Send maxFailedLoginAttempts wrong current_password requests to /api/v1/auth/change-password from distinct IPs
	for i := 1; i <= maxFailedLoginAttempts; i++ {
		body, _ := json.Marshal(map[string]string{
			"current_password": "DefinitelyWrongCurrent@999",
			"new_password":     "BrandNewValidPass@2026",
		})
		req := httptest.NewRequest(http.MethodPost, "/api/v1/auth/change-password", bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+loginResp.Token)
		req.RemoteAddr = "10.99.1." + string(rune('0'+i)) + ":55555"
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if i < maxFailedLoginAttempts {
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("attempt %d: expected 400 on wrong current_password, got %d %s", i, rec.Code, rec.Body.String())
			}
		} else {
			if rec.Code != http.StatusTooManyRequests {
				t.Fatalf("attempt %d: expected 429 lockout on final failed current_password, got %d %s", i, rec.Code, rec.Body.String())
			}
		}
	}

	// Step 3: Verify the previous token was revoked on lockout (401 on subsequent request).
	meReq := httptest.NewRequest(http.MethodGet, "/api/v1/auth/me", nil)
	meReq.Header.Set("Authorization", "Bearer "+loginResp.Token)
	meRec := httptest.NewRecorder()
	handler.ServeHTTP(meRec, meReq)
	if meRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected locked-out token to be revoked (401), got %d", meRec.Code)
	}

	// Step 4: Verify ChangePasswordAndRotateSession rejects stale expectedOldPasswordHash atomically!
	store := srv.authStore()
	if store == nil {
		t.Fatalf("authStore is nil")
	}
	ctx := context.Background()
	u, err := store.GetUserByUsername(ctx, DefaultAdminUsername)
	if err != nil {
		t.Fatal(err)
	}
	// Unlock admin cleanly via UnlockUser + UpdatePassword with a fresh hash.
	freshHash, err := bcrypt.GenerateFromPassword([]byte("AdminResetPass@2026"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.UnlockUser(ctx, u.UserID); err != nil {
		t.Fatal(err)
	}
	if err := store.UpdatePassword(ctx, u.UserID, string(freshHash), true, ""); err != nil {
		t.Fatal(err)
	}
	nowMs := time.Now().UnixMilli()
	// Attempt atomic swap with the OLD password hash (simulating stale concurrent request).
	newHash2, _ := bcrypt.GenerateFromPassword([]byte("StaleAttemptPass@2026"), bcrypt.MinCost)
	err = store.ChangePasswordAndRotateSession(ctx, u.UserID, u.PasswordHash, string(newHash2), storage.ConsoleSession{
		TokenHash:   "stale-rotated-token-hash",
		UserID:      u.UserID,
		CreatedAtMs: nowMs,
		ExpiresAtMs: nowMs + int64(time.Hour/time.Millisecond),
		LastSeenMs:  nowMs,
	}, nowMs)
	if !errors.Is(err, storage.ErrSessionNotFound) {
		t.Fatalf("expected ErrSessionNotFound on stale expectedOldPasswordHash, got %v", err)
	}
}

// TestRound7_TruncateStringPreservesValidUTF8 verifies rune-safe truncation for multi-byte UTF-8
// (Chinese/emoji) so PostgreSQL never rejects truncated user-agent / display_name strings with SQLSTATE 22021.
func TestRound7_TruncateStringPreservesValidUTF8(t *testing.T) {
	cjk := "华东分公司数据同步控制台运维账号测试字符串"
	for _, limit := range []int{1, 2, 3, 4, 5, 10, 64} {
		out := truncateString(cjk, limit)
		if !utf8.ValidString(out) {
			t.Fatalf("truncateString(%d) produced invalid UTF-8: %q", limit, out)
		}
		if len(out) > limit {
			t.Fatalf("truncateString(%d) exceeded byte limit: got %d bytes (%q)", limit, len(out), out)
		}
	}
	// Also verify invalid UTF-8 input bytes get sanitized cleanly.
	bad := "abc\xff\xfe中文"
	out := truncateString(bad, 10)
	if !utf8.ValidString(out) {
		t.Fatalf("truncateString did not sanitize invalid UTF-8: %q", out)
	}
}

// TestRound7_AuditReportCachePostClosePublishClosesFile verifies that publishing a temp report
// file after auditReportCache.close() immediately closes/cleans the file and returns "".
func TestRound7_AuditReportCachePostClosePublishClosesFile(t *testing.T) {
	mgr, err := cluster.NewDemoClusterManager(t.TempDir(), "r7-audit-cache-secret", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	var cache auditReportCache
	cache.close()

	root := mgr.RootAgent()
	tuning := root.Tuning()
	tuning.RepairTempDir = t.TempDir()
	root.SetTuning(tuning)

	details, err := root.OpenAuditDetails(context.Background())
	if err != nil {
		t.Fatalf("OpenAuditDetails: %v", err)
	}
	id := cache.publish(details, 1024)
	if id != "" {
		t.Fatalf("expected empty id when publishing to closed auditReportCache, got %q", id)
	}
	// Verify the SQLite audit file in the interactive audit dir was closed and removed.
	liveDir := root.InteractiveAuditTempDir()
	entries, err := os.ReadDir(liveDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.Name() != "lock" {
			t.Fatalf("expected post-close published AuditDetails temp file to be closed and removed, found %s", e.Name())
		}
	}
}
