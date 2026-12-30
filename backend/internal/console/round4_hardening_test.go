package console

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/cluster"
)

func TestRound4_ConcurrentWrongLoginBurstStrictlyEnforcesLockout(t *testing.T) {
	mgr, err := cluster.NewDemoClusterManager(t.TempDir(), "lockout-race-secret", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	srv := NewServerWithOptions(mgr, ServerOptions{})
	handler := srv.Handler()

	// Fire 12 concurrent wrong-password logins from distinct IPs (so IP rate limit doesn't mask username lockout).
	// Because handleLogin serializes per-username via loginUserLocks, attempts 1..4 return 401, attempt 5 locks
	// the account and returns 429, and attempts 6..12 see LockedUntilMs and return 429 — zero TOCTOU bypass!
	const burst = 12
	var got401, got429, gotOther atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < burst; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			body, _ := json.Marshal(map[string]string{
				"username": DefaultAdminUsername,
				"password": "WrongPassword@999",
			})
			req := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", bytes.NewReader(body))
			req.RemoteAddr = fmt.Sprintf("10.0.0.%d:12345", idx+1)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			switch rec.Code {
			case http.StatusUnauthorized:
				got401.Add(1)
			case http.StatusTooManyRequests:
				got429.Add(1)
			default:
				gotOther.Add(1)
			}
		}(i)
	}
	close(start)
	wg.Wait()

	if gotOther.Load() != 0 {
		t.Fatalf("unexpected non-401/429 statuses: %d", gotOther.Load())
	}
	want401 := int32(maxFailedLoginAttempts - 1)
	if got401.Load() != want401 {
		t.Fatalf("expected exactly %d 401 responses before 5th locks account under concurrent burst, got 401=%d 429=%d",
			want401, got401.Load(), got429.Load())
	}
	if got429.Load() != int32(burst)-want401 {
		t.Fatalf("expected %d locked (429) responses, got %d", int32(burst)-want401, got429.Load())
	}
}

func TestRound4_LoginRateLimitMapIsBoundedAndLongSessionTTLHonored(t *testing.T) {
	mgr, err := cluster.NewDemoClusterManager(t.TempDir(), "ttl-bound-secret", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// 1. SessionTTL > 7 days (e.g. 30 days) MUST raise effectiveMaxSessionLifetime()
	srv := NewServerWithOptions(mgr, ServerOptions{SessionTTL: 30 * 24 * time.Hour})
	if got := srv.effectiveMaxSessionLifetime(); got != 30*24*time.Hour {
		t.Fatalf("expected effectiveMaxSessionLifetime=30d when SessionTTL=30d, got %v", got)
	}

	// Default SessionTTL (24h) retains 7-day absolute ceiling
	srvDefault := NewServerWithOptions(mgr, ServerOptions{})
	if got := srvDefault.effectiveMaxSessionLifetime(); got != maxSessionLifetime {
		t.Fatalf("expected default effectiveMaxSessionLifetime=%v, got %v", maxSessionLifetime, got)
	}

	// 2. allowLoginAttempt bounds loginAttempts map size cleanly at maxTrackedLoginIPs
	now := time.Now()
	for i := 0; i < maxTrackedLoginIPs+50; i++ {
		ip := fmt.Sprintf("192.168.%d.%d", (i/250)%255, (i%250)+1)
		_ = srv.allowLoginAttempt(ip, now)
	}
	srv.loginLimitMu.Lock()
	n := len(srv.loginAttempts)
	srv.loginLimitMu.Unlock()
	if n > maxTrackedLoginIPs {
		t.Fatalf("loginAttempts map exceeded bound %d: got %d", maxTrackedLoginIPs, n)
	}
}
