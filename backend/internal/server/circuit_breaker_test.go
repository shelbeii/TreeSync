package server

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/storage"
)

func TestPeerCircuitBreakerLifecycleAndExponentialBackoff(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	cb := NewPeerCircuitBreaker(2, 2*time.Second, 10*time.Second)
	cb.nowFn = func() time.Time { return now }

	// Initially CLOSED & allowed
	if !cb.Allow("branch-a") || cb.IsOffline("branch-a") {
		t.Fatal("fresh peer should be CLOSED and allowed")
	}

	// 1st failure: still CLOSED (below threshold=2)
	cb.RecordFailure("branch-a", errors.New("timeout 1"))
	if cb.IsOffline("branch-a") || !cb.Allow("branch-a") {
		t.Fatal("1st failure below threshold must keep circuit CLOSED")
	}

	// 2nd failure: hits threshold -> OPEN with 2s backoff
	cb.RecordFailure("branch-a", errors.New("timeout 2"))
	if !cb.IsOffline("branch-a") {
		t.Fatal("2nd failure must mark peer offline (OPEN)")
	}
	if cb.Allow("branch-a") {
		t.Fatal("OPEN circuit within backoff window must reject dials")
	}

	// Advance 1.5s -> still blocked
	now = now.Add(1500 * time.Millisecond)
	if cb.Allow("branch-a") {
		t.Fatal("OPEN circuit must still reject before 2s backoff expires")
	}

	// Advance to +2s -> transitions to HALF_OPEN and allows probe
	now = now.Add(600 * time.Millisecond)
	if !cb.Allow("branch-a") {
		t.Fatal("OPEN circuit past 2s backoff must transition to HALF_OPEN and allow probe")
	}
	if snap := cb.Snapshot()["branch-a"]; snap.State != CircuitHalfOpen {
		t.Fatalf("expected HALF_OPEN state, got %s", snap.State)
	}

	// Probe fails (3rd failure) -> OPEN again with doubled 4s backoff
	cb.RecordFailure("branch-a", errors.New("timeout 3"))
	if cb.Allow("branch-a") {
		t.Fatal("failed probe must reopen circuit")
	}
	now = now.Add(3 * time.Second)
	if cb.Allow("branch-a") {
		t.Fatal("4s backoff should still block at +3s")
	}
	now = now.Add(1500 * time.Millisecond)
	if !cb.Allow("branch-a") {
		t.Fatal("4s backoff should allow probe at +4.5s")
	}

	// Probe succeeds -> immediately returns to CLOSED & online
	cb.RecordSuccess("branch-a")
	if cb.IsOffline("branch-a") || !cb.Allow("branch-a") {
		t.Fatal("RecordSuccess must immediately restore peer to CLOSED")
	}
}

func TestRuntimeTuningDefaults(t *testing.T) {
	var tuning RuntimeTuning
	tuning.Normalize()
	if tuning.BatchSize != 500 || tuning.MaxConcurrency != 16 || tuning.FailoverThreshold != 2 || tuning.DBMaxOpenConns != 50 || tuning.ApplyShards != 8 || tuning.LeaseTTLSec != 15 {
		t.Fatalf("unexpected normalized defaults: %+v", tuning)
	}
}

func TestPeerCircuitBreaker_HalfOpenSingleProbeGate(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	cb := NewPeerCircuitBreaker(2, 2*time.Second, 10*time.Second)
	cb.nowFn = func() time.Time { return now }

	cb.RecordFailure("branch-x", errors.New("err1"))
	cb.RecordFailure("branch-x", errors.New("err2"))
	if !cb.IsOffline("branch-x") {
		t.Fatal("expected OPEN")
	}

	// Advance past backoff -> 10 concurrent goroutines race Allow("branch-x")
	now = now.Add(3 * time.Second)
	var allowed atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if cb.Allow("branch-x") {
				allowed.Add(1)
			}
		}()
	}
	wg.Wait()
	if allowed.Load() != 1 {
		t.Fatalf("HALF_OPEN single-probe gate must allow strictly 1 concurrent caller, allowed=%d", allowed.Load())
	}

	// While probe is in flight, subsequent Allow must still return false
	if cb.Allow("branch-x") {
		t.Fatal("second Allow while HALF_OPEN probe is in-flight must return false")
	}

	// Probe succeeds -> CLOSED and all callers allowed again
	cb.RecordSuccess("branch-x")
	if !cb.Allow("branch-x") || !cb.Allow("branch-x") {
		t.Fatal("CLOSED breaker must allow all callers")
	}
}

func TestLeaseGuard_ActiveStandbyElectionCrashTakeoverAndGracefulHandoff(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "ha-lease.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatalf("init sys tables: %v", err)
	}

	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	nowMu := sync.Mutex{}
	getNow := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}

	guardA := NewLeaseGuard(db, "group-hq", "inst-A", 10*time.Second)
	guardB := NewLeaseGuard(db, "group-hq", "inst-B", 10*time.Second)
	guardA.nowFn = getNow
	guardB.nowFn = getNow

	// 1. Instance A acquires initial lease (term 1); Instance B stays standby
	okA, err := guardA.TryAcquireOrRenew(ctx)
	if err != nil || !okA || !guardA.IsLeader() || guardA.FencingTerm() != 1 {
		t.Fatalf("guardA initial acquire failed: ok=%v term=%d err=%v", okA, guardA.FencingTerm(), err)
	}
	okB, err := guardB.TryAcquireOrRenew(ctx)
	if err != nil || okB || guardB.IsLeader() {
		t.Fatalf("guardB must stay warm standby while guardA lease is valid: ok=%v err=%v", okB, err)
	}

	// 2. Simulate sudden kill -9 on Instance A: clock advances +11s past 10s TTL -> Instance B takes over (term 2)
	nowMu.Lock()
	now = now.Add(11 * time.Second)
	nowMu.Unlock()

	okB, err = guardB.TryAcquireOrRenew(ctx)
	if err != nil || !okB || !guardB.IsLeader() || guardB.FencingTerm() != 2 {
		t.Fatalf("guardB crash-TTL takeover failed: ok=%v term=%d err=%v", okB, guardB.FencingTerm(), err)
	}
	// If A somehow wakes up from GC pause, it sees B holds unexpired lease and steps down immediately!
	okA, err = guardA.TryAcquireOrRenew(ctx)
	if err != nil || okA || guardA.IsLeader() {
		t.Fatalf("stale guardA must step down when guardB owns unexpired lease: ok=%v err=%v", okA, err)
	}

	// 3. Planned rolling restart: guardB calls Release() -> guardA takes over IMMEDIATELY without waiting for TTL!
	if err := guardB.Release(ctx); err != nil {
		t.Fatalf("guardB Release failed: %v", err)
	}
	if guardB.IsLeader() {
		t.Fatal("guardB must not report leader after Release")
	}
	okA, err = guardA.TryAcquireOrRenew(ctx)
	if err != nil || !okA || !guardA.IsLeader() || guardA.FencingTerm() != 3 {
		t.Fatalf("guardA immediate graceful handoff failed: ok=%v term=%d err=%v", okA, guardA.FencingTerm(), err)
	}
}

func TestCircuitBreaker_ForcedOfflinePreservedAndHalfOpenAutoRecovery(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	cb := NewPeerCircuitBreaker(2, 2*time.Second, 10*time.Second)
	cb.nowFn = func() time.Time { return now }

	// 1. RecordSuccess must NOT undo operator-set forcedOffline
	cb.MarkForcedOffline("branch-paused", true)
	cb.RecordSuccess("branch-paused")
	if !cb.IsOffline("branch-paused") || cb.Allow("branch-paused") {
		t.Fatal("RecordSuccess must preserve forcedOffline paused state")
	}

	// 2. Stuck HALF_OPEN probe auto-recovers after halfOpenTimeout (30s)
	cb.RecordFailure("branch-stuck", errors.New("e1"))
	cb.RecordFailure("branch-stuck", errors.New("e2"))
	now = now.Add(3 * time.Second)
	if !cb.Allow("branch-stuck") {
		t.Fatal("expected initial HALF_OPEN probe allowed")
	}
	if cb.Allow("branch-stuck") {
		t.Fatal("second concurrent probe must be blocked within halfOpenTimeout")
	}
	now = now.Add(31 * time.Second)
	if !cb.Allow("branch-stuck") {
		t.Fatal("expected stuck HALF_OPEN probe to auto-expire after 30s timeout")
	}
}

func TestConfigLoader_StrictEnvExpansionAndRepairModeValidation(t *testing.T) {
	t.Setenv("TS_TEST_SECRET", "my-secret-val")

	// Literal '$' in passwords preserved; ${VAR} and ${VAR:-default} expanded
	out, err := expandBracedEnv(`pass: "P$ssw0rd!" secret: "${TS_TEST_SECRET}" opt: "${TS_UNSET_OPT:-fallback}"`)
	if err != nil {
		t.Fatalf("expandBracedEnv unexpected error: %v", err)
	}
	if out != `pass: "P$ssw0rd!" secret: "my-secret-val" opt: "fallback"` {
		t.Fatalf("unexpected expanded result: %q", out)
	}
	// Unset required ${VAR} fails fast
	if _, err := expandBracedEnv(`secret: "${TS_DEFINITELY_UNSET_VAR}"`); err == nil {
		t.Fatal("expected error on unset ${TS_DEFINITELY_UNSET_VAR}")
	}

	// Repair mode validation: empty defaults to safe MERGE_KEEP_SOURCE; invalid typo returns error
	if m, err := ValidateRepairMode(""); err != nil || m != "MERGE_KEEP_SOURCE" {
		t.Fatalf("empty repair_mode must default to MERGE_KEEP_SOURCE, got (%q, %v)", m, err)
	}
	if _, err := ValidateRepairMode("MERGE_KEEP_SRC"); err == nil {
		t.Fatal("invalid repair_mode typo must return error, not silently map to SOURCE_WINS")
	}
}

func TestAllDeployAndE2EYAMLConfigsValid(t *testing.T) {
	e2eMatches, err := filepath.Glob(filepath.Join("..", "..", "..", "deploy", "e2e", "configs", "*.yaml"))
	if err != nil || len(e2eMatches) < 9 {
		t.Fatalf("expected >= 9 deploy/e2e/configs/*.yaml files, got %d (err=%v)", len(e2eMatches), err)
	}
	for _, p := range e2eMatches {
		fc, cfg, err := LoadNodeFileConfig(p)
		if err != nil {
			t.Fatalf("LoadNodeFileConfig(%s) failed: %v", p, err)
		}
		// Enforce least-privilege E2E config invariant: only local node carries DB DSN & bastion password!
		for _, n := range cfg.Topology.AllSorted() {
			if n.ID == fc.NodeID {
				if n.DB.DSN == "" {
					t.Fatalf("%s: local node %s must declare db.dsn", p, n.ID)
				}
			} else {
				if n.DB.DSN != "" {
					t.Fatalf("%s: non-local node %s must NOT embed plaintext db.dsn (least privilege)", p, n.ID)
				}
				if n.Bastion.Password != "" {
					t.Fatalf("%s: non-local node %s must NOT embed plaintext bastion.password", p, n.ID)
				}
			}
		}
	}

	prodMatches, err := filepath.Glob(filepath.Join("..", "..", "..", "deploy", "config", "*.yaml"))
	if err != nil || len(prodMatches) < 3 {
		t.Fatalf("expected >= 3 deploy/config/*.yaml files, got %d (err=%v)", len(prodMatches), err)
	}
	t.Setenv("TREESYNC_CLUSTER_SECRET", "local-config-test-secret")
	t.Setenv("TREESYNC_DB_DSN", "treesync:test-pass@tcp(127.0.0.1:3306)/treesync_biz?parseTime=true")
	for _, p := range prodMatches {
		fc, cfg, err := LoadNodeFileConfig(p)
		if err != nil {
			t.Fatalf("LoadNodeFileConfig(%s) failed: %v", p, err)
		}
		// Enforce least-privilege production config template invariant: only local node carries db.dsn!
		for _, n := range cfg.Topology.AllSorted() {
			if n.ID != fc.NodeID && n.DB.DSN != "" {
				t.Fatalf("%s: non-local node %s must NOT embed plaintext db.dsn", p, n.ID)
			}
		}
	}
}
