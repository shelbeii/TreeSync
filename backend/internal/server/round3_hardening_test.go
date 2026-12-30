package server

import (
	"errors"
	"testing"
	"time"
)

func TestRound3_CircuitBreaker_HalfOpenFailureReopensEvenAfterThresholdIncrease(t *testing.T) {
	now := time.Now()
	cb := NewPeerCircuitBreaker(2, 2*time.Second, 30*time.Second)
	cb.nowFn = func() time.Time { return now }

	// Trip breaker to OPEN after 2 failures
	cb.RecordFailure("peer-1", errors.New("dial timeout"))
	cb.RecordFailure("peer-1", errors.New("dial timeout"))
	if cb.Allow("peer-1") {
		t.Fatalf("expected OPEN breaker to reject before backoff expires")
	}

	// Advance clock past backoff -> Allow transitions OPEN -> HALF_OPEN
	now = now.Add(5 * time.Second)
	if !cb.Allow("peer-1") {
		t.Fatalf("expected breaker to allow single HALF_OPEN probe")
	}
	if cb.Allow("peer-1") {
		t.Fatalf("expected second concurrent HALF_OPEN probe to be rejected")
	}

	// Operator live-raises threshold from 2 -> 10 while probe is HALF_OPEN
	cb.Configure(10, 2*time.Second, 30*time.Second)

	// HALF_OPEN probe fails -> MUST immediately return to OPEN (not wedge in HALF_OPEN!)
	cb.RecordFailure("peer-1", errors.New("still unreachable"))
	snap := cb.Snapshot()
	got, ok := snap["peer-1"]
	if !ok {
		t.Fatalf("missing snapshot for peer-1")
	}
	if got.State != CircuitOpen {
		t.Fatalf("expected failed HALF_OPEN probe to reopen to CircuitOpen even after threshold raise, got %s", got.State)
	}
	if cb.Allow("peer-1") {
		t.Fatalf("expected reopened breaker to block during backoff")
	}
}
