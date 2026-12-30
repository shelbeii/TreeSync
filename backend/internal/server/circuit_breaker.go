package server

import (
	"math/rand/v2"
	"sort"
	"sync"
	"time"
)

const defaultHalfOpenTimeout = 30 * time.Second

// CircuitState represents the health/breaker state for a remote peer.
type CircuitState string

const (
	CircuitClosed   CircuitState = "CLOSED"
	CircuitOpen     CircuitState = "OPEN"
	CircuitHalfOpen CircuitState = "HALF_OPEN"
)

// CircuitSnapshot is a read-only diagnostic snapshot of a peer's circuit breaker state.
type CircuitSnapshot struct {
	PeerID        string       `json:"peer_id"`
	State         CircuitState `json:"state"`
	Failures      int          `json:"failures"`
	ForcedOffline bool         `json:"forced_offline"`
	NextRetryAt   time.Time    `json:"next_retry_at,omitempty"`
	LastError     string       `json:"last_error,omitempty"`
}

type peerBreakerEntry struct {
	state             CircuitState
	failures          int
	forcedOffline     bool
	halfOpenInFlight  bool
	halfOpenStartedAt time.Time
	nextRetryAt       time.Time
	lastErr           string
}

// PeerCircuitBreaker isolates slow/crashed peers using per-peer failure thresholds and exponential backoff,
// triggering rapid failover bypass while preventing retry storms against dead endpoints.
type PeerCircuitBreaker struct {
	mu              sync.RWMutex
	threshold       int
	baseBackoff     time.Duration
	maxBackoff      time.Duration
	halfOpenTimeout time.Duration
	nowFn           func() time.Time
	peers           map[string]*peerBreakerEntry
}

// NewPeerCircuitBreaker creates a circuit breaker with sensible production defaults.
func NewPeerCircuitBreaker(threshold int, baseBackoff, maxBackoff time.Duration) *PeerCircuitBreaker {
	if threshold <= 0 {
		threshold = 2
	}
	if baseBackoff <= 0 {
		baseBackoff = 2 * time.Second
	}
	if maxBackoff < baseBackoff {
		maxBackoff = 30 * time.Second
		if maxBackoff < baseBackoff {
			maxBackoff = baseBackoff
		}
	}
	return &PeerCircuitBreaker{
		threshold:       threshold,
		baseBackoff:     baseBackoff,
		maxBackoff:      maxBackoff,
		halfOpenTimeout: defaultHalfOpenTimeout,
		nowFn:           time.Now,
		peers:           make(map[string]*peerBreakerEntry),
	}
}

// Configure updates breaker thresholds dynamically (e.g., via SetTuning).
func (cb *PeerCircuitBreaker) Configure(threshold int, baseBackoff, maxBackoff time.Duration) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if threshold > 0 {
		cb.threshold = threshold
	}
	if baseBackoff > 0 {
		cb.baseBackoff = baseBackoff
	}
	if maxBackoff > 0 {
		cb.maxBackoff = maxBackoff
	}
	if cb.maxBackoff < cb.baseBackoff {
		cb.maxBackoff = cb.baseBackoff
	}
}

// Allow reports whether a network attempt toward peerID should proceed now.
// Uses a zero-contention RLock fast path for the common CLOSED / forcedOffline / unexpired-OPEN cases,
// only taking the exclusive write lock when transitioning OPEN -> HALF_OPEN or claiming the single-probe gate.
func (cb *PeerCircuitBreaker) Allow(peerID string) bool {
	now := cb.nowFn()
	cb.mu.RLock()
	ent, ok := cb.peers[peerID]
	if !ok {
		cb.mu.RUnlock()
		return true
	}
	if ent.forcedOffline {
		cb.mu.RUnlock()
		return false
	}
	switch ent.state {
	case CircuitClosed:
		cb.mu.RUnlock()
		return true
	case CircuitOpen:
		if now.Before(ent.nextRetryAt) {
			cb.mu.RUnlock()
			return false
		}
	}
	cb.mu.RUnlock()

	cb.mu.Lock()
	defer cb.mu.Unlock()
	ent, ok = cb.peers[peerID]
	if !ok {
		return true
	}
	if ent.forcedOffline {
		return false
	}
	now = cb.nowFn()
	switch ent.state {
	case CircuitClosed:
		return true
	case CircuitHalfOpen:
		if ent.halfOpenInFlight {
			hoTimeout := cb.halfOpenTimeout
			if hoTimeout <= 0 {
				hoTimeout = defaultHalfOpenTimeout
			}
			if !ent.halfOpenStartedAt.IsZero() && now.Sub(ent.halfOpenStartedAt) < hoTimeout {
				return false
			}
		}
		ent.halfOpenInFlight = true
		ent.halfOpenStartedAt = now
		return true
	case CircuitOpen:
		if !now.Before(ent.nextRetryAt) {
			ent.state = CircuitHalfOpen
			ent.halfOpenInFlight = true
			ent.halfOpenStartedAt = now
			return true
		}
		return false
	default:
		return true
	}
}

// RecordSuccess resets a peer back to CLOSED (healthy) immediately, WITHOUT clearing operator-set forcedOffline.
func (cb *PeerCircuitBreaker) RecordSuccess(peerID string) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	ent, ok := cb.peers[peerID]
	if !ok {
		return
	}
	ent.state = CircuitClosed
	ent.failures = 0
	ent.halfOpenInFlight = false
	ent.halfOpenStartedAt = time.Time{}
	ent.nextRetryAt = time.Time{}
	ent.lastErr = ""
}

// ReleaseHalfOpen releases an in-flight HALF_OPEN probe gate without tripping or penalizing the peer
// (used when a probe is canceled or fails due to auth/config/local-DB errors rather than network outage).
func (cb *PeerCircuitBreaker) ReleaseHalfOpen(peerID string) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if ent, ok := cb.peers[peerID]; ok && ent.state == CircuitHalfOpen {
		ent.halfOpenInFlight = false
		ent.halfOpenStartedAt = time.Time{}
	}
}

// RecordFailure increments failure count and opens the circuit with jittered exponential backoff once threshold is reached.
func (cb *PeerCircuitBreaker) RecordFailure(peerID string, err error) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	ent, ok := cb.peers[peerID]
	if !ok {
		ent = &peerBreakerEntry{state: CircuitClosed}
		cb.peers[peerID] = ent
	}
	wasHalfOpen := ent.state == CircuitHalfOpen
	ent.failures++
	ent.halfOpenInFlight = false
	ent.halfOpenStartedAt = time.Time{}
	if err != nil {
		ent.lastErr = err.Error()
	}
	if wasHalfOpen || ent.failures >= cb.threshold {
		ent.state = CircuitOpen
		shift := ent.failures - cb.threshold
		if shift < 0 {
			shift = 0
		}
		if shift > 6 {
			shift = 6
		}
		backoff := cb.baseBackoff << shift
		if backoff > cb.maxBackoff {
			backoff = cb.maxBackoff
		}
		// Apply 20% bounded jitter ([0.80*backoff, 1.00*backoff]) to desynchronize cluster-wide
		// retry waves while never exceeding maxBackoff.
		if jitterSpread := int64(backoff / 5); jitterSpread > 0 {
			backoff = (backoff * 4 / 5) + time.Duration(rand.Int64N(jitterSpread+1))
		}
		ent.nextRetryAt = cb.nowFn().Add(backoff)
	}
}

// MarkForcedOffline sets or clears an operator-declared offline status (e.g. topology node paused).
// Clearing forcedOffline is a no-op when the peer was NOT forced offline so active CircuitOpen/HalfOpen
// backoff states are never accidentally wiped by routine sync cycles!
func (cb *PeerCircuitBreaker) MarkForcedOffline(peerID string, offline bool) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	ent, ok := cb.peers[peerID]
	if !offline {
		if !ok || !ent.forcedOffline {
			return
		}
		ent.forcedOffline = false
		ent.halfOpenInFlight = false
		ent.state = CircuitClosed
		ent.failures = 0
		ent.nextRetryAt = time.Time{}
		ent.lastErr = ""
		return
	}
	if !ok {
		ent = &peerBreakerEntry{state: CircuitClosed}
		cb.peers[peerID] = ent
	}
	ent.forcedOffline = true
	ent.halfOpenInFlight = false
}

// IsForcedOffline reports in O(1) under RLock whether peerID is currently marked operator-forced offline.
func (cb *PeerCircuitBreaker) IsForcedOffline(peerID string) bool {
	cb.mu.RLock()
	ent, ok := cb.peers[peerID]
	forced := ok && ent.forcedOffline
	cb.mu.RUnlock()
	return forced
}

// PrunePeers removes circuit-breaker entries for peer IDs no longer present in the active topology.
func (cb *PeerCircuitBreaker) PrunePeers(activeIDs map[string]bool) {
	cb.mu.Lock()
	for id := range cb.peers {
		if !activeIDs[id] {
			delete(cb.peers, id)
		}
	}
	cb.mu.Unlock()
}

// IsOffline reports whether peerID is currently considered down (forced offline or breaker OPEN/HALF_OPEN after failures).
func (cb *PeerCircuitBreaker) IsOffline(peerID string) bool {
	cb.mu.RLock()
	defer cb.mu.RUnlock()
	ent, ok := cb.peers[peerID]
	if !ok {
		return false
	}
	return ent.forcedOffline || ent.state == CircuitOpen || (ent.state == CircuitHalfOpen && ent.failures >= cb.threshold)
}

// OpenPeers returns sorted peer IDs currently marked offline/open.
func (cb *PeerCircuitBreaker) OpenPeers() []string {
	cb.mu.RLock()
	defer cb.mu.RUnlock()
	var out []string
	for id, ent := range cb.peers {
		if ent.forcedOffline || ent.state == CircuitOpen || (ent.state == CircuitHalfOpen && ent.failures >= cb.threshold) {
			out = append(out, id)
		}
	}
	sort.Strings(out)
	return out
}

// Snapshot returns a copy of all tracked peer circuit states.
func (cb *PeerCircuitBreaker) Snapshot() map[string]CircuitSnapshot {
	cb.mu.RLock()
	defer cb.mu.RUnlock()
	out := make(map[string]CircuitSnapshot, len(cb.peers))
	for id, ent := range cb.peers {
		out[id] = CircuitSnapshot{
			PeerID:        id,
			State:         ent.state,
			Failures:      ent.failures,
			ForcedOffline: ent.forcedOffline,
			NextRetryAt:   ent.nextRetryAt,
			LastError:     ent.lastErr,
		}
	}
	return out
}
