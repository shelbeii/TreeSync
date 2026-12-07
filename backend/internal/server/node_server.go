package server

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"runtime/debug"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/reconcile"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

type localDBError struct {
	err error
}

func (e *localDBError) Error() string { return e.err.Error() }
func (e *localDBError) Unwrap() error { return e.err }

func isLocalDBError(err error) bool {
	var lde *localDBError
	return errors.As(err, &lde)
}

func safeGo(name string, fn func()) {
	go func() {
		defer func() {
			if rec := recover(); rec != nil {
				log.Printf("[TreeSync] recovered panic in goroutine %s: %v\n%s", name, rec, string(debug.Stack()))
			}
		}()
		fn()
	}()
}

// NodeAgent runs a full TreeSync node: local engine, Data Plane HTTP/WS endpoints,
// PeerClient (direct/SSH bastion/custom dialer/firewall-guarded), Reverse WS TunnelHub,
// Per-Peer Circuit Breaker, Bounded Parallel Sync Scheduler, Safe Retention GC, and Auto-Reconcile Watchdog.
type NodeAgent struct {
	Engine             *engine.NodeEngine
	Client             *transport.PeerClient
	Tunnel             *transport.TunnelHub
	secret             string
	authMu             sync.RWMutex
	prevSecret         string
	verifyPeerIdentity bool
	interval           time.Duration

	tuningMu sync.RWMutex
	tuning   RuntimeTuning

	online       atomic.Bool
	shuttingDown atomic.Bool

	srv             *http.Server
	listener        net.Listener
	addr            string
	serverTLSConfig *tls.Config

	startOnce  sync.Once
	stopOnce   sync.Once
	stopCh     chan struct{}
	loopCancel context.CancelFunc
	bgStarted  atomic.Bool
	inFlightMu sync.Mutex     // Serializes shuttingDown check + inFlight.Add(1) so SyncOnce never races Stop()'s Wait()
	inFlight   sync.WaitGroup // Tracks active sync cycles & background loops for graceful shutdown drain

	// Derived leader-scoped context cancelled immediately when HA leadership is lost
	leaderMu        sync.Mutex
	leaderCtx       context.Context
	leaderCancel    context.CancelFunc
	haLeaderTracked bool
	haLeaderActive  bool

	// Per-peer serialization locks: eliminates head-of-line blocking across peers while keeping each peer's cursors ordered.
	peerLocksMu      sync.Mutex
	peerLocks        map[string]*sync.Mutex
	lastPrunedCfgVer atomic.Int64

	// Node-wide shared semaphore capping concurrent outbound peer sync goroutines across overlapping SyncOnce calls.
	syncSemMu sync.RWMutex
	syncSem   chan struct{}

	// Per-target lock for whole-DB bootstrap/repair so concurrent clicks never race DDL/snapshots on the same node
	wholeDBMu     sync.Mutex
	wholeDBActive map[string]bool
	repairJobs    [32]sync.Mutex

	// 1-second cached DB ping for /readyz probes
	dbPingMu  sync.Mutex
	dbPingAt  time.Time
	dbPingErr error

	// Per-peer circuit breaker with exponential backoff & failover detection
	cb *PeerCircuitBreaker

	// Optional DB-backed Active-Standby HA lease guard (enabled via tuning.EnableLeaderLease)
	// and optional dedicated 2-conn DB pool isolating lease heartbeats & /readyz from business pool saturation.
	leaseMu sync.RWMutex
	lease   *LeaseGuard
	leaseDB storage.DBAdapter

	// Unreachable peer lists reported by live direct children (via Health & PullResponse),
	// driving automatic SSH bastion outage fallback and partial-partition per-edge bypass.
	reportedUnreachMu sync.RWMutex
	reportedUnreach   map[string][]string

	// Session-scoped WS ACK seq tracker per peer: eliminates 2x duplicate HTTP re-transmission
	// in reverse_ws_tunnel mode while preserving 100% mathematical zero-loss across drops/reconnects!
	wsAckMu     sync.Mutex
	wsAckByPeer map[string]*peerWSAckState

	// Optional exact byte override for MaxHTTPBodyMB (useful for fine-grained limits & tests).
	maxBodyBytesOverride atomic.Int64

	// Active single-event oversized payload blocks (keyed by "<direction>:<peerID>") for diagnostics & recovery.
	oversizedMu      sync.RWMutex
	blockedOversized map[string]transport.OversizedEventError

	// Background maintenance & observability counters
	reconcileDriftTotal     atomic.Int64
	gcOutboxPrunedTotal     atomic.Int64
	gcAppliedPrunedTotal    atomic.Int64
	gcConflictsPrunedTotal  atomic.Int64
	gcDLQPrunedTotal        atomic.Int64
	gcTombstonesPrunedTotal atomic.Int64
	gcLastOutboxBacklog     atomic.Int64
	bastionFallbackTotal    atomic.Int64
	wsDedupSkippedTotal     atomic.Int64
}

const maxWSAckTrackedPerPeer = 16384

type peerWSAckState struct {
	connGen uint64
	seqs    map[int64]struct{}
}

// NewNodeAgent initializes a NodeAgent around an existing NodeEngine.
func NewNodeAgent(eng *engine.NodeEngine, secret string, enforceFirewall bool, syncInterval time.Duration) *NodeAgent {
	if syncInterval <= 0 {
		syncInterval = 1200 * time.Millisecond
	}
	tuning := DefaultRuntimeTuning()
	agent := &NodeAgent{
		Engine:           eng,
		Client:           transport.NewPeerClient(eng.NodeID(), secret, enforceFirewall),
		secret:           secret,
		interval:         syncInterval,
		tuning:           tuning,
		stopCh:           make(chan struct{}),
		peerLocks:        make(map[string]*sync.Mutex),
		syncSem:          make(chan struct{}, tuning.MaxConcurrency),
		wholeDBActive:    make(map[string]bool),
		reportedUnreach:  make(map[string][]string),
		wsAckByPeer:      make(map[string]*peerWSAckState),
		blockedOversized: make(map[string]transport.OversizedEventError),
		cb: NewPeerCircuitBreaker(
			tuning.FailoverThreshold,
			time.Duration(tuning.CircuitBaseBackoffMS)*time.Millisecond,
			time.Duration(tuning.CircuitMaxBackoffMS)*time.Millisecond,
		),
	}
	agent.online.Store(true)
	agent.Tunnel = transport.NewTunnelHub(eng.NodeID(), secret, func(ctx context.Context, fromNodeID string, events []model.SyncEvent) (*model.PushResponse, error) {
		if !agent.online.Load() {
			return nil, fmt.Errorf("node %s is offline", eng.NodeID())
		}
		ctx, leader := agent.LeaderWriteContext(ctx)
		if !leader {
			return nil, fmt.Errorf("node %s is warm standby (not active leader)", eng.NodeID())
		}
		return eng.ApplyBatch(ctx, fromNodeID, events)
	})
	agent.Tunnel.SetOnAckBatch(func(peerID string, connGen uint64, ackSeqs []int64) {
		agent.recordWSAckedSeqs(peerID, connGen, ackSeqs)
	})
	agent.Tunnel.SetOnDisconnect(func(peerID string, connGen uint64) {
		agent.clearWSAckedSeqs(peerID, connGen)
	})

	// Low-latency real-time push over active parent-initiated Reverse WS Tunnels (micro-batched: 200 events / 10ms)
	eng.SetOnOutboxHook(func(evt model.SyncEvent) {
		if !agent.online.Load() || agent.Tunnel.ActiveCount() == 0 {
			return
		}
		cfg := eng.Config()
		if cfg == nil || cfg.Topology == nil {
			return
		}
		for _, neighbor := range cfg.Topology.NeighborsOf(eng.NodeID()) {
			if !neighbor.Online || !agent.Tunnel.IsConnected(neighbor.ID) {
				continue
			}
			if eng.ShouldRouteEventToPeer(cfg.Topology, neighbor.ID, evt) {
				agent.Tunnel.EnqueuePush(neighbor.ID, evt)
			}
		}
	})

	return agent
}

// SetTLSConfig configures optional TLS/mTLS for BOTH inbound Data Plane serving (serverTLS)
// and outbound peer HTTP + Reverse WS Tunnel dialing (clientTLS).
func (a *NodeAgent) SetTLSConfig(serverTLS, clientTLS *tls.Config) {
	a.serverTLSConfig = serverTLS
	if a.Client != nil {
		a.Client.SetTLSConfig(clientTLS)
	}
	if a.Tunnel != nil {
		a.Tunnel.SetTLSConfig(clientTLS)
	}
}

// SetPreviousSecret enables zero-downtime HMAC cluster_secret rolling rotation by accepting both
// the primary secret and previousSecret on inbound Data Plane HTTP & Reverse WS requests.
func (a *NodeAgent) SetPreviousSecret(prev string) {
	a.authMu.Lock()
	a.prevSecret = prev
	a.authMu.Unlock()
	if a.Tunnel != nil {
		a.Tunnel.SetPreviousSecret(prev)
	}
}

// SetVerifyPeerIdentity enforces strict mTLS client cert CN/SAN == X-TreeSync-Node binding on inbound requests.
func (a *NodeAgent) SetVerifyPeerIdentity(enabled bool) {
	a.authMu.Lock()
	a.verifyPeerIdentity = enabled
	a.authMu.Unlock()
	if a.Tunnel != nil {
		a.Tunnel.SetVerifyPeerIdentity(enabled)
	}
}

func (a *NodeAgent) authPolicy() ([]string, bool) {
	a.authMu.RLock()
	prev := a.prevSecret
	verifyID := a.verifyPeerIdentity
	a.authMu.RUnlock()
	if prev != "" {
		return []string{a.secret, prev}, verifyID
	}
	return []string{a.secret}, verifyID
}

func (a *NodeAgent) verifyInbound(w http.ResponseWriter, r *http.Request, body []byte) bool {
	secrets, verifyID := a.authPolicy()
	if err := transport.VerifyRequestWithSecrets(r, secrets, body); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return false
	}
	if verifyID {
		if err := transport.VerifyPeerCertIdentity(r); err != nil {
			http.Error(w, err.Error(), http.StatusForbidden)
			return false
		}
	}
	return a.authorizePrivilegedRequest(w, r)
}

// authorizeInbound binds request parameters to the authenticated caller. Authorization uses
// the current topology, never the topology supplied by a configuration update.
func (a *NodeAgent) authorizeInbound(w http.ResponseWriter, r *http.Request, requestedNode string, requireAncestor bool) bool {
	caller := r.Header.Get(transport.HeaderNodeID)
	cfg := a.Engine.Config()
	if cfg == nil || cfg.Topology == nil {
		http.Error(w, "node topology unavailable", http.StatusServiceUnavailable)
		return false
	}
	if _, known := cfg.Topology.Get(caller); !known ||
		(requestedNode != "" && requestedNode != caller) ||
		(requireAncestor && caller != a.Engine.NodeID() && !cfg.Topology.IsAncestor(caller, a.Engine.NodeID())) {
		http.Error(w, "caller is outside the permitted topology scope", http.StatusForbidden)
		return false
	}
	return true
}

func (a *NodeAgent) authorizePrivilegedRequest(w http.ResponseWriter, r *http.Request) bool {
	switch r.URL.Path {
	case "/api/v1/sync/tunnel":
		peer := r.URL.Query().Get("peer_id")
		return a.authorizeInbound(w, r, peer, true)
	case "/api/v1/sync/schema/apply", "/api/v1/sync/schema/discover", "/api/v1/sync/snapshot/bootstrap",
		"/api/v1/sync/gaps/resolve", "/api/v1/sync/conflicts/resolve", "/api/v1/sync/dlq/retry",
		"/api/v1/sync/dlq/dismiss", "/api/v1/sync/trigger", "/api/v1/sync/ownership/assign":
		return a.authorizeInbound(w, r, "", true)
	default:
		return true
	}
}

func (a *NodeAgent) acquireWholeDBLock(key string) (func(), error) {
	a.wholeDBMu.Lock()
	if a.wholeDBActive[key] {
		a.wholeDBMu.Unlock()
		return nil, fmt.Errorf("whole-database operation %q is already in progress; please wait for completion", key)
	}
	a.wholeDBActive[key] = true
	a.wholeDBMu.Unlock()
	return func() {
		a.wholeDBMu.Lock()
		delete(a.wholeDBActive, key)
		a.wholeDBMu.Unlock()
	}, nil
}

// SetTuning applies runtime performance, circuit-breaker, GC, HA leader lease, and auto-reconcile settings.
func (a *NodeAgent) SetTuning(t RuntimeTuning) {
	t.Normalize()
	a.tuningMu.Lock()
	a.tuning = t
	a.tuningMu.Unlock()
	a.cb.Configure(
		t.FailoverThreshold,
		time.Duration(t.CircuitBaseBackoffMS)*time.Millisecond,
		time.Duration(t.CircuitMaxBackoffMS)*time.Millisecond,
	)
	a.syncSemMu.Lock()
	if a.syncSem == nil || cap(a.syncSem) != t.MaxConcurrency {
		a.syncSem = make(chan struct{}, t.MaxConcurrency)
	}
	a.syncSemMu.Unlock()
	a.maxBodyBytesOverride.Store(0)
	a.Client.SetMaxBodyBytes(int64(t.MaxHTTPBodyMB) * 1024 * 1024)
	if a.Engine != nil {
		a.Engine.SetApplyShards(t.ApplyShards)
		maxApplyConc := t.DBMaxOpenConns * 60 / 100
		if maxApplyConc < 4 {
			maxApplyConc = 4
		}
		a.Engine.SetMaxApplyConcurrency(maxApplyConc)
		var releaseOld *LeaseGuard
		a.leaseMu.Lock()
		if t.EnableLeaderLease {
			ttl := time.Duration(t.LeaseTTLSec) * time.Second
			if a.lease == nil {
				a.lease = NewLeaseGuard(a.effectiveLeaseDBLocked(), a.Engine.NodeID(), "", ttl)
			} else if a.lease.TTL() != ttl {
				// Update TTL in place so active leadership & fencing term stay intact without a 503 flap!
				a.lease.SetTTL(ttl)
			}
		} else if a.lease != nil {
			releaseOld = a.lease
			a.lease = nil
		}
		a.leaseMu.Unlock()
		if releaseOld != nil {
			relCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = releaseOld.Release(relCtx)
			cancel()
		}
	}
}

func (a *NodeAgent) effectiveLeaseDBLocked() storage.DBAdapter {
	if a.leaseDB != nil {
		return a.leaseDB
	}
	if a.Engine != nil {
		return a.Engine.DB()
	}
	return nil
}

// SetLeaseDB attaches a dedicated small DB connection pool (e.g., 2 conns) for HA leader lease
// heartbeats and /readyz liveness probes so business-pool saturation can never cause false split-brain failovers.
func (a *NodeAgent) SetLeaseDB(db storage.DBAdapter) {
	a.leaseMu.Lock()
	a.leaseDB = db
	if a.lease != nil {
		a.lease.SetDB(a.effectiveLeaseDBLocked())
	}
	a.leaseMu.Unlock()
}

// EnableActiveStandbyLease explicitly enables DB-backed Active-Standby HA with custom holderID and TTL.
func (a *NodeAgent) EnableActiveStandbyLease(holderID string, ttl time.Duration) *LeaseGuard {
	a.leaseMu.Lock()
	guard := NewLeaseGuard(a.effectiveLeaseDBLocked(), a.Engine.NodeID(), holderID, ttl)
	a.lease = guard
	a.leaseMu.Unlock()
	return guard
}

// LeaseGuard returns the active HA LeaseGuard (nil when running in single-instance mode).
func (a *NodeAgent) LeaseGuard() *LeaseGuard {
	a.leaseMu.RLock()
	defer a.leaseMu.RUnlock()
	return a.lease
}

// IsLeader reports whether this agent currently holds active leadership (always true when lease mode is disabled).
func (a *NodeAgent) IsLeader() bool {
	g := a.LeaseGuard()
	if g == nil {
		return true
	}
	return g.IsLeader()
}

// LeaderWriteContext pins the lease term to an operation before it can wait on I/O.
func (a *NodeAgent) LeaderWriteContext(ctx context.Context) (context.Context, bool) {
	g := a.LeaseGuard()
	if g == nil {
		return ctx, true
	}
	term := g.FencingTerm()
	if !g.IsLeader() || term <= 0 {
		return ctx, false
	}
	var nowMillis int64
	if g.nowFn != nil {
		nowMillis = g.nowFn().UnixMilli()
	}
	return storage.WithLeaderFence(ctx, g.key, g.holderID, term, nowMillis, g.db), true
}

// Tuning returns a copy of the active runtime tuning parameters.
func (a *NodeAgent) Tuning() RuntimeTuning {
	a.tuningMu.RLock()
	defer a.tuningMu.RUnlock()
	return a.tuning
}

// SetMaxHTTPBodyBytes overrides the maximum uncompressed HTTP sync body size in exact bytes
// for both inbound validation and outbound pull/push batch splitting (pass <= 0 to revert to Tuning().MaxHTTPBodyMB).
func (a *NodeAgent) SetMaxHTTPBodyBytes(n int64) {
	if n <= 0 {
		a.maxBodyBytesOverride.Store(0)
		a.Client.SetMaxBodyBytes(a.maxBodyBytes())
		return
	}
	a.maxBodyBytesOverride.Store(n)
	a.Client.SetMaxBodyBytes(n)
}

func (a *NodeAgent) recordBlockedOversized(direction, peerID string, ov transport.OversizedEventError) {
	if ov.NodeID == "" && a.Engine != nil {
		ov.NodeID = a.Engine.NodeID()
	}
	if ov.PeerID == "" {
		ov.PeerID = peerID
	}
	if ov.Direction == "" {
		ov.Direction = direction
	}
	if ov.DetectedAt.IsZero() {
		ov.DetectedAt = time.Now()
	}
	key := direction + ":" + peerID
	a.oversizedMu.Lock()
	a.blockedOversized[key] = ov
	a.oversizedMu.Unlock()
	log.Printf("[TreeSync] %s", ov.Error())
}

func (a *NodeAgent) clearBlockedOversized(direction, peerID string) {
	key := direction + ":" + peerID
	a.oversizedMu.Lock()
	delete(a.blockedOversized, key)
	a.oversizedMu.Unlock()
}

// BlockedOversizedEvents returns a deterministic snapshot of any single events currently blocking HTTP sync
// because they individually exceed the configured uncompressed HTTP payload size limit.
func (a *NodeAgent) BlockedOversizedEvents() []transport.OversizedEventError {
	a.oversizedMu.RLock()
	out := make([]transport.OversizedEventError, 0, len(a.blockedOversized))
	for _, ov := range a.blockedOversized {
		out = append(out, ov)
	}
	a.oversizedMu.RUnlock()
	sort.Slice(out, func(i, j int) bool {
		if out[i].Direction != out[j].Direction {
			return out[i].Direction < out[j].Direction
		}
		if out[i].PeerID != out[j].PeerID {
			return out[i].PeerID < out[j].PeerID
		}
		return out[i].SeqID < out[j].SeqID
	})
	return out
}

// CircuitBreaker returns the per-peer circuit breaker for diagnostics and metrics.
func (a *NodeAgent) CircuitBreaker() *PeerCircuitBreaker { return a.cb }

// ReconcileDriftTotal returns cumulative drift tables detected by background auto-reconciliation.
func (a *NodeAgent) ReconcileDriftTotal() int64 { return a.reconcileDriftTotal.Load() }

// GCTotalPruned returns cumulative rows safely pruned from (_sync_outbox, _sync_applied_events).
func (a *NodeAgent) GCTotalPruned() (int64, int64) {
	return a.gcOutboxPrunedTotal.Load(), a.gcAppliedPrunedTotal.Load()
}

// GCStats returns cumulative pruned sidecar counts across all 5 prunable tables and the latest outbox backlog count.
func (a *NodeAgent) GCStats() storage.SidecarPruneReport {
	return storage.SidecarPruneReport{
		OutboxDeleted:     a.gcOutboxPrunedTotal.Load(),
		AppliedDeleted:    a.gcAppliedPrunedTotal.Load(),
		ConflictsDeleted:  a.gcConflictsPrunedTotal.Load(),
		DLQDeleted:        a.gcDLQPrunedTotal.Load(),
		TombstonesDeleted: a.gcTombstonesPrunedTotal.Load(),
		OutboxBacklogRows: a.gcLastOutboxBacklog.Load(),
	}
}

// BastionFallbackTotal returns cumulative times parent automatically fell back to direct sync on SSH bastion outage.
func (a *NodeAgent) BastionFallbackTotal() int64 { return a.bastionFallbackTotal.Load() }

// WSDedupSkippedTotal returns cumulative events skipped on HTTP Push/Pull because already ACKed via Reverse WS Tunnel.
func (a *NodeAgent) WSDedupSkippedTotal() int64 { return a.wsDedupSkippedTotal.Load() }

func (a *NodeAgent) recordWSAckedSeqs(peerID string, connGen uint64, seqs []int64) {
	if peerID == "" || connGen == 0 || len(seqs) == 0 {
		return
	}
	a.wsAckMu.Lock()
	defer a.wsAckMu.Unlock()
	st := a.wsAckByPeer[peerID]
	if st != nil && connGen < st.connGen {
		return
	}
	if st == nil || st.connGen != connGen {
		st = &peerWSAckState{connGen: connGen, seqs: make(map[int64]struct{}, len(seqs))}
		a.wsAckByPeer[peerID] = st
	}
	if len(st.seqs)+len(seqs) > maxWSAckTrackedPerPeer {
		// Bound RAM: worst case drops oldest cached acks, causing harmless idempotent HTTP re-check.
		clear(st.seqs)
	}
	for _, seq := range seqs {
		if seq > 0 {
			st.seqs[seq] = struct{}{}
		}
	}
}

func (a *NodeAgent) clearWSAckedSeqs(peerID string, connGen uint64) {
	if peerID == "" {
		return
	}
	a.wsAckMu.Lock()
	if st := a.wsAckByPeer[peerID]; st != nil && (connGen == 0 || st.connGen == connGen) {
		delete(a.wsAckByPeer, peerID)
	}
	a.wsAckMu.Unlock()
}

// filterWSAckedEvents strips events already confirmed applied by peerID over the CURRENT active WS connection
// and prunes tracked seqs <= pruneUpTo. Returns remaining events needing HTTP delivery.
func (a *NodeAgent) filterWSAckedEvents(peerID string, events []model.SyncEvent, pruneUpTo int64) []model.SyncEvent {
	if peerID == "" || len(events) == 0 {
		return events
	}
	curGen := a.Tunnel.PeerConnGen(peerID)
	if curGen == 0 {
		return events
	}
	a.wsAckMu.Lock()
	st := a.wsAckByPeer[peerID]
	if st == nil || st.connGen != curGen || len(st.seqs) == 0 {
		a.wsAckMu.Unlock()
		return events
	}
	var remaining []model.SyncEvent
	skipped := 0
	for i := range events {
		seq := events[i].SeqID
		if seq > 0 {
			if _, acked := st.seqs[seq]; acked {
				skipped++
				continue
			}
		}
		remaining = append(remaining, events[i])
	}
	if pruneUpTo > 0 {
		for seq := range st.seqs {
			if seq <= pruneUpTo {
				delete(st.seqs, seq)
			}
		}
	}
	a.wsAckMu.Unlock()
	if skipped > 0 {
		a.wsDedupSkippedTotal.Add(int64(skipped))
	}
	return remaining
}

func (a *NodeAgent) setChildUnreachablePeers(childID string, peers []string) {
	a.reportedUnreachMu.Lock()
	if len(peers) == 0 {
		delete(a.reportedUnreach, childID)
	} else {
		cp := make([]string, len(peers))
		copy(cp, peers)
		a.reportedUnreach[childID] = cp
	}
	a.reportedUnreachMu.Unlock()
}

func (a *NodeAgent) getChildUnreachablePeers(childID string) []string {
	a.reportedUnreachMu.RLock()
	defer a.reportedUnreachMu.RUnlock()
	src := a.reportedUnreach[childID]
	if len(src) == 0 {
		return nil
	}
	cp := make([]string, len(src))
	copy(cp, src)
	return cp
}

func containsPeerID(list []string, target string) bool {
	for _, id := range list {
		if id == target {
			return true
		}
	}
	return false
}

func (a *NodeAgent) pruneStalePeersIfNeeded(cfgVer int64, topo *topology.Topology) {
	if topo == nil || cfgVer <= 0 {
		return
	}
	if a.lastPrunedCfgVer.Load() == cfgVer {
		return
	}
	active := make(map[string]bool, len(topo.Nodes))
	for id := range topo.Nodes {
		active[id] = true
	}
	a.cb.PrunePeers(active)
	a.peerLocksMu.Lock()
	for id := range a.peerLocks {
		if !active[id] {
			delete(a.peerLocks, id)
		}
	}
	a.peerLocksMu.Unlock()
	a.reportedUnreachMu.Lock()
	for id := range a.reportedUnreach {
		if !active[id] {
			delete(a.reportedUnreach, id)
		}
	}
	a.reportedUnreachMu.Unlock()
	a.lastPrunedCfgVer.Store(cfgVer)
}

func (a *NodeAgent) getSyncSem() chan struct{} {
	a.syncSemMu.RLock()
	sem := a.syncSem
	a.syncSemMu.RUnlock()
	if sem == nil {
		return make(chan struct{}, 16)
	}
	return sem
}

func (a *NodeAgent) peerLock(peerID string) *sync.Mutex {
	a.peerLocksMu.Lock()
	defer a.peerLocksMu.Unlock()
	mu, ok := a.peerLocks[peerID]
	if !ok {
		mu = &sync.Mutex{}
		a.peerLocks[peerID] = mu
	}
	return mu
}

// ListenAndServe starts the Data Plane HTTP/WS server on listenAddr (use "127.0.0.1:0" for ephemeral port).
// When SetTLSConfig has provided a serverTLS config, serves HTTPS/WSS automatically.
func (a *NodeAgent) ListenAndServe(listenAddr string) (string, error) {
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return "", err
	}
	scheme := "http"
	if a.serverTLSConfig != nil {
		ln = tls.NewListener(ln, a.serverTLSConfig.Clone())
		scheme = "https"
	}
	a.listener = ln
	a.addr = scheme + "://" + ln.Addr().String()

	mux := http.NewServeMux()
	a.RegisterDataPlaneRoutes(mux)

	a.srv = &http.Server{
		Handler:           a.withRecovery(mux),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       90 * time.Second,
	}
	safeGo("data-plane-http", func() {
		if err := a.srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("[TreeSync DataPlane] node=%s server error: %v", a.Engine.NodeID(), err)
		}
	})
	return a.addr, nil
}

func (a *NodeAgent) withRecovery(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				log.Printf("[TreeSync DataPlane] recovered panic on %s %s: %v\n%s", r.Method, r.URL.Path, rec, string(debug.Stack()))
				http.Error(w, "internal server error", http.StatusInternalServerError)
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// Endpoint returns the bound HTTP endpoint URL.
func (a *NodeAgent) Endpoint() string { return a.addr }

// SetOnline toggles whether this node accepts/performs network sync (simulates outage & failover cleanly).
func (a *NodeAgent) SetOnline(online bool) {
	a.online.Store(online)
	if !online {
		a.Tunnel.Close()
	}
}

func (a *NodeAgent) IsOnline() bool { return a.online.Load() && !a.shuttingDown.Load() }

func (a *NodeAgent) getLeaderContext(parent context.Context) context.Context {
	a.leaderMu.Lock()
	defer a.leaderMu.Unlock()
	if a.leaderCtx != nil {
		parent = a.leaderCtx
	}
	if ctx, leader := a.LeaderWriteContext(parent); leader {
		return ctx
	}
	ctx, cancel := context.WithCancel(parent)
	cancel()
	return ctx
}

func (a *NodeAgent) resetLeaderContext(parent context.Context, isLeader bool) {
	var (
		lostLeadership   bool
		gainedLeadership bool
	)
	hasLease := a.LeaseGuard() != nil

	a.leaderMu.Lock()
	if !isLeader {
		if a.leaderCancel != nil {
			a.leaderCancel()
			a.leaderCancel = nil
			lostLeadership = true
		}
		a.leaderCtx = nil
		if hasLease && a.haLeaderTracked && a.haLeaderActive {
			lostLeadership = true
		}
		if hasLease {
			a.haLeaderTracked = true
			a.haLeaderActive = false
		}
		a.leaderMu.Unlock()
		if lostLeadership {
			if a.Tunnel != nil {
				a.Tunnel.Close()
			}
			if hasLease && a.Engine != nil {
				a.Engine.OnHALeaderChange(context.Background(), false)
			}
		}
		return
	}
	if a.leaderCtx == nil || a.leaderCtx.Err() != nil {
		a.leaderCtx, a.leaderCancel = context.WithCancel(parent)
	}
	if hasLease && (!a.haLeaderTracked || !a.haLeaderActive) {
		gainedLeadership = true
		a.haLeaderTracked = true
		a.haLeaderActive = true
	}
	a.leaderMu.Unlock()

	if gainedLeadership && a.Engine != nil {
		pCtx, pCancel := context.WithTimeout(parent, 10*time.Second)
		if writeCtx, ok := a.LeaderWriteContext(pCtx); ok {
			a.Engine.OnHALeaderChange(writeCtx, true)
		}
		pCancel()
	}
}

func (a *NodeAgent) tryEnterInFlight() bool {
	a.inFlightMu.Lock()
	defer a.inFlightMu.Unlock()
	if a.shuttingDown.Load() {
		return false
	}
	a.inFlight.Add(1)
	return true
}

// StartBackgroundLoop starts periodic SyncOnce cycles, HA lease heartbeat, safe retention GC,
// optional periodic Merkle auto-reconciliation, and schema discovery watch. Safe to call multiple times (idempotent).
func (a *NodeAgent) StartBackgroundLoop(ctx context.Context) {
	a.startOnce.Do(func() {
		a.inFlightMu.Lock()
		if a.shuttingDown.Load() {
			a.inFlightMu.Unlock()
			return
		}
		loopCtx, loopCancel := context.WithCancel(ctx)
		a.loopCancel = loopCancel
		a.bgStarted.Store(true)
		initLeader := a.LeaseGuard() == nil || a.LeaseGuard().IsLeader()
		a.inFlight.Add(1)
		a.inFlightMu.Unlock()
		a.resetLeaderContext(loopCtx, initLeader)

		// 0. Dedicated HA Leader Lease renewal heartbeat (runs immediately on boot, then every TTL/3 when leader lease is enabled)
		// Cancels derived leaderCtx immediately on leadership loss so in-flight work stops promptly!
		safeGo("ha-lease-loop", func() {
			defer a.inFlight.Done()
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			var lastRenew time.Time
			runLeaseStep := func(force bool) {
				g := a.LeaseGuard()
				if g == nil {
					return
				}
				renewInterval := g.TTL() / 3
				if renewInterval < time.Second {
					renewInterval = time.Second
				}
				if !force && !lastRenew.IsZero() && time.Since(lastRenew) < renewInterval && g.IsLeader() {
					return
				}
				lastRenew = time.Now()
				if !a.online.Load() {
					a.resetLeaderContext(loopCtx, false)
					return
				}
				rCtx, rCancel := context.WithTimeout(loopCtx, 3*time.Second)
				isLeader, err := g.TryAcquireOrRenew(rCtx)
				rCancel()
				if err != nil {
					a.resetLeaderContext(loopCtx, isLeader)
					return
				}
				a.resetLeaderContext(loopCtx, isLeader)
			}
			// Run an immediate initial election step on startup so a solo HA leader becomes active in milliseconds.
			if loopCtx.Err() == nil {
				runLeaseStep(true)
			}
			for {
				select {
				case <-loopCtx.Done():
					a.resetLeaderContext(loopCtx, false)
					return
				case <-a.stopCh:
					// Let Stop() drain active in-flight DB transactions before cancelling leaderCtx.
					return
				case <-ticker.C:
					runLeaseStep(false)
				}
			}
		})

		// 1. Primary sync loop
		if a.tryEnterInFlight() {
			safeGo("primary-sync-loop", func() {
				defer a.inFlight.Done()
				ticker := time.NewTicker(a.interval)
				defer ticker.Stop()
				var lastErrLog time.Time
				for {
					select {
					case <-loopCtx.Done():
						return
					case <-a.stopCh:
						return
					case <-ticker.C:
						if a.online.Load() {
							runCtx := a.getLeaderContext(loopCtx)
							if err := a.SyncOnce(runCtx); err != nil && runCtx.Err() == nil && time.Since(lastErrLog) >= 15*time.Second {
								log.Printf("[TreeSync SyncLoop] node=%s cycle error: %v", a.Engine.NodeID(), err)
								lastErrLog = time.Now()
							}
						}
					}
				}
			})
		}

		// 2. Zero-loss watermark-bounded history retention GC loop
		if a.tryEnterInFlight() {
			safeGo("sidecar-gc-loop", func() {
				defer a.inFlight.Done()
				gcInterval := time.Duration(a.Tuning().GCIntervalSec) * time.Second
				if gcInterval <= 0 {
					gcInterval = time.Hour
				}
				ticker := time.NewTicker(gcInterval)
				defer ticker.Stop()
				for {
					select {
					case <-loopCtx.Done():
						return
					case <-a.stopCh:
						return
					case <-ticker.C:
						if a.online.Load() && a.IsLeader() {
							runCtx := a.getLeaderContext(loopCtx)
							if _, _, err := a.RunHistoryGC(runCtx); err != nil && runCtx.Err() == nil {
								log.Printf("[TreeSync GC] node=%s prune error: %v", a.Engine.NodeID(), err)
							}
						}
					}
				}
			})
		}

		// 3. Optional periodic Merkle consistency watchdog & auto-repair loop
		if recSec := a.Tuning().AutoReconcileIntervalSec; recSec > 0 && a.tryEnterInFlight() {
			safeGo("auto-reconcile-loop", func() {
				defer a.inFlight.Done()
				ticker := time.NewTicker(time.Duration(recSec) * time.Second)
				defer ticker.Stop()
				for {
					select {
					case <-loopCtx.Done():
						return
					case <-a.stopCh:
						return
					case <-ticker.C:
						if a.online.Load() && a.IsLeader() {
							a.RunAutoReconcilePass(a.getLeaderContext(loopCtx))
						}
					}
				}
			})
		}

		// 4. Automatic schema discovery & safe additive DDL watch loop (active only when rules enable AutoDiscover/SyncDDL)
		if a.tryEnterInFlight() {
			safeGo("schema-watch-loop", func() {
				defer a.inFlight.Done()
				watchInterval := time.Duration(a.Tuning().SchemaWatchIntervalSec) * time.Second
				if watchInterval <= 0 {
					watchInterval = 30 * time.Second
				}
				ticker := time.NewTicker(watchInterval)
				defer ticker.Stop()
				var lastErrLog time.Time
				for {
					select {
					case <-loopCtx.Done():
						return
					case <-a.stopCh:
						return
					case <-ticker.C:
						if a.online.Load() && a.IsLeader() {
							runCtx := a.getLeaderContext(loopCtx)
							if a.Engine.HasSchemaWatchRules() {
								if _, err := a.Engine.DiscoverAndSyncLocalSchema(runCtx); err != nil && runCtx.Err() == nil && time.Since(lastErrLog) >= 30*time.Second {
									log.Printf("[TreeSync SchemaWatch] node=%s error: %v", a.Engine.NodeID(), err)
									lastErrLog = time.Now()
								}
							} else if a.Engine.HasPendingCaptureTables() {
								if _, err := a.Engine.HealPendingCaptureTables(runCtx); err != nil && runCtx.Err() == nil && time.Since(lastErrLog) >= 30*time.Second {
									log.Printf("[TreeSync CDC] node=%s pending trigger heal error: %v", a.Engine.NodeID(), err)
									lastErrLog = time.Now()
								}
							}
						}
					}
				}
			})
		}
	})
}

// RunSidecarGC executes one full watermark-bounded, chunked anti-lock cleanup across all 5 prunable sidecar tables:
// _sync_outbox, _sync_applied_events, _sync_conflicts (AUTO_RESOLVED/RESOLVED), _sync_dlq (RETRIED/DISMISSED),
// and _sync_row_meta (deleted-row tombstones only), plus SQLite incremental_vacuum when space can be reclaimed.
func (a *NodeAgent) RunSidecarGC(ctx context.Context) (storage.SidecarPruneReport, error) {
	t := a.Tuning()
	cfg := engine.SidecarRetentionConfig{
		OutboxRetention:    time.Duration(t.OutboxRetentionDays) * 24 * time.Hour,
		OutboxMaxRetention: time.Duration(t.OutboxMaxRetentionDays) * 24 * time.Hour,
		AppliedRetention:   time.Duration(t.AppliedRetentionDays) * 24 * time.Hour,
		ConflictRetention:  time.Duration(t.ConflictRetentionDays) * 24 * time.Hour,
		DLQRetention:       time.Duration(t.DLQRetentionDays) * 24 * time.Hour,
		TombstoneRetention: time.Duration(t.RowMetaTombstoneDays) * 24 * time.Hour,
		ChunkSize:          t.GCChunkSize,
		ReclaimSpace:       true,
	}
	rep, err := a.Engine.PruneSidecarSafe(ctx, cfg)
	if err == nil {
		if rep.OutboxDeleted > 0 {
			a.gcOutboxPrunedTotal.Add(rep.OutboxDeleted)
		}
		if rep.AppliedDeleted > 0 {
			a.gcAppliedPrunedTotal.Add(rep.AppliedDeleted)
		}
		if rep.ConflictsDeleted > 0 {
			a.gcConflictsPrunedTotal.Add(rep.ConflictsDeleted)
		}
		if rep.DLQDeleted > 0 {
			a.gcDLQPrunedTotal.Add(rep.DLQDeleted)
		}
		if rep.TombstonesDeleted > 0 {
			a.gcTombstonesPrunedTotal.Add(rep.TombstonesDeleted)
		}
		a.gcLastOutboxBacklog.Store(rep.OutboxBacklogRows)
		if rep.OutboxBacklogRows > 50000 {
			log.Printf("[TreeSync GC] node=%s warning: _sync_outbox backlog=%d rows (a peer may be offline or decommissioned; check peer checkpoints or outbox_max_retention_days)", a.Engine.NodeID(), rep.OutboxBacklogRows)
		}
	}
	return rep, err
}

// RunHistoryGC executes one full safe bounded sidecar cleanup and returns (outboxDeleted, appliedDeleted, err)
// for backward compatibility with existing callers.
func (a *NodeAgent) RunHistoryGC(ctx context.Context) (int64, int64, error) {
	rep, err := a.RunSidecarGC(ctx)
	return rep.OutboxDeleted, rep.AppliedDeleted, err
}

// RunAutoReconcilePass audits all online descendants across all enabled tables using 16-bucket Merkle checksums.
// When tuning.AutoReconcileRepair is true, any detected drift is healed automatically.
func (a *NodeAgent) RunAutoReconcilePass(ctx context.Context) (driftsFound int, repairedRows int) {
	cfg := a.Engine.Config()
	if cfg == nil || cfg.Topology == nil {
		return 0, 0
	}
	t := a.Tuning()
	for _, desc := range cfg.Topology.DescendantsOf(a.Engine.NodeID()) {
		if !desc.Online || desc.Endpoint == "" || a.cb.IsOffline(desc.ID) {
			continue
		}
		for _, rule := range a.Engine.ActiveRules(ctx) {
			if !rule.Enabled {
				continue
			}
			rep, err := a.CompareWithTarget(ctx, rule.TableName, desc)
			if err != nil || rep == nil || rep.Consistent {
				continue
			}
			driftsFound++
			a.reconcileDriftTotal.Add(1)
			log.Printf("[TreeSync Watchdog] Merkle drift detected on %s.%s (missing=%d extra=%d mismatch=%d)",
				desc.ID, rule.TableName, len(rep.MissingOnTarget), len(rep.ExtraOnTarget), len(rep.MismatchedRows))
			if t.AutoReconcileRepair {
				// Use safe non-destructive MERGE_KEEP_SOURCE in automatic background watchdog so in-flight
				// child inserts that haven't yet arrived upstream are NEVER accidentally deleted!
				cfgNow := a.Engine.Config()
				if me, ok := cfgNow.Topology.Get(a.Engine.NodeID()); ok {
					if _, bd, repErr := a.RepairNodes(ctx, rule.TableName, me, desc, model.RepairModeMergeKeepSource); repErr == nil {
						repairedRows += bd.TotalRepaired
						log.Printf("[TreeSync Watchdog] Auto-repaired %d rows on %s.%s (mode=%s)", bd.TotalRepaired, desc.ID, rule.TableName, bd.RepairMode)
					}
				}
			}
		}
	}
	return driftsFound, repairedRows
}

// Stop gracefully stops accepting new traffic, drains active HTTP handlers, hijacked WS applyLoops,
// and in-flight sync commits BEFORE cancelling stragglers, releasing HA lease (only when fully drained),
// and closing the Engine/DB cleanly.
func (a *NodeAgent) Stop() {
	a.stopOnce.Do(func() {
		// 1. Mark shuttingDown and close stopCh under inFlightMu so NO new SyncOnce/background tick can start,
		// WITHOUT immediately cancelling loopCancel so in-flight DB transactions & checkpoints commit cleanly!
		a.inFlightMu.Lock()
		a.shuttingDown.Store(true)
		close(a.stopCh)
		a.inFlightMu.Unlock()

		// 2. Stop accepting new inbound Data Plane HTTP requests & drain active HTTP handlers.
		if a.srv != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = a.srv.Shutdown(ctx)
			cancel()
		}

		// 3. Shut down hijacked WebSocket tunnels and wait for all in-flight applyLoop commits to drain.
		tunnelDrained := a.Tunnel.Shutdown(5 * time.Second)

		// 4. Gracefully wait for active SyncOnce cycles & background loops to finish committing;
		// only cancel loopCancel if any straggler exceeds the grace window.
		drained := make(chan struct{})
		go func() {
			a.inFlight.Wait()
			close(drained)
		}()
		inFlightDrained := false
		select {
		case <-drained:
			inFlightDrained = true
		case <-time.After(5 * time.Second):
			if a.loopCancel != nil {
				a.loopCancel()
			}
			a.resetLeaderContext(context.Background(), false)
			select {
			case <-drained:
				inFlightDrained = true
			case <-time.After(3 * time.Second):
			}
		}
		if a.loopCancel != nil {
			a.loopCancel()
		}
		a.resetLeaderContext(context.Background(), false)

		// 5. Close outbound network transports.
		a.Client.Close()

		// 6. Relinquish HA leader lease ONLY when all local writers have drained (if drain timed out,
		// let DB lease TTL expire safely rather than inviting active-active split-brain!).
		if g := a.LeaseGuard(); g != nil {
			if tunnelDrained && inFlightDrained {
				relCtx, relCancel := context.WithTimeout(context.Background(), 2*time.Second)
				_ = g.Release(relCtx)
				relCancel()
			} else {
				log.Printf("[TreeSync HA] node=%s skipping immediate lease release because graceful drain timed out (tunnel=%v inFlight=%v)",
					a.Engine.NodeID(), tunnelDrained, inFlightDrained)
			}
		}
		if a.Engine != nil {
			_ = a.Engine.Close()
		}
	})
}

// SyncOnce executes a full capture + bounded-parallel asymmetric-network-compliant pull/push/failover sync cycle.
// Each peer runs under its own lock & circuit breaker so a single slow or offline node never blocks healthy peers!
func (a *NodeAgent) SyncOnce(ctx context.Context) error {
	if !a.online.Load() || a.shuttingDown.Load() {
		return nil
	}
	if !a.tryEnterInFlight() {
		return nil
	}
	defer a.inFlight.Done()

	if g := a.LeaseGuard(); g != nil {
		if a.bgStarted.Load() {
			// When background ha-lease-loop is running, never renew using a caller's cancellable HTTP context!
			if !g.IsLeader() {
				return nil
			}
		} else {
			leader, err := g.TryAcquireOrRenew(ctx)
			a.resetLeaderContext(ctx, leader)
			if err != nil {
				return err
			}
			if !leader {
				return nil // Warm standby: another live instance owns the DB lease
			}
		}
	}

	ctx, leader := a.LeaderWriteContext(ctx)
	if !leader {
		return storage.ErrLeaseFenced
	}
	t := a.Tuning()
	if a.Engine.HasPendingCaptureTables() {
		if _, healErr := a.Engine.HealPendingCaptureTablesIfDue(ctx, 5*time.Second); healErr != nil && ctx.Err() == nil {
			log.Printf("[TreeSync CDC] node=%s pending trigger self-heal error (will retry): %v", a.Engine.NodeID(), healErr)
		}
	}
	if _, err := a.Engine.DrainLocalChanges(ctx, t.BatchSize, t.MaxBatchesPerCycle); err != nil {
		return err
	}
	cfg := a.Engine.Config()
	if cfg == nil || cfg.Topology == nil {
		return nil
	}
	topo := cfg.Topology
	me, ok := topo.Get(a.Engine.NodeID())
	if !ok || !me.Online {
		return nil
	}

	a.pruneStalePeersIfNeeded(cfg.Version, topo)
	sem := a.getSyncSem()

	// 1. Parent -> Direct Children (Bounded Parallel Fan-Out: zero head-of-line blocking!)
	var childWG sync.WaitGroup
childLoop:
	for _, ch := range topo.ChildrenOf(me.ID) {
		child := ch
		if !child.Online {
			a.cb.MarkForcedOffline(child.ID, true)
			continue
		}
		// Clear forced-offline flag once topology marks child online again (enables instant recovery)
		if a.cb.IsForcedOffline(child.ID) {
			a.cb.MarkForcedOffline(child.ID, false)
		}
		wasOffline := a.cb.IsOffline(child.ID)
		if !a.cb.Allow(child.ID) {
			continue
		}
		if wasOffline {
			// Non-blocking HALF_OPEN recovery probe: never let a dead child's recovery dial
			// stall Step 2 Direct Failover Bypass to its healthy descendant stations!
			a.inFlight.Add(1)
			safeGo("half-open-probe-"+child.ID, func() {
				defer a.inFlight.Done()
				probeCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
				defer cancel()
				_, probeErr := a.Client.Health(probeCtx, topo, child, me)
				a.recordPeerProbe(child.ID, probeErr)
			})
			continue
		}
		if ctx.Err() != nil {
			break childLoop
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			break childLoop
		}
		if ctx.Err() != nil {
			<-sem
			break childLoop
		}
		childWG.Add(1)
		safeGo("sync-child-"+child.ID, func() {
			defer childWG.Done()
			defer func() { <-sem }()
			var syncErr error
			switch child.TransportMode {
			case topology.TransportReverseWSTunnel:
				// Run cursor-based pull/push drain first so an unreachable/firewalled child fails fast
				// without stacking an extra WS HandshakeTimeout on top of TCP dial timeout.
				syncErr = a.syncWithPeer(ctx, topo, child, me)
				if syncErr == nil {
					// Parent dials Reverse WS Tunnel to child for sub-second duplex streaming
					_ = a.Tunnel.DialChild(ctx, child.ID, child.Endpoint)
				}
			case topology.TransportParentPullPush, topology.TransportDirectPushPull, "":
				syncErr = a.syncWithPeer(ctx, topo, child, me)
			case topology.TransportSSHBastion:
				// Child dials parent via SSH bastion; parent probes child health to detect BOTH:
				// (1) child crash -> activates direct failover bypass to grandchildren, AND
				// (2) SSH bastion outage -> child is alive but reports me.ID in UnreachablePeers ->
				//     parent automatically falls back to direct top-down sync until bastion recovers!
				var st *model.NodeRuntimeStats
				st, syncErr = a.Client.Health(ctx, topo, child, me)
				if syncErr == nil && st != nil {
					a.setChildUnreachablePeers(child.ID, st.UnreachablePeers)
					if containsPeerID(st.UnreachablePeers, me.ID) {
						log.Printf("[TreeSync Failover] %s reports parent %s unreachable via SSH bastion; auto-falling back to direct parent pull/push", child.ID, me.ID)
						a.bastionFallbackTotal.Add(1)
						syncErr = a.syncWithPeer(ctx, topo, child, me)
					}
				}
			default:
				// Custom registered TransportMode plugins (via transport.RegisterDialer)
				syncErr = a.syncWithPeer(ctx, topo, child, me)
			}
			a.recordPeerProbe(child.ID, syncErr)
		})
	}
	childWG.Wait()

	// 2a. Non-blocking HALF_OPEN recovery probes for offline non-direct descendants (e.g. L2 station
	// that crashed simultaneously with L1 branch). Guarantees L2 auto-rejoins immediately if it recovers before L1!
	for _, openID := range a.cb.OpenPeers() {
		desc, exists := topo.Get(openID)
		if !exists || !desc.Online || desc.ParentID == me.ID || !topo.IsAncestor(me.ID, desc.ID) {
			continue
		}
		if !a.cb.Allow(desc.ID) {
			continue
		}
		a.inFlight.Add(1)
		dCopy := desc
		safeGo("half-open-desc-"+dCopy.ID, func() {
			defer a.inFlight.Done()
			probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			_, probeErr := a.Client.Health(probeCtx, topo, dCopy, me)
			a.recordPeerProbe(dCopy.ID, probeErr)
		})
	}

	// 2b. Direct Failover Bypass + Partial-Partition Per-Edge Bypass (Bounded Parallel Fan-Out!)
	effectiveTopo := a.effectiveTopology(topo)
	bypassTargets := effectiveTopo.FailoverBypassTargets(me.ID)
	bypassSeen := make(map[string]bool, len(bypassTargets))
	for _, b := range bypassTargets {
		bypassSeen[b.ID] = true
	}
	for _, edgeTgt := range a.collectPartialPartitionBypassTargets(topo, effectiveTopo, me) {
		if !bypassSeen[edgeTgt.ID] {
			bypassSeen[edgeTgt.ID] = true
			bypassTargets = append(bypassTargets, edgeTgt)
		}
	}
	bypassIDs := make([]string, 0, len(bypassTargets))
	for _, b := range bypassTargets {
		bypassIDs = append(bypassIDs, b.ID)
	}
	a.Engine.SetActiveBypassTargets(bypassIDs)

	var bypassWG sync.WaitGroup
bypassLoop:
	for _, tgt := range bypassTargets {
		target := tgt
		if !a.cb.Allow(target.ID) {
			continue
		}
		if ctx.Err() != nil {
			break bypassLoop
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			break bypassLoop
		}
		if ctx.Err() != nil {
			<-sem
			break bypassLoop
		}
		bypassWG.Add(1)
		safeGo("sync-bypass-"+target.ID, func() {
			defer bypassWG.Done()
			defer func() { <-sem }()
			err := a.syncWithPeer(ctx, effectiveTopo, target, me)
			a.recordPeerProbe(target.ID, err)
		})
	}
	bypassWG.Wait()
	a.Engine.SetFailoverState(len(bypassTargets) > 0, "")

	// 3. Child -> Direct Parent (ONLY when allowed by TransportMode & firewall!
	//    Check cb.Allow INSIDE allowed branches so non-dialing modes never consume parent's HALF_OPEN gate.)
	if parent := topo.ParentOf(me.ID); parent != nil && parent.Online {
		switch me.TransportMode {
		case topology.TransportDirectPushPull:
			if a.cb.Allow(parent.ID) {
				err := a.syncWithPeer(ctx, topo, parent, me)
				a.recordPeerProbe(parent.ID, err)
			}
		case topology.TransportSSHBastion:
			if me.Bastion.Enabled && a.cb.Allow(parent.ID) {
				err := a.syncWithPeer(ctx, topo, parent, me)
				a.recordPeerProbe(parent.ID, err)
			}
		}
	}

	return nil
}

// RecordPeerProbe updates the peer circuit breaker from a probe or sync outcome while ignoring
// local DB errors and auth/config/canceled errors (releasing any HALF_OPEN probe gate cleanly).
func (a *NodeAgent) RecordPeerProbe(peerID string, err error) {
	if err == nil {
		a.cb.RecordSuccess(peerID)
		return
	}
	// Never trip a remote peer's circuit breaker due to our OWN local DB lock/disk error!
	if isLocalDBError(err) {
		a.cb.ReleaseHalfOpen(peerID)
		log.Printf("[TreeSync] node=%s local DB error while syncing with %s (circuit breaker unaffected): %v", a.Engine.NodeID(), peerID, err)
		return
	}
	// Never falsely declare a live peer crashed on auth/config errors (400/401/403) or caller context cancellation!
	if transport.IsAuthOrConfigError(err) {
		a.cb.ReleaseHalfOpen(peerID)
		log.Printf("[TreeSync] node=%s auth/config/canceled error talking to %s (circuit breaker unaffected): %v", a.Engine.NodeID(), peerID, err)
		return
	}
	a.cb.RecordFailure(peerID, err)
}

func (a *NodeAgent) recordPeerProbe(peerID string, err error) {
	a.RecordPeerProbe(peerID, err)
}

func (a *NodeAgent) markPeerOffline(peerID string, offline bool) {
	a.cb.MarkForcedOffline(peerID, offline)
}

// IsPeerDetectedOffline reports whether real network health probing detected peerID as unreachable/crashed.
func (a *NodeAgent) IsPeerDetectedOffline(peerID string) bool {
	return a.cb.IsOffline(peerID)
}

func (a *NodeAgent) effectiveTopology(topo *topology.Topology) *topology.Topology {
	openPeers := a.cb.OpenPeers()
	if len(openPeers) == 0 {
		return topo
	}
	cp := topo.Clone()
	for _, id := range openPeers {
		if n, ok := cp.Nodes[id]; ok {
			n.Online = false
		}
	}
	return cp
}

// collectPartialPartitionBypassTargets finds isolated grandchildren whose direct parent is ALIVE
// to us, but reported that child unreachable (e.g., Branch <-> Station LAN fiber cut while Group -> Station WAN is up).
// If the grandchild itself is also offline from us, BFS continues downward to rescue healthy L3+ descendants.
func (a *NodeAgent) collectPartialPartitionBypassTargets(topo, effectiveTopo *topology.Topology, me *topology.Node) []*topology.Node {
	var out []*topology.Node
	visited := make(map[string]bool)
	for _, ch := range effectiveTopo.ChildrenOf(me.ID) {
		if !ch.Online {
			continue // Whole-child outage is already handled by FailoverBypassTargets
		}
		unreachIDs := a.getChildUnreachablePeers(ch.ID)
		if len(unreachIDs) == 0 {
			continue
		}
		var queue []*topology.Node
		for _, uid := range unreachIDs {
			if visited[uid] {
				continue
			}
			uNode, ok := effectiveTopo.Get(uid)
			if !ok || !topo.IsAncestor(ch.ID, uid) {
				continue
			}
			visited[uid] = true
			queue = append(queue, uNode)
		}
		for len(queue) > 0 {
			cur := queue[0]
			queue = queue[1:]
			if cur.Online && cur.AllowDirectFailover {
				dec := topo.CheckAsymmetricNetworkPolicy(me.ID, cur.ID)
				if dec.Allowed && !dec.RequireBastion {
					out = append(out, cur)
				}
			} else if !cur.Online {
				for _, sub := range effectiveTopo.ChildrenOf(cur.ID) {
					if !visited[sub.ID] {
						visited[sub.ID] = true
						queue = append(queue, sub)
					}
				}
			}
		}
	}
	return out
}

// syncWithPeer executes a FULL-DUPLEX PARALLEL adaptive drain loop (concurrent Pull + Push goroutines,
// up to MaxBatchesPerCycle batches of BatchSize each) under a per-peer lock, propagating all errors to guarantee zero data loss.
func (a *NodeAgent) syncWithPeer(ctx context.Context, topo *topology.Topology, peer, local *topology.Node) error {
	mu := a.peerLock(peer.ID)
	mu.Lock()
	defer mu.Unlock()

	t := a.Tuning()
	batchSize := t.BatchSize
	maxBatches := t.MaxBatchesPerCycle

	var (
		wg              sync.WaitGroup
		pullErr         error
		pushErr         error
		pushCaughtUp    bool
		finalPushCursor int64
	)

	wg.Add(2)

	// A. Adaptive Pull Drain Loop (concurrent full-duplex with Push!)
	safeGo("sync-pull-"+peer.ID, func() {
		defer wg.Done()
		pullCursor, cpErr := a.Engine.DB().GetCheckpoint(ctx, peer.ID, "pull")
		if cpErr != nil {
			pullErr = &localDBError{err: cpErr}
			return
		}
		dirtyEmptyPull := false
		flushEmptyPull := func() {
			if !dirtyEmptyPull {
				return
			}
			if err := a.Engine.DB().SetCheckpoint(ctx, peer.ID, "pull", pullCursor); err != nil && pullErr == nil {
				pullErr = &localDBError{err: err}
			}
			dirtyEmptyPull = false
		}
		defer flushEmptyPull()

		curPullLimit := batchSize
		pullMaxBytes := a.maxBodyBytes()
		if cm := a.Client.MaxBodyBytes(); cm > 0 && cm < pullMaxBytes {
			pullMaxBytes = cm
		}
		maxPullLoops := maxBatches
		if maxPullLoops < 64 {
			maxPullLoops = 64
		}
		shrinkRetries := 0
		for batch := 0; batch < maxPullLoops; batch++ {
			if ctx.Err() != nil {
				pullErr = ctx.Err()
				break
			}
			prevPullCursor := pullCursor
			pullResp, err := a.Client.PullWithMaxBytes(ctx, topo, peer, local, pullCursor, curPullLimit, pullMaxBytes)
			if err != nil {
				if ovErr, ok := transport.IsOversizedEventError(err); ok {
					ovCopy := *ovErr
					if ovCopy.PeerID == "" {
						ovCopy.PeerID = peer.ID
					}
					if ovCopy.Direction == "" {
						ovCopy.Direction = "pull"
					}
					a.recordBlockedOversized("pull", peer.ID, ovCopy)
					pullErr = &ovCopy
					break
				}
				if transport.IsPayloadTooLargeError(err) {
					if hint := transport.ExtractMaxBodyHint(err); hint > 0 && hint < pullMaxBytes {
						pullMaxBytes = hint
					}
					if curPullLimit > 1 && shrinkRetries < 16 {
						shrinkRetries++
						curPullLimit = curPullLimit / 2
						batch--
						continue
					}
					a.recordBlockedOversized("pull", peer.ID, transport.OversizedEventError{
						NodeID:     peer.ID,
						PeerID:     a.Engine.NodeID(),
						Direction:  "pull",
						SeqID:      pullCursor + 1,
						MaxBytes:   pullMaxBytes,
						DetectedAt: time.Now(),
					})
					pullErr = err
					break
				}
				pullErr = err
				break
			}
			shrinkRetries = 0
			if pullResp == nil {
				break
			}
			a.clearBlockedOversized("pull", peer.ID)
			if topo != nil && local != nil && topo.IsAncestor(local.ID, peer.ID) {
				a.setChildUnreachablePeers(peer.ID, pullResp.UnreachablePeers)
			}
			// Detect remote DB / sidecar rebuild via node_epoch change (catches resets even if
			// remote max_outbox_seq has already surpassed or hasn't yet written past pullCursor).
			if pullResp.NodeEpoch != "" {
				prevEpoch, known := a.Engine.GetPeerEpoch(ctx, peer.ID)
				if !known {
					if err := a.Engine.SetPeerEpoch(ctx, peer.ID, pullResp.NodeEpoch); err != nil {
						pullErr = &localDBError{err: err}
						break
					}
				} else if prevEpoch != pullResp.NodeEpoch {
					log.Printf("[TreeSync] Peer %q node_epoch changed (%s -> %s); resetting pull checkpoint from %d to 0",
						peer.ID, prevEpoch, pullResp.NodeEpoch, pullCursor)
					if err := a.Engine.DB().SetCheckpoint(ctx, peer.ID, "pull", 0); err != nil {
						pullErr = &localDBError{err: err}
						break
					}
					pullCursor = 0
					dirtyEmptyPull = false
					if err := a.Engine.SetPeerEpoch(ctx, peer.ID, pullResp.NodeEpoch); err != nil {
						pullErr = &localDBError{err: err}
						break
					}
					if !pullResp.CursorReset && prevPullCursor > 0 {
						continue
					}
				}
			}
			if len(pullResp.Events) > 0 {
				if _, applyErr := a.Engine.ApplyBatch(ctx, peer.ID, pullResp.Events); applyErr != nil {
					// ZERO-LOSS: never advance pull checkpoint on apply/relay failure!
					// CONFIG_STALE is a retryable version lag (exempt from circuit breaker) rather than a DB fault.
					if transport.IsConfigStaleError(applyErr) {
						pullErr = applyErr
					} else {
						pullErr = &localDBError{err: applyErr}
					}
					break
				}
				if err := a.Engine.DB().SetCheckpoint(ctx, peer.ID, "pull", pullResp.LastSeqID); err != nil {
					pullErr = &localDBError{err: err}
					break
				}
				pullCursor = pullResp.LastSeqID
				dirtyEmptyPull = false
			} else if pullResp.CursorReset || pullResp.LastSeqID > pullCursor {
				// Coalesce consecutive empty-window cursor advances into a single DB write at loop exit.
				pullCursor = pullResp.LastSeqID
				dirtyEmptyPull = true
			}
			if !pullResp.HasMore || (!pullResp.CursorReset && pullResp.LastSeqID <= prevPullCursor) {
				break
			}
			// Keep regular full-row-count batches bounded by maxBatches, while allowing byte-split batches to finish draining.
			if batch+1 >= maxBatches && len(pullResp.Events) >= curPullLimit {
				break
			}
		}
	})

	// B. Adaptive Push Drain Loop (concurrent full-duplex with Pull!)
	safeGo("sync-push-"+peer.ID, func() {
		defer wg.Done()
		pushCursor, cpErr := a.Engine.DB().GetCheckpoint(ctx, peer.ID, "push")
		if cpErr != nil {
			pushErr = &localDBError{err: cpErr}
			return
		}
		dirtyEmptyPush := false
		flushEmptyPush := func() {
			if !dirtyEmptyPush {
				return
			}
			if err := a.Engine.DB().SetCheckpoint(ctx, peer.ID, "push", pushCursor); err != nil && pushErr == nil {
				pushErr = &localDBError{err: err}
			}
			dirtyEmptyPush = false
		}
		defer flushEmptyPush()

		pushBudget := a.maxBodyBytes()
		if cm := a.Client.MaxBodyBytes(); cm > 0 && cm < pushBudget {
			pushBudget = cm
		}
		for batch := 0; batch < maxBatches; batch++ {
			if ctx.Err() != nil {
				pushErr = ctx.Err()
				break
			}
			prevCursor := pushCursor
			outResp, err := a.Engine.PullForPeer(ctx, peer.ID, pushCursor, batchSize)
			if err != nil {
				pushErr = &localDBError{err: err}
				break
			}
			if outResp == nil {
				break
			}
			toPush := outResp.Events
			if outResp.CursorReset {
				a.clearWSAckedSeqs(peer.ID, 0)
			} else if len(toPush) > 0 {
				// Skip events already confirmed applied via active Reverse WS Tunnel ACK (eliminates 2x double-send!).
				toPush = a.filterWSAckedEvents(peer.ID, toPush, outResp.LastSeqID)
			}
			if len(toPush) > 0 {
				fromID := a.Engine.NodeID()
				if local != nil && local.ID != "" {
					fromID = local.ID
				}
				idx := 0
				chunkMaxCount := len(toPush)
				for idx < len(toPush) {
					if ctx.Err() != nil {
						pushErr = ctx.Err()
						break
					}
					chunk, chunkBytes, ovErr, packErr := transport.PackPushRequestPrefix(fromID, toPush[idx:], chunkMaxCount, pushBudget)
					if packErr != nil {
						pushErr = &localDBError{err: packErr}
						break
					}
					if ovErr != nil {
						ovCopy := *ovErr
						ovCopy.NodeID = a.Engine.NodeID()
						ovCopy.PeerID = peer.ID
						ovCopy.Direction = "push"
						a.recordBlockedOversized("push", peer.ID, ovCopy)
						pushErr = &ovCopy
						break
					}
					_, pErr := a.Client.Push(ctx, topo, peer, local, chunk)
					if transport.IsConfigStaleError(pErr) && topo != nil && local != nil && topo.IsAncestor(local.ID, peer.ID) {
						// Auto-heal: descendant rejected batch because its active config lags behind event ConfigVersion.
						// Propagate latest ClusterConfig down and retry this batch once without advancing push cursor!
						if curCfg := a.Engine.Config(); curCfg != nil {
							if cfgErr := a.Client.PushConfig(ctx, topo, peer, local, curCfg); cfgErr == nil {
								_, pErr = a.Client.Push(ctx, topo, peer, local, chunk)
							} else {
								log.Printf("[TreeSync] auto-push config v%d to stale peer %s failed: %v", curCfg.Version, peer.ID, cfgErr)
							}
						}
					}
					if pErr != nil && transport.IsPayloadTooLargeError(pErr) {
						hint := transport.ExtractMaxBodyHint(pErr)
						if hint > 0 && hint < pushBudget {
							pushBudget = hint
						}
						if len(chunk) > 1 {
							chunkMaxCount = len(chunk) / 2
							continue
						}
						evt := chunk[0]
						ov := transport.OversizedEventError{
							NodeID:     a.Engine.NodeID(),
							PeerID:     peer.ID,
							Direction:  "push",
							SeqID:      evt.SeqID,
							EventID:    evt.EventID,
							TableName:  evt.TableName,
							PKValue:    evt.PKValue,
							EventBytes: chunkBytes,
							MaxBytes:   hint,
							DetectedAt: time.Now(),
						}
						a.recordBlockedOversized("push", peer.ID, ov)
						pushErr = &ov
						break
					}
					if pErr != nil {
						pushErr = pErr
						break
					}
					a.clearBlockedOversized("push", peer.ID)
					idx += len(chunk)
					chunkMaxCount = len(toPush) - idx

					// Advance push checkpoint strictly to the last contiguously confirmed SeqID!
					confirmedSeq := chunk[len(chunk)-1].SeqID
					if idx == len(toPush) && outResp.LastSeqID > confirmedSeq {
						confirmedSeq = outResp.LastSeqID
					}
					if err := a.Engine.DB().SetCheckpoint(ctx, peer.ID, "push", confirmedSeq); err != nil {
						pushErr = &localDBError{err: err}
						break
					}
					pushCursor = confirmedSeq
					dirtyEmptyPush = false
				}
				if pushErr != nil {
					break
				}
			} else if outResp.CursorReset || outResp.LastSeqID > pushCursor {
				// Coalesce consecutive empty or WS-already-acked windows into 1 DB checkpoint write at loop exit.
				pushCursor = outResp.LastSeqID
				dirtyEmptyPush = true
			}
			if !outResp.HasMore || (!outResp.CursorReset && outResp.LastSeqID <= prevCursor) {
				pushCaughtUp = !outResp.HasMore
				break
			}
		}
		finalPushCursor = pushCursor
	})

	wg.Wait()
	// Resume real-time WS push ONLY when HTTP push drain truly reached tail (!HasMore) without error or cancellation.
	if pushCaughtUp && pushErr == nil && ctx.Err() == nil && a.Tunnel != nil {
		a.Tunnel.ResumePushIfCaughtUp(peer.ID, finalPushCursor)
	}
	if pullErr != nil {
		return pullErr
	}
	return pushErr
}

// PropagateConfigDown pushes a new ClusterConfig from this node down to all reachable descendants in parallel.
// PropagateConfigDown pushes a new ClusterConfig down to all descendants in parallel (bounded concurrency)
// and returns per-node errors.
func (a *NodeAgent) PropagateConfigDown(ctx context.Context, cfg *model.ClusterConfig) map[string]error {
	errs, _ := a.PropagateConfigDownWithReceipts(ctx, cfg)
	return errs
}

// PropagateConfigDownWithReceipts pushes a new ClusterConfig down to all descendants in parallel
// and returns both per-node errors and per-node activation receipts (activated_at, persisted_version, config_digest).
func (a *NodeAgent) PropagateConfigDownWithReceipts(ctx context.Context, cfg *model.ClusterConfig) (map[string]error, map[string]*model.ApplyConfigReceipt) {
	errs := make(map[string]error)
	receipts := make(map[string]*model.ApplyConfigReceipt)
	if err := a.Engine.HotReloadConfig(ctx, cfg); err != nil {
		errs[a.Engine.NodeID()] = err
		return errs, receipts
	}
	localDigest, localActAt := a.Engine.ConfigActivationMeta()
	var localActPtr *time.Time
	if !localActAt.IsZero() {
		ts := localActAt
		localActPtr = &ts
	}
	receipts[a.Engine.NodeID()] = &model.ApplyConfigReceipt{
		Status:           "reloaded",
		Version:          cfg.Version,
		PersistedVersion: a.Engine.PersistedConfigVersion(),
		ConfigDigest:     localDigest,
		ActivatedAt:      localActPtr,
	}
	me, ok := cfg.Topology.Get(a.Engine.NodeID())
	if !ok {
		return errs, receipts
	}
	descendants := cfg.Topology.DescendantsOf(me.ID)
	if len(descendants) == 0 {
		return errs, receipts
	}
	const perPeerTimeout = 5 * time.Second
	sem := make(chan struct{}, 16)
	var errMu sync.Mutex
	var wg sync.WaitGroup
	for _, d := range descendants {
		desc := d
		if desc.Endpoint == "" {
			continue
		}
		// Skip offline/paused targets only if they are already unreachable; paused-but-running targets
		// still receive config updates with a tight timeout so they converge on topology changes cleanly!
		if !desc.Online && a.cb.IsOffline(desc.ID) {
			continue
		}
		wg.Add(1)
		sem <- struct{}{}
		safeGo("propagate-config-"+desc.ID, func() {
			defer wg.Done()
			defer func() { <-sem }()
			timeout := perPeerTimeout
			if !desc.Online {
				timeout = 2 * time.Second
			}
			pushCtx := ctx
			var cancel context.CancelFunc
			if dl, hasDL := ctx.Deadline(); !hasDL || time.Until(dl) > timeout {
				pushCtx, cancel = context.WithTimeout(ctx, timeout)
				defer cancel()
			}
			dialTarget := *desc
			dialTarget.Online = true
			rec, err := a.Client.PushConfigWithReceipt(pushCtx, cfg.Topology, &dialTarget, me, cfg)
			if err != nil {
				if desc.Online {
					errMu.Lock()
					errs[desc.ID] = err
					errMu.Unlock()
				}
				return
			}
			if rec != nil {
				errMu.Lock()
				receipts[desc.ID] = rec
				errMu.Unlock()
			}
		})
	}
	wg.Wait()
	return errs, receipts
}

// PushSnapshotToTarget pushes scoped snapshot pages top-down from this node (e.g. Group) to targetNode.
// Because the ancestor initiates the connection, this works cleanly even when targetNode cannot dial back to Group!
func (a *NodeAgent) PushSnapshotToTarget(ctx context.Context, tableName string, targetNode *topology.Node) (int, error) {
	cfg := a.Engine.Config()
	if cfg == nil || cfg.Topology == nil {
		return 0, fmt.Errorf("missing config")
	}
	rule, ok := a.Engine.GetRule(tableName)
	if !ok {
		return 0, fmt.Errorf("no sync rule for table %q", tableName)
	}
	me, ok := cfg.Topology.Get(a.Engine.NodeID())
	if !ok {
		return 0, fmt.Errorf("unknown local node")
	}
	total := 0
	afterPK := ""
	snapHLC := a.Engine.Clock().Now()
	ownerResolver := a.Engine.MakeBatchOwnerResolver(rule)
	for {
		page, err := reconcile.FetchScopedSnapshotPageWithResolver(ctx, a.Engine.DB(), cfg.Topology, rule, targetNode.ID, afterPK, 200, ownerResolver)
		if err != nil {
			return total, err
		}
		page.SnapshotHLC = snapHLC
		if len(page.Rows) > 0 {
			n, err := a.Client.PushSnapshotPage(ctx, cfg.Topology, targetNode, me, transport.ApplySnapshotPageRequest{
				OriginNodeID: me.ID,
				OriginLevel:  me.Level,
				Page:         page,
			})
			if err != nil {
				return total, err
			}
			total += n
		}
		if !page.HasMore || page.NextPK == "" || page.NextPK == afterPK {
			break
		}
		afterPK = page.NextPK
	}
	return total, nil
}

// BootstrapTableSnapshot pulls a full scoped snapshot of tableName from sourceNode into this node.
func (a *NodeAgent) BootstrapTableSnapshot(ctx context.Context, tableName string, sourceNode *topology.Node) (int, error) {
	cfg := a.Engine.Config()
	if cfg == nil || cfg.Topology == nil {
		return 0, fmt.Errorf("missing config")
	}
	me, ok := cfg.Topology.Get(a.Engine.NodeID())
	if !ok {
		return 0, fmt.Errorf("unknown local node")
	}
	total := 0
	afterPK := ""
	pinnedHLC := ""
	for {
		page, err := a.Client.FetchSnapshotPageWithHLC(ctx, cfg.Topology, sourceNode, me, tableName, me.ID, afterPK, 200, pinnedHLC)
		if err != nil {
			return total, err
		}
		if pinnedHLC == "" && !page.SnapshotHLC.IsZero() {
			pinnedHLC = page.SnapshotHLC.String()
		}
		if len(page.Rows) > 0 {
			n, err := a.Engine.ApplySnapshotPage(ctx, page, sourceNode.ID, sourceNode.Level)
			if err != nil {
				return total, err
			}
			total += n
		}
		if !page.HasMore || page.NextPK == "" || page.NextPK == afterPK {
			break
		}
		afterPK = page.NextPK
	}
	return total, nil
}

// sharedAuditScopeNodeID selects the shared visibility scope between sourceNode and targetNode.
// Comparing an ancestor (e.g. Group HQ L0) with a descendant (e.g. Station L2) in EITHER direction
// must always scope to the deeper node (Station L2) so unrelated sibling stations' rows on Group HQ
// are never misclassified as extra rows or overwritten.
func sharedAuditScopeNodeID(sourceNode, targetNode *topology.Node) string {
	if sourceNode.Level > targetNode.Level {
		return sourceNode.ID
	}
	return targetNode.ID
}

// fetchBucketsForNodeFiltered supports Two-Phase Merkle Reconciliation with hash-version negotiation:
// Phase 1 passes includeRowHashes=false, bucketIDs=nil (transfers only 16 tiny digests <2KB);
// Phase 2 passes includeRowHashes=true, bucketIDs=[divergent IDs] (transfers ONLY divergent bucket rows!).
func (a *NodeAgent) fetchBucketsForNodeFiltered(
	ctx context.Context,
	cfg *model.ClusterConfig,
	rule *rules.SyncRule,
	me, node *topology.Node,
	scopeNodeID string,
	includeRowHashes bool,
	bucketIDs []int,
	hashVersion int,
) ([]model.AuditBucket, map[string]map[string]any, int, error) {
	if hashVersion <= 0 {
		hashVersion = reconcile.HashVersion1
	}
	consistent, _ := ctx.Value(recoveryAuditKey{}).(bool)
	if node.ID == a.Engine.NodeID() {
		var filter map[int]bool
		if len(bucketIDs) > 0 {
			filter = make(map[int]bool, len(bucketIDs))
			for _, id := range bucketIDs {
				filter[id] = true
			}
		}
		buckets, rows, err := reconcile.ComputeScopedBucketsForNodeVersioned(ctx, a.Engine.DB(), cfg.Topology, rule, a.Engine.NodeID(), scopeNodeID, includeRowHashes, filter, a.Engine.MakeBatchOwnerResolver(rule), hashVersion, consistent)
		return buckets, rows, hashVersion, err
	}
	resp, err := a.Client.FetchAuditBuckets(ctx, cfg.Topology, node, me, transport.AuditBucketsRequest{
		TableName:          rule.TableName,
		ScopeNodeID:        scopeNodeID,
		IncludeRowHashes:   includeRowHashes,
		BucketIDs:          bucketIDs,
		HashVersion:        hashVersion,
		ConsistentSnapshot: consistent,
	})
	if err != nil {
		return nil, nil, 0, fmt.Errorf("fetch audit buckets from %s: %w", node.ID, err)
	}
	if consistent && !resp.ConsistentSnapshot {
		return nil, nil, 0, fmt.Errorf("node %s does not acknowledge consistent snapshots", node.ID)
	}
	effVer := resp.HashVersion
	if effVer <= 0 {
		effVer = reconcile.HashVersion1
	}
	return resp.Buckets, resp.Rows, effVer, nil
}

func (a *NodeAgent) deliverRepairEvents(
	ctx context.Context,
	cfg *model.ClusterConfig,
	me, destNode *topology.Node,
	fromNodeID string,
	events []model.SyncEvent,
) (*model.PushResponse, error) {
	if len(events) == 0 {
		return &model.PushResponse{NodeID: destNode.ID}, nil
	}
	if destNode.ID == a.Engine.NodeID() {
		resp, err := a.Engine.ApplyBatch(ctx, fromNodeID, events)
		if err != nil {
			return resp, fmt.Errorf("apply local repair batch on %s: %w", destNode.ID, err)
		}
		return resp, nil
	}
	resp, err := a.Client.PushFrom(ctx, cfg.Topology, destNode, me, fromNodeID, events)
	if err != nil {
		return resp, fmt.Errorf("push repair batch to %s: %w", destNode.ID, err)
	}
	return resp, nil
}

func deterministicRepairEventID(repairID, tableName, op, originID, destID, pkVal string) string {
	if repairID == "" {
		return uuid.NewString()
	}
	rid := repairID
	if len(rid) > 48 {
		h := sha256.Sum256([]byte(rid))
		rid = hex.EncodeToString(h[:12])
	}
	sum := sha256.Sum256([]byte(originID + "\x00" + destID + "\x00" + tableName + "\x00" + op + "\x00" + pkVal))
	return fmt.Sprintf("repair-%s-%s", rid, hex.EncodeToString(sum[:12]))
}

// filterOriginRelaySeeds returns the subset of repair events for which origin has at least one neighbor
// (other than dest) that lies in the event's targetScope and therefore needs origin-side tree fan-out
// (e.g., Branch->Station repair propagating up to Group, or Group->Branch broadcast reaching sibling branches).
func filterOriginRelaySeeds(
	topo *topology.Topology,
	rule *rules.SyncRule,
	origin, dest *topology.Node,
	events []model.SyncEvent,
) []model.SyncEvent {
	if topo == nil || rule == nil || origin == nil || dest == nil || len(events) == 0 {
		return nil
	}
	neighbors := topo.NeighborsOf(origin.ID)
	if len(neighbors) == 0 {
		return nil
	}
	var seeds []model.SyncEvent
	for _, evt := range events {
		var scope map[string]bool
		if len(evt.TargetNodes) > 0 {
			scope = make(map[string]bool, len(evt.TargetNodes))
			for _, id := range evt.TargetNodes {
				scope[id] = true
			}
		} else {
			scope = rule.EffectiveTargetScope(topo, evt.OwnerNodeID, evt.OriginNodeID)
		}
		for _, nb := range neighbors {
			if rules.ShouldRouteToNeighbor(topo, origin.ID, nb.ID, origin.ID, dest.ID, scope) {
				seed := evt
				// Strip direct-target CAS guards on origin relay seeds so downstream/sibling peers converge cleanly.
				seed.ExpectedTargetHash = ""
				seed.ExpectedAbsent = false
				seed.ExpectedHashVersion = 0
				seeds = append(seeds, seed)
				break
			}
		}
	}
	return seeds
}

// CompareNodes runs Two-Phase 16-bucket Merkle consistency verification between any reachable sourceNode and targetNode:
//   - Phase 1: fetches ONLY the 16 bucket SHA-256 digests in parallel (<2KB wire payload, zero row maps in RAM).
//     If all 16 buckets match, returns Consistent=true immediately with zero full-table network transfer!
//   - Phase 2: fetches row hashes and rows ONLY for the divergent buckets in parallel, minimizing memory & bandwidth.
func (a *NodeAgent) CompareNodes(ctx context.Context, tableName string, sourceNode, targetNode *topology.Node) (*model.AuditReport, error) {
	cfg := a.Engine.Config()
	if cfg == nil || cfg.Topology == nil {
		return nil, fmt.Errorf("missing cluster config")
	}
	if sourceNode == nil || targetNode == nil {
		return nil, fmt.Errorf("source and target nodes are required")
	}
	if sourceNode.ID == targetNode.ID {
		return nil, fmt.Errorf("source and target node cannot be the same (%s)", sourceNode.ID)
	}
	rule, ok := a.Engine.GetRule(tableName)
	if !ok {
		return nil, fmt.Errorf("no sync rule for table %q", tableName)
	}
	me, _ := cfg.Topology.Get(a.Engine.NodeID())
	scopeNodeID := sharedAuditScopeNodeID(sourceNode, targetNode)

	// Phase 1: Lightweight digest-only fetch on both nodes in parallel (negotiating HashVersion2 with automatic v1 fallback!)
	runPhase1 := func(reqHashVer int) ([]model.AuditBucket, []model.AuditBucket, int, int, error) {
		var (
			sb, tb         []model.AuditBucket
			sv, tv         int
			srcErr, tgtErr error
			wg             sync.WaitGroup
		)
		wg.Add(2)
		safeGo("merkle-p1-src", func() {
			defer wg.Done()
			sb, _, sv, srcErr = a.fetchBucketsForNodeFiltered(ctx, cfg, rule, me, sourceNode, scopeNodeID, false, nil, reqHashVer)
		})
		safeGo("merkle-p1-tgt", func() {
			defer wg.Done()
			tb, _, tv, tgtErr = a.fetchBucketsForNodeFiltered(ctx, cfg, rule, me, targetNode, scopeNodeID, false, nil, reqHashVer)
		})
		wg.Wait()
		if srcErr != nil {
			return nil, nil, 0, 0, fmt.Errorf("source %s: %w", sourceNode.ID, srcErr)
		}
		if tgtErr != nil {
			return nil, nil, 0, 0, fmt.Errorf("target %s: %w", targetNode.ID, tgtErr)
		}
		return sb, tb, sv, tv, nil
	}

	effectiveHashVer := reconcile.HashVersion2
	srcBuckets, tgtBuckets, srcVer, tgtVer, err := runPhase1(reconcile.HashVersion2)
	if err != nil {
		return nil, err
	}
	if srcVer != tgtVer {
		// Rolling-upgrade mixed-version pair: fall back cleanly to HashVersion1 so both sides compare identically!
		effectiveHashVer = reconcile.HashVersion1
		srcBuckets, tgtBuckets, _, _, err = runPhase1(reconcile.HashVersion1)
		if err != nil {
			return nil, err
		}
	} else if srcVer > 0 {
		effectiveHashVer = srcVer
	}

	tgtByID := make(map[int]model.AuditBucket, len(tgtBuckets))
	for _, tb := range tgtBuckets {
		tgtByID[tb.BucketID] = tb
	}
	var divergentIDs []int
	for _, sb := range srcBuckets {
		tb := tgtByID[sb.BucketID]
		if sb.Hash != tb.Hash || sb.RowCount != tb.RowCount {
			divergentIDs = append(divergentIDs, sb.BucketID)
		}
	}
	if len(divergentIDs) == 0 {
		// 100% consistent — zero rows loaded or transferred!
		rep := reconcile.CompareBuckets(sourceNode.ID, targetNode.ID, tableName, srcBuckets, nil, tgtBuckets, nil)
		rep.HashVersion = effectiveHashVer
		return rep, nil
	}

	// Phase 2: Fetch row hashes & projected rows strictly for divergent buckets in parallel
	var (
		srcDivBuckets, tgtDivBuckets []model.AuditBucket
		srcRows, tgtRows             map[string]map[string]any
		srcErr, tgtErr               error
		wg                           sync.WaitGroup
	)
	wg.Add(2)
	safeGo("merkle-p2-src", func() {
		defer wg.Done()
		srcDivBuckets, srcRows, _, srcErr = a.fetchBucketsForNodeFiltered(ctx, cfg, rule, me, sourceNode, scopeNodeID, true, divergentIDs, effectiveHashVer)
	})
	safeGo("merkle-p2-tgt", func() {
		defer wg.Done()
		tgtDivBuckets, tgtRows, _, tgtErr = a.fetchBucketsForNodeFiltered(ctx, cfg, rule, me, targetNode, scopeNodeID, true, divergentIDs, effectiveHashVer)
	})
	wg.Wait()
	if srcErr != nil {
		return nil, fmt.Errorf("source %s phase2: %w", sourceNode.ID, srcErr)
	}
	if tgtErr != nil {
		return nil, fmt.Errorf("target %s phase2: %w", targetNode.ID, tgtErr)
	}

	// Merge divergent bucket details back into full 16-bucket summaries
	divSet := make(map[int]bool, len(divergentIDs))
	for _, id := range divergentIDs {
		divSet[id] = true
	}
	srcDivMap := make(map[int]model.AuditBucket, len(srcDivBuckets))
	for _, b := range srcDivBuckets {
		srcDivMap[b.BucketID] = b
	}
	tgtDivMap := make(map[int]model.AuditBucket, len(tgtDivBuckets))
	for _, b := range tgtDivBuckets {
		tgtDivMap[b.BucketID] = b
	}
	for i := range srcBuckets {
		if divSet[srcBuckets[i].BucketID] {
			if nb, ok := srcDivMap[srcBuckets[i].BucketID]; ok {
				srcBuckets[i] = nb
			}
		}
	}
	for i := range tgtBuckets {
		if divSet[tgtBuckets[i].BucketID] {
			if nb, ok := tgtDivMap[tgtBuckets[i].BucketID]; ok {
				tgtBuckets[i] = nb
			}
		}
	}

	rep := reconcile.CompareBuckets(sourceNode.ID, targetNode.ID, tableName, srcBuckets, srcRows, tgtBuckets, tgtRows)
	rep.HashVersion = effectiveHashVer
	return rep, nil
}

// CompareWithTarget runs 16-bucket Merkle consistency verification between this node (source) and targetNode.
func (a *NodeAgent) CompareWithTarget(ctx context.Context, tableName string, targetNode *topology.Node) (*model.AuditReport, error) {
	cfg := a.Engine.Config()
	if cfg == nil || cfg.Topology == nil {
		return nil, fmt.Errorf("missing cluster config")
	}
	me, ok := cfg.Topology.Get(a.Engine.NodeID())
	if !ok {
		return nil, fmt.Errorf("local node %q not found in topology", a.Engine.NodeID())
	}
	return a.CompareNodes(ctx, tableName, me, targetNode)
}

// ValidateRepairMode validates repair_mode strictly (empty defaults to safe non-destructive MERGE_KEEP_SOURCE;
// unknown typos return an explicit error instead of silently downgrading to destructive SOURCE_WINS!).
func ValidateRepairMode(mode model.ReconcileRepairMode) (model.ReconcileRepairMode, error) {
	switch mode {
	case "":
		return model.RepairModeMergeKeepSource, nil
	case model.RepairModeMergeKeepSource, model.RepairModeMergeKeepTarget, model.RepairModeSourceWins:
		return mode, nil
	default:
		return "", fmt.Errorf("invalid repair_mode %q (allowed: MERGE_KEEP_SOURCE, MERGE_KEEP_TARGET, SOURCE_WINS)", mode)
	}
}

func normalizeRepairMode(mode model.ReconcileRepairMode) model.ReconcileRepairMode {
	m, err := ValidateRepairMode(mode)
	if err != nil {
		return model.RepairModeMergeKeepSource
	}
	return m
}

func (a *NodeAgent) resolveRepairOwner(
	ctx context.Context,
	cfg *model.ClusterConfig,
	rule *rules.SyncRule,
	origin, dest *topology.Node,
	pkVal string,
	row map[string]any,
) string {
	if rule == nil || rule.ScopeType != rules.ScopeSubtreeRouted {
		return ""
	}
	mode := rule.EffectiveOwnerMode()
	if mode == rules.OwnerModeColumn {
		return rule.ResolveOwnerNodeWithTopo(row, cfg.Topology)
	}
	fallbackOwner := sharedAuditScopeNodeID(origin, dest)
	localMeta, _ := a.Engine.DB().GetRowMeta(ctx, rule.TableName, pkVal)
	if mode == rules.OwnerModeAutoOrigin {
		if localMeta != nil && localMeta.OwnerNodeID != "" {
			return localMeta.OwnerNodeID
		}
		return fallbackOwner
	}
	// OwnerModeLookup: prefer dimension lookup -> local sidecar owner -> sharedAuditScopeNodeID fallback
	metaForFallback := localMeta
	if metaForFallback == nil || metaForFallback.OwnerNodeID == "" {
		metaForFallback = &conflict.RowMeta{OwnerNodeID: fallbackOwner}
	}
	return a.Engine.ResolveRowOwner(ctx, rule, row, metaForFallback, false)
}

func (a *NodeAgent) buildRepairEvent(
	ctx context.Context,
	cfg *model.ClusterConfig,
	rule *rules.SyncRule,
	repairID, tableName, op string,
	origin, dest *topology.Node,
	pkVal string,
	row map[string]any,
) model.SyncEvent {
	owner := a.resolveRepairOwner(ctx, cfg, rule, origin, dest, pkVal, row)
	var targets []string
	effScope := rule.EffectiveTargetScope(cfg.Topology, owner, origin.ID)
	if !effScope[dest.ID] {
		rawScope := rule.ComputeTargetScope(cfg.Topology, owner)
		if rawScope[dest.ID] {
			targets = make([]string, 0, len(rawScope))
			for id := range rawScope {
				targets = append(targets, id)
			}
			sort.Strings(targets)
		} else {
			targets = []string{dest.ID}
		}
	}
	var afterData map[string]any
	if op == model.OpRepairUpsert {
		afterData = row
	}
	return model.SyncEvent{
		EventID:       deterministicRepairEventID(repairID, tableName, op, origin.ID, dest.ID, pkVal),
		TableName:     tableName,
		Op:            op,
		PKColumn:      rule.PrimaryKey,
		PKValue:       pkVal,
		OwnerNodeID:   owner,
		TargetNodes:   targets,
		OriginNodeID:  origin.ID,
		OriginLevel:   origin.Level,
		Hops:          []string{origin.ID},
		HLC:           a.Engine.Clock().Now(),
		AfterData:     afterData,
		ConfigVersion: cfg.Version,
		CreatedAt:     time.Now(),
	}
}

// isUnassignedLegacyAutoOriginRow guards pre-existing business tables newly onboarded to AUTO_ORIGIN:
// if a row physically exists on sourceNode WITHOUT a _sync_row_meta owner record, SOURCE_WINS must NOT
// interpret the unassigned legacy row as "deleted from source" and wipe targetNode's business table!
func (a *NodeAgent) isUnassignedLegacyAutoOriginRow(ctx context.Context, sourceNode *topology.Node, rule *rules.SyncRule, pkVal string) bool {
	if rule == nil || sourceNode == nil || sourceNode.ID != a.Engine.NodeID() {
		return false
	}
	if rule.ScopeType != rules.ScopeSubtreeRouted || rule.EffectiveOwnerMode() != rules.OwnerModeAutoOrigin {
		return false
	}
	meta, err := a.Engine.DB().GetRowMeta(ctx, rule.TableName, pkVal)
	if err != nil || (meta != nil && meta.OwnerNodeID != "") {
		return false
	}
	row, err := a.Engine.DB().GetRowByPK(ctx, rule.TableName, rule.PrimaryKey, pkVal)
	return err == nil && row != nil
}

// RepairNodes heals inconsistencies between sourceNode and targetNode according to repairMode:
//   - SOURCE_WINS: target strictly matches source (upserts missing/mismatched -> target, deletes extra rows on target)
//   - MERGE_KEEP_SOURCE: safe non-destructive bidirectional backfill (missing -> target AND extra -> source, source wins field conflicts)
//   - MERGE_KEEP_TARGET: safe non-destructive bidirectional backfill (missing -> target AND extra -> source, target wins field conflicts)
func (a *NodeAgent) RepairNodes(
	ctx context.Context,
	tableName string,
	sourceNode, targetNode *topology.Node,
	mode model.ReconcileRepairMode,
) (*model.AuditReport, model.RepairBreakdown, error) {
	return a.RepairNodesWithID(ctx, tableName, sourceNode, targetNode, mode, "")
}

// RepairNodesWithID executes RepairNodes with a stable repairID so timeout retries generate deterministic
// EventIDs and reuse existing idempotency without double-applying rows.
func (a *NodeAgent) RepairNodesWithID(
	ctx context.Context,
	tableName string,
	sourceNode, targetNode *topology.Node,
	mode model.ReconcileRepairMode,
	repairID string,
) (*model.AuditReport, model.RepairBreakdown, error) {
	return a.executeRepairJob(ctx, tableName, sourceNode, targetNode, mode, repairID, nil)
}

// RepairFromReportWithID rechecks the saved comparison evidence before changing any rows.
func (a *NodeAgent) RepairFromReportWithID(
	ctx context.Context, report *model.AuditReport, sourceNode, targetNode *topology.Node,
	mode model.ReconcileRepairMode, repairID string,
) (*model.AuditReport, model.RepairBreakdown, error) {
	if report == nil {
		return nil, model.RepairBreakdown{}, fmt.Errorf("audit report is required")
	}
	return a.executeRepairJob(ctx, report.TableName, sourceNode, targetNode, mode, repairID, report)
}

// RepairTarget heals all missing, mismatched, and extra rows detected by CompareWithTarget on targetNode (SOURCE_WINS).
func (a *NodeAgent) RepairTarget(ctx context.Context, tableName string, targetNode *topology.Node) (*model.AuditReport, int, error) {
	cfg := a.Engine.Config()
	if cfg == nil || cfg.Topology == nil {
		return nil, 0, fmt.Errorf("missing cluster config")
	}
	me, ok := cfg.Topology.Get(a.Engine.NodeID())
	if !ok {
		return nil, 0, fmt.Errorf("local node %q not found in topology", a.Engine.NodeID())
	}
	rep, bd, err := a.RepairNodes(ctx, tableName, me, targetNode, model.RepairModeSourceWins)
	return rep, bd.TotalRepaired, err
}

// RegisterDataPlaneRoutes registers all TreeSync node-to-node Data Plane HTTP/WS endpoints.
func (a *NodeAgent) RegisterDataPlaneRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/api/v1/sync/pull", a.guardOnline(a.guardLeader(a.handlePull)))
	mux.HandleFunc("/api/v1/sync/push", a.guardOnline(a.guardLeader(a.handlePush)))
	mux.HandleFunc("/api/v1/sync/tunnel", a.guardOnline(a.guardLeader(func(w http.ResponseWriter, r *http.Request) {
		if a.verifyInbound(w, r, nil) {
			a.Tunnel.HandleAccept(w, r)
		}
	})))
	mux.HandleFunc("/api/v1/sync/snapshot", a.guardOnline(a.handleSnapshot))
	mux.HandleFunc("/api/v1/sync/snapshot/apply", a.guardOnline(a.guardLeader(a.handleSnapshotApply)))
	mux.HandleFunc("/api/v1/sync/snapshot/bootstrap", a.guardOnline(a.guardLeader(a.handleSnapshotBootstrap)))
	mux.HandleFunc("/api/v1/sync/schema", a.guardOnline(a.handleGetSchema))
	mux.HandleFunc("/api/v1/sync/schema/apply", a.guardOnline(a.guardLeader(a.handleApplySchema)))
	mux.HandleFunc("/api/v1/sync/schema/discover", a.guardOnline(a.guardLeader(a.handleSchemaDiscover)))
	mux.HandleFunc("/api/v1/sync/audit/buckets", a.guardOnline(a.handleAuditBuckets))
	mux.HandleFunc("/api/v1/sync/row-meta/batch", a.guardOnline(a.handleRowMetaBatch))
	mux.HandleFunc(transport.RepairProbePath, a.guardOnline(a.handleRepairProbe))
	mux.HandleFunc(transport.RecoveryFencePath, a.guardOnline(a.handleRecoveryFence))
	mux.HandleFunc("/api/v1/sync/gaps", a.guardOnline(a.handleListNodeGaps))
	mux.HandleFunc("/api/v1/sync/gaps/resolve", a.guardOnline(a.guardLeader(a.handleResolveNodeGap)))
	mux.HandleFunc("/api/v1/sync/config/apply", a.guardOnline(a.guardLeader(a.handleApplyConfig)))
	mux.HandleFunc("/api/v1/sync/health", a.guardOnline(a.handleHealth))
	mux.HandleFunc("/api/v1/sync/readyz", a.handleReadyz)
	mux.HandleFunc("/readyz", a.handleReadyz)
	mux.HandleFunc("/healthz", a.handleLiveness)
	mux.HandleFunc("/metrics", a.handleDataPlaneMetrics)
	mux.HandleFunc("/api/v1/sync/metrics", a.handleDataPlaneMetrics)
	mux.HandleFunc("/api/v1/sync/conflicts", a.guardOnline(a.handleRemoteListConflicts))
	mux.HandleFunc("/api/v1/sync/conflicts/resolve", a.guardOnline(a.guardLeader(a.handleRemoteResolveConflict)))
	mux.HandleFunc("/api/v1/sync/dlq", a.guardOnline(a.handleRemoteListDLQ))
	mux.HandleFunc("/api/v1/sync/dlq/detail", a.guardOnline(a.handleRemoteGetDLQDetail))
	mux.HandleFunc("/api/v1/sync/dlq/retry", a.guardOnline(a.guardLeader(a.handleRemoteRetryDLQ)))
	mux.HandleFunc("/api/v1/sync/dlq/dismiss", a.guardOnline(a.guardLeader(a.handleRemoteDismissDLQ)))
	mux.HandleFunc("/api/v1/sync/events", a.guardOnline(a.handleRemoteListEvents))
	mux.HandleFunc("/api/v1/sync/events/detail", a.guardOnline(a.handleRemoteGetEventDetail))
	mux.HandleFunc("/api/v1/sync/trigger", a.guardOnline(a.guardLeader(a.handleRemoteTriggerSync)))
	mux.HandleFunc("/api/v1/sync/table/rows", a.guardOnline(a.handleRemoteTableRows))
	mux.HandleFunc("/api/v1/sync/ownership/assign", a.guardOnline(a.guardLeader(a.handleRemoteAssignOwner)))
}

func (a *NodeAgent) maxBodyBytes() int64 {
	if ov := a.maxBodyBytesOverride.Load(); ov > 0 {
		return ov
	}
	mb := a.Tuning().MaxHTTPBodyMB
	if mb <= 0 {
		return transport.DefaultMaxBodyBytes
	}
	return int64(mb) * 1024 * 1024
}

// readVerifiedBody performs cheap auth-header/timestamp pre-check BEFORE decompressing GZIP,
// enforces configured MaxHTTPBodyMB, and verifies full HMAC-SHA256 signature.
func (a *NodeAgent) readVerifiedBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	secrets, verifyID := a.authPolicy()
	preSecret := ""
	for _, s := range secrets {
		if s != "" {
			preSecret = s
			break
		}
	}
	if err := transport.PreCheckAuthHeaders(r, preSecret); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return nil, false
	}
	if verifyID {
		if err := transport.VerifyPeerCertIdentity(r); err != nil {
			http.Error(w, err.Error(), http.StatusForbidden)
			return nil, false
		}
	}
	maxBytes := a.maxBodyBytes()
	body, err := transport.ReadMaybeGzipLimited(r.Body, r.Header.Get("Content-Encoding"), maxBytes)
	if err != nil {
		var ptl *transport.PayloadTooLargeError
		if errors.As(err, &ptl) {
			w.Header().Set("X-TreeSync-Error", "PAYLOAD_TOO_LARGE")
			w.Header().Set("X-TreeSync-Max-Body-Bytes", strconv.FormatInt(maxBytes, 10))
			http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
			return nil, false
		}
		http.Error(w, err.Error(), http.StatusBadRequest)
		return nil, false
	}
	if err := transport.VerifyRequestWithSecrets(r, secrets, body); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return nil, false
	}
	return body, a.authorizePrivilegedRequest(w, r)
}

func (a *NodeAgent) guardOnline(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !a.online.Load() || a.shuttingDown.Load() {
			http.Error(w, "node offline", http.StatusServiceUnavailable)
			return
		}
		next(w, r)
	}
}

func (a *NodeAgent) guardLeader(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, leader := a.LeaderWriteContext(r.Context())
		if !leader {
			http.Error(w, "node is warm standby (not active leader)", http.StatusServiceUnavailable)
			return
		}
		next(w, r.WithContext(ctx))
	}
}

// CheckDBAlive checks DB liveness (1-second cached) preferring the dedicated HA lease pool when configured
// so /readyz probes remain fast even under heavy business-pool saturation.
func (a *NodeAgent) CheckDBAlive(ctx context.Context) error {
	return a.checkDBAlive(ctx)
}

func (a *NodeAgent) checkDBAlive(ctx context.Context) error {
	a.dbPingMu.Lock()
	if !a.dbPingAt.IsZero() && time.Since(a.dbPingAt) < time.Second {
		err := a.dbPingErr
		a.dbPingMu.Unlock()
		return err
	}
	a.dbPingMu.Unlock()

	a.leaseMu.RLock()
	pingTarget := a.effectiveLeaseDBLocked()
	a.leaseMu.RUnlock()

	var err error
	if pingTarget != nil {
		if pinger, ok := pingTarget.(storage.LeaseStoreAdapter); ok {
			pCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
			err = pinger.PingDB(pCtx)
			cancel()
		}
	}
	if ctx.Err() == nil {
		a.dbPingMu.Lock()
		a.dbPingAt = time.Now()
		a.dbPingErr = err
		a.dbPingMu.Unlock()
	}
	return err
}

func (a *NodeAgent) handleLiveness(w http.ResponseWriter, _ *http.Request) {
	if a.shuttingDown.Load() {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "shutting_down", "node_id": a.Engine.NodeID()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "node_id": a.Engine.NodeID()})
}

func (a *NodeAgent) handleDataPlaneMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	nodeID := a.Engine.NodeID()
	stats := a.Engine.RuntimeStats(r.Context())
	onlineVal := 0
	if a.online.Load() && !a.shuttingDown.Load() {
		onlineVal = 1
	}
	leaderVal := 0
	if a.IsLeader() {
		leaderVal = 1
	}
	gc := a.GCStats()
	ringHits, ringMisses := a.Engine.OutboxRingStats()
	var fencingTerm int64
	if g := a.LeaseGuard(); g != nil {
		fencingTerm = g.FencingTerm()
	}
	openPeers := len(a.cb.OpenPeers())
	fmt.Fprintf(w, "# HELP treesync_node_online Whether this TreeSync Data Plane agent is online (1=up, 0=down)\n# TYPE treesync_node_online gauge\ntreesync_node_online{node=%q} %d\n", nodeID, onlineVal)
	fmt.Fprintf(w, "# HELP treesync_node_leader Whether this TreeSync agent holds active HA leadership\n# TYPE treesync_node_leader gauge\ntreesync_node_leader{node=%q} %d\n", nodeID, leaderVal)
	fmt.Fprintf(w, "# HELP treesync_ha_fencing_term Monotonic HA leader lease fencing term (0 when single-instance)\n# TYPE treesync_ha_fencing_term gauge\ntreesync_ha_fencing_term{node=%q} %d\n", nodeID, fencingTerm)
	fmt.Fprintf(w, "# HELP treesync_node_outbox_seq Latest outbox sequence ID\n# TYPE treesync_node_outbox_seq counter\ntreesync_node_outbox_seq{node=%q} %d\n", nodeID, stats.OutboxSeq)
	fmt.Fprintf(w, "# HELP treesync_node_applied_total Total remote events applied\n# TYPE treesync_node_applied_total counter\ntreesync_node_applied_total{node=%q} %d\n", nodeID, stats.AppliedCount)
	fmt.Fprintf(w, "# HELP treesync_node_pending_conflicts Pending manual conflicts\n# TYPE treesync_node_pending_conflicts gauge\ntreesync_node_pending_conflicts{node=%q} %d\n", nodeID, stats.PendingConflicts)
	fmt.Fprintf(w, "# HELP treesync_node_pending_dlq Pending DLQ items\n# TYPE treesync_node_pending_dlq gauge\ntreesync_node_pending_dlq{node=%q} %d\n", nodeID, stats.PendingDLQ)
	fmt.Fprintf(w, "# HELP treesync_gc_outbox_backlog_rows Current _sync_outbox backlog rows\n# TYPE treesync_gc_outbox_backlog_rows gauge\ntreesync_gc_outbox_backlog_rows{node=%q} %d\n", nodeID, gc.OutboxBacklogRows)
	fmt.Fprintf(w, "# HELP treesync_reconcile_drift_total Cumulative Merkle drift tables detected\n# TYPE treesync_reconcile_drift_total counter\ntreesync_reconcile_drift_total{node=%q} %d\n", nodeID, a.ReconcileDriftTotal())
	fmt.Fprintf(w, "# HELP treesync_tunnel_dropped_events_total Cumulative WS micro-batch dropped push events (recovered by pull cursor)\n# TYPE treesync_tunnel_dropped_events_total counter\ntreesync_tunnel_dropped_events_total{node=%q} %d\n", nodeID, a.Tunnel.DroppedEvents())
	fmt.Fprintf(w, "# HELP treesync_outbox_ring_hits_total Cumulative hot outbox ring cache hits (zero-DB fan-out)\n# TYPE treesync_outbox_ring_hits_total counter\ntreesync_outbox_ring_hits_total{node=%q} %d\n", nodeID, ringHits)
	fmt.Fprintf(w, "# HELP treesync_outbox_ring_misses_total Cumulative hot outbox ring cache misses (DB fallback)\n# TYPE treesync_outbox_ring_misses_total counter\ntreesync_outbox_ring_misses_total{node=%q} %d\n", nodeID, ringMisses)
	fmt.Fprintf(w, "# HELP treesync_ws_dedup_skipped_total Cumulative HTTP push/pull events deduplicated via active Reverse WS ACKs\n# TYPE treesync_ws_dedup_skipped_total counter\ntreesync_ws_dedup_skipped_total{node=%q} %d\n", nodeID, a.WSDedupSkippedTotal())
	fmt.Fprintf(w, "# HELP treesync_apply_shards_in_use Concurrent DB apply shards currently executing\n# TYPE treesync_apply_shards_in_use gauge\ntreesync_apply_shards_in_use{node=%q} %d\n", nodeID, a.Engine.ApplyShardsInUse())
	fmt.Fprintf(w, "# HELP treesync_circuit_breaker_open_peers Number of peers currently in OPEN/offline circuit breaker state\n# TYPE treesync_circuit_breaker_open_peers gauge\ntreesync_circuit_breaker_open_peers{node=%q} %d\n", nodeID, openPeers)
	if poolDB, ok := a.Engine.DB().(storage.DBPoolStatsAdapter); ok {
		st := poolDB.DBStats()
		fmt.Fprintf(w, "# HELP treesync_db_pool_open_conns Total open DB connections in primary pool\n# TYPE treesync_db_pool_open_conns gauge\ntreesync_db_pool_open_conns{node=%q} %d\n", nodeID, st.OpenConnections)
		fmt.Fprintf(w, "# HELP treesync_db_pool_in_use_conns Active in-use DB connections in primary pool\n# TYPE treesync_db_pool_in_use_conns gauge\ntreesync_db_pool_in_use_conns{node=%q} %d\n", nodeID, st.InUse)
		fmt.Fprintf(w, "# HELP treesync_db_pool_wait_total Cumulative waits for a free DB connection in primary pool\n# TYPE treesync_db_pool_wait_total counter\ntreesync_db_pool_wait_total{node=%q} %d\n", nodeID, st.WaitCount)
	}
}

func (a *NodeAgent) handlePull(w http.ResponseWriter, r *http.Request) {
	if !a.verifyInbound(w, r, nil) {
		return
	}
	forNode := r.URL.Query().Get("for_node")
	if forNode == "" {
		http.Error(w, "for_node is required", http.StatusBadRequest)
		return
	}
	if !a.authorizeInbound(w, r, forNode, false) {
		return
	}
	afterSeq, _ := strconv.ParseInt(r.URL.Query().Get("after_seq"), 10, 64)
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	reqMaxBytes, _ := strconv.ParseInt(r.URL.Query().Get("max_bytes"), 10, 64)
	effectiveMaxBytes := a.maxBodyBytes()
	if reqMaxBytes > 0 && reqMaxBytes < effectiveMaxBytes {
		effectiveMaxBytes = reqMaxBytes
	}

	resp, err := a.Engine.PullForPeer(r.Context(), forNode, afterSeq, limit)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if forNode != "" {
		if resp.CursorReset {
			// Clear any poisoned peer_pull_ack watermark & WS ACK cache when a peer sends a stale cursor > max_outbox_seq.
			a.Engine.ResetPeerPullAck(r.Context(), forNode, 0)
			a.clearWSAckedSeqs(forNode, 0)
		} else {
			if afterSeq > 0 && resp.MaxOutboxSeq > 0 && afterSeq <= resp.MaxOutboxSeq {
				a.Engine.RecordPeerPullAck(r.Context(), forNode, afterSeq)
			}
			if len(resp.Events) > 0 {
				// Omit events already confirmed applied by forNode over its CURRENT active Reverse WS Tunnel
				// while preserving LastSeqID so the peer's pull cursor advances without 2x duplicate payloads!
				resp.Events = a.filterWSAckedEvents(forNode, resp.Events, afterSeq)
			}
		}
	}
	resp.UnreachablePeers = a.cb.OpenPeers()

	packed, ovErr, packErr := transport.PackPullResponseByBytes(resp, effectiveMaxBytes)
	if packErr != nil {
		http.Error(w, packErr.Error(), http.StatusInternalServerError)
		return
	}
	if ovErr != nil {
		ovCopy := *ovErr
		ovCopy.NodeID = a.Engine.NodeID()
		ovCopy.PeerID = forNode
		ovCopy.Direction = "pull"
		a.recordBlockedOversized("pull_serve", forNode, ovCopy)
		w.Header().Set("X-TreeSync-Error", "OVERSIZED_EVENT")
		w.Header().Set("X-TreeSync-Max-Body-Bytes", strconv.FormatInt(effectiveMaxBytes, 10))
		writeJSON(w, http.StatusRequestEntityTooLarge, ovCopy)
		return
	}
	a.clearBlockedOversized("pull_serve", forNode)
	if forNode != "" && !packed.CursorReset && !packed.HasMore && len(packed.Events) == 0 && a.Tunnel != nil {
		// Peer pull cursor has caught up to tail: safe to resume real-time WS micro-batch push.
		a.Tunnel.ResumePushIfCaughtUp(forNode, packed.LastSeqID)
	}
	writeJSONForReq(w, r, http.StatusOK, packed)
}

func (a *NodeAgent) handlePush(w http.ResponseWriter, r *http.Request) {
	body, ok := a.readVerifiedBody(w, r)
	if !ok {
		return
	}
	var req model.PushRequest
	if err := model.DecodeJSONPreserveNumbers(body, &req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if !a.authorizeInbound(w, r, "", false) {
		return
	}
	caller := r.Header.Get(transport.HeaderNodeID)
	if req.FromNodeID != caller {
		topo := a.Engine.Config().Topology
		if !topo.IsAncestor(caller, req.FromNodeID) ||
			(caller != a.Engine.NodeID() && !topo.IsAncestor(caller, a.Engine.NodeID())) ||
			len(req.Events) == 0 || slices.ContainsFunc(req.Events, func(e model.SyncEvent) bool {
			// A delegated repair can also seed relay back on its original node.
			return (e.OriginNodeID != req.FromNodeID && e.OriginNodeID != a.Engine.NodeID()) ||
				(e.Op != model.OpRepairUpsert && e.Op != model.OpRevokeDelete)
		}) {
			http.Error(w, "caller cannot forward events for this origin", http.StatusForbidden)
			return
		}
	}
	resp, err := a.Engine.ApplyBatch(r.Context(), req.FromNodeID, req.Events)
	if err != nil {
		var staleErr *model.ConfigStaleError
		if errors.As(err, &staleErr) {
			w.Header().Set("X-TreeSync-Error", "CONFIG_STALE")
			w.Header().Set("X-TreeSync-Local-Config-Version", strconv.FormatInt(staleErr.LocalVersion, 10))
			w.Header().Set("X-TreeSync-Required-Config-Version", strconv.FormatInt(staleErr.RequiredVersion, 10))
			http.Error(w, staleErr.Error(), http.StatusConflict)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	count := len(req.Events)
	resp.ReceivedEvents = &count
	writeJSON(w, http.StatusOK, resp)
}

func (a *NodeAgent) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	if !a.verifyInbound(w, r, nil) {
		return
	}
	table := r.URL.Query().Get("table")
	forNode := r.URL.Query().Get("for_node")
	if forNode == "" {
		http.Error(w, "for_node is required", http.StatusBadRequest)
		return
	}
	if !a.authorizeInbound(w, r, forNode, false) {
		return
	}
	afterPK := r.URL.Query().Get("after_pk")
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))

	cfg := a.Engine.Config()
	rule, ok := a.Engine.GetRule(table)
	if !ok || cfg == nil {
		http.Error(w, "rule not found", http.StatusNotFound)
		return
	}
	var snapHLC hlc.Timestamp
	if rawHLC := strings.TrimSpace(r.URL.Query().Get("snapshot_hlc")); rawHLC != "" {
		if parsed, parseErr := hlc.Parse(rawHLC); parseErr == nil && !parsed.IsZero() {
			snapHLC = parsed
		}
	}
	if snapHLC.IsZero() {
		snapHLC = a.Engine.Clock().Now()
	}
	page, err := reconcile.FetchScopedSnapshotPageWithResolver(r.Context(), a.Engine.DB(), cfg.Topology, rule, forNode, afterPK, limit, a.Engine.MakeBatchOwnerResolver(rule))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	page.SnapshotHLC = snapHLC
	writeJSONForReq(w, r, http.StatusOK, page)
}

func (a *NodeAgent) handleAuditBuckets(w http.ResponseWriter, r *http.Request) {
	body, ok := a.readVerifiedBody(w, r)
	if !ok {
		return
	}
	var req transport.AuditBucketsRequest
	if err := model.DecodeJSONPreserveNumbers(body, &req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	cfg := a.Engine.Config()
	rule, ok := a.Engine.GetRule(req.TableName)
	if !ok || cfg == nil {
		http.Error(w, "rule not found", http.StatusNotFound)
		return
	}
	var filter map[int]bool
	if len(req.BucketIDs) > 0 {
		filter = make(map[int]bool, len(req.BucketIDs))
		for _, id := range req.BucketIDs {
			filter[id] = true
		}
	}
	hashVer := req.HashVersion
	if hashVer <= 0 {
		hashVer = reconcile.HashVersion1
	} else if hashVer > reconcile.HashVersion2 {
		hashVer = reconcile.HashVersion2
	}
	buckets, rows, err := reconcile.ComputeScopedBucketsForNodeVersioned(r.Context(), a.Engine.DB(), cfg.Topology, rule, a.Engine.NodeID(), req.ScopeNodeID, req.IncludeRowHashes, filter, a.Engine.MakeBatchOwnerResolver(rule), hashVer, req.ConsistentSnapshot)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	resp := transport.AuditBucketsResponse{
		NodeID:             a.Engine.NodeID(),
		HashVersion:        hashVer,
		ConsistentSnapshot: req.ConsistentSnapshot,
		Buckets:            buckets,
	}
	if req.IncludeRowHashes {
		resp.Rows = rows
	}
	writeJSONForReq(w, r, http.StatusOK, resp)
}

func (a *NodeAgent) handleRowMetaBatch(w http.ResponseWriter, r *http.Request) {
	body, ok := a.readVerifiedBody(w, r)
	if !ok {
		return
	}
	var req transport.RowMetaBatchRequest
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if _, exists := a.Engine.GetRule(req.TableName); !exists {
		http.Error(w, "rule not found", http.StatusNotFound)
		return
	}
	metas := make(map[string]*conflict.RowMeta, len(req.PKValues))
	if batchDB, ok := a.Engine.DB().(storage.BatchCapableAdapter); ok {
		var err error
		metas, err = batchDB.BatchGetRowMeta(r.Context(), req.TableName, req.PKValues)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	} else {
		for _, pk := range req.PKValues {
			m, err := a.Engine.DB().GetRowMeta(r.Context(), req.TableName, pk)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			if m != nil {
				metas[pk] = m
			}
		}
	}
	writeJSONForReq(w, r, http.StatusOK, transport.RowMetaBatchResponse{
		NodeID: a.Engine.NodeID(),
		Metas:  metas,
	})
}

func (a *NodeAgent) handleListNodeGaps(w http.ResponseWriter, r *http.Request) {
	if !a.verifyInbound(w, r, nil) {
		return
	}
	gaps, err := a.Engine.HistoryGaps(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSONForReq(w, r, http.StatusOK, transport.NodeGapsResponse{
		NodeID: a.Engine.NodeID(),
		Gaps:   gaps,
	})
}

func (a *NodeAgent) handleResolveNodeGap(w http.ResponseWriter, r *http.Request) {
	body, ok := a.readVerifiedBody(w, r)
	if !ok {
		return
	}
	var req struct {
		GapID            string `json:"gap_id"`
		Note             string `json:"note,omitempty"`
		HistoryComplete  *bool  `json:"history_complete,omitempty"`
		ExpectedRevision *int64 `json:"expected_revision,omitempty"`
	}
	if err := json.Unmarshal(body, &req); err != nil || strings.TrimSpace(req.GapID) == "" {
		http.Error(w, "gap_id is required", http.StatusBadRequest)
		return
	}
	okResolved, err := a.Engine.ResolveHistoryGapWithNote(r.Context(), req.GapID, req.Note, req.HistoryComplete, req.ExpectedRevision)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"resolved": okResolved, "gap_id": req.GapID})
}

func (a *NodeAgent) handleApplyConfig(w http.ResponseWriter, r *http.Request) {
	body, ok := a.readVerifiedBody(w, r)
	if !ok {
		return
	}
	if !a.authorizeInbound(w, r, "", true) {
		return
	}
	var cfg model.ClusterConfig
	if err := json.Unmarshal(body, &cfg); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	prevDigest, prevActAt := a.Engine.ConfigActivationMeta()
	prevVer := int64(0)
	if cur := a.Engine.Config(); cur != nil {
		prevVer = cur.Version
	}
	if err := a.Engine.HotReloadConfig(r.Context(), &cfg); err != nil {
		var conflictErr *model.ConfigConflictError
		if errors.As(err, &conflictErr) {
			w.Header().Set("X-TreeSync-Error", "CONFIG_CONFLICT")
			http.Error(w, conflictErr.Error(), http.StatusConflict)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	dig, actAt := a.Engine.ConfigActivationMeta()
	var actPtr *time.Time
	if !actAt.IsZero() {
		ts := actAt
		actPtr = &ts
	}
	idempotent := prevVer == cfg.Version && prevDigest != "" && prevDigest == dig && prevActAt.Equal(actAt)
	writeJSON(w, http.StatusOK, model.ApplyConfigReceipt{
		Status:           "reloaded",
		Version:          cfg.Version,
		PersistedVersion: a.Engine.PersistedConfigVersion(),
		ConfigDigest:     dig,
		ActivatedAt:      actPtr,
		Idempotent:       idempotent,
	})
}

func (a *NodeAgent) handleHealth(w http.ResponseWriter, r *http.Request) {
	if !a.verifyInbound(w, r, nil) {
		return
	}
	stats := a.Engine.RuntimeStats(r.Context())
	stats.UnreachablePeers = a.cb.OpenPeers()
	stats.LeaderActive = a.IsLeader()
	writeJSON(w, http.StatusOK, stats)
}

// handleReadyz serves K8s/Nginx/HAProxy readiness probes for Active-Standby HA traffic routing:
// returns HTTP 200 strictly when this agent is online, not shutting down, DB-reachable, AND holds active leadership.
func (a *NodeAgent) handleReadyz(w http.ResponseWriter, r *http.Request) {
	online := a.online.Load() && !a.shuttingDown.Load()
	leader := a.IsLeader()
	dbErr := a.checkDBAlive(r.Context())
	dbOK := dbErr == nil
	ready := online && leader && dbOK
	code := http.StatusOK
	if !ready {
		code = http.StatusServiceUnavailable
	}
	resp := map[string]any{
		"ready":   ready,
		"online":  online,
		"leader":  leader,
		"db_ok":   dbOK,
		"node_id": a.Engine.NodeID(),
	}
	if dbErr != nil {
		resp["db_error"] = dbErr.Error()
	}
	writeJSON(w, code, resp)
}

func (a *NodeAgent) handleSnapshotApply(w http.ResponseWriter, r *http.Request) {
	body, ok := a.readVerifiedBody(w, r)
	if !ok {
		return
	}
	var req transport.ApplySnapshotPageRequest
	if err := model.DecodeJSONPreserveNumbers(body, &req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.OriginNodeID == "" {
		http.Error(w, "origin_node_id is required", http.StatusBadRequest)
		return
	}
	if !a.authorizeInbound(w, r, req.OriginNodeID, true) {
		return
	}
	n, err := a.Engine.ApplySnapshotPage(r.Context(), req.Page, req.OriginNodeID, req.OriginLevel)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"applied_rows": n})
}

func (a *NodeAgent) handleSnapshotBootstrap(w http.ResponseWriter, r *http.Request) {
	body, ok := a.readVerifiedBody(w, r)
	if !ok {
		return
	}
	var req struct {
		TableName    string `json:"table_name"`
		SourceNodeID string `json:"source_node_id"`
	}
	if err := model.DecodeJSONPreserveNumbers(body, &req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	cfg := a.Engine.Config()
	src, ok := cfg.Topology.Get(req.SourceNodeID)
	if !ok {
		http.Error(w, "source node not found", http.StatusNotFound)
		return
	}
	n, err := a.BootstrapTableSnapshot(r.Context(), req.TableName, src)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"applied_rows": n})
}

func parseIncludePayloadParam(raw string) bool {
	v := strings.TrimSpace(raw)
	if v == "0" || strings.EqualFold(v, "false") {
		return false
	}
	return true
}

func (a *NodeAgent) handleRemoteListConflicts(w http.ResponseWriter, r *http.Request) {
	if !a.verifyInbound(w, r, nil) {
		return
	}
	qp := r.URL.Query()
	limit, _ := strconv.Atoi(qp.Get("limit"))
	if limit <= 0 {
		limit = 100
	}
	offset, _ := strconv.Atoi(qp.Get("offset"))
	page, err := storage.QueryConflictsPaged(r.Context(), a.Engine.DB(), storage.ConflictQuery{
		Status: qp.Get("status"),
		Search: qp.Get("q"),
		Limit:  limit,
		Offset: offset,
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSONForReq(w, r, http.StatusOK, page)
}

func (a *NodeAgent) handleRemoteResolveConflict(w http.ResponseWriter, r *http.Request) {
	body, ok := a.readVerifiedBody(w, r)
	if !ok {
		return
	}
	var req struct {
		ConflictID string         `json:"conflict_id"`
		Choice     string         `json:"choice"`
		CustomData map[string]any `json:"custom_data,omitempty"`
	}
	if err := model.DecodeJSONPreserveNumbers(body, &req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	model.NormalizeJSONMap(req.CustomData)
	evt, err := a.Engine.ResolveManualConflict(r.Context(), req.ConflictID, req.Choice, req.CustomData)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "resolved", "event": evt})
}

func (a *NodeAgent) handleRemoteListDLQ(w http.ResponseWriter, r *http.Request) {
	if !a.verifyInbound(w, r, nil) {
		return
	}
	qp := r.URL.Query()
	limit, _ := strconv.Atoi(qp.Get("limit"))
	if limit <= 0 {
		limit = 100
	}
	offset, _ := strconv.Atoi(qp.Get("offset"))
	page, err := storage.QueryDLQPaged(r.Context(), a.Engine.DB(), storage.DLQQuery{
		Status:         qp.Get("status"),
		Search:         qp.Get("q"),
		Limit:          limit,
		Offset:         offset,
		IncludePayload: parseIncludePayloadParam(qp.Get("include_payload")),
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSONForReq(w, r, http.StatusOK, page)
}

func (a *NodeAgent) handleRemoteGetDLQDetail(w http.ResponseWriter, r *http.Request) {
	if !a.verifyInbound(w, r, nil) {
		return
	}
	dlqID := strings.TrimSpace(r.URL.Query().Get("dlq_id"))
	if dlqID == "" {
		http.Error(w, "missing dlq_id", http.StatusBadRequest)
		return
	}
	rec, err := a.Engine.DB().GetDLQ(r.Context(), dlqID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if rec == nil {
		http.Error(w, "dlq record not found", http.StatusNotFound)
		return
	}
	writeJSONForReq(w, r, http.StatusOK, map[string]any{"item": rec})
}

func (a *NodeAgent) handleRemoteRetryDLQ(w http.ResponseWriter, r *http.Request) {
	body, ok := a.readVerifiedBody(w, r)
	if !ok {
		return
	}
	var req struct {
		DLQID string `json:"dlq_id"`
	}
	if err := model.DecodeJSONPreserveNumbers(body, &req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := a.Engine.RetryDLQ(r.Context(), req.DLQID); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "retried"})
}

func (a *NodeAgent) handleRemoteDismissDLQ(w http.ResponseWriter, r *http.Request) {
	body, ok := a.readVerifiedBody(w, r)
	if !ok {
		return
	}
	var req struct {
		DLQID string `json:"dlq_id"`
	}
	if err := model.DecodeJSONPreserveNumbers(body, &req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := a.Engine.DismissDLQ(r.Context(), req.DLQID); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "dismissed"})
}

func (a *NodeAgent) handleRemoteListEvents(w http.ResponseWriter, r *http.Request) {
	if !a.verifyInbound(w, r, nil) {
		return
	}
	qp := r.URL.Query()
	limit, _ := strconv.Atoi(qp.Get("limit"))
	if limit <= 0 {
		limit = 80
	}
	offset, _ := strconv.Atoi(qp.Get("offset"))
	page, err := storage.QueryEventsPaged(r.Context(), a.Engine.DB(), storage.EventQuery{
		Op:             qp.Get("op"),
		Search:         qp.Get("q"),
		Limit:          limit,
		Offset:         offset,
		IncludePayload: parseIncludePayloadParam(qp.Get("include_payload")),
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSONForReq(w, r, http.StatusOK, page)
}

func (a *NodeAgent) handleRemoteGetEventDetail(w http.ResponseWriter, r *http.Request) {
	if !a.verifyInbound(w, r, nil) {
		return
	}
	eventID := strings.TrimSpace(r.URL.Query().Get("event_id"))
	if eventID == "" {
		http.Error(w, "missing event_id", http.StatusBadRequest)
		return
	}
	evt, err := storage.GetEventByID(r.Context(), a.Engine.DB(), eventID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if evt == nil {
		http.Error(w, "event not found", http.StatusNotFound)
		return
	}
	writeJSONForReq(w, r, http.StatusOK, map[string]any{"event": evt})
}

func (a *NodeAgent) handleRemoteTriggerSync(w http.ResponseWriter, r *http.Request) {
	if !a.verifyInbound(w, r, nil) {
		return
	}
	if a.Engine.HasPendingCaptureTables() {
		_, _ = a.Engine.HealPendingCaptureTables(r.Context())
	}
	if err := a.SyncOnce(r.Context()); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "synced"})
}

func (a *NodeAgent) handleRemoteTableRows(w http.ResponseWriter, r *http.Request) {
	var body []byte
	switch r.Method {
	case http.MethodGet:
		if !a.verifyInbound(w, r, nil) {
			return
		}
	case http.MethodPost:
		var ok bool
		body, ok = a.readVerifiedBody(w, r)
		if !ok {
			return
		}
		ctx, leader := a.LeaderWriteContext(r.Context())
		if !leader {
			http.Error(w, "node is warm standby (not active leader)", http.StatusServiceUnavailable)
			return
		}
		r = r.WithContext(ctx)
	case http.MethodDelete:
		if !a.verifyInbound(w, r, nil) {
			return
		}
		ctx, leader := a.LeaderWriteContext(r.Context())
		if !leader {
			http.Error(w, "node is warm standby (not active leader)", http.StatusServiceUnavailable)
			return
		}
		r = r.WithContext(ctx)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	table := r.URL.Query().Get("table")
	if table == "" {
		http.Error(w, "missing table", http.StatusBadRequest)
		return
	}
	// Restrict remote workbench table access exclusively to tables explicitly configured in sync rules
	rule, ok := a.Engine.GetRule(table)
	if !ok {
		http.Error(w, "table is not configured in sync rules", http.StatusForbidden)
		return
	}
	if !a.authorizeInbound(w, r, "", true) {
		return
	}
	pkCol := rule.PrimaryKey

	switch r.Method {
	case http.MethodGet:
		qParams := r.URL.Query()
		limit, _ := strconv.Atoi(qParams.Get("limit"))
		maxCellLen, _ := strconv.Atoi(qParams.Get("max_cell_len"))
		if maxCellLen < 0 {
			maxCellLen = 0
		}
		cols, _ := a.Engine.DB().GetTableColumns(r.Context(), table)
		page, err := storage.QueryTablePage(r.Context(), a.Engine.DB(), storage.TablePageQuery{
			TableName:  table,
			PKCol:      pkCol,
			AfterPK:    qParams.Get("after_pk"),
			Limit:      limit,
			PKExact:    qParams.Get("pk"),
			Search:     qParams.Get("q"),
			Columns:    cols,
			MaxCellLen: maxCellLen,
		})
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		var rowOwners map[string]string
		ownerMode := string(rule.EffectiveOwnerMode())
		if rule.ScopeType == rules.ScopeSubtreeRouted && len(page.Rows) > 0 {
			pkVals := make([]string, len(page.Rows))
			for i, row := range page.Rows {
				pkVals[i] = reconcile.ExtractPKValue(row, pkCol)
			}
			rowOwners = a.Engine.GetRowOwners(r.Context(), table, page.Rows, pkVals)
		}
		writeJSONForReq(w, r, http.StatusOK, transport.RemoteTableRowsResponse{
			NodeID:        a.Engine.NodeID(),
			Table:         table,
			PKCol:         pkCol,
			Columns:       cols,
			Rows:          page.Rows,
			OwnerMode:     ownerMode,
			RowOwners:     rowOwners,
			HasMore:       page.HasMore,
			NextAfterPK:   page.NextAfterPK,
			Limit:         page.Limit,
			TruncatedCols: page.TruncatedCols,
			TotalApprox:   page.TotalApprox,
		})
	case http.MethodPost:
		var row map[string]any
		if err := model.DecodeJSONPreserveNumbers(body, &row); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		model.NormalizeJSONMap(row)
		if err := a.Engine.DB().DirectUpsertRow(r.Context(), table, pkCol, row); err != nil {
			status := http.StatusBadRequest
			if errors.Is(err, storage.ErrLeaseFenced) {
				status = http.StatusServiceUnavailable
			}
			http.Error(w, err.Error(), status)
			return
		}
		_, _ = a.Engine.CaptureLocalChanges(r.Context(), 50)
		writeJSON(w, http.StatusOK, map[string]string{"status": "saved"})
	case http.MethodDelete:
		pk := r.URL.Query().Get("pk")
		if pk == "" {
			http.Error(w, "missing pk", http.StatusBadRequest)
			return
		}
		if err := a.Engine.DB().DirectDeleteRow(r.Context(), table, pkCol, pk); err != nil {
			status := http.StatusBadRequest
			if errors.Is(err, storage.ErrLeaseFenced) {
				status = http.StatusServiceUnavailable
			}
			http.Error(w, err.Error(), status)
			return
		}
		_, _ = a.Engine.CaptureLocalChanges(r.Context(), 50)
		writeJSON(w, http.StatusOK, map[string]string{"status": "deleted"})
	}
}

func (a *NodeAgent) handleRemoteAssignOwner(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	body, ok := a.readVerifiedBody(w, r)
	if !ok {
		return
	}
	var req transport.AssignOwnerRequest
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	evt, err := a.Engine.AssignRowOwner(r.Context(), req.TableName, req.PKValue, req.OwnerNodeID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, http.StatusOK, transport.AssignOwnerResponse{
		Status:      "assigned",
		NodeID:      a.Engine.NodeID(),
		TableName:   evt.TableName,
		PKValue:     evt.PKValue,
		OwnerNodeID: evt.OwnerNodeID,
		EventID:     evt.EventID,
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// writeJSONForReq transparently GZIP-compresses large Data Plane JSON responses (> 1KB)
// whenever the peer client sends `Accept-Encoding: gzip`, cutting WAN pull/snapshot/audit bandwidth by 5x–10x.
func writeJSONForReq(w http.ResponseWriter, r *http.Request, status int, v any) {
	raw, err := json.Marshal(v)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if len(raw) > 1024 && r != nil && strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
		if gz, gzErr := transport.GzipCompress(raw); gzErr == nil {
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("Vary", "Accept-Encoding")
			w.WriteHeader(status)
			_, _ = w.Write(gz)
			return
		}
	}
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}
