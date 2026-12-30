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
	"net/url"
	"os"
	"runtime/debug"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/cdc"
	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/engine"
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
	leaderMu         sync.Mutex
	haTransitionMu   sync.Mutex // Serializes HA promotion/demotion OnHALeaderChange callbacks
	leaderCtx        context.Context
	leaderCancel     context.CancelFunc
	haLeaderTracked     bool
	haLeaderActive      bool
	haPromotingTerm     int64         // Fencing term currently undergoing async OnHALeaderChange(true) (guarded by leaderMu)
	haElecting          atomic.Bool   // True while ha-lease-loop is attempting standby->leader acquisition
	haPromotedTerm      atomic.Int64  // Fencing term for which OnHALeaderChange(true) has completed
	haPromoteFailedTerm atomic.Int64  // Fencing term whose promotion failed (fail-closed until retry or new term)
	haPromotePending    atomic.Bool   // True while OnHALeaderChange + tunnel reconciliation is running after promotion
	haPromoteGen        atomic.Uint64 // Monotonic generation cancelling stale async promotion callbacks on demotion

	lastPrunedCfgVer atomic.Int64

	// Background and explicit sync share one capacity limit and one active turn per peer.
	peerSyncMu      sync.Mutex
	activePeerSyncs map[string]struct{}
	peerSyncWake    chan struct{}
	nextPeerSync    int // owned by the background tick loop

	// Graph-mode per-edge scheduling timestamps, cron spec tracking, retry backoff & last run diagnostics.
	edgeSchedMu     sync.Mutex
	edgeLastRun     map[string]time.Time
	edgeCronAnchor  map[string]time.Time
	edgeCronExpr    map[string]string
	edgeRetryAfter  map[string]time.Time
	edgeRetryStreak map[string]int
	edgeMetaSig     map[string]string
	edgeLastErr     map[string]string
	nextEdgeSync    int

	// Per-target lock for whole-DB bootstrap/repair so concurrent clicks never race DDL/snapshots on the same node
	wholeDBMu             sync.Mutex
	wholeDBActive         map[string]bool
	repairJobs            [32]sync.Mutex
	snapshots             onlineSnapshots
	auditStreams          atomic.Int32
	auditJobs             atomic.Int32
	auditBucketsInFlight  atomic.Int32
	interactiveTempMu     sync.Mutex
	interactiveTempDir    string
	interactiveTempRoot   string
	interactiveTempLock   *os.File
	sidecarSample         atomic.Pointer[SidecarStatus]
	sidecarSampling       atomic.Bool
	sidecarLoggedPressure atomic.Bool
	peerCapacityBlocked   sync.Map // peer ID -> most recent observed capacity response

	// 1-second cached DB ping for /readyz probes (singleflight deduplicated to protect HA leaseDB pool)
	dbPingMu       sync.Mutex
	dbPingAt       time.Time
	dbPingErr      error
	dbPingInFlight chan struct{}
	binlogProbeMu       sync.Mutex
	binlogProbe         binlogProbeResult
	binlogProbeInFlight chan struct{}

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
	oversizedMu               sync.RWMutex
	blockedOversized          map[string]transport.OversizedEventError
	adminRequestStore         storage.AdminRequestStore
	adminWriteMaxSkewOverride atomic.Int64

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
		Engine:            eng,
		Client:            transport.NewPeerClient(eng.NodeID(), secret, enforceFirewall),
		secret:            secret,
		interval:          syncInterval,
		tuning:            tuning,
		stopCh:            make(chan struct{}),
		activePeerSyncs:   make(map[string]struct{}),
		edgeLastRun:       make(map[string]time.Time),
		edgeCronAnchor:    make(map[string]time.Time),
		edgeCronExpr:      make(map[string]string),
		edgeMetaSig:       make(map[string]string),
		edgeLastErr:       make(map[string]string),
		wholeDBActive:     make(map[string]bool),
		reportedUnreach:   make(map[string][]string),
		wsAckByPeer:       make(map[string]*peerWSAckState),
		blockedOversized:  make(map[string]transport.OversizedEventError),
		adminRequestStore: storage.NewAdminRequestStore(eng.DB()),
		snapshots:         onlineSnapshots{active: make(map[string]*onlineSnapshot), slots: make(chan struct{}, maxOnlineSnapshots)},
		cb: NewPeerCircuitBreaker(
			tuning.FailoverThreshold,
			time.Duration(tuning.CircuitBaseBackoffMS)*time.Millisecond,
			time.Duration(tuning.CircuitMaxBackoffMS)*time.Millisecond,
		),
	}
	agent.online.Store(true)
	agent.Client.SetGraphProvider(func() *topology.GraphTopology {
		if cfg := eng.Config(); cfg != nil && cfg.IsGraphMode() {
			return cfg.Graph
		}
		return nil
	})
	agent.Tunnel = transport.NewTunnelHub(eng.NodeID(), secret, func(ctx context.Context, fromNodeID string, events []model.SyncEvent) (*model.PushResponse, error) {
		if !agent.online.Load() {
			return nil, fmt.Errorf("node %s is offline", eng.NodeID())
		}
		ctx, leader := agent.LeaderWriteContext(ctx)
		if !leader {
			return nil, fmt.Errorf("node %s is warm standby (not active leader)", eng.NodeID())
		}
		if _, err := agent.captureReadiness(ctx); err != nil {
			return nil, err
		}
		if cfg := eng.Config(); cfg != nil && cfg.IsGraphMode() && cfg.Graph != nil {
			if len(events) == 0 {
				return &model.PushResponse{NodeID: eng.NodeID()}, nil
			}
			edgeID := events[0].EdgeID
			if edgeID == "" {
				return nil, fmt.Errorf("missing edge_id on graph-mode WS frame from %s", fromNodeID)
			}
			for i := 1; i < len(events); i++ {
				if events[i].EdgeID != edgeID {
					return nil, fmt.Errorf("inconsistent edge_id in WS batch from %s (%q vs %q)", fromNodeID, edgeID, events[i].EdgeID)
				}
			}
			edge, ok := cfg.Graph.EdgeBetween(edgeID, fromNodeID, eng.NodeID())
			if !ok || edge == nil || !edge.Enabled {
				return nil, fmt.Errorf("graph WS edge %q between %s and %s is disabled or missing", edgeID, fromNodeID, eng.NodeID())
			}
			// Enforce unidirectional edge directionality (Target cannot push to Source unless Bidirectional).
			if !edge.Bidirectional && !(edge.SourceNodeID == fromNodeID && edge.TargetNodeID == eng.NodeID()) {
				return nil, fmt.Errorf("graph WS edge %q is unidirectional (%s -> %s) and rejects reverse push from %s", edgeID, edge.SourceNodeID, edge.TargetNodeID, fromNodeID)
			}
			return eng.ApplyBatchForEdge(ctx, fromNodeID, edgeID, events)
		}
		// Tree mode: reject any edge_id and enforce active online topology membership / lineage.
		for i := range events {
			if events[i].EdgeID != "" {
				return nil, fmt.Errorf("edge_id %q is not permitted in tree mode", events[i].EdgeID)
			}
		}
		if cfg := eng.Config(); cfg != nil && cfg.Topology != nil {
			me, hasMe := cfg.Topology.Get(eng.NodeID())
			peer, hasPeer := cfg.Topology.Get(fromNodeID)
			if !hasMe || me == nil || !me.Online || !hasPeer || peer == nil || !peer.Online {
				return nil, fmt.Errorf("tree WS peer %s is removed or offline", fromNodeID)
			}
			direct := peer.ParentID == me.ID || me.ParentID == peer.ID
			failoverAllowed := (me.AllowDirectFailover && cfg.Topology.IsAncestor(peer.ID, me.ID)) ||
				(peer.AllowDirectFailover && cfg.Topology.IsAncestor(me.ID, peer.ID))
			if !direct && !failoverAllowed {
				return nil, fmt.Errorf("tree WS peer %s is not an authorized neighbor of %s", fromNodeID, me.ID)
			}
		}
		return eng.ApplyBatch(ctx, fromNodeID, events)
	})
	agent.Tunnel.SetOnAckBatch(func(peerID string, connGen uint64, ackSeqs []int64) {
		agent.recordWSAckedSeqs(peerID, connGen, ackSeqs)
	})
	agent.Tunnel.SetOnDisconnect(func(peerID string, connGen uint64) {
		agent.clearWSAckedSeqs(peerID, connGen)
	})

	// Low-latency real-time push over active Reverse WS Tunnels (supports both Tree neighbors and Graph edges!)
	eng.SetOnOutboxHook(func(evt model.SyncEvent) {
		if !agent.online.Load() || agent.Tunnel.ActiveCount() == 0 {
			return
		}
		cfg := eng.Config()
		if cfg == nil {
			return
		}
		if cfg.IsGraphMode() && cfg.Graph != nil {
			for _, outView := range cfg.Graph.LogicalOutEdges(eng.NodeID()) {
				if outView.Edge == nil || !outView.Edge.Enabled ||
					outView.Edge.SyncMode != topology.EdgeSyncRealtimeWS ||
					outView.Edge.TransportMode == topology.TransportSSHBastion {
					continue
				}
				tKey := transport.EdgeTunnelKey(outView.Edge.ID)
				if !agent.Tunnel.IsConnected(tKey) {
					continue
				}
				if eng.OpenHistoryGaps() > 0 {
					gapCtx, gapCancel := context.WithTimeout(context.Background(), time.Second)
					blocked := eng.IsOutboxForcePrunedForPeer(gapCtx, outView.ToNodeID, outView.Edge.ID)
					gapCancel()
					if blocked {
						continue
					}
				}
				if projEvt, ok := eng.ProjectEventForEdge(cfg, outView.Edge.ID, outView.ToNodeID, evt); ok {
					agent.Tunnel.EnqueuePush(tKey, projEvt)
				}
			}
			return
		}
		if cfg.Topology == nil {
			return
		}
		for _, neighbor := range cfg.Topology.NeighborsOf(eng.NodeID()) {
			if !neighbor.Online || !agent.Tunnel.IsConnected(neighbor.ID) {
				continue
			}
			if eng.OpenHistoryGaps() > 0 {
				gapCtx, gapCancel := context.WithTimeout(context.Background(), time.Second)
				blocked := eng.IsOutboxForcePrunedForPeer(gapCtx, neighbor.ID, "")
				gapCancel()
				if blocked {
					continue
				}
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
	if _, already := verifiedBodyFromContext(r.Context()); already {
		return true
	}
	secrets, verifyID := a.authPolicy()
	if err := transport.VerifyRequestWithSecretsAndMaxSkew(r, secrets, body, a.maxSkewForRequest(r)); err != nil {
		if transport.IsRequestExpiredError(err) {
			w.Header().Set("X-TreeSync-Error", "REQUEST_EXPIRED")
		}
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
	if cfg == nil || (cfg.Topology == nil && !cfg.IsGraphMode()) {
		http.Error(w, "node topology unavailable", http.StatusServiceUnavailable)
		return false
	}
	if cfg.IsGraphMode() && cfg.Graph != nil {
		if requestedNode != "" && requestedNode != caller {
			http.Error(w, "caller does not match requested peer", http.StatusForbidden)
			return false
		}
		isCP := cfg.Graph.ControlPlaneNodeID != "" && caller == cfg.Graph.ControlPlaneNodeID
		_, known := cfg.Graph.GetNode(caller)
		if !known && !isCP {
			http.Error(w, "unknown caller in graph topology", http.StatusForbidden)
			return false
		}
		// SECURITY: Enforce privileged Control-Plane authorization BEFORE checking any ?edge_id= query parameter
		// so a peer cannot bypass requireAncestor by appending ?edge_id=e1 to management endpoints!
		// Fail closed when ControlPlaneNodeID is empty on remote privileged calls.
		if requireAncestor {
			if caller != a.Engine.NodeID() && !isCP {
				http.Error(w, "caller is not the authorized graph control plane", http.StatusForbidden)
				return false
			}
			return true
		}
		if edgeID := r.URL.Query().Get("edge_id"); edgeID != "" {
			if _, ok := cfg.Graph.EdgeBetween(edgeID, caller, a.Engine.NodeID()); !ok && !isCP {
				http.Error(w, "caller is not an endpoint of the requested edge", http.StatusForbidden)
				return false
			}
		}
		return true
	}
	if _, known := cfg.Topology.Get(caller); !known ||
		(requestedNode != "" && requestedNode != caller) ||
		(requireAncestor && caller != a.Engine.NodeID() && !cfg.Topology.IsAncestor(caller, a.Engine.NodeID())) ||
		(!requireAncestor && caller != a.Engine.NodeID() &&
			!cfg.Topology.IsAncestor(caller, a.Engine.NodeID()) &&
			!cfg.Topology.IsAncestor(a.Engine.NodeID(), caller)) {
		http.Error(w, "caller is outside the permitted topology scope", http.StatusForbidden)
		return false
	}
	return true
}

func (a *NodeAgent) authorizeGraphIncidentOrCP(w http.ResponseWriter, r *http.Request) bool {
	caller := r.Header.Get(transport.HeaderNodeID)
	cfg := a.Engine.Config()
	if cfg == nil || (cfg.Topology == nil && !cfg.IsGraphMode()) {
		http.Error(w, "node topology unavailable", http.StatusServiceUnavailable)
		return false
	}
	if cfg.IsGraphMode() && cfg.Graph != nil {
		isCP := cfg.Graph.ControlPlaneNodeID != "" && caller == cfg.Graph.ControlPlaneNodeID
		if caller == a.Engine.NodeID() || isCP {
			return true
		}
		for _, e := range cfg.Graph.IncidentEdges(a.Engine.NodeID()) {
			if e != nil && e.Enabled && ((e.SourceNodeID == caller && e.TargetNodeID == a.Engine.NodeID()) || (e.TargetNodeID == caller && e.SourceNodeID == a.Engine.NodeID())) {
				return true
			}
		}
		http.Error(w, "caller is not an incident peer or graph control plane", http.StatusForbidden)
		return false
	}
	if _, known := cfg.Topology.Get(caller); !known {
		http.Error(w, "caller is outside the permitted topology scope", http.StatusForbidden)
		return false
	}
	localID := a.Engine.NodeID()
	if caller != localID && !cfg.Topology.IsAncestor(caller, localID) && !cfg.Topology.IsAncestor(localID, caller) {
		http.Error(w, "caller is outside the permitted tree lineage", http.StatusForbidden)
		return false
	}
	return true
}

func (a *NodeAgent) authorizePrivilegedRequest(w http.ResponseWriter, r *http.Request) bool {
	switch r.URL.Path {
	case "/api/v1/sync/tunnel":
		peer := r.URL.Query().Get("peer_id")
		if r.URL.Query().Get("edge_id") != "" {
			cfg := a.Engine.Config()
			if cfg == nil || !cfg.IsGraphMode() || cfg.Graph == nil {
				http.Error(w, "edge_id tunnel is only valid in graph mode", http.StatusForbidden)
				return false
			}
			return a.authorizeInbound(w, r, peer, false)
		}
		return a.authorizeInbound(w, r, peer, true)
	case "/api/v1/sync/schema/apply", "/api/v1/sync/schema/discover", "/api/v1/sync/snapshot/bootstrap",
		"/api/v1/sync/snapshot/apply", transport.OnlineSnapshotApplyPath, "/api/v1/sync/config/apply", "/api/v1/sync/table/rows",
		"/api/v1/sync/gaps/resolve", "/api/v1/sync/conflicts/resolve", "/api/v1/sync/dlq/retry",
		"/api/v1/sync/dlq/dismiss", "/api/v1/sync/trigger", "/api/v1/sync/ownership/assign",
		"/api/v1/sync/probe-peer", "/api/v1/sync/edge/compare", "/api/v1/sync/edge/repair", "/api/v1/sync/edge/checkpoint",
		"/api/v1/sync/events", "/api/v1/sync/events/detail",
		"/api/v1/sync/conflicts", "/api/v1/sync/dlq", "/api/v1/sync/dlq/detail",
		"/api/v1/sync/gaps",
		transport.RepairProbePath, transport.RecoveryFencePath, transport.AuditRowsPath:
		return a.authorizeInbound(w, r, "", true)
	case "/api/v1/sync/schema", "/api/v1/sync/row-meta/batch":
		return a.authorizeGraphIncidentOrCP(w, r)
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
	a.peerSyncMu.Lock()
	a.wakePeerSyncWaiters()
	a.peerSyncMu.Unlock()
	a.maxBodyBytesOverride.Store(0)
	maxBytes := int64(t.MaxHTTPBodyMB) * 1024 * 1024
	a.Client.SetMaxBodyBytes(maxBytes)
	if a.Tunnel != nil {
		a.Tunnel.SetMaxMsgBytes(maxBytes)
	}
	if a.Engine != nil {
		a.Engine.SetApplyShards(t.ApplyShards)
		maxApplyConc := t.DBMaxOpenConns * 60 / 100
		if maxApplyConc < 4 {
			maxApplyConc = 4
		}
		a.Engine.SetMaxApplyConcurrency(maxApplyConc)
		var releaseOld *LeaseGuard
		var becameUnleased bool
		a.leaseMu.Lock()
		if t.EnableLeaderLease {
			ttl := time.Duration(t.LeaseTTLSec) * time.Second
			if a.lease == nil {
				a.lease = a.newLeaseGuardLocked("", ttl)
			} else if a.lease.TTL() != ttl {
				// Update TTL in place so active leadership & fencing term stay intact without a 503 flap!
				a.lease.SetTTL(ttl)
			}
		} else if a.lease != nil {
			releaseOld = a.lease
			a.lease = nil
			becameUnleased = true
		}
		a.leaseMu.Unlock()
		if releaseOld != nil {
			relCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = releaseOld.Release(relCtx)
			cancel()
		}
		if becameUnleased {
			a.haTransitionMu.Lock()
			a.haPromoteGen.Add(1)
			a.haElecting.Store(false)
			a.haPromotePending.Store(false)
			a.haPromotedTerm.Store(0)
			a.haPromoteFailedTerm.Store(0)
			a.leaderMu.Lock()
			a.haLeaderTracked = false
			a.haLeaderActive = false
			a.leaderMu.Unlock()
			a.Engine.OnHALeaderChange(context.Background(), true)
			a.haTransitionMu.Unlock()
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

func (a *NodeAgent) newLeaseGuardLocked(holderID string, ttl time.Duration) *LeaseGuard {
	guard := NewLeaseGuard(a.effectiveLeaseDBLocked(), a.Engine.NodeID(), holderID, ttl)
	guard.business = a.Engine.DB()
	guard.source = a.Engine.MySQLHASource()
	return guard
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
	guard := a.newLeaseGuardLocked(holderID, ttl)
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
// Lock-free so callers holding a.leaderMu (such as getLeaderContext) can invoke it without lock-ordering deadlocks.
func (a *NodeAgent) IsLeader() bool {
	if a.haElecting.Load() || a.haPromotePending.Load() {
		return false
	}
	g := a.LeaseGuard()
	if g == nil {
		return true
	}
	grant := g.activeGrant()
	if grant == nil || grant.term <= 0 {
		return false
	}
	if a.haPromoteFailedTerm.Load() == grant.term {
		return false
	}
	return true
}

// LeaderWriteContext pins the lease term to an operation before it can wait on I/O.
// Returns (ctx, false) while standby->leader election or promotion is in progress or failed
// for the current lease term so no data-plane write can race promotion or serve stale standby caches.
func (a *NodeAgent) LeaderWriteContext(ctx context.Context) (context.Context, bool) {
	if a.haElecting.Load() || a.haPromotePending.Load() {
		return ctx, false
	}
	g := a.LeaseGuard()
	if g != nil {
		grant := g.activeGrant()
		if grant == nil || grant.term <= 0 {
			return ctx, false
		}
		if a.haPromoteFailedTerm.Load() == grant.term {
			return ctx, false
		}
	}
	return a.leaderWriteContextRaw(ctx)
}

// leaderWriteContextRaw builds a fenced leader write context without checking haPromotePending,
// reserved exclusively for the HA promotion transition itself.
func (a *NodeAgent) leaderWriteContextRaw(ctx context.Context) (context.Context, bool) {
	g := a.LeaseGuard()
	if g == nil {
		return ctx, true
	}
	grant := g.activeGrant()
	if grant == nil || grant.term <= 0 {
		return ctx, false
	}
	ctx = storage.WithMySQLBinlogSource(ctx, grant.source)
	var nowMillis int64
	if g.nowFn != nil {
		nowMillis = g.nowFn().UnixMilli()
	}
	ctx = storage.WithLeaderFence(ctx, g.key, g.holderID, grant.term, nowMillis, grant.db)
	if err := a.Engine.EnsureLeaderClock(ctx, grant.term); err != nil || g.activeGrant() != grant || a.LeaseGuard() != g {
		return ctx, false
	}
	return ctx, true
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
		eff := a.maxBodyBytes()
		a.Client.SetMaxBodyBytes(eff)
		if a.Tunnel != nil {
			a.Tunnel.SetMaxMsgBytes(eff)
		}
		return
	}
	a.maxBodyBytesOverride.Store(n)
	a.Client.SetMaxBodyBytes(n)
	if a.Tunnel != nil {
		a.Tunnel.SetMaxMsgBytes(n)
	}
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
	a.reportedUnreachMu.Lock()
	for id := range a.reportedUnreach {
		if !active[id] {
			delete(a.reportedUnreach, id)
		}
	}
	a.reportedUnreachMu.Unlock()
	a.peerCapacityBlocked.Range(func(k, _ any) bool {
		if id, ok := k.(string); ok && !active[id] {
			a.peerCapacityBlocked.Delete(k)
		}
		return true
	})
	a.oversizedMu.Lock()
	for k, ov := range a.blockedOversized {
		_, keyPeer, hasSep := strings.Cut(k, ":")
		if (hasSep && keyPeer != "" && !active[keyPeer]) || (ov.PeerID != "" && !active[ov.PeerID]) {
			delete(a.blockedOversized, k)
		}
	}
	a.oversizedMu.Unlock()
	if curCfg := a.Engine.Config(); curCfg != nil && !curCfg.IsGraphMode() {
		a.ReconcileTreeTunnels(curCfg)
	}
	a.lastPrunedCfgVer.Store(cfgVer)
}

// ReconcileTreeTunnels closes Reverse WS tunnels for Tree-mode peers that were removed,
// paused, re-parented, or switched away from reverse_ws_tunnel, and prunes stale HTTP/bastion clients.
func (a *NodeAgent) ReconcileTreeTunnels(cfg *model.ClusterConfig) {
	if cfg == nil || cfg.IsGraphMode() || cfg.Topology == nil {
		return
	}
	localID := a.Engine.NodeID()
	me, ok := cfg.Topology.Get(localID)
	activeWS := make(map[string]bool)
	if ok && me != nil && me.Online {
		for _, n := range cfg.Topology.Nodes {
			if n == nil || n.ID == localID || !n.Online {
				continue
			}
			if n.ParentID == localID && n.TransportMode == topology.TransportReverseWSTunnel {
				activeWS[n.ID] = true
			} else if me.ParentID == n.ID && me.TransportMode == topology.TransportReverseWSTunnel {
				activeWS[n.ID] = true
			} else if n.AllowDirectFailover && n.TransportMode == topology.TransportReverseWSTunnel && cfg.Topology.IsAncestor(localID, n.ID) {
				activeWS[n.ID] = true
			} else if me.AllowDirectFailover && me.TransportMode == topology.TransportReverseWSTunnel && cfg.Topology.IsAncestor(n.ID, localID) {
				activeWS[n.ID] = true
			}
		}
	}
	if a.Tunnel != nil {
		a.Tunnel.SyncActiveKeys(activeWS)
	}
	if a.Client != nil {
		a.Client.PruneForConfig(cfg)
	}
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
		a.peerSyncMu.Lock()
		a.wakePeerSyncWaiters()
		a.peerSyncMu.Unlock()
		a.cancelOnlineSnapshots()
		a.Tunnel.Close()
		if g := a.LeaseGuard(); g != nil {
			// Demote local leader context and pause CDC capture BEFORE releasing DB lease
			// so a standby cannot take over while local capture is still active!
			a.resetLeaderContext(context.Background(), false)
			if g.IsLeader() {
				relCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				_ = g.Release(relCtx)
				cancel()
			}
		}
	}
}

func (a *NodeAgent) IsOnline() bool { return a.online.Load() && !a.shuttingDown.Load() }

func (a *NodeAgent) getLeaderContext(parent context.Context) context.Context {
	// Snapshot leaderCtx and release leaderMu BEFORE calling LeaderWriteContext -> EnsureLeaderClock
	// so a slow DB clock floor query can never block ha-lease-loop's resetLeaderContext heartbeat!
	a.leaderMu.Lock()
	if a.leaderCtx != nil {
		parent = a.leaderCtx
	}
	a.leaderMu.Unlock()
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
		promoteGen       uint64
		promotedTerm     int64
		leaderCtx        context.Context
	)
	lease := a.LeaseGuard()
	hasLease := lease != nil
	var failedClockTerm int64
	if hasLease && isLeader {
		clockCtx, cancel := context.WithTimeout(parent, 3*time.Second)
		_, ok := a.leaderWriteContextRaw(clockCtx)
		cancel()
		if ok {
			promotedTerm = lease.FencingTerm()
			if promotedTerm <= 0 {
				isLeader = false
			}
		} else {
			failedClockTerm = lease.FencingTerm()
			isLeader = false
		}
	}

	a.leaderMu.Lock()
	if !isLeader {
		a.haPromoteGen.Add(1)
		a.haPromotePending.Store(false)
		a.haPromotedTerm.Store(0)
		if failedClockTerm > 0 {
			a.haPromoteFailedTerm.Store(failedClockTerm)
		} else {
			a.haPromoteFailedTerm.Store(0)
		}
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
			a.haPromotingTerm = 0
		}
		a.leaderMu.Unlock()
		if lostLeadership {
			a.cancelOnlineSnapshots()
			if a.Tunnel != nil {
				a.Tunnel.Close()
			}
			if hasLease && a.Engine != nil {
				a.haTransitionMu.Lock()
				a.leaderMu.Lock()
				stillDemoted := !a.haLeaderActive
				a.leaderMu.Unlock()
				if stillDemoted {
					a.Engine.OnHALeaderChange(context.Background(), false)
				}
				a.haTransitionMu.Unlock()
			}
		}
		return
	}
	if a.leaderCtx == nil || a.leaderCtx.Err() != nil {
		a.leaderCtx, a.leaderCancel = context.WithCancel(parent)
	}
	leaderCtx = a.leaderCtx
	if hasLease && a.haPromotePending.Load() && a.haPromotingTerm == promotedTerm {
		// Async promotion for this exact fencing term is already in flight; do NOT bump haPromoteGen
		// or spawn a duplicate ha-promote goroutine (prevents >1s OnHALeaderChange infinite livelock!).
	} else if hasLease && (!a.haLeaderTracked || !a.haLeaderActive || a.haPromotedTerm.Load() != promotedTerm) {
		gainedLeadership = true
		a.haLeaderTracked = true
		a.haLeaderActive = true
		a.haPromotingTerm = promotedTerm
		promoteGen = a.haPromoteGen.Add(1)
		a.haPromotePending.Store(true)
	}
	a.leaderMu.Unlock()

	if gainedLeadership {
		runPromote := func() {
			defer func() {
				a.leaderMu.Lock()
				if a.haPromoteGen.Load() == promoteGen {
					a.haPromotingTerm = 0
					a.haPromotePending.Store(false)
				}
				a.leaderMu.Unlock()
			}()
			if a.Engine == nil {
				return
			}
			a.haTransitionMu.Lock()
			defer a.haTransitionMu.Unlock()
			if a.haPromoteGen.Load() != promoteGen {
				return
			}
			baseCtx := leaderCtx
			if baseCtx == nil {
				baseCtx = parent
			}
			pCtx, pCancel := context.WithTimeout(baseCtx, 10*time.Second)
			writeCtx, ok := a.leaderWriteContextRaw(pCtx)
			if ok && a.haPromoteGen.Load() == promoteGen {
				a.Engine.OnHALeaderChange(writeCtx, true)
				if a.haPromoteGen.Load() == promoteGen && a.LeaseGuard() == lease && lease.FencingTerm() == promotedTerm {
					a.haPromoteFailedTerm.Store(0)
					a.haPromotedTerm.Store(promotedTerm)
				}
			} else if a.haPromoteGen.Load() == promoteGen {
				// Promotion failed transiently (e.g. business DB blip): gate this term fail-closed and clear
				// haLeaderActive so the next 1s lease tick retries OnHALeaderChange instead of exposing unpromoted leadership!
				a.haPromoteFailedTerm.Store(promotedTerm)
				a.leaderMu.Lock()
				if a.haPromoteGen.Load() == promoteGen {
					a.haLeaderActive = false
				}
				a.leaderMu.Unlock()
			}
			pCancel()
			if a.haPromoteGen.Load() == promoteGen && a.haPromotedTerm.Load() == promotedTerm {
				if cfg := a.Engine.Config(); cfg != nil && cfg.IsGraphMode() {
					a.ReconcileGraphTunnels(cfg)
				}
			}
		}
		// When ha-lease-loop is active, run promotion asynchronously so a slow binlog connect/handshake
		// never stalls the lease renewal heartbeat and causes the new leader to lose its own short TTL lease!
		if a.bgStarted.Load() && a.tryEnterInFlight() {
			safeGo("ha-promote", func() {
				defer a.inFlight.Done()
				runPromote()
			})
		} else {
			runPromote()
		}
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
				if !force && !lastRenew.IsZero() && time.Since(lastRenew) < renewInterval && g.IsLeader() && a.haPromotedTerm.Load() == g.FencingTerm() {
					return
				}
				if !a.online.Load() {
					lastRenew = time.Time{}
					a.resetLeaderContext(loopCtx, false)
					return
				}
				wasLeader := g.IsLeader()
				if !wasLeader {
					// Fail closed BEFORE TryAcquireOrRenew commits the DB lease so IsLeader()/LeaderWriteContext()
					// never observe leadership until resetLeaderContext hands off to haPromotePending!
					a.haElecting.Store(true)
				}
				rCtx, rCancel := context.WithTimeout(loopCtx, 3*time.Second)
				isLeader, err := g.TryAcquireOrRenew(rCtx)
				rCancel()
				a.resetLeaderContext(loopCtx, isLeader)
				if !wasLeader {
					a.haElecting.Store(false)
				}
				if err == nil && isLeader && a.IsLeader() {
					// Advance lastRenew ONLY after renewal AND promotion actually succeed so transient DB blips
					// retry on the very next 1s tick instead of burning a full TTL/3 window!
					lastRenew = time.Now()
				} else if !isLeader {
					lastRenew = time.Time{}
				}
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
							if err := a.syncOnce(runCtx, true); err != nil && runCtx.Err() == nil && time.Since(lastErrLog) >= 15*time.Second {
								log.Printf("[TreeSync SyncLoop] node=%s cycle error: %v", a.Engine.NodeID(), err)
								lastErrLog = time.Now()
							}
						}
					}
				}
			})
		}

		if a.tryEnterInFlight() {
			safeGo("sidecar-monitor", func() {
				defer a.inFlight.Done()
				a.runSidecarMonitor(loopCtx)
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
							if a.Engine.NeedsLocalSchemaWatch() {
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
	hasGraphLagCap := false
	if clusterCfg := a.Engine.Config(); clusterCfg != nil && clusterCfg.IsGraphMode() && clusterCfg.Graph != nil {
		for _, e := range clusterCfg.Graph.IncidentEdges(a.Engine.NodeID()) {
			if e != nil && e.MaxLagRetentionHours > 0 {
				hasGraphLagCap = true
				break
			}
		}
	}
	if cfg.OutboxMaxRetention > 0 || hasGraphLagCap {
		checkStarted := time.Now()
		_, pressure, probeErr := a.probeSidecarCapacity(ctx, t)
		writePressure := a.Engine.SidecarWriteStatus().Active
		if pressure || probeErr != nil || writePressure {
			cfg.OutboxMaxRetention = 0
			// Explicitly disable ALL force-pruning (including Graph MaxLagRetentionHours) under capacity pressure/probe errors!
			cfg.AllowForceOutboxPrune = func() bool { return false }
		} else {
			cfg.AllowForceOutboxPrune = func() bool {
				if a.Engine.SidecarWriteStatus().Active {
					return false
				}
				sample := a.sidecarSample.Load()
				probeOK := sample == nil || sample.SampledAt.Before(checkStarted) ||
					(sample.CapacityProbeOK && !sample.CapacityPressure)
				return probeOK && a.capacityBlockedNeighbors() == 0
			}
		}
	}
	// Only hold snapshots.gcGate across Outbox pruning (so long applied/conflict/DLQ/tombstone GC
	// never blocks concurrent online snapshot openings!), releasing via defer so panics cannot deadlock gcGate.
	var (
		rep storage.SidecarPruneReport
		err error
	)
	var openSnapshots bool
	func() {
		a.snapshots.gcGate.Lock()
		defer a.snapshots.gcGate.Unlock()
		a.snapshots.mu.Lock()
		openSnapshots = len(a.snapshots.active) > 0
		a.snapshots.mu.Unlock()
		if openSnapshots {
			return
		}
		outboxCfg := engine.SidecarRetentionConfig{
			OutboxRetention:       cfg.OutboxRetention,
			OutboxMaxRetention:    cfg.OutboxMaxRetention,
			ChunkSize:             cfg.ChunkSize,
			AllowForceOutboxPrune: cfg.AllowForceOutboxPrune,
		}
		rep, err = a.Engine.PruneSidecarSafe(ctx, outboxCfg)
	}()
	if openSnapshots {
		cfg.OutboxRetention = 0
		cfg.OutboxMaxRetention = 0
		cfg.SkipOutbox = true
		rep, err = a.Engine.PruneSidecarSafe(ctx, cfg)
	} else if err == nil {
		otherCfg := cfg
		otherCfg.OutboxRetention = 0
		otherCfg.OutboxMaxRetention = 0
		otherCfg.SkipOutbox = true
		otherRep, otherErr := a.Engine.PruneSidecarSafe(ctx, otherCfg)
		rep.AppliedDeleted = otherRep.AppliedDeleted
		rep.ConflictsDeleted = otherRep.ConflictsDeleted
		rep.DLQDeleted = otherRep.DLQDeleted
		rep.TombstonesDeleted = otherRep.TombstonesDeleted
		if otherRep.OutboxBacklogRows > 0 || rep.OutboxBacklogRows == 0 {
			rep.OutboxBacklogRows = otherRep.OutboxBacklogRows
		}
		err = otherErr
	}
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
	}
	if a.adminRequestStore != nil {
		if pruneErr := a.adminRequestStore.PruneExpired(ctx); pruneErr != nil {
			err = errors.Join(err, fmt.Errorf("prune expired management receipts: %w", pruneErr))
		}
	}
	if pruneErr := a.pruneRepairReceipts(ctx); pruneErr != nil {
		err = errors.Join(err, fmt.Errorf("prune expired repair receipts: %w", pruneErr))
	}
	if tempErr := a.reclaimRepairTemp(ctx); tempErr != nil {
		err = errors.Join(err, fmt.Errorf("reclaim abandoned repair workspaces: %w", tempErr))
	}
	return rep, err
}

// RunHistoryGC executes one full safe bounded sidecar cleanup and returns (outboxDeleted, appliedDeleted, err)
// for backward compatibility with existing callers.
func (a *NodeAgent) RunHistoryGC(ctx context.Context) (int64, int64, error) {
	rep, err := a.RunSidecarGC(ctx)
	return rep.OutboxDeleted, rep.AppliedDeleted, err
}

// ReconcileGraphTunnels closes stale WS tunnels for edges that were deleted, disabled,
// structurally mutated, or switched away from realtime_ws mode, closes legacy Tree tunnels,
// syncs forced-offline circuit-breaker flags, and prunes stale per-edge state.
func (a *NodeAgent) ReconcileGraphTunnels(cfg *model.ClusterConfig) {
	if cfg == nil || !cfg.IsGraphMode() || cfg.Graph == nil {
		return
	}
	localID := a.Engine.NodeID()
	activeWSKeys := make(map[string]bool)
	activeEdgeIDs := make(map[string]bool)
	activeCBKeys := make(map[string]bool)
	var changedWSKeys []string

	a.edgeSchedMu.Lock()
	if a.edgeMetaSig == nil {
		a.edgeMetaSig = make(map[string]string)
	}
	if a.edgeCronExpr == nil {
		a.edgeCronExpr = make(map[string]string)
	}
	for _, e := range cfg.Graph.IncidentEdges(localID) {
		if e == nil {
			continue
		}
		activeEdgeIDs[e.ID] = true
		cbKey := storage.EdgeCheckpointKey(e.ID)
		activeCBKeys[cbKey] = true
		peerID, _ := topology.EdgePeerFor(e, localID)
		peerOnline := false
		peerEndpoint := ""
		if p, ok := cfg.Graph.GetNode(peerID); ok && p != nil {
			peerOnline = p.Online
			peerEndpoint = p.Endpoint
		}
		a.cb.MarkForcedOffline(cbKey, !e.Enabled || !peerOnline)
		if e.SyncMode == topology.EdgeSyncCronBatch && a.edgeCronExpr[e.ID] != e.CronExpr {
			a.edgeCronExpr[e.ID] = e.CronExpr
			delete(a.edgeCronAnchor, e.ID)
		}
		metaSig := fmt.Sprintf("%s|%s|%v|%s|%s|%s", e.SourceNodeID, e.TargetNodeID, e.Bidirectional, e.DialDirection, e.TransportMode, peerEndpoint)
		if prevSig, ok := a.edgeMetaSig[e.ID]; ok && prevSig != metaSig {
			changedWSKeys = append(changedWSKeys, transport.EdgeTunnelKey(e.ID))
		}
		a.edgeMetaSig[e.ID] = metaSig
		if e.Enabled && peerOnline && e.SyncMode == topology.EdgeSyncRealtimeWS && e.TransportMode != topology.TransportSSHBastion {
			activeWSKeys[transport.EdgeTunnelKey(e.ID)] = true
		}
	}
	for eid := range a.edgeLastRun {
		if !activeEdgeIDs[eid] {
			delete(a.edgeLastRun, eid)
		}
	}
	for eid := range a.edgeCronAnchor {
		if !activeEdgeIDs[eid] {
			delete(a.edgeCronAnchor, eid)
		}
	}
	for eid := range a.edgeCronExpr {
		if !activeEdgeIDs[eid] {
			delete(a.edgeCronExpr, eid)
		}
	}
	for eid := range a.edgeMetaSig {
		if !activeEdgeIDs[eid] {
			delete(a.edgeMetaSig, eid)
		}
	}
	for eid := range a.edgeLastErr {
		if !activeEdgeIDs[eid] {
			delete(a.edgeLastErr, eid)
		}
	}
	for eid := range a.edgeRetryAfter {
		if !activeEdgeIDs[eid] {
			delete(a.edgeRetryAfter, eid)
		}
	}
	for eid := range a.edgeRetryStreak {
		if !activeEdgeIDs[eid] {
			delete(a.edgeRetryStreak, eid)
		}
	}
	a.edgeSchedMu.Unlock()

	if a.Tunnel != nil {
		// Closes stale edge tunnels AND any legacy Tree-mode tunnels (including nodes removed during Tree->Graph).
		a.Tunnel.SyncActiveKeys(activeWSKeys)
		for _, k := range changedWSKeys {
			a.Tunnel.ClosePeer(k)
		}
	}
	if a.Client != nil {
		a.Client.PruneForConfig(cfg)
	}
	a.cb.PrunePeers(activeCBKeys)
	a.peerCapacityBlocked.Range(func(k, _ any) bool {
		if id, ok := k.(string); ok && !activeCBKeys[id] {
			a.peerCapacityBlocked.Delete(k)
		}
		return true
	})
	a.oversizedMu.Lock()
	for k, ov := range a.blockedOversized {
		parts := strings.SplitN(k, ":", 2)
		if len(parts) == 2 && !activeCBKeys[parts[1]] && (ov.PeerID == "" || !activeCBKeys[ov.PeerID]) {
			delete(a.blockedOversized, k)
		}
	}
	a.oversizedMu.Unlock()
	a.wsAckMu.Lock()
	for k := range a.wsAckByPeer {
		if !strings.HasPrefix(k, "edge:") || !activeWSKeys[k] {
			delete(a.wsAckByPeer, k)
		}
	}
	a.wsAckMu.Unlock()
}

// RunAutoReconcilePass audits all online descendants (Tree mode) or active dialed edges (Graph mode)
// using 16-bucket Merkle checksums. When tuning.AutoReconcileRepair is true, detected drift is healed automatically.
func (a *NodeAgent) RunAutoReconcilePass(ctx context.Context) (driftsFound int, repairedRows int) {
	cfg := a.Engine.Config()
	if cfg == nil {
		return 0, 0
	}
	t := a.Tuning()
	if cfg.IsGraphMode() && cfg.Graph != nil {
		localID := a.Engine.NodeID()
		for _, edge := range cfg.Graph.AllEdgesSorted() {
			if edge == nil || !edge.Enabled ||
				edge.SyncMode == topology.EdgeSyncManualOnce ||
				edge.SyncMode == topology.EdgeSyncCronBatch {
				continue
			}
			if !cfg.Graph.ShouldNodeDialEdge(localID, edge) {
				continue
			}
			ck := storage.EdgeCheckpointKey(edge.ID)
			if a.cb.IsOffline(ck) {
				continue
			}
			peerID, ok := topology.EdgePeerFor(edge, localID)
			if !ok {
				continue
			}
			peer, ok := cfg.Graph.GetNode(peerID)
			if !ok || peer == nil || !peer.Online {
				continue
			}
			effRules := rules.ResolveEffectiveEdgeRules(edge, cfg.RuleTemplates, cfg.EdgeBindings)
			seen := make(map[string]bool)
			var tables []string
			var sourceCatalog []string
			if edge.SourceNodeID == localID {
				sourceCatalog, _ = a.Engine.DB().ListTables(ctx)
			} else if srcNode, okS := cfg.Graph.GetNode(edge.SourceNodeID); okS && srcNode != nil {
				// On DialTargetToSource edges, discover wildcard source tables from the remote source node!
				meNode, _ := cfg.Graph.GetNode(localID)
				if snap, sErr := a.Client.FetchSchemasGraph(ctx, cfg.Graph, srcNode, meNode); sErr == nil && snap != nil {
					for _, sch := range snap.Schemas {
						if sch != nil && sch.TableName != "" {
							sourceCatalog = append(sourceCatalog, sch.TableName)
						}
					}
				}
			}
			for _, r := range effRules {
				if r == nil || !r.Enabled {
					continue
				}
				if !r.IsWildcard() {
					if !seen[r.SourceTable] {
						seen[r.SourceTable] = true
						tables = append(tables, r.SourceTable)
					}
				} else {
					for _, tbl := range sourceCatalog {
						if r.MatchesSourceTable(tbl) && !seen[tbl] {
							seen[tbl] = true
							tables = append(tables, tbl)
						}
					}
				}
			}
			for _, tbl := range tables {
				rep, err := a.CompareEdge(ctx, edge.ID, tbl)
				if err != nil || rep == nil || rep.Consistent {
					continue
				}
				driftsFound++
				a.reconcileDriftTotal.Add(1)
				log.Printf("[TreeSync Watchdog] Graph Merkle drift detected on edge %s table %s (missing=%d extra=%d mismatch=%d)",
					edge.ID, tbl, rep.DifferenceCounts.Missing, rep.DifferenceCounts.Extra, rep.DifferenceCounts.Mismatch)
				if t.AutoReconcileRepair {
					er, matched := rules.MatchEdgeTableRule(effRules, tbl)
					// Never run destructive SOURCE_WINS auto-repair on unidirectional TARGET_WINS or from_now
					// (incremental/archive) edges — target-owned / historical rows would be permanently deleted!
					if !edge.Bidirectional && ((matched && er != nil && er.ConflictStrategy == rules.ConflictTargetWins) || edge.InitMode == topology.EdgeInitFromNow) {
						log.Printf("[TreeSync Watchdog] Skipping destructive auto-repair on unidirectional edge %s table %s (init_mode=%s conflict_strategy=%s); run manual repair if intended",
							edge.ID, tbl, edge.InitMode, func() string {
								if er != nil {
									return string(er.ConflictStrategy)
								}
								return ""
							}())
						continue
					}
					mode := model.RepairModeSourceWins
					if matched && er != nil && edge.Bidirectional && !er.IsMutatingOrLossy() {
						mode = model.RepairModeMergeKeepSource
					}
					if _, bd, repErr := a.RepairEdge(ctx, edge.ID, tbl, mode); repErr == nil && bd != nil {
						repairedRows += bd.TotalRepaired
						log.Printf("[TreeSync Watchdog] Graph auto-repaired %d rows on edge %s table %s (mode=%s)", bd.TotalRepaired, edge.ID, tbl, bd.RepairMode)
					}
				}
			}
		}
		return driftsFound, repairedRows
	}
	if cfg.Topology == nil {
		return 0, 0
	}
	for _, desc := range cfg.Topology.DescendantsOf(a.Engine.NodeID()) {
		if !desc.Online || desc.Endpoint == "" || a.cb.IsOffline(desc.ID) {
			continue
		}
		for _, rule := range a.Engine.ActiveRules(ctx) {
			if !rule.Enabled {
				continue
			}
			rep, err := a.CompareNodesWithDetails(ctx, rule.TableName, cfg.Topology.Nodes[a.Engine.NodeID()], desc, nil)
			if err != nil || rep == nil || rep.Consistent {
				continue
			}
			driftsFound++
			a.reconcileDriftTotal.Add(1)
			log.Printf("[TreeSync Watchdog] Merkle drift detected on %s.%s (missing=%d extra=%d mismatch=%d)",
				desc.ID, rule.TableName, rep.DifferenceCounts.Missing, rep.DifferenceCounts.Extra, rep.DifferenceCounts.Mismatch)
			if t.AutoReconcileRepair {
				// Use safe non-destructive MERGE_KEEP_SOURCE in automatic background watchdog so in-flight
				// child inserts that haven't yet arrived upstream are NEVER accidentally deleted!
				cfgNow := a.Engine.Config()
				if cfgNow != nil && cfgNow.Topology != nil {
					if me, ok := cfgNow.Topology.Get(a.Engine.NodeID()); ok {
						if _, bd, repErr := a.RepairNodes(ctx, rule.TableName, me, desc, model.RepairModeMergeKeepSource); repErr == nil {
							repairedRows += bd.TotalRepaired
							log.Printf("[TreeSync Watchdog] Auto-repaired %d rows on %s.%s (mode=%s)", bd.TotalRepaired, desc.ID, rule.TableName, bd.RepairMode)
						}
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
		loopCancel := a.loopCancel
		close(a.stopCh)
		a.inFlightMu.Unlock()
		a.cancelOnlineSnapshots()

		// 2. Stop accepting new inbound Data Plane HTTP requests & drain active HTTP handlers.
		httpDrained := true
		if a.srv != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := a.srv.Shutdown(ctx); err != nil {
				httpDrained = false
				_ = a.srv.Close()
			}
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
			if loopCancel != nil {
				loopCancel()
			}
			a.resetLeaderContext(context.Background(), false)
			select {
			case <-drained:
				inFlightDrained = true
			case <-time.After(3 * time.Second):
			}
		}
		if loopCancel != nil {
			loopCancel()
		}
		a.resetLeaderContext(context.Background(), false)

		// 5. Close outbound network transports.
		a.Client.Close()

		// 6. Relinquish HA leader lease ONLY when ALL local writers (HTTP, WS, background sync) have drained
		// (if any drain timed out, let DB lease TTL expire safely rather than inviting active-active split-brain!).
		if g := a.LeaseGuard(); g != nil {
			if httpDrained && tunnelDrained && inFlightDrained {
				relCtx, relCancel := context.WithTimeout(context.Background(), 2*time.Second)
				_ = g.Release(relCtx)
				relCancel()
			} else {
				log.Printf("[TreeSync HA] node=%s skipping immediate lease release because graceful drain timed out (http=%v tunnel=%v inFlight=%v)",
					a.Engine.NodeID(), httpDrained, tunnelDrained, inFlightDrained)
			}
		}
		if a.Engine != nil {
			_ = a.Engine.Close()
		}
		a.closeInteractiveAuditTempDir()
	})
}

// SyncOnce captures local changes and waits for the regular peer turns it schedules.
func (a *NodeAgent) SyncOnce(ctx context.Context) error {
	return a.syncOnce(ctx, false)
}

func (a *NodeAgent) syncOnce(ctx context.Context, background bool) error {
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
			if !a.IsLeader() {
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
	if _, err := a.captureReadiness(ctx); err != nil {
		return err
	}
	t := a.Tuning()
	if a.Engine.HasPendingCaptureTables() {
		if _, healErr := a.Engine.HealPendingCaptureTablesIfDue(ctx, 5*time.Second); healErr != nil && ctx.Err() == nil {
			log.Printf("[TreeSync CDC] node=%s pending trigger self-heal error (will retry): %v", a.Engine.NodeID(), healErr)
		}
	}
	if _, err := a.Engine.DrainLocalChanges(ctx, t.BatchSize, t.MaxBatchesPerCycle); err != nil && !errors.Is(err, engine.ErrLocalCaptureBacklog) {
		return err
	}
	cfg := a.Engine.Config()
	if cfg == nil {
		return nil
	}
	if cfg.IsGraphMode() && cfg.Graph != nil {
		return a.syncOnceGraph(ctx, cfg, background)
	}
	if cfg.Topology == nil {
		return nil
	}
	topo := cfg.Topology
	me, ok := topo.Get(a.Engine.NodeID())
	if !ok || !me.Online {
		return nil
	}

	a.pruneStalePeersIfNeeded(cfg.Version, topo)
	children := a.childSyncJobs(topo, me)
	if !background {
		a.runPeerSyncJobs(ctx, cfg, children)
	}
	probes, bypass := a.failoverSyncJobs(topo, me)
	parents := parentSyncJobs(topo, me)
	if background {
		a.schedulePeerSyncJobs(ctx, cfg, append(append(append(children, probes...), bypass...), parents...))
	} else {
		// Recovery probes can finish after the explicit round, as they do in the background.
		for _, probe := range probes {
			a.startPeerSyncJob(ctx, cfg, probe, false)
		}
		a.runPeerSyncJobs(ctx, cfg, bypass)
		a.runPeerSyncJobs(ctx, cfg, parents)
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
	var peerErr *transport.PeerHTTPError
	var captureErr *cdc.CaptureUnavailableError
	if errors.As(err, &peerErr) && peerErr.ErrorCode == transport.SidecarCapacityCode {
		a.peerCapacityBlocked.Store(peerID, peerErr)
		a.cb.ReleaseHalfOpen(peerID)
		return
	}
	if errors.Is(err, engine.ErrLocalCaptureBacklog) || errors.Is(err, engine.ErrOutboxReplayBlocked) || errors.As(err, &captureErr) || transport.IsCaptureUnavailableResponse(err) ||
		(peerErr != nil && (peerErr.ErrorCode == transport.LocalCaptureBacklogCode || peerErr.ErrorCode == model.GapKindOutboxReplay)) {
		a.cb.ReleaseHalfOpen(peerID)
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

// syncWithPeer drains a peer in both directions while the caller holds its scheduled turn.
func (a *NodeAgent) syncWithPeer(ctx context.Context, cfg *model.ClusterConfig, topo *topology.Topology, peer, local *topology.Node) error {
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

	blockedAtStart, wasBlockedAtStart := a.peerCapacityBlocked.Load(peer.ID)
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
			if err := a.Engine.SetSyncCheckpoint(ctx, peer.ID, "pull", pullCursor); err != nil && pullErr == nil {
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
			if err := a.peerSyncContextErr(ctx, cfg); err != nil {
				pullErr = err
				break
			}
			prevPullCursor := pullCursor
			pullResp, err := a.pullWithReplayCheck(ctx, topo, peer, local, pullCursor, curPullLimit, pullMaxBytes)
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
					if err := a.Engine.SetSyncCheckpoint(ctx, peer.ID, "pull", 0); err != nil {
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
				if err := a.Engine.SetSyncCheckpoint(ctx, peer.ID, "pull", pullResp.LastSeqID); err != nil {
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
			if err := a.Engine.SetSyncCheckpoint(ctx, peer.ID, "push", pushCursor); err != nil && pushErr == nil {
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
			if err := a.peerSyncContextErr(ctx, cfg); err != nil {
				pushErr = err
				break
			}
			prevCursor := pushCursor
			outResp, err := a.Engine.ReadPushBatch(ctx, peer.ID, pushCursor, batchSize)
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
					if err := a.peerSyncContextErr(ctx, cfg); err != nil {
						pushErr = err
						break
					}
					chunk, rawPayload, chunkBytes, ovErr, packErr := transport.PackPushRequestPrefixBytes(fromID, "", toPush[idx:], chunkMaxCount, pushBudget)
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
					blocked, wasBlocked := a.peerCapacityBlocked.Load(peer.ID)
					_, pErr := a.Client.PushFromRaw(ctx, topo, peer, local, rawPayload, len(chunk))
					if transport.IsConfigStaleError(pErr) && topo != nil && local != nil && topo.IsAncestor(local.ID, peer.ID) {
						// Auto-heal: descendant rejected batch because its active config lags behind event ConfigVersion.
						// Propagate latest ClusterConfig down and retry this batch once without advancing push cursor!
						if err := a.peerSyncContextErr(ctx, cfg); err != nil {
							pushErr = err
							break
						}
						if cfgErr := a.Client.PushConfig(ctx, topo, peer, local, cfg); cfgErr == nil {
							if pErr = a.peerSyncContextErr(ctx, cfg); pErr == nil {
								_, pErr = a.Client.PushFromRaw(ctx, topo, peer, local, rawPayload, len(chunk))
							}
						} else {
							log.Printf("[TreeSync] auto-push config v%d to stale peer %s failed: %v", cfg.Version, peer.ID, cfgErr)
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
					if err := a.Engine.SetSyncCheckpoint(ctx, peer.ID, "push", confirmedSeq); err != nil {
						pushErr = &localDBError{err: err}
						break
					}
					if wasBlocked && outResp.MaxOutboxSeq > 0 && confirmedSeq >= outResp.MaxOutboxSeq {
						a.peerCapacityBlocked.CompareAndDelete(peer.ID, blocked)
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
	// Clear peerCapacityBlocked once BOTH pull & push finish without error and push caught up
	// (including when len(toPush) == 0, WS-delivered, or empty outbox so alerts & GC never wedge permanently).
	if wasBlockedAtStart && pullErr == nil && pushErr == nil && pushCaughtUp {
		a.peerCapacityBlocked.CompareAndDelete(peer.ID, blockedAtStart)
	}
	// Resume real-time WS push ONLY when HTTP push drain truly reached tail (!HasMore) without error or cancellation.
	if pushCaughtUp && pushErr == nil && a.peerSyncContextErr(ctx, cfg) == nil && a.Tunnel != nil {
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
	a.ReconcileTreeTunnels(cfg)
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
		scanCtx := ctx
		var lease *LeaseGuard
		var leaseTerm int64
		if consistent {
			var leader bool
			scanCtx, leader = a.LeaderWriteContext(ctx)
			if !leader {
				return nil, nil, 0, storage.ErrLeaseFenced
			}
			lease = a.LeaseGuard()
			if lease != nil {
				leaseTerm = lease.FencingTerm()
			}
		}
		var filter map[int]bool
		if len(bucketIDs) > 0 {
			filter = make(map[int]bool, len(bucketIDs))
			for _, id := range bucketIDs {
				filter[id] = true
			}
		}
		buckets, rows, err := reconcile.ComputeScopedBucketsForNodeVersioned(scanCtx, a.Engine.DB(), cfg.Topology, rule, a.Engine.NodeID(), scopeNodeID, includeRowHashes, filter, a.Engine.MakeBatchOwnerResolver(rule), hashVersion, consistent)
		if err == nil && consistent {
			if a.Engine.Config() != cfg || a.Engine.PersistedConfigVersion() > cfg.Version {
				return nil, nil, 0, fmt.Errorf("config changed while computing consistent audit buckets")
			}
			if lease != nil && (a.LeaseGuard() != lease || !lease.IsLeader() || lease.FencingTerm() != leaseTerm) {
				return nil, nil, 0, storage.ErrLeaseFenced
			}
		}
		return buckets, rows, hashVersion, err
	}
	resp, err := a.fetchRemoteAuditBuckets(ctx, cfg.Topology, node, me, transport.AuditBucketsRequest{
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

func (a *NodeAgent) fetchRemoteAuditBuckets(ctx context.Context, topo *topology.Topology, target, local *topology.Node, req transport.AuditBucketsRequest) (*transport.AuditBucketsResponse, error) {
	resp, err := a.Client.FetchAuditBuckets(ctx, topo, target, local, req)
	if !transport.IsPayloadTooLargeError(err) || !req.IncludeRowHashes || req.ConsistentSnapshot {
		// Recovery verification requires one database view for all requested buckets.
		return resp, err
	}
	if len(req.BucketIDs) < 2 {
		return nil, fmt.Errorf("audit bucket group %v exceeds the response limit: %w", req.BucketIDs, err)
	}
	mid := len(req.BucketIDs) / 2
	merged := &transport.AuditBucketsResponse{Rows: make(map[string]map[string]any)}
	for _, ids := range [][]int{req.BucketIDs[:mid], req.BucketIDs[mid:]} {
		part := req
		part.BucketIDs = ids
		got, err := a.fetchRemoteAuditBuckets(ctx, topo, target, local, part)
		if err != nil {
			return nil, err
		}
		if merged.NodeID != "" && (got.NodeID != merged.NodeID || got.HashVersion != merged.HashVersion) {
			return nil, fmt.Errorf("node identity or audit hash version changed while fetching bucket groups")
		}
		merged.NodeID, merged.HashVersion = got.NodeID, got.HashVersion
		for _, bucket := range got.Buckets {
			if slices.Contains(ids, bucket.BucketID) {
				merged.Buckets = append(merged.Buckets, bucket)
			}
		}
		for key, row := range got.Rows {
			merged.Rows[key] = row
		}
	}
	return merged, nil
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
	// Deliver in size-bounded chunks so persisted repair pages never permanently wedge on HTTP 413!
	budget := a.maxBodyBytes()
	if cm := a.Client.MaxBodyBytes(); cm > 0 && cm < budget {
		budget = cm
	}
	total := &model.PushResponse{NodeID: destNode.ID}
	chunkMaxCount := len(events)
	for idx := 0; idx < len(events); {
		rem := len(events) - idx
		if chunkMaxCount <= 0 || chunkMaxCount > rem {
			chunkMaxCount = rem
		}
		chunk, _, ovErr, packErr := transport.PackPushRequestPrefix(fromNodeID, events[idx:], chunkMaxCount, budget)
		if packErr != nil {
			return total, fmt.Errorf("pack repair batch for %s: %w", destNode.ID, packErr)
		}
		if ovErr != nil {
			return total, fmt.Errorf("repair event exceeds max body bytes for %s: %w", destNode.ID, ovErr)
		}
		resp, err := a.Client.PushFrom(ctx, cfg.Topology, destNode, me, fromNodeID, chunk)
		if err != nil && transport.IsPayloadTooLargeError(err) {
			if hint := transport.ExtractMaxBodyHint(err); hint > 0 && hint < budget {
				budget = hint
			} else {
				budget = max(int64(4096), budget/2)
			}
			if len(chunk) > 1 {
				chunkMaxCount = max(1, len(chunk)/2)
				continue
			}
		}
		if err != nil {
			return total, fmt.Errorf("push repair batch to %s: %w", destNode.ID, err)
		}
		if resp != nil {
			total.Applied += resp.Applied
			total.SkippedIdemp += resp.SkippedIdemp
			total.KeptLocal += resp.KeptLocal
			total.ConcurrentSkipped += resp.ConcurrentSkipped
			total.Relayed += resp.Relayed
			total.ConflictsQueued += resp.ConflictsQueued
			total.ConflictsAuto += resp.ConflictsAuto
			total.DLQCount += resp.DLQCount
		}
		idx += len(chunk)
		chunkMaxCount = len(events) - idx
	}
	return total, nil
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
//   - Phase 2: streams divergent-bucket rows through a temporary disk index to produce row-level differences.
func (a *NodeAgent) CompareNodes(ctx context.Context, tableName string, sourceNode, targetNode *topology.Node) (*model.AuditReport, error) {
	return a.compareNodes(ctx, tableName, sourceNode, targetNode, auditReportOutput{})
}

// CompareNodesWithDetails returns exact counts and optionally saves row payloads to a report file.
func (a *NodeAgent) CompareNodesWithDetails(ctx context.Context, tableName string, sourceNode, targetNode *topology.Node, details *AuditDetails) (*model.AuditReport, error) {
	return a.compareNodes(ctx, tableName, sourceNode, targetNode, auditReportOutput{compact: true, details: details})
}

func (a *NodeAgent) compareNodes(ctx context.Context, tableName string, sourceNode, targetNode *topology.Node, output auditReportOutput) (*model.AuditReport, error) {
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
		if output.compact {
			rep.DifferenceCounts = &model.AuditDifferenceCounts{}
		}
		return rep, nil
	}
	if report, err := a.compareAuditStreams(ctx, cfg, rule, me, sourceNode, targetNode, scopeNodeID, effectiveHashVer, divergentIDs, output); !errors.Is(err, transport.ErrAuditRowsUnsupported) {
		return report, err
	}

	// Older nodes use the existing bucket-detail endpoint during rolling upgrades.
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
	if output.compact {
		if err := compactLegacyAuditReport(ctx, rep, output.details); err != nil {
			return nil, err
		}
	}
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
	return a.resolveRepairOwnerWithMeta(ctx, cfg, rule, origin, dest, pkVal, row, nil, false)
}

func (a *NodeAgent) resolveRepairOwnerWithMeta(
	ctx context.Context,
	cfg *model.ClusterConfig,
	rule *rules.SyncRule,
	origin, dest *topology.Node,
	pkVal string,
	row map[string]any,
	prefetchedMeta *conflict.RowMeta,
	hasPrefetchedMeta bool,
) string {
	if rule == nil || rule.ScopeType != rules.ScopeSubtreeRouted {
		return ""
	}
	mode := rule.EffectiveOwnerMode()
	if mode == rules.OwnerModeColumn {
		return rule.ResolveOwnerNodeWithTopo(row, cfg.Topology)
	}
	fallbackOwner := sharedAuditScopeNodeID(origin, dest)
	var originMeta *conflict.RowMeta
	if hasPrefetchedMeta {
		originMeta = prefetchedMeta
	} else {
		originMeta, _ = a.Engine.DB().GetRowMeta(ctx, rule.TableName, pkVal)
	}
	if mode == rules.OwnerModeAutoOrigin {
		if originMeta != nil && originMeta.OwnerNodeID != "" {
			return originMeta.OwnerNodeID
		}
		return fallbackOwner
	}
	// OwnerModeLookup: prefer dimension lookup -> origin sidecar owner -> sharedAuditScopeNodeID fallback
	metaForFallback := originMeta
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
	return a.buildRepairEventWithMeta(ctx, cfg, rule, repairID, tableName, op, origin, dest, pkVal, row, nil, false)
}

func (a *NodeAgent) buildRepairEventWithMeta(
	ctx context.Context,
	cfg *model.ClusterConfig,
	rule *rules.SyncRule,
	repairID, tableName, op string,
	origin, dest *topology.Node,
	pkVal string,
	row map[string]any,
	prefetchedMeta *conflict.RowMeta,
	hasPrefetchedMeta bool,
) model.SyncEvent {
	owner := a.resolveRepairOwnerWithMeta(ctx, cfg, rule, origin, dest, pkVal, row, prefetchedMeta, hasPrefetchedMeta)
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
// Fails closed by returning any DB error to the caller so transient DB faults never trigger accidental deletion.
func (a *NodeAgent) isUnassignedLegacyAutoOriginRow(ctx context.Context, sourceNode *topology.Node, rule *rules.SyncRule, pkVal string) (bool, error) {
	if rule == nil || sourceNode == nil || sourceNode.ID != a.Engine.NodeID() {
		return false, nil
	}
	if rule.ScopeType != rules.ScopeSubtreeRouted || rule.EffectiveOwnerMode() != rules.OwnerModeAutoOrigin {
		return false, nil
	}
	meta, err := a.Engine.DB().GetRowMeta(ctx, rule.TableName, pkVal)
	if err != nil {
		return false, fmt.Errorf("check AUTO_ORIGIN metadata for %s/%s: %w", rule.TableName, pkVal, err)
	}
	if meta != nil && meta.OwnerNodeID != "" {
		return false, nil
	}
	row, err := a.Engine.DB().GetRowByPK(ctx, rule.TableName, rule.PrimaryKey, pkVal)
	if err != nil {
		return false, fmt.Errorf("check AUTO_ORIGIN legacy row %s/%s: %w", rule.TableName, pkVal, err)
	}
	return row != nil, nil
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

func (a *NodeAgent) RepairNodesBatch(ctx context.Context, table string, source, target *topology.Node,
	mode model.ReconcileRepairMode, repairID string, maxPages int,
) (*model.AuditReport, model.RepairBreakdown, error) {
	return a.executeRepairJob(ctx, table, source, target, mode, repairID, nil, repairJobOptions{MaxPages: maxPages})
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
	mountAdmin := func(path string, handler http.HandlerFunc) {
		for _, method := range transport.AdminWriteMethods(path) {
			mux.HandleFunc(method+" "+path, a.guardOnline(a.guardLeader(a.guardAdminWriteReplay(handler))))
		}
	}
	mux.HandleFunc("/api/v1/sync/pull", a.guardOnline(a.guardLeader(a.handlePull)))
	mux.HandleFunc("/api/v1/sync/push", a.guardOnline(a.guardLeader(a.handlePush)))
	mux.HandleFunc("/api/v1/sync/tunnel", a.guardOnline(a.guardLeader(func(w http.ResponseWriter, r *http.Request) {
		if !a.verifyInbound(w, r, nil) {
			return
		}
		if edgeID := r.URL.Query().Get("edge_id"); edgeID != "" {
			cfg := a.Engine.Config()
			if cfg == nil || !cfg.IsGraphMode() || cfg.Graph == nil {
				http.Error(w, "edge_id tunnel is only valid in graph mode", http.StatusForbidden)
				return
			}
			edge, ok := cfg.Graph.GetEdge(edgeID)
			if !ok || edge == nil || !edge.Enabled || edge.SyncMode != topology.EdgeSyncRealtimeWS || edge.TransportMode == topology.TransportSSHBastion {
				http.Error(w, "edge is disabled or not configured for realtime_ws tunnel", http.StatusForbidden)
				return
			}
		}
		a.Tunnel.HandleAccept(w, r)
	})))
	mux.HandleFunc("GET /api/v1/sync/snapshot", a.guardOnline(a.handleSnapshot))
	mux.HandleFunc("DELETE /api/v1/sync/snapshot", a.guardOnline(a.handleSnapshot))
	mountAdmin("/api/v1/sync/snapshot/apply", a.handleSnapshotApply)
	mountAdmin(transport.OnlineSnapshotApplyPath, a.handleSnapshotApply)
	mountAdmin("/api/v1/sync/snapshot/bootstrap", a.handleSnapshotBootstrap)
	mux.HandleFunc("/api/v1/sync/schema", a.guardOnline(a.handleGetSchema))
	mountAdmin("/api/v1/sync/schema/apply", a.handleApplySchema)
	mountAdmin("/api/v1/sync/schema/discover", a.handleSchemaDiscover)
	mux.HandleFunc("/api/v1/sync/audit/buckets", a.guardOnline(a.handleAuditBuckets))
	mux.HandleFunc("POST "+transport.AuditRowsPath, a.guardOnline(a.guardLeader(a.handleAuditRows)))
	mux.HandleFunc("/api/v1/sync/row-meta/batch", a.guardOnline(a.handleRowMetaBatch))
	mux.HandleFunc(transport.RepairProbePath, a.guardOnline(a.handleRepairProbe))
	mux.HandleFunc(transport.RecoveryFencePath, a.guardOnline(a.guardLeader(a.handleRecoveryFence)))
	mux.HandleFunc("/api/v1/sync/gaps", a.guardOnline(a.handleListNodeGaps))
	mountAdmin("/api/v1/sync/gaps/resolve", a.handleResolveNodeGap)
	mountAdmin("/api/v1/sync/config/apply", a.handleApplyConfig)
	mux.HandleFunc("/api/v1/sync/health", a.guardOnline(a.handleHealth))
	mux.HandleFunc("/api/v1/sync/readyz", a.handleReadyz)
	mux.HandleFunc("/readyz", a.handleReadyz)
	mux.HandleFunc("/healthz", a.handleLiveness)
	mux.HandleFunc("/metrics", a.handleDataPlaneMetrics)
	mux.HandleFunc("/api/v1/sync/metrics", a.handleDataPlaneMetrics)
	mux.HandleFunc("/api/v1/sync/conflicts", a.guardOnline(a.handleRemoteListConflicts))
	mountAdmin("/api/v1/sync/conflicts/resolve", a.handleRemoteResolveConflict)
	mux.HandleFunc("/api/v1/sync/dlq", a.guardOnline(a.handleRemoteListDLQ))
	mux.HandleFunc("/api/v1/sync/dlq/detail", a.guardOnline(a.handleRemoteGetDLQDetail))
	mountAdmin("/api/v1/sync/dlq/retry", a.handleRemoteRetryDLQ)
	mountAdmin("/api/v1/sync/dlq/dismiss", a.handleRemoteDismissDLQ)
	mux.HandleFunc("/api/v1/sync/events", a.guardOnline(a.handleRemoteListEvents))
	mux.HandleFunc("/api/v1/sync/events/detail", a.guardOnline(a.handleRemoteGetEventDetail))
	mountAdmin("/api/v1/sync/trigger", a.handleRemoteTriggerSync)
	mux.HandleFunc("POST /api/v1/sync/probe-peer", a.guardOnline(a.handleRemoteProbePeer))
	mux.HandleFunc("POST /api/v1/sync/edge/compare", a.guardOnline(a.handleRemoteEdgeCompare))
	mountAdmin("/api/v1/sync/edge/repair", a.handleRemoteEdgeRepair)
	mountAdmin("/api/v1/sync/edge/checkpoint", a.handleRemoteEdgeCheckpoint)
	mux.HandleFunc("GET /api/v1/sync/table/rows", a.guardOnline(a.handleRemoteTableRows))
	mountAdmin("/api/v1/sync/table/rows", a.handleRemoteTableRows)
	mountAdmin("/api/v1/sync/ownership/assign", a.handleRemoteAssignOwner)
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
	if cachedBody, ok := verifiedBodyFromContext(r.Context()); ok {
		return cachedBody, true
	}
	secrets, verifyID := a.authPolicy()
	preSecret := ""
	for _, s := range secrets {
		if s != "" {
			preSecret = s
			break
		}
	}
	maxSkew := a.maxSkewForRequest(r)
	headerErr := transport.PreCheckAuthHeadersWithMaxSkew(r, preSecret, maxSkew)
	if preSecret == "" && verifyID && transport.IsAdminWritePath(r.Method, r.URL.Path) {
		headerErr = transport.CheckRequestTimestamp(r, maxSkew)
	}
	if err := headerErr; err != nil {
		if transport.IsRequestExpiredError(err) {
			w.Header().Set("X-TreeSync-Error", "REQUEST_EXPIRED")
		}
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return nil, false
	}
	if verifyID {
		if err := transport.VerifyPeerCertIdentity(r); err != nil {
			http.Error(w, err.Error(), http.StatusForbidden)
			return nil, false
		}
	}
	// Authorize caller against active topology/graph BEFORE decompressing r.Body so unauthenticated/unauthorized
	// callers cannot trigger multi-megabyte GZIP decompression allocations!
	if !a.authorizePrivilegedRequest(w, r) {
		return nil, false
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
	if err := transport.VerifyRequestWithSecretsAndMaxSkew(r, secrets, body, maxSkew); err != nil {
		if transport.IsRequestExpiredError(err) {
			w.Header().Set("X-TreeSync-Error", "REQUEST_EXPIRED")
		}
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return nil, false
	}
	return body, true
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

func (a *NodeAgent) checkDBAlive(ctx context.Context) error {
	a.dbPingMu.Lock()
	if !a.dbPingAt.IsZero() && time.Since(a.dbPingAt) < time.Second {
		err := a.dbPingErr
		a.dbPingMu.Unlock()
		return err
	}
	if waitCh := a.dbPingInFlight; waitCh != nil {
		a.dbPingMu.Unlock()
		select {
		case <-waitCh:
			a.dbPingMu.Lock()
			err := a.dbPingErr
			a.dbPingMu.Unlock()
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	waitCh := make(chan struct{})
	a.dbPingInFlight = waitCh
	a.dbPingMu.Unlock()

	go func() {
		a.leaseMu.RLock()
		pingTarget := a.effectiveLeaseDBLocked()
		a.leaseMu.RUnlock()

		var err error
		if pingTarget != nil {
			if pinger, ok := pingTarget.(storage.LeaseStoreAdapter); ok {
				pCtx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
				err = pinger.PingDB(pCtx)
				cancel()
			}
		}
		a.dbPingMu.Lock()
		a.dbPingAt = time.Now()
		a.dbPingErr = err
		a.dbPingInFlight = nil
		a.dbPingMu.Unlock()
		close(waitCh)
	}()

	select {
	case <-waitCh:
		a.dbPingMu.Lock()
		err := a.dbPingErr
		a.dbPingMu.Unlock()
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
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
	a.WriteSidecarMetrics(w)
	fmt.Fprintf(w, "# HELP treesync_reconcile_drift_total Cumulative Merkle drift tables detected\n# TYPE treesync_reconcile_drift_total counter\ntreesync_reconcile_drift_total{node=%q} %d\n", nodeID, a.ReconcileDriftTotal())
	fmt.Fprintf(w, "# HELP treesync_tunnel_dropped_events_total Cumulative WS micro-batch dropped push events (recovered by pull cursor)\n# TYPE treesync_tunnel_dropped_events_total counter\ntreesync_tunnel_dropped_events_total{node=%q} %d\n", nodeID, a.Tunnel.DroppedEvents())
	fmt.Fprintf(w, "# HELP treesync_outbox_ring_hits_total Cumulative hot outbox ring cache hits (zero-DB fan-out)\n# TYPE treesync_outbox_ring_hits_total counter\ntreesync_outbox_ring_hits_total{node=%q} %d\n", nodeID, ringHits)
	fmt.Fprintf(w, "# HELP treesync_outbox_ring_misses_total Cumulative hot outbox ring cache misses (DB fallback)\n# TYPE treesync_outbox_ring_misses_total counter\ntreesync_outbox_ring_misses_total{node=%q} %d\n", nodeID, ringMisses)
	fmt.Fprintf(w, "# HELP treesync_ws_dedup_skipped_total Cumulative HTTP push/pull events deduplicated via active Reverse WS ACKs\n# TYPE treesync_ws_dedup_skipped_total counter\ntreesync_ws_dedup_skipped_total{node=%q} %d\n", nodeID, a.WSDedupSkippedTotal())
	fmt.Fprintf(w, "# HELP treesync_apply_shards_in_use Concurrent DB apply shards currently executing\n# TYPE treesync_apply_shards_in_use gauge\ntreesync_apply_shards_in_use{node=%q} %d\n", nodeID, a.Engine.ApplyShardsInUse())
	fmt.Fprintf(w, "# HELP treesync_circuit_breaker_open_peers Number of peers currently in OPEN/offline circuit breaker state\n# TYPE treesync_circuit_breaker_open_peers gauge\ntreesync_circuit_breaker_open_peers{node=%q} %d\n", nodeID, openPeers)
	rawPausedVal := 0
	if stats.RawCapturePausedNoRules {
		rawPausedVal = 1
	}
	fmt.Fprintf(w, "# HELP treesync_schema_extra_cols_dropped_total Cumulative missing target columns stripped under IGNORE_EXTRA_COLS\n# TYPE treesync_schema_extra_cols_dropped_total counter\ntreesync_schema_extra_cols_dropped_total{node=%q} %d\n", nodeID, stats.SchemaExtraColsDroppedTotal)
	fmt.Fprintf(w, "# HELP treesync_raw_capture_paused_no_rules Whether trigger_outbox raw capture draining is paused because no sync rules are configured (1=paused, 0=active)\n# TYPE treesync_raw_capture_paused_no_rules gauge\ntreesync_raw_capture_paused_no_rules{node=%q} %d\n", nodeID, rawPausedVal)
	fmt.Fprintf(w, "# HELP treesync_raw_capture_unmatched_discarded_total Cumulative raw capture rows discarded for tables without any configured sync rule\n# TYPE treesync_raw_capture_unmatched_discarded_total counter\ntreesync_raw_capture_unmatched_discarded_total{node=%q} %d\n", nodeID, stats.RawCaptureUnmatchedDiscarded)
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
	if _, err := a.captureReadiness(r.Context()); writeCaptureUnavailable(w, err) {
		return
	}
	afterSeq, _ := strconv.ParseInt(r.URL.Query().Get("after_seq"), 10, 64)
	if afterSeq < 0 {
		http.Error(w, "after_seq must be nonnegative", http.StatusBadRequest)
		return
	}
	expectedEpoch := r.URL.Query().Get("source_epoch")
	if expectedEpoch != "" && expectedEpoch != a.Engine.NodeEpoch() {
		http.Error(w, "Outbox replay source instance changed", http.StatusConflict)
		return
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	reqMaxBytes, _ := strconv.ParseInt(r.URL.Query().Get("max_bytes"), 10, 64)
	effectiveMaxBytes := a.maxBodyBytes()
	if reqMaxBytes > 0 && reqMaxBytes < effectiveMaxBytes {
		effectiveMaxBytes = reqMaxBytes
	}

	edgeID := r.URL.Query().Get("edge_id")
	cfg := a.Engine.Config()
	if cfg != nil && cfg.IsGraphMode() && cfg.Graph != nil {
		if edgeID == "" {
			http.Error(w, "edge_id is required in graph mode", http.StatusBadRequest)
			return
		}
		edge, ok := cfg.Graph.GetEdge(edgeID)
		if !ok || edge == nil || !edge.Enabled {
			http.Error(w, "edge not found or disabled", http.StatusForbidden)
			return
		}
		isCP := cfg.Graph.ControlPlaneNodeID != "" && forNode == cfg.Graph.ControlPlaneNodeID
		canPull := (edge.SourceNodeID == a.Engine.NodeID() && edge.TargetNodeID == forNode) ||
			(edge.Bidirectional && edge.TargetNodeID == a.Engine.NodeID() && edge.SourceNodeID == forNode)
		if !canPull && !isCP {
			http.Error(w, "caller is not permitted to pull in this direction on this edge", http.StatusForbidden)
			return
		}
	}
	var (
		resp *model.PullResponse
		err  error
	)
	ackPeerKey := forNode
	tunnelKey := forNode
	if edgeID != "" {
		ackPeerKey = storage.EdgeCheckpointKey(edgeID)
		tunnelKey = transport.EdgeTunnelKey(edgeID)
		resp, err = a.Engine.PullForEdge(r.Context(), edgeID, forNode, afterSeq, limit)
	} else {
		resp, err = a.Engine.PullForPeer(r.Context(), forNode, afterSeq, limit)
	}
	if err != nil {
		if writeCaptureUnavailable(w, err) || writeSyncCapacityUnavailable(w, err) {
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	gap, err := a.Engine.CheckOutboxReplay(r.Context(), ackPeerKey, afterSeq)
	if err != nil {
		if !writeSyncCapacityUnavailable(w, err) {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}
	if gap == nil && expectedEpoch != "" {
		pruned, err := a.Engine.OutboxPrunedThrough(r.Context())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if afterSeq < pruned {
			gap = &model.OutboxReplayGap{
				SourceNodeID: a.Engine.NodeID(), SourceEpoch: expectedEpoch,
				RequestedSeq: afterSeq, PrunedThroughSeq: pruned,
			}
		} else if resp.CursorReset {
			// A verified boundary can exceed the highest remaining row only
			// when backed by this source's own durable pruning evidence.
			if afterSeq > pruned {
				http.Error(w, "verified replay position exceeds source history", http.StatusConflict)
				return
			}
			resp = &model.PullResponse{FromNodeID: a.Engine.NodeID(), EdgeID: edgeID, NodeEpoch: expectedEpoch, LastSeqID: afterSeq, MaxOutboxSeq: afterSeq}
		}
	}
	if gap != nil {
		w.Header().Set("X-TreeSync-Error", model.GapKindOutboxReplay)
		writeJSON(w, http.StatusConflict, gap)
		return
	}
	if ackPeerKey != "" {
		if resp.CursorReset {
			// Clear any poisoned peer_pull_ack watermark & WS ACK cache when a peer sends a stale cursor > max_outbox_seq.
			a.Engine.ResetPeerPullAck(r.Context(), ackPeerKey, 0)
			a.clearWSAckedSeqs(tunnelKey, 0)
		} else {
			if afterSeq > 0 && resp.MaxOutboxSeq > 0 && afterSeq <= resp.MaxOutboxSeq {
				blocked, wasBlocked := a.peerCapacityBlocked.Load(ackPeerKey)
				if a.Engine.RecordPeerPullAck(r.Context(), ackPeerKey, afterSeq) && wasBlocked && afterSeq == resp.MaxOutboxSeq {
					a.peerCapacityBlocked.CompareAndDelete(ackPeerKey, blocked)
				}
			}
			if len(resp.Events) > 0 {
				// Omit events already confirmed applied over the CURRENT active Reverse WS Tunnel
				// while preserving LastSeqID so the peer's pull cursor advances without 2x duplicate payloads!
				resp.Events = a.filterWSAckedEvents(tunnelKey, resp.Events, afterSeq)
			}
		}
	}
	resp.UnreachablePeers = a.cb.OpenPeers()

	packed, packedRaw, ovErr, packErr := transport.PackPullResponseBytes(resp, effectiveMaxBytes)
	if packErr != nil {
		http.Error(w, packErr.Error(), http.StatusInternalServerError)
		return
	}
	if ovErr != nil {
		ovCopy := *ovErr
		ovCopy.NodeID = a.Engine.NodeID()
		ovCopy.PeerID = forNode
		ovCopy.Direction = "pull"
		a.recordBlockedOversized("pull_serve", ackPeerKey, ovCopy)
		w.Header().Set("X-TreeSync-Error", "OVERSIZED_EVENT")
		w.Header().Set("X-TreeSync-Max-Body-Bytes", strconv.FormatInt(effectiveMaxBytes, 10))
		writeJSON(w, http.StatusRequestEntityTooLarge, ovCopy)
		return
	}
	a.clearBlockedOversized("pull_serve", ackPeerKey)
	if tunnelKey != "" && !packed.CursorReset && !packed.HasMore && len(packed.Events) == 0 && a.Tunnel != nil {
		// Peer pull cursor has caught up to tail: safe to resume real-time WS micro-batch push.
		a.Tunnel.ResumePushIfCaughtUp(tunnelKey, packed.LastSeqID)
	}
	_ = writeJSONBytesForReq(w, r, http.StatusOK, packedRaw)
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
	cfg := a.Engine.Config()
	if cfg != nil && cfg.IsGraphMode() && cfg.Graph != nil {
		isCP := cfg.Graph.ControlPlaneNodeID != "" && caller == cfg.Graph.ControlPlaneNodeID
		if strings.TrimSpace(req.EdgeID) == "" {
			http.Error(w, "edge_id is required for push in graph mode", http.StatusBadRequest)
			return
		}
		edge, ok := cfg.Graph.GetEdge(req.EdgeID)
		if !ok || edge == nil {
			http.Error(w, "edge not found", http.StatusForbidden)
			return
		}
		if !edge.Enabled {
			http.Error(w, "edge is disabled", http.StatusForbidden)
			return
		}
		if !isCP {
			canPush := (edge.SourceNodeID == caller && edge.TargetNodeID == a.Engine.NodeID()) ||
				(edge.Bidirectional && edge.TargetNodeID == caller && edge.SourceNodeID == a.Engine.NodeID())
			if !canPush {
				http.Error(w, "caller is not permitted to push in this direction on this edge", http.StatusForbidden)
				return
			}
			if req.FromNodeID != "" && req.FromNodeID != caller {
				http.Error(w, "from_node_id does not match authenticated caller", http.StatusForbidden)
				return
			}
			req.FromNodeID = caller
		} else if req.FromNodeID == "" {
			req.FromNodeID = caller
		}
		for i := range req.Events {
			if req.Events[i].EdgeID != "" && req.Events[i].EdgeID != req.EdgeID {
				http.Error(w, "event edge_id does not match request edge_id", http.StatusForbidden)
				return
			}
			req.Events[i].EdgeID = req.EdgeID
		}
		if _, err := a.captureReadiness(r.Context()); writeCaptureUnavailable(w, err) {
			return
		}
		resp, err := a.Engine.ApplyBatchForEdge(r.Context(), req.FromNodeID, req.EdgeID, req.Events)
		if err != nil {
			if writeCaptureUnavailable(w, err) || writeSyncCapacityUnavailable(w, err) || writeOutboxReplayBlocked(w, err) {
				return
			}
			if errors.Is(err, engine.ErrLocalCaptureBacklog) {
				w.Header().Set("X-TreeSync-Error", transport.LocalCaptureBacklogCode)
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
				return
			}
			var staleErr *model.ConfigStaleError
			if errors.As(err, &staleErr) {
				writeConfigStaleError(w, staleErr)
				return
			}
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		count := len(req.Events)
		resp.ReceivedEvents = &count
		writeJSON(w, http.StatusOK, resp)
		return
	}
	if req.FromNodeID != caller {
		if cfg == nil || cfg.Topology == nil {
			http.Error(w, "tree topology unavailable", http.StatusServiceUnavailable)
			return
		}
		topo := cfg.Topology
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
	if _, err := a.captureReadiness(r.Context()); writeCaptureUnavailable(w, err) {
		return
	}
	resp, err := a.Engine.ApplyBatch(r.Context(), req.FromNodeID, req.Events)
	if err != nil {
		if writeCaptureUnavailable(w, err) || writeSyncCapacityUnavailable(w, err) || writeOutboxReplayBlocked(w, err) {
			return
		}
		if errors.Is(err, engine.ErrLocalCaptureBacklog) {
			w.Header().Set("X-TreeSync-Error", transport.LocalCaptureBacklogCode)
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		var staleErr *model.ConfigStaleError
		if errors.As(err, &staleErr) {
			writeConfigStaleError(w, staleErr)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	count := len(req.Events)
	resp.ReceivedEvents = &count
	writeJSON(w, http.StatusOK, resp)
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
	if !a.authorizeInbound(w, r, "", false) {
		return
	}
	if a.auditBucketsInFlight.Add(1) > maxConcurrentAuditStreams*2 {
		a.auditBucketsInFlight.Add(-1)
		http.Error(w, "too many concurrent audit bucket scans; retry shortly", http.StatusServiceUnavailable)
		return
	}
	defer a.auditBucketsInFlight.Add(-1)
	caller := r.Header.Get(transport.HeaderNodeID)
	cfg := a.Engine.Config()
	if cfg != nil && cfg.IsGraphMode() && req.EdgeID != "" {
		if cfg.Graph == nil {
			http.Error(w, "graph topology unavailable", http.StatusServiceUnavailable)
			return
		}
		isCP := cfg.Graph.ControlPlaneNodeID != "" && caller == cfg.Graph.ControlPlaneNodeID
		edge, ok := cfg.Graph.GetEdge(req.EdgeID)
		if !ok || edge == nil || !edge.Enabled {
			http.Error(w, "edge not found or disabled", http.StatusNotFound)
			return
		}
		if _, isPair := cfg.Graph.EdgeBetween(req.EdgeID, caller, a.Engine.NodeID()); !isPair && !isCP && caller != a.Engine.NodeID() {
			http.Error(w, "caller is not authorized to audit this edge", http.StatusForbidden)
			return
		}
		role := strings.ToLower(strings.TrimSpace(req.EdgeRole))
		if role == "" {
			if edge.SourceNodeID == a.Engine.NodeID() {
				role = "source"
			} else {
				role = "target"
			}
		}
		// Strictly bind requested EdgeRole to this node's actual endpoint role on the edge
		// so a target node cannot request unmasked/unprojected raw source rows via role="target"!
		if (role == "source" && edge.SourceNodeID != a.Engine.NodeID()) ||
			(role == "target" && edge.TargetNodeID != a.Engine.NodeID()) ||
			(role != "source" && role != "target") {
			http.Error(w, "edge_role does not match this node's role on the edge", http.StatusForbidden)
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
			hashVer = reconcile.HashVersion2
		}
		buckets, rows, resolvedPK, projectedCols, err := a.ComputeEdgeAuditBucketsLocalDetailed(r.Context(), req.EdgeID, role, req.TableName, req.IncludeRowHashes, filter, hashVer, req.ExpectedColumns)
		if err != nil {
			var ptl *transport.PayloadTooLargeError
			if errors.As(err, &ptl) {
				w.Header().Set("X-TreeSync-Error", "PAYLOAD_TOO_LARGE")
				w.Header().Set("X-TreeSync-Max-Body-Bytes", strconv.FormatInt(ptl.MaxBytes, 10))
				http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
				return
			}
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		resp := transport.AuditBucketsResponse{
			NodeID:           a.Engine.NodeID(),
			HashVersion:      hashVer,
			ResolvedPK:       resolvedPK,
			ProjectedColumns: projectedCols,
			Buckets:          buckets,
		}
		if req.IncludeRowHashes {
			resp.Rows = rows
		}
		a.writeBoundedJSONForReq(w, r, http.StatusOK, resp)
		return
	}
	if cfg == nil || cfg.Topology == nil {
		http.Error(w, "tree audit unavailable in graph mode; specify edge_id", http.StatusBadRequest)
		return
	}
	// Non-edge audit buckets (Tree mode or Graph mode without edge_id) require ancestor / Control Plane scope.
	if !a.authorizeInbound(w, r, "", true) {
		return
	}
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
	scanCtx := r.Context()
	var lease *LeaseGuard
	var leaseTerm int64
	if req.ConsistentSnapshot {
		var leader bool
		scanCtx, leader = a.LeaderWriteContext(r.Context())
		if !leader {
			http.Error(w, "node is warm standby (not active leader)", http.StatusServiceUnavailable)
			return
		}
		lease = a.LeaseGuard()
		if lease != nil {
			leaseTerm = lease.FencingTerm()
		}
	}
	buckets, rows, err := reconcile.ComputeScopedBucketsForNodeVersioned(scanCtx, a.Engine.DB(), cfg.Topology, rule, a.Engine.NodeID(), req.ScopeNodeID, req.IncludeRowHashes, filter, a.Engine.MakeBatchOwnerResolver(rule), hashVer, req.ConsistentSnapshot)
	if err != nil {
		if errors.Is(err, storage.ErrLeaseFenced) {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if req.ConsistentSnapshot {
		if a.Engine.Config() != cfg || a.Engine.PersistedConfigVersion() > cfg.Version {
			http.Error(w, "configuration changed while computing consistent audit buckets", http.StatusConflict)
			return
		}
		if lease != nil && (a.LeaseGuard() != lease || !lease.IsLeader() || lease.FencingTerm() != leaseTerm) {
			http.Error(w, "leadership changed while computing consistent audit buckets", http.StatusServiceUnavailable)
			return
		}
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
	a.writeBoundedJSONForReq(w, r, http.StatusOK, resp)
}

func (a *NodeAgent) writeBoundedJSONForReq(w http.ResponseWriter, r *http.Request, status int, v any) {
	raw, err := json.Marshal(v)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	maxBytes := a.maxBodyBytes()
	if maxBytes > 0 && int64(len(raw)) > maxBytes {
		w.Header().Set("X-TreeSync-Error", "PAYLOAD_TOO_LARGE")
		w.Header().Set("X-TreeSync-Max-Body-Bytes", strconv.FormatInt(maxBytes, 10))
		http.Error(w, fmt.Sprintf("response payload (%d bytes) exceeds max allowed body size (%d bytes)", len(raw), maxBytes), http.StatusRequestEntityTooLarge)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if len(raw) >= 1024 && strings.Contains(strings.ToLower(r.Header.Get("Accept-Encoding")), "gzip") {
		if gz, gErr := transport.GzipCompress(raw); gErr == nil && len(gz) < len(raw) {
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Add("Vary", "Accept-Encoding")
			w.WriteHeader(status)
			_, _ = w.Write(gz)
			return
		}
	}
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

const maxRowMetaBatchPKs = 10000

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
	if len(req.PKValues) > maxRowMetaBatchPKs {
		http.Error(w, fmt.Sprintf("pk_values count %d exceeds maximum batch limit %d", len(req.PKValues), maxRowMetaBatchPKs), http.StatusBadRequest)
		return
	}
	if !a.authorizeInbound(w, r, "", false) {
		return
	}
	cfg := a.Engine.Config()
	if cfg != nil && cfg.IsGraphMode() && cfg.Graph != nil {
		caller := strings.TrimSpace(r.Header.Get(transport.HeaderNodeID))
		if caller != "" && caller != a.Engine.NodeID() && caller != cfg.Graph.ControlPlaneNodeID {
			// Scope row-meta inspection strictly to tables synced on an enabled edge shared with caller
			// so a peer connected only on public tables cannot probe metadata/tombstones of unrelated edges.
			sharedMatched := false
			for _, inView := range cfg.Graph.LogicalInEdges(a.Engine.NodeID()) {
				if inView.Edge == nil || !inView.Edge.Enabled || inView.FromNodeID != caller {
					continue
				}
				eff := rules.ResolveEffectiveEdgeRules(inView.Edge, cfg.RuleTemplates, cfg.EdgeBindings)
				if er, ok := rules.MatchEdgeTargetRule(eff, req.TableName); ok && er != nil {
					sharedMatched = true
					break
				}
			}
			if !sharedMatched {
				for _, outView := range cfg.Graph.LogicalOutEdges(a.Engine.NodeID()) {
					if outView.Edge == nil || !outView.Edge.Enabled || outView.ToNodeID != caller {
						continue
					}
					eff := rules.ResolveEffectiveEdgeRules(outView.Edge, cfg.RuleTemplates, cfg.EdgeBindings)
					if er, ok := rules.MatchEdgeTableRule(eff, req.TableName); ok && er != nil {
						sharedMatched = true
						break
					}
				}
			}
			if !sharedMatched {
				http.Error(w, "forbidden: table is not synced on any enabled edge with caller", http.StatusForbidden)
				return
			}
		}
	}
	if _, exists := a.Engine.GetRule(req.TableName); !exists {
		inMatched := false
		if cfg != nil && cfg.IsGraphMode() && cfg.Graph != nil {
			for _, inView := range cfg.Graph.LogicalInEdges(a.Engine.NodeID()) {
				if inView.Edge == nil || !inView.Edge.Enabled {
					continue
				}
				eff := rules.ResolveEffectiveEdgeRules(inView.Edge, cfg.RuleTemplates, cfg.EdgeBindings)
				if er, ok := rules.MatchEdgeTargetRule(eff, req.TableName); ok && er != nil {
					inMatched = true
					break
				}
			}
		}
		if !inMatched {
			http.Error(w, "rule not found", http.StatusNotFound)
			return
		}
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
	a.writeBoundedJSONForReq(w, r, http.StatusOK, transport.RowMetaBatchResponse{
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
	if cfg := a.Engine.Config(); cfg != nil && cfg.IsGraphMode() {
		a.ReconcileGraphTunnels(cfg)
	} else {
		a.ReconcileTreeTunnels(cfg)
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
	capture, _ := a.captureReadiness(r.Context())
	stats.Capture = &capture
	if cfg := a.Engine.Config(); cfg != nil && cfg.IsGraphMode() && cfg.Graph != nil {
		localID := a.Engine.NodeID()
		var snaps []model.EdgeRuntimeSnapshot
		for _, e := range cfg.Graph.AllEdgesSorted() {
			if e != nil && cfg.Graph.ShouldNodeDialEdge(localID, e) {
				snaps = append(snaps, a.EdgeRuntimeSnapshotFor(r.Context(), e))
			}
		}
		stats.EdgeSnapshots = snaps
	}
	writeJSON(w, http.StatusOK, stats)
}

func (a *NodeAgent) handleReadyz(w http.ResponseWriter, r *http.Request) {
	ready := a.Readiness(r.Context())
	code := http.StatusOK
	if !ready.Ready {
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, ready)
}

const SnapshotClockDriftCode = "SNAPSHOT_CLOCK_DRIFT"

// IsSnapshotClockDrift recognizes both local engine errors and propagated peer refusals.
func IsSnapshotClockDrift(err error) bool {
	var driftErr *engine.SnapshotClockDriftError
	var peerErr *transport.PeerHTTPError
	return errors.As(err, &driftErr) ||
		(errors.As(err, &peerErr) && peerErr.ErrorCode == SnapshotClockDriftCode)
}

func writeConfigStaleError(w http.ResponseWriter, err *model.ConfigStaleError) {
	w.Header().Set("X-TreeSync-Error", "CONFIG_STALE")
	w.Header().Set("X-TreeSync-Local-Config-Version", strconv.FormatInt(err.LocalVersion, 10))
	w.Header().Set("X-TreeSync-Required-Config-Version", strconv.FormatInt(err.RequiredVersion, 10))
	http.Error(w, err.Error(), http.StatusConflict)
}

func writeSnapshotError(w http.ResponseWriter, err error) {
	if IsSnapshotClockDrift(err) {
		w.Header().Set("X-TreeSync-Error", SnapshotClockDriftCode)
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var staleErr *model.ConfigStaleError
	if errors.As(err, &staleErr) {
		writeConfigStaleError(w, staleErr)
		return
	}
	switch {
	case errors.Is(err, errSnapshotExpired):
		w.Header().Set("X-TreeSync-Error", "SNAPSHOT_EXPIRED")
		http.Error(w, err.Error(), http.StatusGone)
		return
	case errors.Is(err, errSnapshotBusy):
		w.Header().Set("X-TreeSync-Error", "SNAPSHOT_BUSY")
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	case errors.Is(err, engine.ErrSnapshotConfigChanged):
		w.Header().Set("X-TreeSync-Error", "SNAPSHOT_CONFIG_CHANGED")
		http.Error(w, err.Error(), http.StatusConflict)
		return
	case errors.Is(err, errSnapshotRule):
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	case errors.Is(err, errSnapshotCursor):
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	case errors.Is(err, errSnapshotPeer):
		w.Header().Set("X-TreeSync-Error", "SNAPSHOT_BOUNDARY_REQUIRED")
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	var peerErr *transport.PeerHTTPError
	if errors.As(err, &peerErr) && (strings.HasPrefix(peerErr.ErrorCode, "SNAPSHOT_") || transport.IsConfigStaleError(peerErr)) {
		w.Header().Set("X-TreeSync-Error", peerErr.ErrorCode)
		http.Error(w, peerErr.Body, peerErr.StatusCode)
		return
	}
	http.Error(w, err.Error(), http.StatusInternalServerError)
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
	if r.URL.Path == transport.OnlineSnapshotApplyPath && (req.Page == nil || req.Page.Boundary == nil) {
		writeSnapshotError(w, errSnapshotPeer)
		return
	}
	if !a.authorizeInbound(w, r, req.OriginNodeID, true) {
		return
	}
	n, err := a.Engine.ApplySnapshotPage(r.Context(), req.Page, req.OriginNodeID, req.OriginLevel)
	if err != nil {
		if !writeSyncCapacityUnavailable(w, err) {
			writeSnapshotError(w, err)
		}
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
	if cfg == nil || cfg.IsGraphMode() || cfg.Topology == nil {
		http.Error(w, "tree snapshot bootstrap is not supported in graph mode; use edge bootstrap", http.StatusBadRequest)
		return
	}
	src, ok := cfg.Topology.Get(req.SourceNodeID)
	if !ok {
		http.Error(w, "source node not found", http.StatusNotFound)
		return
	}
	n, err := a.BootstrapTableSnapshot(r.Context(), req.TableName, src)
	if err != nil {
		writeSnapshotError(w, err)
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
	if edgeID := strings.TrimSpace(r.URL.Query().Get("edge_id")); edgeID != "" {
		if cfg := a.Engine.Config(); cfg != nil && cfg.IsGraphMode() {
			if err := a.TriggerEdgeSync(r.Context(), edgeID); err != nil {
				if writeCaptureUnavailable(w, err) {
					return
				}
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			writeJSON(w, http.StatusOK, map[string]string{"status": "synced", "edge_id": edgeID})
			return
		}
	}
	if err := a.SyncOnce(r.Context()); err != nil {
		if writeCaptureUnavailable(w, err) {
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "synced"})
}

func (a *NodeAgent) handleRemoteProbePeer(w http.ResponseWriter, r *http.Request) {
	body, ok := a.readVerifiedBody(w, r)
	if !ok {
		return
	}
	var req transport.RemotePeerProbeRequest
	if err := json.Unmarshal(body, &req); err != nil || strings.TrimSpace(req.TargetNodeID) == "" {
		http.Error(w, "target_node_id is required", http.StatusBadRequest)
		return
	}
	cfg := a.Engine.Config()
	if cfg == nil || !cfg.IsGraphMode() || cfg.Graph == nil {
		http.Error(w, "node is not in graph mode", http.StatusBadRequest)
		return
	}
	me, _ := cfg.Graph.GetNode(a.Engine.NodeID())
	target, ok := cfg.Graph.GetNode(req.TargetNodeID)
	if !ok || target == nil {
		ep := strings.TrimSpace(req.TargetEndpoint)
		if ep == "" {
			writeJSON(w, http.StatusOK, transport.RemotePeerProbeResponse{
				Reachable: false,
				Error:     fmt.Sprintf("target node %q not found in local graph config", req.TargetNodeID),
			})
			return
		}
		// Strictly validate ad-hoc probe TargetEndpoint (http/https, non-empty hostname, valid port, no userinfo/query/fragment/non-root path)
		validEp := !strings.ContainsAny(ep, "?#")
		if validEp {
			u, uErr := url.Parse(ep)
			if uErr != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.Hostname() == "" ||
				u.User != nil || u.ForceQuery || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
				validEp = false
			} else if p := u.Port(); p != "" {
				if portNum, pErr := strconv.Atoi(p); pErr != nil || portNum < 1 || portNum > 65535 {
					validEp = false
				}
			}
		}
		if !validEp {
			http.Error(w, "invalid target_endpoint URL", http.StatusBadRequest)
			return
		}
		target = &topology.GraphNode{
			ID:       req.TargetNodeID,
			Endpoint: ep,
			Online:   true,
		}
	} else if !target.Online {
		writeJSON(w, http.StatusOK, transport.RemotePeerProbeResponse{
			Reachable: false,
			Error:     fmt.Sprintf("target node %q is paused (configured offline)", target.ID),
		})
		return
	}
	var edge *topology.SyncEdge
	viaBastion := false
	if req.EdgeID != "" {
		if e, exists := cfg.Graph.GetEdge(req.EdgeID); exists && e != nil {
			edge = e
			if e.TransportMode == topology.TransportSSHBastion && e.Bastion.Enabled {
				viaBastion = true
			}
		}
	}
	start := time.Now()
	_, err := a.Client.HealthGraph(r.Context(), cfg.Graph, edge, target, me)
	rtt := max(int64(1), time.Since(start).Milliseconds())
	if err != nil {
		writeJSON(w, http.StatusOK, transport.RemotePeerProbeResponse{
			Reachable:  false,
			ViaBastion: viaBastion,
			RTTMS:      rtt,
			Error:      err.Error(),
		})
		return
	}
	writeJSON(w, http.StatusOK, transport.RemotePeerProbeResponse{
		Reachable:  true,
		ViaBastion: viaBastion,
		RTTMS:      rtt,
	})
}

func writeEdgeOpError(w http.ResponseWriter, err error) {
	if err == nil {
		return
	}
	var ptl *transport.PayloadTooLargeError
	if errors.As(err, &ptl) {
		w.Header().Set("X-TreeSync-Error", "PAYLOAD_TOO_LARGE")
		if ptl.MaxBytes > 0 {
			w.Header().Set("X-TreeSync-Max-Body-Bytes", strconv.FormatInt(ptl.MaxBytes, 10))
		}
		http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
		return
	}
	lower := strings.ToLower(err.Error())
	switch {
	case errors.Is(err, storage.ErrRepairQuota):
		w.Header().Set("X-TreeSync-Error", "REPAIR_QUOTA_EXCEEDED")
		http.Error(w, err.Error(), http.StatusInsufficientStorage)
	case errors.Is(err, ErrSidecarCapacity) || storage.IsCapacityError(err):
		w.Header().Set("X-TreeSync-Error", "SIDECAR_CAPACITY")
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
	case errors.Is(err, storage.ErrLeaseFenced) || strings.Contains(lower, "concurrent audit limit"):
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
	case strings.Contains(lower, "already in progress"):
		http.Error(w, err.Error(), http.StatusConflict)
	case strings.Contains(lower, "not found"):
		http.Error(w, err.Error(), http.StatusNotFound)
	case strings.Contains(lower, "disabled") ||
		strings.Contains(lower, "only supports") ||
		strings.Contains(lower, "invalid") ||
		strings.Contains(lower, "no matching rule") ||
		strings.Contains(lower, "graph mode is not active") ||
		strings.Contains(lower, "required"):
		http.Error(w, err.Error(), http.StatusBadRequest)
	default:
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func (a *NodeAgent) handleRemoteEdgeCompare(w http.ResponseWriter, r *http.Request) {
	body, ok := a.readVerifiedBody(w, r)
	if !ok {
		return
	}
	var req struct {
		EdgeID    string `json:"edge_id"`
		TableName string `json:"table_name"`
	}
	if err := json.Unmarshal(body, &req); err != nil || strings.TrimSpace(req.EdgeID) == "" || strings.TrimSpace(req.TableName) == "" {
		http.Error(w, "edge_id and table_name are required", http.StatusBadRequest)
		return
	}
	rep, err := a.CompareEdge(r.Context(), req.EdgeID, req.TableName)
	if err != nil {
		writeEdgeOpError(w, err)
		return
	}
	writeJSONForReq(w, r, http.StatusOK, rep)
}

func (a *NodeAgent) handleRemoteEdgeRepair(w http.ResponseWriter, r *http.Request) {
	body, ok := a.readVerifiedBody(w, r)
	if !ok {
		return
	}
	var req struct {
		EdgeID      string                    `json:"edge_id"`
		TableName   string                    `json:"table_name"`
		RepairMode  model.ReconcileRepairMode `json:"repair_mode"`
		GapRecovery bool                      `json:"gap_recovery,omitempty"`
		Reverse     bool                      `json:"reverse,omitempty"`
		Phase       string                    `json:"phase,omitempty"`
	}
	if err := json.Unmarshal(body, &req); err != nil || strings.TrimSpace(req.EdgeID) == "" || strings.TrimSpace(req.TableName) == "" {
		http.Error(w, "edge_id and table_name are required", http.StatusBadRequest)
		return
	}
	rep, bd, err := a.RepairEdgeWithOptions(r.Context(), req.EdgeID, req.TableName, req.RepairMode, EdgeRepairOptions{
		GapRecovery: req.GapRecovery,
		Reverse:     req.Reverse,
		Phase:       req.Phase,
	})
	if err != nil {
		writeEdgeOpError(w, err)
		return
	}
	writeJSONForReq(w, r, http.StatusOK, map[string]any{"report": rep, "breakdown": bd})
}

func (a *NodeAgent) handleRemoteEdgeCheckpoint(w http.ResponseWriter, r *http.Request) {
	body, ok := a.readVerifiedBody(w, r)
	if !ok {
		return
	}
	var req struct {
		EdgeID    string `json:"edge_id"`
		Direction string `json:"direction"`
		Seq       int64  `json:"seq"`
		Force     bool   `json:"force,omitempty"`
	}
	if err := json.Unmarshal(body, &req); err != nil || strings.TrimSpace(req.EdgeID) == "" || strings.TrimSpace(req.Direction) == "" {
		http.Error(w, "edge_id and direction are required", http.StatusBadRequest)
		return
	}
	if req.Seq < 0 {
		http.Error(w, "seq must be non-negative", http.StatusBadRequest)
		return
	}
	cfg := a.Engine.Config()
	if cfg == nil || !cfg.IsGraphMode() || cfg.Graph == nil {
		http.Error(w, "node is not in graph mode", http.StatusBadRequest)
		return
	}
	if _, ok := cfg.Graph.GetEdge(req.EdgeID); !ok {
		http.Error(w, "edge not found", http.StatusNotFound)
		return
	}
	switch req.Direction {
	case "push", "pull", "pull_floor":
	default:
		http.Error(w, "invalid checkpoint direction", http.StatusBadRequest)
		return
	}
	ck := storage.EdgeCheckpointKey(req.EdgeID)
	if !req.Force {
		cur, err := a.Engine.DB().GetCheckpoint(r.Context(), ck, req.Direction)
		if err != nil {
			http.Error(w, fmt.Sprintf("read existing checkpoint: %v", err), http.StatusInternalServerError)
			return
		}
		if req.Seq <= cur {
			writeJSON(w, http.StatusOK, map[string]any{"status": "unchanged", "edge_id": req.EdgeID, "direction": req.Direction, "seq": cur})
			return
		}
	}
	if err := a.Engine.SetSyncCheckpoint(r.Context(), ck, req.Direction, req.Seq); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "updated", "edge_id": req.EdgeID, "direction": req.Direction, "seq": req.Seq})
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
	// (including incoming target tables on pure-sink nodes in Graph mode).
	rule, ok := a.Engine.GetRule(table)
	if !ok {
		if cfg := a.Engine.Config(); cfg != nil && cfg.IsGraphMode() && cfg.Graph != nil {
			for _, inView := range cfg.Graph.LogicalInEdges(a.Engine.NodeID()) {
				if inView.Edge == nil || !inView.Edge.Enabled {
					continue
				}
				eff := rules.ResolveEffectiveEdgeRules(inView.Edge, cfg.RuleTemplates, cfg.EdgeBindings)
				if er, matched := rules.MatchEdgeTargetRule(eff, table); matched && er != nil {
					resolvedPK := er.EffectiveTargetPKFor("")
					if resolvedPK == "" {
						if intro, has := a.Engine.DB().(storage.SchemaIntrospectAdapter); has {
							if pks, pErr := intro.GetTablePrimaryKeys(r.Context(), table); pErr == nil && len(pks) > 0 {
								resolvedPK = strings.Join(pks, ",")
							}
						}
					}
					rule = er.ToSyncRule(table, resolvedPK)
					ok = true
					break
				}
			}
		}
	}
	if !ok || rule == nil {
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
		a.writeBoundedJSONForReq(w, r, http.StatusOK, transport.RemoteTableRowsResponse{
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
	writeJSONBytesForReq(w, r, status, raw)
}

func writeJSONBytesForReq(w http.ResponseWriter, r *http.Request, status int, raw []byte) error {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if len(raw) > 1024 && r != nil && strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
		if gz, gzErr := transport.GzipCompress(raw); gzErr == nil && len(gz) < len(raw) {
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("Vary", "Accept-Encoding")
			w.WriteHeader(status)
			_, err := w.Write(gz)
			return err
		}
	}
	w.WriteHeader(status)
	_, err := w.Write(raw)
	return err
}
