package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/reconcile"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

// NodeAgent runs a full TreeSync node: local engine, Data Plane HTTP/WS endpoints,
// PeerClient (direct/SSH bastion/firewall-guarded), Reverse WS TunnelHub, and background sync loop.
type NodeAgent struct {
	Engine   *engine.NodeEngine
	Client   *transport.PeerClient
	Tunnel   *transport.TunnelHub
	secret   string
	interval time.Duration

	online atomic.Bool

	srv      *http.Server
	listener net.Listener
	addr     string

	stopOnce sync.Once
	stopCh   chan struct{}
	syncMu   sync.Mutex

	// Automatic crash detection for real multi-container / production failover bypass
	peerHealthMu sync.RWMutex
	peerFailures map[string]int
	peerOffline  map[string]bool
}

// NewNodeAgent initializes a NodeAgent around an existing NodeEngine.
func NewNodeAgent(eng *engine.NodeEngine, secret string, enforceFirewall bool, syncInterval time.Duration) *NodeAgent {
	if syncInterval <= 0 {
		syncInterval = 1200 * time.Millisecond
	}
	agent := &NodeAgent{
		Engine:       eng,
		Client:       transport.NewPeerClient(eng.NodeID(), secret, enforceFirewall),
		secret:       secret,
		interval:     syncInterval,
		stopCh:       make(chan struct{}),
		peerFailures: make(map[string]int),
		peerOffline:  make(map[string]bool),
	}
	agent.online.Store(true)
	agent.Tunnel = transport.NewTunnelHub(eng.NodeID(), secret, func(ctx context.Context, fromNodeID string, events []model.SyncEvent) (*model.PushResponse, error) {
		if !agent.online.Load() {
			return nil, fmt.Errorf("node %s is offline", eng.NodeID())
		}
		return eng.ApplyBatch(ctx, fromNodeID, events)
	})

	// Low-latency real-time push over active parent-initiated Reverse WS Tunnels
	eng.SetOnOutboxHook(func(evt model.SyncEvent) {
		if !agent.online.Load() {
			return
		}
		cfg := eng.Config()
		if cfg == nil || cfg.Topology == nil {
			return
		}
		targetScope := eng.ComputeEventTargetScope(evt)
		for _, neighbor := range cfg.Topology.NeighborsOf(eng.NodeID()) {
			if !neighbor.Online {
				continue
			}
			if rules.ShouldRouteToNeighbor(cfg.Topology, eng.NodeID(), neighbor.ID, evt.OriginNodeID, evt.ReceivedFrom, targetScope) {
				if agent.Tunnel.IsConnected(neighbor.ID) {
					agent.Tunnel.PushIfConnected(neighbor.ID, []model.SyncEvent{evt})
				}
			}
		}
	})

	return agent
}

// ListenAndServe starts the Data Plane HTTP/WS server on listenAddr (use "127.0.0.1:0" for ephemeral port).
func (a *NodeAgent) ListenAndServe(listenAddr string) (string, error) {
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return "", err
	}
	a.listener = ln
	a.addr = "http://" + ln.Addr().String()

	mux := http.NewServeMux()
	a.RegisterDataPlaneRoutes(mux)

	a.srv = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		_ = a.srv.Serve(ln)
	}()
	return a.addr, nil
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

func (a *NodeAgent) IsOnline() bool { return a.online.Load() }

// StartBackgroundLoop starts periodic SyncOnce cycles until Stop() is called.
func (a *NodeAgent) StartBackgroundLoop(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(a.interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-a.stopCh:
				return
			case <-ticker.C:
				if a.online.Load() {
					_ = a.SyncOnce(ctx)
				}
			}
		}
	}()
}

// Stop gracefully shuts down the background loop, tunnels, HTTP server, and SSH bastion clients.
func (a *NodeAgent) Stop() {
	a.stopOnce.Do(func() {
		close(a.stopCh)
		a.Tunnel.Close()
		a.Client.Close()
		if a.srv != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = a.srv.Shutdown(ctx)
			cancel()
		}
	})
}

// SyncOnce executes a full capture + asymmetric-network-compliant pull/push/failover sync cycle.
func (a *NodeAgent) SyncOnce(ctx context.Context) error {
	if !a.online.Load() {
		return nil
	}
	a.syncMu.Lock()
	defer a.syncMu.Unlock()

	if _, err := a.Engine.CaptureLocalChanges(ctx, 200); err != nil {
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

	// 1. Parent -> Direct Children (Parent initiates connection! Zero inbound ports on parent, zero bastion needed!)
	for _, child := range topo.ChildrenOf(me.ID) {
		if !child.Online {
			a.markPeerOffline(child.ID, true)
			continue
		}
		var syncErr error
		switch child.TransportMode {
		case topology.TransportReverseWSTunnel:
			// Parent dials Reverse WS Tunnel to child for sub-second duplex streaming
			_ = a.Tunnel.DialChild(ctx, child.ID, child.Endpoint)
			// Plus cursor-based pull/push catch-up for 100% zero-loss durability
			syncErr = a.syncWithPeer(ctx, topo, child, me)
		case topology.TransportParentPullPush, topology.TransportDirectPushPull, "":
			syncErr = a.syncWithPeer(ctx, topo, child, me)
		case topology.TransportSSHBastion:
			// Child dials parent via SSH bastion; parent still probes child health to detect crashes for failover!
			_, syncErr = a.Client.Health(ctx, topo, child, me)
		}
		a.recordPeerProbe(child.ID, syncErr)
	}

	// 2. Direct Failover Bypass (e.g. Group -> Station directly when Branch is OFFLINE or crashed!)
	effectiveTopo := a.effectiveTopology(topo)
	bypassTargets := effectiveTopo.FailoverBypassTargets(me.ID)
	for _, target := range bypassTargets {
		_ = a.syncWithPeer(ctx, effectiveTopo, target, me)
	}
	a.Engine.SetFailoverState(len(bypassTargets) > 0, "")

	// 3. Child -> Direct Parent (ONLY when allowed by TransportMode & firewall!)
	if parent := topo.ParentOf(me.ID); parent != nil && parent.Online {
		switch me.TransportMode {
		case topology.TransportDirectPushPull:
			// E.g. Station <-> Branch mutual direct access
			_ = a.syncWithPeer(ctx, topo, parent, me)
		case topology.TransportSSHBastion:
			// E.g. Branch -> Group via SSH jump host tunnel!
			if me.Bastion.Enabled {
				_ = a.syncWithPeer(ctx, topo, parent, me)
			}
		}
	}

	return nil
}

func (a *NodeAgent) recordPeerProbe(peerID string, err error) {
	a.peerHealthMu.Lock()
	defer a.peerHealthMu.Unlock()
	if err == nil {
		a.peerFailures[peerID] = 0
		a.peerOffline[peerID] = false
		return
	}
	a.peerFailures[peerID]++
	if a.peerFailures[peerID] >= 2 {
		a.peerOffline[peerID] = true
	}
}

func (a *NodeAgent) markPeerOffline(peerID string, offline bool) {
	a.peerHealthMu.Lock()
	defer a.peerHealthMu.Unlock()
	a.peerOffline[peerID] = offline
	if !offline {
		a.peerFailures[peerID] = 0
	}
}

// IsPeerDetectedOffline reports whether real network health probing detected peerID as unreachable/crashed.
func (a *NodeAgent) IsPeerDetectedOffline(peerID string) bool {
	a.peerHealthMu.RLock()
	defer a.peerHealthMu.RUnlock()
	return a.peerOffline[peerID]
}

func (a *NodeAgent) effectiveTopology(topo *topology.Topology) *topology.Topology {
	a.peerHealthMu.RLock()
	defer a.peerHealthMu.RUnlock()
	anyDown := false
	for _, down := range a.peerOffline {
		if down {
			anyDown = true
			break
		}
	}
	if !anyDown {
		return topo
	}
	cp := topo.Clone()
	for id, down := range a.peerOffline {
		if down {
			if n, ok := cp.Nodes[id]; ok {
				n.Online = false
			}
		}
	}
	return cp
}

func (a *NodeAgent) syncWithPeer(ctx context.Context, topo *topology.Topology, peer, local *topology.Node) error {
	var firstErr error
	// A. Pull events routed to us from peer
	pullCursor, _ := a.Engine.DB().GetCheckpoint(ctx, peer.ID, "pull")
	pullResp, err := a.Client.Pull(ctx, topo, peer, local, pullCursor, 200)
	if err != nil {
		firstErr = err
	} else if pullResp != nil {
		if len(pullResp.Events) > 0 {
			if _, applyErr := a.Engine.ApplyBatch(ctx, peer.ID, pullResp.Events); applyErr == nil {
				_ = a.Engine.DB().SetCheckpoint(ctx, peer.ID, "pull", pullResp.LastSeqID)
			}
		} else if pullResp.LastSeqID > pullCursor {
			_ = a.Engine.DB().SetCheckpoint(ctx, peer.ID, "pull", pullResp.LastSeqID)
		}
	}

	// B. Push events routed to peer from our local outbox
	pushCursor, _ := a.Engine.DB().GetCheckpoint(ctx, peer.ID, "push")
	outResp, err := a.Engine.PullForPeer(ctx, peer.ID, pushCursor, 200)
	if err == nil && outResp != nil {
		if len(outResp.Events) > 0 {
			if _, pushErr := a.Client.Push(ctx, topo, peer, local, outResp.Events); pushErr == nil {
				_ = a.Engine.DB().SetCheckpoint(ctx, peer.ID, "push", outResp.LastSeqID)
			} else if firstErr == nil {
				firstErr = pushErr
			}
		} else if outResp.LastSeqID > pushCursor {
			_ = a.Engine.DB().SetCheckpoint(ctx, peer.ID, "push", outResp.LastSeqID)
		}
	}
	return firstErr
}

// PropagateConfigDown pushes a new ClusterConfig from this node down to all reachable descendants.
func (a *NodeAgent) PropagateConfigDown(ctx context.Context, cfg *model.ClusterConfig) map[string]error {
	errs := make(map[string]error)
	if err := a.Engine.HotReloadConfig(ctx, cfg); err != nil {
		errs[a.Engine.NodeID()] = err
		return errs
	}
	me, ok := cfg.Topology.Get(a.Engine.NodeID())
	if !ok {
		return errs
	}
	for _, desc := range cfg.Topology.DescendantsOf(me.ID) {
		if !desc.Online || desc.Endpoint == "" {
			continue
		}
		if err := a.Client.PushConfig(ctx, cfg.Topology, desc, me, cfg); err != nil {
			errs[desc.ID] = err
		}
	}
	return errs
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
	for {
		page, err := reconcile.FetchScopedSnapshotPage(ctx, a.Engine.DB(), cfg.Topology, rule, targetNode.ID, afterPK, 200)
		if err != nil {
			return total, err
		}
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
	for {
		page, err := a.Client.FetchSnapshotPage(ctx, cfg.Topology, sourceNode, me, tableName, me.ID, afterPK, 200)
		if err != nil {
			return total, err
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

// CompareWithTarget runs 16-bucket Merkle consistency verification between this node (source) and targetNode.
func (a *NodeAgent) CompareWithTarget(ctx context.Context, tableName string, targetNode *topology.Node) (*model.AuditReport, error) {
	cfg := a.Engine.Config()
	if cfg == nil || cfg.Topology == nil {
		return nil, fmt.Errorf("missing cluster config")
	}
	rule, ok := a.Engine.GetRule(tableName)
	if !ok {
		return nil, fmt.Errorf("no sync rule for table %q", tableName)
	}
	me, _ := cfg.Topology.Get(a.Engine.NodeID())

	srcBuckets, srcRows, err := reconcile.ComputeScopedBuckets(ctx, a.Engine.DB(), cfg.Topology, rule, targetNode.ID, true)
	if err != nil {
		return nil, fmt.Errorf("compute source buckets: %w", err)
	}

	tgtResp, err := a.Client.FetchAuditBuckets(ctx, cfg.Topology, targetNode, me, transport.AuditBucketsRequest{
		TableName:        tableName,
		ScopeNodeID:      targetNode.ID,
		IncludeRowHashes: true,
	})
	if err != nil {
		return nil, fmt.Errorf("fetch target buckets from %s: %w", targetNode.ID, err)
	}

	return reconcile.CompareBuckets(a.Engine.NodeID(), targetNode.ID, tableName, srcBuckets, srcRows, tgtResp.Buckets, tgtResp.Rows), nil
}

// RepairTarget heals all missing, mismatched, and extra rows detected by CompareWithTarget on targetNode.
func (a *NodeAgent) RepairTarget(ctx context.Context, tableName string, targetNode *topology.Node) (*model.AuditReport, int, error) {
	report, err := a.CompareWithTarget(ctx, tableName, targetNode)
	if err != nil {
		return nil, 0, err
	}
	if report.Consistent {
		return report, 0, nil
	}
	cfg := a.Engine.Config()
	rule, _ := a.Engine.GetRule(tableName)
	me, _ := cfg.Topology.Get(a.Engine.NodeID())

	var repairEvents []model.SyncEvent
	for _, miss := range report.MissingOnTarget {
		repairEvents = append(repairEvents, model.SyncEvent{
			EventID:       uuid.NewString(),
			TableName:     tableName,
			Op:            model.OpRepairUpsert,
			PKColumn:      rule.PrimaryKey,
			PKValue:       miss.PKValue,
			OwnerNodeID:   rule.ResolveOwnerNode(miss.SourceRow),
			TargetNodes:   []string{targetNode.ID},
			OriginNodeID:  a.Engine.NodeID(),
			OriginLevel:   a.Engine.NodeLevel(),
			Hops:          []string{a.Engine.NodeID()},
			HLC:           a.Engine.Clock().Now(),
			AfterData:     miss.SourceRow,
			ConfigVersion: cfg.Version,
			CreatedAt:     time.Now(),
		})
	}
	for _, mism := range report.MismatchedRows {
		repairEvents = append(repairEvents, model.SyncEvent{
			EventID:       uuid.NewString(),
			TableName:     tableName,
			Op:            model.OpRepairUpsert,
			PKColumn:      rule.PrimaryKey,
			PKValue:       mism.PKValue,
			OwnerNodeID:   rule.ResolveOwnerNode(mism.SourceRow),
			TargetNodes:   []string{targetNode.ID},
			OriginNodeID:  a.Engine.NodeID(),
			OriginLevel:   a.Engine.NodeLevel(),
			Hops:          []string{a.Engine.NodeID()},
			HLC:           a.Engine.Clock().Now(),
			AfterData:     mism.SourceRow,
			ConfigVersion: cfg.Version,
			CreatedAt:     time.Now(),
		})
	}
	for _, extra := range report.ExtraOnTarget {
		repairEvents = append(repairEvents, model.SyncEvent{
			EventID:       uuid.NewString(),
			TableName:     tableName,
			Op:            model.OpRevokeDelete,
			PKColumn:      rule.PrimaryKey,
			PKValue:       extra.PKValue,
			TargetNodes:   []string{targetNode.ID},
			OriginNodeID:  a.Engine.NodeID(),
			OriginLevel:   a.Engine.NodeLevel(),
			Hops:          []string{a.Engine.NodeID()},
			HLC:           a.Engine.Clock().Now(),
			ConfigVersion: cfg.Version,
			CreatedAt:     time.Now(),
		})
	}

	if len(repairEvents) > 0 {
		if _, err := a.Client.Push(ctx, cfg.Topology, targetNode, me, repairEvents); err != nil {
			return report, 0, fmt.Errorf("push repair batch to %s: %w", targetNode.ID, err)
		}
	}

	// Re-verify post repair
	afterReport, err := a.CompareWithTarget(ctx, tableName, targetNode)
	if err != nil {
		return report, len(repairEvents), nil
	}
	return afterReport, len(repairEvents), nil
}

// RegisterDataPlaneRoutes registers all TreeSync node-to-node Data Plane HTTP/WS endpoints.
func (a *NodeAgent) RegisterDataPlaneRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/api/v1/sync/pull", a.guardOnline(a.handlePull))
	mux.HandleFunc("/api/v1/sync/push", a.guardOnline(a.handlePush))
	mux.HandleFunc("/api/v1/sync/tunnel", a.guardOnline(a.Tunnel.HandleAccept))
	mux.HandleFunc("/api/v1/sync/snapshot", a.guardOnline(a.handleSnapshot))
	mux.HandleFunc("/api/v1/sync/snapshot/apply", a.guardOnline(a.handleSnapshotApply))
	mux.HandleFunc("/api/v1/sync/snapshot/bootstrap", a.guardOnline(a.handleSnapshotBootstrap))
	mux.HandleFunc("/api/v1/sync/audit/buckets", a.guardOnline(a.handleAuditBuckets))
	mux.HandleFunc("/api/v1/sync/config/apply", a.guardOnline(a.handleApplyConfig))
	mux.HandleFunc("/api/v1/sync/health", a.guardOnline(a.handleHealth))
	mux.HandleFunc("/api/v1/sync/conflicts", a.guardOnline(a.handleRemoteListConflicts))
	mux.HandleFunc("/api/v1/sync/conflicts/resolve", a.guardOnline(a.handleRemoteResolveConflict))
	mux.HandleFunc("/api/v1/sync/dlq", a.guardOnline(a.handleRemoteListDLQ))
	mux.HandleFunc("/api/v1/sync/dlq/retry", a.guardOnline(a.handleRemoteRetryDLQ))
	mux.HandleFunc("/api/v1/sync/dlq/dismiss", a.guardOnline(a.handleRemoteDismissDLQ))
	mux.HandleFunc("/api/v1/sync/events", a.guardOnline(a.handleRemoteListEvents))
	mux.HandleFunc("/api/v1/sync/trigger", a.guardOnline(a.handleRemoteTriggerSync))
	mux.HandleFunc("/api/v1/sync/table/rows", a.guardOnline(a.handleRemoteTableRows))
}

func (a *NodeAgent) guardOnline(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !a.online.Load() {
			http.Error(w, "node offline", http.StatusServiceUnavailable)
			return
		}
		next(w, r)
	}
}

func (a *NodeAgent) handlePull(w http.ResponseWriter, r *http.Request) {
	if err := transport.VerifyRequest(r, a.secret, nil); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	forNode := r.URL.Query().Get("for_node")
	afterSeq, _ := strconv.ParseInt(r.URL.Query().Get("after_seq"), 10, 64)
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	resp, err := a.Engine.PullForPeer(r.Context(), forNode, afterSeq, limit)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (a *NodeAgent) handlePush(w http.ResponseWriter, r *http.Request) {
	body, err := transport.ReadMaybeGzip(r.Body, r.Header.Get("Content-Encoding"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := transport.VerifyRequest(r, a.secret, body); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	var req model.PushRequest
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	resp, err := a.Engine.ApplyBatch(r.Context(), req.FromNodeID, req.Events)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (a *NodeAgent) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	if err := transport.VerifyRequest(r, a.secret, nil); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	table := r.URL.Query().Get("table")
	forNode := r.URL.Query().Get("for_node")
	afterPK := r.URL.Query().Get("after_pk")
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))

	cfg := a.Engine.Config()
	rule, ok := a.Engine.GetRule(table)
	if !ok || cfg == nil {
		http.Error(w, "rule not found", http.StatusNotFound)
		return
	}
	page, err := reconcile.FetchScopedSnapshotPage(r.Context(), a.Engine.DB(), cfg.Topology, rule, forNode, afterPK, limit)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (a *NodeAgent) handleAuditBuckets(w http.ResponseWriter, r *http.Request) {
	body, err := transport.ReadMaybeGzip(r.Body, r.Header.Get("Content-Encoding"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := transport.VerifyRequest(r, a.secret, body); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	var req transport.AuditBucketsRequest
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	cfg := a.Engine.Config()
	rule, ok := a.Engine.GetRule(req.TableName)
	if !ok || cfg == nil {
		http.Error(w, "rule not found", http.StatusNotFound)
		return
	}
	buckets, rows, err := reconcile.ComputeScopedBuckets(r.Context(), a.Engine.DB(), cfg.Topology, rule, req.ScopeNodeID, req.IncludeRowHashes)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	resp := transport.AuditBucketsResponse{
		NodeID:  a.Engine.NodeID(),
		Buckets: buckets,
	}
	if req.IncludeRowHashes {
		resp.Rows = rows
	}
	writeJSON(w, http.StatusOK, resp)
}

func (a *NodeAgent) handleApplyConfig(w http.ResponseWriter, r *http.Request) {
	body, err := transport.ReadMaybeGzip(r.Body, r.Header.Get("Content-Encoding"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := transport.VerifyRequest(r, a.secret, body); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	var cfg model.ClusterConfig
	if err := json.Unmarshal(body, &cfg); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := a.Engine.HotReloadConfig(r.Context(), &cfg); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "reloaded", "version": cfg.Version})
}

func (a *NodeAgent) handleHealth(w http.ResponseWriter, r *http.Request) {
	if err := transport.VerifyRequest(r, a.secret, nil); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	writeJSON(w, http.StatusOK, a.Engine.RuntimeStats(r.Context()))
}

func (a *NodeAgent) handleSnapshotApply(w http.ResponseWriter, r *http.Request) {
	body, err := transport.ReadMaybeGzip(r.Body, r.Header.Get("Content-Encoding"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := transport.VerifyRequest(r, a.secret, body); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	var req transport.ApplySnapshotPageRequest
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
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
	body, err := transport.ReadMaybeGzip(r.Body, r.Header.Get("Content-Encoding"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := transport.VerifyRequest(r, a.secret, body); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	var req struct {
		TableName    string `json:"table_name"`
		SourceNodeID string `json:"source_node_id"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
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

func (a *NodeAgent) handleRemoteListConflicts(w http.ResponseWriter, r *http.Request) {
	if err := transport.VerifyRequest(r, a.secret, nil); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	list, err := a.Engine.DB().ListConflicts(r.Context(), r.URL.Query().Get("status"), 100)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"conflicts": list})
}

func (a *NodeAgent) handleRemoteResolveConflict(w http.ResponseWriter, r *http.Request) {
	body, err := transport.ReadMaybeGzip(r.Body, r.Header.Get("Content-Encoding"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := transport.VerifyRequest(r, a.secret, body); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	var req struct {
		ConflictID string         `json:"conflict_id"`
		Choice     string         `json:"choice"`
		CustomData map[string]any `json:"custom_data,omitempty"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	evt, err := a.Engine.ResolveManualConflict(r.Context(), req.ConflictID, req.Choice, req.CustomData)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "resolved", "event": evt})
}

func (a *NodeAgent) handleRemoteListDLQ(w http.ResponseWriter, r *http.Request) {
	if err := transport.VerifyRequest(r, a.secret, nil); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	list, err := a.Engine.DB().ListDLQ(r.Context(), r.URL.Query().Get("status"), 100)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": list})
}

func (a *NodeAgent) handleRemoteRetryDLQ(w http.ResponseWriter, r *http.Request) {
	body, err := transport.ReadMaybeGzip(r.Body, r.Header.Get("Content-Encoding"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := transport.VerifyRequest(r, a.secret, body); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	var req struct {
		DLQID string `json:"dlq_id"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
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
	body, err := transport.ReadMaybeGzip(r.Body, r.Header.Get("Content-Encoding"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := transport.VerifyRequest(r, a.secret, body); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	var req struct {
		DLQID string `json:"dlq_id"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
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
	if err := transport.VerifyRequest(r, a.secret, nil); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 {
		limit = 80
	}
	evts, err := a.Engine.DB().FetchRecentOutbox(r.Context(), limit)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": evts})
}

func (a *NodeAgent) handleRemoteTriggerSync(w http.ResponseWriter, r *http.Request) {
	if err := transport.VerifyRequest(r, a.secret, nil); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	if err := a.SyncOnce(r.Context()); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "synced"})
}

func (a *NodeAgent) handleRemoteTableRows(w http.ResponseWriter, r *http.Request) {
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
	pkCol := rule.PrimaryKey

	switch r.Method {
	case http.MethodGet:
		if err := transport.VerifyRequest(r, a.secret, nil); err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return
		}
		cols, _ := a.Engine.DB().GetTableColumns(r.Context(), table)
		rows, err := a.Engine.DB().QueryRows(r.Context(), table, pkCol, "", 200)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if rows == nil {
			rows = []map[string]any{}
		}
		writeJSON(w, http.StatusOK, transport.RemoteTableRowsResponse{
			NodeID:  a.Engine.NodeID(),
			Table:   table,
			PKCol:   pkCol,
			Columns: cols,
			Rows:    rows,
		})
	case http.MethodPost:
		body, err := transport.ReadMaybeGzip(r.Body, r.Header.Get("Content-Encoding"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := transport.VerifyRequest(r, a.secret, body); err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return
		}
		var row map[string]any
		if err := json.Unmarshal(body, &row); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := a.Engine.DB().DirectUpsertRow(r.Context(), table, pkCol, row); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_, _ = a.Engine.CaptureLocalChanges(r.Context(), 50)
		writeJSON(w, http.StatusOK, map[string]string{"status": "saved"})
	case http.MethodDelete:
		if err := transport.VerifyRequest(r, a.secret, nil); err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return
		}
		pk := r.URL.Query().Get("pk")
		if pk == "" {
			http.Error(w, "missing pk", http.StatusBadRequest)
			return
		}
		if err := a.Engine.DB().DirectDeleteRow(r.Context(), table, pkCol, pk); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_, _ = a.Engine.CaptureLocalChanges(r.Context(), 50)
		writeJSON(w, http.StatusOK, map[string]string{"status": "deleted"})
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
