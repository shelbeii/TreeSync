package transport

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/treesync/treesync/internal/model"
)

const (
	defaultTunnelPingInterval    = 20 * time.Second
	defaultTunnelPongWait        = 60 * time.Second
	defaultTunnelWriteWait       = 10 * time.Second
	defaultTunnelMaxMsgBytes     = 16 * 1024 * 1024 // 16MB per frame guard
	defaultTunnelMaxFrameBytes   = 4 * 1024 * 1024  // 4MB outbound frame budget (safe margin under 16MB read limit)
	defaultTunnelMaxPending      = 4096             // Bound pending real-time push queue to prevent OOM (cursor pull catches up!)
	defaultMicroBatchMaxEvents   = 200
	defaultMicroBatchFlushWindow = 10 * time.Millisecond
)

// TunnelMessage is the multiplexed JSON frame exchanged over a Reverse WebSocket Duplex Tunnel.
type TunnelMessage struct {
	Type       string            `json:"type"` // "push", "ack", "ping", "pong"
	FromNodeID string            `json:"from_node_id"`
	Events     []model.SyncEvent `json:"events,omitempty"`
	AckSeq     int64             `json:"ack_seq,omitempty"`
	AckSeqs    []int64           `json:"ack_seqs,omitempty"`
}

// TunnelApplyFunc is invoked when a node receives a real-time pushed batch over a Reverse WS tunnel.
type TunnelApplyFunc func(ctx context.Context, fromNodeID string, events []model.SyncEvent) (*model.PushResponse, error)

// TunnelAckFunc is optionally invoked when a peer acknowledges real-time pushed events.
type TunnelAckFunc func(peerID string, ackSeq int64)

// TunnelAckBatchFunc is invoked with the exact connection generation and list of applied SeqIDs confirmed by peerID.
type TunnelAckBatchFunc func(peerID string, connGen uint64, ackSeqs []int64)

// TunnelDisconnectFunc is invoked when a peer's WS tunnel closes so session-scoped ACK caches are invalidated.
type TunnelDisconnectFunc func(peerID string, connGen uint64)

// TunnelHub runs on every TreeSync node to accept parent-initiated Reverse WebSocket tunnels
// AND manage outbound parent -> child Reverse WebSocket tunnels with heartbeat keepalive & dead-peer detection.
type TunnelHub struct {
	localNodeID        string
	secret             string
	prevSecret         string
	verifyPeerIdentity bool
	applyFn            TunnelApplyFunc
	ackFn        TunnelAckFunc
	ackBatchFn   TunnelAckBatchFunc
	disconnectFn TunnelDisconnectFunc
	connGenSeq   atomic.Uint64

	pingInterval     time.Duration
	pongWait         time.Duration
	maxMsgBytes      int64
	microBatchMax    int
	microBatchWindow time.Duration
	maxPending       int
	tlsConfig        *tls.Config

	upgrader websocket.Upgrader

	mu       sync.RWMutex
	conns    map[string]*tunnelConn // peerNodeID -> active duplex WS connection
	dialing  map[string]*dialHandle // in-flight outbound dial deduplication & cancellation
	hubEpoch uint64                 // incremented on Close/Shutdown to invalidate racing in-flight dials
	closing  atomic.Bool
	wg       sync.WaitGroup

	acksReceived  atomic.Int64
	framesSent    atomic.Int64
	droppedEvents atomic.Int64
}

type dialHandle struct {
	cancel   context.CancelFunc
	canceled bool
}

type tunnelConn struct {
	peerID       string // Connection key: peerNodeID in Tree mode, "edge:<edgeID>" in Graph mode
	remoteNodeID string // Actual remote node ID
	edgeID       string // Optional graph SyncEdge ID
	connGen      uint64
	ws        *websocket.Conn
	wmu       sync.Mutex
	closeOnce sync.Once
	closed    chan struct{}
	ctx       context.Context
	cancel    context.CancelFunc
	applyCh   chan []model.SyncEvent
	pongCh    chan struct{}

	batchMu         sync.Mutex
	pending         []model.SyncEvent
	notify          chan struct{}
	pausedUntilSync atomic.Bool  // Set after queue saturation drop so later events never jump ahead of dropped FK/DDL predecessors
	pausedAtSeq     atomic.Int64 // Max dropped SeqID; ResumePushIfCaughtUp only unpauses once syncedSeq >= pausedAtSeq
	readLimit       atomic.Int64 // Pending SetReadLimit value applied exclusively inside readLoop (zero data race)
}

func (tc *tunnelConn) close() {
	tc.closeOnce.Do(func() {
		if tc.cancel != nil {
			tc.cancel()
		}
		close(tc.closed)
		if tc.ws != nil {
			_ = tc.ws.Close()
		}
	})
}

// closeGraceful stops accepting new reads/writes and closes the socket while keeping tc.ctx alive
// so an in-flight applyLoop DB batch commit can finish within the shutdown grace window.
func (tc *tunnelConn) closeGraceful() {
	tc.closeOnce.Do(func() {
		close(tc.closed)
		if tc.ws != nil {
			_ = tc.ws.Close()
		}
	})
}

func NewTunnelHub(localNodeID, secret string, applyFn TunnelApplyFunc) *TunnelHub {
	return &TunnelHub{
		localNodeID:      localNodeID,
		secret:           secret,
		applyFn:          applyFn,
		pingInterval:     defaultTunnelPingInterval,
		pongWait:         defaultTunnelPongWait,
		maxMsgBytes:      defaultTunnelMaxMsgBytes,
		microBatchMax:    defaultMicroBatchMaxEvents,
		microBatchWindow: defaultMicroBatchFlushWindow,
		maxPending:       defaultTunnelMaxPending,
		upgrader: websocket.Upgrader{
			CheckOrigin:       func(r *http.Request) bool { return true },
			EnableCompression: true,
		},
		conns:   make(map[string]*tunnelConn),
		dialing: make(map[string]*dialHandle),
	}
}

// SetMaxMsgBytes aligns the WebSocket maximum frame read limit with the configured HTTP max body size.
// Stores the new limit atomically on each connection so readLoop applies ws.SetReadLimit on its own goroutine
// without racing concurrent ReadMessage() calls!
func (h *TunnelHub) SetMaxMsgBytes(n int64) {
	if n <= 0 {
		return
	}
	h.mu.Lock()
	h.maxMsgBytes = n
	conns := make([]*tunnelConn, 0, len(h.conns))
	for _, tc := range h.conns {
		conns = append(conns, tc)
	}
	h.mu.Unlock()
	for _, tc := range conns {
		tc.readLimit.Store(n)
	}
}

// SetTLSConfig configures optional TLS/mTLS client certificates for outbound wss:// Reverse WS tunnels.
func (h *TunnelHub) SetTLSConfig(cfg *tls.Config) {
	h.mu.Lock()
	h.tlsConfig = cfg
	h.mu.Unlock()
}

// SetPreviousSecret configures an optional secondary HMAC secret accepted during rolling secret rotation.
func (h *TunnelHub) SetPreviousSecret(prev string) {
	h.mu.Lock()
	h.prevSecret = prev
	h.mu.Unlock()
}

// SetVerifyPeerIdentity toggles strict mTLS client cert CN/SAN == X-TreeSync-Node binding on inbound WS upgrades.
func (h *TunnelHub) SetVerifyPeerIdentity(enabled bool) {
	h.mu.Lock()
	h.verifyPeerIdentity = enabled
	h.mu.Unlock()
}

func (h *TunnelHub) authPolicy() ([]string, bool) {
	h.mu.RLock()
	prev := h.prevSecret
	verifyID := h.verifyPeerIdentity
	h.mu.RUnlock()
	if prev != "" {
		return []string{h.secret, prev}, verifyID
	}
	return []string{h.secret}, verifyID
}

// DroppedEvents returns cumulative outbound micro-batch events dropped due to queue saturation (recovered by pull cursor).
func (h *TunnelHub) DroppedEvents() int64 {
	return h.droppedEvents.Load()
}

// SetMicroBatch tunes WebSocket micro-batching aggregation thresholds (max events per frame & max linger window).
func (h *TunnelHub) SetMicroBatch(maxEvents int, window time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if maxEvents > 0 {
		h.microBatchMax = maxEvents
	}
	if window > 0 {
		h.microBatchWindow = window
	}
}

// FramesSent returns the total number of outbound WebSocket push frames transmitted by this hub.
func (h *TunnelHub) FramesSent() int64 {
	return h.framesSent.Load()
}

// SetHeartbeats tunes WebSocket Ping/Pong dead-peer detection intervals.
func (h *TunnelHub) SetHeartbeats(pingInterval, pongWait time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if pingInterval > 0 {
		h.pingInterval = pingInterval
	}
	if pongWait > 0 {
		h.pongWait = pongWait
	}
}

// ActiveCount returns the number of currently connected Reverse WS tunnel peers (O(1) fast-path guard).
func (h *TunnelHub) ActiveCount() int {
	h.mu.RLock()
	n := len(h.conns)
	h.mu.RUnlock()
	return n
}

// SetOnAck registers an optional callback invoked when a peer confirms receipt of pushed frames.
func (h *TunnelHub) SetOnAck(fn TunnelAckFunc) {
	h.mu.Lock()
	h.ackFn = fn
	h.mu.Unlock()
}

// SetOnAckBatch registers a callback receiving exact confirmed SeqIDs tagged with the WS session generation.
func (h *TunnelHub) SetOnAckBatch(fn TunnelAckBatchFunc) {
	h.mu.Lock()
	h.ackBatchFn = fn
	h.mu.Unlock()
}

// SetOnDisconnect registers a callback fired when a peer's WS tunnel terminates.
func (h *TunnelHub) SetOnDisconnect(fn TunnelDisconnectFunc) {
	h.mu.Lock()
	h.disconnectFn = fn
	h.mu.Unlock()
}

// PeerConnGen returns the active WS connection generation for peerID (0 if not connected).
func (h *TunnelHub) PeerConnGen(peerID string) uint64 {
	h.mu.RLock()
	tc := h.conns[peerID]
	h.mu.RUnlock()
	if tc == nil {
		return 0
	}
	select {
	case <-tc.closed:
		return 0
	default:
		return tc.connGen
	}
}

// AcksReceived returns the total number of tunnel ACK frames received from peers.
func (h *TunnelHub) AcksReceived() int64 {
	return h.acksReceived.Load()
}

// EdgeTunnelKey returns the TunnelHub connection key for an edge-scoped duplex WS tunnel.
func EdgeTunnelKey(edgeID string) string {
	return "edge:" + edgeID
}

// ClosePeer gracefully closes and removes a single active peer/edge tunnel connection (if present)
// and cancels any in-flight outbound dial for that key.
func (h *TunnelHub) ClosePeer(connKey string) {
	if h == nil || connKey == "" {
		return
	}
	h.mu.Lock()
	tc := h.conns[connKey]
	if tc != nil {
		delete(h.conns, connKey)
	}
	var dialCancel context.CancelFunc
	if dh := h.dialing[connKey]; dh != nil {
		dh.canceled = true
		dialCancel = dh.cancel
	}
	h.mu.Unlock()
	if dialCancel != nil {
		dialCancel()
	}
	if tc != nil {
		tc.close()
	}
}

// SyncActiveEdgeKeys closes any open graph edge tunnels ("edge:*") and cancels in-flight edge dials
// whose key is no longer present in activeEdgeKeys.
func (h *TunnelHub) SyncActiveEdgeKeys(activeEdgeKeys map[string]bool) {
	if h == nil {
		return
	}
	var stale []*tunnelConn
	var cancels []context.CancelFunc
	h.mu.Lock()
	for k, tc := range h.conns {
		if strings.HasPrefix(k, "edge:") && !activeEdgeKeys[k] {
			stale = append(stale, tc)
			delete(h.conns, k)
		}
	}
	for k, dh := range h.dialing {
		if strings.HasPrefix(k, "edge:") && !activeEdgeKeys[k] && dh != nil {
			dh.canceled = true
			if dh.cancel != nil {
				cancels = append(cancels, dh.cancel)
			}
		}
	}
	h.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	for _, tc := range stale {
		tc.close()
	}
}

// SyncActiveKeys closes ANY open WebSocket tunnel (both Tree peer keys and Graph "edge:*" keys)
// and cancels in-flight dials whose key is not present in activeKeys.
func (h *TunnelHub) SyncActiveKeys(activeKeys map[string]bool) {
	if h == nil {
		return
	}
	var stale []*tunnelConn
	var cancels []context.CancelFunc
	h.mu.Lock()
	for k, tc := range h.conns {
		if !activeKeys[k] {
			stale = append(stale, tc)
			delete(h.conns, k)
		}
	}
	for k, dh := range h.dialing {
		if !activeKeys[k] && dh != nil {
			dh.canceled = true
			if dh.cancel != nil {
				cancels = append(cancels, dh.cancel)
			}
		}
	}
	h.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	for _, tc := range stale {
		tc.close()
	}
}

// HandleAccept is the HTTP handler for GET /api/v1/sync/tunnel on a child or graph peer node.
// Supports optional `edge_id` query param for graph-mode per-edge duplex streams.
func (h *TunnelHub) HandleAccept(w http.ResponseWriter, r *http.Request) {
	peerID := r.URL.Query().Get("peer_id")
	edgeID := r.URL.Query().Get("edge_id")
	if peerID == "" {
		http.Error(w, "missing peer_id", http.StatusBadRequest)
		return
	}
	secrets, verifyID := h.authPolicy()
	if err := VerifyRequestWithSecrets(r, secrets, nil); err != nil {
		http.Error(w, "unauthorized: "+err.Error(), http.StatusUnauthorized)
		return
	}
	if verifyID {
		if err := VerifyPeerCertIdentity(r); err != nil {
			http.Error(w, "forbidden: "+err.Error(), http.StatusForbidden)
			return
		}
	}
	hasAnySecret := false
	for _, s := range secrets {
		if s != "" {
			hasAnySecret = true
			break
		}
	}
	if hasAnySecret || verifyID {
		if authNode := strings.TrimSpace(r.Header.Get(HeaderNodeID)); authNode != "" && !strings.EqualFold(authNode, peerID) {
			http.Error(w, "forbidden: peer_id does not match authenticated X-TreeSync-Node", http.StatusForbidden)
			return
		}
	}
	if h.closing.Load() {
		http.Error(w, "node shutting down", http.StatusServiceUnavailable)
		return
	}
	ws, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	connKey := peerID
	if edgeID != "" {
		connKey = EdgeTunnelKey(edgeID)
	}
	if !h.registerAndStartWithEdge(connKey, peerID, edgeID, ws) {
		_ = ws.Close()
	}
}

// DialChild initiates a Reverse WebSocket Tunnel from parent -> child.
func (h *TunnelHub) DialChild(ctx context.Context, childID, childEndpoint string) error {
	return h.dialPeerInternal(ctx, childID, childID, "", childEndpoint)
}

// DialPeerForEdge initiates an edge-scoped duplex WebSocket tunnel to peerEndpoint.
func (h *TunnelHub) DialPeerForEdge(ctx context.Context, edgeID, peerID, peerEndpoint string) error {
	return h.dialPeerInternal(ctx, EdgeTunnelKey(edgeID), peerID, edgeID, peerEndpoint)
}

func (h *TunnelHub) dialPeerInternal(ctx context.Context, connKey, remoteNodeID, edgeID, peerEndpoint string) error {
	if h.closing.Load() {
		return fmt.Errorf("tunnel hub shutting down")
	}
	h.mu.Lock()
	if existing, ok := h.conns[connKey]; ok {
		select {
		case <-existing.closed:
		default:
			h.mu.Unlock()
			return nil // already connected
		}
	}
	if _, inFlight := h.dialing[connKey]; inFlight {
		h.mu.Unlock()
		return nil // another goroutine is already dialing this peer/edge
	}
	if h.dialing == nil {
		h.dialing = make(map[string]*dialHandle)
	}
	dialCtx, dialCancel := context.WithCancel(ctx)
	dh := &dialHandle{cancel: dialCancel}
	h.dialing[connKey] = dh
	dialEpoch := h.hubEpoch
	var tlsCfg *tls.Config
	if h.tlsConfig != nil {
		tlsCfg = h.tlsConfig.Clone()
	}
	h.mu.Unlock()
	defer func() {
		dialCancel()
		h.mu.Lock()
		if h.dialing[connKey] == dh {
			delete(h.dialing, connKey)
		}
		h.mu.Unlock()
	}()

	parsedEP, err := url.Parse(strings.TrimSpace(peerEndpoint))
	if err != nil {
		return fmt.Errorf("invalid reverse ws endpoint %q: %w", peerEndpoint, err)
	}
	switch strings.ToLower(parsedEP.Scheme) {
	case "https", "wss":
		parsedEP.Scheme = "wss"
	case "http", "ws":
		parsedEP.Scheme = "ws"
	default:
		return fmt.Errorf("unsupported reverse ws endpoint scheme %q", parsedEP.Scheme)
	}
	parsedEP.Path = strings.TrimRight(parsedEP.Path, "/") + "/api/v1/sync/tunnel"
	q := url.Values{}
	q.Set("peer_id", h.localNodeID)
	if edgeID != "" {
		q.Set("edge_id", edgeID)
	}
	parsedEP.RawQuery = q.Encode()
	wsURL := parsedEP.String()

	req, err := http.NewRequestWithContext(dialCtx, http.MethodGet, wsURL, nil)
	if err != nil {
		return err
	}
	SignRequest(req, h.secret, h.localNodeID, nil)

	dialer := websocket.Dialer{
		Proxy:             http.ProxyFromEnvironment,
		HandshakeTimeout:  4 * time.Second,
		TLSClientConfig:   tlsCfg,
		EnableCompression: true,
	}
	ws, resp, err := dialer.DialContext(dialCtx, wsURL, req.Header)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		return fmt.Errorf("dial reverse ws tunnel to %s: %w", connKey, err)
	}
	if !h.registerAndStartWithCheck(connKey, remoteNodeID, edgeID, ws, func() bool {
		return !dh.canceled && h.hubEpoch == dialEpoch
	}) {
		_ = ws.Close()
		return fmt.Errorf("tunnel dial for %s cancelled during hub transition", connKey)
	}
	return nil
}

func (h *TunnelHub) registerAndStart(peerID string, ws *websocket.Conn) bool {
	return h.registerAndStartWithEdge(peerID, peerID, "", ws)
}

func (h *TunnelHub) registerAndStartWithEdge(connKey, remoteNodeID, edgeID string, ws *websocket.Conn) bool {
	return h.registerAndStartWithCheck(connKey, remoteNodeID, edgeID, ws, nil)
}

func (h *TunnelHub) registerAndStartWithCheck(connKey, remoteNodeID, edgeID string, ws *websocket.Conn, allowLocked func() bool) bool {
	h.mu.Lock()
	if h.closing.Load() || (allowLocked != nil && !allowLocked()) {
		h.mu.Unlock()
		return false
	}
	pongWait := h.pongWait
	if pongWait <= 0 {
		pongWait = defaultTunnelPongWait
	}
	maxMsgBytes := h.maxMsgBytes
	if maxMsgBytes <= 0 {
		maxMsgBytes = defaultTunnelMaxMsgBytes
	}

	connCtx, connCancel := context.WithCancel(context.Background())
	tc := &tunnelConn{
		peerID:       connKey,
		remoteNodeID: remoteNodeID,
		edgeID:       edgeID,
		connGen:      h.connGenSeq.Add(1),
		ws:           ws,
		closed:       make(chan struct{}),
		ctx:          connCtx,
		cancel:       connCancel,
		applyCh:      make(chan []model.SyncEvent, 8),
		pongCh:       make(chan struct{}, 1),
		notify:       make(chan struct{}, 1),
	}
	ws.SetReadLimit(maxMsgBytes)
	_ = ws.SetReadDeadline(time.Now().Add(pongWait))
	ws.SetPongHandler(func(string) error {
		return ws.SetReadDeadline(time.Now().Add(pongWait))
	})
	ws.SetPingHandler(func(appData string) error {
		_ = ws.SetReadDeadline(time.Now().Add(pongWait))
		// gorilla/websocket WriteControl is explicitly concurrency-safe; never acquire tc.wmu here
		// so a slow outbound data frame in flushLoop cannot stall control-frame Pong responses.
		return ws.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(defaultTunnelWriteWait))
	})

	old := h.conns[connKey]
	h.conns[connKey] = tc
	h.wg.Add(4)
	h.mu.Unlock()

	if old != nil {
		old.close()
	}

	go func() { defer h.wg.Done(); h.pingLoop(tc) }()
	go func() { defer h.wg.Done(); h.flushLoop(tc) }()
	go func() { defer h.wg.Done(); h.applyLoop(tc) }()
	go func() { defer h.wg.Done(); h.readLoop(tc) }()
	return true
}

func (h *TunnelHub) pingLoop(tc *tunnelConn) {
	h.mu.RLock()
	pingInterval := h.pingInterval
	h.mu.RUnlock()
	if pingInterval <= 0 {
		pingInterval = defaultTunnelPingInterval
	}
	ticker := time.NewTicker(pingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-tc.closed:
			return
		case <-tc.pongCh:
			if err := h.sendFrame(tc, TunnelMessage{Type: "pong", FromNodeID: h.localNodeID}); err != nil {
				tc.close()
				return
			}
		case <-ticker.C:
			// WriteControl is concurrency-safe in gorilla/websocket (no tc.wmu needed).
			err := tc.ws.WriteControl(websocket.PingMessage, []byte("ts-ping"), time.Now().Add(defaultTunnelWriteWait))
			if err != nil {
				tc.close()
				return
			}
		}
	}
}

func (h *TunnelHub) applyLoop(tc *tunnelConn) {
	defer func() {
		if rec := recover(); rec != nil {
			log.Printf("[TreeSync Tunnel] recovered panic in applyLoop(peer=%s): %v", tc.peerID, rec)
		}
	}()
	for {
		// Prioritized shutdown check so closeGraceful() never starts new 20s DB commits from buffered applyCh.
		select {
		case <-tc.closed:
			return
		default:
		}
		select {
		case <-tc.closed:
			return
		case events := <-tc.applyCh:
			select {
			case <-tc.closed:
				return
			default:
			}
			if h.applyFn == nil || len(events) == 0 {
				continue
			}
			fromID := tc.remoteNodeID
			if fromID == "" {
				fromID = tc.peerID
			}
			if tc.edgeID != "" {
				// Reject cross-edge spoofing on edge-scoped tunnels; stamp tc.edgeID unconditionally.
				for i := range events {
					if events[i].EdgeID != "" && events[i].EdgeID != tc.edgeID {
						log.Printf("[TreeSync Tunnel] peer=%s rejected spoofed EdgeID %q on edge tunnel %q", tc.peerID, events[i].EdgeID, tc.edgeID)
						tc.close()
						return
					}
					events[i].EdgeID = tc.edgeID
				}
			}
			applyCtx, cancel := context.WithTimeout(tc.ctx, 20*time.Second)
			_, applyErr := h.applyFn(applyCtx, fromID, events)
			cancel()
			// Only acknowledge frames that applied cleanly; on apply failure close this WS session
			// immediately so later frames already queued in applyCh are NEVER applied out-of-order!
			// Exception: ConfigStaleError defers unacknowledged future-version frames while preserving
			// the tunnel (and durable cursor) until HTTP config propagation catches up (doc10 contract).
			if applyErr != nil {
				if IsConfigStaleError(applyErr) {
					log.Printf("[TreeSync Tunnel] peer=%s frame deferred until config catches up: %v", tc.peerID, applyErr)
					continue
				}
				log.Printf("[TreeSync Tunnel] peer=%s apply error (closing tunnel to preserve strict causal order): %v", tc.peerID, applyErr)
				tc.close()
				return
			}
			var maxSeq int64
			ackSeqs := make([]int64, 0, len(events))
			for _, e := range events {
				if e.SeqID > 0 {
					ackSeqs = append(ackSeqs, e.SeqID)
					if e.SeqID > maxSeq {
						maxSeq = e.SeqID
					}
				}
			}
			if err := h.sendFrame(tc, TunnelMessage{
				Type:       "ack",
				FromNodeID: h.localNodeID,
				AckSeq:     maxSeq,
				AckSeqs:    ackSeqs,
			}); err != nil {
				tc.close()
				return
			}
		}
	}
}

func (h *TunnelHub) readLoop(tc *tunnelConn) {
	defer func() {
		if rec := recover(); rec != nil {
			log.Printf("[TreeSync Tunnel] recovered panic in readLoop(peer=%s): %v", tc.peerID, rec)
		}
		tc.close()
		h.mu.Lock()
		if cur, ok := h.conns[tc.peerID]; ok && cur == tc {
			delete(h.conns, tc.peerID)
		}
		discFn := h.disconnectFn
		h.mu.Unlock()
		if discFn != nil {
			discFn(tc.peerID, tc.connGen)
		}
	}()

	h.mu.RLock()
	pongWait := h.pongWait
	h.mu.RUnlock()
	if pongWait <= 0 {
		pongWait = defaultTunnelPongWait
	}

	var appliedReadLimit int64
	for {
		if wantLimit := tc.readLimit.Load(); wantLimit > 0 && wantLimit != appliedReadLimit {
			tc.ws.SetReadLimit(wantLimit)
			appliedReadLimit = wantLimit
		}
		effectiveLimit := appliedReadLimit
		if effectiveLimit <= 0 {
			h.mu.RLock()
			effectiveLimit = h.maxMsgBytes
			h.mu.RUnlock()
			if effectiveLimit <= 0 {
				effectiveLimit = defaultTunnelMaxMsgBytes
			}
		}
		// Enforce effectiveLimit on DECOMPRESSED message bytes too so RFC 7692 permessage-deflate
		// bombs cannot expand a small compressed frame into gigabytes in RAM!
		_, reader, err := tc.ws.NextReader()
		if err != nil {
			return
		}
		data, err := io.ReadAll(io.LimitReader(reader, effectiveLimit+1))
		if err != nil {
			return
		}
		if int64(len(data)) > effectiveLimit {
			tc.wmu.Lock()
			_ = tc.ws.SetWriteDeadline(time.Now().Add(defaultTunnelWriteWait))
			_ = tc.ws.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseMessageTooBig, "message exceeds max decompressed size"))
			tc.wmu.Unlock()
			return
		}
		_ = tc.ws.SetReadDeadline(time.Now().Add(pongWait))

		var msg TunnelMessage
		if err := model.DecodeJSONPreserveNumbers(data, &msg); err != nil {
			continue
		}
		for i := range msg.Events {
			model.NormalizeJSONMap(msg.Events[i].BeforeData)
			model.NormalizeJSONMap(msg.Events[i].AfterData)
		}
		switch msg.Type {
		case "push":
			if h.applyFn != nil && len(msg.Events) > 0 {
				// Non-blocking dispatch: if applyCh is saturated during a DB spike, close this WS session
				// rather than dropping Frame N and applying Frame N+1 out-of-order (which causes FK/DDL DLQ).
				// HTTP cursor pull drains strictly in order and parent reconnects the tunnel on next cycle.
				select {
				case tc.applyCh <- msg.Events:
				default:
					h.droppedEvents.Add(int64(len(msg.Events)))
					tc.close()
					return
				}
			}
		case "ack":
			h.acksReceived.Add(1)
			h.mu.RLock()
			fn := h.ackFn
			batchFn := h.ackBatchFn
			h.mu.RUnlock()
			if fn != nil && msg.AckSeq > 0 {
				fn(tc.peerID, msg.AckSeq)
			}
			if batchFn != nil {
				seqs := msg.AckSeqs
				if len(seqs) == 0 && msg.AckSeq > 0 {
					seqs = []int64{msg.AckSeq}
				}
				if len(seqs) > 0 {
					batchFn(tc.peerID, tc.connGen, seqs)
				}
			}
		case "ping":
			select {
			case tc.pongCh <- struct{}{}:
			default:
			}
		case "pong":
			// ReadDeadline already refreshed above
		}
	}
}

func (h *TunnelHub) sendFrame(tc *tunnelConn, msg TunnelMessage) error {
	tc.wmu.Lock()
	defer tc.wmu.Unlock()
	_ = tc.ws.SetWriteDeadline(time.Now().Add(defaultTunnelWriteWait))
	err := tc.ws.WriteJSON(msg)
	if err == nil && msg.Type == "push" {
		h.framesSent.Add(1)
	}
	return err
}

func (h *TunnelHub) sendRawPushFrame(tc *tunnelConn, payload []byte) error {
	tc.wmu.Lock()
	defer tc.wmu.Unlock()
	select {
	case <-tc.closed:
		return fmt.Errorf("tunnel closed")
	default:
	}
	_ = tc.ws.SetWriteDeadline(time.Now().Add(defaultTunnelWriteWait))
	err := tc.ws.WriteMessage(websocket.TextMessage, payload)
	if err == nil {
		h.framesSent.Add(1)
	}
	return err
}

func buildRawPushFramePrefix(fromNodeID string) []byte {
	nodeJSON, _ := json.Marshal(fromNodeID)
	buf := make([]byte, 0, len(nodeJSON)+40)
	buf = append(buf, `{"type":"push","from_node_id":`...)
	buf = append(buf, nodeJSON...)
	buf = append(buf, `,"events":[`...)
	return buf
}

func estimateValueJSONBytes(v any, depth int) int {
	if v == nil || depth > 8 {
		return 8
	}
	switch x := v.(type) {
	case string:
		return len(x) + 4
	case []byte:
		return (len(x)*4)/3 + 8
	case map[string]any:
		n := 2
		for k, val := range x {
			n += len(k) + 4 + estimateValueJSONBytes(val, depth+1)
		}
		return n
	case []any:
		n := 2
		for _, elem := range x {
			n += 1 + estimateValueJSONBytes(elem, depth+1)
		}
		return n
	case json.Number:
		return len(x) + 2
	default:
		return 20
	}
}

func estimateEventJSONBytes(e model.SyncEvent) int {
	// Approximate JSON wire size so large BLOB/TEXT/JSON rows split frames cleanly under maxMsgBytes.
	size := 256 + len(e.TableName) + len(e.PKValue) + len(e.EventID) + len(e.EdgeID)
	size += estimateValueJSONBytes(e.AfterData, 0)
	size += estimateValueJSONBytes(e.BeforeData, 0)
	return size
}

func (h *TunnelHub) flushLoop(tc *tunnelConn) {
	h.mu.RLock()
	maxEvents := h.microBatchMax
	window := h.microBatchWindow
	maxMsg := h.maxMsgBytes
	h.mu.RUnlock()
	if maxEvents <= 0 {
		maxEvents = defaultMicroBatchMaxEvents
	}
	if window <= 0 {
		window = defaultMicroBatchFlushWindow
	}
	if maxMsg <= 0 {
		maxMsg = defaultTunnelMaxMsgBytes
	}
	frameBudget := defaultTunnelMaxFrameBytes
	if half := int(maxMsg / 2); half > 0 && half < frameBudget {
		frameBudget = half
	}

	flush := func() bool {
		tc.batchMu.Lock()
		if len(tc.pending) == 0 {
			tc.batchMu.Unlock()
			return true
		}
		// Any events remaining in tc.pending are guaranteed to be a contiguous pre-gap prefix:
		// once pausedUntilSync becomes true, EnqueuePush never appends post-gap events, and
		// oversize detection below atomically drains tc.pending under batchMu.
		batch := tc.pending
		tc.pending = nil
		tc.batchMu.Unlock()

		// Dynamically observe runtime SetMaxMsgBytes changes on live connections.
		curMaxMsg := tc.readLimit.Load()
		if curMaxMsg <= 0 {
			curMaxMsg = maxMsg
		}
		curFrameBudget := frameBudget
		if half := int(curMaxMsg / 2); half > 0 && half < curFrameBudget {
			curFrameBudget = half
		}

		// Pre-marshal each event ONCE to exact wire JSON bytes so deeply nested/escaped payloads
		// NEVER under-estimate and trigger CloseMessageTooBig thrashing (and avoid double marshaling!).
		prefix := buildRawPushFramePrefix(h.localNodeID)
		const suffixLen = 2 // "]}"
		encoded := make([][]byte, len(batch))
		for i := range batch {
			raw, mErr := json.Marshal(batch[i])
			if mErr != nil {
				tc.close()
				return false
			}
			encoded[i] = raw
		}

		start := 0
		for start < len(batch) {
			end := start
			frameLen := len(prefix) + suffixLen
			for end < len(batch) && (end-start) < maxEvents {
				add := len(encoded[end])
				if end > start {
					add++ // comma separator
				}
				if end > start && (frameLen+add > curFrameBudget || int64(frameLen+add) > curMaxMsg) {
					break
				}
				frameLen += add
				end++
			}
			// Guard against a single oversized event (> curMaxMsg) thrashing the WS connection:
			// pause real-time push from this SeqID onward AND atomically drain any concurrently
			// buffered post-oversize tc.pending events so they cannot be sent out-of-order later!
			if int64(frameLen) > curMaxMsg {
				var maxSeq int64
				for i := start; i < len(batch); i++ {
					if batch[i].SeqID > maxSeq {
						maxSeq = batch[i].SeqID
					}
				}
				tc.batchMu.Lock()
				tc.pausedUntilSync.Store(true)
				extraDropped := len(tc.pending)
				for _, e := range tc.pending {
					if e.SeqID > maxSeq {
						maxSeq = e.SeqID
					}
				}
				tc.pending = nil
				if maxSeq > tc.pausedAtSeq.Load() {
					tc.pausedAtSeq.Store(maxSeq)
				}
				tc.batchMu.Unlock()
				h.droppedEvents.Add(int64(len(batch)-start) + int64(extraDropped))
				return true
			}
			buf := make([]byte, 0, frameLen)
			buf = append(buf, prefix...)
			for i := start; i < end; i++ {
				if i > start {
					buf = append(buf, ',')
				}
				buf = append(buf, encoded[i]...)
			}
			buf = append(buf, ']', '}')
			if err := h.sendRawPushFrame(tc, buf); err != nil {
				tc.close()
				return false
			}
			start = end
		}
		return true
	}

	for {
		select {
		case <-tc.closed:
			return
		case <-tc.notify:
			// Check if already at/above threshold -> flush immediately; otherwise coalesce for `window`.
			tc.batchMu.Lock()
			immediate := len(tc.pending) >= maxEvents
			tc.batchMu.Unlock()
			if immediate {
				if !flush() {
					return
				}
				continue
			}
			timer := time.NewTimer(window)
			for {
				select {
				case <-tc.closed:
					timer.Stop()
					return
				case <-timer.C:
					if !flush() {
						return
					}
					goto nextCycle
				case <-tc.notify:
					tc.batchMu.Lock()
					ready := len(tc.pending) >= maxEvents
					tc.batchMu.Unlock()
					if ready {
						if !timer.Stop() {
							select {
							case <-timer.C:
							default:
							}
						}
						if !flush() {
							return
						}
						goto nextCycle
					}
				}
			}
		nextCycle:
		}
	}
}

// IsPushPaused reports whether real-time WS push for peerID is paused awaiting HTTP cursor catch-up.
func (h *TunnelHub) IsPushPaused(peerID string) bool {
	h.mu.RLock()
	tc := h.conns[peerID]
	h.mu.RUnlock()
	return tc != nil && tc.pausedUntilSync.Load()
}

// ResumePush unconditionally clears the out-of-order pause flag for peerID.
func (h *TunnelHub) ResumePush(peerID string) {
	h.mu.RLock()
	tc := h.conns[peerID]
	h.mu.RUnlock()
	if tc != nil {
		tc.batchMu.Lock()
		tc.pausedUntilSync.Store(false)
		tc.pausedAtSeq.Store(0)
		tc.batchMu.Unlock()
	}
}

// ResumePushIfCaughtUp clears the out-of-order pause flag for peerID ONLY once HTTP cursor sync
// has confirmed all outbox events up through at least the highest SeqID dropped during saturation.
func (h *TunnelHub) ResumePushIfCaughtUp(peerID string, syncedSeq int64) {
	h.mu.RLock()
	tc := h.conns[peerID]
	h.mu.RUnlock()
	if tc == nil || !tc.pausedUntilSync.Load() {
		return
	}
	tc.batchMu.Lock()
	if tc.pausedUntilSync.Load() && syncedSeq >= tc.pausedAtSeq.Load() {
		tc.pausedUntilSync.Store(false)
		tc.pausedAtSeq.Store(0)
	}
	tc.batchMu.Unlock()
}

// EnqueuePush buffers an outbound event into the peer's WebSocket micro-batcher (coalescing up to 200 events
// or 10ms into a single frame to eliminate frame storms and unlock receiver Batch-TX throughput).
func (h *TunnelHub) EnqueuePush(peerID string, events ...model.SyncEvent) bool {
	if len(events) == 0 {
		return false
	}
	h.mu.RLock()
	tc, ok := h.conns[peerID]
	h.mu.RUnlock()
	if !ok {
		return false
	}
	select {
	case <-tc.closed:
		return false
	default:
	}

	recordPausedSeq := func(evts []model.SyncEvent) {
		var maxSeq int64
		for i := range evts {
			if evts[i].SeqID > maxSeq {
				maxSeq = evts[i].SeqID
			}
		}
		if maxSeq > tc.pausedAtSeq.Load() {
			tc.pausedAtSeq.Store(maxSeq)
		}
	}

	tc.batchMu.Lock()
	// Check pausedUntilSync INSIDE batchMu to eliminate TOCTOU race with concurrent saturation/flush!
	if tc.pausedUntilSync.Load() {
		recordPausedSeq(events)
		tc.batchMu.Unlock()
		h.droppedEvents.Add(int64(len(events)))
		return false
	}
	maxPend := h.maxPending
	if maxPend <= 0 {
		maxPend = defaultTunnelMaxPending
	}
	if len(tc.pending)+len(events) > maxPend {
		tc.pausedUntilSync.Store(true)
		avail := maxPend - len(tc.pending)
		if avail <= 0 {
			recordPausedSeq(events)
			tc.batchMu.Unlock()
			h.droppedEvents.Add(int64(len(events)))
			return false
		}
		recordPausedSeq(events[avail:])
		h.droppedEvents.Add(int64(len(events) - avail))
		events = events[:avail]
	}
	tc.pending = append(tc.pending, events...)
	tc.batchMu.Unlock()

	select {
	case tc.notify <- struct{}{}:
	default:
	}
	return true
}

// PushIfConnected pushes events instantaneously over an active Reverse WS tunnel if one exists for peerID.
func (h *TunnelHub) PushIfConnected(peerID string, events []model.SyncEvent) bool {
	if len(events) == 0 {
		return false
	}
	h.mu.RLock()
	tc, ok := h.conns[peerID]
	h.mu.RUnlock()
	if !ok {
		return false
	}
	if err := h.sendFrame(tc, TunnelMessage{
		Type:       "push",
		FromNodeID: h.localNodeID,
		Events:     events,
	}); err != nil {
		tc.close()
		return false
	}
	return true
}

// IsConnected reports whether an active Reverse WS tunnel exists for peerID.
func (h *TunnelHub) IsConnected(peerID string) bool {
	h.mu.RLock()
	tc, ok := h.conns[peerID]
	h.mu.RUnlock()
	if !ok {
		return false
	}
	select {
	case <-tc.closed:
		return false
	default:
		return true
	}
}

// Close closes all active WebSocket tunnels and cancels all in-flight dials cleanly while allowing
// future reconnections (e.g. when a node transitions offline -> online or standby -> leader).
func (h *TunnelHub) Close() {
	h.mu.Lock()
	h.hubEpoch++
	toClose := make([]*tunnelConn, 0, len(h.conns))
	for id, tc := range h.conns {
		toClose = append(toClose, tc)
		delete(h.conns, id)
	}
	cancels := make([]context.CancelFunc, 0, len(h.dialing))
	for _, dh := range h.dialing {
		if dh != nil {
			dh.canceled = true
			if dh.cancel != nil {
				cancels = append(cancels, dh.cancel)
			}
		}
	}
	h.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	for _, tc := range toClose {
		tc.close()
	}
}

// Shutdown permanently stops accepting new WebSocket tunnels, closes active connections,
// cancels in-flight dials, and waits up to timeout for all readLoop/applyLoop/flushLoop/pingLoop goroutines to exit cleanly.
// Returns true if every tunnel goroutine drained within timeout.
func (h *TunnelHub) Shutdown(timeout time.Duration) bool {
	h.mu.Lock()
	h.closing.Store(true)
	h.hubEpoch++
	toClose := make([]*tunnelConn, 0, len(h.conns))
	for id, tc := range h.conns {
		toClose = append(toClose, tc)
		delete(h.conns, id)
	}
	cancels := make([]context.CancelFunc, 0, len(h.dialing))
	for _, dh := range h.dialing {
		if dh != nil {
			dh.canceled = true
			if dh.cancel != nil {
				cancels = append(cancels, dh.cancel)
			}
		}
	}
	h.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	for _, tc := range toClose {
		tc.closeGraceful()
	}
	done := make(chan struct{})
	go func() {
		h.wg.Wait()
		close(done)
	}()
	cancelAll := func() {
		for _, tc := range toClose {
			if tc.cancel != nil {
				tc.cancel()
			}
		}
	}
	if timeout <= 0 {
		<-done
		cancelAll()
		return true
	}
	select {
	case <-done:
		cancelAll()
		return true
	case <-time.After(timeout):
		cancelAll()
		return false
	}
}
