package transport

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/treesync/treesync/internal/model"
)

// TunnelMessage is the multiplexed JSON frame exchanged over a Reverse WebSocket Duplex Tunnel.
type TunnelMessage struct {
	Type       string            `json:"type"` // "push", "ack", "ping", "pong"
	FromNodeID string            `json:"from_node_id"`
	Events     []model.SyncEvent `json:"events,omitempty"`
	AckSeq     int64             `json:"ack_seq,omitempty"`
}

// TunnelApplyFunc is invoked when a node receives a real-time pushed batch over a Reverse WS tunnel.
type TunnelApplyFunc func(ctx context.Context, fromNodeID string, events []model.SyncEvent) (*model.PushResponse, error)

// TunnelHub runs on every TreeSync node to accept parent-initiated Reverse WebSocket tunnels
// AND manage outbound parent -> child Reverse WebSocket tunnels.
type TunnelHub struct {
	localNodeID string
	secret      string
	applyFn     TunnelApplyFunc

	upgrader websocket.Upgrader

	mu    sync.RWMutex
	conns map[string]*tunnelConn // peerNodeID -> active duplex WS connection
}

type tunnelConn struct {
	peerID string
	ws     *websocket.Conn
	wmu    sync.Mutex
	closed chan struct{}
}

func NewTunnelHub(localNodeID, secret string, applyFn TunnelApplyFunc) *TunnelHub {
	return &TunnelHub{
		localNodeID: localNodeID,
		secret:      secret,
		applyFn:     applyFn,
		upgrader: websocket.Upgrader{
			CheckOrigin: func(r *http.Request) bool { return true },
		},
		conns: make(map[string]*tunnelConn),
	}
}

// HandleAccept is the HTTP handler for GET /api/v1/sync/tunnel on a child node.
// The parent dials this endpoint; once upgraded, the child can push real-time upstream events
// back to the parent WITHOUT initiating any outbound TCP connection toward the parent!
func (h *TunnelHub) HandleAccept(w http.ResponseWriter, r *http.Request) {
	peerID := r.URL.Query().Get("peer_id")
	if peerID == "" {
		http.Error(w, "missing peer_id", http.StatusBadRequest)
		return
	}
	if err := VerifyRequest(r, h.secret, nil); err != nil {
		http.Error(w, "unauthorized: "+err.Error(), http.StatusUnauthorized)
		return
	}
	ws, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	tc := h.registerConn(peerID, ws)
	go h.readLoop(tc)
}

// DialChild initiates a Reverse WebSocket Tunnel from parent -> child.
func (h *TunnelHub) DialChild(ctx context.Context, childID, childEndpoint string) error {
	h.mu.RLock()
	if existing, ok := h.conns[childID]; ok {
		select {
		case <-existing.closed:
		default:
			h.mu.RUnlock()
			return nil // already connected
		}
	}
	h.mu.RUnlock()

	wsURL := strings.TrimRight(childEndpoint, "/") + "/api/v1/sync/tunnel?peer_id=" + h.localNodeID
	wsURL = strings.Replace(wsURL, "https://", "wss://", 1)
	wsURL = strings.Replace(wsURL, "http://", "ws://", 1)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, wsURL, nil)
	if err != nil {
		return err
	}
	SignRequest(req, h.secret, h.localNodeID, nil)

	dialer := websocket.Dialer{HandshakeTimeout: 8 * time.Second}
	ws, _, err := dialer.DialContext(ctx, wsURL, req.Header)
	if err != nil {
		return fmt.Errorf("dial reverse ws tunnel to %s: %w", childID, err)
	}
	tc := h.registerConn(childID, ws)
	go h.readLoop(tc)
	return nil
}

func (h *TunnelHub) registerConn(peerID string, ws *websocket.Conn) *tunnelConn {
	tc := &tunnelConn{
		peerID: peerID,
		ws:     ws,
		closed: make(chan struct{}),
	}
	h.mu.Lock()
	if old, ok := h.conns[peerID]; ok {
		_ = old.ws.Close()
	}
	h.conns[peerID] = tc
	h.mu.Unlock()
	return tc
}

func (h *TunnelHub) readLoop(tc *tunnelConn) {
	defer func() {
		close(tc.closed)
		_ = tc.ws.Close()
		h.mu.Lock()
		if cur, ok := h.conns[tc.peerID]; ok && cur == tc {
			delete(h.conns, tc.peerID)
		}
		h.mu.Unlock()
	}()

	for {
		_, data, err := tc.ws.ReadMessage()
		if err != nil {
			return
		}
		var msg TunnelMessage
		if err := json.Unmarshal(data, &msg); err != nil {
			continue
		}
		switch msg.Type {
		case "push":
			if h.applyFn != nil && len(msg.Events) > 0 {
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				_, _ = h.applyFn(ctx, tc.peerID, msg.Events)
				cancel()
				var maxSeq int64
				for _, e := range msg.Events {
					if e.SeqID > maxSeq {
						maxSeq = e.SeqID
					}
				}
				_ = h.sendFrame(tc, TunnelMessage{
					Type:       "ack",
					FromNodeID: h.localNodeID,
					AckSeq:     maxSeq,
				})
			}
		case "ping":
			_ = h.sendFrame(tc, TunnelMessage{Type: "pong", FromNodeID: h.localNodeID})
		}
	}
}

func (h *TunnelHub) sendFrame(tc *tunnelConn, msg TunnelMessage) error {
	tc.wmu.Lock()
	defer tc.wmu.Unlock()
	_ = tc.ws.SetWriteDeadline(time.Now().Add(8 * time.Second))
	return tc.ws.WriteJSON(msg)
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

// Close closes all active WebSocket tunnels.
func (h *TunnelHub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for id, tc := range h.conns {
		_ = tc.ws.Close()
		delete(h.conns, id)
	}
}
