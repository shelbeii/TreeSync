package transport

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/topology"
)

func TestRound3_RetryPolicySkipsStructured503AndUnknownOutcome(t *testing.T) {
	// Generic 502/503/504/429 without structured non-retryable TreeSync code SHOULD retry
	for _, status := range []int{http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout} {
		if !isRetryablePeerHTTPError(&PeerHTTPError{StatusCode: status}) {
			t.Fatalf("expected plain HTTP %d to be retryable", status)
		}
	}

	// Structured 503 backpressure / unknown outcome MUST NOT amplify retries
	for _, code := range []string{
		"SIDECAR_CAPACITY",
		"LOCAL_CAPTURE_BACKLOG",
		"CDC_UNAVAILABLE",
		"SNAPSHOT_BUSY",
		"REQUEST_OUTCOME_UNKNOWN",
		"REQUEST_STORE_UNAVAILABLE",
	} {
		if isRetryablePeerHTTPError(&PeerHTTPError{StatusCode: http.StatusServiceUnavailable, ErrorCode: code}) {
			t.Fatalf("expected structured 503 code %q to NOT retry", code)
		}
	}

	// Client 4xx (except 429) must not retry
	if isRetryablePeerHTTPError(&PeerHTTPError{StatusCode: http.StatusBadRequest}) {
		t.Fatalf("HTTP 400 must not retry")
	}
}

func TestRound3_PackPullResponseByBytes_ExactMaxBytesBoundary(t *testing.T) {
	evt := model.SyncEvent{
		SeqID:        1,
		EventID:      "evt-1",
		TableName:    "orders",
		Op:           model.OpInsert,
		PKColumn:     "id",
		PKValue:      "100",
		AfterData:    map[string]any{"id": 100, "name": "alpha"},
		HLC:          hlc.Timestamp{PhysicalMS: 1700000000000, Logical: 1, NodeID: "n1"},
		OriginNodeID: "n1",
	}
	resp := &model.PullResponse{
		FromNodeID:   "n1",
		Events:       []model.SyncEvent{evt},
		LastSeqID:    1,
		MaxOutboxSeq: 1,
		HasMore:      false,
	}
	exactWire, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	// Exact length must fit cleanly with zero oversized error
	packed, oversized, err := PackPullResponseByBytes(resp, int64(len(exactWire)))
	if err != nil || oversized != nil || packed == nil || len(packed.Events) != 1 {
		t.Fatalf("expected exact-fit pack to succeed, got packed=%v oversized=%v err=%v", packed, oversized, err)
	}
	// 1 byte below exact length must report oversized rather than silently exceeding maxBytes!
	packedSmall, oversizedSmall, err := PackPullResponseByBytes(resp, int64(len(exactWire)-1))
	if err != nil || oversizedSmall == nil || packedSmall != nil {
		t.Fatalf("expected maxBytes-1 to trigger OversizedEventError, got packed=%v oversized=%v err=%v", packedSmall, oversizedSmall, err)
	}
}

func TestRound3_StreamAuditRows_PreservesHTTPErrorStatusOnLargeBody(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-TreeSync-Error", "SNAPSHOT_BUSY")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(strings.Repeat("busy-detail-", 2000))) // > 8KB error response
	}))
	defer ts.Close()

	pc := NewPeerClient("node-a", "test-secret", false)
	target := &topology.Node{ID: "node-b", Endpoint: ts.URL, Online: true}
	local := &topology.Node{ID: "node-a", Online: true}
	topo := &topology.Topology{Nodes: map[string]*topology.Node{"node-a": local, "node-b": target}}

	_, err := pc.StreamAuditRows(context.Background(), topo, target, local, AuditRowsRequest{
		TableName:   "orders",
		HashVersion: 2,
	}, func(AuditStreamRow) error { return nil })
	if err == nil {
		t.Fatalf("expected error from 503 audit rows stream")
	}
	var httpErr *PeerHTTPError
	if !errors.As(err, &httpErr) {
		t.Fatalf("expected *PeerHTTPError preserving status/error code, got %T: %v", err, err)
	}
	if httpErr.StatusCode != http.StatusServiceUnavailable || httpErr.ErrorCode != "SNAPSHOT_BUSY" {
		t.Fatalf("unexpected PeerHTTPError: status=%d code=%q", httpErr.StatusCode, httpErr.ErrorCode)
	}
	if len(httpErr.Body) > 8192 {
		t.Fatalf("expected error body truncated to <= 8192 bytes, got %d", len(httpErr.Body))
	}
}

func TestRound3_TunnelHub_SyncActiveKeys_ClosesRemovedKeys(t *testing.T) {
	hub := NewTunnelHub("node-a", "secret", nil)
	cKeep := &tunnelConn{peerID: "keep", closed: make(chan struct{})}
	cDrop := &tunnelConn{peerID: "drop", closed: make(chan struct{})}

	hub.mu.Lock()
	hub.conns["keep"] = cKeep
	hub.conns["drop"] = cDrop
	hub.mu.Unlock()

	hub.SyncActiveKeys(map[string]bool{"keep": true})

	hub.mu.RLock()
	_, hasKeep := hub.conns["keep"]
	_, hasDrop := hub.conns["drop"]
	hub.mu.RUnlock()

	if !hasKeep || hasDrop {
		t.Fatalf("expected keep=true drop=false after SyncActiveKeys, got keep=%v drop=%v", hasKeep, hasDrop)
	}
	select {
	case <-cDrop.closed:
	default:
		t.Fatalf("expected removed tunnelConn to be closed")
	}
}
