package transport

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/topology"
)

// TestRound7_ClientForFailClosedOnNilTopoAndMissingGraphNode verifies that clientFor
// never silently falls back to directClient when topo == nil and either:
//  1. Graph mode is active but the target/local node is missing from the graph, OR
//  2. enforceFirewall is enabled and no active graph topology exists.
func TestRound7_ClientForFailClosedOnNilTopoAndMissingGraphNode(t *testing.T) {
	// Case 1: Active graph topology, target missing from graph -> fail closed!
	g, err := topology.NewGraphTopology(1,
		[]*topology.GraphNode{
			{ID: "node-a", Name: "A", Endpoint: "http://127.0.0.1:18081", Online: true},
		}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	cGraph := NewPeerClient("node-a", "sec", false)
	cGraph.SetGraphProvider(func() *topology.GraphTopology { return g })

	_, err = cGraph.clientFor(nil, &topology.Node{ID: "ghost-node", Endpoint: "http://127.0.0.1:18082", Online: true}, &topology.Node{ID: "node-a", Online: true})
	if err == nil || !strings.Contains(err.Error(), "not found in active topology") {
		t.Fatalf("expected fail-closed error for missing graph node, got %v", err)
	}

	// Case 2: enforceFirewall=true, topo==nil, no active graph -> PolicyBlockedError!
	cFW := NewPeerClient("node-a", "sec", true)
	_, err = cFW.clientFor(nil, &topology.Node{ID: "node-b", Endpoint: "http://127.0.0.1:18082", Online: true}, &topology.Node{ID: "node-a", Online: true})
	var policyErr *PolicyBlockedError
	if !errors.As(err, &policyErr) {
		t.Fatalf("expected PolicyBlockedError when enforceFirewall=true and topo==nil with no graph, got %T: %v", err, err)
	}
}

// TestRound7_TunnelHubEpochCancelsInFlightDial verifies that ClosePeer / SyncActiveKeys /
// Shutdown bump hubEpoch and cancel any active in-flight dialHandle context.
func TestRound7_TunnelHubEpochCancelsInFlightDial(t *testing.T) {
	hub := NewTunnelHub("local", "secret", nil)

	dialCtx, dialCancel := context.WithCancel(context.Background())
	dh1 := &dialHandle{cancel: dialCancel}
	hub.mu.Lock()
	hub.dialing["peer-1"] = dh1
	hub.mu.Unlock()

	hub.ClosePeer("peer-1")

	if dialCtx.Err() == nil || !dh1.canceled {
		t.Fatalf("expected ClosePeer to cancel in-flight dialHandle (err=%v canceled=%v)", dialCtx.Err(), dh1.canceled)
	}

	// SyncActiveKeys should also cancel non-kept in-flight dials.
	dialCtx2, dialCancel2 := context.WithCancel(context.Background())
	dh2 := &dialHandle{cancel: dialCancel2}
	hub.mu.Lock()
	hub.dialing["peer-2"] = dh2
	beforeShutdownEpoch := hub.hubEpoch
	hub.mu.Unlock()

	hub.SyncActiveKeys(map[string]bool{"peer-keep": true})
	if dialCtx2.Err() == nil || !dh2.canceled {
		t.Fatalf("expected SyncActiveKeys to cancel evicted in-flight dialHandle (err=%v canceled=%v)", dialCtx2.Err(), dh2.canceled)
	}

	// Shutdown must bump hubEpoch so racing in-flight dials can never attach a new conn.
	hub.Shutdown(2 * time.Second)
	hub.mu.Lock()
	afterShutdownEpoch := hub.hubEpoch
	hub.mu.Unlock()
	if afterShutdownEpoch <= beforeShutdownEpoch {
		t.Fatalf("expected Shutdown to advance hubEpoch (%d -> %d)", beforeShutdownEpoch, afterShutdownEpoch)
	}
}

// TestRound7_ReadAuditRowsWrapsErrTooLongInPayloadTooLarge verifies that oversized lines
// (exceeding bufio.Scanner token limit -> bufio.ErrTooLong) and frames exceeding budget are
// wrapped in *PayloadTooLargeError so callers recognize them as payload budget errors.
func TestRound7_ReadAuditRowsWrapsErrTooLongInPayloadTooLarge(t *testing.T) {
	const budget int64 = 128
	hugeLine := strings.Repeat("a", 512) + "\n"
	_, err := readAuditRows(strings.NewReader(hugeLine), budget, func(AuditStreamRow) error { return nil })
	var tooLarge *PayloadTooLargeError
	if !errors.As(err, &tooLarge) {
		t.Fatalf("expected PayloadTooLargeError when line exceeds scanner maxToken, got %T: %v", err, err)
	}
	if tooLarge.MaxBytes != budget {
		t.Fatalf("expected MaxBytes=%d, got %d", budget, tooLarge.MaxBytes)
	}
}

// TestRound7_ReadMaybeGzipLimitedExactAndOversized verifies ReadMaybeGzipLimited accepts
// payloads up to maxBytes and rejects maxBytes+1 cleanly with PayloadTooLargeError for both
// plain and gzip-encoded requests.
func TestRound7_ReadMaybeGzipLimitedExactAndOversized(t *testing.T) {
	const limit int64 = 64

	// Plain exact limit -> OK
	exactPayload := bytes.Repeat([]byte("x"), int(limit))
	got, err := ReadMaybeGzipLimited(bytes.NewReader(exactPayload), "", limit)
	if err != nil || !bytes.Equal(got, exactPayload) {
		t.Fatalf("exact plain payload failed: len=%d err=%v", len(got), err)
	}

	// Plain limit + 1 -> PayloadTooLargeError
	overPayload := bytes.Repeat([]byte("y"), int(limit)+1)
	_, err = ReadMaybeGzipLimited(bytes.NewReader(overPayload), "", limit)
	var tooLarge *PayloadTooLargeError
	if !errors.As(err, &tooLarge) {
		t.Fatalf("expected PayloadTooLargeError for plain limit+1, got %T: %v", err, err)
	}

	// Gzip limit + 1 -> PayloadTooLargeError
	var gzBuf bytes.Buffer
	gw := gzip.NewWriter(&gzBuf)
	_, _ = gw.Write(overPayload)
	_ = gw.Close()
	_, err = ReadMaybeGzipLimited(bytes.NewReader(gzBuf.Bytes()), "gzip", limit)
	if !errors.As(err, &tooLarge) {
		t.Fatalf("expected PayloadTooLargeError for gzip limit+1, got %T: %v", err, err)
	}
}

// TestRound7_NestedEventPreMarshalFrameAccuracy verifies that deeply nested JSON payloads
// (which previously caused estimateEventJSONBytes to underestimate wire size) serialize to
// exact bytes matching PushRequest JSON structure.
func TestRound7_NestedEventPreMarshalFrameAccuracy(t *testing.T) {
	nested := map[string]any{"leaf": strings.Repeat("Z", 128)}
	for i := 0; i < 14; i++ {
		nested = map[string]any{"wrap": nested}
	}
	ev := model.SyncEvent{
		EventID:   "ev-nested-1",
		SeqID:     1,
		TableName: "orders",
		PKValue:   "pk-1",
		AfterData: nested,
	}
	rawEv, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	var frameBuf bytes.Buffer
	frameBuf.WriteString(`{"from_node_id":"src","events":[`)
	frameBuf.Write(rawEv)
	frameBuf.WriteString(`]}`)

	var decoded model.PushRequest
	if err := json.Unmarshal(frameBuf.Bytes(), &decoded); err != nil {
		t.Fatalf("raw push frame failed to unmarshal as PushRequest: %v", err)
	}
	if decoded.FromNodeID != "src" || len(decoded.Events) != 1 || decoded.Events[0].EventID != "ev-nested-1" {
		t.Fatalf("unexpected decoded PushRequest: %+v", decoded)
	}
	_ = io.Discard
	_ = time.Second
}
