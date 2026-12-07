package transport

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/topology"
)

func TestGzipBombBodySizeLimit(t *testing.T) {
	// Create a highly compressible 2MB payload (~3KB gzipped) and enforce a 64KB decoded cap
	raw := bytes.Repeat([]byte("A"), 2*1024*1024)
	gz, err := GzipCompress(raw)
	if err != nil {
		t.Fatalf("gzip compress: %v", err)
	}
	if len(gz) > 10*1024 {
		t.Fatalf("expected high compression ratio, got %d bytes", len(gz))
	}

	_, err = ReadMaybeGzipLimited(bytes.NewReader(gz), "gzip", 64*1024)
	if err == nil || !strings.Contains(err.Error(), "exceeds max allowed size") {
		t.Fatalf("expected gzip bomb to be blocked with size limit error, got: %v", err)
	}

	// Normal small payload within limit must succeed
	small := []byte(`{"ok":true}`)
	smallGZ, _ := GzipCompress(small)
	got, err := ReadMaybeGzipLimited(bytes.NewReader(smallGZ), "gzip", 64*1024)
	if err != nil || string(got) != string(small) {
		t.Fatalf("expected small gzip payload to succeed, got (%q, %v)", string(got), err)
	}
}

func TestCustomDialerPluginRegistry(t *testing.T) {
	const customMode topology.TransportMode = "custom_test_relay"
	var dialCalls atomic.Int32

	RegisterDialer(customMode, func(local, target *topology.Node) (DialContextFunc, error) {
		return func(ctx context.Context, network, addr string) (net.Conn, error) {
			dialCalls.Add(1)
			return (&net.Dialer{Timeout: 3 * time.Second}).DialContext(ctx, network, addr)
		}, nil
	})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := VerifyRequest(r, "test-sec", nil); err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"node_id":"target","online":true}`))
	}))
	defer srv.Close()

	cli := NewPeerClient("local", "test-sec", false)
	defer cli.Close()

	local := &topology.Node{ID: "local", TransportMode: customMode, Online: true}
	target := &topology.Node{ID: "target", Endpoint: srv.URL, Online: true}

	stats, err := cli.Health(context.Background(), nil, target, local)
	if err != nil || stats == nil || stats.NodeID != "target" {
		t.Fatalf("Health via custom dialer failed: (%+v, %v)", stats, err)
	}
	if dialCalls.Load() == 0 {
		t.Fatal("expected custom registered dialer to be called")
	}
}

func TestReverseWSTunnelHeartbeatAndAck(t *testing.T) {
	var applied atomic.Int32
	childHub := NewTunnelHub("child-1", "ws-sec", func(ctx context.Context, fromNodeID string, events []model.SyncEvent) (*model.PushResponse, error) {
		applied.Add(int32(len(events)))
		return &model.PushResponse{NodeID: "child-1", Applied: len(events)}, nil
	})
	childHub.SetHeartbeats(80*time.Millisecond, 300*time.Millisecond)
	defer childHub.Close()

	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/sync/tunnel", childHub.HandleAccept)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	var ackedSeq atomic.Int64
	parentHub := NewTunnelHub("parent-0", "ws-sec", nil)
	parentHub.SetHeartbeats(80*time.Millisecond, 300*time.Millisecond)
	parentHub.SetOnAck(func(peerID string, ackSeq int64) {
		ackedSeq.Store(ackSeq)
	})
	defer parentHub.Close()

	if err := parentHub.DialChild(context.Background(), "child-1", srv.URL); err != nil {
		t.Fatalf("DialChild failed: %v", err)
	}

	// Keep tunnel alive across multiple heartbeat ping/pong cycles (> pongWait = 300ms)
	time.Sleep(420 * time.Millisecond)
	if !parentHub.IsConnected("child-1") {
		t.Fatal("expected tunnel to stay alive via Ping/Pong heartbeat past pongWait")
	}

	// Push an event and verify receiver applies it and returns an ACK frame
	ok := parentHub.PushIfConnected("child-1", []model.SyncEvent{{SeqID: 42, EventID: "evt-42"}})
	if !ok {
		t.Fatal("PushIfConnected returned false")
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && ackedSeq.Load() != 42 {
		time.Sleep(20 * time.Millisecond)
	}
	if applied.Load() != 1 || ackedSeq.Load() != 42 || parentHub.AcksReceived() < 1 {
		t.Fatalf("expected applied=1 ackedSeq=42 acks>=1, got (%d, %d, %d)", applied.Load(), ackedSeq.Load(), parentHub.AcksReceived())
	}
}

func TestReverseWSTunnel_MicroBatchAggregation(t *testing.T) {
	var appliedEvents atomic.Int32
	var receivedBatches atomic.Int32

	childHub := NewTunnelHub("child-mb", "ws-sec", func(ctx context.Context, fromNodeID string, events []model.SyncEvent) (*model.PushResponse, error) {
		receivedBatches.Add(1)
		appliedEvents.Add(int32(len(events)))
		return &model.PushResponse{NodeID: "child-mb", Applied: len(events)}, nil
	})
	defer childHub.Close()

	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/sync/tunnel", childHub.HandleAccept)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	parentHub := NewTunnelHub("parent-mb", "ws-sec", nil)
	parentHub.SetMicroBatch(100, 25*time.Millisecond)
	defer parentHub.Close()

	if err := parentHub.DialChild(context.Background(), "child-mb", srv.URL); err != nil {
		t.Fatalf("DialChild failed: %v", err)
	}

	// Burst 150 individual events -> micro-batcher must coalesce into at most 3 frames (not 150!)
	for i := 1; i <= 150; i++ {
		if !parentHub.EnqueuePush("child-mb", model.SyncEvent{SeqID: int64(i), EventID: "mb-" + string(rune('a'+i%26))}) {
			t.Fatalf("EnqueuePush returned false at event %d", i)
		}
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && appliedEvents.Load() < 150 {
		time.Sleep(15 * time.Millisecond)
	}
	if appliedEvents.Load() != 150 {
		t.Fatalf("expected all 150 events delivered via micro-batcher, got %d", appliedEvents.Load())
	}
	if frames := parentHub.FramesSent(); frames > 4 {
		t.Fatalf("expected micro-batcher to coalesce 150 events into <=4 frames, sent %d frames", frames)
	}
	t.Logf("Micro-batcher aggregated 150 rapid events into %d WS frames (receiver saw %d batches)", parentHub.FramesSent(), receivedBatches.Load())
}

func TestPeerClient_TransientRetryAndNoRetryOnAuthError(t *testing.T) {
	// 1. Transient HTTP 503 -> 502 -> 200 OK must automatically succeed
	var transientHits atomic.Int32
	srvTransient := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := transientHits.Add(1)
		if n == 1 {
			http.Error(w, "service unavailable", http.StatusServiceUnavailable)
			return
		}
		if n == 2 {
			http.Error(w, "bad gateway", http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"node_id":"peer-ok","online":true}`))
	}))
	defer srvTransient.Close()

	cli := NewPeerClient("local", "retry-sec", false)
	cli.SetRetryPolicy(2, 15*time.Millisecond)
	defer cli.Close()

	local := &topology.Node{ID: "local", Online: true}
	target := &topology.Node{ID: "peer-ok", Endpoint: srvTransient.URL, Online: true}

	stats, err := cli.Health(context.Background(), nil, target, local)
	if err != nil || stats == nil || stats.NodeID != "peer-ok" {
		t.Fatalf("expected transient 503/502 retry to succeed, got (%+v, %v)", stats, err)
	}
	if transientHits.Load() != 3 {
		t.Fatalf("expected strictly 3 attempts (503, 502, 200), got %d", transientHits.Load())
	}

	// 2. Deterministic HTTP 401 Unauthorized MUST NOT retry (strictly 1 request)
	var authHits atomic.Int32
	srvAuth := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authHits.Add(1)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	}))
	defer srvAuth.Close()

	targetAuth := &topology.Node{ID: "peer-auth", Endpoint: srvAuth.URL, Online: true}
	_, err = cli.Health(context.Background(), nil, targetAuth, local)
	if err == nil || !strings.Contains(err.Error(), "HTTP 401") {
		t.Fatalf("expected HTTP 401 error, got %v", err)
	}
	if authHits.Load() != 1 {
		t.Fatalf("HTTP 401 must NEVER be retried, got %d requests", authHits.Load())
	}
}

func TestBastionDialer_RespectsContextAndBlackholeTimeout(t *testing.T) {
	// Start a silent TCP blackhole listener: accepts TCP connection but never sends an SSH banner!
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, aErr := ln.Accept()
			if aErr != nil {
				return
			}
			// Hold open silently without writing anything (simulates power-pulled/blackholed jump host!)
			go func(conn net.Conn) {
				time.Sleep(5 * time.Second)
				_ = conn.Close()
			}(c)
		}
	}()

	tcpAddr := ln.Addr().(*net.TCPAddr)
	dialer := NewBastionDialer(topology.BastionConfig{
		Enabled:  true,
		Host:     tcpAddr.IP.String(),
		Port:     tcpAddr.Port,
		Username: "jump",
		Password: "pw",
	})
	dialer.SetTimeouts(250*time.Millisecond, 150*time.Millisecond)
	defer dialer.Close()

	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	defer cancel()
	_, err = dialer.DialContext(ctx, "tcp", "127.0.0.1:18080")
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected blackholed bastion dial to fail with timeout")
	}
	if elapsed > 1200*time.Millisecond {
		t.Fatalf("BastionDialer hung too long on blackhole (%v); must honor bounded timeout!", elapsed)
	}
	t.Logf("BastionDialer aborted blackhole cleanly in %v: %v", elapsed, err)
}
