package transport

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/topology"
)

func TestStage3_DualSecretRollingRotation(t *testing.T) {
	body := []byte(`{"hello":"treesync"}`)
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1/api/v1/sync/push", nil)
	SignRequest(req, "secret-v1", "branch-east", body)

	// New server accepting [secret-v2, secret-v1] must accept request signed by old secret-v1
	if err := VerifyRequestWithSecrets(req, []string{"secret-v2", "secret-v1"}, body); err != nil {
		t.Fatalf("expected rolling secret verification to accept previous secret: %v", err)
	}
	// Must reject unknown secret set
	if err := VerifyRequestWithSecrets(req, []string{"secret-v3", "secret-v2"}, body); err == nil {
		t.Fatal("expected mismatching secret set to fail verification")
	}
	// Must reject tampered body
	if err := VerifyRequestWithSecrets(req, []string{"secret-v2", "secret-v1"}, []byte(`{"tampered":true}`)); err == nil {
		t.Fatal("expected tampered body to fail verification")
	}
}

func TestStage3_VerifyPeerCertIdentity(t *testing.T) {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	uriSan, _ := url.Parse("spiffe://treesync.local/nodes/branch-uri")
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "branch-east"},
		DNSNames:     []string{"branch-east-dns"},
		URIs:         []*url.URL{uriSan},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}

	makeReq := func(nodeID string) *http.Request {
		r := httptest.NewRequest(http.MethodGet, "https://127.0.0.1/api/v1/sync/health", nil)
		r.Header.Set(HeaderNodeID, nodeID)
		r.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{leaf}}}
		return r
	}

	if err := VerifyPeerCertIdentity(makeReq("branch-east")); err != nil {
		t.Fatalf("expected CN match to pass: %v", err)
	}
	if err := VerifyPeerCertIdentity(makeReq("branch-east-dns")); err != nil {
		t.Fatalf("expected DNS SAN match to pass: %v", err)
	}
	if err := VerifyPeerCertIdentity(makeReq("branch-uri")); err != nil {
		t.Fatalf("expected URI SAN match to pass: %v", err)
	}
	if err := VerifyPeerCertIdentity(makeReq("group-hq")); err == nil {
		t.Fatal("expected spoofed X-TreeSync-Node not matching cert CN/SAN to be rejected")
	}
}

func TestStage3_TunnelOutOfOrderPauseAndResume(t *testing.T) {
	childHub := NewTunnelHub("branch-a", "sec-1", func(ctx context.Context, from string, evts []model.SyncEvent) (*model.PushResponse, error) {
		return &model.PushResponse{Applied: len(evts)}, nil
	})
	defer childHub.Shutdown(2 * time.Second)

	srv := httptest.NewServer(http.HandlerFunc(childHub.HandleAccept))
	defer srv.Close()

	parentHub := NewTunnelHub("group-hq", "sec-1", nil)
	parentHub.maxPending = 2
	parentHub.SetMicroBatch(200, 500*time.Millisecond) // Hold micro-batch so saturation triggers deterministically
	defer parentHub.Shutdown(2 * time.Second)

	if err := parentHub.DialChild(context.Background(), "branch-a", srv.URL); err != nil {
		t.Fatalf("DialChild failed: %v", err)
	}

	// Enqueue 3 events into maxPending=2 -> triggers drop + pausedUntilSync!
	parentHub.EnqueuePush("branch-a",
		model.SyncEvent{SeqID: 1, EventID: "e1"},
		model.SyncEvent{SeqID: 2, EventID: "e2"},
		model.SyncEvent{SeqID: 3, EventID: "e3"},
	)
	if !parentHub.IsPushPaused("branch-a") {
		t.Fatal("expected WS push to pause automatically after queue saturation drop")
	}
	// Subsequent events MUST be dropped while paused (no jumping ahead of dropped e3!)
	if ok := parentHub.EnqueuePush("branch-a", model.SyncEvent{SeqID: 4, EventID: "e4"}); ok {
		t.Fatal("expected subsequent EnqueuePush to return false while pausedUntilSync is active")
	}
	if parentHub.DroppedEvents() < 2 {
		t.Fatalf("expected at least 2 dropped events (e3 + paused e4), got %d", parentHub.DroppedEvents())
	}

	// Once HTTP cursor sync catches up and calls ResumePush, new events enqueue normally again!
	parentHub.ResumePush("branch-a")
	if parentHub.IsPushPaused("branch-a") {
		t.Fatal("expected ResumePush to clear pausedUntilSync flag")
	}
	// Wait briefly for first pending batch to flush, then confirm EnqueuePush succeeds
	time.Sleep(600 * time.Millisecond)
	if ok := parentHub.EnqueuePush("branch-a", model.SyncEvent{SeqID: 5, EventID: "e5"}); !ok {
		t.Fatal("expected EnqueuePush to succeed after ResumePush")
	}
}

func TestStage3_BastionKeepaliveThrottleAndGracefulDrain(t *testing.T) {
	// Echo TCP backend behind the SSH bastion
	echoLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer echoLn.Close()
	go func() {
		for {
			c, err := echoLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				buf := make([]byte, 32)
				n, _ := conn.Read(buf)
				if n > 0 {
					time.Sleep(150 * time.Millisecond) // Hold open briefly to test graceful drain on shutdown!
					_, _ = conn.Write(buf[:n])
				}
			}(c)
		}
	}()

	// Pick free port for SSH bastion
	tmpLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	bastionAddr := tmpLn.Addr().String()
	_ = tmpLn.Close()

	bastionCtx, bastionCancel := context.WithCancel(context.Background())
	bastionDone := make(chan error, 1)
	go func() {
		bastionDone <- ServeSSHBastionWithOptions(bastionCtx, bastionAddr, "jump", "pass123", BastionServerOptions{})
	}()

	// Wait until bastion starts listening
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if c, err := net.DialTimeout("tcp", bastionAddr, 100*time.Millisecond); err == nil {
			_ = c.Close()
			break
		}
		time.Sleep(30 * time.Millisecond)
	}

	host, portStr, _ := net.SplitHostPort(bastionAddr)
	port := 0
	for _, ch := range portStr {
		port = port*10 + int(ch-'0')
	}
	dialer := NewBastionDialer(topology.BastionConfig{
		Enabled:  true,
		Host:     host,
		Port:     port,
		Username: "jump",
		Password: "pass123",
	})
	dialer.SetKeepaliveInterval(10 * time.Second)
	defer dialer.Close()

	// 1st dial establishes SSH connection and sets lastAliveAt
	c1, err := dialer.DialContext(context.Background(), "tcp", echoLn.Addr().String())
	if err != nil {
		t.Fatalf("first bastion dial failed: %v", err)
	}
	_, _ = c1.Write([]byte("ping1"))
	resp1, err := io.ReadAll(c1)
	_ = c1.Close()
	if err != nil || string(resp1) != "ping1" {
		t.Fatalf("unexpected echo1: %q err=%v", string(resp1), err)
	}

	// 2nd dial reuses SSH client via throttled keepalive fast path AND completes gracefully while bastion shuts down!
	c2, err := dialer.DialContext(context.Background(), "tcp", echoLn.Addr().String())
	if err != nil {
		t.Fatalf("second bastion dial failed: %v", err)
	}
	_, _ = c2.Write([]byte("ping2"))
	// Cancel bastion context immediately while ping2 is in flight (150ms echo delay) -> graceful drain must let it finish!
	bastionCancel()
	resp2, err := io.ReadAll(c2)
	_ = c2.Close()
	if err != nil || string(resp2) != "ping2" {
		t.Fatalf("graceful drain failed to preserve in-flight tunnel: got %q err=%v", string(resp2), err)
	}
	// Close idle SSH client so bastion exits cleanly
	_ = dialer.Close()
	select {
	case bErr := <-bastionDone:
		if bErr != nil {
			t.Fatalf("ServeSSHBastionWithOptions returned error: %v", bErr)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("ServeSSHBastionWithOptions did not exit cleanly after drain")
	}
}

func TestStage3_VerifyPeerCertIdentityFailClosedAndSPIFFEStrict(t *testing.T) {
	// 1. Plain HTTP (nil TLS) MUST fail closed
	plainReq := httptest.NewRequest(http.MethodGet, "http://127.0.0.1/api/v1/sync/pull", nil)
	plainReq.Header.Set("X-TreeSync-Node", "station-e1")
	if err := VerifyPeerCertIdentity(plainReq); err == nil {
		t.Fatal("VerifyPeerCertIdentity must fail closed when r.TLS is nil")
	}

	// 2. TLS without VerifiedChains MUST fail closed
	unverifiedReq := httptest.NewRequest(http.MethodGet, "https://127.0.0.1/api/v1/sync/pull", nil)
	unverifiedReq.Header.Set("X-TreeSync-Node", "station-e1")
	unverifiedReq.TLS = &tls.ConnectionState{}
	if err := VerifyPeerCertIdentity(unverifiedReq); err == nil {
		t.Fatal("VerifyPeerCertIdentity must fail closed without VerifiedChains")
	}

	// 3. SPIFFE URI SAN: spiffe://group-hq/nodes/station-e1 must NOT allow spoofing trust domain "group-hq"
	spiffeURL, _ := url.Parse("spiffe://group-hq/nodes/station-e1")
	leaf := &x509.Certificate{
		Subject: pkix.Name{CommonName: "station-e1-cert"},
		URIs:    []*url.URL{spiffeURL},
	}
	req := httptest.NewRequest(http.MethodGet, "https://127.0.0.1/api/v1/sync/pull", nil)
	req.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{leaf}}}

	req.Header.Set("X-TreeSync-Node", "group-hq")
	if err := VerifyPeerCertIdentity(req); err == nil {
		t.Fatal("VerifyPeerCertIdentity must reject SPIFFE trust-domain host spoofing")
	}
	req.Header.Set("X-TreeSync-Node", "../station-e1")
	if err := VerifyPeerCertIdentity(req); err == nil {
		t.Fatal("VerifyPeerCertIdentity must reject node IDs containing path separators")
	}
	req.Header.Set("X-TreeSync-Node", "station-e1")
	if err := VerifyPeerCertIdentity(req); err != nil {
		t.Fatalf("expected valid SPIFFE leaf segment station-e1 to pass, got %v", err)
	}
}

func TestStage3_TunnelResumePushIfCaughtUpAndClientRejects3xx(t *testing.T) {
	hub := NewTunnelHub("group-hq", "sec", nil)
	tc := &tunnelConn{
		peerID: "branch-west",
	}
	tc.pausedAtSeq.Store(100)
	tc.pausedUntilSync.Store(true)
	hub.mu.Lock()
	hub.conns["branch-west"] = tc
	hub.mu.Unlock()

	hub.ResumePushIfCaughtUp("branch-west", 50)
	tc.batchMu.Lock()
	stillPaused := tc.pausedUntilSync.Load()
	tc.batchMu.Unlock()
	if !stillPaused {
		t.Fatal("ResumePushIfCaughtUp(50) must NOT unpause when pausedAtSeq=100")
	}

	hub.ResumePushIfCaughtUp("branch-west", 100)
	tc.batchMu.Lock()
	unpaused := !tc.pausedUntilSync.Load()
	tc.batchMu.Unlock()
	if !unpaused {
		t.Fatal("ResumePushIfCaughtUp(100) must unpause once syncedSeq >= pausedAtSeq")
	}

	// PeerClient.doJSON must reject 3xx redirects even when respOut == nil (e.g. PushConfig)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "https://login.example.com/", http.StatusFound)
	}))
	defer srv.Close()

	cli := NewPeerClient("group-hq", "sec", false)
	defer cli.Close()
	topo, _ := topology.NewTopology(1, []*topology.Node{
		{ID: "group-hq", Name: "HQ", Role: "group", Level: 0, Online: true},
		{ID: "branch-a", Name: "A", Role: "branch", ParentID: "group-hq", Level: 1, Online: true, Endpoint: srv.URL},
	})
	hq, _ := topo.Get("group-hq")
	br, _ := topo.Get("branch-a")
	if err := cli.PushConfig(context.Background(), topo, br, hq, &model.ClusterConfig{Version: 1, Topology: topo}); err == nil {
		t.Fatal("expected PeerClient.PushConfig to reject HTTP 302 redirect instead of treating it as success")
	}
}
