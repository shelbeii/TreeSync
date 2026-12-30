package transport

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"net"
	"net/http"
	"testing"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/topology"
)

func TestBastionDialer_ClosePreventsNewDials(t *testing.T) {
	d := NewBastionDialer(topology.BastionConfig{Host: "127.0.0.1", Port: 2222, Username: "u", Password: "p"})
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := d.ensureClient(context.Background()); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("expected net.ErrClosed after Close(), got %v", err)
	}
}

func TestIsAuthOrConfigError_Includes404And405(t *testing.T) {
	for _, code := range []int{http.StatusNotFound, http.StatusMethodNotAllowed} {
		if !IsAuthOrConfigError(&PeerHTTPError{StatusCode: code, Body: "not found"}) {
			t.Fatalf("expected HTTP %d to be treated as non-availability error", code)
		}
	}
	if IsAuthOrConfigError(&PeerHTTPError{StatusCode: http.StatusServiceUnavailable, Body: "down"}) {
		t.Fatal("expected HTTP 503 NOT to be treated as auth/config error")
	}
}

func TestReadMaybeGzipLimited_PooledResetClean(t *testing.T) {
	for i := 0; i < 4; i++ {
		var buf bytes.Buffer
		gw := gzip.NewWriter(&buf)
		_, _ = gw.Write([]byte("hello-pooled-gzip"))
		_ = gw.Close()
		out, err := ReadMaybeGzipLimited(bytes.NewReader(buf.Bytes()), "gzip", 1024)
		if err != nil {
			t.Fatalf("iter %d ReadMaybeGzipLimited: %v", i, err)
		}
		if string(out) != "hello-pooled-gzip" {
			t.Fatalf("iter %d got %q", i, string(out))
		}
	}
}

func TestPeerClient_PruneForConfig_PreservesActiveAndClosesStaleBastion(t *testing.T) {
	c := NewPeerClient("src", "secret", false)
	defer c.Close()

	b1 := topology.BastionConfig{Enabled: true, Host: "10.0.0.1", Port: 2222, Username: "u1", Password: "p1"}
	b2 := topology.BastionConfig{Enabled: true, Host: "10.0.0.2", Port: 2222, Username: "u2", Password: "p2"}

	k1 := bastionCacheKey("edge:", b1)
	k2 := bastionCacheKey("edge:", b2)
	d1 := NewBastionDialer(b1)
	d2 := NewBastionDialer(b2)
	c.bastionMu.Lock()
	c.bastionDialers[k1] = d1
	c.bastionClients[k1] = &http.Client{}
	c.bastionDialers[k2] = d2
	c.bastionClients[k2] = &http.Client{}
	c.bastionMu.Unlock()

	cfg := &model.ClusterConfig{
		Version: 2,
		Mode:    "graph",
		Graph: &topology.GraphTopology{
			Edges: map[string]*topology.SyncEdge{
				"e1": {ID: "e1", Enabled: true, TransportMode: topology.TransportSSHBastion, Bastion: b1},
			},
		},
	}
	c.PruneForConfig(cfg)

	c.bastionMu.Lock()
	_, hasK1 := c.bastionDialers[k1]
	_, hasK2 := c.bastionDialers[k2]
	c.bastionMu.Unlock()
	if !hasK1 {
		t.Fatal("expected active bastion k1 to stay cached across PruneForConfig")
	}
	if hasK2 {
		t.Fatal("expected removed bastion k2 to be pruned")
	}
	if _, err := d2.ensureClient(context.Background()); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("expected pruned dialer d2 to be closed (net.ErrClosed), got %v", err)
	}
	d1.mu.Lock()
	d1Closed := d1.closed
	d1.mu.Unlock()
	if d1Closed {
		t.Fatal("expected active dialer d1 NOT to be closed")
	}
}
