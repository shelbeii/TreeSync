package transport

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/treesync/treesync/internal/topology"
)

func TestRound10_GraphClientIncidentBastionWithoutZonePoliciesAndDialMutual(t *testing.T) {
	g := &topology.GraphTopology{
		Version:            1,
		ControlPlaneNodeID: "cp",
		Nodes: map[string]*topology.GraphNode{
			"cp":  {ID: "cp", Name: "CP", Online: true, Endpoint: "http://127.0.0.1:19100"},
			"dmz": {ID: "dmz", Name: "DMZ", Online: true, Endpoint: "http://127.0.0.1:19101"},
		},
		Edges: map[string]*topology.SyncEdge{
			"e_bastion": {
				ID:            "e_bastion",
				SourceNodeID:  "cp",
				TargetNodeID:  "dmz",
				Enabled:       true,
				Bidirectional: true,
				DialDirection: topology.DialMutual,
				TransportMode: topology.TransportSSHBastion,
				Bastion: topology.BastionConfig{
					Enabled:  true,
					Host:     "127.0.0.1",
					Port:     2222,
					Username: "ops",
				},
			},
		},
		// ZonePolicies intentionally empty & enforceFirewall=false.
	}
	if err := g.Recompute(); err != nil {
		t.Fatal(err)
	}

	// 1. edge == nil with enforceFirewall=false & empty ZonePolicies MUST still reuse incident SSH bastion!
	pcCP := NewPeerClient("cp", "secret", false)
	hc, err := pcCP.clientForGraph(g, nil, g.Nodes["dmz"], g.Nodes["cp"])
	if err != nil {
		t.Fatalf("clientForGraph(edge=nil) failed: %v", err)
	}
	if hc == nil || hc == pcCP.getDirectClient() {
		t.Fatalf("expected incident SSH bastion HTTP client for edge==nil without ZonePolicies")
	}

	// 2. DialMutual bidirectional ssh_bastion edge: reverse call (dmz -> cp) MUST also use bastion!
	pcDMZ := NewPeerClient("dmz", "secret", true)
	defer pcDMZ.Close()
	hcRev, err := pcDMZ.clientForGraph(g, g.Edges["e_bastion"], g.Nodes["cp"], g.Nodes["dmz"])
	if err != nil {
		t.Fatalf("DialMutual reverse clientForGraph failed: %v", err)
	}
	if hcRev == nil || hcRev == pcDMZ.getDirectClient() {
		t.Fatalf("expected DialMutual reverse call to use SSH bastion client")
	}

	// 3. PeerClient.Close() must reject subsequent bastion creation with net.ErrClosed (no dialer leak).
	pcCP.Close()
	if _, err := pcCP.clientForGraph(g, nil, g.Nodes["dmz"], g.Nodes["cp"]); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("expected net.ErrClosed after PeerClient.Close(), got %v", err)
	}
}

func TestRound10_PeerClientChecksHTTPStatusBeforeMaxBodyAndBastionEmptyCreds(t *testing.T) {
	// 1. HTTP 503 with error body larger than maxBody must return retryable *PeerHTTPError(503), NOT *PayloadTooLargeError!
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(strings.Repeat("503 gateway overloaded ", 500)))
	}))
	defer srv.Close()

	pc := NewPeerClient("n1", "sec", false)
	defer pc.Close()
	pc.SetMaxBodyBytes(1024)
	pc.SetRetryPolicy(0, 0)

	err := pc.doJSONWithClient(context.Background(), pc.getDirectClient(), "n2", srv.URL, http.MethodGet, "/api/v1/sync/health", nil, nil)
	if err == nil {
		t.Fatalf("expected 503 error")
	}
	if IsPayloadTooLargeError(err) {
		t.Fatalf("503 with large body must NOT be misclassified as PayloadTooLargeError: %v", err)
	}
	var peerErr *PeerHTTPError
	if !errors.As(err, &peerErr) || peerErr.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected *PeerHTTPError(503), got %T %v", err, err)
	}

	// 2. ServeSSHBastionWithOptions must reject empty credentials up front.
	if err := ServeSSHBastionWithOptions(context.Background(), "127.0.0.1:0", "", "pw", BastionServerOptions{}); err == nil {
		t.Fatalf("expected error on empty bastion username")
	}
	if err := ServeSSHBastionWithOptions(context.Background(), "127.0.0.1:0", "user", "", BastionServerOptions{}); err == nil {
		t.Fatalf("expected error on empty bastion password")
	}
}
