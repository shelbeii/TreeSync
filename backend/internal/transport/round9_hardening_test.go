package transport

import (
	"testing"

	"github.com/treesync/treesync/internal/topology"
)

func TestRound9_ThirdPartyOrchestratorReusesIncidentBastionWithNonNilEdge(t *testing.T) {
	g := &topology.GraphTopology{
		Version:            1,
		ControlPlaneNodeID: "cp",
		Nodes: map[string]*topology.GraphNode{
			"cp":   {ID: "cp", Name: "CP", NetworkZone: "office", Online: true, Endpoint: "http://127.0.0.1:19000"},
			"dmz1": {ID: "dmz1", Name: "DMZ1", NetworkZone: "dmz", Online: true, Endpoint: "http://127.0.0.1:19001"},
			"dmz2": {ID: "dmz2", Name: "DMZ2", NetworkZone: "dmz", Online: true, Endpoint: "http://127.0.0.1:19002"},
		},
		Edges: map[string]*topology.SyncEdge{
			"e_bastion": {
				ID:            "e_bastion",
				SourceNodeID:  "cp",
				TargetNodeID:  "dmz1",
				Enabled:       true,
				DialDirection: topology.DialSourceToTarget,
				TransportMode: topology.TransportSSHBastion,
				Bastion: topology.BastionConfig{
					Enabled:  true,
					Host:     "127.0.0.1",
					Port:     2222,
					Username: "ops",
				},
			},
			"e_dmz": {
				ID:            "e_dmz",
				SourceNodeID:  "dmz1",
				TargetNodeID:  "dmz2",
				Enabled:       true,
				DialDirection: topology.DialSourceToTarget,
				TransportMode: topology.TransportDirectPushPull,
			},
		},
		ZonePolicies: []topology.ZonePolicy{
			{FromZone: "office", ToZone: "dmz", Allowed: true, RequireBastion: true, Reason: "DMZ requires SSH bastion"},
		},
	}
	if err := g.Recompute(); err != nil {
		t.Fatal(err)
	}

	pc := NewPeerClient("cp", "secret", true)
	defer pc.Close()

	// Third-party Control Plane calls dmz1 while passing the non-nil DMZ-internal direct edge e_dmz:
	// MUST resolve via cp->dmz1's incident SSH bastion instead of failing with PolicyBlockedError!
	hc, err := pc.clientForGraph(g, g.Edges["e_dmz"], g.Nodes["dmz1"], g.Nodes["cp"])
	if err != nil {
		t.Fatalf("expected third-party orchestrator to reuse incident bastion, got error: %v", err)
	}
	if hc == nil || hc == pc.getDirectClient() {
		t.Fatalf("expected bastion HTTP client, not direct client")
	}
}
