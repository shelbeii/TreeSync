package model

import (
	"encoding/json"
	"testing"

	"github.com/treesync/treesync/internal/topology"
)

func TestConfigDigestStableAcrossBastionConfigPersistence(t *testing.T) {
	topo, err := topology.NewTopology(3, []*topology.Node{
		{ID: "hq", Role: "group"},
		{
			ID: "east", ParentID: "hq", Role: "branch", TransportMode: topology.TransportSSHBastion,
			Bastion: topology.BastionConfig{Enabled: true, Host: "gateway", Password: "fixture", PrivateKeyPEM: "fixture-key"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &ClusterConfig{Version: 3, Topology: topo}
	digest := ComputeConfigDigest(cfg)
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var restored ClusterConfig
	if err := json.Unmarshal(raw, &restored); err != nil {
		t.Fatal(err)
	}
	if err := restored.Topology.Recompute(); err != nil {
		t.Fatal(err)
	}
	bastion := restored.Topology.Nodes["east"].Bastion
	if !bastion.HasPassword || !bastion.HasPrivateKey || bastion.Password != "" || bastion.PrivateKeyPEM != "" {
		t.Fatal("fixture did not preserve credential presence while redacting the secrets")
	}
	if got := ComputeConfigDigest(&restored); got != digest {
		t.Fatalf("config digest changed across persistence: %s -> %s", digest, got)
	}
	legacy := computeConfigDigest(&restored, true)
	if legacy == digest || !MatchesStoredConfigDigest(&restored, digest, legacy) {
		t.Fatal("legacy persisted metadata must continue to match")
	}
	restored.Topology.Nodes["east"].Bastion.Host = "another-gateway"
	newDigest := ComputeConfigDigest(&restored)
	if newDigest == digest || MatchesStoredConfigDigest(&restored, newDigest, legacy) {
		t.Fatal("a real topology change must still be detected")
	}
}
