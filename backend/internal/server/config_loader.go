package server

import (
	"fmt"
	"os"
	"time"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/topology"
	"gopkg.in/yaml.v3"
)

// NodeFileConfig is the production YAML configuration schema for `treesync serve --config node.yaml`.
type NodeFileConfig struct {
	NodeID          string            `yaml:"node_id"`
	ListenAddr      string            `yaml:"listen_addr"`       // Data plane bind address, e.g., ":18080"
	ConsoleAddr     string            `yaml:"console_addr"`      // Optional Web UI bind address, e.g., ":8080"
	ClusterSecret   string            `yaml:"cluster_secret"`    // Shared HMAC-SHA256 secret across nodes
	EnforceFirewall bool              `yaml:"enforce_firewall"`  // Enforce asymmetric firewall guard
	SyncIntervalMS  int               `yaml:"sync_interval_ms"`  // Sync loop interval in ms (default 1500)
	Nodes           []*topology.Node  `yaml:"nodes"`             // Full tree topology nodes
	Rules           []*rules.SyncRule `yaml:"rules"`             // Selective table/column/row sync rules
}

// LoadNodeFileConfig reads and validates a YAML node configuration file.
// Environment variable placeholders such as ${TREESYNC_MYSQL_PASSWORD} are expanded cleanly.
func LoadNodeFileConfig(path string) (*NodeFileConfig, *model.ClusterConfig, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, fmt.Errorf("read config %s: %w", path, err)
	}
	expanded := os.ExpandEnv(string(raw))
	var fc NodeFileConfig
	if err := yaml.Unmarshal([]byte(expanded), &fc); err != nil {
		return nil, nil, fmt.Errorf("parse yaml %s: %w", path, err)
	}
	if fc.NodeID == "" {
		return nil, nil, fmt.Errorf("node_id is required in %s", path)
	}
	if fc.ListenAddr == "" {
		fc.ListenAddr = ":18080"
	}
	if fc.SyncIntervalMS <= 0 {
		fc.SyncIntervalMS = 1500
	}

	topo, err := topology.NewTopology(1, fc.Nodes)
	if err != nil {
		return nil, nil, fmt.Errorf("invalid topology in %s: %w", path, err)
	}
	if _, ok := topo.Get(fc.NodeID); !ok {
		return nil, nil, fmt.Errorf("node_id %q not found in topology nodes list", fc.NodeID)
	}
	for _, r := range fc.Rules {
		r.Normalize()
	}

	clusterCfg := &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules:    fc.Rules,
	}
	return &fc, clusterCfg, nil
}

// SyncInterval returns the configured sync loop duration.
func (fc *NodeFileConfig) SyncInterval() time.Duration {
	if fc.SyncIntervalMS <= 0 {
		return 1500 * time.Millisecond
	}
	return time.Duration(fc.SyncIntervalMS) * time.Millisecond
}
