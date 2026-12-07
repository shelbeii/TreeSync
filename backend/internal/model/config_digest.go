package model

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"

	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/topology"
)

// ComputeConfigDigest computes a canonical deterministic SHA-256 digest (16 hex chars)
// over ClusterConfig's version, normalized topology nodes (with local credentials stripped),
// and sorted normalized sync rules.
func ComputeConfigDigest(cfg *ClusterConfig) string {
	return computeConfigDigest(cfg, false)
}

// MatchesStoredConfigDigest also recognizes digests written before credential
// presence flags were excluded. Only persisted metadata should use this fallback.
func MatchesStoredConfigDigest(cfg *ClusterConfig, digest, stored string) bool {
	return stored == digest || stored == computeConfigDigest(cfg, true)
}

func computeConfigDigest(cfg *ClusterConfig, keepLegacyCredentialFlags bool) string {
	if cfg == nil {
		return ""
	}
	type canonicalPayload struct {
		Version int64             `json:"version"`
		Nodes   []*topology.Node  `json:"nodes,omitempty"`
		Rules   []*rules.SyncRule `json:"rules,omitempty"`
	}
	p := canonicalPayload{Version: cfg.Version}
	if cfg.Topology != nil {
		tc := cfg.Topology.Clone()
		ids := make([]string, 0, len(tc.Nodes))
		for id := range tc.Nodes {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		p.Nodes = make([]*topology.Node, 0, len(ids))
		for _, id := range ids {
			n := tc.Nodes[id]
			if n == nil {
				continue
			}
			cp := *n
			cp.DB.DSN = ""
			cp.Bastion.Password = ""
			cp.Bastion.PrivateKeyPEM = ""
			if !keepLegacyCredentialFlags {
				cp.Bastion.HasPassword = false
				cp.Bastion.HasPrivateKey = false
			}
			cp.BizCodes = topology.NormalizeBizCodes(cp.BizCodes)
			p.Nodes = append(p.Nodes, &cp)
		}
	}
	if len(cfg.Rules) > 0 {
		rs := make([]*rules.SyncRule, 0, len(cfg.Rules))
		for _, r := range cfg.Rules {
			if r == nil {
				continue
			}
			cp := r.DeepCopy()
			cp.Normalize()
			rs = append(rs, cp)
		}
		sort.Slice(rs, func(i, j int) bool {
			if rs[i].TableName != rs[j].TableName {
				return rs[i].TableName < rs[j].TableName
			}
			return rs[i].ID < rs[j].ID
		})
		p.Rules = rs
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:8])
}
