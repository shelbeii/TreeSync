package model

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"

	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/topology"
)

// ComputeGraphSyncDigest hashes only sync-affecting graph fields (ignoring pure UI Position & SubgraphGroup visual styling)
// so canvas drag-reposition updates can persist without churning DB triggers or CDC connections.
func ComputeGraphSyncDigest(cfg *ClusterConfig) string {
	if cfg == nil {
		return ""
	}
	if !cfg.IsGraphMode() {
		return computeConfigDigest(cfg, false)
	}
	return computeGraphConfigDigest(cfg, false, true)
}

// ComputeConfigDigest computes a canonical deterministic SHA-256 digest (16 hex chars)
// over ClusterConfig's version, normalized topology nodes (with local credentials stripped),
// and sorted normalized sync rules (or Graph nodes/edges/templates/bindings in graph mode).
func ComputeConfigDigest(cfg *ClusterConfig) string {
	return computeConfigDigest(cfg, false)
}

// MatchesStoredConfigDigest also recognizes digests written before credential
// presence flags were excluded. Only persisted metadata should use this fallback.
func MatchesStoredConfigDigest(cfg *ClusterConfig, digest, stored string) bool {
	if digest == "" || stored == "" {
		return false
	}
	return stored == digest || stored == computeConfigDigest(cfg, true)
}

func computeConfigDigest(cfg *ClusterConfig, keepLegacyCredentialFlags bool) string {
	if cfg == nil {
		return ""
	}
	if cfg.IsGraphMode() {
		return computeGraphConfigDigest(cfg, keepLegacyCredentialFlags, false)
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
			cp.Bastion.PrivateKeyPath = ""
			cp.Bastion.KnownHostsPath = ""
			if !keepLegacyCredentialFlags {
				cp.Bastion.HasPassword = false
				cp.Bastion.HasPrivateKey = false
				cp.Bastion.HasKnownHosts = false
			}
			if len(cp.Tags) > 0 {
				cp.Tags = append([]string(nil), cp.Tags...)
				sort.Strings(cp.Tags)
			}
			cp.BizCodes = topology.NormalizeBizCodes(cp.BizCodes)
			sort.Strings(cp.BizCodes)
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
			sort.Strings(cp.ExcludeTables)
			sort.Strings(cp.IncludeColumns)
			sort.Strings(cp.ExcludeColumns)
			sort.SliceStable(cp.RowFilters, func(i, j int) bool {
				if cp.RowFilters[i].Column != cp.RowFilters[j].Column {
					return cp.RowFilters[i].Column < cp.RowFilters[j].Column
				}
				if cp.RowFilters[i].Op != cp.RowFilters[j].Op {
					return cp.RowFilters[i].Op < cp.RowFilters[j].Op
				}
				return canonicalFilterValueKey(cp.RowFilters[i].Value) < canonicalFilterValueKey(cp.RowFilters[j].Value)
			})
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

func computeGraphConfigDigest(cfg *ClusterConfig, keepLegacyCredentialFlags bool, ignoreLayoutOnly bool) string {
	type canonicalGraphPayload struct {
		Version            int64                     `json:"version"`
		Mode               string                    `json:"mode"`
		ControlPlaneNodeID string                    `json:"control_plane_node_id,omitempty"`
		Nodes              []*topology.GraphNode     `json:"nodes,omitempty"`
		Edges              []*topology.SyncEdge      `json:"edges,omitempty"`
		Groups             []*topology.SubgraphGroup `json:"groups,omitempty"`
		ZonePolicies       []topology.ZonePolicy     `json:"zone_policies,omitempty"`
		Templates          []*rules.RuleTemplate     `json:"rule_templates,omitempty"`
		Bindings           []*rules.EdgeRuleBinding  `json:"edge_bindings,omitempty"`
	}
	p := canonicalGraphPayload{
		Version: cfg.Version,
		Mode:    "graph",
	}
	if ignoreLayoutOnly {
		p.Version = 0
	}
	normalizeEdgeTableRules := func(in []*rules.EdgeTableRule) []*rules.EdgeTableRule {
		if len(in) == 0 {
			return nil
		}
		out := make([]*rules.EdgeTableRule, 0, len(in))
		for _, r := range in {
			if r == nil {
				continue
			}
			rc := r.DeepCopy()
			rc.Normalize()
			if ignoreLayoutOnly {
				rc.Name = ""
				rc.Description = ""
			}
			sort.Strings(rc.ExcludeTables)
			sort.Strings(rc.IncludeColumns)
			sort.Strings(rc.ExcludeColumns)
			// Sort transforms by Column using SliceStable so multiple transforms on the SAME column
			// preserve their exact pipeline execution order (e.g. MASK_PHONE -> SHA256 != SHA256 -> MASK_PHONE).
			sort.SliceStable(rc.ColumnTransforms, func(i, j int) bool {
				return rc.ColumnTransforms[i].Column < rc.ColumnTransforms[j].Column
			})
			sort.SliceStable(rc.RowFilters, func(i, j int) bool {
				if rc.RowFilters[i].Column != rc.RowFilters[j].Column {
					return rc.RowFilters[i].Column < rc.RowFilters[j].Column
				}
				if rc.RowFilters[i].Op != rc.RowFilters[j].Op {
					return rc.RowFilters[i].Op < rc.RowFilters[j].Op
				}
				return canonicalFilterValueKey(rc.RowFilters[i].Value) < canonicalFilterValueKey(rc.RowFilters[j].Value)
			})
			out = append(out, rc)
		}
		sort.Slice(out, func(i, j int) bool {
			if out[i].SourceTable != out[j].SourceTable {
				return out[i].SourceTable < out[j].SourceTable
			}
			return out[i].ID < out[j].ID
		})
		return out
	}

	if cfg.Graph != nil {
		p.ControlPlaneNodeID = cfg.Graph.ControlPlaneNodeID
		for _, n := range cfg.Graph.AllNodesSorted() {
			cp := n.Clone()
			cp.Normalize()
			cp.DB.DSN = ""
			sort.Strings(cp.Tags)
			sort.Strings(cp.BizCodes)
			if ignoreLayoutOnly {
				cp.Position = topology.NodePosition{}
				cp.GroupID = ""
				cp.Name = ""
			}
			p.Nodes = append(p.Nodes, cp)
		}
		for _, e := range cfg.Graph.AllEdgesSorted() {
			cp := e.Clone()
			cp.Normalize()
			cp.Bastion.Password = ""
			cp.Bastion.PrivateKeyPEM = ""
			cp.Bastion.PrivateKeyPath = ""
			cp.Bastion.KnownHostsPath = ""
			sort.Strings(cp.RelayFromEdgeIDs)
			sort.Strings(cp.FailoverEdgeIDs)
			if !keepLegacyCredentialFlags {
				cp.Bastion.HasPassword = false
				cp.Bastion.HasPrivateKey = false
				cp.Bastion.HasKnownHosts = false
			}
			if ignoreLayoutOnly {
				cp.SourceHandle = ""
				cp.TargetHandle = ""
				cp.Name = ""
				cp.Description = ""
			}
			p.Edges = append(p.Edges, cp)
		}
		if !ignoreLayoutOnly && len(cfg.Graph.Groups) > 0 {
			gids := make([]string, 0, len(cfg.Graph.Groups))
			for id := range cfg.Graph.Groups {
				gids = append(gids, id)
			}
			sort.Strings(gids)
			for _, id := range gids {
				if grp := cfg.Graph.Groups[id]; grp != nil {
					gc := *grp
					gc.AutoDetected = false
					p.Groups = append(p.Groups, &gc)
				}
			}
		}
		if len(cfg.Graph.ZonePolicies) > 0 {
			p.ZonePolicies = append([]topology.ZonePolicy(nil), cfg.Graph.ZonePolicies...)
		}
	}
	if len(cfg.RuleTemplates) > 0 {
		tpls := make([]*rules.RuleTemplate, 0, len(cfg.RuleTemplates))
		for _, t := range cfg.RuleTemplates {
			if t == nil {
				continue
			}
			cp := t.DeepCopy()
			if ignoreLayoutOnly {
				cp.Name = ""
				cp.Description = ""
			}
			cp.TableRules = normalizeEdgeTableRules(cp.TableRules)
			tpls = append(tpls, cp)
		}
		sort.Slice(tpls, func(i, j int) bool { return tpls[i].ID < tpls[j].ID })
		p.Templates = tpls
	}
	if len(cfg.EdgeBindings) > 0 {
		eids := make([]string, 0, len(cfg.EdgeBindings))
		for id := range cfg.EdgeBindings {
			eids = append(eids, id)
		}
		sort.Strings(eids)
		for _, id := range eids {
			if b := cfg.EdgeBindings[id]; b != nil {
				cp := b.DeepCopy()
				if cp.EdgeID == "" {
					cp.EdgeID = id
				}
				cp.TableRules = normalizeEdgeTableRules(cp.TableRules)
				// Omit empty no-op binding shells so map presence of an empty binding never causes digest churn.
				if cp.TemplateID == "" && len(cp.TableRules) == 0 {
					continue
				}
				p.Bindings = append(p.Bindings, cp)
			}
		}
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:8])
}

func canonicalFilterValueKey(v any) string {
	if raw, err := json.Marshal(v); err == nil {
		return string(raw)
	}
	return ""
}
