package cluster

import (
	"context"
	"fmt"
	"sort"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

type RuleVersionMismatchError struct {
	Expected int64
	Current  int64
}

func (e *RuleVersionMismatchError) Error() string {
	return fmt.Sprintf("configuration changed: preview v%d, current v%d; preview again before publishing", e.Expected, e.Current)
}

type RuleImpactPreview struct {
	ConfigVersion  int64                    `json:"config_version"`
	CatalogNodeID  string                   `json:"catalog_node_id"`
	Draft          *rules.SyncRule          `json:"draft"`
	ReplacesRuleID string                   `json:"replaces_rule_id,omitempty"`
	Tables         []engine.RuleTableImpact `json:"tables"`
	SkippedTables  []string                 `json:"skipped_no_pk_tables,omitempty"`
	ReceiverIDs    []string                 `json:"possible_receiver_ids"`
}

func normalizeRuleDraft(rule *rules.SyncRule) error {
	if rule.TableName == "" {
		return fmt.Errorf("table_name is required")
	}
	if rule.ID == "" {
		rule.ID = "rule-" + rule.TableName
	}
	rule.Normalize()
	if rule.ScopeType != rules.ScopeSubtreeRouted || rule.EffectiveOwnerMode() != rules.OwnerModeLookup {
		return nil
	}
	if rule.OwnerColumn == "" {
		return fmt.Errorf("owner_column (business key column) is required for LOOKUP owner_mode")
	}
	if rule.OwnerLookup == nil || rule.OwnerLookup.Table == "" || rule.OwnerLookup.KeyColumn == "" || rule.OwnerLookup.ValueColumn == "" {
		return fmt.Errorf("owner_lookup (table, key_column, value_column) is required for LOOKUP owner_mode")
	}
	for _, ident := range []string{rule.OwnerColumn, rule.OwnerLookup.Table, rule.OwnerLookup.KeyColumn, rule.OwnerLookup.ValueColumn} {
		if err := storage.ValidateIdentifier(ident); err != nil {
			return fmt.Errorf("invalid lookup identifier %q: %w", ident, err)
		}
	}
	return nil
}

func stageRuleDraft(existing []*rules.SyncRule, rule *rules.SyncRule) ([]*rules.SyncRule, string, error) {
	next := append([]*rules.SyncRule(nil), existing...)
	idIdx := -1
	tableIdx := -1
	for i, current := range existing {
		if rule.ID != "" && current.ID == rule.ID {
			idIdx = i
		}
		if rule.TableName != "" && current.TableName == rule.TableName {
			tableIdx = i
		}
	}
	if idIdx >= 0 {
		if tableIdx >= 0 && tableIdx != idIdx {
			return nil, "", fmt.Errorf("table %q is already managed by another rule (%s)", rule.TableName, existing[tableIdx].ID)
		}
		next[idIdx] = rule.DeepCopy()
		return next, existing[idIdx].ID, nil
	}
	if tableIdx >= 0 {
		next[tableIdx] = rule.DeepCopy()
		return next, existing[tableIdx].ID, nil
	}
	return append(next, rule.DeepCopy()), "", nil
}

// PreviewRule reads the control node's catalog without installing triggers or publishing configuration.
func (m *Manager) PreviewRule(ctx context.Context, draft *rules.SyncRule) (*RuleImpactPreview, error) {
	draft = draft.DeepCopy()
	if err := normalizeRuleDraft(draft); err != nil {
		return nil, err
	}
	m.mu.RLock()
	cfg := m.cloneConfigLocked()
	root := m.agents[m.rootID]
	m.mu.RUnlock()
	if root == nil || cfg.Topology == nil {
		return nil, fmt.Errorf("root agent or topology unavailable")
	}
	next, replaced, err := stageRuleDraft(cfg.Rules, draft)
	if err != nil {
		return nil, err
	}
	tables, skipped, err := root.Engine.PreviewLocalRuleImpact(ctx, cfg.Rules, next, draft, replaced)
	if err != nil {
		return nil, err
	}
	return &RuleImpactPreview{
		ConfigVersion: cfg.Version, CatalogNodeID: root.Engine.NodeID(), Draft: draft,
		ReplacesRuleID: replaced, Tables: tables, SkippedTables: skipped,
		ReceiverIDs: possibleRuleReceivers(cfg.Topology, draft),
	}, nil
}

// possibleRuleReceivers describes topology-level candidates. Data-dependent owners and filters
// are evaluated when changes are captured. Paused nodes are included in the configuration scope.
func possibleRuleReceivers(topo *topology.Topology, rule *rules.SyncRule) []string {
	ids := make([]string, 0)
	if !rule.Enabled || len(topo.Nodes) < 2 {
		return ids
	}
	for id, node := range topo.Nodes {
		canReceiveFromBelow := rule.Direction != rules.DirectionDownOnly && len(topo.ChildrenOf(id)) > 0
		canReceiveFromAbove := rule.Direction != rules.DirectionUpOnly && node.ParentID != ""
		if canReceiveFromBelow || canReceiveFromAbove {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	return ids
}
