package engine

import (
	"context"
	"fmt"
	"sort"

	"github.com/treesync/treesync/internal/rules"
)

type RuleTableImpact struct {
	TableName      string `json:"table_name"`
	PreviousRuleID string `json:"previous_rule_id,omitempty"`
	NextRuleID     string `json:"next_rule_id,omitempty"`
}

// PreviewLocalRuleImpact evaluates a draft against the same table catalog and precedence used by capture.
func (e *NodeEngine) PreviewLocalRuleImpact(ctx context.Context, before, after []*rules.SyncRule, draft *rules.SyncRule, replacedID string) ([]RuleTableImpact, []string, error) {
	tables, err := e.db.ListTables(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("read local table catalog: %w", err)
	}
	if tables == nil {
		tables = []string{}
	}
	sort.Strings(tables)
	previous, _, _ := e.resolveLocalRuleMap(ctx, before, tables)
	next, _, skipped := e.resolveLocalRuleMap(ctx, after, tables)
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	impacts := make([]RuleTableImpact, 0)
	for _, table := range tables {
		oldID, newID := enabledDeclaredRuleID(previous[table]), enabledDeclaredRuleID(next[table])
		if oldID != newID || newID == draft.ID || (replacedID != "" && oldID == replacedID) {
			impacts = append(impacts, RuleTableImpact{TableName: table, PreviousRuleID: oldID, NextRuleID: newID})
		}
	}
	var skippedMatching []string
	for _, table := range skipped {
		if draft.MatchesTable(table) {
			skippedMatching = append(skippedMatching, table)
		}
	}
	return impacts, skippedMatching, nil
}

func enabledDeclaredRuleID(rule *rules.SyncRule) string {
	if rule == nil || !rule.Enabled {
		return ""
	}
	if rule.DeclaredRuleID != "" {
		return rule.DeclaredRuleID
	}
	return rule.ID
}
