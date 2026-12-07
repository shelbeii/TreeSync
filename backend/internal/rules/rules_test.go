package rules

import (
	"testing"

	"github.com/treesync/treesync/internal/topology"
)

func TestSelectiveFilteringAndRouting(t *testing.T) {
	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "group-hq", ParentID: "", Online: true},
		{ID: "branch-east", ParentID: "group-hq", Online: true},
		{ID: "branch-west", ParentID: "group-hq", Online: true},
		{ID: "station-e1", ParentID: "branch-east", Online: true},
		{ID: "station-e2", ParentID: "branch-east", Online: true},
		{ID: "station-w1", ParentID: "branch-west", Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}

	rule := &SyncRule{
		TableName:      "biz_work_orders",
		Enabled:        true,
		PrimaryKey:     "order_id",
		ScopeType:      ScopeSubtreeRouted,
		OwnerColumn:    "station_id",
		Direction:      DirectionBidirectional,
		ExcludeColumns: []string{"local_cache_tag"},
		RowFilters: []FilterCondition{
			{Column: "status", Op: "!=", Value: "LOCAL_DRAFT"},
			{Column: "amount", Op: ">=", Value: 100},
		},
	}

	// Row filter checks
	if rule.MatchesRow(map[string]any{"status": "LOCAL_DRAFT", "amount": 500}) {
		t.Fatal("LOCAL_DRAFT should be filtered out")
	}
	if rule.MatchesRow(map[string]any{"status": "OPEN", "amount": 50}) {
		t.Fatal("amount < 100 should be filtered out")
	}
	if !rule.MatchesRow(map[string]any{"status": "OPEN", "amount": 500}) {
		t.Fatal("valid row should match")
	}

	// Column projection excludes local_cache_tag while keeping PK & owner_column
	proj := rule.ProjectColumns(map[string]any{
		"order_id": "WO-1", "station_id": "station-e1", "title": "Inspect", "local_cache_tag": "secret",
	})
	if _, exists := proj["local_cache_tag"]; exists {
		t.Fatal("excluded column should be stripped")
	}
	if proj["order_id"] != "WO-1" || proj["station_id"] != "station-e1" {
		t.Fatal("PK and owner column must be preserved")
	}

	// Subtree routing checks for row owned by station-e1
	scope := rule.ComputeTargetScope(topo, "station-e1")
	if !scope["station-e1"] || !scope["branch-east"] || !scope["group-hq"] {
		t.Fatalf("expected scope {station-e1, branch-east, group-hq}, got %v", scope)
	}
	if scope["branch-west"] || scope["station-e2"] || scope["station-w1"] {
		t.Fatalf("data leaked outside owner ancestry: %v", scope)
	}

	// Hop-by-hop loop-free routing theorem at branch-east for event from station-e1:
	// Must route UP to group-hq, must NOT reflect back to station-e1, must NOT route to station-e2!
	if !ShouldRouteToNeighbor(topo, "branch-east", "group-hq", "station-e1", "station-e1", scope) {
		t.Fatal("branch-east must relay station-e1 event up to group-hq")
	}
	if ShouldRouteToNeighbor(topo, "branch-east", "station-e1", "station-e1", "station-e1", scope) {
		t.Fatal("branch-east must NEVER reflect event back to station-e1")
	}
	if ShouldRouteToNeighbor(topo, "branch-east", "station-e2", "station-e1", "station-e1", scope) {
		t.Fatal("branch-east must NOT send station-e1 event to sibling station-e2")
	}

	// Ownership migration: station-e1 -> station-w1
	mig := rule.ComputeOwnershipMigration(topo, "station-e1", "station-w1")
	if !mig.UpdateNodes["group-hq"] || len(mig.UpdateNodes) != 1 {
		t.Fatalf("expected only group-hq in UpdateNodes, got %v", mig.UpdateNodes)
	}
	if !mig.UpsertNodes["branch-west"] || !mig.UpsertNodes["station-w1"] {
		t.Fatalf("expected branch-west & station-w1 in UpsertNodes, got %v", mig.UpsertNodes)
	}
	if !mig.RevokeNodes["branch-east"] || !mig.RevokeNodes["station-e1"] {
		t.Fatalf("expected branch-east & station-e1 in RevokeNodes, got %v", mig.RevokeNodes)
	}
}

func TestWildcardRules_MatchingAndExclusion(t *testing.T) {
	allRule := &SyncRule{
		ID:            "rule-whole-db",
		TableName:     "*",
		ExcludeTables: []string{"tmp_*", "local_audit_logs"},
		Enabled:       true,
		SyncDDL:       true,
		AutoDiscover:  true,
	}
	allRule.Normalize()

	if !allRule.IsWildcard() {
		t.Fatal("expected IsWildcard()=true for '*'")
	}
	if allRule.PrimaryKey != "" {
		t.Fatalf("wildcard rule must keep PrimaryKey empty for per-table auto-detection, got %q", allRule.PrimaryKey)
	}
	if allRule.ScopeType != ScopeBroadcast {
		t.Fatalf("wildcard rule without OwnerColumn should default to BROADCAST, got %s", allRule.ScopeType)
	}
	if !allRule.MatchesTable("biz_orders") || !allRule.MatchesTable("departments") {
		t.Fatal("expected normal business tables to match '*'")
	}
	for _, blocked := range []string{"_sync_outbox", "_sync_row_meta", "sqlite_sequence", "tmp_import_1", "local_audit_logs"} {
		if allRule.MatchesTable(blocked) {
			t.Fatalf("table %q must be excluded by MatchesTable", blocked)
		}
	}

	prefixRule := &SyncRule{TableName: "erp_*", Enabled: true}
	prefixRule.Normalize()
	if !prefixRule.MatchesTable("erp_orders") || prefixRule.MatchesTable("hr_staff") {
		t.Fatal("glob prefix matching failed")
	}
}

func TestRowFilters_NullAndTypedComparisons(t *testing.T) {
	ruleNum := &SyncRule{
		TableName:  "biz_orders",
		PrimaryKey: "id",
		RowFilters: []FilterCondition{{Column: "amount", Op: ">", Value: 100}},
	}
	if ruleNum.MatchesRow(map[string]any{"id": "1", "amount": nil}) {
		t.Fatal("SQL NULL > 100 must evaluate to false (never string-compare '<nil>' > '100')")
	}
	if !ruleNum.MatchesRow(map[string]any{"id": "1", "amount": int64(250)}) {
		t.Fatal("int64(250) > 100 must be true")
	}

	ruleNotEq := &SyncRule{
		TableName:  "biz_orders",
		PrimaryKey: "id",
		RowFilters: []FilterCondition{{Column: "status", Op: "!=", Value: "LOCAL_DRAFT"}},
	}
	if !ruleNotEq.MatchesRow(map[string]any{"id": "1", "status": nil}) {
		t.Fatal("NULL != 'LOCAL_DRAFT' should evaluate to true")
	}
	if ruleNotEq.MatchesRow(map[string]any{"id": "1", "status": []byte("LOCAL_DRAFT")}) {
		t.Fatal("[]byte('LOCAL_DRAFT') != 'LOCAL_DRAFT' must evaluate to false")
	}

	ruleNullOps := &SyncRule{
		TableName:      "biz_orders",
		PrimaryKey:     "id",
		IncludeColumns: []string{"title"},
		RowFilters: []FilterCondition{
			{Column: "deleted_at", Op: "is_null"},
			{Column: "tenant_id", Op: "is_not_null"},
		},
	}
	if !ruleNullOps.MatchesRow(map[string]any{"id": "1", "deleted_at": nil, "tenant_id": "t1"}) {
		t.Fatal("is_null / is_not_null failed on valid row")
	}
	if ruleNullOps.MatchesRow(map[string]any{"id": "1", "deleted_at": "2026-01-01", "tenant_id": "t1"}) {
		t.Fatal("is_null must return false on non-nil value")
	}
	proj := ruleNullOps.ProjectColumns(map[string]any{"id": "1", "title": "A", "deleted_at": nil, "tenant_id": "t1", "extra": "x"})
	if _, ok := proj["tenant_id"]; !ok {
		t.Fatal("ProjectColumns must preserve RowFilters columns so downstream nodes can re-evaluate filters")
	}
}
