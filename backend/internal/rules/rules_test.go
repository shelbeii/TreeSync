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
