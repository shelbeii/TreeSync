package rules

import (
	"testing"

	"github.com/treesync/treesync/internal/topology"
)

func TestRound4_NormalizeTrimsColumnAndFilterWhitespace(t *testing.T) {
	et := &EdgeTableRule{
		ID:             "r1",
		Enabled:        true,
		SourceTable:    " users ",
		TargetTable:    " users_ods ",
		PrimaryKey:     " id ",
		ExcludeTables:  []string{" tmp_* ", "  "},
		IncludeColumns: []string{" id ", " name ", ""},
		ExcludeColumns: []string{" password ", " secret_key "},
		RowFilters: []FilterCondition{
			{Column: " status ", Op: "=", Value: "ACTIVE"},
		},
		ColumnTransforms: []ColumnTransform{
			{Column: " phone ", Type: TransformMaskPhone},
		},
		ColumnMapping: map[string]string{
			" full_name ": " display_name ",
		},
	}
	et.Normalize()

	if et.SourceTable != "users" || et.TargetTable != "users_ods" || et.PrimaryKey != "id" {
		t.Fatalf("unexpected trimmed table/pk: %+v", et)
	}
	if len(et.ExcludeTables) != 1 || et.ExcludeTables[0] != "tmp_*" {
		t.Fatalf("expected trimmed ExcludeTables=[tmp_*], got %+v", et.ExcludeTables)
	}
	if len(et.ExcludeColumns) != 2 || et.ExcludeColumns[0] != "password" || et.ExcludeColumns[1] != "secret_key" {
		t.Fatalf("expected trimmed ExcludeColumns, got %+v", et.ExcludeColumns)
	}
	if len(et.IncludeColumns) != 2 || et.IncludeColumns[0] != "id" || et.IncludeColumns[1] != "name" {
		t.Fatalf("expected trimmed IncludeColumns, got %+v", et.IncludeColumns)
	}
	if et.RowFilters[0].Column != "status" {
		t.Fatalf("expected trimmed RowFilter.Column=status, got %q", et.RowFilters[0].Column)
	}
	if et.ColumnTransforms[0].Column != "phone" {
		t.Fatalf("expected trimmed ColumnTransform.Column=phone, got %q", et.ColumnTransforms[0].Column)
	}
	if et.ColumnMapping["full_name"] != "display_name" {
		t.Fatalf("expected trimmed ColumnMapping, got %+v", et.ColumnMapping)
	}

	// Verify SyncRule.Normalize() matches too
	sr := &SyncRule{
		ID:             "sr1",
		TableName:      " users ",
		PrimaryKey:     " id ",
		ExcludeTables:  []string{" bak_* "},
		IncludeColumns: []string{" id "},
		ExcludeColumns: []string{" password "},
		RowFilters:     []FilterCondition{{Column: " region ", Op: "=", Value: "east"}},
	}
	sr.Normalize()
	if sr.ExcludeColumns[0] != "password" || sr.RowFilters[0].Column != "region" || sr.ExcludeTables[0] != "bak_*" {
		t.Fatalf("SyncRule.Normalize failed to trim fields: %+v", sr)
	}
}

func TestRound4_ConvertTreeWildcardSubtreeExcludesSpecificOverrides(t *testing.T) {
	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Name: "HQ", Level: 0, Role: "group", Online: true},
		{ID: "east", Name: "East", ParentID: "hq", Level: 1, Role: "branch", Online: true},
		{ID: "west", Name: "West", ParentID: "hq", Level: 1, Role: "branch", Online: true},
	})
	if err != nil {
		t.Fatalf("NewTopology: %v", err)
	}

	legacy := []*SyncRule{
		{
			ID:               "r-wild",
			TableName:        "*",
			Enabled:          true,
			ScopeType:        ScopeSubtreeRouted,
			OwnerMode:        OwnerModeColumn,
			OwnerColumn:      "owner_node_id",
			Direction:        DirectionBidirectional,
			ConflictStrategy: ConflictHLCLWW,
		},
		{
			ID:               "r-down",
			TableName:        "price_catalog",
			PrimaryKey:       "id",
			Enabled:          true,
			ScopeType:        ScopeBroadcast,
			Direction:        DirectionDownOnly,
			ConflictStrategy: ConflictHLCLWW,
		},
		{
			ID:        "r-disabled",
			TableName: "secret_audit",
			Enabled:   false,
			ScopeType: ScopeBroadcast,
			Direction: DirectionBidirectional,
		},
	}

	g, tpls, bindings, _, err := ConvertTreeConfigToGraphChecked(topo, legacy)
	if err != nil {
		t.Fatalf("ConvertTreeConfigToGraphChecked: %v", err)
	}

	for edgeID, edge := range g.Edges {
		eff := ResolveEffectiveEdgeRules(edge, tpls, bindings)
		if edge.SourceNodeID == "east" && edge.TargetNodeID == "hq" {
			if m, _ := MatchEdgeTableRule(eff, "price_catalog"); m != nil {
				t.Fatalf("DOWN_ONLY table price_catalog leaked onto upward edge %s via rule %+v", edgeID, m)
			}
			if m, _ := MatchEdgeTableRule(eff, "secret_audit"); m != nil {
				t.Fatalf("disabled table secret_audit leaked onto upward edge %s via rule %+v", edgeID, m)
			}
			if m, _ := MatchEdgeTableRule(eff, "biz_orders"); m == nil {
				t.Fatalf("regular wildcard table biz_orders should still match upward edge %s", edgeID)
			}
		}
		if edge.SourceNodeID == "hq" && edge.TargetNodeID == "east" {
			if m, _ := MatchEdgeTableRule(eff, "secret_audit"); m != nil {
				t.Fatalf("disabled table secret_audit leaked onto downward edge %s via rule %+v", edgeID, m)
			}
		}
	}
}

func TestRound4_ValidateGraph_ConvertedThreeTierTreeIsNotCycle(t *testing.T) {
	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Name: "HQ", Level: 0, Role: "group", Online: true},
		{ID: "branch", Name: "Branch", ParentID: "hq", Level: 1, Role: "branch", Online: true},
		{ID: "station", Name: "Station", ParentID: "branch", Level: 2, Role: "station", Online: true},
	})
	if err != nil {
		t.Fatalf("NewTopology: %v", err)
	}
	legacy := []*SyncRule{
		{
			ID:               "r-orders",
			TableName:        "orders",
			PrimaryKey:       "id",
			Enabled:          true,
			ScopeType:        ScopeSubtreeRouted,
			OwnerMode:        OwnerModeColumn,
			OwnerColumn:      "owner_node_id",
			Direction:        DirectionBidirectional,
			ConflictStrategy: ConflictHLCLWW,
		},
	}
	g, tpls, bindings, _, err := ConvertTreeConfigToGraphChecked(topo, legacy)
	if err != nil {
		t.Fatalf("ConvertTreeConfigToGraphChecked: %v", err)
	}
	// Use distinct convergent strategies on the two independent 2-node hops:
	// hq <-> branch uses FIELD_MERGE, branch <-> station uses HLC_LWW.
	// Before Round 4's simple-node-path BFS fix, revisiting branch falsely flagged a 3-node cycle
	// {hq, branch, station} and failed validation with CYCLE_INCONSISTENT_CONFLICT_STRATEGY!
	for edgeID, edge := range g.Edges {
		b := bindings[edgeID]
		if b == nil {
			continue
		}
		if (edge.SourceNodeID == "hq" && edge.TargetNodeID == "branch") || (edge.SourceNodeID == "branch" && edge.TargetNodeID == "hq") {
			for _, tr := range b.TableRules {
				tr.ConflictStrategy = ConflictFieldMerge
			}
		}
	}
	rep := ValidateGraph(g, tpls, bindings, GraphValidationOptions{})
	if !rep.Valid {
		t.Fatalf("expected converted 3-tier acyclic tree to be valid, got errors: %+v", rep.Errors)
	}
	for _, c := range rep.Cycles {
		if len(c.NodeIDs) >= 3 {
			t.Fatalf("expected 0 multi-hop (>=3 node) cycles on 3-tier acyclic tree, got %+v", c)
		}
	}
	for _, w := range rep.Warnings {
		if w.Code == "MULTI_HOP_CYCLE_DETECTED" {
			t.Fatalf("unexpected false MULTI_HOP_CYCLE_DETECTED warning on acyclic tree: %+v", w)
		}
	}
}
