package rules

import (
	"testing"

	"github.com/treesync/treesync/internal/topology"
)

func TestValidateGraphBlocksLossyBidirectionalAndCycle(t *testing.T) {
	nodes := []*topology.GraphNode{
		{ID: "a", Online: true},
		{ID: "b", Online: true},
		{ID: "c", Online: true},
	}
	edges := []*topology.SyncEdge{
		{ID: "e-ab", SourceNodeID: "a", TargetNodeID: "b", Bidirectional: true, Enabled: true, RelayPolicy: topology.RelayAll},
	}
	g, err := topology.NewGraphTopology(1, nodes, edges, nil, nil)
	if err != nil {
		t.Fatalf("NewGraphTopology: %v", err)
	}
	bindings := map[string]*EdgeRuleBinding{
		"e-ab": {
			EdgeID: "e-ab",
			TableRules: []*EdgeTableRule{
				{
					ID:               "r1",
					Enabled:          true,
					SourceTable:      "orders",
					PrimaryKey:       "id",
					ConflictStrategy: ConflictHLCLWW,
					ColumnTransforms: []ColumnTransform{{Column: "phone", Type: TransformMaskPhone}},
				},
			},
		},
	}

	rep := ValidateGraph(g, nil, bindings, GraphValidationOptions{})
	if rep.Valid {
		t.Fatalf("expected bidirectional lossy transform to be rejected")
	}
	foundCode := false
	for _, e := range rep.Errors {
		if e.Code == "BIDIRECTIONAL_LOSSY_TRANSFORM" {
			foundCode = true
		}
	}
	if !foundCode {
		t.Fatalf("expected BIDIRECTIONAL_LOSSY_TRANSFORM, got %+v", rep.Errors)
	}

	// Now test 3-hop cycle with inconsistent conflict strategies
	edges3 := []*topology.SyncEdge{
		{ID: "e-ab", SourceNodeID: "a", TargetNodeID: "b", Enabled: true, RelayPolicy: topology.RelayAll},
		{ID: "e-bc", SourceNodeID: "b", TargetNodeID: "c", Enabled: true, RelayPolicy: topology.RelayAll},
		{ID: "e-ca", SourceNodeID: "c", TargetNodeID: "a", Enabled: true, RelayPolicy: topology.RelayAll},
	}
	g3, _ := topology.NewGraphTopology(1, nodes, edges3, nil, nil)
	b3 := map[string]*EdgeRuleBinding{
		"e-ab": {EdgeID: "e-ab", TableRules: []*EdgeTableRule{{ID: "r1", Enabled: true, SourceTable: "orders", PrimaryKey: "id", ConflictStrategy: ConflictHLCLWW}}},
		"e-bc": {EdgeID: "e-bc", TableRules: []*EdgeTableRule{{ID: "r2", Enabled: true, SourceTable: "orders", PrimaryKey: "id", ConflictStrategy: ConflictFieldMerge}}},
		"e-ca": {EdgeID: "e-ca", TableRules: []*EdgeTableRule{{ID: "r3", Enabled: true, SourceTable: "orders", PrimaryKey: "id", ConflictStrategy: ConflictHLCLWW}}},
	}
	rep3 := ValidateGraph(g3, nil, b3, GraphValidationOptions{})
	if rep3.Valid {
		t.Fatalf("expected 3-hop cycle with mixed conflict strategies to fail")
	}

	// Unify strategies to FIELD_MERGE -> valid with MULTI_HOP_CYCLE_DETECTED warning!
	b3["e-ab"].TableRules[0].ConflictStrategy = ConflictFieldMerge
	b3["e-ca"].TableRules[0].ConflictStrategy = ConflictFieldMerge
	rep3Safe := ValidateGraph(g3, nil, b3, GraphValidationOptions{})
	if !rep3Safe.Valid {
		t.Fatalf("expected pure lossless 3-hop cycle with unified FIELD_MERGE to be valid, got errors: %+v", rep3Safe.Errors)
	}
	if len(rep3Safe.Cycles) != 1 || !rep3Safe.Cycles[0].Safe {
		t.Fatalf("expected 1 safe cycle summary, got %+v", rep3Safe.Cycles)
	}
}

func TestValidateGraphDiamondAndFanInDetection(t *testing.T) {
	nodes := []*topology.GraphNode{
		{ID: "a", Online: true},
		{ID: "b", Online: true},
		{ID: "c", Online: true},
		{ID: "d", Online: true},
	}
	edges := []*topology.SyncEdge{
		{ID: "e-ab", SourceNodeID: "a", TargetNodeID: "b", Enabled: true, RelayPolicy: topology.RelayAll},
		{ID: "e-ac", SourceNodeID: "a", TargetNodeID: "c", Enabled: true, RelayPolicy: topology.RelayAll},
		{ID: "e-bd", SourceNodeID: "b", TargetNodeID: "d", Enabled: true, RelayPolicy: topology.RelayAll},
		{ID: "e-cd", SourceNodeID: "c", TargetNodeID: "d", Enabled: true, RelayPolicy: topology.RelayAll},
	}
	g, _ := topology.NewGraphTopology(1, nodes, edges, nil, nil)
	bindings := map[string]*EdgeRuleBinding{
		"e-ab": {EdgeID: "e-ab", TableRules: []*EdgeTableRule{{ID: "1", Enabled: true, SourceTable: "orders", PrimaryKey: "id", IncludeColumns: []string{"id", "title"}}}},
		"e-ac": {EdgeID: "e-ac", TableRules: []*EdgeTableRule{{ID: "2", Enabled: true, SourceTable: "orders", PrimaryKey: "id", IncludeColumns: []string{"id", "amount"}}}},
		"e-bd": {EdgeID: "e-bd", TableRules: []*EdgeTableRule{{ID: "3", Enabled: true, SourceTable: "orders", PrimaryKey: "id"}}},
		"e-cd": {EdgeID: "e-cd", TableRules: []*EdgeTableRule{{ID: "4", Enabled: true, SourceTable: "orders", PrimaryKey: "id"}}},
	}
	rep := ValidateGraph(g, nil, bindings, GraphValidationOptions{
		AutoIncTablesByNode: map[string]map[string]bool{"d": {"orders": true}},
	})
	if !rep.Valid {
		t.Fatalf("expected valid DAG with warnings, got errors: %+v", rep.Errors)
	}
	if len(rep.Diamonds) == 0 || !rep.Diamonds[0].DivergentProjection {
		t.Fatalf("expected divergent diamond detection, got %+v", rep.Diamonds)
	}
	if len(rep.FanIns) == 0 || !rep.FanIns[0].HasAutoIncRisk {
		t.Fatalf("expected Fan-In auto-inc risk detection, got %+v", rep.FanIns)
	}
}

func TestProjectAndTransformRowAndTreeConversion(t *testing.T) {
	rule := &EdgeTableRule{
		ID:             "r-mask",
		Enabled:        true,
		SourceTable:    "orders",
		TargetTable:    "ods_orders",
		PrimaryKey:     "id",
		ExcludeColumns: []string{"secret_cost"},
		ColumnMapping:  map[string]string{"title": "order_title"},
		ColumnTransforms: []ColumnTransform{
			{Column: "phone", Type: TransformMaskPhone},
			{Column: "email", Type: TransformMaskEmail},
			{Column: "_src_node", Type: TransformSourceNodeTag},
		},
	}
	out, tgt := ProjectAndTransformRow(rule, map[string]any{
		"id":          101,
		"title":       "Widget",
		"phone":       "13812345678",
		"email":       "alice@example.com",
		"secret_cost": 99.5,
	}, "orders", "shop-a")
	if tgt != "ods_orders" {
		t.Fatalf("target table got %q, want ods_orders", tgt)
	}
	if _, leaked := out["secret_cost"]; leaked {
		t.Fatalf("excluded column leaked")
	}
	if out["order_title"] != "Widget" {
		t.Fatalf("column rename failed: %+v", out)
	}
	if out["phone"] != "138****5678" {
		t.Fatalf("phone mask failed: got %v", out["phone"])
	}
	if out["email"] != "al***@example.com" {
		t.Fatalf("email mask failed: got %v", out["email"])
	}
	if out["_src_node"] != "shop-a" {
		t.Fatalf("source node tag failed: got %v", out["_src_node"])
	}

	// Verify Tree -> Graph conversion
	tree, err := topology.NewTopology(2, []*topology.Node{
		{ID: "hq", Name: "HQ", Role: "group", Online: true},
		{ID: "b1", Name: "Branch 1", Role: "branch", ParentID: "hq", TransportMode: topology.TransportReverseWSTunnel, Online: true},
		{ID: "s1", Name: "Station 1", Role: "station", ParentID: "b1", TransportMode: topology.TransportDirectPushPull, Online: true},
	})
	if err != nil {
		t.Fatalf("NewTopology: %v", err)
	}
	g, tpls, bnd := ConvertTreeConfigToGraph(tree, []*SyncRule{
		{ID: "r1", TableName: "sys_dict", Enabled: true, PrimaryKey: "k", ScopeType: ScopeBroadcast, Direction: DirectionBidirectional},
	})
	if len(g.Nodes) != 3 || len(g.Edges) != 2 || len(tpls) != 1 || len(bnd) != 2 {
		t.Fatalf("unexpected tree->graph output: nodes=%d edges=%d tpls=%d bnd=%d", len(g.Nodes), len(g.Edges), len(tpls), len(bnd))
	}
	vrep := ValidateGraph(g, tpls, bnd, GraphValidationOptions{})
	if !vrep.Valid {
		t.Fatalf("converted tree graph should be valid, got errors: %+v", vrep.Errors)
	}
}

func TestGraphAuditRegressions_ValidatorRulesAndConverter(t *testing.T) {
	// 1. 2-node unidirectional cycle (A->B + B->A) MUST detect CYCLE_LOSSY_TRANSFORM & CYCLE_NON_CONVERGENT_CONFLICT
	g2, err := topology.NewGraphTopology(1,
		[]*topology.GraphNode{
			{ID: "a", Name: "A", Priority: 10, Online: true},
			{ID: "b", Name: "B", Priority: 10, Online: true},
		},
		[]*topology.SyncEdge{
			{ID: "e-ab", SourceNodeID: "a", TargetNodeID: "b", Enabled: true, RelayPolicy: topology.RelayAll},
			{ID: "e-ba", SourceNodeID: "b", TargetNodeID: "a", Enabled: true, RelayPolicy: topology.RelayAll},
		}, nil, nil)
	if err != nil {
		t.Fatalf("NewGraphTopology: %v", err)
	}
	v2 := ValidateGraph(g2, nil, map[string]*EdgeRuleBinding{
		"e-ab": {EdgeID: "e-ab", TableRules: []*EdgeTableRule{
			{ID: "r1", Enabled: true, SourceTable: "orders", PrimaryKey: "id", ConflictStrategy: ConflictSourceWins,
				ColumnTransforms: []ColumnTransform{{Column: "phone", Type: TransformMaskPhone}}},
		}},
		"e-ba": {EdgeID: "e-ba", TableRules: []*EdgeTableRule{
			{ID: "r2", Enabled: true, SourceTable: "orders", PrimaryKey: "id", ConflictStrategy: ConflictSourceWins},
		}},
	}, GraphValidationOptions{})
	if v2.Valid {
		t.Fatalf("expected 2-node unidirectional cycle with lossy transform + SOURCE_WINS to FAIL")
	}
	var gotLossy, gotNonConv bool
	for _, d := range v2.Errors {
		if d.Code == "CYCLE_LOSSY_TRANSFORM" {
			gotLossy = true
		}
		if d.Code == "CYCLE_NON_CONVERGENT_CONFLICT" {
			gotNonConv = true
		}
	}
	if !gotLossy || !gotNonConv {
		t.Fatalf("expected both CYCLE_LOSSY_TRANSFORM and CYCLE_NON_CONVERGENT_CONFLICT, got %+v", v2.Errors)
	}

	// 2. nonRelayBreak preserves size-2 sub-SCC: A<->B (RelayAll) + B->C (RelayLocalOnly) + C->A (RelayAll)
	//    A<->B is still a live 2-node cycle even though B->C breaks the 3-node loop!
	gSub, _ := topology.NewGraphTopology(1,
		[]*topology.GraphNode{
			{ID: "a", Online: true}, {ID: "b", Online: true}, {ID: "c", Online: true},
		},
		[]*topology.SyncEdge{
			{ID: "e-ab", SourceNodeID: "a", TargetNodeID: "b", Bidirectional: true, Enabled: true, RelayPolicy: topology.RelayAll},
			{ID: "e-bc", SourceNodeID: "b", TargetNodeID: "c", Enabled: true, RelayPolicy: topology.RelayLocalOnly},
			{ID: "e-ca", SourceNodeID: "c", TargetNodeID: "a", Enabled: true, RelayPolicy: topology.RelayAll},
		}, nil, nil)
	vSub := ValidateGraph(gSub, nil, map[string]*EdgeRuleBinding{
		"e-ab": {EdgeID: "e-ab", TableRules: []*EdgeTableRule{{ID: "r1", Enabled: true, SourceTable: "t", PrimaryKey: "id", ConflictStrategy: ConflictFieldMerge}}},
		"e-bc": {EdgeID: "e-bc", TableRules: []*EdgeTableRule{{ID: "r2", Enabled: true, SourceTable: "t", PrimaryKey: "id", ConflictStrategy: ConflictFieldMerge}}},
		"e-ca": {EdgeID: "e-ca", TableRules: []*EdgeTableRule{{ID: "r3", Enabled: true, SourceTable: "t", PrimaryKey: "id", ConflictStrategy: ConflictFieldMerge}}},
	}, GraphValidationOptions{})
	if !vSub.Valid {
		t.Fatalf("expected safe sub-SCC to remain valid, got errors: %+v", vSub.Errors)
	}

	// 3. Renamed-table pipeline (A.orders -> B.ods_orders, B.orders -> A.ods_orders) MUST NOT emit false cycles
	gPipe, _ := topology.NewGraphTopology(1,
		[]*topology.GraphNode{{ID: "a", Online: true}, {ID: "b", Online: true}},
		[]*topology.SyncEdge{
			{ID: "e-ab", SourceNodeID: "a", TargetNodeID: "b", Enabled: true, RelayPolicy: topology.RelayAll},
			{ID: "e-ba", SourceNodeID: "b", TargetNodeID: "a", Enabled: true, RelayPolicy: topology.RelayAll},
		}, nil, nil)
	vPipe := ValidateGraph(gPipe, nil, map[string]*EdgeRuleBinding{
		"e-ab": {EdgeID: "e-ab", TableRules: []*EdgeTableRule{{ID: "r1", Enabled: true, SourceTable: "orders", TargetTable: "ods_orders", PrimaryKey: "id", ConflictStrategy: ConflictSourceWins}}},
		"e-ba": {EdgeID: "e-ba", TableRules: []*EdgeTableRule{{ID: "r2", Enabled: true, SourceTable: "orders", TargetTable: "ods_orders", PrimaryKey: "id", ConflictStrategy: ConflictSourceWins}}},
	}, GraphValidationOptions{})
	if !vPipe.Valid {
		t.Fatalf("renamed-table edges should NOT produce false cycle errors, got %+v", vPipe.Errors)
	}

	// 4. KnownTablesByNode expands wildcard `*` Fan-In detection
	gWild, _ := topology.NewGraphTopology(1,
		[]*topology.GraphNode{{ID: "s1", Online: true}, {ID: "s2", Online: true}, {ID: "wh", Online: true}},
		[]*topology.SyncEdge{
			{ID: "e1", SourceNodeID: "s1", TargetNodeID: "wh", Enabled: true},
			{ID: "e2", SourceNodeID: "s2", TargetNodeID: "wh", Enabled: true},
		}, nil, nil)
	vWild := ValidateGraph(gWild, nil, map[string]*EdgeRuleBinding{
		"e1": {EdgeID: "e1", TableRules: []*EdgeTableRule{{ID: "r1", Enabled: true, SourceTable: "*", ConflictStrategy: ConflictHLCLWW}}},
		"e2": {EdgeID: "e2", TableRules: []*EdgeTableRule{{ID: "r2", Enabled: true, SourceTable: "*", ConflictStrategy: ConflictHLCLWW}}},
	}, GraphValidationOptions{
		KnownTablesByNode: map[string][]string{"s1": {"biz_orders"}, "s2": {"biz_orders"}},
	})
	if len(vWild.FanIns) == 0 {
		t.Fatalf("expected wildcard Fan-In to be detected via KnownTablesByNode")
	}

	// 5. RowFilters is_not_null / is_null with nil expected value & wildcard specificity
	erNull := &EdgeTableRule{
		ID: "r-null", Enabled: true, SourceTable: "orders", PrimaryKey: "id",
		RowFilters: []FilterCondition{{Column: "paid_at", Op: "is_not_null", Value: nil}},
	}
	if !erNull.MatchesRow(map[string]any{"id": 1, "paid_at": "2026-01-01"}) {
		t.Fatalf("is_not_null with non-nil value and nil expected must return true")
	}
	if erNull.MatchesRow(map[string]any{"id": 1, "paid_at": nil}) {
		t.Fatalf("is_not_null with nil value must return false")
	}
	matchedRule, ok := MatchEdgeTableRule([]*EdgeTableRule{
		{ID: "broad", Enabled: true, SourceTable: "*"},
		{ID: "specific", Enabled: true, SourceTable: "biz_*"},
		{ID: "disabled-exact", Enabled: false, SourceTable: "biz_secret"},
	}, "biz_orders")
	if !ok || matchedRule.ID != "specific" {
		t.Fatalf("expected specific wildcard biz_* to beat *, got %+v", matchedRule)
	}
	if _, ok := MatchEdgeTableRule([]*EdgeTableRule{
		{ID: "broad", Enabled: true, SourceTable: "*"},
		{ID: "disabled-exact", Enabled: false, SourceTable: "biz_secret"},
	}, "biz_secret"); ok {
		t.Fatalf("disabled exact rule must suppress wildcard fallback")
	}

	// 6. ConvertTreeConfigToGraphChecked compiles SUBTREE_ROUTED+COLUMN & rejects AUTO_ORIGIN
	tree, _ := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Name: "HQ", Role: "group", Online: true},
		{ID: "b1", Name: "B1", Role: "branch", ParentID: "hq", Online: true, BizCodes: []string{"EAST"}},
	})
	if _, _, _, _, err := ConvertTreeConfigToGraphChecked(tree, []*SyncRule{
		{ID: "r-auto", TableName: "orders", Enabled: true, PrimaryKey: "id", ScopeType: ScopeSubtreeRouted, OwnerMode: OwnerModeAutoOrigin, Direction: DirectionBidirectional},
	}); err == nil {
		t.Fatalf("expected ConvertTreeConfigToGraphChecked to reject AUTO_ORIGIN non-lossless conversion")
	}
	cg, ctpls, cbnd, _, err := ConvertTreeConfigToGraphChecked(tree, []*SyncRule{
		{ID: "r-col", TableName: "orders", Enabled: true, PrimaryKey: "id", ScopeType: ScopeSubtreeRouted, OwnerMode: OwnerModeColumn, OwnerColumn: "org_id", Direction: DirectionBidirectional},
	})
	if err != nil {
		t.Fatalf("ConvertTreeConfigToGraphChecked(COLUMN) failed: %v", err)
	}
	if len(cg.Edges) < 2 {
		t.Fatalf("expected SUBTREE_ROUTED+COLUMN to split into directional edges with row filters, got %d edges", len(cg.Edges))
	}
	if rep := ValidateGraph(cg, ctpls, cbnd, GraphValidationOptions{}); !rep.Valid {
		t.Fatalf("converted SUBTREE_ROUTED+COLUMN graph must be valid, got errors: %+v", rep.Errors)
	}
}
