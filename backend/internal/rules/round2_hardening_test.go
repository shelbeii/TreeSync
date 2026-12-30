package rules

import (
	"testing"

	"github.com/treesync/treesync/internal/topology"
)

func TestToBigRatExact_RejectsHugeExponentDoS(t *testing.T) {
	if _, ok := toBigRatExact("1e999999999"); ok {
		t.Fatal("expected huge positive exponent to be rejected")
	}
	if _, ok := toBigRatExact("1e-999999999"); ok {
		t.Fatal("expected huge negative exponent to be rejected")
	}
	if _, ok := toBigRatExact("123.456"); !ok {
		t.Fatal("expected normal decimal string to succeed")
	}
	if _, ok := toBigRatExact("1.5e20"); !ok {
		t.Fatal("expected normal scientific notation to succeed")
	}
}

func TestMatchEdgeTargetRuleForSource_DisabledRenameDoesNotMaskWildcard(t *testing.T) {
	edgeRules := []*EdgeTableRule{
		{
			ID:          "r-disabled-rename",
			SourceTable: "orders_legacy",
			TargetTable: "orders",
			Enabled:     false,
		},
		{
			ID:          "r-wild",
			SourceTable: "*",
			Enabled:     true,
		},
	}
	matched, _ := MatchEdgeTargetRuleForSource(edgeRules, "orders", "")
	if matched == nil || matched.ID != "r-wild" {
		t.Fatalf("expected wildcard rule r-wild to match target 'orders' when rename rule is from 'orders_legacy', got %+v", matched)
	}
}

func TestConvertTreeConfigToGraphChecked_ExcludesDisabledRoutedTablesAndOverlappingWildcards(t *testing.T) {
	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Name: "HQ", Level: 0},
		{ID: "branch-a", Name: "Branch A", ParentID: "hq", Level: 1},
	})
	if err != nil {
		t.Fatalf("NewTopology: %v", err)
	}
	treeRules := []*SyncRule{
		{
			ID:        "r-routed-auto",
			TableName: "secret_orders",
			ScopeType: ScopeSubtreeRouted,
			OwnerMode: OwnerModeAutoOrigin,
			Enabled:   false,
		},
		{
			ID:               "r-biz",
			TableName:        "biz_*",
			ScopeType:        ScopeBroadcast,
			Direction:        DirectionDownOnly,
			ConflictStrategy: ConflictFieldMerge,
			Enabled:          true,
		},
		{
			ID:        "r-all",
			TableName: "*",
			ScopeType: ScopeBroadcast,
			Enabled:   true,
		},
	}

	_, templates, bindings, _, err := ConvertTreeConfigToGraphChecked(topo, treeRules)
	if err != nil {
		t.Fatalf("ConvertTreeConfigToGraphChecked: %v", err)
	}
	var checkedStar bool
	checkRuleList := func(label string, list []*EdgeTableRule) {
		for _, er := range list {
			if er.SourceTable == "*" && er.Enabled {
				checkedStar = true
				hasSecret := false
				hasBiz := false
				for _, ex := range er.ExcludeTables {
					if ex == "secret_orders" {
						hasSecret = true
					}
					if ex == "biz_*" {
						hasBiz = true
					}
				}
				if !hasSecret {
					t.Fatalf("expected '*' rule in %s to exclude disabled routed table 'secret_orders', excludes=%v", label, er.ExcludeTables)
				}
				if !hasBiz {
					t.Fatalf("expected '*' rule in %s to exclude narrower wildcard 'biz_*', excludes=%v", label, er.ExcludeTables)
				}
			}
		}
	}
	for _, tpl := range templates {
		checkRuleList("template:"+tpl.ID, tpl.TableRules)
	}
	for _, b := range bindings {
		checkRuleList("binding:"+b.EdgeID, b.TableRules)
	}
	if !checkedStar {
		t.Fatal("expected at least one enabled '*' edge rule in converted bindings")
	}
}

func TestValidateGraph_CrossWildcardCycleAndRenamedFanInAutoInc(t *testing.T) {
	gt, err := topology.NewGraphTopology(1,
		[]*topology.GraphNode{
			{ID: "n1", Name: "N1", Online: true},
			{ID: "n2", Name: "N2", Online: true},
		},
		[]*topology.SyncEdge{
			{ID: "e12", SourceNodeID: "n1", TargetNodeID: "n2", Bidirectional: false, Enabled: true},
			{ID: "e21", SourceNodeID: "n2", TargetNodeID: "n1", Bidirectional: false, Enabled: true},
		},
		nil, nil,
	)
	if err != nil {
		t.Fatalf("NewGraphTopology: %v", err)
	}
	// Cross-wildcard cycle: biz_* (n1->n2) and *_orders (n2->n1) intersect on witness "biz__orders"
	// with differing schemas/filters (lossy cycle).
	bindings := map[string]*EdgeRuleBinding{
		"e12": {
			EdgeID: "e12",
			TableRules: []*EdgeTableRule{
				{
					ID:               "r1",
					SourceTable:      "biz_*",
					Enabled:          true,
					ConflictStrategy: ConflictSourceWins,
					ColumnTransforms: []ColumnTransform{{Column: "phone", Type: TransformMaskPhone}},
				},
			},
		},
		"e21": {
			EdgeID: "e21",
			TableRules: []*EdgeTableRule{
				{
					ID:               "r2",
					SourceTable:      "*_orders",
					Enabled:          true,
					ConflictStrategy: ConflictSourceWins,
				},
			},
		},
	}
	res := ValidateGraph(gt, nil, bindings, GraphValidationOptions{})
	foundCycleWarn := false
	for _, iss := range append(res.Errors, res.Warnings...) {
		if iss.Code == "CYCLE_LOSSY_TRANSFORM" || iss.Code == "CYCLE_NON_CONVERGENT_CONFLICT" || iss.Code == "MULTI_HOP_CYCLE_DETECTED" {
			foundCycleWarn = true
			break
		}
	}
	if !foundCycleWarn {
		t.Fatalf("expected cross-wildcard cycle diagnostic for biz_* <-> *_orders, got errors=%+v warnings=%+v", res.Errors, res.Warnings)
	}

	// Renamed Fan-In with auto-inc PK on source table "legacy_orders" -> target "orders"
	gt2, err := topology.NewGraphTopology(1,
		[]*topology.GraphNode{
			{ID: "s1", Name: "S1", Online: true},
			{ID: "s2", Name: "S2", Online: true},
			{ID: "hub", Name: "Hub", Online: true},
		},
		[]*topology.SyncEdge{
			{ID: "e1", SourceNodeID: "s1", TargetNodeID: "hub", Bidirectional: false, Enabled: true},
			{ID: "e2", SourceNodeID: "s2", TargetNodeID: "hub", Bidirectional: false, Enabled: true},
		},
		nil, nil,
	)
	if err != nil {
		t.Fatalf("NewGraphTopology 2: %v", err)
	}
	bindings2 := map[string]*EdgeRuleBinding{
		"e1": {EdgeID: "e1", TableRules: []*EdgeTableRule{{ID: "r1", SourceTable: "legacy_orders", TargetTable: "orders", Enabled: true}}},
		"e2": {EdgeID: "e2", TableRules: []*EdgeTableRule{{ID: "r2", SourceTable: "orders", TargetTable: "orders", Enabled: true}}},
	}
	res2 := ValidateGraph(gt2, nil, bindings2, GraphValidationOptions{
		AutoIncTablesByNode: map[string]map[string]bool{
			"s1": {"legacy_orders": true},
		},
	})
	foundAutoInc := false
	for _, iss := range append(res2.Errors, res2.Warnings...) {
		if iss.Code == "FAN_IN_PK_COLLISION_RISK" {
			foundAutoInc = true
			break
		}
	}
	if !foundAutoInc {
		t.Fatalf("expected FAN_IN_PK_COLLISION_RISK when renamed source table legacy_orders has auto-inc PK, got errors=%+v warnings=%+v", res2.Errors, res2.Warnings)
	}
}

func TestValidateGraph_LocalOnly3NodeNonRelayCycleVsEmbedded2NodeConflict(t *testing.T) {
	// 1. All-LOCAL_ONLY 3-node loop with valid bidirectional edge A<->B (HLC_LWW) + B->C (SOURCE_WINS) + C->A (SOURCE_WINS)
	//    has NO >=3-hop relay cycle and NO unsafe 2-node cycle -> MUST be valid!
	nodes := []*topology.GraphNode{
		{ID: "hq", Name: "HQ", Online: true},
		{ID: "branch", Name: "Branch", Online: true},
		{ID: "station", Name: "Station", Online: true},
	}
	edgesSafe, err := topology.NewGraphTopology(1, nodes, []*topology.SyncEdge{
		{ID: "e-hq-br", SourceNodeID: "hq", TargetNodeID: "branch", Bidirectional: true, Enabled: true, RelayPolicy: topology.RelayLocalOnly},
		{ID: "e-br-st", SourceNodeID: "branch", TargetNodeID: "station", Bidirectional: false, Enabled: true, RelayPolicy: topology.RelayLocalOnly},
		{ID: "e-st-hq", SourceNodeID: "station", TargetNodeID: "hq", Bidirectional: false, Enabled: true, RelayPolicy: topology.RelayLocalOnly},
	}, nil, nil)
	if err != nil {
		t.Fatalf("NewGraphTopology: %v", err)
	}
	bindingsSafe := map[string]*EdgeRuleBinding{
		"e-hq-br": {EdgeID: "e-hq-br", TableRules: []*EdgeTableRule{{ID: "r1", Enabled: true, SourceTable: "metrics", PrimaryKey: "id", ConflictStrategy: ConflictHLCLWW}}},
		"e-br-st": {EdgeID: "e-br-st", TableRules: []*EdgeTableRule{{ID: "r2", Enabled: true, SourceTable: "metrics", PrimaryKey: "id", ConflictStrategy: ConflictSourceWins}}},
		"e-st-hq": {EdgeID: "e-st-hq", TableRules: []*EdgeTableRule{{ID: "r3", Enabled: true, SourceTable: "metrics", PrimaryKey: "id", ConflictStrategy: ConflictSourceWins}}},
	}
	repSafe := ValidateGraph(edgesSafe, nil, bindingsSafe, GraphValidationOptions{})
	if !repSafe.Valid {
		t.Fatalf("expected all-LOCAL_ONLY non-relaying 3-node topology to be valid, got errors=%+v", repSafe.Errors)
	}

	// 2. Embedded unsafe 2-node opposite LOCAL_ONLY edges (hq->branch + branch->hq SOURCE_WINS) inside a 3-node SCC MUST still fail!
	edgesUnsafe2, _ := topology.NewGraphTopology(1, nodes, []*topology.SyncEdge{
		{ID: "e-hq-br", SourceNodeID: "hq", TargetNodeID: "branch", Enabled: true, RelayPolicy: topology.RelayLocalOnly},
		{ID: "e-br-hq", SourceNodeID: "branch", TargetNodeID: "hq", Enabled: true, RelayPolicy: topology.RelayLocalOnly},
		{ID: "e-br-st", SourceNodeID: "branch", TargetNodeID: "station", Enabled: true, RelayPolicy: topology.RelayLocalOnly},
		{ID: "e-st-hq", SourceNodeID: "station", TargetNodeID: "hq", Enabled: true, RelayPolicy: topology.RelayLocalOnly},
	}, nil, nil)
	bindingsUnsafe2 := map[string]*EdgeRuleBinding{
		"e-hq-br": {EdgeID: "e-hq-br", TableRules: []*EdgeTableRule{{ID: "r1", Enabled: true, SourceTable: "metrics", PrimaryKey: "id", ConflictStrategy: ConflictSourceWins}}},
		"e-br-hq": {EdgeID: "e-br-hq", TableRules: []*EdgeTableRule{{ID: "r2", Enabled: true, SourceTable: "metrics", PrimaryKey: "id", ConflictStrategy: ConflictSourceWins}}},
		"e-br-st": {EdgeID: "e-br-st", TableRules: []*EdgeTableRule{{ID: "r3", Enabled: true, SourceTable: "metrics", PrimaryKey: "id", ConflictStrategy: ConflictSourceWins}}},
		"e-st-hq": {EdgeID: "e-st-hq", TableRules: []*EdgeTableRule{{ID: "r4", Enabled: true, SourceTable: "metrics", PrimaryKey: "id", ConflictStrategy: ConflictSourceWins}}},
	}
	repUnsafe2 := ValidateGraph(edgesUnsafe2, nil, bindingsUnsafe2, GraphValidationOptions{})
	if repUnsafe2.Valid {
		t.Fatalf("expected embedded 2-node SOURCE_WINS opposite LOCAL_ONLY edges to fail validation")
	}

	// 3. Mixed LOCAL_ONLY + RelayAll where a 3-hop cycle IS live (branch -LOCAL_ONLY-> station -RelayAll-> hq -RelayAll-> branch) MUST still fail!
	edgesMixed, _ := topology.NewGraphTopology(1, nodes, []*topology.SyncEdge{
		{ID: "e-hq-br", SourceNodeID: "hq", TargetNodeID: "branch", Enabled: true, RelayPolicy: topology.RelayAll},
		{ID: "e-br-st", SourceNodeID: "branch", TargetNodeID: "station", Enabled: true, RelayPolicy: topology.RelayLocalOnly},
		{ID: "e-st-hq", SourceNodeID: "station", TargetNodeID: "hq", Enabled: true, RelayPolicy: topology.RelayAll},
	}, nil, nil)
	repMixed := ValidateGraph(edgesMixed, nil, bindingsSafe, GraphValidationOptions{})
	if repMixed.Valid {
		t.Fatalf("expected live 3-hop cycle starting on LOCAL_ONLY edge to fail validation on SOURCE_WINS")
	}
}
