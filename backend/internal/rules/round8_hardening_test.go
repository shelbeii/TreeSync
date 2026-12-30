package rules

import (
	"math"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/topology"
)

func TestRound8_ReservedSystemTablesBlocked(t *testing.T) {
	ruleWild := &EdgeTableRule{ID: "r-all", Enabled: true, SourceTable: "*", PrimaryKey: "id"}
	if ruleWild.MatchesTargetTable("_sync_outbox") {
		t.Fatalf("wildcard rule must never match reserved _sync_outbox table")
	}
	if ruleWild.MatchesTargetTable("sqlite_sequence") {
		t.Fatalf("wildcard rule must never match reserved sqlite_sequence table")
	}
	if !ruleWild.MatchesTargetTable("biz_orders") {
		t.Fatalf("wildcard rule should still match normal business table")
	}

	nodes := []*topology.GraphNode{
		{ID: "a", Online: true},
		{ID: "b", Online: true},
	}
	edges := []*topology.SyncEdge{
		{ID: "e-ab", SourceNodeID: "a", TargetNodeID: "b", Enabled: true, RelayPolicy: topology.RelayAll},
	}
	g, err := topology.NewGraphTopology(1, nodes, edges, nil, nil)
	if err != nil {
		t.Fatalf("NewGraphTopology: %v", err)
	}
	bindings := map[string]*EdgeRuleBinding{
		"e-ab": {
			EdgeID: "e-ab",
			TableRules: []*EdgeTableRule{
				{ID: "r-sys-src", Enabled: true, SourceTable: "_sync_outbox", PrimaryKey: "seq_id"},
				{ID: "r-sys-dst", Enabled: true, SourceTable: "biz_orders", TargetTable: "sqlite_master", PrimaryKey: "id"},
			},
		},
	}
	rep := ValidateGraph(g, nil, bindings, GraphValidationOptions{})
	if rep.Valid {
		t.Fatalf("expected reserved system tables to fail graph validation")
	}
	codes := map[string]bool{}
	for _, e := range rep.Errors {
		codes[e.Code] = true
	}
	if !codes["RESERVED_SOURCE_TABLE"] || !codes["RESERVED_TARGET_TABLE"] {
		t.Fatalf("expected RESERVED_SOURCE_TABLE and RESERVED_TARGET_TABLE, got %+v", rep.Errors)
	}
}

func TestRound8_MatchEdgeTargetRuleForSourceBlocksWildcardBypass(t *testing.T) {
	eff := []*EdgeTableRule{
		{ID: "r-disable-secret", Enabled: false, SourceTable: "secret_audit", PrimaryKey: "id"},
		{ID: "r-rename", Enabled: true, SourceTable: "orders", TargetTable: "ods_orders", PrimaryKey: "id"},
		{ID: "r-wild", Enabled: true, SourceTable: "*", PrimaryKey: "id"},
	}

	// Disabled concrete override MUST block wildcard "*" from matching secret_audit.
	if got, ok := MatchEdgeTargetRuleForSource(eff, "secret_audit", "secret_audit"); ok || got != nil {
		t.Fatalf("expected disabled concrete rule to block wildcard fallback, got %+v (ok=%v)", got, ok)
	}
	// Concrete renamed rule orders -> ods_orders MUST block wildcard "*" from matching target "orders".
	if got, ok := MatchEdgeTargetRuleForSource(eff, "orders", "orders"); ok || got != nil {
		t.Fatalf("expected renamed concrete rule to block wildcard fallback on original name, got %+v (ok=%v)", got, ok)
	}
	if got, ok := MatchEdgeTargetRuleForSource(eff, "ods_orders", "orders"); !ok || got == nil || got.ID != "r-rename" {
		t.Fatalf("expected ods_orders to match r-rename, got %+v (ok=%v)", got, ok)
	}
	if got, ok := MatchEdgeTargetRuleForSource(eff, "customers", "customers"); !ok || got == nil || got.ID != "r-wild" {
		t.Fatalf("expected unrelated table to still match wildcard, got %+v (ok=%v)", got, ok)
	}
}

func TestRound8_WildcardIntersectionAndFanInProtection(t *testing.T) {
	if w := wildcardIntersectionWitness("*_log_*", "sys_*"); w == "" {
		t.Fatalf("expected non-empty intersection witness for *_log_* and sys_*")
	}
	if w := wildcardIntersectionWitness("biz_[0-9]*", "*_orders"); w == "" {
		t.Fatalf("expected non-empty intersection witness for biz_[0-9]* and *_orders")
	}
	if w := wildcardIntersectionWitness("ord_?", "*_1"); w == "" {
		t.Fatalf("expected non-empty intersection witness for ord_? and *_1")
	}
	if w := wildcardIntersectionWitness("alpha_*", "beta_*"); w != "" {
		t.Fatalf("expected disjoint wildcards to have empty witness, got %q", w)
	}

	// Fan-In: draft-mode wildcard "*" vs concrete "orders", plus non-PK SOURCE_NODE_TAG MUST still warn!
	nodes := []*topology.GraphNode{
		{ID: "s1", Online: true},
		{ID: "s2", Online: true},
		{ID: "bi", Online: true},
	}
	edges := []*topology.SyncEdge{
		{ID: "e1", SourceNodeID: "s1", TargetNodeID: "bi", Enabled: true, RelayPolicy: topology.RelayAll},
		{ID: "e2", SourceNodeID: "s2", TargetNodeID: "bi", Enabled: true, RelayPolicy: topology.RelayAll},
	}
	g, err := topology.NewGraphTopology(1, nodes, edges, nil, nil)
	if err != nil {
		t.Fatalf("NewGraphTopology: %v", err)
	}
	bindings := map[string]*EdgeRuleBinding{
		"e1": {
			EdgeID: "e1",
			TableRules: []*EdgeTableRule{
				{
					ID: "r1", Enabled: true, SourceTable: "*", PrimaryKey: "id",
					// SOURCE_NODE_TAG written into a non-PK column MUST NOT satisfy PK protection!
					ColumnTransforms: []ColumnTransform{{Column: "_src_node", Type: TransformSourceNodeTag}},
				},
			},
		},
		"e2": {
			EdgeID: "e2",
			TableRules: []*EdgeTableRule{
				{ID: "r2", Enabled: true, SourceTable: "orders", PrimaryKey: "id"},
			},
		},
	}
	rep := ValidateGraph(g, nil, bindings, GraphValidationOptions{})
	foundFanInRisk := false
	for _, w := range rep.Warnings {
		if w.Code == "FAN_IN_PK_COLLISION_RISK" {
			foundFanInRisk = true
		}
	}
	if !foundFanInRisk {
		t.Fatalf("expected FAN_IN_PK_COLLISION_RISK for wildcard vs concrete fan-in with non-PK SOURCE_NODE_TAG, got warnings=%+v", rep.Warnings)
	}

	// Putting _src_node into composite TargetPrimaryKey satisfies protection cleanly.
	bindings["e1"].TableRules[0].TargetPrimaryKey = "_src_node,id"
	bindings["e2"].TableRules[0].TargetPrimaryKey = "_src_node,id"
	bindings["e2"].TableRules[0].ColumnTransforms = []ColumnTransform{{Column: "_src_node", Type: TransformSourceNodeTag}}
	repSafe := ValidateGraph(g, nil, bindings, GraphValidationOptions{})
	for _, w := range repSafe.Warnings {
		if w.Code == "FAN_IN_PK_COLLISION_RISK" {
			t.Fatalf("unexpected FAN_IN_PK_COLLISION_RISK when both fan-in edges include SOURCE_NODE_TAG in PK: %+v", w)
		}
	}
}

func TestRound8_ToSyncRuleIncludeExcludeOwnerMappingAndConstClone(t *testing.T) {
	sharedMap := map[string]any{"k": "v1"}
	etr := &EdgeTableRule{
		ID:             "r-map",
		Enabled:        true,
		SourceTable:    "orders",
		TargetTable:    "ods_orders",
		PrimaryKey:     "id",
		ScopeType:      ScopeSubtreeRouted,
		OwnerColumn:    "region_id",
		IncludeColumns: []string{"id", "amount"},
		ExcludeColumns: []string{"_src_node"},
		ColumnMapping: map[string]string{
			"region_id": "dst_region_id",
		},
		ColumnTransforms: []ColumnTransform{
			{Column: "_src_node", Type: TransformSourceNodeTag},
			{Column: "meta", Type: TransformConstValue, Value: sharedMap},
		},
	}
	sr := etr.ToSyncRule("ods_orders", "id")
	if sr.OwnerColumn != "dst_region_id" {
		t.Fatalf("expected mapped OwnerColumn dst_region_id, got %q", sr.OwnerColumn)
	}
	hasSrc := false
	for _, c := range sr.IncludeColumns {
		if c == "_src_node" {
			hasSrc = true
		}
	}
	if !hasSrc {
		t.Fatalf("expected transform target _src_node retained in IncludeColumns, got %v", sr.IncludeColumns)
	}
	for _, c := range sr.ExcludeColumns {
		if c == "_src_node" {
			t.Fatalf("expected transform target _src_node removed from ExcludeColumns, got %v", sr.ExcludeColumns)
		}
	}

	rowA, _ := ProjectAndTransformRow(etr, map[string]any{"id": 1, "amount": 10}, "orders", "shop-1")
	rowB, _ := ProjectAndTransformRow(etr, map[string]any{"id": 2, "amount": 20}, "orders", "shop-1")
	rowA["meta"].(map[string]any)["k"] = "mutated"
	if rowB["meta"].(map[string]any)["k"] != "v1" {
		t.Fatalf("TransformConstValue leaked shared mutable map across projected rows")
	}
}

func TestRound8_ToBigRatDoSAndEvalConditionFloatTimeEdgeCases(t *testing.T) {
	// Reject base-2 exponent DoS, hex literals, underscores, and absurd decimal exponents.
	for _, bad := range []string{"1p10000000", "1P999999", "0x10", "1_000", "1e9999", "1e-9999"} {
		if _, ok := toBigRatExact(bad); ok {
			t.Fatalf("toBigRatExact(%q) must return ok=false", bad)
		}
	}
	if r, ok := toBigRatExact("123.45e-2"); !ok || r.FloatString(4) != "1.2345" {
		t.Fatalf("expected valid plain decimal scientific notation to parse, got %v (%v)", r, ok)
	}

	// float32(1e20) overflows int64 — must NOT wrap around to negative!
	if !evalCondition(float32(1e20), ">", 0) {
		t.Fatalf("float32(1e20) > 0 must be true")
	}
	// NaN comparisons must not falsely evaluate true via string fallback.
	if evalCondition(math.NaN(), "=", "NaN") {
		t.Fatalf("NaN == 'NaN' must be false")
	}
	if !evalCondition(math.Inf(1), ">", 1e300) {
		t.Fatalf("+Inf > 1e300 must be true")
	}
	// time.Time timezone instant comparison.
	utcTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	shLoc := time.FixedZone("CST", 8*3600)
	sameInstant := utcTime.In(shLoc)
	if !evalCondition(sameInstant, "=", utcTime.Format(time.RFC3339)) {
		t.Fatalf("same instant across UTC and +08:00 must compare equal")
	}
}
