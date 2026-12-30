package rules

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/topology"
)

func TestDeepAudit_NumericScalarEqualityAndFloatFormatting(t *testing.T) {
	// 1. Cross-type numeric equality in filter conditions
	rule := &SyncRule{
		ID:        "r-num",
		TableName: "t_orders",
		Enabled:   true,
		RowFilters: []FilterCondition{
			{Column: "amount", Op: "=", Value: "1000000"},
			{Column: "status_code", Op: "=", Value: "1"},
		},
	}
	if !rule.MatchesRow(map[string]any{
		"amount":      float64(1000000),
		"status_code": int64(1),
	}) {
		t.Fatal("expected float64(1000000) == '1000000' and int64(1) == '1' to match without scientific notation drift")
	}

	// 2. High-precision 64-bit integer must NOT match truncated float64 neighbor
	bigRule := &SyncRule{
		ID:        "r-big",
		TableName: "t_orders",
		Enabled:   true,
		RowFilters: []FilterCondition{
			{Column: "big_id", Op: "=", Value: "9007199254740993"},
		},
	}
	if !bigRule.MatchesRow(map[string]any{"big_id": int64(9007199254740993)}) {
		t.Fatal("expected exact int64(9007199254740993) to match")
	}
	if bigRule.MatchesRow(map[string]any{"big_id": int64(9007199254740992)}) {
		t.Fatal("int64(9007199254740992) must NOT falsely equal 9007199254740993 via float64 coercion")
	}
	if !bigRule.MatchesRow(map[string]any{"big_id": json.Number("9007199254740993")}) {
		t.Fatal("expected json.Number('9007199254740993') to match")
	}
}

func TestDeepAudit_Validator3NodeRelayCycleWithUnsafeStrategy(t *testing.T) {
	g := &topology.GraphTopology{
		Version:            1,
		ControlPlaneNodeID: "n1",
		Nodes: map[string]*topology.GraphNode{
			"n1": {ID: "n1", Name: "N1", Online: true, Priority: 100, Endpoint: "http://127.0.0.1:1"},
			"n2": {ID: "n2", Name: "N2", Online: true, Priority: 50, Endpoint: "http://127.0.0.1:2"},
			"n3": {ID: "n3", Name: "N3", Online: true, Priority: 10, Endpoint: "http://127.0.0.1:3"},
		},
		Edges: map[string]*topology.SyncEdge{
			"e12": {ID: "e12", SourceNodeID: "n1", TargetNodeID: "n2", Enabled: true, RelayPolicy: topology.RelayAll, SyncMode: topology.EdgeSyncIntervalPoll, IntervalMS: 1000, DialDirection: topology.DialSourceToTarget},
			"e23": {ID: "e23", SourceNodeID: "n2", TargetNodeID: "n3", Enabled: true, RelayPolicy: topology.RelayAll, SyncMode: topology.EdgeSyncIntervalPoll, IntervalMS: 1000, DialDirection: topology.DialSourceToTarget},
			"e31": {ID: "e31", SourceNodeID: "n3", TargetNodeID: "n1", Enabled: true, RelayPolicy: topology.RelayAll, SyncMode: topology.EdgeSyncIntervalPoll, IntervalMS: 1000, DialDirection: topology.DialSourceToTarget},
		},
	}
	bindings := map[string]*EdgeRuleBinding{
		"e12": {EdgeID: "e12", TableRules: []*EdgeTableRule{{ID: "r1", Enabled: true, SourceTable: "orders", PrimaryKey: "id", ConflictStrategy: ConflictSourceWins}}},
		"e23": {EdgeID: "e23", TableRules: []*EdgeTableRule{{ID: "r2", Enabled: true, SourceTable: "orders", PrimaryKey: "id", ConflictStrategy: ConflictSourceWins}}},
		"e31": {EdgeID: "e31", TableRules: []*EdgeTableRule{{ID: "r3", Enabled: true, SourceTable: "orders", PrimaryKey: "id", ConflictStrategy: ConflictSourceWins}}},
	}
	rep := ValidateGraph(g, nil, bindings, GraphValidationOptions{})
	if rep.Valid {
		t.Fatalf("expected 3-node SOURCE_WINS relay cycle to fail static validation, got valid report: %+v", rep)
	}
}

func TestDeepAudit_CronInvalidDateRejectedAndValidAdvances(t *testing.T) {
	// Feb 30 must be rejected rather than silently never firing
	if _, err := topology.ParseCronExpr("0 2 30 2 *"); err == nil {
		t.Fatal("expected ParseCronExpr('0 2 30 2 *') to reject impossible Feb 30 date")
	}
	spec, err := topology.ParseCronExpr("*/15 * * * *")
	if err != nil {
		t.Fatalf("ParseCronExpr failed: %v", err)
	}
	base := time.Date(2026, 3, 8, 1, 50, 0, 0, time.UTC)
	next := spec.Next(base)
	want := time.Date(2026, 3, 8, 2, 0, 0, 0, time.UTC)
	if !next.Equal(want) {
		t.Fatalf("Next(%v) = %v, want %v", base, next, want)
	}
}
