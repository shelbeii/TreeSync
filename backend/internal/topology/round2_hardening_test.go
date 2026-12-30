package topology

import (
	"testing"
)

func TestParseCronExpr_HugeStepDoesNotOverflowOrHang(t *testing.T) {
	if _, err := ParseCronExpr("*/999999999999999999 * * * *"); err == nil {
		t.Fatal("expected error for huge cron step exceeding field span")
	}
	if _, err := ParseCronExpr("*/61 * * * *"); err == nil {
		t.Fatal("expected error for minute step > 60")
	}
	if _, err := ParseCronExpr("*/15 * * * *"); err != nil {
		t.Fatalf("expected valid step */15 to parse, got %v", err)
	}
}

func TestNewGraphTopology_RejectsWhitespaceInNodeAndEdgeIDs(t *testing.T) {
	if _, err := NewGraphTopology(1, []*GraphNode{{ID: " node-a ", Name: "A"}}, nil, nil, nil); err == nil {
		t.Fatal("expected leading/trailing whitespace in NodeID to be rejected before Normalize")
	}
	if _, err := NewGraphTopology(1,
		[]*GraphNode{{ID: "node-a", Name: "A"}, {ID: "node-b", Name: "B"}},
		[]*SyncEdge{{ID: " edge-1 ", SourceNodeID: "node-a", TargetNodeID: "node-b"}},
		nil, nil,
	); err == nil {
		t.Fatal("expected leading/trailing whitespace in EdgeID to be rejected before Normalize")
	}
}
