package topology

import (
	"testing"
	"time"
)

func TestRound6_CronDSTSpringForwardNoHang(t *testing.T) {
	zones := []struct {
		tz   string
		expr string
		base string
	}{
		{"America/New_York", "0 2 * * *", "2026-03-08T01:31:00-05:00"},
		{"America/New_York", "0 8 * * *", "2026-03-08T01:31:00-05:00"},
		{"America/Chicago", "30 2 * * *", "2026-03-08T01:45:00-06:00"},
		{"America/Havana", "0 0 * * *", "2026-03-07T23:30:00-05:00"},
		{"Europe/Berlin", "0 2 * * *", "2026-03-29T01:30:00+01:00"},
	}

	for _, tc := range zones {
		loc, err := time.LoadLocation(tc.tz)
		if err != nil {
			t.Skipf("tzdata %s unavailable in environment: %v", tc.tz, err)
		}
		after, err := time.Parse(time.RFC3339, tc.base)
		if err != nil {
			t.Fatal(err)
		}
		after = after.In(loc)
		sched, err := ParseCronExpr(tc.expr)
		if err != nil {
			t.Fatal(err)
		}

		done := make(chan time.Time, 1)
		go func() {
			done <- sched.Next(after)
		}()

		select {
		case next := <-done:
			if next.IsZero() || !next.After(after) {
				t.Fatalf("%s (%s): expected next strictly after %v, got %v", tc.tz, tc.expr, after, next)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("%s (%s): CronSchedule.Next hung across DST spring-forward from %v", tc.tz, tc.expr, after)
		}
	}
}

func TestRound6_GraphTopologyValidationAndSliceIsolation(t *testing.T) {
	// 1. Invalid DialDirection / SyncMode / RelayPolicy must fail Recompute (never silently invert dial direction)
	g := &GraphTopology{
		Version: 1,
		Nodes: map[string]*GraphNode{
			"a": {ID: "a", Name: "A", Online: true},
			"b": {ID: "b", Name: "B", Online: true},
		},
		Edges: map[string]*SyncEdge{
			"e1": {ID: "e1", SourceNodeID: "a", TargetNodeID: "b", Enabled: true, DialDirection: DialDirection("target_to_src")},
		},
	}
	if err := g.Recompute(); err == nil {
		t.Fatal("expected Recompute to reject invalid DialDirection typo")
	}

	g.Edges["e1"].DialDirection = DialSourceToTarget
	g.Edges["e1"].SyncMode = EdgeSyncMode("invalid_mode")
	if err := g.Recompute(); err == nil {
		t.Fatal("expected Recompute to reject invalid SyncMode")
	}

	// 2. Un-recomputed draft with nil node, dangling edge, and self-loop must not corrupt Components / AreConnected
	draft := &GraphTopology{
		Nodes: map[string]*GraphNode{
			"a":   {ID: "a", Name: "A", Online: true},
			"nil": nil,
		},
		Edges: map[string]*SyncEdge{
			"self":   {ID: "self", SourceNodeID: "a", TargetNodeID: "a", Enabled: true},
			"dangle": {ID: "dangle", SourceNodeID: "a", TargetNodeID: "ghost", Enabled: true},
		},
	}
	comps := draft.Components()
	if len(comps) != 1 || len(comps[0]) != 1 || comps[0][0] != "a" {
		t.Fatalf("expected only live node [a] in WCC, got %+v", comps)
	}
	if draft.AreConnected("missing", "missing") {
		t.Fatal("AreConnected should return false for absent node")
	}

	// 3. Empty-with-capacity slice cloning must not alias backing arrays
	buf := make([]string, 0, 4)
	origNode := &GraphNode{ID: "a", Tags: buf}
	clonedNode := origNode.Clone()
	clonedNode.Tags = append(clonedNode.Tags, "mutated")
	if len(buf[:1]) == 1 && buf[:1][0] == "mutated" {
		t.Fatal("GraphNode.Clone aliased empty-with-capacity Tags slice backing array")
	}
}
