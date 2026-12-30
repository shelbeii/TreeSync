package topology

import (
	"testing"
	"time"
)

func TestGraphTopologyMultiSubgraphAndParallelEdges(t *testing.T) {
	nodes := []*GraphNode{
		{ID: "n1", Name: "Node 1", Priority: 100, NetworkZone: "zone-a", Online: true},
		{ID: "n2", Name: "Node 2", Priority: 80, NetworkZone: "zone-b", Online: true},
		{ID: "n3", Name: "Node 3", Priority: 60, NetworkZone: "zone-b", Online: true},
		{ID: "iso", Name: "Isolated Node", Priority: 10, Online: true},
	}
	edges := []*SyncEdge{
		{ID: "e-rt", SourceNodeID: "n1", TargetNodeID: "n2", Bidirectional: true, Enabled: true, DialDirection: DialSourceToTarget, SyncMode: EdgeSyncRealtimeWS},
		{ID: "e-batch", SourceNodeID: "n1", TargetNodeID: "n2", Bidirectional: false, Enabled: true, DialDirection: DialTargetToSource, SyncMode: EdgeSyncCronBatch, CronExpr: "0 2 * * *"},
		{ID: "e-fan", SourceNodeID: "n2", TargetNodeID: "n3", Bidirectional: false, Enabled: true, DialDirection: DialSourceToTarget, SyncMode: EdgeSyncIntervalPoll, IntervalMS: 3000},
	}
	zones := []ZonePolicy{
		{FromZone: "zone-b", ToZone: "zone-a", Allowed: false, Reason: "dmz cannot dial core"},
		{FromZone: "zone-a", ToZone: "zone-b", Allowed: true},
	}

	g, err := NewGraphTopology(1, nodes, edges, nil, zones)
	if err != nil {
		t.Fatalf("NewGraphTopology failed: %v", err)
	}

	comps := g.Components()
	if len(comps) != 2 {
		t.Fatalf("expected 2 weakly connected components (main + isolated), got %d: %v", len(comps), comps)
	}
	if len(comps[0]) != 3 || len(comps[1]) != 1 || comps[1][0] != "iso" {
		t.Fatalf("unexpected components: %v", comps)
	}

	// Logical out edges of n2 should include both reverse view of e-rt (to n1) and forward view of e-fan (to n3)
	outN2 := g.LogicalOutEdges("n2")
	if len(outN2) != 2 {
		t.Fatalf("expected 2 logical out edges for n2, got %d", len(outN2))
	}

	// Dial direction decoupling
	if g.DialerNodeID(g.Edges["e-rt"]) != "n1" {
		t.Fatalf("expected n1 to dial e-rt")
	}
	if g.DialerNodeID(g.Edges["e-batch"]) != "n2" {
		t.Fatalf("expected n2 to dial e-batch (target_to_source)")
	}

	// Zone policies
	if dec := g.CheckZonePolicy("n2", "n1"); dec.Allowed {
		t.Fatalf("expected zone-b -> zone-a blocked, got allowed")
	}
	if dec := g.CheckZonePolicy("n1", "n2"); !dec.Allowed {
		t.Fatalf("expected zone-a -> zone-b allowed, got blocked: %s", dec.Reason)
	}
}

func TestGraphTopologyRejectsSelfLoopAndBadCron(t *testing.T) {
	nodes := []*GraphNode{{ID: "a", Online: true}, {ID: "b", Online: true}}
	if _, err := NewGraphTopology(1, nodes, []*SyncEdge{{ID: "self", SourceNodeID: "a", TargetNodeID: "a", Enabled: true}}, nil, nil); err == nil {
		t.Fatalf("expected self-loop error")
	}
	if _, err := NewGraphTopology(1, nodes, []*SyncEdge{{ID: "bad-cron", SourceNodeID: "a", TargetNodeID: "b", Enabled: true, SyncMode: EdgeSyncCronBatch, CronExpr: "99 99 * * *"}}, nil, nil); err == nil {
		t.Fatalf("expected invalid cron error")
	}
}

func TestCronScheduleNextTrigger(t *testing.T) {
	base := time.Date(2026, 12, 25, 1, 30, 0, 0, time.UTC)
	next, err := NextTriggerAfter("0 2 * * *", base)
	if err != nil {
		t.Fatalf("NextTriggerAfter failed: %v", err)
	}
	want := time.Date(2026, 12, 25, 2, 0, 0, 0, time.UTC)
	if !next.Equal(want) {
		t.Fatalf("got %v, want %v", next, want)
	}

	next15, err := NextTriggerAfter("*/15 * * * *", base)
	if err != nil {
		t.Fatalf("NextTriggerAfter */15 failed: %v", err)
	}
	want15 := time.Date(2026, 12, 25, 1, 45, 0, 0, time.UTC)
	if !next15.Equal(want15) {
		t.Fatalf("got %v, want %v", next15, want15)
	}
}
