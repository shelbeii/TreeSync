package rules

import (
	"testing"

	"github.com/treesync/treesync/internal/topology"
)

func buildDeepRoutingTestTopo(t *testing.T) *topology.Topology {
	t.Helper()
	nodes := []*topology.Node{
		{ID: "hq", Name: "HQ", Role: "group", Online: true},
		{ID: "b1", Name: "Branch1", Role: "branch", ParentID: "hq", Online: true},
		{ID: "b2", Name: "Branch2", Role: "branch", ParentID: "hq", Online: true},
		{ID: "s1", Name: "Station1", Role: "station", ParentID: "b1", Online: true},
		{ID: "s2", Name: "Station2", Role: "station", ParentID: "b1", Online: true},
		{ID: "s3", Name: "Station3", Role: "station", ParentID: "b2", Online: true},
		{ID: "sub1", Name: "Sub1", Role: "substation", ParentID: "s1", Online: true},
		{ID: "sub2", Name: "Sub2", Role: "substation", ParentID: "s3", Online: true},
	}
	topo, err := topology.NewTopology(1, nodes)
	if err != nil {
		t.Fatalf("NewTopology: %v", err)
	}
	return topo
}

func legacyEventTargetScope(topo *topology.Topology, rule *SyncRule, op, ownerNodeID, originNodeID string, targetNodes []string) map[string]bool {
	if topo == nil {
		return nil
	}
	if len(targetNodes) > 0 {
		m := make(map[string]bool, len(targetNodes))
		for _, id := range targetNodes {
			m[id] = true
		}
		return m
	}
	if op == "DDL" {
		all := make(map[string]bool, len(topo.Nodes))
		for id := range topo.Nodes {
			all[id] = true
		}
		return all
	}
	if rule == nil || !rule.Enabled {
		return nil
	}
	return rule.EffectiveTargetScope(topo, ownerNodeID, originNodeID)
}

func TestShouldRouteEventToNeighbor_ExhaustiveEquivalence(t *testing.T) {
	topo := buildDeepRoutingTestTopo(t)
	allNodeIDs := []string{"hq", "b1", "b2", "s1", "s2", "s3", "sub1", "sub2"}
	owners := []string{"", "unknown-node", "hq", "b1", "b2", "s1", "s3", "sub1", "sub2"}
	origins := []string{"", "unknown-origin", "hq", "b1", "s1", "s3", "sub1"}
	directions := []Direction{DirectionBidirectional, DirectionUpOnly, DirectionDownOnly}
	scopes := []ScopeType{ScopeBroadcast, ScopeSubtreeRouted}
	cascades := []bool{false, true}

	// Build candidate (current, neighbor) pairs including direct edges AND multi-hop failover bypass pairs + non-ancestor sibling pairs.
	type edge struct{ cur, nb string }
	var edges []edge
	for _, cur := range allNodeIDs {
		for _, nb := range allNodeIDs {
			if cur != nb {
				edges = append(edges, edge{cur: cur, nb: nb})
			}
		}
	}

	checks := 0

	// 1. Standard DML rules across all combinations of ScopeType x Cascade x Direction x Owner x Origin x Edge
	for _, sc := range scopes {
		for _, casc := range cascades {
			for _, dir := range directions {
				rule := &SyncRule{
					ID:                   "r1",
					TableName:            "t1",
					PrimaryKey:           "id",
					ScopeType:            sc,
					CascadeToDescendants: casc,
					Direction:            dir,
					Enabled:              true,
				}
				for _, owner := range owners {
					for _, origin := range origins {
						legacyScope := legacyEventTargetScope(topo, rule, "UPDATE", owner, origin, nil)
						for _, nid := range allNodeIDs {
							wantIn := legacyScope[nid]
							gotIn := NodeInEventScope(topo, rule, nid, "UPDATE", owner, origin, nil)
							if gotIn != wantIn {
								t.Fatalf("NodeInEventScope mismatch: scope=%s casc=%v dir=%s owner=%q origin=%q node=%q got=%v want=%v",
									sc, casc, dir, owner, origin, nid, gotIn, wantIn)
							}
						}
						for _, e := range edges {
							for _, recvFrom := range []string{"", e.nb, "b1"} {
								want := ShouldRouteToNeighborWithHops(topo, e.cur, e.nb, origin, recvFrom, nil, legacyScope)
								got := ShouldRouteEventToNeighbor(topo, rule, e.cur, e.nb, "UPDATE", owner, origin, recvFrom, nil, nil)
								checks++
								if got != want {
									t.Fatalf("ShouldRouteEventToNeighbor mismatch: scope=%s casc=%v dir=%s owner=%q origin=%q cur=%s nb=%s recv=%q got=%v want=%v (legacyScope=%v)",
										sc, casc, dir, owner, origin, e.cur, e.nb, recvFrom, got, want, legacyScope)
								}
							}
						}
					}
				}
			}
		}
	}

	// 2. Explicit TargetNodes, OpDDL, disabled rule, and hop-cycle/TTL protection
	targetCases := [][]string{{"s1"}, {"sub1", "b2"}, {"hq"}}
	hopCases := [][]string{nil, {"hq", "b1"}, make([]string, len(topo.Nodes)+5)}
	for _, tgts := range targetCases {
		legacyScope := legacyEventTargetScope(topo, nil, "REVOKE_DELETE", "", "hq", tgts)
		for _, e := range edges {
			for _, hops := range hopCases {
				want := ShouldRouteToNeighborWithHops(topo, e.cur, e.nb, "hq", "", hops, legacyScope)
				got := ShouldRouteEventToNeighbor(topo, nil, e.cur, e.nb, "REVOKE_DELETE", "", "hq", "", tgts, hops)
				checks++
				if got != want {
					t.Fatalf("TargetNodes mismatch: tgts=%v cur=%s nb=%s hops=%d got=%v want=%v", tgts, e.cur, e.nb, len(hops), got, want)
				}
			}
		}
	}

	ddlScope := legacyEventTargetScope(topo, nil, "DDL", "", "hq", nil)
	for _, e := range edges {
		want := ShouldRouteToNeighborWithHops(topo, e.cur, e.nb, "hq", "b1", []string{"hq"}, ddlScope)
		got := ShouldRouteEventToNeighbor(topo, nil, e.cur, e.nb, "DDL", "", "hq", "b1", nil, []string{"hq"})
		checks++
		if got != want {
			t.Fatalf("DDL mismatch: cur=%s nb=%s got=%v want=%v", e.cur, e.nb, got, want)
		}
	}

	disabledRule := &SyncRule{ID: "off", TableName: "t", PrimaryKey: "id", ScopeType: ScopeBroadcast, Enabled: false}
	for _, e := range edges {
		if ShouldRouteEventToNeighbor(topo, disabledRule, e.cur, e.nb, "INSERT", "", "hq", "", nil, nil) {
			t.Fatalf("disabled rule must never route")
		}
	}

	t.Logf("verified %d routing equivalence combinations with 100%% parity", checks)
}

func TestShouldRouteEventToNeighbor_ZeroAlloc(t *testing.T) {
	topo := buildDeepRoutingTestTopo(t)
	rule := &SyncRule{
		ID:                   "r-sub",
		TableName:            "biz_orders",
		PrimaryKey:           "id",
		ScopeType:            ScopeSubtreeRouted,
		CascadeToDescendants: true,
		Direction:            DirectionBidirectional,
		Enabled:              true,
	}
	hops := []string{"hq"}
	allocsRoute := testing.AllocsPerRun(1000, func() {
		_ = ShouldRouteEventToNeighbor(topo, rule, "b1", "s1", "UPDATE", "sub1", "hq", "hq", nil, hops)
	})
	if allocsRoute != 0 {
		t.Fatalf("expected 0 allocs/op for ShouldRouteEventToNeighbor, got %.2f", allocsRoute)
	}
	allocsScope := testing.AllocsPerRun(1000, func() {
		_ = NodeInEventScope(topo, rule, "sub1", "UPDATE", "b1", "hq", nil)
	})
	if allocsScope != 0 {
		t.Fatalf("expected 0 allocs/op for NodeInEventScope, got %.2f", allocsScope)
	}
}
