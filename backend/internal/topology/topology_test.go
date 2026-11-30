package topology

import "testing"

func buildSampleTree(t *testing.T) *Topology {
	t.Helper()
	topo, err := NewTopology(1, []*Node{
		{ID: "group-hq", Name: "Group", ParentID: "", Online: true},
		{ID: "branch-e", Name: "Branch E", ParentID: "group-hq", Online: true},
		{ID: "branch-w", Name: "Branch W", ParentID: "group-hq", Online: true},
		{ID: "st-e1", Name: "Station E1", ParentID: "branch-e", Online: true, AllowDirectFailover: true},
		{ID: "st-e2", Name: "Station E2", ParentID: "branch-e", Online: true, AllowDirectFailover: true},
		{ID: "st-w1", Name: "Station W1", ParentID: "branch-w", Online: true, AllowDirectFailover: true},
		{ID: "sub-e1a", Name: "SubStation E1A (L3)", ParentID: "st-e1", Online: true, AllowDirectFailover: true},
	})
	if err != nil {
		t.Fatalf("build sample tree: %v", err)
	}
	return topo
}

func TestTopologyPathsAndQueries(t *testing.T) {
	topo := buildSampleTree(t)

	sub, ok := topo.Get("sub-e1a")
	if !ok {
		t.Fatal("missing L3 node")
	}
	if sub.Level != 3 || sub.Path != "/group-hq/branch-e/st-e1/sub-e1a/" {
		t.Fatalf("unexpected L3 path/level: level=%d path=%s", sub.Level, sub.Path)
	}
	if !topo.IsAncestor("group-hq", "sub-e1a") || !topo.IsAncestor("branch-e", "sub-e1a") {
		t.Fatal("expected group-hq and branch-e to be ancestors of sub-e1a")
	}
	if topo.IsAncestor("branch-w", "sub-e1a") {
		t.Fatal("branch-w must NOT be ancestor of sub-e1a")
	}
}

func TestAsymmetricNetworkPolicy(t *testing.T) {
	topo := buildSampleTree(t)

	cases := []struct {
		from           string
		to             string
		wantAllowed    bool
		wantBastion    bool
	}{
		{"group-hq", "branch-e", true, false}, // Group -> Branch: direct
		{"group-hq", "st-e1", true, false},    // Group -> Station: direct
		{"group-hq", "sub-e1a", true, false},  // Group -> L3: direct
		{"branch-e", "st-e1", true, false},    // Branch -> Station: direct
		{"st-e1", "branch-e", true, false},    // Station -> Branch: direct
		{"sub-e1a", "st-e1", true, false},     // L3 -> L2 adjacent: direct
		{"branch-e", "group-hq", true, true},  // Branch -> Group: REQUIRES SSH bastion!
		{"st-e1", "group-hq", false, false},   // Station -> Group: BLOCKED!
		{"sub-e1a", "group-hq", false, false}, // L3 -> Group: BLOCKED!
		{"st-e1", "st-w1", false, false},      // Cross-branch lateral: BLOCKED!
	}

	for _, tc := range cases {
		dec := topo.CheckAsymmetricNetworkPolicy(tc.from, tc.to)
		if dec.Allowed != tc.wantAllowed || dec.RequireBastion != tc.wantBastion {
			t.Errorf("policy(%s -> %s) = {allowed:%v, bastion:%v, reason:%q}, want {allowed:%v, bastion:%v}",
				tc.from, tc.to, dec.Allowed, dec.RequireBastion, dec.Reason, tc.wantAllowed, tc.wantBastion)
		}
	}
}

func TestFailoverBypassTargets(t *testing.T) {
	topo := buildSampleTree(t)
	// Initially all online -> no bypass targets
	if got := topo.FailoverBypassTargets("group-hq"); len(got) != 0 {
		t.Fatalf("expected 0 bypass targets when all online, got %d", len(got))
	}

	// Branch E goes offline -> Group should directly take over st-e1 and st-e2
	topo.Nodes["branch-e"].Online = false
	bypass := topo.FailoverBypassTargets("group-hq")
	if len(bypass) != 2 {
		t.Fatalf("expected 2 failover bypass targets (st-e1, st-e2), got %d", len(bypass))
	}
}

func TestTopologyValidationRejectsCyclesAndMultiRoot(t *testing.T) {
	if _, err := NewTopology(1, []*Node{
		{ID: "a", ParentID: ""},
		{ID: "b", ParentID: ""},
	}); err == nil {
		t.Fatal("expected error for multiple roots")
	}
	if _, err := NewTopology(1, []*Node{
		{ID: "root", ParentID: ""},
		{ID: "a", ParentID: "b"},
		{ID: "b", ParentID: "a"},
	}); err == nil {
		t.Fatal("expected error for cycle in topology")
	}
}
