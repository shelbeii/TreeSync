package cluster

import (
	"context"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func reserveClosedAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return "http://" + addr
}

// TS-DOC-14 P1-3:
// Overview() probes enabled remote nodes concurrently while also recording paused remote nodes.
// Under concurrent Overview() calls (and under -race), there MUST be zero concurrent map read/write
// panics or races, and node status counters must remain exact.
func TestDoc14_P1_3_OverviewConcurrentMapSafety(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	const secret = "doc14-overview-race-secret"

	makeDB := func(name string) storage.DBAdapter {
		db, err := storage.NewSQLiteAdapter(filepath.Join(tmp, name+".db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return db
	}

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "group-hq", Name: "HQ", Role: "group", Online: true},
		{ID: "branch-up", Name: "Branch Up", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
		{ID: "branch-paused", Name: "Branch Paused", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: false},
		{ID: "branch-down", Name: "Branch Down", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg1 := &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules: []*rules.SyncRule{
			{ID: "r1", TableName: "biz_items", PrimaryKey: "id", Enabled: true, ScopeType: rules.ScopeBroadcast},
		},
	}

	hqEng, err := engine.NewNodeEngine(ctx, "group-hq", makeDB("hq"), topology.CaptureTriggerOutbox, cfg1)
	if err != nil {
		t.Fatal(err)
	}
	defer hqEng.Close()
	upEng, err := engine.NewNodeEngine(ctx, "branch-up", makeDB("up"), topology.CaptureTriggerOutbox, cfg1)
	if err != nil {
		t.Fatal(err)
	}
	defer upEng.Close()

	hqAgent := server.NewNodeAgent(hqEng, secret, true, time.Hour)
	upAgent := server.NewNodeAgent(upEng, secret, true, time.Hour)
	hqAddr, err := hqAgent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer hqAgent.Stop()
	upAddr, err := upAgent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer upAgent.Stop()

	deadAddr := reserveClosedAddr(t)
	topo2 := topo.Clone()
	topo2.Nodes["group-hq"].Endpoint = hqAddr
	topo2.Nodes["branch-up"].Endpoint = upAddr
	topo2.Nodes["branch-paused"].Endpoint = deadAddr
	topo2.Nodes["branch-down"].Endpoint = deadAddr
	cfg2 := &model.ClusterConfig{Version: 2, Topology: topo2, Rules: cfg1.Rules}
	if err := hqEng.HotReloadConfig(ctx, cfg2); err != nil {
		t.Fatal(err)
	}
	if err := upEng.HotReloadConfig(ctx, cfg2); err != nil {
		t.Fatal(err)
	}

	mgr := NewStandaloneManager(hqAgent, cfg2)
	defer mgr.Close()

	const workers = 12
	const loops = 6
	var wg sync.WaitGroup
	errCh := make(chan string, workers*loops)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < loops; i++ {
				// Force bypass of the 1.5s cache so every goroutine exercises the parallel probe + merge path!
				mgr.invalidateOverviewCache()
				ov := mgr.Overview(ctx)
				if ov.TotalNodes != 4 || ov.OnlineNodes != 2 || ov.PausedNodes != 1 || ov.UnreachableNodes != 1 || ov.PolicyRestrictedNodes != 0 {
					errCh <- "unexpected overview counts"
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for msg := range errCh {
		t.Fatalf("concurrent Overview failed: %s", msg)
	}
}

// TS-DOC-14 P2-6:
// With enforceFirewall=true in a multi-tier tree:
//   - From Group HQ (L0) perspective: all nodes are observable (policy_restricted=0); real stopped nodes are unreachable,
//     manually disabled nodes are paused.
//   - From Station (L2) perspective: upper non-adjacent (group-hq) and cross-branch/sibling nodes are reported as
//     status="policy_restricted" (NOT "unreachable"), while an observable stopped child is still reported as
//     "unreachable" and a manually paused node is "paused".
//   - Station perspective reports accurate observer_node_id / observable_nodes / policy_restricted_nodes, does NOT
//     fabricate false failover_active arcs, does NOT open PeerCircuitBreaker for policy-blocked nodes, and classifies
//     federated queries as policy_restricted.
func TestDoc14_P2_6_PolicyRestrictedPerspectiveDistinguished(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	const secret = "doc14-policy-secret"

	makeDB := func(name string) storage.DBAdapter {
		db, err := storage.NewSQLiteAdapter(filepath.Join(tmp, name+".db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return db
	}

	// 4-level topology (7 nodes):
	//   group-hq (L0, live)
	//   ├── branch-east (L1, live)
	//   │   ├── station-e1 (L2, live)  <-- non-root observer!
	//   │   │   └── sub-e1 (L3, STOPPED -> observable unreachable from both group-hq and station-e1)
	//   │   └── station-e2 (L2, live -> observable from group-hq, policy_restricted sibling from station-e1)
	//   └── branch-west (L1, live -> observable from group-hq, policy_restricted cross-branch from station-e1)
	//       └── station-w1 (L2, Online:false -> paused from every perspective)
	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "group-hq", Name: "Group HQ", Role: "group", Online: true},
		{ID: "branch-east", Name: "Branch East", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
		{ID: "branch-west", Name: "Branch West", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
		{ID: "station-e1", Name: "Station E1", Role: "station", ParentID: "branch-east", TransportMode: topology.TransportDirectPushPull, Online: true},
		{ID: "station-e2", Name: "Station E2", Role: "station", ParentID: "branch-east", TransportMode: topology.TransportDirectPushPull, Online: true},
		{ID: "sub-e1", Name: "Sub E1", Role: "station", ParentID: "station-e1", TransportMode: topology.TransportDirectPushPull, Online: true},
		{ID: "station-w1", Name: "Station W1", Role: "station", ParentID: "branch-west", TransportMode: topology.TransportDirectPushPull, Online: false},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg1 := &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules: []*rules.SyncRule{
			{ID: "r1", TableName: "biz_items", PrimaryKey: "id", Enabled: true, ScopeType: rules.ScopeBroadcast},
		},
	}

	startNode := func(id string) (*engine.NodeEngine, *server.NodeAgent, string) {
		eng, err := engine.NewNodeEngine(ctx, id, makeDB(id), topology.CaptureTriggerOutbox, cfg1)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = eng.Close() })
		ag := server.NewNodeAgent(eng, secret, true, time.Hour)
		addr, err := ag.ListenAndServe("127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(ag.Stop)
		return eng, ag, addr
	}

	hqEng, hqAgent, hqAddr := startNode("group-hq")
	beEng, _, beAddr := startNode("branch-east")
	bwEng, _, bwAddr := startNode("branch-west")
	se1Eng, se1Agent, se1Addr := startNode("station-e1")
	se2Eng, _, se2Addr := startNode("station-e2")

	deadAddr := reserveClosedAddr(t)
	topo2 := topo.Clone()
	topo2.Nodes["group-hq"].Endpoint = hqAddr
	topo2.Nodes["branch-east"].Endpoint = beAddr
	topo2.Nodes["branch-west"].Endpoint = bwAddr
	topo2.Nodes["station-e1"].Endpoint = se1Addr
	topo2.Nodes["station-e2"].Endpoint = se2Addr
	topo2.Nodes["sub-e1"].Endpoint = deadAddr
	topo2.Nodes["station-w1"].Endpoint = deadAddr

	cfg2 := &model.ClusterConfig{Version: 2, Topology: topo2, Rules: cfg1.Rules}
	for _, eng := range []*engine.NodeEngine{hqEng, beEng, bwEng, se1Eng, se2Eng} {
		if err := eng.HotReloadConfig(ctx, cfg2); err != nil {
			t.Fatal(err)
		}
	}

	// --- Perspective 1: Group HQ (Level 0) ---
	mgrHQ := NewStandaloneManager(hqAgent, cfg2)
	defer mgrHQ.Close()
	ovHQ := mgrHQ.Overview(ctx)
	if ovHQ.ObserverNodeID != "group-hq" || ovHQ.ObserverLevel != 0 {
		t.Fatalf("unexpected HQ observer metadata: id=%q level=%d", ovHQ.ObserverNodeID, ovHQ.ObserverLevel)
	}
	if ovHQ.TotalNodes != 7 || ovHQ.ObservableNodes != 7 || ovHQ.PolicyRestrictedNodes != 0 ||
		ovHQ.OnlineNodes != 5 || ovHQ.UnreachableNodes != 1 || ovHQ.PausedNodes != 1 {
		t.Fatalf("HQ overview mismatch: total=%d observable=%d restricted=%d online=%d unreachable=%d paused=%d",
			ovHQ.TotalNodes, ovHQ.ObservableNodes, ovHQ.PolicyRestrictedNodes, ovHQ.OnlineNodes, ovHQ.UnreachableNodes, ovHQ.PausedNodes)
	}
	hqStatus := map[string]string{}
	for _, n := range ovHQ.Nodes {
		hqStatus[n.NodeID] = n.Status
	}
	if hqStatus["sub-e1"] != model.NodeStatusUnreachable || hqStatus["station-w1"] != model.NodeStatusPaused {
		t.Fatalf("HQ status map mismatch: %+v", hqStatus)
	}

	// --- Perspective 2: Station E1 (Level 2) with asymmetric firewall enforced ---
	mgrSt := NewStandaloneManager(se1Agent, cfg2)
	defer mgrSt.Close()
	ovSt := mgrSt.Overview(ctx)
	if ovSt.ObserverNodeID != "station-e1" || ovSt.ObserverLevel != 2 {
		t.Fatalf("unexpected Station observer metadata: id=%q level=%d", ovSt.ObserverNodeID, ovSt.ObserverLevel)
	}
	// From station-e1:
	//   online (2): station-e1 (local), branch-east (adjacent parent L2->L1 allowed)
	//   unreachable (1): sub-e1 (direct child L2->L3 allowed, stopped!)
	//   paused (1): station-w1 (Online: false)
	//   policy_restricted (3): group-hq (L2->L0 blocked), branch-west (cross-branch), station-e2 (sibling)
	if ovSt.TotalNodes != 7 || ovSt.ObservableNodes != 4 || ovSt.PolicyRestrictedNodes != 3 ||
		ovSt.OnlineNodes != 2 || ovSt.UnreachableNodes != 1 || ovSt.PausedNodes != 1 {
		t.Fatalf("Station overview mismatch: total=%d observable=%d restricted=%d online=%d unreachable=%d paused=%d",
			ovSt.TotalNodes, ovSt.ObservableNodes, ovSt.PolicyRestrictedNodes, ovSt.OnlineNodes, ovSt.UnreachableNodes, ovSt.PausedNodes)
	}
	if ovSt.FailoverActive {
		t.Fatalf("non-root station perspective must NOT fabricate global FailoverActive=true")
	}

	stStatus := map[string]string{}
	for _, n := range ovSt.Nodes {
		stStatus[n.NodeID] = n.Status
	}
	wantSt := map[string]string{
		"station-e1":  model.NodeStatusOnline,
		"branch-east": model.NodeStatusOnline,
		"sub-e1":      model.NodeStatusUnreachable,
		"station-w1":  model.NodeStatusPaused,
		"group-hq":    model.NodeStatusPolicyRestricted,
		"branch-west": model.NodeStatusPolicyRestricted,
		"station-e2":  model.NodeStatusPolicyRestricted,
	}
	for id, want := range wantSt {
		if stStatus[id] != want {
			t.Fatalf("station perspective node %s status=%q, want %q (all=%+v)", id, stStatus[id], want, stStatus)
		}
	}

	// Verify ListNodesWithStatus also surfaces policy_restricted accurately.
	_, nodeViews := mgrSt.ListNodesWithStatus(ctx)
	for _, nv := range nodeViews {
		if want, ok := wantSt[nv.ID]; ok && nv.Status != want {
			t.Fatalf("ListNodesWithStatus node %s status=%q, want %q", nv.ID, nv.Status, want)
		}
	}

	// Verify policy-blocked probes NEVER open PeerCircuitBreaker!
	for _, peerID := range se1Agent.CircuitBreaker().OpenPeers() {
		if peerID == "group-hq" || peerID == "branch-west" || peerID == "station-e2" {
			t.Fatalf("policy-blocked peer %s must NOT trip PeerCircuitBreaker", peerID)
		}
	}

	// Verify federated conflict query coverage also marks policy-blocked peers as policy_restricted!
	page := mgrSt.QueryConflictsPaged(ctx, "", "", "", 1, 20)
	covMap := map[string]string{}
	for _, ns := range page.Coverage.Nodes {
		covMap[ns.NodeID] = ns.Status
	}
	if covMap["group-hq"] != NodeQueryPolicyRestricted || covMap["branch-west"] != NodeQueryPolicyRestricted {
		t.Fatalf("expected federated query coverage policy_restricted for group-hq & branch-west, got %+v", covMap)
	}
}
