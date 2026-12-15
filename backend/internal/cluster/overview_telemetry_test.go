package cluster

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

// TestOverviewProbeRTTAndPartialPartitionFailoverLinks verifies:
//  1. Overview measures monotonic single-clock ProbeRTTMS (>=1ms) for remote online nodes regardless of event count or clock skew.
//  2. When Group HQ activates a partial-partition bypass (branch reachable from HQ, but branch->station broken),
//     Overview exposes the failover_direct link, marks the broken primary edge inactive, and keeps FailoverActive flags aligned.
//  3. When no bypass target is active, Overview never leaves a stale orphan FailoverActive badge on the root node.
func TestOverviewProbeRTTAndPartialPartitionFailoverLinks(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	gDB, err := storage.NewSQLiteAdapter(filepath.Join(tmp, "g.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer gDB.Close()
	bDB, err := storage.NewSQLiteAdapter(filepath.Join(tmp, "b.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer bDB.Close()
	sDB, err := storage.NewSQLiteAdapter(filepath.Join(tmp, "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer sDB.Close()

	nodes := []*topology.Node{
		{ID: "group-hq", Name: "集团级", Role: "group", ParentID: "", Online: true},
		{ID: "branch-smx", Name: "三门峡分公司", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportReverseWSTunnel, Online: true},
		{ID: "station-temp", Name: "三门峡站级-临时", Role: "station", ParentID: "branch-smx", TransportMode: topology.TransportDirectPushPull, AllowDirectFailover: true, Online: true},
	}
	topo, err := topology.NewTopology(1, nodes)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules:    []*rules.SyncRule{},
	}

	gEng, err := engine.NewNodeEngine(ctx, "group-hq", gDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	bEng, err := engine.NewNodeEngine(ctx, "branch-smx", bDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	sEng, err := engine.NewNodeEngine(ctx, "station-temp", sDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}

	const sec = "ov-telemetry-sec"
	gAgent := server.NewNodeAgent(gEng, sec, true, time.Hour)
	bAgent := server.NewNodeAgent(bEng, sec, true, time.Hour)
	sAgent := server.NewNodeAgent(sEng, sec, true, time.Hour)

	gAddr, err := gAgent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	bAddr, err := bAgent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	sAddr, err := sAgent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer gAgent.Stop()
	defer bAgent.Stop()
	defer sAgent.Stop()

	cfgLive := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: []*rules.SyncRule{}}
	cfgLive.Topology.Nodes["group-hq"].Endpoint = gAddr
	cfgLive.Topology.Nodes["branch-smx"].Endpoint = bAddr
	cfgLive.Topology.Nodes["station-temp"].Endpoint = sAddr
	_ = gEng.HotReloadConfig(ctx, cfgLive)
	_ = bEng.HotReloadConfig(ctx, cfgLive)
	_ = sEng.HotReloadConfig(ctx, cfgLive)

	mgr := NewStandaloneManager(gAgent, cfgLive)
	defer mgr.Close()

	// 1. Healthy baseline: remote nodes must report ProbeRTTMS >= 1 and LatencySamples == 0 (no fake <1ms)
	// Even if a stale FailoverState(true) lingered on root without any active bypass target, Overview must reconcile it to false.
	gEng.SetFailoverState(true, "")
	mgr.invalidateOverviewCache()
	ov := mgr.Overview(ctx)

	if ov.OnlineNodes != 3 || ov.TotalNodes != 3 {
		t.Fatalf("expected 3/3 online, got %d/%d", ov.OnlineNodes, ov.TotalNodes)
	}
	if ov.FailoverActive {
		t.Fatalf("expected FailoverActive=false with no active bypass targets")
	}
	nodeByID := map[string]model.NodeRuntimeStats{}
	for _, n := range ov.Nodes {
		nodeByID[n.NodeID] = n
	}
	if nodeByID["group-hq"].FailoverActive {
		t.Fatalf("expected stale root FailoverActive to be reconciled to false when zero bypass links exist")
	}
	for _, remoteID := range []string{"branch-smx", "station-temp"} {
		rn := nodeByID[remoteID]
		if rn.ProbeRTTMS < 1 {
			t.Fatalf("expected remote node %s to report ProbeRTTMS >= 1, got %d", remoteID, rn.ProbeRTTMS)
		}
		if rn.LatencySamples != 0 {
			t.Fatalf("expected idle remote node %s to report LatencySamples == 0, got %d", remoteID, rn.LatencySamples)
		}
	}

	// 2. Simulate partial partition: branch-smx circuit breaker marks station-temp open,
	//    and group-hq engine activates bypass target ["station-temp"] while all 3 nodes remain reachable from HQ!
	bAgent.CircuitBreaker().MarkForcedOffline("station-temp", true)
	gEng.SetActiveBypassTargets([]string{"station-temp"})
	gEng.SetFailoverState(true, "")
	mgr.invalidateOverviewCache()

	ovPart := mgr.Overview(ctx)
	if !ovPart.FailoverActive {
		t.Fatalf("expected ovPart.FailoverActive=true during partial-partition bypass")
	}
	var foundFailoverLink, primaryEdgeDeactivated bool
	for _, lk := range ovPart.Links {
		if lk.IsFailover && lk.FromID == "group-hq" && lk.ToID == "station-temp" && lk.Active {
			foundFailoverLink = true
		}
		if !lk.IsFailover && lk.FromID == "branch-smx" && lk.ToID == "station-temp" && !lk.Active {
			primaryEdgeDeactivated = true
		}
	}
	if !foundFailoverLink {
		t.Fatalf("expected failover_direct link group-hq -> station-temp during partial partition, links=%+v", ovPart.Links)
	}
	if !primaryEdgeDeactivated {
		t.Fatalf("expected broken primary edge branch-smx -> station-temp to be marked inactive, links=%+v", ovPart.Links)
	}
	partByID := map[string]model.NodeRuntimeStats{}
	for _, n := range ovPart.Nodes {
		partByID[n.NodeID] = n
	}
	if !partByID["group-hq"].FailoverActive || !partByID["station-temp"].FailoverActive {
		t.Fatalf("expected group-hq and station-temp FailoverActive=true during partial partition, got g=%v s=%v",
			partByID["group-hq"].FailoverActive, partByID["station-temp"].FailoverActive)
	}
	if len(partByID["branch-smx"].UnreachablePeers) != 1 || partByID["branch-smx"].UnreachablePeers[0] != "station-temp" {
		t.Fatalf("expected branch-smx UnreachablePeers=[station-temp], got %v", partByID["branch-smx"].UnreachablePeers)
	}

	// Removing the bypass does not heal the original link. Both endpoints still
	// respond to HQ, which must continue to show the reported primary outage.
	gEng.SetActiveBypassTargets(nil)
	mgr.invalidateOverviewCache()
	noBypass := mgr.Overview(ctx)
	if noBypass.FailoverActive || noBypass.OnlineNodes != 3 {
		t.Fatalf("expected three online nodes and no active bypass: %+v", noBypass)
	}
	for _, link := range noBypass.Links {
		if link.FromID == "branch-smx" && link.ToID == "station-temp" {
			if link.Active || link.Status != "inactive" {
				t.Fatalf("reported interrupted link must stay inactive without bypass: %+v", link)
			}
			break
		}
	}

	// 3. Heal partial partition: bypass link disappears and primary edge restores active=true
	bAgent.CircuitBreaker().MarkForcedOffline("station-temp", false)
	gEng.SetActiveBypassTargets(nil)
	gEng.SetFailoverState(false, "")
	mgr.invalidateOverviewCache()

	ovHealed := mgr.Overview(ctx)
	if ovHealed.FailoverActive {
		t.Fatalf("expected ovHealed.FailoverActive=false after heal")
	}
	for _, lk := range ovHealed.Links {
		if lk.IsFailover {
			t.Fatalf("unexpected failover link after heal: %+v", lk)
		}
		if lk.FromID == "branch-smx" && lk.ToID == "station-temp" && !lk.Active {
			t.Fatalf("expected branch-smx -> station-temp link active after heal")
		}
	}
}
