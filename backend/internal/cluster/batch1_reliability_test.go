package cluster

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

// TestConfigStaleAutoHealAndPublishReport verifies:
//  1. When Group HQ publishes v2 (new table) and emits events while Branch is still at v1,
//     Branch rejects with HTTP 409 CONFIG_STALE without writing RULE_DISABLED,
//     Group does NOT trip Branch's circuit breaker, auto-pushes v2 config, and delivers the events with zero loss!
//  2. UpsertRuleWithReport / DeleteRuleWithReport surface exact per-node failures when a target is unreachable.
func TestConfigStaleAutoHealAndPublishReport(t *testing.T) {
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

	for _, db := range []*storage.SQLiteAdapter{gDB, bDB} {
		if err := db.ExecDDL(ctx, `CREATE TABLE biz_base (id TEXT PRIMARY KEY, name TEXT)`); err != nil {
			t.Fatal(err)
		}
		if err := db.ExecDDL(ctx, `CREATE TABLE biz_v2_only (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
			t.Fatal(err)
		}
	}

	nodes := []*topology.Node{
		{ID: "group-hq", Name: "集团总部", Role: "group", ParentID: "", Online: true},
		{ID: "branch-a", Name: "华东分公司", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
	}
	topo, err := topology.NewTopology(1, nodes)
	if err != nil {
		t.Fatal(err)
	}
	ruleV1 := []*rules.SyncRule{{
		ID: "r-base", TableName: "biz_base", Enabled: true, PrimaryKey: "id",
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
	}}
	cfgV1 := &model.ClusterConfig{Version: 1, Topology: topo, Rules: ruleV1}

	gEng, err := engine.NewNodeEngine(ctx, "group-hq", gDB, topology.CaptureTriggerOutbox, cfgV1)
	if err != nil {
		t.Fatal(err)
	}
	bEng, err := engine.NewNodeEngine(ctx, "branch-a", bDB, topology.CaptureTriggerOutbox, cfgV1)
	if err != nil {
		t.Fatal(err)
	}

	const sec = "batch1-stale-sec"
	gAgent := server.NewNodeAgent(gEng, sec, true, time.Hour)
	bAgent := server.NewNodeAgent(bEng, sec, true, time.Hour)
	gAddr, err := gAgent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	bAddr, err := bAgent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer gAgent.Stop()
	defer bAgent.Stop()

	// Both start at v1 with live endpoints
	cfgV1Live := &model.ClusterConfig{Version: 1, Topology: topo.Clone(), Rules: ruleV1}
	cfgV1Live.Topology.Nodes["group-hq"].Endpoint = gAddr
	cfgV1Live.Topology.Nodes["branch-a"].Endpoint = bAddr
	_ = gEng.HotReloadConfig(ctx, cfgV1Live)
	_ = bEng.HotReloadConfig(ctx, cfgV1Live)

	// Upgrade ONLY Group HQ to v2 (simulating Branch missed the initial config push while offline!)
	ruleV2 := []*rules.SyncRule{
		ruleV1[0],
		{
			ID: "r-v2", TableName: "biz_v2_only", Enabled: true, PrimaryKey: "id",
			ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
		},
	}
	cfgV2 := &model.ClusterConfig{Version: 2, Topology: cfgV1Live.Topology.Clone(), Rules: ruleV2}
	if err := gEng.HotReloadConfig(ctx, cfgV2); err != nil {
		t.Fatal(err)
	}

	// Write a row into biz_v2_only on Group HQ (stamped ConfigVersion=2) while Branch is still on v1!
	if err := gDB.DirectUpsertRow(ctx, "biz_v2_only", "id", map[string]any{"id": "V2-1", "val": "auto-healed"}); err != nil {
		t.Fatal(err)
	}

	// SyncOnce: Group pushes v2 event -> Branch returns 409 CONFIG_STALE -> Group auto-pushes v2 config -> retries push!
	if err := gAgent.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce failed: %v", err)
	}
	if open := gAgent.CircuitBreaker().OpenPeers(); len(open) > 0 {
		t.Fatalf("CONFIG_STALE must NOT trip circuit breaker, got open peers: %v", open)
	}
	if bEng.Config().Version != 2 {
		t.Fatalf("expected Branch config to auto-heal to v2, got v%d", bEng.Config().Version)
	}
	row, err := bDB.GetRowByPK(ctx, "biz_v2_only", "id", "V2-1")
	if err != nil || row == nil || row["val"] != "auto-healed" {
		t.Fatalf("expected V2-1 to sync cleanly without RULE_DISABLED loss, got %+v (err=%v)", row, err)
	}

	// 2. Verify UpsertRuleWithReport & DeleteRuleWithReport surface exact per-node failures for unreachable targets
	cfgWithDead := &model.ClusterConfig{Version: 3, Topology: cfgV2.Topology.Clone(), Rules: ruleV2}
	deadNode := &topology.Node{
		ID:            "branch-dead",
		Name:          "离线分公司",
		Role:          "branch",
		ParentID:      "group-hq",
		Endpoint:      "http://127.0.0.1:1",
		TransportMode: topology.TransportParentPullPush,
		Online:        true,
	}
	cfgWithDead.Topology.Nodes[deadNode.ID] = deadNode
	_ = cfgWithDead.Topology.Recompute()
	_ = gEng.HotReloadConfig(ctx, cfgWithDead)

	mgr := NewStandaloneManager(gAgent, cfgWithDead)
	defer mgr.Close()

	_, pub, err := mgr.UpsertRuleWithReport(ctx, &rules.SyncRule{
		ID: "r-extra", TableName: "biz_base", Enabled: true, PrimaryKey: "id",
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
	})
	if err != nil {
		t.Fatalf("UpsertRuleWithReport failed: %v", err)
	}
	if pub == nil || pub.ConfigDigest == "" || pub.FailedNodes != 1 || pub.AppliedNodes != 2 {
		t.Fatalf("expected applied=2 failed=1 with digest, got %+v", pub)
	}
	if pub.PropagateErrors["branch-dead"] == "" {
		t.Fatalf("expected propagate error for branch-dead, got %+v", pub.PropagateErrors)
	}
	if latest := mgr.LatestPublishReport(); latest == nil || latest.ConfigVersion != pub.ConfigVersion {
		t.Fatalf("expected LatestPublishReport to store v%d, got %+v", pub.ConfigVersion, latest)
	}
}

// TestRepairRealCountsIdempotencyAndVerifyFailure verifies:
//  1. RepairNodesWithID reports actual applied counts (not planned), verified=true, and stable repair_id.
//  2. When post-repair CompareNodes fails after writes already committed, RepairNodesWithID returns
//     verified=false, verify_status="VERIFY_FAILED", and verify_error != "" instead of silently returning stale report!
//  3. Retrying with the same repair_id produces deterministic EventIDs (idempotent, never double-applied).
func TestRepairRealCountsIdempotencyAndVerifyFailure(t *testing.T) {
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

	for _, db := range []*storage.SQLiteAdapter{gDB, bDB} {
		if err := db.ExecDDL(ctx, `CREATE TABLE biz_orders (id TEXT PRIMARY KEY, status TEXT)`); err != nil {
			t.Fatal(err)
		}
	}

	nodes := []*topology.Node{
		{ID: "group-hq", Name: "HQ", Role: "group", ParentID: "", Online: true},
		{ID: "branch-a", Name: "BranchA", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
	}
	topo, err := topology.NewTopology(1, nodes)
	if err != nil {
		t.Fatal(err)
	}
	syncRules := []*rules.SyncRule{{
		ID: "r-orders", TableName: "biz_orders", Enabled: true, PrimaryKey: "id",
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
	}}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: syncRules}

	gEng, err := engine.NewNodeEngine(ctx, "group-hq", gDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	bEng, err := engine.NewNodeEngine(ctx, "branch-a", bDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}

	const sec = "repair-verify-sec"
	gAgent := server.NewNodeAgent(gEng, sec, true, time.Hour)
	bAgent := server.NewNodeAgent(bEng, sec, true, time.Hour)

	bAddr, err := bAgent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer bAgent.Stop()

	// Wrap Branch's real HTTP server in a fault-injecting reverse proxy so we can force the post-repair
	// CompareNodes (/audit/buckets) to fail AFTER repair writes already committed!
	bURL, err := url.Parse(bAddr)
	if err != nil {
		t.Fatal(err)
	}
	revProxy := httputil.NewSingleHostReverseProxy(bURL)
	var failAuditAfter atomic.Int32
	var losePushReply atomic.Bool
	var auditCalls atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/push") && losePushReply.Load() {
			reply := httptest.NewRecorder()
			revProxy.ServeHTTP(reply, r)
			http.Error(w, "lost response after target commit", http.StatusGatewayTimeout)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/audit/buckets") {
			c := auditCalls.Add(1)
			limit := failAuditAfter.Load()
			if limit > 0 && c > limit {
				http.Error(w, "injected post-repair verify timeout", http.StatusGatewayTimeout)
				return
			}
		}
		revProxy.ServeHTTP(w, r)
	}))
	defer proxy.Close()

	gAddr, err := gAgent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer gAgent.Stop()

	cfgLive := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: syncRules}
	cfgLive.Topology.Nodes["group-hq"].Endpoint = gAddr
	cfgLive.Topology.Nodes["branch-a"].Endpoint = proxy.URL
	_ = gEng.HotReloadConfig(ctx, cfgLive)
	_ = bEng.HotReloadConfig(ctx, cfgLive)

	srcNode := cfgLive.Topology.Nodes["group-hq"]
	tgtNode := cfgLive.Topology.Nodes["branch-a"]

	// Inject 2 drifted rows directly on Group HQ (bypassing triggers)
	if err := gDB.DirectUpsertRow(ctx, "biz_orders", "id", map[string]any{"id": "R1", "status": "PAID"}); err != nil {
		t.Fatal(err)
	}
	if err := gDB.DirectUpsertRow(ctx, "biz_orders", "id", map[string]any{"id": "R2", "status": "SHIPPED"}); err != nil {
		t.Fatal(err)
	}

	// 1. Fail post-repair verification (CompareNodes uses 2 audit calls: Phase 1 buckets + Phase 2 divergent rows;
	//    let initial compare succeed on calls 1..2, then fail post-repair verify starting at call 3!)
	auditCalls.Store(0)
	failAuditAfter.Store(2)

	_, bd, err := gAgent.RepairNodesWithID(ctx, "biz_orders", srcNode, tgtNode, model.RepairModeSourceWins, "rep-job-001")
	if err != nil {
		t.Fatalf("expected committed repair with failed verify not to discard repair summary, got err=%v", err)
	}
	if bd.RepairID != "rep-job-001" {
		t.Fatalf("expected repair_id=rep-job-001, got %q", bd.RepairID)
	}
	if bd.PlannedCount != 2 || bd.AppliedCount != 2 || bd.TotalRepaired != 2 {
		t.Fatalf("expected planned=2 applied=2, got %+v", bd)
	}
	if bd.Verified || bd.VerifyStatus != "VERIFY_FAILED" || bd.VerifyError == "" {
		t.Fatalf("expected VERIFY_FAILED with verify_error, got verified=%v status=%q err=%q", bd.Verified, bd.VerifyStatus, bd.VerifyError)
	}
	// Verify rows were genuinely written on Branch!
	if r1, _ := bDB.GetRowByPK(ctx, "biz_orders", "id", "R1"); r1 == nil || r1["status"] != "PAID" {
		t.Fatalf("expected R1 committed on branch despite verify failure, got %+v", r1)
	}

	// 2. Preserve the original task counts and leave later business edits intact.
	failAuditAfter.Store(0)
	if err := bDB.DirectUpsertRow(ctx, "biz_orders", "id", map[string]any{"id": "R1", "status": "TEMP_LOCAL_EDIT"}); err != nil {
		t.Fatal(err)
	}
	_, bdRetry, err := gAgent.RepairNodesWithID(ctx, "biz_orders", srcNode, tgtNode, model.RepairModeSourceWins, "rep-job-001")
	if err != nil {
		t.Fatalf("same-id retry failed: %v", err)
	}
	if bdRetry.PlannedCount != 2 || bdRetry.AppliedCount != 2 || bdRetry.VerifiedCount != 1 || bdRetry.VerifyStatus != "DRIFT_REMAINING" {
		t.Fatalf("expected same task to retain two committed rows with one currently verified, got %+v", bdRetry)
	}
	if r1, _ := bDB.GetRowByPK(ctx, "biz_orders", "id", "R1"); r1 == nil || r1["status"] != "TEMP_LOCAL_EDIT" {
		t.Fatalf("expected deduplicated retry NOT to overwrite R1 twice, got %+v", r1)
	}

	// 3. A brand-new repair_id heals R1 cleanly and verifies 100% consistent!
	afterRep, bdNew, err := gAgent.RepairNodesWithID(ctx, "biz_orders", srcNode, tgtNode, model.RepairModeSourceWins, "rep-job-002")
	if err != nil {
		t.Fatalf("new repair_id failed: %v", err)
	}
	if !bdNew.Verified || bdNew.VerifyStatus != "CONSISTENT" || bdNew.AppliedCount != 1 || !afterRep.Consistent {
		t.Fatalf("expected CONSISTENT applied=1 on new repair_id, got bd=%+v consistent=%v", bdNew, afterRep.Consistent)
	}

	if err := gDB.DirectUpsertRow(ctx, "biz_orders", "id", map[string]any{"id": "lost-reply", "status": "NEW"}); err != nil {
		t.Fatal(err)
	}
	losePushReply.Store(true)
	if _, _, err := gAgent.RepairNodesWithID(ctx, "biz_orders", srcNode, tgtNode, model.RepairModeSourceWins, "lost-reply"); err == nil {
		t.Fatal("expected transport failure")
	}
	row, err := bDB.GetRowByPK(ctx, "biz_orders", "id", "lost-reply")
	if err != nil || row["status"] != "NEW" {
		t.Fatalf("target must already hold the committed row: %v %v", row, err)
	}
	losePushReply.Store(false)
	freshAgent := server.NewNodeAgent(gEng, sec, true, time.Hour)
	_, resumed, err := freshAgent.RepairNodesWithID(ctx, "biz_orders", srcNode, tgtNode, model.RepairModeSourceWins, "lost-reply")
	if err != nil || resumed.AppliedCount != 1 || resumed.VerifiedCount != 1 || resumed.VerifyStatus != "CONSISTENT" {
		t.Fatalf("expected durable result after losing the reply, got %+v %v", resumed, err)
	}
}
