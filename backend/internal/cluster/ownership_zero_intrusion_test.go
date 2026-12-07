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

// fourNodeTree holds a realistic 3-tier cluster with TWO sibling branches (branch-smx & branch-zz)
// plus a station under branch-smx (station-smx-1) to rigorously prove sibling isolation!
type fourNodeTree struct {
	gDB, smxDB, zzDB, stDB         *storage.SQLiteAdapter
	gEng, smxEng, zzEng, stEng     *engine.NodeEngine
	gAgent, smxAgent, zzAgent, stAgent *server.NodeAgent
	syncAll                        func(rounds int)
}

func setupFourNodeOwnershipCluster(t *testing.T, initSQL []string, declRules []*rules.SyncRule, smxBizCodes, zzBizCodes []string) (context.Context, *fourNodeTree) {
	t.Helper()
	ctx := context.Background()
	tmp := t.TempDir()

	openDB := func(name string) *storage.SQLiteAdapter {
		db, err := storage.NewSQLiteAdapter(filepath.Join(tmp, name))
		if err != nil {
			t.Fatalf("open %s: %v", name, err)
		}
		t.Cleanup(func() { _ = db.Close() })
		for _, ddl := range initSQL {
			if err := db.ExecDDL(ctx, ddl); err != nil {
				t.Fatalf("ddl on %s: %v", name, err)
			}
		}
		return db
	}

	tree := &fourNodeTree{
		gDB:   openDB("group.db"),
		smxDB: openDB("branch_smx.db"),
		zzDB:  openDB("branch_zz.db"),
		stDB:  openDB("station_smx_1.db"),
	}

	nodes := []*topology.Node{
		{ID: "group-hq", Name: "集团总部", Role: "group", ParentID: "", Online: true},
		{ID: "branch-smx", Name: "三门峡分公司", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true, BizCodes: smxBizCodes},
		{ID: "branch-zz", Name: "郑州分公司", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true, BizCodes: zzBizCodes},
		{ID: "station-smx-1", Name: "三门峡一站", Role: "station", ParentID: "branch-smx", TransportMode: topology.TransportParentPullPush, Online: true},
	}
	topo, err := topology.NewTopology(1, nodes)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: declRules}

	mkEngine := func(nodeID string, db *storage.SQLiteAdapter) (*engine.NodeEngine, *server.NodeAgent, string) {
		eng, err := engine.NewNodeEngine(ctx, nodeID, db, topology.CaptureTriggerOutbox, cfg)
		if err != nil {
			t.Fatalf("new engine %s: %v", nodeID, err)
		}
		ag := server.NewNodeAgent(eng, "ownership-sec", false, time.Second)
		addr, err := ag.ListenAndServe("127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen %s: %v", nodeID, err)
		}
		t.Cleanup(func() { ag.Stop() })
		return eng, ag, addr
	}

	var gAddr, smxAddr, zzAddr, stAddr string
	tree.gEng, tree.gAgent, gAddr = mkEngine("group-hq", tree.gDB)
	tree.smxEng, tree.smxAgent, smxAddr = mkEngine("branch-smx", tree.smxDB)
	tree.zzEng, tree.zzAgent, zzAddr = mkEngine("branch-zz", tree.zzDB)
	tree.stEng, tree.stAgent, stAddr = mkEngine("station-smx-1", tree.stDB)

	cfg2 := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: declRules}
	cfg2.Topology.Nodes["group-hq"].Endpoint = gAddr
	cfg2.Topology.Nodes["branch-smx"].Endpoint = smxAddr
	cfg2.Topology.Nodes["branch-zz"].Endpoint = zzAddr
	cfg2.Topology.Nodes["station-smx-1"].Endpoint = stAddr
	for _, eng := range []*engine.NodeEngine{tree.gEng, tree.smxEng, tree.zzEng, tree.stEng} {
		if err := eng.HotReloadConfig(ctx, cfg2); err != nil {
			t.Fatalf("reload %s: %v", eng.NodeID(), err)
		}
	}

	tree.syncAll = func(rounds int) {
		for i := 0; i < rounds; i++ {
			for _, ag := range []*server.NodeAgent{tree.stAgent, tree.smxAgent, tree.zzAgent, tree.gAgent} {
				if err := ag.SyncOnce(ctx); err != nil {
					t.Fatalf("sync %s: %v", ag.Engine.NodeID(), err)
				}
			}
		}
	}
	return ctx, tree
}

// TestZeroIntrusionAutoOriginFullLifecycle verifies 100% zero-intrusion sidecar-managed ownership
// on a business table that has ZERO owner/org/station columns!
func TestZeroIntrusionAutoOriginFullLifecycle(t *testing.T) {
	initSQL := []string{
		`CREATE TABLE wt_plain (
			plan_id TEXT PRIMARY KEY,
			title TEXT NOT NULL,
			amount INTEGER NOT NULL DEFAULT 0
		)`,
	}
	declRules := []*rules.SyncRule{
		{
			ID:               "rule-wt-plain",
			Name:             "零侵入边车归属测试",
			TableName:        "wt_plain",
			Enabled:          true,
			PrimaryKey:       "plan_id",
			ScopeType:        rules.ScopeSubtreeRouted,
			OwnerMode:        rules.OwnerModeAutoOrigin, // ZERO OwnerColumn / ZERO OwnerMapping!
			Direction:        rules.DirectionBidirectional,
			ConflictStrategy: rules.ConflictFieldMerge,
		},
	}

	ctx, tr := setupFourNodeOwnershipCluster(t, initSQL, declRules, nil, nil)

	// 1. Branch-SMX inserts P-SMX-1 -> syncs UP to Group HQ, strictly isolated from Branch-ZZ!
	if err := tr.smxDB.DirectUpsertRow(ctx, "wt_plain", "plan_id", map[string]any{
		"plan_id": "P-SMX-1", "title": "三门峡本地计划", "amount": 100,
	}); err != nil {
		t.Fatal(err)
	}
	// 2. Station-SMX-1 inserts P-ST1-1 -> syncs UP to Branch-SMX + Group HQ, strictly isolated from Branch-ZZ!
	if err := tr.stDB.DirectUpsertRow(ctx, "wt_plain", "plan_id", map[string]any{
		"plan_id": "P-ST1-1", "title": "三门峡一站计划", "amount": 200,
	}); err != nil {
		t.Fatal(err)
	}
	tr.syncAll(3)

	if row, _ := tr.gDB.GetRowByPK(ctx, "wt_plain", "plan_id", "P-SMX-1"); row == nil {
		t.Fatalf("expected group-hq to receive P-SMX-1")
	}
	if row, _ := tr.gDB.GetRowByPK(ctx, "wt_plain", "plan_id", "P-ST1-1"); row == nil {
		t.Fatalf("expected group-hq to receive P-ST1-1")
	}
	if row, _ := tr.smxDB.GetRowByPK(ctx, "wt_plain", "plan_id", "P-ST1-1"); row == nil {
		t.Fatalf("expected branch-smx to receive P-ST1-1 from child station-smx-1")
	}
	// CRITICAL SIBLING ISOLATION CHECK: branch-zz MUST NOT receive either row!
	if row, _ := tr.zzDB.GetRowByPK(ctx, "wt_plain", "plan_id", "P-SMX-1"); row != nil {
		t.Fatalf("LEAK: sibling branch-zz received branch-smx row P-SMX-1!")
	}
	if row, _ := tr.zzDB.GetRowByPK(ctx, "wt_plain", "plan_id", "P-ST1-1"); row != nil {
		t.Fatalf("LEAK: sibling branch-zz received station-smx-1 row P-ST1-1!")
	}

	// Verify sidecar _sync_row_meta.owner_node_id persisted accurately on Group HQ!
	metaSMX, _ := tr.gDB.GetRowMeta(ctx, "wt_plain", "P-SMX-1")
	if metaSMX == nil || metaSMX.OwnerNodeID != "branch-smx" {
		t.Fatalf("expected group-hq sidecar owner=branch-smx for P-SMX-1, got %+v", metaSMX)
	}
	metaST1, _ := tr.gDB.GetRowMeta(ctx, "wt_plain", "P-ST1-1")
	if metaST1 == nil || metaST1.OwnerNodeID != "station-smx-1" {
		t.Fatalf("expected group-hq sidecar owner=station-smx-1 for P-ST1-1, got %+v", metaST1)
	}

	// 3. Group HQ edits BOTH rows -> MUST route strictly back to original owning subtrees, NEVER to branch-zz!
	if err := tr.gDB.DirectUpsertRow(ctx, "wt_plain", "plan_id", map[string]any{
		"plan_id": "P-SMX-1", "title": "集团批复-三门峡", "amount": 150,
	}); err != nil {
		t.Fatal(err)
	}
	if err := tr.gDB.DirectUpsertRow(ctx, "wt_plain", "plan_id", map[string]any{
		"plan_id": "P-ST1-1", "title": "集团批复-一站", "amount": 250,
	}); err != nil {
		t.Fatal(err)
	}
	tr.syncAll(3)

	if row, _ := tr.smxDB.GetRowByPK(ctx, "wt_plain", "plan_id", "P-SMX-1"); row == nil || row["title"] != "集团批复-三门峡" {
		t.Fatalf("expected group-hq update on P-SMX-1 to reach branch-smx, got %+v", row)
	}
	if row, _ := tr.stDB.GetRowByPK(ctx, "wt_plain", "plan_id", "P-ST1-1"); row == nil || row["title"] != "集团批复-一站" {
		t.Fatalf("expected group-hq update on P-ST1-1 to reach station-smx-1, got %+v", row)
	}
	if row, _ := tr.zzDB.GetRowByPK(ctx, "wt_plain", "plan_id", "P-SMX-1"); row != nil {
		t.Fatalf("LEAK: group-hq update on P-SMX-1 leaked to sibling branch-zz!")
	}
	if row, _ := tr.zzDB.GetRowByPK(ctx, "wt_plain", "plan_id", "P-ST1-1"); row != nil {
		t.Fatalf("LEAK: group-hq update on P-ST1-1 leaked to sibling branch-zz!")
	}

	// 4. Group HQ deletes P-SMX-1 -> propagates ONLY to branch-smx!
	if err := tr.gDB.DirectDeleteRow(ctx, "wt_plain", "plan_id", "P-SMX-1"); err != nil {
		t.Fatal(err)
	}
	tr.syncAll(3)
	if row, _ := tr.smxDB.GetRowByPK(ctx, "wt_plain", "plan_id", "P-SMX-1"); row != nil {
		t.Fatalf("expected group-hq delete on P-SMX-1 to delete on branch-smx, still got %+v", row)
	}

	// 5. Merkle Audit across sibling branches MUST report 100% Consistent (zero false drift!)
	cfg := tr.gEng.Config()
	repZZ, err := tr.gAgent.CompareNodes(ctx, "wt_plain", cfg.Topology.Nodes["group-hq"], cfg.Topology.Nodes["branch-zz"])
	if err != nil {
		t.Fatalf("CompareNodes(group-hq, branch-zz): %v", err)
	}
	if !repZZ.Consistent || repZZ.SourceRowCount != 0 || repZZ.TargetRowCount != 0 {
		t.Fatalf("expected branch-zz scoped audit to be 100%% consistent with 0 rows, got consistent=%v src=%d tgt=%d",
			repZZ.Consistent, repZZ.SourceRowCount, repZZ.TargetRowCount)
	}
	repSMX, err := tr.gAgent.CompareNodes(ctx, "wt_plain", cfg.Topology.Nodes["group-hq"], cfg.Topology.Nodes["branch-smx"])
	if err != nil {
		t.Fatalf("CompareNodes(group-hq, branch-smx): %v", err)
	}
	if !repSMX.Consistent || repSMX.SourceRowCount != 1 || repSMX.TargetRowCount != 1 {
		t.Fatalf("expected branch-smx scoped audit to be 100%% consistent with 1 row, got consistent=%v src=%d tgt=%d",
			repSMX.Consistent, repSMX.SourceRowCount, repSMX.TargetRowCount)
	}

	// 6. Snapshot Bootstrap preserves sidecar owner_node_id AND respects sibling isolation!
	if err := tr.stDB.ExecDDL(ctx, `DELETE FROM wt_plain; DELETE FROM _sync_row_meta; DELETE FROM _sync_raw_capture;`); err != nil {
		t.Fatal(err)
	}
	applied, err := tr.gAgent.PushSnapshotToTarget(ctx, "wt_plain", cfg.Topology.Nodes["station-smx-1"])
	if err != nil {
		t.Fatalf("PushSnapshotToTarget(station-smx-1): %v", err)
	}
	if applied != 1 {
		t.Fatalf("expected 1 snapshot row applied to station-smx-1, got %d", applied)
	}
	stMeta, _ := tr.stDB.GetRowMeta(ctx, "wt_plain", "P-ST1-1")
	if stMeta == nil || stMeta.OwnerNodeID != "station-smx-1" {
		t.Fatalf("expected snapshot to preserve sidecar owner=station-smx-1, got %+v", stMeta)
	}
	appliedZZ, err := tr.gAgent.PushSnapshotToTarget(ctx, "wt_plain", cfg.Topology.Nodes["branch-zz"])
	if err != nil {
		t.Fatalf("PushSnapshotToTarget(branch-zz): %v", err)
	}
	if appliedZZ != 0 {
		t.Fatalf("LEAK: expected 0 snapshot rows for branch-zz, got %d", appliedZZ)
	}

	// 7. Online Zero-Intrusion Ownership Transfer: move P-ST1-1 from station-smx-1 -> branch-zz!
	// Business table wt_plain is NEVER altered; TreeSync updates sidecar owner, revokes old subtree, upserts new subtree!
	if _, err := tr.gEng.AssignRowOwner(ctx, "wt_plain", "P-ST1-1", "branch-zz"); err != nil {
		t.Fatalf("AssignRowOwner failed: %v", err)
	}
	tr.syncAll(4)

	if row, _ := tr.zzDB.GetRowByPK(ctx, "wt_plain", "plan_id", "P-ST1-1"); row == nil || row["title"] != "集团批复-一站" {
		t.Fatalf("expected branch-zz to receive transferred row P-ST1-1, got %+v", row)
	}
	if row, _ := tr.smxDB.GetRowByPK(ctx, "wt_plain", "plan_id", "P-ST1-1"); row != nil {
		t.Fatalf("expected old ancestor branch-smx to REVOKE P-ST1-1 after transfer, still got %+v", row)
	}
	if row, _ := tr.stDB.GetRowByPK(ctx, "wt_plain", "plan_id", "P-ST1-1"); row != nil {
		t.Fatalf("expected old owner station-smx-1 to REVOKE P-ST1-1 after transfer, still got %+v", row)
	}
	zzMeta, _ := tr.zzDB.GetRowMeta(ctx, "wt_plain", "P-ST1-1")
	if zzMeta == nil || zzMeta.OwnerNodeID != "branch-zz" {
		t.Fatalf("expected branch-zz sidecar owner=branch-zz, got %+v", zzMeta)
	}
	gMetaAfter, _ := tr.gDB.GetRowMeta(ctx, "wt_plain", "P-ST1-1")
	if gMetaAfter == nil || gMetaAfter.OwnerNodeID != "branch-zz" {
		t.Fatalf("expected group-hq sidecar owner=branch-zz, got %+v", gMetaAfter)
	}

	// Subsequent Group HQ edit on transferred row now routes ONLY to branch-zz!
	if err := tr.gDB.DirectUpsertRow(ctx, "wt_plain", "plan_id", map[string]any{
		"plan_id": "P-ST1-1", "title": "调拨后由郑州承接", "amount": 999,
	}); err != nil {
		t.Fatal(err)
	}
	tr.syncAll(3)
	if row, _ := tr.zzDB.GetRowByPK(ctx, "wt_plain", "plan_id", "P-ST1-1"); row == nil || row["title"] != "调拨后由郑州承接" {
		t.Fatalf("expected post-transfer edit to route to branch-zz, got %+v", row)
	}
	if row, _ := tr.smxDB.GetRowByPK(ctx, "wt_plain", "plan_id", "P-ST1-1"); row != nil {
		t.Fatalf("LEAK: post-transfer edit leaked back to old owner branch-smx!")
	}
}

// TestZeroIntrusionLookupWithNodeBizCodes reproduces the real enterprise schema:
// wt_plan(plan_id, site_id, title) + dimension table tnl_site(id, site_name, dept_id, section_id)
// with Node.BizCodes configured ONCE per branch (zero static owner_mapping, zero business-table change!).
func TestZeroIntrusionLookupWithNodeBizCodes(t *testing.T) {
	initSQL := []string{
		`CREATE TABLE tnl_site (
			id INTEGER PRIMARY KEY,
			site_name TEXT NOT NULL,
			dept_id INTEGER,
			section_id INTEGER
		)`,
		`CREATE TABLE wt_plan (
			plan_id TEXT PRIMARY KEY,
			site_id INTEGER NOT NULL,
			title TEXT NOT NULL
		)`,
	}
	declRules := []*rules.SyncRule{
		{
			ID:               "rule-tnl-site",
			Name:             "隧道维度表全网广播",
			TableName:        "tnl_site",
			Enabled:          true,
			PrimaryKey:       "id",
			ScopeType:        rules.ScopeBroadcast,
			Direction:        rules.DirectionBidirectional,
			ConflictStrategy: rules.ConflictHLCLWW,
		},
		{
			ID:          "rule-wt-plan",
			Name:        "作业计划按维度表动态路由",
			TableName:   "wt_plan",
			Enabled:     true,
			PrimaryKey:  "plan_id",
			ScopeType:   rules.ScopeSubtreeRouted,
			OwnerMode:   rules.OwnerModeLookup,
			OwnerColumn: "site_id",
			OwnerLookup: &rules.OwnerLookupConfig{
				Table:       "tnl_site",
				KeyColumn:   "id",
				ValueColumn: "dept_id",
				CacheTTLSec: 60,
			},
			// Intentionally empty OwnerMapping — resolved automatically via Node.BizCodes!
			Direction:        rules.DirectionBidirectional,
			ConflictStrategy: rules.ConflictFieldMerge,
		},
	}

	ctx, tr := setupFourNodeOwnershipCluster(t, initSQL, declRules, []string{"3313", "325"}, []string{"4414", "317"})

	// 1. Seed dimension table tnl_site on Group HQ -> broadcasts to all branches.
	for _, s := range []map[string]any{
		{"id": 1722, "site_name": "青石岭隧道", "dept_id": 3313, "section_id": 325},
		{"id": 1710, "site_name": "伏羲台隧道", "dept_id": 4414, "section_id": 317},
		{"id": 1750, "site_name": "未分配部门隧道", "dept_id": nil, "section_id": 325},
	} {
		if err := tr.gDB.DirectUpsertRow(ctx, "tnl_site", "id", s); err != nil {
			t.Fatal(err)
		}
	}
	tr.syncAll(3)

	// 2. Group HQ inserts wt_plan rows -> dynamically resolves site_id -> tnl_site.dept_id -> Node.BizCodes!
	if err := tr.gDB.DirectUpsertRow(ctx, "wt_plan", "plan_id", map[string]any{
		"plan_id": "PLAN-SMX", "site_id": 1722, "title": "青石岭月度巡检计划",
	}); err != nil {
		t.Fatal(err)
	}
	if err := tr.gDB.DirectUpsertRow(ctx, "wt_plan", "plan_id", map[string]any{
		"plan_id": "PLAN-ZZ", "site_id": 1710, "title": "伏羲台月度巡检计划",
	}); err != nil {
		t.Fatal(err)
	}
	tr.syncAll(3)

	if row, _ := tr.smxDB.GetRowByPK(ctx, "wt_plan", "plan_id", "PLAN-SMX"); row == nil {
		t.Fatalf("expected branch-smx to receive PLAN-SMX via LOOKUP(1722 -> 3313 -> branch-smx)")
	}
	if row, _ := tr.zzDB.GetRowByPK(ctx, "wt_plan", "plan_id", "PLAN-SMX"); row != nil {
		t.Fatalf("LEAK: branch-zz received PLAN-SMX!")
	}
	if row, _ := tr.zzDB.GetRowByPK(ctx, "wt_plan", "plan_id", "PLAN-ZZ"); row == nil {
		t.Fatalf("expected branch-zz to receive PLAN-ZZ via LOOKUP(1710 -> 4414 -> branch-zz)")
	}
	if row, _ := tr.smxDB.GetRowByPK(ctx, "wt_plan", "plan_id", "PLAN-ZZ"); row != nil {
		t.Fatalf("LEAK: branch-smx received PLAN-ZZ!")
	}

	// 3. Brand-new site_id=1799 added dynamically to tnl_site -> ZERO rule edits, automatic cache invalidation!
	if err := tr.gDB.DirectUpsertRow(ctx, "tnl_site", "id", map[string]any{
		"id": 1799, "site_name": "新建张茅隧道", "dept_id": 3313, "section_id": 325,
	}); err != nil {
		t.Fatal(err)
	}
	if err := tr.gDB.DirectUpsertRow(ctx, "wt_plan", "plan_id", map[string]any{
		"plan_id": "PLAN-NEW-SITE", "site_id": 1799, "title": "新建隧道计划",
	}); err != nil {
		t.Fatal(err)
	}
	tr.syncAll(3)
	if row, _ := tr.smxDB.GetRowByPK(ctx, "wt_plan", "plan_id", "PLAN-NEW-SITE"); row == nil {
		t.Fatalf("expected branch-smx to dynamically receive PLAN-NEW-SITE for brand-new site_id=1799")
	}
	if row, _ := tr.zzDB.GetRowByPK(ctx, "wt_plan", "plan_id", "PLAN-NEW-SITE"); row != nil {
		t.Fatalf("LEAK: branch-zz received PLAN-NEW-SITE!")
	}

	// 4. Updating wt_plan.site_id from 1722 (smx) -> 1710 (zz) triggers automatic ownership migration (REVOKE + UPSERT)!
	if err := tr.gDB.DirectUpsertRow(ctx, "wt_plan", "plan_id", map[string]any{
		"plan_id": "PLAN-SMX", "site_id": 1710, "title": "改派至伏羲台隧道",
	}); err != nil {
		t.Fatal(err)
	}
	tr.syncAll(4)
	if row, _ := tr.smxDB.GetRowByPK(ctx, "wt_plan", "plan_id", "PLAN-SMX"); row != nil {
		t.Fatalf("expected branch-smx to REVOKE PLAN-SMX after site_id changed to 1710, still got %+v", row)
	}
	if row, _ := tr.zzDB.GetRowByPK(ctx, "wt_plan", "plan_id", "PLAN-SMX"); row == nil || row["title"] != "改派至伏羲台隧道" {
		t.Fatalf("expected branch-zz to receive PLAN-SMX after site_id changed to 1710, got %+v", row)
	}

	// 5. Real-world edge case: NULL dept_id (site_id=1750) or unmapped site_id=99999 written on branch-smx
	//    -> MUST safely fall back to sidecar owner branch-smx, sync UP to Group HQ, and NEVER leak to branch-zz!
	if err := tr.smxDB.DirectUpsertRow(ctx, "wt_plan", "plan_id", map[string]any{
		"plan_id": "PLAN-NULL-DEPT", "site_id": 1750, "title": "无dept_id兜底测试",
	}); err != nil {
		t.Fatal(err)
	}
	tr.syncAll(3)
	if row, _ := tr.gDB.GetRowByPK(ctx, "wt_plan", "plan_id", "PLAN-NULL-DEPT"); row == nil {
		t.Fatalf("expected group-hq to receive PLAN-NULL-DEPT from branch-smx")
	}
	if row, _ := tr.zzDB.GetRowByPK(ctx, "wt_plan", "plan_id", "PLAN-NULL-DEPT"); row != nil {
		t.Fatalf("LEAK: unmapped/NULL-dept row PLAN-NULL-DEPT leaked to sibling branch-zz!")
	}
	// Group HQ editing that unmapped row still routes back ONLY to branch-smx via preserved sidecar owner!
	if err := tr.gDB.DirectUpsertRow(ctx, "wt_plan", "plan_id", map[string]any{
		"plan_id": "PLAN-NULL-DEPT", "site_id": 1750, "title": "集团审核兜底行",
	}); err != nil {
		t.Fatal(err)
	}
	tr.syncAll(3)
	if row, _ := tr.smxDB.GetRowByPK(ctx, "wt_plan", "plan_id", "PLAN-NULL-DEPT"); row == nil || row["title"] != "集团审核兜底行" {
		t.Fatalf("expected group-hq edit on unmapped row to reach branch-smx, got %+v", row)
	}
	if row, _ := tr.zzDB.GetRowByPK(ctx, "wt_plan", "plan_id", "PLAN-NULL-DEPT"); row != nil {
		t.Fatalf("LEAK: group-hq edit on unmapped row leaked to branch-zz!")
	}

	// 6. Verify AssignRowOwner guard on LOOKUP mode:
	//    - Mapped row PLAN-SMX (site_id=1710 -> branch-zz) MUST be rejected to prevent sidecar/lookup split-brain!
	//    - Unmapped/NULL fallback row PLAN-NULL-DEPT (site_id=1750, dept_id=NULL) MAY be reassigned via sidecar!
	if _, err := tr.gEng.AssignRowOwner(ctx, "wt_plan", "PLAN-SMX", "branch-smx"); err == nil {
		t.Fatalf("expected AssignRowOwner to reject deterministically mapped LOOKUP row PLAN-SMX")
	}
	if _, err := tr.gEng.AssignRowOwner(ctx, "wt_plan", "PLAN-NULL-DEPT", "branch-zz"); err != nil {
		t.Fatalf("expected AssignRowOwner to allow unmapped LOOKUP fallback row PLAN-NULL-DEPT: %v", err)
	}
	tr.syncAll(4)
	if row, _ := tr.zzDB.GetRowByPK(ctx, "wt_plan", "plan_id", "PLAN-NULL-DEPT"); row == nil {
		t.Fatalf("expected branch-zz to receive reassigned unmapped LOOKUP row PLAN-NULL-DEPT")
	}
	if row, _ := tr.smxDB.GetRowByPK(ctx, "wt_plan", "plan_id", "PLAN-NULL-DEPT"); row != nil {
		t.Fatalf("expected branch-smx to revoke reassigned unmapped LOOKUP row PLAN-NULL-DEPT")
	}

	// 7. Merkle Consistency Audit for BOTH branches MUST report 100% Consistent!
	cfg := tr.gEng.Config()
	for _, branchID := range []string{"branch-smx", "branch-zz"} {
		rep, err := tr.gAgent.CompareNodes(ctx, "wt_plan", cfg.Topology.Nodes["group-hq"], cfg.Topology.Nodes[branchID])
		if err != nil {
			t.Fatalf("CompareNodes(wt_plan, %s): %v", branchID, err)
		}
		if !rep.Consistent {
			t.Fatalf("expected LOOKUP table wt_plan audit to be consistent for %s, got missing=%d extra=%d mismatch=%d",
				branchID, len(rep.MissingOnTarget), len(rep.ExtraOnTarget), len(rep.MismatchedRows))
		}
	}
}

// TestZeroIntrusionColumnModeWithNodeBizCodes verifies that COLUMN mode automatically resolves
// Node.BizCodes without repeating OwnerMapping, while still letting explicit OwnerMapping override BizCodes.
func TestZeroIntrusionColumnModeWithNodeBizCodes(t *testing.T) {
	initSQL := []string{
		`CREATE TABLE biz_dept_tasks (
			task_id TEXT PRIMARY KEY,
			dept_id TEXT NOT NULL,
			title TEXT NOT NULL
		)`,
	}
	declRules := []*rules.SyncRule{
		{
			ID:          "rule-dept-tasks",
			TableName:   "biz_dept_tasks",
			Enabled:     true,
			PrimaryKey:  "task_id",
			ScopeType:   rules.ScopeSubtreeRouted,
			OwnerMode:   rules.OwnerModeColumn,
			OwnerColumn: "dept_id",
			// Override ONLY special code "9999" -> branch-zz; normal codes "3313" & "4414" come from Node.BizCodes!
			OwnerMapping:     map[string]string{"9999": "branch-zz"},
			Direction:        rules.DirectionBidirectional,
			ConflictStrategy: rules.ConflictHLCLWW,
		},
	}

	ctx, tr := setupFourNodeOwnershipCluster(t, initSQL, declRules, []string{"3313"}, []string{"4414"})

	if err := tr.gDB.DirectUpsertRow(ctx, "biz_dept_tasks", "task_id", map[string]any{
		"task_id": "T1", "dept_id": "3313", "title": "由BizCodes自动路由至三门峡",
	}); err != nil {
		t.Fatal(err)
	}
	if err := tr.gDB.DirectUpsertRow(ctx, "biz_dept_tasks", "task_id", map[string]any{
		"task_id": "T2", "dept_id": "9999", "title": "由单表Mapping覆写路由至郑州",
	}); err != nil {
		t.Fatal(err)
	}
	tr.syncAll(3)

	if row, _ := tr.smxDB.GetRowByPK(ctx, "biz_dept_tasks", "task_id", "T1"); row == nil {
		t.Fatalf("expected branch-smx to receive T1 via Node.BizCodes")
	}
	if row, _ := tr.zzDB.GetRowByPK(ctx, "biz_dept_tasks", "task_id", "T1"); row != nil {
		t.Fatalf("LEAK: branch-zz received T1!")
	}
	if row, _ := tr.zzDB.GetRowByPK(ctx, "biz_dept_tasks", "task_id", "T2"); row == nil {
		t.Fatalf("expected branch-zz to receive T2 via rule OwnerMapping override")
	}
	if row, _ := tr.smxDB.GetRowByPK(ctx, "biz_dept_tasks", "task_id", "T2"); row != nil {
		t.Fatalf("LEAK: branch-smx received T2!")
	}
}
