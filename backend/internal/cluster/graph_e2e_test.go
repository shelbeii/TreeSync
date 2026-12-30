package cluster

import (
	"context"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/topology"
)

func TestGraphDemoMultiSubgraphE2E(t *testing.T) {
	dir := t.TempDir()
	mgr, err := NewGraphDemoClusterManager(dir, "graph-e2e-secret", 300*time.Millisecond)
	if err != nil {
		t.Fatalf("NewGraphDemoClusterManager: %v", err)
	}
	defer mgr.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Extra convergence wave so all WS + polling edges finish initial propagation deterministically
	mgr.TriggerFullSync(ctx, 3)

	// 1. Verify GraphOverview reports 9 nodes, 6 edges, 3 independent WCC subgraphs
	ov := mgr.GraphOverview(ctx)
	if ov.Mode != "graph" {
		t.Fatalf("expected mode=graph, got %q", ov.Mode)
	}
	if ov.TotalNodes != 9 || ov.TotalEdges != 6 || ov.TotalSubgraphs != 3 {
		t.Fatalf("unexpected overview counts: nodes=%d edges=%d subgraphs=%d", ov.TotalNodes, ov.TotalEdges, ov.TotalSubgraphs)
	}
	if ov.Validation == nil || !ov.Validation.Valid {
		t.Fatalf("expected demo graph validation to pass, errors=%+v", ov.Validation.Errors)
	}

	// 2. Subgraph 1 (Classic 3-Tier Tree): station-sh -> branch-east -> hq-main & sys_dict downstream
	hq, _ := mgr.GetAgent("hq-main")
	be, _ := mgr.GetAgent("branch-east")
	sh, _ := mgr.GetAgent("station-sh")
	if row, err := hq.Engine.DB().GetRowByPK(ctx, "biz_work_orders", "order_id", "WO-SH-101"); err != nil || row == nil {
		t.Fatalf("expected WO-SH-101 to propagate from station-sh to hq-main via branch-east, err=%v", err)
	}
	if row, err := be.Engine.DB().GetRowByPK(ctx, "biz_work_orders", "order_id", "WO-SH-101"); err != nil || row == nil {
		t.Fatalf("expected WO-SH-101 on branch-east, err=%v", err)
	}
	if row, err := sh.Engine.DB().GetRowByPK(ctx, "sys_dict", "dict_key", "PAY_STATUS_PAID"); err != nil || row == nil {
		t.Fatalf("expected PAY_STATUS_PAID to propagate from hq-main down to station-sh, err=%v", err)
	}

	// 3. Subgraph 2 (Active-Active Peer Pair): dc-beijing <-> dc-shenzhen
	bj, _ := mgr.GetAgent("dc-beijing")
	sz, _ := mgr.GetAgent("dc-shenzhen")
	if row, err := sz.Engine.DB().GetRowByPK(ctx, "biz_orders", "order_id", "AA-1001"); err != nil || row == nil {
		t.Fatalf("expected AA-1001 from dc-beijing on dc-shenzhen, err=%v", err)
	}
	if row, err := bj.Engine.DB().GetRowByPK(ctx, "biz_orders", "order_id", "AA-2001"); err != nil || row == nil {
		t.Fatalf("expected AA-2001 from dc-shenzhen on dc-beijing, err=%v", err)
	}
	// Verify subgraph isolation: Subgraph 2 orders must NOT bleed into Subgraph 1 or 3!
	if row, _ := hq.Engine.DB().GetRowByPK(ctx, "biz_orders", "order_id", "AA-1001"); row != nil {
		t.Fatalf("subgraph isolation violated: AA-1001 appeared in hq-main")
	}

	// 4. Subgraph 3 (Fan-In + Reverse Pull + Masking + Exclude + Filter + Composite PK)
	bi, _ := mgr.GetAgent("bi-warehouse")
	odsRows, err := bi.Engine.DB().QueryRows(ctx, "ods_orders", "_src_node,order_id", "", 20)
	if err != nil {
		t.Fatalf("query bi-warehouse.ods_orders: %v", err)
	}
	if len(odsRows) != 2 {
		t.Fatalf("expected exactly 2 Fan-In rows in bi-warehouse.ods_orders (shop-alpha + shop-beta, DRAFT filtered), got %d: %+v", len(odsRows), odsRows)
	}
	bySrc := map[string]map[string]any{}
	for _, r := range odsRows {
		if src, ok := r["_src_node"].(string); ok {
			bySrc[src] = r
		}
	}
	if bySrc["shop-alpha"] == nil || bySrc["shop-beta"] == nil {
		t.Fatalf("missing Fan-In source tags in ods_orders: %+v", bySrc)
	}
	if bySrc["shop-alpha"]["phone"] != "138****5678" {
		t.Fatalf("expected masked phone 138****5678 for shop-alpha, got %v", bySrc["shop-alpha"]["phone"])
	}
	if bySrc["shop-beta"]["phone"] != "139****4321" {
		t.Fatalf("expected masked phone 139****4321 for shop-beta (reverse target_to_source pull!), got %v", bySrc["shop-beta"]["phone"])
	}

	// 5. Cron edge (0 2 * * *) bi-warehouse -> archive-cold: on-demand TriggerEdgeSync delivers both rows
	arc, _ := mgr.GetAgent("archive-cold")
	if err := mgr.TriggerEdgeSync(ctx, "edge-bi-archive"); err != nil {
		t.Fatalf("TriggerEdgeSync(edge-bi-archive): %v", err)
	}
	arcRows, err := arc.Engine.DB().QueryRows(ctx, "ods_orders", "_src_node,order_id", "", 20)
	if err != nil {
		t.Fatalf("query archive-cold.ods_orders: %v", err)
	}
	if len(arcRows) != 2 {
		t.Fatalf("expected 2 rows on archive-cold after manual trigger of Cron edge, got %d", len(arcRows))
	}

	// 6. Edge-Scoped Merkle v2 Reconcile & Repair on masked/renamed/Fan-In edge-alpha-bi
	reps, err := mgr.CompareEdge(ctx, "edge-alpha-bi", "biz_orders")
	if err != nil {
		t.Fatalf("CompareEdge(edge-alpha-bi): %v", err)
	}
	if len(reps) != 1 || !reps[0].Consistent {
		t.Fatalf("expected clean masked Fan-In edge to report Consistent=true, got %+v", reps)
	}

	// Inject artificial drift on bi-warehouse's shop-alpha row and verify CompareEdge detects & RepairEdge heals it
	drifted := map[string]any{
		"_src_node": "shop-alpha", "order_id": "ORD-001", "customer_name": "王五(华东)",
		"phone": "138****5678", "email": "w***@east.cn", "status": "PAID", "amount": 9999.0, "notes": "篡改漂移",
	}
	if err := bi.Engine.DB().DirectUpsertRow(ctx, "ods_orders", "_src_node,order_id", drifted); err != nil {
		t.Fatalf("inject drift: %v", err)
	}
	reps2, err := mgr.CompareEdge(ctx, "edge-alpha-bi", "biz_orders")
	if err != nil {
		t.Fatalf("CompareEdge after drift: %v", err)
	}
	if reps2[0].Consistent || len(reps2[0].MismatchedRows) != 1 {
		t.Fatalf("expected 1 mismatched row after drift injection, got consistent=%v mismatch=%d", reps2[0].Consistent, len(reps2[0].MismatchedRows))
	}
	afterRep, bd, err := mgr.RepairEdge(ctx, "edge-alpha-bi", "biz_orders", model.RepairModeSourceWins)
	if err != nil {
		t.Fatalf("RepairEdge: %v", err)
	}
	if !afterRep.Consistent || bd.AppliedCount != 1 {
		t.Fatalf("expected RepairEdge to heal drift cleanly, consistent=%v applied=%d", afterRep.Consistent, bd.AppliedCount)
	}
	// Verify shop-beta's row in bi-warehouse was NOT touched by repairing edge-alpha-bi!
	odsAfter, _ := bi.Engine.DB().QueryRows(ctx, "ods_orders", "_src_node,order_id", "", 20)
	if len(odsAfter) != 2 {
		t.Fatalf("Fan-In isolation broken during RepairEdge: expected 2 rows, got %d", len(odsAfter))
	}

	// 7. Dynamic Node Addition + Manual Edge Drag + Static Validation Guard + Publish + Live Replication!
	state := mgr.GetGraphState(ctx)
	draft := state.Live
	draft.Graph.Nodes["analytics-rt"] = &topology.GraphNode{
		ID: "analytics-rt", Name: "实时大屏分析库", Role: "analytics", Priority: 40,
		NetworkZone: "bi-rt", GroupID: "sg-active-active", Online: true,
		Position: topology.NodePosition{X: 720, Y: 240},
		DB:       topology.DBConfig{Driver: "sqlite", CaptureMode: topology.CaptureTriggerOutbox},
	}
	// First try an INVALID lossy bidirectional edge -> must be blocked!
	draft.Graph.Edges["edge-bj-rt"] = &topology.SyncEdge{
		ID: "edge-bj-rt", Name: "北京 ⇄ 实时大屏(错误配置)",
		SourceNodeID: "dc-beijing", TargetNodeID: "analytics-rt",
		Bidirectional: true, Enabled: true,
		DialDirection: topology.DialSourceToTarget,
		TransportMode: topology.TransportDirectPushPull,
		SyncMode:      topology.EdgeSyncIntervalPoll, IntervalMS: 1000,
		RelayPolicy: topology.RelayAll, TemplateID: "tpl-readonly-dist",
	}
	draft.EdgeBindings["edge-bj-rt"] = &rules.EdgeRuleBinding{EdgeID: "edge-bj-rt", TemplateID: "tpl-readonly-dist"}

	vrep := mgr.ValidateGraphDraft(ctx, draft)
	if vrep.Valid {
		t.Fatalf("expected lossy bidirectional edge to FAIL static validation")
	}

	// Fix edge to unidirectional -> must pass validation, preview, publish, and spawn live 10th node!
	draft.Graph.Edges["edge-bj-rt"].Bidirectional = false
	draft.Graph.Edges["edge-bj-rt"].Name = "北京 → 实时大屏(脱敏)"
	draft.Graph.Edges["edge-bj-rt"].InitMode = topology.EdgeInitFromNow

	if _, err := mgr.SaveGraphDraft(ctx, draft); err != nil {
		t.Fatalf("SaveGraphDraft: %v", err)
	}
	prev, err := mgr.PreviewGraphPublish(ctx, nil)
	if err != nil {
		t.Fatalf("PreviewGraphPublish: %v", err)
	}
	if !prev.Validation.Valid || len(prev.Diff.AddedNodes) != 1 || len(prev.Diff.AddedEdges) != 1 {
		t.Fatalf("unexpected publish preview: %+v", prev)
	}
	pub, err := mgr.PublishGraphDraft(ctx, state.ConfigVersion)
	if err != nil {
		t.Fatalf("PublishGraphDraft: %v", err)
	}
	if pub.AppliedNodes != 10 {
		t.Fatalf("expected 10 applied nodes after dynamic add, got %d (total=%d, failed=%d)", pub.AppliedNodes, pub.TotalNodes, pub.FailedNodes)
	}

	// Write a fresh order on dc-beijing and verify Fan-Out: unmasked on dc-shenzhen, masked on analytics-rt!
	if err := bj.Engine.DB().DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{
		"order_id": "AA-LIVE-999", "customer_name": "动态连线验证", "phone": "13699998888",
		"email": "live@demo.cn", "status": "PAID", "amount": 1234.5, "secret_cost": 500.0, "notes": "实时流转",
	}); err != nil {
		t.Fatalf("insert AA-LIVE-999: %v", err)
	}
	mgr.TriggerFullSync(ctx, 3)

	rt, ok := mgr.GetAgent("analytics-rt")
	if !ok || rt == nil {
		t.Fatalf("expected dynamically spawned agent analytics-rt")
	}
	rtRow, err := rt.Engine.DB().GetRowByPK(ctx, "biz_orders", "order_id", "AA-LIVE-999")
	if err != nil || rtRow == nil {
		t.Fatalf("expected AA-LIVE-999 on dynamically connected analytics-rt, err=%v", err)
	}
	if rtRow["phone"] != "136****8888" {
		t.Fatalf("expected masked phone 136****8888 on analytics-rt, got %v", rtRow["phone"])
	}
	szRow, err := sz.Engine.DB().GetRowByPK(ctx, "biz_orders", "order_id", "AA-LIVE-999")
	if err != nil || szRow == nil || szRow["phone"] != "13699998888" {
		t.Fatalf("expected unmasked phone 13699998888 on dc-shenzhen, got %+v err=%v", szRow, err)
	}

	// 8. Verify SaveGraphLayout persists node coordinates without bumping ClusterConfig.Version
	verBeforeLayout := mgr.GetGraphState(ctx).ConfigVersion
	if err := mgr.SaveGraphLayout(ctx, map[string]topology.NodePosition{
		"dc-beijing": {X: 777, Y: 333},
	}, nil); err != nil {
		t.Fatalf("SaveGraphLayout: %v", err)
	}
	stAfterLayout := mgr.GetGraphState(ctx)
	if stAfterLayout.ConfigVersion != verBeforeLayout {
		t.Fatalf("SaveGraphLayout should not bump config version: got v%d, want v%d", stAfterLayout.ConfigVersion, verBeforeLayout)
	}
	bjNode := stAfterLayout.Live.Graph.Nodes["dc-beijing"]
	if bjNode == nil || bjNode.Position.X != 777 || bjNode.Position.Y != 333 {
		t.Fatalf("expected dc-beijing persisted position (777,333), got %+v", bjNode)
	}
}

func TestConvertTreeToGraphE2E(t *testing.T) {
	dir := t.TempDir()
	mgr, err := NewDemoClusterManager(dir, "tree-convert-secret", 300*time.Millisecond)
	if err != nil {
		t.Fatalf("NewDemoClusterManager: %v", err)
	}
	defer mgr.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	stBefore := mgr.GetGraphState(ctx)
	if stBefore.Mode != "tree" || !stBefore.CanConvertFromTree {
		t.Fatalf("expected initial tree mode, got mode=%q canConvert=%v", stBefore.Mode, stBefore.CanConvertFromTree)
	}

	stAfter, pub, err := mgr.ConvertTreeToGraph(ctx, true)
	if err != nil {
		t.Fatalf("ConvertTreeToGraph: %v", err)
	}
	if stAfter.Mode != "graph" || pub == nil || pub.AppliedNodes != 6 {
		t.Fatalf("expected clean upgrade to graph mode across 6 nodes, state=%+v pub=%+v", stAfter.Mode, pub)
	}

	// Verify live sync still works after lossless Tree -> Graph upgrade!
	hq, _ := mgr.GetAgent("group-hq")
	se1, _ := mgr.GetAgent("station-e1")
	if err := hq.Engine.DB().DirectUpsertRow(ctx, "sys_dict", "dict_key", map[string]any{
		"dict_key": "AFTER_UPGRADE_KEY", "dict_group": "UPGRADE", "dict_value": "GraphSync Active", "remark": "upgraded",
	}); err != nil {
		t.Fatalf("insert AFTER_UPGRADE_KEY: %v", err)
	}
	mgr.TriggerFullSync(ctx, 3)

	got, err := se1.Engine.DB().GetRowByPK(ctx, "sys_dict", "dict_key", "AFTER_UPGRADE_KEY")
	if err != nil || got == nil || got["dict_value"] != "GraphSync Active" {
		t.Fatalf("expected AFTER_UPGRADE_KEY to propagate to station-e1 after Tree->Graph upgrade, got=%+v err=%v", got, err)
	}
}
