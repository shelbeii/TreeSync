package console

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/treesync/treesync/internal/cluster"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

func TestWorkbenchPreservesExactKeysAndCells(t *testing.T) {
	rows := &transport.RemoteTableRowsResponse{
		PKCol: "id", Rows: []map[string]any{
			{"id": int64(9007199254740992), "count": int64(12)},
			{"id": int64(9007199254740993), "count": uint64(18446744073709551615)},
		},
	}
	prepareWorkbenchRows(rows)
	if rows.RowKeys[0] != "9007199254740992" || rows.RowKeys[1] != "9007199254740993" ||
		rows.Rows[0]["count"] != int64(12) || rows.Rows[1]["count"] != "18446744073709551615" {
		t.Fatalf("workbench response lost precision: %+v", rows)
	}
	composite := &transport.RemoteTableRowsResponse{
		PKCol: "dept,ticket", Rows: []map[string]any{
			{"dept": "a|b", "ticket": "c"},
			{"dept": "a", "ticket": "b|c"},
		},
	}
	prepareWorkbenchRows(composite)
	if composite.RowKeys[0] != storage.EncodePKValues([]string{"a|b", "c"}) ||
		composite.RowKeys[1] != storage.EncodePKValues([]string{"a", "b|c"}) || composite.RowKeys[0] == composite.RowKeys[1] {
		t.Fatalf("workbench did not use canonical composite keys: %v", composite.RowKeys)
	}
}

// REG-13: Control Plane HTTP API (API-Only), DSN Redaction, Prometheus Metrics & Data-Plane HMAC Auth Verification
func TestREG13_ControlPlaneAPIAndHMACSecurity(t *testing.T) {
	mgr, err := cluster.NewDemoClusterManager(t.TempDir(), "api-secret", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	srv := NewServer(mgr)
	handler := srv.Handler()

	// 0. Root `/` returns pure JSON API metadata (no embedded/hosted frontend HTML)
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"mode":"api-only"`) {
		t.Fatalf("expected API-only JSON root, got HTTP %d body=%s", rec.Code, rec.Body.String())
	}

	// 1. /healthz & /readyz
	req = httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("healthz HTTP %d", rec.Code)
	}
	req = httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"ready":true`) {
		t.Fatalf("readyz HTTP %d body=%s", rec.Code, rec.Body.String())
	}

	// 2. /metrics (Prometheus text format including full 5-table bounded GC & outbox backlog observability)
	req = httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	metricsBody := rec.Body.String()
	for _, want := range []string{
		"treesync_nodes_online 6",
		`treesync_gc_pruned_total{table="outbox"}`,
		`treesync_gc_pruned_total{table="applied"}`,
		`treesync_gc_pruned_total{table="conflicts"}`,
		`treesync_gc_pruned_total{table="dlq"}`,
		`treesync_gc_pruned_total{table="row_meta_tombstones"}`,
		"treesync_outbox_backlog_rows ",
		`treesync_schema_extra_cols_dropped_total{node="group-hq"}`,
		`treesync_raw_capture_paused_no_rules{node="group-hq"}`,
		`treesync_raw_capture_unmatched_discarded_total{node="group-hq"}`,
	} {
		if rec.Code != http.StatusOK || !strings.Contains(metricsBody, want) {
			t.Fatalf("metrics missing %q: code=%d body=%s", want, rec.Code, metricsBody)
		}
	}

	// 3. Overview API & Topology DSN Redaction Check
	req = httptest.NewRequest(http.MethodGet, "/api/v1/cluster/overview", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	var ov cluster.ClusterOverview
	if err := json.Unmarshal(rec.Body.Bytes(), &ov); err != nil {
		t.Fatal(err)
	}
	if ov.TotalNodes != 6 || ov.OnlineNodes != 6 {
		t.Fatalf("expected 6/6 online nodes, got %d/%d", ov.OnlineNodes, ov.TotalNodes)
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/topology/nodes", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("list nodes HTTP %d", rec.Code)
	}
	if strings.Contains(rec.Body.String(), `"dsn"`) {
		t.Fatalf("SECURITY FAILURE: /api/v1/topology/nodes leaked DB DSN: %s", rec.Body.String())
	}

	// 3b. Manual config sync endpoint
	req = httptest.NewRequest(http.MethodPost, "/api/v1/topology/config/sync", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"status":"synced"`) {
		t.Fatalf("config sync HTTP %d: %s", rec.Code, rec.Body.String())
	}

	// 4. Workbench Upsert via Control Plane -> replicates to Group HQ
	payload, _ := json.Marshal(map[string]any{
		"order_id": "WO-API-01", "station_id": "station-w1", "title": "Created via REST API",
		"status": "OPEN", "amount": 3333, "notes": "api-test", "local_cache_tag": "ignored", "updated_by": "station-w1",
	})
	req = httptest.NewRequest(http.MethodPost, "/api/v1/workbench/station-w1/tables/biz_work_orders/rows", bytes.NewReader(payload))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("workbench upsert HTTP %d: %s", rec.Code, rec.Body.String())
	}

	// Query Group HQ via Workbench API -> must contain WO-API-01
	req = httptest.NewRequest(http.MethodGet, "/api/v1/workbench/group-hq/tables/biz_work_orders/rows", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if !strings.Contains(rec.Body.String(), "WO-API-01") {
		t.Fatalf("expected WO-API-01 on group-hq via API, body=%s", rec.Body.String())
	}

	// 5. Data-Plane HMAC-SHA256 Auth Check: unsigned request to a node's /api/v1/sync/pull MUST return 401!
	grpAgent := mgr.RootAgent()
	resp, err := http.Get(grpAgent.Endpoint() + "/api/v1/sync/pull?for_node=branch-east&after_seq=0")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("SECURITY FAILURE: unsigned Data-Plane request returned HTTP %d, want 401", resp.StatusCode)
	}
}

// REG-14: Verify higher-version persisted cluster config in DB is restored on restart while preserving local DB DSN.
func TestREG14_PersistedConfigRestoreAndDSNPreservation(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "persist.db")
	db, err := storage.OpenAdapter("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	baseTopo, err := topology.NewTopology(1, []*topology.Node{
		{
			ID: "group-hq", Name: "Group", Role: "group", Endpoint: "http://127.0.0.1:27310", Online: true,
			DB: topology.DBConfig{Driver: "sqlite", DSN: dbPath, CaptureMode: topology.CaptureTriggerOutbox},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	yamlCfg := &model.ClusterConfig{Version: 1, Topology: baseTopo}

	eng, err := engine.NewNodeEngine(ctx, "group-hq", db, topology.CaptureTriggerOutbox, yamlCfg)
	if err != nil {
		t.Fatal(err)
	}

	// Simulate UI adding a remote branch node (version bumps to 2 and persists to DB without DSN)
	v2Topo, err := topology.NewTopology(2, []*topology.Node{
		{
			ID: "group-hq", Name: "Group", Role: "group", Endpoint: "http://127.0.0.1:27310", Online: true,
			DB: topology.DBConfig{Driver: "sqlite", DSN: dbPath, CaptureMode: topology.CaptureTriggerOutbox},
		},
		{
			ID: "branch-north", Name: "华北分公司", Role: "branch", ParentID: "group-hq",
			Endpoint: "http://10.10.2.21:27310", TransportMode: topology.TransportReverseWSTunnel, Online: true,
			DB: topology.DBConfig{Driver: "mysql", CaptureMode: topology.CaptureTriggerOutbox},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.HotReloadConfig(ctx, &model.ClusterConfig{Version: 2, Topology: v2Topo}); err != nil {
		t.Fatal(err)
	}

	// Verify DB stored payload does NOT contain plaintext DSN
	ver, raw, found, err := db.LoadConfig(ctx, "cluster_config")
	if err != nil || !found || ver != 2 {
		t.Fatalf("expected persisted config v2, got ver=%d found=%v err=%v", ver, found, err)
	}
	if strings.Contains(string(raw), dbPath) {
		t.Fatalf("SECURITY FAILURE: persisted DB config leaked local DSN: %s", string(raw))
	}

	// Simulate service restart: ResolveStartupConfig with v1 YAML must restore v2 and re-attach local DSN!
	restoredCfg, restored := engine.ResolveStartupConfig(ctx, "group-hq", db, yamlCfg)
	if !restored || restoredCfg.Version != 2 {
		t.Fatalf("expected restored v2 config, got restored=%v ver=%d", restored, restoredCfg.Version)
	}
	if _, ok := restoredCfg.Topology.Get("branch-north"); !ok {
		t.Fatalf("expected dynamically added node branch-north to survive restart")
	}
	me, ok := restoredCfg.Topology.Get("group-hq")
	if !ok || me.DB.DSN != dbPath {
		t.Fatalf("expected local DSN %q to be preserved after restore, got %+v", dbPath, me)
	}
}

// REG-15: Verify Control Plane whole-DB endpoints (/api/v1/schema/discover, /api/v1/reconcile/compare-db,
// /api/v1/reconcile/repair-db, /api/v1/sync/bootstrap-db).
func TestREG15_WholeDBControlPlaneAPIs(t *testing.T) {
	mgr, err := cluster.NewDemoClusterManager(t.TempDir(), "wholedb-api-sec", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	handler := NewServer(mgr).Handler()

	// 1. POST /api/v1/schema/discover
	req := httptest.NewRequest(http.MethodPost, "/api/v1/schema/discover", bytes.NewReader([]byte(`{"node_id":"group-hq"}`)))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"active_synced_tables"`) {
		t.Fatalf("schema/discover HTTP %d: %s", rec.Code, rec.Body.String())
	}

	// 2. POST /api/v1/reconcile/compare-db
	req = httptest.NewRequest(http.MethodPost, "/api/v1/reconcile/compare-db", bytes.NewReader([]byte(`{"source_node_id":"group-hq","target_node_id":"station-e1"}`)))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"consistent":true`) {
		t.Fatalf("reconcile/compare-db HTTP %d: %s", rec.Code, rec.Body.String())
	}

	// 3. POST /api/v1/reconcile/repair-db
	req = httptest.NewRequest(http.MethodPost, "/api/v1/reconcile/repair-db", bytes.NewReader([]byte(`{"source_node_id":"group-hq","target_node_id":"station-e1"}`)))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"consistent":true`) {
		t.Fatalf("reconcile/repair-db HTTP %d: %s", rec.Code, rec.Body.String())
	}

	// 4. POST /api/v1/sync/bootstrap-db
	req = httptest.NewRequest(http.MethodPost, "/api/v1/sync/bootstrap-db", bytes.NewReader([]byte(`{"source_node_id":"group-hq","target_node_id":"station-e1","sync_ddl":true}`)))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"tables_synced"`) {
		t.Fatalf("sync/bootstrap-db HTTP %d: %s", rec.Code, rec.Body.String())
	}

	// 5. GET /api/v1/cluster/runtime & POST /api/v1/gc/run
	req = httptest.NewRequest(http.MethodGet, "/api/v1/cluster/runtime", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"is_leader":true`) || !strings.Contains(rec.Body.String(), `"gc_stats"`) {
		t.Fatalf("cluster/runtime HTTP %d: %s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodPost, "/api/v1/gc/run", bytes.NewReader([]byte(`{}`)))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"report"`) {
		t.Fatalf("gc/run HTTP %d: %s", rec.Code, rec.Body.String())
	}

	// 6. GET /api/v1/tables returns auto-detected primary_keys & matched_rule_id
	req = httptest.NewRequest(http.MethodGet, "/api/v1/tables", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"primary_keys"`) || !strings.Contains(rec.Body.String(), `"matched_rule_id"`) {
		t.Fatalf("tables HTTP %d: %s", rec.Code, rec.Body.String())
	}

	// 7. POST /api/v1/dlq/retry-all
	req = httptest.NewRequest(http.MethodPost, "/api/v1/dlq/retry-all", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"total_pending"`) {
		t.Fatalf("dlq/retry-all HTTP %d: %s", rec.Code, rec.Body.String())
	}
}

// REG-16: Verify bidirectional reconcile (Station -> Group reverse direction without touching sibling rows)
// AND non-destructive bidirectional merge repair (MERGE_KEEP_SOURCE / MERGE_KEEP_TARGET never delete either side).
func TestREG16_BidirectionalReconcileAndSafeMerge(t *testing.T) {
	ctx := context.Background()
	mgr, err := cluster.NewDemoClusterManager(t.TempDir(), "bidir-rec-sec", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	handler := NewServer(mgr).Handler()
	grpAgent, _ := mgr.GetAgent("group-hq")
	stAgent, _ := mgr.GetAgent("station-e1")

	// Helper to insert a row silently (loop-suppressed) simulating missing CDC / backup divergence
	insertSilent := func(agentDB storage.DBAdapter, pk, notes string) {
		t.Helper()
		row := map[string]any{
			"order_id": pk, "station_id": "station-e1", "title": "Silent Diverged Row",
			"status": "OPEN", "amount": 500.0, "notes": notes, "local_cache_tag": "x", "updated_by": "test",
		}
		evt := model.SyncEvent{
			EventID: "silent-" + pk, TableName: "biz_work_orders", Op: model.OpInsert,
			PKColumn: "order_id", PKValue: pk, OriginNodeID: "silent", HLC: grpAgent.Engine.Clock().Now(),
		}
		if _, err := agentDB.ApplyRemoteEventTx(ctx, evt, "APPLY_REMOTE", row, nil); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Insert WO-ST-ONLY silently on station-e1 ONLY (Group HQ is missing it!)
	insertSilent(stAgent.Engine.DB(), "WO-ST-ONLY-1", "only-on-station")

	// 2. Compare in REVERSE direction (source=station-e1, target=group-hq)
	// Must detect WO-ST-ONLY-1 as missing_on_target and MUST NOT flag station-e2/station-w1 rows on group-hq as extra!
	req := httptest.NewRequest(http.MethodPost, "/api/v1/reconcile/compare",
		bytes.NewReader([]byte(`{"source_node_id":"station-e1","target_node_id":"group-hq","table_name":"biz_work_orders"}`)))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("reverse compare HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var revReport model.AuditReport
	if err := json.Unmarshal(rec.Body.Bytes(), &revReport); err != nil {
		t.Fatal(err)
	}
	if revReport.Consistent || len(revReport.MissingOnTarget) != 1 || revReport.MissingOnTarget[0].PKValue != "WO-ST-ONLY-1" {
		t.Fatalf("expected 1 missing_on_target=WO-ST-ONLY-1, got %+v", revReport)
	}
	if len(revReport.ExtraOnTarget) != 0 {
		t.Fatalf("SECURITY/SCOPE FAILURE: reverse compare wrongly flagged sibling rows on group-hq as extra: %+v", revReport.ExtraOnTarget)
	}

	// 3. Also insert WO-GRP-ONLY-1 silently on group-hq ONLY (station-e1 is missing it!)
	// Now Group has WO-GRP-ONLY-1 (missing on Station) AND Station has WO-ST-ONLY-1 (missing on Group).
	insertSilent(grpAgent.Engine.DB(), "WO-GRP-ONLY-1", "only-on-group")

	// 4. Execute non-destructive MERGE_KEEP_TARGET from group-hq -> station-e1:
	// MUST backfill BOTH sides and delete ZERO rows!
	req = httptest.NewRequest(http.MethodPost, "/api/v1/reconcile/repair",
		bytes.NewReader([]byte(`{"source_node_id":"group-hq","target_node_id":"station-e1","table_name":"biz_work_orders","repair_mode":"MERGE_KEEP_TARGET"}`)))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("merge repair HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var mergeResp struct {
		RepairedCount int               `json:"repaired_count"`
		ToTargetCount int               `json:"to_target_count"`
		ToSourceCount int               `json:"to_source_count"`
		DeletedCount  int               `json:"deleted_count"`
		Report        model.AuditReport `json:"report"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &mergeResp); err != nil {
		t.Fatal(err)
	}
	if mergeResp.DeletedCount != 0 || mergeResp.ToTargetCount != 1 || mergeResp.ToSourceCount != 1 || !mergeResp.Report.Consistent {
		t.Fatalf("expected non-destructive bidirectional merge (toTarget=1, toSource=1, deleted=0, consistent=true), got %+v", mergeResp)
	}

	// Verify BOTH rows exist on BOTH group-hq and station-e1, and station-e2 rows remain intact on group-hq!
	if r, _ := grpAgent.Engine.DB().GetRowByPK(ctx, "biz_work_orders", "order_id", "WO-ST-ONLY-1"); r == nil {
		t.Fatalf("expected WO-ST-ONLY-1 backfilled up to group-hq")
	}
	if r, _ := stAgent.Engine.DB().GetRowByPK(ctx, "biz_work_orders", "order_id", "WO-GRP-ONLY-1"); r == nil {
		t.Fatalf("expected WO-GRP-ONLY-1 pushed down to station-e1")
	}
	if r, _ := grpAgent.Engine.DB().GetRowByPK(ctx, "biz_work_orders", "order_id", "WO-E2-2001"); r == nil {
		t.Fatalf("sibling row WO-E2-2001 on group-hq must remain untouched")
	}

	// 5. Whole-DB compare & repair in reverse direction (station-e1 -> group-hq)
	insertSilent(stAgent.Engine.DB(), "WO-ST-WHOLE-2", "station-whole-db")
	req = httptest.NewRequest(http.MethodPost, "/api/v1/reconcile/repair-db",
		bytes.NewReader([]byte(`{"source_node_id":"station-e1","target_node_id":"group-hq","repair_mode":"MERGE_KEEP_SOURCE"}`)))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("whole-db reverse merge HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var wRep model.WholeDBReconcileReport
	if err := json.Unmarshal(rec.Body.Bytes(), &wRep); err != nil {
		t.Fatal(err)
	}
	if !wRep.Consistent || wRep.TotalToTargetRows != 1 || wRep.TotalDeletedRows != 0 {
		t.Fatalf("expected consistent reverse whole-db merge (toTarget=1, deleted=0), got %+v", wRep)
	}
}

// REG-17: Verify 3-state node status (online / paused / unreachable) consistency across
// /api/v1/topology/nodes, /api/v1/cluster/overview, /toggle, /probe, and /sync/trigger.
func TestREG17_NodeThreeStateStatusToggleAndProbe(t *testing.T) {
	mgr, err := cluster.NewDemoClusterManager(t.TempDir(), "three-state-sec", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	handler := NewServer(mgr).Handler()

	// Pick an unused local TCP port so dialing fails deterministically with connection refused.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadEndpoint := "http://" + ln.Addr().String()
	_ = ln.Close()

	// 1. Mount an unreachable remote branch node -> response MUST honestly report unreachable (not online!).
	addBody, _ := json.Marshal(map[string]any{
		"id":             "branch-dead",
		"name":           "不可达分公司",
		"role":           "branch",
		"parent_id":      "group-hq",
		"endpoint":       deadEndpoint,
		"transport_mode": "reverse_ws_tunnel",
		"db":             map[string]any{"driver": "mysql", "capture_mode": "trigger_outbox"},
	})
	req := httptest.NewRequest(http.MethodPost, "/api/v1/topology/nodes", bytes.NewReader(addBody))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("add node HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var added cluster.TopologyNodeView
	if err := json.Unmarshal(rec.Body.Bytes(), &added); err != nil {
		t.Fatal(err)
	}
	if added.Online || !added.ConfiguredOnline || added.Reachable || added.Status != model.NodeStatusUnreachable || added.ProbeError == "" {
		t.Fatalf("expected newly added dead node to report unreachable, got %+v", added)
	}

	// 2. Both /api/v1/topology/nodes and /api/v1/cluster/overview MUST agree on unreachable status.
	req = httptest.NewRequest(http.MethodGet, "/api/v1/topology/nodes", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	var listResp struct {
		Nodes []cluster.TopologyNodeView `json:"nodes"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listResp); err != nil {
		t.Fatal(err)
	}
	var listed *cluster.TopologyNodeView
	for i := range listResp.Nodes {
		if listResp.Nodes[i].ID == "branch-dead" {
			listed = &listResp.Nodes[i]
			break
		}
	}
	if listed == nil || listed.Online || !listed.ConfiguredOnline || listed.Status != model.NodeStatusUnreachable || listed.ProbeError == "" {
		t.Fatalf("expected /topology/nodes to report unreachable for branch-dead, got %+v", listed)
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/cluster/overview", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	var ov cluster.ClusterOverview
	if err := json.Unmarshal(rec.Body.Bytes(), &ov); err != nil {
		t.Fatal(err)
	}
	var ovNode *model.NodeRuntimeStats
	for i := range ov.Nodes {
		if ov.Nodes[i].NodeID == "branch-dead" {
			ovNode = &ov.Nodes[i]
			break
		}
	}
	if ovNode == nil || ovNode.Online || !ovNode.ConfiguredOnline || ovNode.Status != model.NodeStatusUnreachable || ovNode.ProbeError == "" {
		t.Fatalf("expected /cluster/overview to report unreachable for branch-dead, got %+v", ovNode)
	}

	// 3. Manually pause branch-dead -> MUST transition cleanly to status="paused" with empty probe_error.
	req = httptest.NewRequest(http.MethodPost, "/api/v1/topology/nodes/branch-dead/toggle", bytes.NewReader([]byte(`{"online":false}`)))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("pause toggle HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var toggleRes cluster.NodeToggleResult
	if err := json.Unmarshal(rec.Body.Bytes(), &toggleRes); err != nil {
		t.Fatal(err)
	}
	if toggleRes.Online || toggleRes.ConfiguredOnline || toggleRes.Reachable || toggleRes.Status != model.NodeStatusPaused {
		t.Fatalf("expected paused toggle result, got %+v", toggleRes)
	}

	// 4. Resume branch-dead while still unreachable -> MUST truthfully report unreachable (never false online=true!).
	req = httptest.NewRequest(http.MethodPost, "/api/v1/topology/nodes/branch-dead/toggle", bytes.NewReader([]byte(`{"online":true}`)))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("resume toggle HTTP %d: %s", rec.Code, rec.Body.String())
	}
	toggleRes = cluster.NodeToggleResult{}
	if err := json.Unmarshal(rec.Body.Bytes(), &toggleRes); err != nil {
		t.Fatal(err)
	}
	if toggleRes.Online || !toggleRes.ConfiguredOnline || toggleRes.Reachable || toggleRes.Status != model.NodeStatusUnreachable || toggleRes.ProbeError == "" {
		t.Fatalf("expected resume on dead node to report unreachable with probe_error, got %+v", toggleRes)
	}

	// 5. Probe while unreachable -> reports unreachable; TriggerSync reports branch-dead in errors.
	req = httptest.NewRequest(http.MethodPost, "/api/v1/topology/nodes/branch-dead/probe", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	var probeRes cluster.NodeProbeResult
	if err := json.Unmarshal(rec.Body.Bytes(), &probeRes); err != nil {
		t.Fatal(err)
	}
	if probeRes.Online || probeRes.Reachable || probeRes.Status != model.NodeStatusUnreachable || probeRes.ProbeError == "" {
		t.Fatalf("expected probe on dead node to report unreachable, got %+v", probeRes)
	}

	req = httptest.NewRequest(http.MethodPost, "/api/v1/sync/trigger", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	var syncResp struct {
		Status string            `json:"status"`
		Errors map[string]string `json:"errors"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &syncResp); err != nil {
		t.Fatal(err)
	}
	if syncResp.Errors["branch-dead"] == "" {
		t.Fatalf("expected /sync/trigger errors to report unreachable branch-dead, got %+v", syncResp)
	}

	// 6. Bring up a live mock peer endpoint, point branch-dead to it, and call /probe -> online + config_synced!
	var configApplied atomic.Bool
	var captureUnavailable atomic.Bool
	peerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/sync/health":
			_ = json.NewEncoder(w).Encode(model.NodeRuntimeStats{
				NodeID: "branch-dead", Name: "不可达分公司", Role: "branch", Level: 1,
				ParentID: "group-hq", Online: true, ConfiguredOnline: true, Reachable: true, Status: model.NodeStatusOnline,
			})
		case "/api/v1/sync/config/apply":
			configApplied.Store(true)
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "applied"})
		case "/api/v1/sync/pull":
			_ = json.NewEncoder(w).Encode(model.PullResponse{FromNodeID: "branch-dead", Events: []model.SyncEvent{}})
		case "/api/v1/sync/push":
			_ = json.NewEncoder(w).Encode(model.PushResponse{Applied: 0})
		case "/api/v1/sync/trigger":
			if captureUnavailable.Load() {
				w.Header().Set("X-TreeSync-Error", transport.CaptureUnavailableCode)
				http.Error(w, "capture reconnecting", http.StatusServiceUnavailable)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]string{"status": "synced"})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok"})
		}
	}))
	defer peerSrv.Close()

	updBody, _ := json.Marshal(map[string]any{"endpoint": peerSrv.URL, "transport_mode": "parent_pull_push"})
	req = httptest.NewRequest(http.MethodPut, "/api/v1/topology/nodes/branch-dead", bytes.NewReader(updBody))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("update endpoint HTTP %d: %s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodPost, "/api/v1/topology/nodes/branch-dead/probe", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	probeRes = cluster.NodeProbeResult{}
	if err := json.Unmarshal(rec.Body.Bytes(), &probeRes); err != nil {
		t.Fatal(err)
	}
	if !probeRes.Online || !probeRes.Reachable || probeRes.Status != model.NodeStatusOnline || !probeRes.ConfigSynced || !configApplied.Load() {
		t.Fatalf("expected probe on recovered peer to succeed and push config, got %+v (configApplied=%v)", probeRes, configApplied.Load())
	}
	captureUnavailable.Store(true)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/sync/trigger", nil))
	if err := json.Unmarshal(rec.Body.Bytes(), &syncResp); err != nil {
		t.Fatal(err)
	}
	if rec.Code != http.StatusOK || syncResp.Status != "incomplete" || !strings.Contains(syncResp.Errors["branch-dead"], "capture reconnecting") {
		t.Fatalf("expected a reported capture failure from the reachable peer: HTTP %d %+v", rec.Code, syncResp)
	}
	_, currentNodes := mgr.ListNodesWithStatus(context.Background())
	for _, node := range currentNodes {
		if node.ID == "branch-dead" && (!node.Reachable || !node.Online || node.Status != model.NodeStatusOnline) {
			t.Fatalf("capture error incorrectly marked the node unreachable: %+v", node)
		}
	}
}

// REG-18: Verify Workbench keyset pagination, server-side search, exact PK lookup,
// large-cell preview truncation + full-row fetch, and remote proxy parameter forwarding.
func TestREG18_WorkbenchPaginationSearchTruncationAndRemoteProxy(t *testing.T) {
	mgr, err := cluster.NewDemoClusterManager(t.TempDir(), "wb-page-sec", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	ctx := context.Background()
	grp := mgr.RootAgent()
	longNotes := strings.Repeat("高并发大表同步验证内容", 120) // 1200 Chinese runes (> 512 preview cap)

	for i := 1; i <= 75; i++ {
		notes := fmt.Sprintf("page-note-%03d", i)
		if i == 75 {
			notes = "TAIL_MATCH_TOKEN:" + longNotes
		}
		if err := grp.Engine.DB().DirectUpsertRow(ctx, "biz_work_orders", "order_id", map[string]any{
			"order_id":        fmt.Sprintf("WO-PAGE-%03d", i),
			"station_id":      "station-e1",
			"title":           fmt.Sprintf("分页工单 #%03d", i),
			"status":          "OPEN",
			"amount":          float64(i * 10),
			"notes":           notes,
			"local_cache_tag": "",
			"updated_by":      "group-hq",
		}); err != nil {
			t.Fatal(err)
		}
	}

	handler := NewServer(mgr).Handler()

	// 1. Default page (limit=50): returns 50 rows, has_more=true, next_after_pk set.
	req := httptest.NewRequest(http.MethodGet, "/api/v1/workbench/group-hq/tables/biz_work_orders/rows", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("page 1 HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var p1 transport.RemoteTableRowsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &p1); err != nil {
		t.Fatal(err)
	}
	if p1.Limit != 50 || len(p1.Rows) != 50 || !p1.HasMore || p1.NextAfterPK == "" {
		t.Fatalf("expected 50 rows with has_more=true, got limit=%d len=%d has_more=%v next=%q", p1.Limit, len(p1.Rows), p1.HasMore, p1.NextAfterPK)
	}

	// 2. Page 2 using after_pk cursor: covers remaining rows including WO-PAGE-075 with truncated notes preview.
	req = httptest.NewRequest(http.MethodGet, "/api/v1/workbench/group-hq/tables/biz_work_orders/rows?limit=50&after_pk="+p1.NextAfterPK, nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("page 2 HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var p2 transport.RemoteTableRowsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &p2); err != nil {
		t.Fatal(err)
	}
	if p2.HasMore || len(p2.Rows) < 25 || !p2.TruncatedCols {
		t.Fatalf("expected final page >=25 rows with truncated_cols=true, got len=%d has_more=%v truncated=%v", len(p2.Rows), p2.HasMore, p2.TruncatedCols)
	}
	// Verify zero overlap between page 1 and page 2
	seenP1 := map[string]bool{}
	for _, r := range p1.Rows {
		seenP1[fmt.Sprint(r["order_id"])] = true
	}
	for _, r := range p2.Rows {
		id := fmt.Sprint(r["order_id"])
		if seenP1[id] {
			t.Fatalf("duplicate row %s across keyset pages", id)
		}
		if id == "WO-PAGE-075" {
			preview := fmt.Sprint(r["notes"])
			if utf8.RuneCountInString(preview) > 515 || !strings.HasSuffix(preview, "…") {
				t.Fatalf("expected truncated preview for WO-PAGE-075 notes, got runeLen=%d", utf8.RuneCountInString(preview))
			}
		}
	}

	// 3. Server-side keyword search locates WO-PAGE-075 directly (even though it sits beyond page 1).
	req = httptest.NewRequest(http.MethodGet, "/api/v1/workbench/group-hq/tables/biz_work_orders/rows?q=TAIL_MATCH_TOKEN", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	var sRes transport.RemoteTableRowsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &sRes); err != nil {
		t.Fatal(err)
	}
	if len(sRes.Rows) != 1 || sRes.Rows[0]["order_id"] != "WO-PAGE-075" {
		t.Fatalf("expected server-side search to find WO-PAGE-075, got %+v", sRes.Rows)
	}

	// 4. Full-row fetch via exact PK endpoint returns complete untruncated 1200-rune content.
	req = httptest.NewRequest(http.MethodGet, "/api/v1/workbench/group-hq/tables/biz_work_orders/rows/WO-PAGE-075", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("get full row HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var fullResp struct {
		Row map[string]any `json:"row"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &fullResp); err != nil {
		t.Fatal(err)
	}
	if fullResp.Row["notes"] != "TAIL_MATCH_TOKEN:"+longNotes {
		t.Fatalf("expected full untruncated notes from single-row endpoint, got runeLen=%d", utf8.RuneCountInString(fmt.Sprint(fullResp.Row["notes"])))
	}

	// 5. Remote node proxy forwards limit, after_pk, q, and max_cell_len transparently.
	var capturedQuery string
	remoteSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/sync/table/rows":
			capturedQuery = r.URL.RawQuery
			_ = json.NewEncoder(w).Encode(transport.RemoteTableRowsResponse{
				NodeID:        "branch-remote-wb",
				Table:         "biz_work_orders",
				PKCol:         "order_id",
				Columns:       []string{"order_id", "title"},
				Rows:          []map[string]any{{"order_id": "WO-REM-01", "title": "远端分页记录"}},
				HasMore:       true,
				NextAfterPK:   "WO-REM-01",
				Limit:         20,
				TruncatedCols: true,
				TotalApprox:   120000,
			})
		case "/api/v1/sync/config/apply":
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "applied"})
		default:
			_ = json.NewEncoder(w).Encode(model.NodeRuntimeStats{NodeID: "branch-remote-wb", Online: true, ConfiguredOnline: true, Reachable: true, Status: model.NodeStatusOnline})
		}
	}))
	defer remoteSrv.Close()

	addBody, _ := json.Marshal(map[string]any{
		"id":             "branch-remote-wb",
		"name":           "远端分页分公司",
		"role":           "branch",
		"parent_id":      "group-hq",
		"endpoint":       remoteSrv.URL,
		"transport_mode": "parent_pull_push",
		"db":             map[string]any{"driver": "mysql", "capture_mode": "trigger_outbox"},
	})
	req = httptest.NewRequest(http.MethodPost, "/api/v1/topology/nodes", bytes.NewReader(addBody))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("add remote node HTTP %d: %s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/workbench/branch-remote-wb/tables/biz_work_orders/rows?limit=20&after_pk=WO-020&q=tunnel&max_cell_len=128", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("remote workbench query HTTP %d: %s", rec.Code, rec.Body.String())
	}
	for _, wantParam := range []string{"limit=20", "after_pk=WO-020", "q=tunnel", "max_cell_len=128"} {
		if !strings.Contains(capturedQuery, wantParam) {
			t.Fatalf("expected remote proxy query to forward %q, got %q", wantParam, capturedQuery)
		}
	}
	var remResp transport.RemoteTableRowsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &remResp); err != nil {
		t.Fatal(err)
	}
	if !remResp.HasMore || remResp.NextAfterPK != "WO-REM-01" || remResp.TotalApprox != 120000 || !remResp.TruncatedCols {
		t.Fatalf("expected remote pagination metadata preserved, got %+v", remResp)
	}
}

// REG-19: Verify pairwise Merkle reconciliation repair propagates cleanly to ALL other relevant
// nodes in the N-level tree across EVERY combination:
//  1. Station -> Branch (orchestrated from Group HQ) => propagates UP to Group HQ (both upsert & SOURCE_WINS delete)
//  2. Branch -> Station (orchestrated from Group HQ) => propagates UP to Group HQ (origin relay seed, zero DML on origin)
//  3. Group -> Branch => propagates DOWN to Station
//  4. Group -> Station => propagates through intermediate Branch
//  5. Branch -> Group => propagates DOWN to Station (origin relay seed)
//  6. BROADCAST table (sys_dict) Station -> Branch => propagates across ALL 6 nodes (incl. sibling branch & stations)
func TestREG19_ReconcileRepairFullTreePropagation(t *testing.T) {
	mgr, err := cluster.NewDemoClusterManager(t.TempDir(), "reconcile-tree-sec", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	ctx := context.Background()
	handler := NewServer(mgr).Handler()

	getAgent := func(id string) *cluster.Manager {
		_ = id
		return mgr
	}
	_ = getAgent

	grp, _ := mgr.GetAgent("group-hq")
	be, _ := mgr.GetAgent("branch-east")
	bw, _ := mgr.GetAgent("branch-west")
	se1, _ := mgr.GetAgent("station-e1")
	se2, _ := mgr.GetAgent("station-e2")
	sw1, _ := mgr.GetAgent("station-w1")

	silentUpsertWO := func(db storage.DBAdapter, orderID, title, localTag string) {
		t.Helper()
		if err := db.DirectUpsertRow(ctx, "biz_work_orders", "order_id", map[string]any{
			"order_id": orderID, "station_id": "station-e1", "title": title,
			"status": "OPEN", "amount": 500.0, "notes": title,
			"local_cache_tag": localTag, "updated_by": "test",
		}); err != nil {
			t.Fatal(err)
		}
		// Drain raw capture so silent drift does NOT auto-sync before reconcile
		raw, _ := db.FetchRawChanges(ctx, 0, 500)
		if len(raw) > 0 {
			_ = db.DeleteRawChangesUpTo(ctx, raw[len(raw)-1].RawID)
		}
	}

	callRepair := func(src, tgt, tbl string, mode model.ReconcileRepairMode) {
		t.Helper()
		payload, _ := json.Marshal(map[string]any{
			"source_node_id": src,
			"target_node_id": tgt,
			"table_name":     tbl,
			"repair_mode":    mode,
		})
		req := httptest.NewRequest(http.MethodPost, "/api/v1/reconcile/repair", bytes.NewReader(payload))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("repair %s->%s (%s/%s) HTTP %d: %s", src, tgt, tbl, mode, rec.Code, rec.Body.String())
		}
		// Run one extra multi-hop wave so 3+ hop broadcast paths settle deterministically in 30s-interval demo mode.
		mgr.TriggerFullSync(ctx, 2)
	}

	assertWO := func(nodeName string, db storage.DBAdapter, orderID, wantTitle string) {
		t.Helper()
		r, err := db.GetRowByPK(ctx, "biz_work_orders", "order_id", orderID)
		if err != nil {
			t.Fatalf("%s GetRowByPK(%s): %v", nodeName, orderID, err)
		}
		if wantTitle == "" {
			if r != nil {
				t.Fatalf("expected %s NOT to have %s, got %+v", nodeName, orderID, r)
			}
			return
		}
		if r == nil || fmt.Sprint(r["title"]) != wantTitle {
			t.Fatalf("expected %s %s title=%q, got %+v", nodeName, orderID, wantTitle, r)
		}
	}

	// 1. Station-E1 -> Branch-East (SOURCE_WINS, orchestrated from Group HQ):
	//    - WO-REG19-UP only on station-e1 -> MUST reach branch-east AND group-hq (NOT station-e2 / branch-west!)
	//    - WO-REG19-DEL extra on branch-east & group-hq (absent on station-e1) -> MUST delete on branch-east AND group-hq!
	silentUpsertWO(se1.Engine.DB(), "WO-REG19-UP", "FROM_STATION", "")
	silentUpsertWO(be.Engine.DB(), "WO-REG19-DEL", "STALE_EXTRA", "")
	silentUpsertWO(grp.Engine.DB(), "WO-REG19-DEL", "STALE_EXTRA", "")

	callRepair("station-e1", "branch-east", "biz_work_orders", model.RepairModeSourceWins)

	assertWO("branch-east", be.Engine.DB(), "WO-REG19-UP", "FROM_STATION")
	assertWO("group-hq", grp.Engine.DB(), "WO-REG19-UP", "FROM_STATION")
	assertWO("station-e2", se2.Engine.DB(), "WO-REG19-UP", "")
	assertWO("branch-west", bw.Engine.DB(), "WO-REG19-UP", "")
	assertWO("branch-east", be.Engine.DB(), "WO-REG19-DEL", "")
	assertWO("group-hq", grp.Engine.DB(), "WO-REG19-DEL", "")

	// 2. Branch-East -> Station-E1 (MERGE_KEEP_SOURCE):
	//    Group HQ ALSO has stale value; Branch-East's excluded column local_cache_tag MUST remain intact!
	silentUpsertWO(be.Engine.DB(), "WO-REG19-B2S", "BRANCH_TRUTH", "KEEP_BRANCH_LOCAL")
	silentUpsertWO(se1.Engine.DB(), "WO-REG19-B2S", "OLD_STATION", "")
	silentUpsertWO(grp.Engine.DB(), "WO-REG19-B2S", "OLD_GROUP", "")

	callRepair("branch-east", "station-e1", "biz_work_orders", model.RepairModeMergeKeepSource)

	assertWO("station-e1", se1.Engine.DB(), "WO-REG19-B2S", "BRANCH_TRUTH")
	assertWO("group-hq", grp.Engine.DB(), "WO-REG19-B2S", "BRANCH_TRUTH")
	if brRow, _ := be.Engine.DB().GetRowByPK(ctx, "biz_work_orders", "order_id", "WO-REG19-B2S"); brRow == nil || brRow["local_cache_tag"] != "KEEP_BRANCH_LOCAL" {
		t.Fatalf("expected origin branch-east excluded column preserved, got %+v", brRow)
	}

	// 3. Group-HQ -> Branch-East (SOURCE_WINS): Station-E1 ALSO has stale value -> MUST cascade DOWN!
	silentUpsertWO(grp.Engine.DB(), "WO-REG19-G2B", "GROUP_TRUTH", "")
	silentUpsertWO(be.Engine.DB(), "WO-REG19-G2B", "STALE_BRANCH", "")
	silentUpsertWO(se1.Engine.DB(), "WO-REG19-G2B", "STALE_STATION", "")

	callRepair("group-hq", "branch-east", "biz_work_orders", model.RepairModeSourceWins)

	assertWO("branch-east", be.Engine.DB(), "WO-REG19-G2B", "GROUP_TRUTH")
	assertWO("station-e1", se1.Engine.DB(), "WO-REG19-G2B", "GROUP_TRUTH")

	// 4. Group-HQ -> Station-E1 (SOURCE_WINS): Intermediate Branch-East ALSO stale -> MUST converge!
	silentUpsertWO(grp.Engine.DB(), "WO-REG19-G2S", "GROUP_TO_STATION", "")
	silentUpsertWO(be.Engine.DB(), "WO-REG19-G2S", "STALE_MID_BRANCH", "")
	silentUpsertWO(se1.Engine.DB(), "WO-REG19-G2S", "STALE_STATION", "")

	callRepair("group-hq", "station-e1", "biz_work_orders", model.RepairModeSourceWins)

	assertWO("station-e1", se1.Engine.DB(), "WO-REG19-G2S", "GROUP_TO_STATION")
	assertWO("branch-east", be.Engine.DB(), "WO-REG19-G2S", "GROUP_TO_STATION")

	// 5. Branch-East -> Group-HQ (MERGE_KEEP_SOURCE): Descendant Station-E1 ALSO stale -> MUST cascade DOWN!
	silentUpsertWO(be.Engine.DB(), "WO-REG19-B2G", "BRANCH_TO_GROUP", "")
	silentUpsertWO(grp.Engine.DB(), "WO-REG19-B2G", "STALE_GROUP", "")
	silentUpsertWO(se1.Engine.DB(), "WO-REG19-B2G", "STALE_STATION", "")

	callRepair("branch-east", "group-hq", "biz_work_orders", model.RepairModeMergeKeepSource)

	assertWO("group-hq", grp.Engine.DB(), "WO-REG19-B2G", "BRANCH_TO_GROUP")
	assertWO("station-e1", se1.Engine.DB(), "WO-REG19-B2G", "BRANCH_TO_GROUP")

	// 6. BROADCAST table (sys_dict): Station-E1 -> Branch-East MUST converge across ALL 6 nodes!
	if err := se1.Engine.DB().DirectUpsertRow(ctx, "sys_dict", "dict_key", map[string]any{
		"dict_key": "DICT-REG19-ALL", "dict_group": "GLOBAL", "dict_value": "ALL_SIX_CONVERGED", "remark": "reconcile",
	}); err != nil {
		t.Fatal(err)
	}
	if raw, _ := se1.Engine.DB().FetchRawChanges(ctx, 0, 100); len(raw) > 0 {
		_ = se1.Engine.DB().DeleteRawChangesUpTo(ctx, raw[len(raw)-1].RawID)
	}

	callRepair("station-e1", "branch-east", "sys_dict", model.RepairModeMergeKeepSource)

	for name, db := range map[string]storage.DBAdapter{
		"group-hq":    grp.Engine.DB(),
		"branch-east": be.Engine.DB(),
		"branch-west": bw.Engine.DB(),
		"station-e1":  se1.Engine.DB(),
		"station-e2":  se2.Engine.DB(),
		"station-w1":  sw1.Engine.DB(),
	} {
		r, err := db.GetRowByPK(ctx, "sys_dict", "dict_key", "DICT-REG19-ALL")
		if err != nil || r == nil || fmt.Sprint(r["dict_value"]) != "ALL_SIX_CONVERGED" {
			t.Fatalf("expected BROADCAST repair to converge on %s, got row=%+v err=%v", name, r, err)
		}
	}
}

// TestREG20_FailoverBypassStaleCursorAndEpochAutoHeal verifies that:
//  1. When an intermediate Branch is paused and Group HQ activates Direct Failover Bypass to Station,
//     a stale pull checkpoint (after_seq > station's local max_outbox_seq, e.g. after station sidecar DB rebuild)
//     automatically rewinds to 0 instead of silently returning empty events until Branch recovers.
//  2. Any poisoned peer_pull_ack watermark (> max_outbox_seq) on the station is also automatically healed.
//  3. A remote node_epoch change triggers pull checkpoint reset even when remote max_outbox_seq >= pullCursor.
//  4. Resuming the paused Branch afterward seamlessly catches Branch up with zero loops or data loss.
func TestREG20_FailoverBypassStaleCursorAndEpochAutoHeal(t *testing.T) {
	mgr, err := cluster.NewDemoClusterManager(t.TempDir(), "reg20-epoch-sec", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	ctx := context.Background()
	grp, _ := mgr.GetAgent("group-hq")
	be, _ := mgr.GetAgent("branch-east")
	se1, _ := mgr.GetAgent("station-e1")

	// Pause intermediate Branch-East -> Group HQ must bypass directly to Station-E1!
	if err := mgr.ToggleNodeOnline(ctx, "branch-east", false); err != nil {
		t.Fatalf("pause branch-east: %v", err)
	}

	// 1. Simulate stale pull cursor on Group HQ (999) + poisoned peer_pull_ack on Station-E1 (999)
	//    (exact state after downstream treesync_meta rebuild while Group HQ kept old checkpoints).
	if err := grp.Engine.DB().SetCheckpoint(ctx, "station-e1", "pull", 999); err != nil {
		t.Fatalf("seed stale group pull checkpoint: %v", err)
	}
	if err := se1.Engine.DB().SetCheckpoint(ctx, "group-hq", "peer_pull_ack", 999); err != nil {
		t.Fatalf("seed poisoned station peer_pull_ack: %v", err)
	}

	// Write a new order on Station-E1 while Branch-East is STOPPED.
	if err := se1.Engine.DB().DirectUpsertRow(ctx, "biz_work_orders", "order_id", map[string]any{
		"order_id": "WO-REG20-BYPASS", "station_id": "station-e1", "title": "BYPASS_WHILE_BRANCH_PAUSED",
		"status": "OPEN", "amount": 777.0, "notes": "failover test", "local_cache_tag": "", "updated_by": "station-e1",
	}); err != nil {
		t.Fatalf("write station-e1 order: %v", err)
	}

	// Trigger sync cycles while Branch-East remains PAUSED -> Group HQ must auto-rewind & receive row!
	mgr.TriggerFullSync(ctx, 2)

	grpRow, err := grp.Engine.DB().GetRowByPK(ctx, "biz_work_orders", "order_id", "WO-REG20-BYPASS")
	if err != nil || grpRow == nil || fmt.Sprint(grpRow["title"]) != "BYPASS_WHILE_BRANCH_PAUSED" {
		t.Fatalf("expected group-hq to receive WO-REG20-BYPASS via failover bypass despite stale cursor, got row=%+v err=%v", grpRow, err)
	}

	// Verify Branch-East is still paused and has NOT received the row yet.
	if brRow, _ := be.Engine.DB().GetRowByPK(ctx, "biz_work_orders", "order_id", "WO-REG20-BYPASS"); brRow != nil {
		t.Fatalf("expected paused branch-east not to have row yet, got %+v", brRow)
	}

	// Verify Group HQ pull checkpoint healed from 999 down to Station-E1's actual MaxOutboxSeq.
	stMaxSeq, _ := se1.Engine.DB().MaxOutboxSeq(ctx)
	healedPull, _ := grp.Engine.DB().GetCheckpoint(ctx, "station-e1", "pull")
	if stMaxSeq <= 0 || healedPull != stMaxSeq {
		t.Fatalf("expected group-hq pull checkpoint healed to %d, got %d", stMaxSeq, healedPull)
	}

	// Run one more sync so Group HQ sends after_seq=stMaxSeq and Station-E1 confirms clean peer_pull_ack <= stMaxSeq.
	mgr.TriggerFullSync(ctx, 1)
	healedAck, _ := se1.Engine.DB().GetCheckpoint(ctx, "group-hq", "peer_pull_ack")
	if healedAck <= 0 || healedAck > stMaxSeq {
		t.Fatalf("expected station-e1 peer_pull_ack healed to <= %d (not 999), got %d", stMaxSeq, healedAck)
	}

	// 2. Verify node_epoch mismatch detection resets pull cursor AND recovers missed rows
	//    EVEN when pullCursor == stMaxSeq (so Signal 2 afterSeq > maxSeq does NOT trigger)!
	if err := se1.Engine.DB().DirectUpsertRow(ctx, "biz_work_orders", "order_id", map[string]any{
		"order_id": "WO-REG20-EPOCH", "station_id": "station-e1", "title": "RECOVERED_BY_EPOCH_MISMATCH",
		"status": "OPEN", "amount": 888.0, "notes": "epoch test", "local_cache_tag": "", "updated_by": "station-e1",
	}); err != nil {
		t.Fatalf("write station-e1 epoch order: %v", err)
	}
	if _, err := se1.Engine.CaptureLocalChanges(ctx, 50); err != nil {
		t.Fatalf("capture station-e1 epoch order: %v", err)
	}
	stMaxSeq2, _ := se1.Engine.DB().MaxOutboxSeq(ctx)
	// Fast-forward group-hq's pull cursor to stMaxSeq2 without pulling, AND change saved peer_epoch!
	if err := grp.Engine.DB().SetCheckpoint(ctx, "station-e1", "pull", stMaxSeq2); err != nil {
		t.Fatalf("advance pull cursor: %v", err)
	}
	if err := grp.Engine.SetPeerEpoch(ctx, "station-e1", "old-rebuilt-epoch"); err != nil {
		t.Fatalf("seed mismatched peer_epoch: %v", err)
	}
	mgr.TriggerFullSync(ctx, 1)
	if epochRow, err := grp.Engine.DB().GetRowByPK(ctx, "biz_work_orders", "order_id", "WO-REG20-EPOCH"); err != nil || epochRow == nil || fmt.Sprint(epochRow["title"]) != "RECOVERED_BY_EPOCH_MISMATCH" {
		t.Fatalf("expected group-hq to recover WO-REG20-EPOCH via node_epoch mismatch reset, got row=%+v err=%v", epochRow, err)
	}
	gotEpoch, ok := grp.Engine.GetPeerEpoch(ctx, "station-e1")
	if !ok || gotEpoch != se1.Engine.NodeEpoch() {
		t.Fatalf("expected group-hq peer_epoch updated to %q, got %q (ok=%v)", se1.Engine.NodeEpoch(), gotEpoch, ok)
	}
	if cpAfterEpoch, _ := grp.Engine.DB().GetCheckpoint(ctx, "station-e1", "pull"); cpAfterEpoch != stMaxSeq2 {
		t.Fatalf("expected group-hq pull checkpoint re-converged to %d after epoch reset, got %d", stMaxSeq2, cpAfterEpoch)
	}

	// 3. Resume Branch-East -> Branch-East must seamlessly catch up WO-REG20-BYPASS!
	if err := mgr.ToggleNodeOnline(ctx, "branch-east", true); err != nil {
		t.Fatalf("resume branch-east: %v", err)
	}
	mgr.TriggerFullSync(ctx, 2)
	brRow, err := be.Engine.DB().GetRowByPK(ctx, "biz_work_orders", "order_id", "WO-REG20-BYPASS")
	if err != nil || brRow == nil || fmt.Sprint(brRow["title"]) != "BYPASS_WHILE_BRANCH_PAUSED" {
		t.Fatalf("expected resumed branch-east to catch up WO-REG20-BYPASS, got row=%+v err=%v", brRow, err)
	}

	// 4. Verify GC safety: empty outbox (maxSeq == 0) must NOT trigger false CursorReset.
	sw1, _ := mgr.GetAgent("station-w1")
	if swMax, _ := sw1.Engine.DB().MaxOutboxSeq(ctx); swMax == 0 {
		resp, err := sw1.Engine.PullForPeer(ctx, "group-hq", 50, 100)
		if err != nil {
			t.Fatalf("PullForPeer on empty outbox: %v", err)
		}
		if resp.CursorReset {
			t.Fatalf("expected CursorReset=false when local outbox is empty (GC-safe), got true")
		}
		if resp.NodeEpoch == "" {
			t.Fatalf("expected non-empty NodeEpoch in PullResponse")
		}
	}
}

// REG-21: Control Plane Security Hardening — Optional Bearer Token RBAC, Bastion Secret Redaction,
// Workbench Table Whitelist, Production Demo-Endpoint Gating, Invalid RepairMode 400 & Prometheus Family Grouping.
func TestREG21_ControlPlaneAuthRBACRedactionAndSecurityHardening(t *testing.T) {
	mgr, err := cluster.NewDemoClusterManager(t.TempDir(), "sec-hardening-secret", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	srv := NewServerWithOptions(mgr, ServerOptions{
		DefaultAdminUsername:           "admin",
		DefaultAdminPassword:           "AdminTok#2026",
		DefaultAdminMustChangePassword: boolPtr(false),
		EnableDemoEndpoints:            false,
	})
	handler := srv.Handler()

	adminTok, _ := testLogin(t, handler, "admin", "AdminTok#2026")
	roTok, _ := testCreateAndLoginUser(t, handler, adminTok, "ro_user", "ViewerInit#1", "ViewerTok#2026", "viewer")

	// 1. Public /healthz, /readyz, /api/v1/auth/status work without token
	for _, p := range []string{"/healthz", "/readyz", "/api/v1/auth/status"} {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, p, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("public endpoint %s expected 200, got %d", p, rec.Code)
		}
	}

	// 2. Protected endpoints reject missing/wrong token with 401
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/cluster/overview", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", rec.Code)
	}

	// 3. Viewer role allows GET but blocks POST with 403
	reqRO := httptest.NewRequest(http.MethodGet, "/api/v1/cluster/overview", nil)
	reqRO.Header.Set("Authorization", "Bearer "+roTok)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, reqRO)
	if rec.Code != http.StatusOK {
		t.Fatalf("viewer session GET expected 200, got %d", rec.Code)
	}
	reqROWrite := httptest.NewRequest(http.MethodPost, "/api/v1/sync/trigger", nil)
	reqROWrite.Header.Set("Authorization", "Bearer "+roTok)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, reqROWrite)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("viewer session POST expected 403, got %d", rec.Code)
	}

	doAdmin := func(method, path, body string) *httptest.ResponseRecorder {
		var rdr *bytes.Reader
		if body != "" {
			rdr = bytes.NewReader([]byte(body))
		} else {
			rdr = bytes.NewReader(nil)
		}
		req := httptest.NewRequest(method, path, rdr)
		req.Header.Set("Authorization", "Bearer "+adminTok)
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		return rr
	}

	// 4. Bastion password redaction on GET /api/v1/topology/nodes + secret preservation on partial PUT
	rec = doAdmin(http.MethodPost, "/api/v1/topology/nodes", `{
		"id":"branch-sec","name":"加密跳板分公司","role":"branch","parent_id":"group-hq",
		"endpoint":"http://127.0.0.1:19999","transport_mode":"ssh_bastion",
		"bastion":{"enabled":true,"host":"10.0.0.5","port":22,"username":"jump","password":"SUPER_SECRET_PASSWORD"}
	}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("add bastion node HTTP %d: %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "SUPER_SECRET_PASSWORD") {
		t.Fatalf("SECURITY FAILURE: addNode leaked bastion password in JSON response")
	}
	rec = doAdmin(http.MethodGet, "/api/v1/topology/nodes", "")
	if strings.Contains(rec.Body.String(), "SUPER_SECRET_PASSWORD") {
		t.Fatalf("SECURITY FAILURE: /api/v1/topology/nodes leaked bastion password")
	}
	if !strings.Contains(rec.Body.String(), `"has_password":true`) {
		t.Fatalf("expected has_password:true indicator in redacted BastionConfig")
	}
	// Partial PUT without password must preserve the stored password!
	rec = doAdmin(http.MethodPut, "/api/v1/topology/nodes/branch-sec", `{
		"name":"加密跳板分公司-更新","transport_mode":"ssh_bastion",
		"bastion":{"enabled":true,"host":"10.0.0.5","port":22,"username":"jump"}
	}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("partial PUT HTTP %d: %s", rec.Code, rec.Body.String())
	}
	if n, ok := mgr.Config().Topology.Get("branch-sec"); !ok || n.Bastion.Password != "SUPER_SECRET_PASSWORD" {
		t.Fatalf("partial UpdateNode wiped stored bastion password!")
	}
	// Partial PUT omitting "bastion" & "allow_direct_failover" (e.g. updating biz_codes only) MUST NOT wipe bastion config!
	rec = doAdmin(http.MethodPut, "/api/v1/topology/nodes/branch-sec", `{"biz_codes":["DEPT_SEC_01"]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("partial biz_codes PUT HTTP %d: %s", rec.Code, rec.Body.String())
	}
	if n, ok := mgr.Config().Topology.Get("branch-sec"); !ok || !n.Bastion.Enabled || n.Bastion.Host != "10.0.0.5" || n.Bastion.Password != "SUPER_SECRET_PASSWORD" {
		t.Fatalf("partial biz_codes PUT wiped bastion config! got %+v", n.Bastion)
	}

	// 5. Local Workbench blocks _sync_* metadata tables & unconfigured tables with 403
	rec = doAdmin(http.MethodGet, "/api/v1/workbench/group-hq/tables/_sync_outbox/rows", "")
	if rec.Code != http.StatusForbidden {
		t.Fatalf("SECURITY FAILURE: local workbench allowed reading _sync_outbox (HTTP %d)", rec.Code)
	}
	rec = doAdmin(http.MethodGet, "/api/v1/workbench/group-hq/tables/unconfigured_secret_tbl/rows", "")
	if rec.Code != http.StatusForbidden {
		t.Fatalf("SECURITY FAILURE: local workbench allowed reading unconfigured table (HTTP %d)", rec.Code)
	}

	// 6. Demo endpoints disabled in production mode (EnableDemoEndpoints=false)
	for _, ep := range []string{"/api/v1/workbench/inject-drift", "/api/v1/workbench/simulate-conflict"} {
		rec = doAdmin(http.MethodPost, ep, `{}`)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("expected 403 on production-disabled endpoint %s, got %d", ep, rec.Code)
		}
	}

	// 7. Invalid repair_mode returns 400 Bad Request
	rec = doAdmin(http.MethodPost, "/api/v1/reconcile/repair", `{"source_node_id":"group-hq","target_node_id":"station-e1","table_name":"biz_work_orders","repair_mode":"TYPO_MODE"}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on invalid repair_mode, got %d: %s", rec.Code, rec.Body.String())
	}

	// 8. Prometheus /metrics has properly separated # TYPE headers (no interleaved metric families)
	rec = doAdmin(http.MethodGet, "/metrics", "")
	mBody := rec.Body.String()
	for _, want := range []string{"# TYPE treesync_outbox_seq counter", "# TYPE treesync_conflicts_pending gauge", "# TYPE treesync_dlq_pending gauge"} {
		if !strings.Contains(mBody, want) {
			t.Fatalf("metrics missing proper family declaration %q", want)
		}
	}
}

func TestControlPlaneAuditPaginationAndDetailEndpoints(t *testing.T) {
	ctx := context.Background()
	mgr, err := cluster.NewDemoClusterManager(t.TempDir(), "paged-secret", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// Seed conflicts, DLQ items, and outbox events across multiple nodes (group-hq & station-w1).
	hqAgent, ok := mgr.GetAgent("group-hq")
	if !ok {
		t.Fatal("missing group-hq agent")
	}
	stAgent, ok := mgr.GetAgent("station-w1")
	if !ok {
		t.Fatal("missing station-w1 agent")
	}

	base := time.Date(2026, 6, 1, 8, 0, 0, 0, time.UTC)
	for i := 1; i <= 14; i++ {
		targetDB := hqAgent.Engine.DB()
		nodeTag := "group-hq"
		if i%2 == 0 {
			targetDB = stAgent.Engine.DB()
			nodeTag = "station-w1"
		}
		status := "PENDING"
		if i > 8 {
			status = "RESOLVED"
		}
		if err := targetDB.SaveConflict(ctx, model.ConflictRecord{
			ConflictID: fmt.Sprintf("cnf-fed-%02d", i),
			EventID:    fmt.Sprintf("evt-cnf-%02d", i),
			TableName:  "biz_work_orders",
			PKColumn:   "order_id",
			PKValue:    fmt.Sprintf("WO-FED-%02d", i),
			Strategy:   rules.ConflictManualReview,
			Status:     status,
			LocalData:  map[string]any{"order_id": fmt.Sprintf("WO-FED-%02d", i), "amount": i * 10},
			RemoteData: map[string]any{"order_id": fmt.Sprintf("WO-FED-%02d", i), "amount": i * 20},
			LocalNode:  nodeTag,
			RemoteNode: "branch-west",
			CreatedAt:  base.Add(time.Duration(i) * time.Second),
		}); err != nil {
			t.Fatalf("SaveConflict: %v", err)
		}

		dlqStatus := "PENDING"
		if i > 10 {
			dlqStatus = "DISMISSED"
		}
		if err := targetDB.SaveDLQ(ctx, model.DLQRecord{
			DLQID:     fmt.Sprintf("dlq-fed-%02d", i),
			EventID:   fmt.Sprintf("evt-dlq-fed-%02d", i),
			TableName: "biz_work_orders",
			PKValue:   fmt.Sprintf("WO-DLQ-%02d", i),
			ErrorMsg:  fmt.Sprintf("err-tag-%02d", i),
			Status:    dlqStatus,
			CreatedAt: base.Add(time.Duration(i) * time.Second),
			Payload: model.SyncEvent{
				EventID:   fmt.Sprintf("evt-dlq-fed-%02d", i),
				TableName: "biz_work_orders",
				PKValue:   fmt.Sprintf("WO-DLQ-%02d", i),
				Op:        model.OpUpdate,
				AfterData: map[string]any{"secret_payload": fmt.Sprintf("body-%02d", i)},
			},
		}); err != nil {
			t.Fatalf("SaveDLQ: %v", err)
		}

		if _, err := targetDB.AppendOutbox(ctx, &model.SyncEvent{
			EventID:      fmt.Sprintf("evt-ledger-%02d", i),
			TableName:    "biz_work_orders",
			Op:           model.OpUpdate,
			PKColumn:     "order_id",
			PKValue:      fmt.Sprintf("WO-EVT-%02d", i),
			OriginNodeID: nodeTag,
			HLC:          hlc.Timestamp{PhysicalMS: int64(1750000000000 + i*1000), Logical: 0, NodeID: nodeTag},
			BeforeData:   map[string]any{"notes": "old"},
			AfterData:    map[string]any{"notes": fmt.Sprintf("new-%02d", i)},
			ChangedCols:  []string{"notes", "paged_marker"},
		}); err != nil {
			t.Fatalf("AppendOutbox: %v", err)
		}
	}

	srv := NewServer(mgr)
	handler := srv.Handler()

	doGet := func(path string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		return rr
	}

	// 1. Federated Conflicts pagination (page 1 & page 2, page_size=5) + zero overlap.
	r1 := doGet("/api/v1/conflicts?status=ALL&page=1&page_size=5")
	if r1.Code != http.StatusOK {
		t.Fatalf("conflicts page 1 HTTP %d: %s", r1.Code, r1.Body.String())
	}
	var cp1 cluster.ClusterConflictPage
	if err := json.Unmarshal(r1.Body.Bytes(), &cp1); err != nil {
		t.Fatal(err)
	}
	if cp1.Total != 14 || cp1.PendingTotal != 8 || len(cp1.Conflicts) != 5 || !cp1.HasMore {
		t.Fatalf("conflicts page 1 unexpected: total=%d pending=%d len=%d hasMore=%v", cp1.Total, cp1.PendingTotal, len(cp1.Conflicts), cp1.HasMore)
	}
	r2 := doGet("/api/v1/conflicts?status=ALL&page=2&page_size=5")
	var cp2 cluster.ClusterConflictPage
	_ = json.Unmarshal(r2.Body.Bytes(), &cp2)
	if len(cp2.Conflicts) != 5 || cp2.Conflicts[0].ConflictID == cp1.Conflicts[0].ConflictID {
		t.Fatalf("conflicts page 2 overlap or short: p1[0]=%s p2[0]=%s", cp1.Conflicts[0].ConflictID, cp2.Conflicts[0].ConflictID)
	}

	// Single-node + search filter on conflicts.
	rNode := doGet("/api/v1/conflicts?node_id=station-w1&status=PENDING&q=WO-FED-04&page=1&page_size=5")
	var cpNode cluster.ClusterConflictPage
	_ = json.Unmarshal(rNode.Body.Bytes(), &cpNode)
	if cpNode.Total != 1 || len(cpNode.Conflicts) != 1 || cpNode.Conflicts[0].NodeID != "station-w1" {
		t.Fatalf("single-node conflict filter mismatch: %+v", cpNode)
	}

	// Legacy backward compatibility (no page / page_size params).
	rLegacy := doGet("/api/v1/conflicts?status=PENDING")
	var cpLegacy cluster.ClusterConflictPage
	_ = json.Unmarshal(rLegacy.Body.Bytes(), &cpLegacy)
	if len(cpLegacy.Conflicts) != 8 || cpLegacy.Total != 8 {
		t.Fatalf("legacy conflicts endpoint regression: len=%d total=%d", len(cpLegacy.Conflicts), cpLegacy.Total)
	}

	// 2. DLQ lightweight list (include_payload=0) + on-demand full detail endpoint.
	rDLQ := doGet("/api/v1/dlq?status=PENDING&include_payload=0&page=1&page_size=4")
	if rDLQ.Code != http.StatusOK {
		t.Fatalf("dlq HTTP %d: %s", rDLQ.Code, rDLQ.Body.String())
	}
	var dp cluster.ClusterDLQPage
	if err := json.Unmarshal(rDLQ.Body.Bytes(), &dp); err != nil {
		t.Fatal(err)
	}
	if dp.Total != 10 || dp.PendingTotal != 10 || len(dp.Items) != 4 || !dp.HasMore {
		t.Fatalf("dlq page 1 unexpected: total=%d pending=%d len=%d hasMore=%v", dp.Total, dp.PendingTotal, len(dp.Items), dp.HasMore)
	}
	if len(dp.Items[0].Payload.AfterData) != 0 {
		t.Fatalf("expected payload omitted when include_payload=0, got %+v", dp.Items[0].Payload)
	}
	rDLQDetail := doGet(fmt.Sprintf("/api/v1/dlq/%s/%s", dp.Items[0].NodeID, dp.Items[0].DLQID))
	if rDLQDetail.Code != http.StatusOK {
		t.Fatalf("dlq detail HTTP %d: %s", rDLQDetail.Code, rDLQDetail.Body.String())
	}
	var dlqDetailResp struct {
		Item cluster.ClusterDLQItem `json:"item"`
	}
	_ = json.Unmarshal(rDLQDetail.Body.Bytes(), &dlqDetailResp)
	if dlqDetailResp.Item.Payload.AfterData["secret_payload"] == nil {
		t.Fatalf("dlq detail missing full payload: %+v", dlqDetailResp.Item)
	}

	// 3. Events lightweight list (include_payload=0, op=UPDATE, q=paged_marker) + on-demand detail endpoint.
	rEv := doGet("/api/v1/events?op=UPDATE&q=paged_marker&include_payload=0&page=1&page_size=6")
	if rEv.Code != http.StatusOK {
		t.Fatalf("events HTTP %d: %s", rEv.Code, rEv.Body.String())
	}
	var ep cluster.ClusterEventPage
	if err := json.Unmarshal(rEv.Body.Bytes(), &ep); err != nil {
		t.Fatal(err)
	}
	if ep.Total != 14 || len(ep.Events) != 6 || !ep.HasMore {
		t.Fatalf("events page 1 unexpected: total=%d len=%d hasMore=%v", ep.Total, len(ep.Events), ep.HasMore)
	}
	if len(ep.Events[0].AfterData) != 0 || len(ep.Events[0].BeforeData) != 0 {
		t.Fatalf("expected before/after omitted on lightweight events list, got before=%v after=%v", ep.Events[0].BeforeData, ep.Events[0].AfterData)
	}
	rEvDetail := doGet(fmt.Sprintf("/api/v1/events/%s/%s", ep.Events[0].ObservedOn, ep.Events[0].EventID))
	if rEvDetail.Code != http.StatusOK {
		t.Fatalf("event detail HTTP %d: %s", rEvDetail.Code, rEvDetail.Body.String())
	}
	var evDetailResp struct {
		Event cluster.ClusterEventItem `json:"event"`
	}
	_ = json.Unmarshal(rEvDetail.Body.Bytes(), &evDetailResp)
	if evDetailResp.Event.AfterData["notes"] == nil || evDetailResp.Event.BeforeData["notes"] != "old" {
		t.Fatalf("event detail missing full before/after data: %+v", evDetailResp.Event)
	}

	// 4. Remote Data Plane HMAC-signed HTTP roundtrip for paged + detail endpoints.
	dpMux := http.NewServeMux()
	stAgent.RegisterDataPlaneRoutes(dpMux)
	remoteTS := httptest.NewServer(dpMux)
	defer remoteTS.Close()

	topo := mgr.Config().Topology.Clone()
	localNode, _ := topo.Get("group-hq")
	remoteNode, _ := topo.Get("station-w1")
	remoteNode.Endpoint = remoteTS.URL
	client := transport.NewPeerClient("group-hq", "paged-secret", false)

	remConflicts, err := client.FetchConflictsPaged(ctx, topo, remoteNode, localNode, storage.ConflictQuery{
		Status: "PENDING", Search: "WO-FED-04", Limit: 5, Offset: 0,
	})
	if err != nil || remConflicts.Total != 1 || len(remConflicts.Items) != 1 {
		t.Fatalf("remote FetchConflictsPaged failed: res=%+v err=%v", remConflicts, err)
	}
	remDLQ, err := client.FetchDLQPaged(ctx, topo, remoteNode, localNode, storage.DLQQuery{
		Status: "PENDING", Limit: 3, Offset: 0, IncludePayload: false,
	})
	if err != nil || remDLQ.Total != 5 || len(remDLQ.Items) != 3 || len(remDLQ.Items[0].Payload.AfterData) != 0 {
		t.Fatalf("remote FetchDLQPaged failed: res=%+v err=%v", remDLQ, err)
	}
	remDLQDet, err := client.FetchDLQDetail(ctx, topo, remoteNode, localNode, remDLQ.Items[0].DLQID)
	if err != nil || remDLQDet == nil || remDLQDet.Payload.AfterData["secret_payload"] == nil {
		t.Fatalf("remote FetchDLQDetail failed: rec=%+v err=%v", remDLQDet, err)
	}
	remEv, err := client.FetchEventsPaged(ctx, topo, remoteNode, localNode, storage.EventQuery{
		Op: model.OpUpdate, Search: "paged_marker", Limit: 3, Offset: 0, IncludePayload: false,
	})
	if err != nil || remEv.Total != 7 || len(remEv.Events) != 3 || len(remEv.Events[0].AfterData) != 0 {
		t.Fatalf("remote FetchEventsPaged failed: res=%+v err=%v", remEv, err)
	}
	remEvDet, err := client.FetchEventDetail(ctx, topo, remoteNode, localNode, remEv.Events[0].EventID)
	if err != nil || remEvDet == nil || remEvDet.AfterData["notes"] == nil {
		t.Fatalf("remote FetchEventDetail failed: evt=%+v err=%v", remEvDet, err)
	}
}

func TestControlPlaneZeroIntrusionOwnershipAPI(t *testing.T) {
	ctx := context.Background()
	mgr, err := cluster.NewDemoClusterManager(t.TempDir(), "own-api-secret", 30*time.Second)
	if err != nil {
		t.Fatalf("NewDemoClusterManager: %v", err)
	}
	defer mgr.Close()

	// Create a completely clean business table (zero owner column!) across all demo nodes
	for _, id := range []string{"group-hq", "branch-east", "branch-west", "station-e1", "station-e2", "station-w1"} {
		a, ok := mgr.GetAgent(id)
		if !ok {
			continue
		}
		if err := a.Engine.DB().ExecDDL(ctx, `CREATE TABLE IF NOT EXISTS biz_zero_intrusion (
			doc_id TEXT PRIMARY KEY,
			title TEXT NOT NULL
		)`); err != nil {
			t.Fatalf("create table on %s: %v", id, err)
		}
	}

	srv := NewServer(mgr)
	handler := srv.Handler()

	doReq := func(method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		return rr
	}

	// 1. Update node BizCodes via PUT /api/v1/topology/nodes/{id} & verify partial patch preservation + explicit clear
	rBiz := doReq(http.MethodPut, "/api/v1/topology/nodes/branch-east", `{"name":"华东分公司","biz_codes":["3313","325","3313"]}`)
	if rBiz.Code != http.StatusOK {
		t.Fatalf("PUT biz_codes HTTP %d: %s", rBiz.Code, rBiz.Body.String())
	}
	var updatedNode topology.Node
	_ = json.Unmarshal(rBiz.Body.Bytes(), &updatedNode)
	if len(updatedNode.BizCodes) != 2 || updatedNode.BizCodes[0] != "3313" || updatedNode.BizCodes[1] != "325" {
		t.Fatalf("expected deduplicated biz_codes=[3313 325], got %v", updatedNode.BizCodes)
	}
	// Partial update omitting biz_codes must preserve existing biz_codes!
	rPartial := doReq(http.MethodPut, "/api/v1/topology/nodes/branch-east", `{"name":"华东分公司-更新"}`)
	if rPartial.Code != http.StatusOK {
		t.Fatalf("PUT partial HTTP %d: %s", rPartial.Code, rPartial.Body.String())
	}
	_ = json.Unmarshal(rPartial.Body.Bytes(), &updatedNode)
	if len(updatedNode.BizCodes) != 2 {
		t.Fatalf("partial UpdateNode wiped biz_codes! got %v", updatedNode.BizCodes)
	}
	// Verify GET /api/v1/topology/nodes (TopologyNodeView) returns persisted biz_codes cleanly!
	rListNodes := doReq(http.MethodGet, "/api/v1/topology/nodes", "")
	if rListNodes.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/topology/nodes HTTP %d: %s", rListNodes.Code, rListNodes.Body.String())
	}
	var listNodesResp struct {
		Nodes []cluster.TopologyNodeView `json:"nodes"`
	}
	if err := json.Unmarshal(rListNodes.Body.Bytes(), &listNodesResp); err != nil {
		t.Fatal(err)
	}
	foundEastBiz := false
	for _, nv := range listNodesResp.Nodes {
		if nv.ID == "branch-east" {
			if len(nv.BizCodes) != 2 || nv.BizCodes[0] != "3313" || nv.BizCodes[1] != "325" {
				t.Fatalf("GET /api/v1/topology/nodes missing biz_codes on branch-east: %+v", nv.BizCodes)
			}
			foundEastBiz = true
		}
	}
	if !foundEastBiz {
		t.Fatalf("branch-east missing from GET /api/v1/topology/nodes")
	}

	// 2. LOOKUP rule validation rejects missing owner_lookup fields
	rBadLookup := doReq(http.MethodPost, "/api/v1/rules", `{
		"table_name": "biz_zero_intrusion",
		"enabled": true,
		"primary_key": "doc_id",
		"scope_type": "SUBTREE_ROUTED",
		"owner_mode": "LOOKUP",
		"owner_column": "title"
	}`)
	if rBadLookup.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for incomplete LOOKUP rule, got %d: %s", rBadLookup.Code, rBadLookup.Body.String())
	}

	// 3. Create AUTO_ORIGIN zero-intrusion rule via Control Plane API
	rRule := doReq(http.MethodPost, "/api/v1/rules", `{
		"id": "rule-zero-intrusion",
		"name": "零侵入测试表",
		"table_name": "biz_zero_intrusion",
		"enabled": true,
		"primary_key": "doc_id",
		"scope_type": "SUBTREE_ROUTED",
		"owner_mode": "AUTO_ORIGIN",
		"direction": "BIDIRECTIONAL",
		"conflict_strategy": "FIELD_MERGE"
	}`)
	if rRule.Code != http.StatusOK {
		t.Fatalf("POST rule HTTP %d: %s", rRule.Code, rRule.Body.String())
	}

	// 4. Write row on station-e1 -> syncs to group-hq & branch-east, isolated from branch-west & station-w1!
	rWrite := doReq(http.MethodPost, "/api/v1/workbench/station-e1/tables/biz_zero_intrusion/rows?sync=true", `{"doc_id":"DOC-1","title":"上海一站草稿"}`)
	if rWrite.Code != http.StatusOK {
		t.Fatalf("workbench write HTTP %d: %s", rWrite.Code, rWrite.Body.String())
	}
	mgr.TriggerFullSync(ctx, 3)

	// Verify Workbench returns owner_mode="AUTO_ORIGIN" & row_owners["DOC-1"]=="station-e1" on group-hq!
	rWB := doReq(http.MethodGet, "/api/v1/workbench/group-hq/tables/biz_zero_intrusion/rows", "")
	if rWB.Code != http.StatusOK {
		t.Fatalf("workbench query HTTP %d: %s", rWB.Code, rWB.Body.String())
	}
	var wbResp transport.RemoteTableRowsResponse
	_ = json.Unmarshal(rWB.Body.Bytes(), &wbResp)
	if wbResp.OwnerMode != "AUTO_ORIGIN" || wbResp.RowOwners["DOC-1"] != "station-e1" {
		t.Fatalf("expected owner_mode=AUTO_ORIGIN & row_owners[DOC-1]=station-e1, got mode=%q owners=%v", wbResp.OwnerMode, wbResp.RowOwners)
	}

	// Verify sibling station-w1 has 0 rows!
	rW1 := doReq(http.MethodGet, "/api/v1/workbench/station-w1/tables/biz_zero_intrusion/rows", "")
	var wbW1 transport.RemoteTableRowsResponse
	_ = json.Unmarshal(rW1.Body.Bytes(), &wbW1)
	if len(wbW1.Rows) != 0 {
		t.Fatalf("LEAK: sibling station-w1 saw %d rows before transfer!", len(wbW1.Rows))
	}

	// 5. Online Zero-Intrusion Ownership Transfer via POST /api/v1/ownership/assign: station-e1 -> station-w1!
	rAssign := doReq(http.MethodPost, "/api/v1/ownership/assign", `{
		"node_id": "group-hq",
		"table_name": "biz_zero_intrusion",
		"pk_value": "DOC-1",
		"owner_node_id": "station-w1",
		"sync": true
	}`)
	if rAssign.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/ownership/assign HTTP %d: %s", rAssign.Code, rAssign.Body.String())
	}
	mgr.TriggerFullSync(ctx, 3)

	// Verify station-e1 revoked DOC-1, station-w1 received DOC-1, and group-hq row_owners updated to station-w1!
	rE1After := doReq(http.MethodGet, "/api/v1/workbench/station-e1/tables/biz_zero_intrusion/rows", "")
	var wbE1After transport.RemoteTableRowsResponse
	_ = json.Unmarshal(rE1After.Body.Bytes(), &wbE1After)
	if len(wbE1After.Rows) != 0 {
		t.Fatalf("expected station-e1 to revoke DOC-1 after transfer, still got %d rows", len(wbE1After.Rows))
	}

	rW1After := doReq(http.MethodGet, "/api/v1/workbench/station-w1/tables/biz_zero_intrusion/rows", "")
	var wbW1After transport.RemoteTableRowsResponse
	_ = json.Unmarshal(rW1After.Body.Bytes(), &wbW1After)
	if len(wbW1After.Rows) != 1 || wbW1After.RowOwners["DOC-1"] != "station-w1" {
		t.Fatalf("expected station-w1 to hold DOC-1 with owner=station-w1, got rows=%d owners=%v", len(wbW1After.Rows), wbW1After.RowOwners)
	}

	rHQAfter := doReq(http.MethodGet, "/api/v1/workbench/group-hq/tables/biz_zero_intrusion/rows", "")
	var wbHQAfter transport.RemoteTableRowsResponse
	_ = json.Unmarshal(rHQAfter.Body.Bytes(), &wbHQAfter)
	if wbHQAfter.RowOwners["DOC-1"] != "station-w1" {
		t.Fatalf("expected group-hq row_owners[DOC-1]=station-w1 after transfer, got %v", wbHQAfter.RowOwners)
	}
}

// REG-24: Verifies PUT /api/v1/topology/nodes/{id} persists db.schema & db.meta_db without wiping on partial updates,
// and GET /api/v1/tables serves cached table summaries and honors ?refresh=1 after new tables appear.
func TestREG24_UpdateNodeDBFieldsAndTablesCacheRefresh(t *testing.T) {
	ctx := context.Background()
	mgr, err := cluster.NewDemoClusterManager(t.TempDir(), "reg24-sec", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	srv := NewServer(mgr)
	handler := srv.Handler()
	doReq := func(method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	// 1. Update db.schema & db.meta_db over HTTP PUT
	rUpd := doReq(http.MethodPut, "/api/v1/topology/nodes/branch-east", `{"db":{"driver":"mysql","schema":"app_east","meta_db":"treesync_meta_e"}}`)
	if rUpd.Code != http.StatusOK {
		t.Fatalf("PUT node HTTP %d: %s", rUpd.Code, rUpd.Body.String())
	}
	var updated topology.Node
	if err := json.Unmarshal(rUpd.Body.Bytes(), &updated); err != nil {
		t.Fatalf("decode updated node: %v", err)
	}
	if updated.DB.Schema != "app_east" || updated.DB.MetaDB != "treesync_meta_e" {
		t.Fatalf("expected db.schema=app_east & db.meta_db=treesync_meta_e, got %+v", updated.DB)
	}

	// 2. Partial PUT (name only) must NOT wipe db.schema / db.meta_db
	rPartial := doReq(http.MethodPut, "/api/v1/topology/nodes/branch-east", `{"name":"华东分公司-R24"}`)
	if rPartial.Code != http.StatusOK {
		t.Fatalf("partial PUT node HTTP %d: %s", rPartial.Code, rPartial.Body.String())
	}
	var partial topology.Node
	_ = json.Unmarshal(rPartial.Body.Bytes(), &partial)
	if partial.DB.Schema != "app_east" || partial.DB.MetaDB != "treesync_meta_e" {
		t.Fatalf("partial PUT wiped db.schema/db.meta_db: %+v", partial.DB)
	}

	// 3. GET /api/v1/tables populates cache; create a brand-new table on root DB -> ?refresh=1 sees it immediately
	rTbl1 := doReq(http.MethodGet, "/api/v1/tables", "")
	if rTbl1.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/tables HTTP %d: %s", rTbl1.Code, rTbl1.Body.String())
	}
	if err := mgr.RootAgent().Engine.DB().ExecDDL(ctx, `CREATE TABLE biz_reg24_fresh (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatal(err)
	}
	rTbl2 := doReq(http.MethodGet, "/api/v1/tables?refresh=1", "")
	if rTbl2.Code != http.StatusOK || !strings.Contains(rTbl2.Body.String(), "biz_reg24_fresh") {
		t.Fatalf("expected ?refresh=1 to expose biz_reg24_fresh, got HTTP %d: %s", rTbl2.Code, rTbl2.Body.String())
	}
}
