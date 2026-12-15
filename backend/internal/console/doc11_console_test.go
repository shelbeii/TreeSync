package console

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/cluster"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

// Issues 4 & 5: Rule-scoped bootstrap preview, config_version conflict (409), narrowing pre-write block,
// partial-failure status (PARTIAL_SUCCESS), and one-click retry of only failed tables.
func TestDoc11_RuleScopedBootstrapPreviewNarrowingAndPartialRetry(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	const secret = "doc11-console-secret"

	hqDB, err := storage.NewSQLiteAdapter(filepath.Join(tmp, "hq.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer hqDB.Close()
	brDB, err := storage.NewSQLiteAdapter(filepath.Join(tmp, "br.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer brDB.Close()

	// Source HQ has biz_orders (DECIMAL(18,6)), biz_items, and sys_dict (covered by a DIFFERENT rule).
	for _, ddl := range []string{
		`CREATE TABLE biz_orders (id VARCHAR(64) PRIMARY KEY, amount DECIMAL(18,6) NOT NULL)`,
		`CREATE TABLE biz_items (id VARCHAR(64) PRIMARY KEY, title VARCHAR(128) NOT NULL)`,
		`CREATE TABLE sys_dict (k VARCHAR(64) PRIMARY KEY, v VARCHAR(128) NOT NULL)`,
	} {
		if err := hqDB.ExecDDL(ctx, ddl); err != nil {
			t.Fatal(err)
		}
	}
	// Target Branch has a NARROWER biz_orders (DECIMAL(10,2)), compatible biz_items, and empty sys_dict.
	for _, ddl := range []string{
		`CREATE TABLE biz_orders (id VARCHAR(64) PRIMARY KEY, amount DECIMAL(10,2) NOT NULL)`,
		`CREATE TABLE biz_items (id VARCHAR(64) PRIMARY KEY, title VARCHAR(128) NOT NULL)`,
		`CREATE TABLE sys_dict (k VARCHAR(64) PRIMARY KEY, v VARCHAR(128) NOT NULL)`,
	} {
		if err := brDB.ExecDDL(ctx, ddl); err != nil {
			t.Fatal(err)
		}
	}

	// Seed source rows across all 3 tables.
	if err := hqDB.DirectUpsertRow(ctx, "biz_orders", "id", map[string]any{"id": "ORD-1", "amount": "1234567890.123456"}); err != nil {
		t.Fatal(err)
	}
	if err := hqDB.DirectUpsertRow(ctx, "biz_items", "id", map[string]any{"id": "ITM-1", "title": "Widget"}); err != nil {
		t.Fatal(err)
	}
	if err := hqDB.DirectUpsertRow(ctx, "sys_dict", "k", map[string]any{"k": "region", "v": "CN"}); err != nil {
		t.Fatal(err)
	}

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "group-hq", Name: "Group HQ", Role: "group", Online: true},
		{ID: "branch-east", Name: "Branch East", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	ruleList := []*rules.SyncRule{
		{ID: "rule-biz", Name: "Biz Wildcard", TableName: "biz_*", Enabled: true, PrimaryKey: "id", ScopeType: rules.ScopeBroadcast},
		{ID: "rule-biz:manual", Name: "System Dict", TableName: "sys_dict", Enabled: true, PrimaryKey: "k", ScopeType: rules.ScopeBroadcast},
	}
	cfg1 := &model.ClusterConfig{Version: 1, Topology: topo, Rules: ruleList}

	hqEng, err := engine.NewNodeEngine(ctx, "group-hq", hqDB, topology.CaptureTriggerOutbox, cfg1)
	if err != nil {
		t.Fatal(err)
	}
	defer hqEng.Close()
	brEng, err := engine.NewNodeEngine(ctx, "branch-east", brDB, topology.CaptureTriggerOutbox, cfg1)
	if err != nil {
		t.Fatal(err)
	}
	defer brEng.Close()

	// The fixture measures committed snapshot pages. Keep incremental CDC sync out of that measurement.
	hqAgent := server.NewNodeAgent(hqEng, secret, false, time.Hour)
	brAgent := server.NewNodeAgent(brEng, secret, false, time.Hour)
	hqAddr, err := hqAgent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer hqAgent.Stop()
	brAddr, err := brAgent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer brAgent.Stop()

	branchURL, err := url.Parse(brAddr)
	if err != nil {
		t.Fatal(err)
	}
	branchProxy := httputil.NewSingleHostReverseProxy(branchURL)
	var failSchemaCheck, failSnapshotPage atomic.Bool
	var snapshotRequests atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if failSchemaCheck.Load() && r.URL.Path == "/api/v1/sync/schema/apply" {
			http.Error(w, "injected schema endpoint outage", http.StatusServiceUnavailable)
			return
		}
		if failSnapshotPage.Load() && r.URL.Path == transport.OnlineSnapshotApplyPath && snapshotRequests.Add(1) >= 2 {
			http.Error(w, "injected snapshot page outage", http.StatusServiceUnavailable)
			return
		}
		branchProxy.ServeHTTP(w, r)
	}))
	defer proxy.Close()

	topo2 := topo.Clone()
	topo2.Nodes["group-hq"].Endpoint = hqAddr
	topo2.Nodes["branch-east"].Endpoint = proxy.URL
	cfg2 := &model.ClusterConfig{Version: 2, Topology: topo2, Rules: ruleList}
	if err := hqEng.HotReloadConfig(ctx, cfg2); err != nil {
		t.Fatal(err)
	}
	if err := brEng.HotReloadConfig(ctx, cfg2); err != nil {
		t.Fatal(err)
	}

	mgr := cluster.NewStandaloneManager(hqAgent, cfg2)
	defer mgr.Close()
	handler := NewServer(mgr).Handler()

	postJSON := func(path string, body map[string]any) *httptest.ResponseRecorder {
		t.Helper()
		b, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(b))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	// 1. Preview scoped to rule-biz MUST resolve ONLY biz_items + biz_orders (NOT sys_dict) and surface narrowing risks.
	rec := postJSON("/api/v1/sync/bootstrap-preview", map[string]any{
		"source_node_id": "group-hq",
		"target_node_id": "branch-east",
		"rule_id":        "rule-biz",
		"sync_ddl":       true,
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("bootstrap-preview HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var preview model.WholeDBBootstrapPreview
	if err := json.Unmarshal(rec.Body.Bytes(), &preview); err != nil {
		t.Fatalf("unmarshal preview: %v", err)
	}
	if preview.RuleID != "rule-biz" || !preview.HasNarrowingRisks {
		t.Fatalf("expected rule-biz with HasNarrowingRisks=true, got %+v", preview)
	}
	var resolvedNames []string
	var ordersIssues []model.ColumnCompatibilityIssue
	for _, tbl := range preview.TablePreviews {
		resolvedNames = append(resolvedNames, tbl.TableName)
		if tbl.TableName == "biz_orders" {
			ordersIssues = tbl.ColumnIssues
		}
	}
	if !reflect.DeepEqual(resolvedNames, []string{"biz_items", "biz_orders"}) || !reflect.DeepEqual(preview.Tables, []string{"biz_items", "biz_orders"}) {
		t.Fatalf("expected resolved tables [biz_items biz_orders] (excluding sys_dict), got preview.Tables=%v table_previews=%v", preview.Tables, resolvedNames)
	}
	if len(ordersIssues) == 0 {
		t.Fatalf("expected narrowing ColumnIssues on biz_orders, got %+v", preview.Tables)
	}

	// 2. Stale config_version MUST return HTTP 409 Conflict!
	rec409 := postJSON("/api/v1/sync/bootstrap-db", map[string]any{
		"source_node_id": "group-hq",
		"target_node_id": "branch-east",
		"rule_id":        "rule-biz",
		"config_version": 999999,
		"sync_ddl":       true,
	})
	if rec409.Code != http.StatusConflict {
		t.Fatalf("expected HTTP 409 on stale config_version, got HTTP %d: %s", rec409.Code, rec409.Body.String())
	}

	failSchemaCheck.Store(true)
	recFailed := postJSON("/api/v1/sync/bootstrap-db", map[string]any{
		"source_node_id": "group-hq", "target_node_id": "branch-east",
		"rule_id": "rule-biz", "tables": []string{"biz_orders"}, "config_version": preview.ConfigVersion,
		"sync_ddl": false, "allow_narrowing": true,
	})
	failSchemaCheck.Store(false)
	var failed model.WholeDBBootstrapReport
	if err := json.Unmarshal(recFailed.Body.Bytes(), &failed); err != nil || recFailed.Code != http.StatusOK ||
		failed.Status != model.BootstrapStatusFailed || failed.TotalRowsApplied != 0 ||
		len(failed.Tables) != 1 || failed.Tables[0].Error == "" || failed.Tables[0].TableName != "biz_orders" {
		t.Fatalf("failed schema preflight must block even an authorized narrowing: HTTP %d %s (decode error %v)", recFailed.Code, recFailed.Body.String(), err)
	}
	if row, err := brDB.GetRowByPK(ctx, "biz_orders", "id", "ORD-1"); err != nil || row != nil {
		t.Fatalf("preflight failure wrote a business row: %+v, err=%v", row, err)
	}

	// 3. Rule-scoped bootstrap with allow_narrowing=false:
	//    - biz_items succeeds
	//    - biz_orders is blocked BEFORE write due to DECIMAL narrowing
	//    - sys_dict is completely untouched
	//    - Aggregate status MUST be PARTIAL_SUCCESS with failed_tables=["biz_orders"]!
	recPartial := postJSON("/api/v1/sync/bootstrap-db", map[string]any{
		"source_node_id":  "group-hq",
		"target_node_id":  "branch-east",
		"rule_id":         "rule-biz",
		"config_version":  preview.ConfigVersion,
		"sync_ddl":        true,
		"allow_narrowing": false,
	})
	if recPartial.Code != http.StatusOK {
		t.Fatalf("bootstrap-db partial HTTP %d: %s", recPartial.Code, recPartial.Body.String())
	}
	var repPartial model.WholeDBBootstrapReport
	if err := json.Unmarshal(recPartial.Body.Bytes(), &repPartial); err != nil {
		t.Fatal(err)
	}
	if repPartial.Status != model.BootstrapStatusPartialSuccess ||
		repPartial.TablesRequested != 2 || repPartial.TablesSynced != 1 || repPartial.TablesFailed != 1 ||
		!reflect.DeepEqual(repPartial.FailedTables, []string{"biz_orders"}) {
		t.Fatalf("unexpected partial report: %+v", repPartial)
	}
	// Verify DB state on branch-east:
	if r, err := brDB.GetRowByPK(ctx, "biz_items", "id", "ITM-1"); err != nil || r == nil {
		t.Fatalf("biz_items should be synced on target, got %+v err=%v", r, err)
	}
	if r, err := brDB.GetRowByPK(ctx, "biz_orders", "id", "ORD-1"); err != nil || r != nil {
		t.Fatalf("biz_orders MUST NOT be written when narrowing check blocks, got %+v err=%v", r, err)
	}
	if rows, err := brDB.QueryRows(ctx, "sys_dict", "k", "", 10); err != nil || len(rows) != 0 {
		t.Fatalf("sys_dict (other rule) MUST remain completely untouched, got %+v err=%v", rows, err)
	}

	// 4. Retry ONLY failed_tables with explicit confirmation (allow_narrowing=true) -> processes ONLY biz_orders!
	recRetry := postJSON("/api/v1/sync/bootstrap-db", map[string]any{
		"source_node_id":  "group-hq",
		"target_node_id":  "branch-east",
		"rule_id":         "rule-biz",
		"config_version":  preview.ConfigVersion,
		"tables":          repPartial.FailedTables,
		"sync_ddl":        true,
		"allow_narrowing": true,
	})
	if recRetry.Code != http.StatusOK {
		t.Fatalf("bootstrap-db retry HTTP %d: %s", recRetry.Code, recRetry.Body.String())
	}
	var repRetry model.WholeDBBootstrapReport
	if err := json.Unmarshal(recRetry.Body.Bytes(), &repRetry); err != nil {
		t.Fatal(err)
	}
	if repRetry.Status != model.BootstrapStatusSuccess ||
		repRetry.TablesRequested != 1 || repRetry.TablesSynced != 1 || repRetry.TablesFailed != 0 || len(repRetry.Tables) != 1 || repRetry.Tables[0].TableName != "biz_orders" {
		t.Fatalf("unexpected retry report: %+v", repRetry)
	}
	if r, err := brDB.GetRowByPK(ctx, "biz_orders", "id", "ORD-1"); err != nil || r == nil {
		t.Fatalf("biz_orders should now be synced after confirmed retry, got %+v err=%v", r, err)
	}
	if rows, err := brDB.QueryRows(ctx, "sys_dict", "k", "", 10); err != nil || len(rows) != 0 {
		t.Fatalf("sys_dict MUST STILL remain untouched after retry, got %+v err=%v", rows, err)
	}
	// A later failing page leaves the first page committed and visible in the report.
	if err := hqDB.ExecDDL(ctx, `WITH RECURSIVE nums(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM nums WHERE n<205)
		INSERT INTO biz_items (id,title) SELECT printf('AAA-%03d',n),'page row' FROM nums`); err != nil {
		t.Fatal(err)
	}
	failSnapshotPage.Store(true)
	recPages := postJSON("/api/v1/sync/bootstrap-db", map[string]any{
		"source_node_id": "group-hq", "target_node_id": "branch-east",
		"rule_id": "rule-biz", "tables": []string{"biz_items"}, "config_version": preview.ConfigVersion,
	})
	failSnapshotPage.Store(false)
	var pages model.WholeDBBootstrapReport
	if err := json.Unmarshal(recPages.Body.Bytes(), &pages); err != nil || recPages.Code != http.StatusOK ||
		pages.Status != model.BootstrapStatusFailed || pages.TotalRowsApplied != 200 ||
		len(pages.Tables) != 1 || pages.Tables[0].RowsApplied != 200 {
		t.Fatalf("bootstrap report must count a committed page when a later page fails: HTTP %d %s err=%v", recPages.Code, recPages.Body.String(), err)
	}
	for id, shouldExist := range map[string]bool{"AAA-200": true, "AAA-201": false} {
		row, err := brDB.GetRowByPK(ctx, "biz_items", "id", id)
		if err != nil || (row != nil) != shouldExist {
			t.Fatalf("unexpected page commit state for %s: %+v err=%v", id, row, err)
		}
	}

}

func TestDoc11_ConsoleAPICoverageFields(t *testing.T) {
	mgr, err := cluster.NewDemoClusterManager(t.TempDir(), "cov-api-secret", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	handler := NewServer(mgr).Handler()
	for _, endpoint := range []string{"/api/v1/conflicts", "/api/v1/dlq", "/api/v1/events"} {
		req := httptest.NewRequest(http.MethodGet, endpoint, nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s HTTP %d: %s", endpoint, rec.Code, rec.Body.String())
		}
		var payload struct {
			Coverage cluster.QueryCoverage `json:"coverage"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
			t.Fatalf("%s decode: %v", endpoint, err)
		}
		if !payload.Coverage.Complete || payload.Coverage.RequestedNodes != 6 || payload.Coverage.QueriedNodes != 6 ||
			payload.Coverage.CountScope != cluster.CountScopeAllRequested {
			t.Fatalf("%s unexpected coverage: %+v", endpoint, payload.Coverage)
		}
	}
}
