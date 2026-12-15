package console

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/cluster"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func TestPagedAuditReportsKeepExactRowsAndTotals(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	t.Setenv("TMP", tmp)
	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true},
		{ID: "east", Role: "branch", ParentID: "hq", Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo}
	for _, table := range []string{"orders", "items"} {
		cfg.Rules = append(cfg.Rules, &rules.SyncRule{ID: table, TableName: table, PrimaryKey: "id", Enabled: true,
			ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW})
	}
	active := topo.Clone()
	active.Version++
	agents := make(map[string]*server.NodeAgent)
	put := func(db storage.DBAdapter, table, id, payload string) {
		t.Helper()
		if err := db.DirectUpsertRow(ctx, table, "id", map[string]any{"id": id, "payload": payload, "revision": int64(9007199254740993)}); err != nil {
			t.Fatal(err)
		}
	}
	for _, node := range []string{"hq", "east"} {
		db, err := storage.NewSQLiteAdapter(filepath.Join(tmp, node+".db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		for _, rule := range cfg.Rules {
			if err := db.ExecDDL(ctx, "CREATE TABLE "+rule.TableName+" (id TEXT PRIMARY KEY, payload TEXT, revision INTEGER)"); err != nil {
				t.Fatal(err)
			}
		}
		base, extra := "source", "AB%_source"
		if node == "east" {
			base, extra = "target", "extra"
		}
		put(db, "orders", "shared", base)
		put(db, "orders", "wide", strings.Repeat(base, 2400))
		put(db, "orders", extra, base)
		put(db, "items", "same-key", base)
		eng, err := engine.NewNodeEngine(ctx, node, db, topology.CaptureTriggerOutbox, cfg)
		if err != nil {
			t.Fatal(err)
		}
		agent := server.NewNodeAgent(eng, "audit-report-test", false, time.Hour)
		t.Cleanup(agent.Stop)
		addr, err := agent.ListenAndServe("127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		active.Nodes[node].Endpoint = addr
		agents[node] = agent
	}
	cfg = &model.ClusterConfig{Version: active.Version, Topology: active, Rules: cfg.Rules}
	for _, agent := range agents {
		if err := agent.Engine.HotReloadConfig(ctx, cfg); err != nil {
			t.Fatal(err)
		}
	}
	mgr := cluster.NewStandaloneManager(agents["hq"], cfg)
	t.Cleanup(mgr.Close)
	srv := NewServerWithOptions(mgr, ServerOptions{
		DefaultAdminUsername:           "admin",
		DefaultAdminPassword:           "AuditAdmin#2026",
		DefaultAdminMustChangePassword: boolPtr(false),
	})
	t.Cleanup(srv.auditReports.close)
	handler := srv.Handler()
	adminTok, _ := testLogin(t, handler, "admin", "AuditAdmin#2026")
	readTok, _ := testCreateAndLoginUser(t, handler, adminTok, "audit_reader", "AuditReadInit#1", "AuditRead#2026", "viewer")
	resolveTok := func(alias string) string {
		switch alias {
		case "admin":
			return adminTok
		case "read":
			return readTok
		default:
			return alias
		}
	}
	request := func(method, path, token, body string, status int, data any) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		if tok := resolveTok(token); tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != status {
			t.Fatalf("%s %s returned %d, want %d: %s", method, path, rec.Code, status, rec.Body.String())
		}
		if data != nil {
			if err := json.Unmarshal(rec.Body.Bytes(), data); err != nil {
				t.Fatal(err)
			}
		}
		return rec
	}
	const compare = "/api/v1/reconcile/compare"
	const body = `{"source_node_id":"hq","target_node_id":"east","table_name":"orders","paged":%t}`
	var legacy, report model.AuditReport
	request(http.MethodPost, compare, "admin", fmt.Sprintf(body, false), http.StatusOK, &legacy)
	request(http.MethodPost, compare, "admin", fmt.Sprintf(body, true), http.StatusOK, &report)
	if len(legacy.MismatchedRows) != 2 || len(legacy.MissingOnTarget) != 1 || len(legacy.ExtraOnTarget) != 1 ||
		report.DetailID == "" || report.DifferenceCounts == nil || *report.DifferenceCounts != (model.AuditDifferenceCounts{Missing: 1, Mismatch: 2, Extra: 1}) ||
		len(report.MismatchedRows)+len(report.MissingOnTarget)+len(report.ExtraOnTarget) != 0 {
		t.Fatalf("incorrect compact vs legacy report: %+v %+v", report, legacy.DifferenceCounts)
	}
	base := auditReportPath + report.DetailID
	request(http.MethodGet, base+"?table=orders", "read", "", http.StatusForbidden, nil)
	request(http.MethodGet, base+"?table=orders", "", "", http.StatusUnauthorized, nil)
	request(http.MethodGet, base+"?table=orders&page_size=101", "admin", "", http.StatusBadRequest, nil)
	var page server.AuditDetailPage
	request(http.MethodGet, base+"?table=orders&kind=1&q=ab%25%5F", "admin", "", http.StatusOK, &page)
	if page.Total != 1 || len(page.Items) != 1 || page.Items[0].PK != "AB%_source" {
		t.Fatalf("literal key filter lost the expected row: %+v", page)
	}
	page = server.AuditDetailPage{}
	request(http.MethodGet, base+"?table=orders&kind=2&page=2&page_size=1", "admin", "", http.StatusOK, &page)
	if page.Total != 2 || page.Page != 2 || len(page.Items) != 1 || page.Items[0].PK != "wide" ||
		!page.Items[0].PreviewOmitted || len(page.Items[0].SourceRow) != 0 || len(page.Items[0].TargetRow) != 0 {
		t.Fatalf("wide row preview exceeded its budget: %+v", page)
	}
	put(agents["hq"].Engine.DB(), "orders", "wide", "updated after audit")
	var wide server.AuditDetailRow
	rowPath := fmt.Sprintf("%s/rows/%d", base, page.Items[0].ID)
	request(http.MethodGet, rowPath+"?table=items", "admin", "", http.StatusNotFound, nil)
	rec := request(http.MethodGet, rowPath+"?table=orders", "admin", "", http.StatusOK, &wide)
	if wide.PreviewOmitted || !strings.Contains(string(wide.SourceRow), strings.Repeat("source", 2400)) ||
		!strings.Contains(string(wide.TargetRow), strings.Repeat("target", 2400)) ||
		!strings.Contains(rec.Body.String(), "9007199254740993") || rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("saved report lost historical row content, numeric precision, or cache controls")
	}
	request(http.MethodDelete, base, "admin", "", http.StatusNoContent, nil)
	request(http.MethodGet, base+"?table=orders", "admin", "", http.StatusGone, nil)
	var whole model.WholeDBReconcileReport
	request(http.MethodPost, compare+"-db", "admin", `{"source_node_id":"hq","target_node_id":"east","paged":true}`, http.StatusOK, &whole)
	if whole.DriftedTables != 2 || len(whole.Reports) != 2 || whole.Reports[0].DetailID == "" || whole.Reports[0].DetailID != whole.Reports[1].DetailID {
		t.Fatalf("whole report should use one isolated details file: %+v", whole)
	}
	wholePath := auditReportPath + whole.Reports[0].DetailID
	page = server.AuditDetailPage{}
	request(http.MethodGet, wholePath+"?table=items", "admin", "", http.StatusOK, &page)
	if page.Total != 1 || len(page.Items) != 1 || page.Items[0].PK != "same-key" {
		t.Fatalf("whole report returned another table's rows: %+v", page)
	}
	srv.auditReports.mu.Lock()
	srv.auditReports.files[whole.Reports[0].DetailID].expires = time.Now().Add(-time.Second)
	srv.auditReports.mu.Unlock()
	request(http.MethodGet, wholePath+"?table=items", "admin", "", http.StatusGone, nil)
	srv.auditReports.close()
	request(http.MethodPost, compare, "admin", `{"source_node_id":"hq","target_node_id":"east","table_name":"invalid","paged":true}`, http.StatusInternalServerError, nil)
	if files, err := filepath.Glob(filepath.Join(tmp, "treesync-report-details-*.sqlite")); err != nil || len(files) != 0 {
		t.Fatalf("completed/discarded or failed request left report files: %v %v", files, err)
	}
	for i := range 102 {
		put(agents["hq"].Engine.DB(), "items", fmt.Sprintf("repair-new-%03d", i), "source")
	}
	const repair = "/api/v1/reconcile/repair"
	request(http.MethodPost, repair, "admin", `{"source_node_id":"hq","target_node_id":"east","table_name":"items","max_pages_per_run":1}`, http.StatusBadRequest, nil)
	const limited = `{"source_node_id":"hq","target_node_id":"east","table_name":"items","repair_id":"console-paged","max_pages_per_run":1}`
	type repairResult struct {
		Applied   int    `json:"applied_count"`
		Pending   int    `json:"pending_count"`
		Pages     int    `json:"pages_processed"`
		Truncated bool   `json:"rows_truncated"`
		Status    string `json:"verify_status"`
	}
	var first, final repairResult
	request(http.MethodPost, repair, "admin", limited, http.StatusOK, &first)
	if first.Applied != 100 || first.Pending != 3 || first.Pages != 1 || !first.Truncated || first.Status != "REPAIR_PENDING" {
		t.Fatalf("bounded repair response is incorrect: %+v", first)
	}
	request(http.MethodPost, repair, "admin", limited, http.StatusOK, &final)
	if final.Applied != 103 || final.Pending != 0 || final.Pages != 1 || !final.Truncated || final.Status != "CONSISTENT" {
		t.Fatalf("repair API did not resume the original plan: %+v", final)
	}
}
