package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

func newTestGraphAgent(t *testing.T, dir, nodeID string, ddl []string, cfg *model.ClusterConfig) *NodeAgent {
	t.Helper()
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(dir, nodeID+".db"))
	if err != nil {
		t.Fatalf("open sqlite %s: %v", nodeID, err)
	}
	for _, stmt := range ddl {
		if err := db.ExecDDL(ctx, stmt); err != nil {
			t.Fatalf("ddl %s: %v", nodeID, err)
		}
	}
	eng, err := engine.NewNodeEngine(ctx, nodeID, db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("NewNodeEngine %s: %v", nodeID, err)
	}
	agent := NewNodeAgent(eng, "graph-sec-secret", false, time.Second)
	t.Cleanup(func() {
		agent.Stop()
		_ = eng.Close()
		_ = db.Close()
	})
	return agent
}

func TestGraphSecurity_EdgeIDCannotBypassAdminAuthz(t *testing.T) {
	dir := t.TempDir()
	g, err := topology.NewGraphTopology(1,
		[]*topology.GraphNode{
			{ID: "cp", Name: "ControlPlane", Online: true},
			{ID: "node-a", Name: "A", Online: true},
			{ID: "node-b", Name: "B", Online: true},
		},
		[]*topology.SyncEdge{
			{ID: "e-ab", SourceNodeID: "node-a", TargetNodeID: "node-b", Enabled: true, Bidirectional: false},
		}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	g.ControlPlaneNodeID = "cp"
	cfg := &model.ClusterConfig{Version: 1, Mode: "graph", Graph: g}
	agentB := newTestGraphAgent(t, dir, "node-b", nil, cfg)

	// Non-CP peer MUST NOT bypass requireAncestor=true by smuggling ?edge_id=e-ab!
	r := httptest.NewRequest(http.MethodPost, "/api/v1/sync/config?edge_id=e-ab", nil)
	r.Header.Set(transport.HeaderNodeID, "node-a")
	w := httptest.NewRecorder()
	if agentB.authorizeInbound(w, r, "", true) {
		t.Fatalf("SECURITY VIOLATION: non-control-plane peer bypassed admin authz via ?edge_id=!")
	}
	if w.Code != http.StatusForbidden {
		t.Fatalf("expected HTTP 403, got %d", w.Code)
	}

	// ControlPlane node IS allowed for admin endpoints
	rCP := httptest.NewRequest(http.MethodPost, "/api/v1/sync/config", nil)
	rCP.Header.Set(transport.HeaderNodeID, "cp")
	wCP := httptest.NewRecorder()
	if !agentB.authorizeInbound(wCP, rCP, "", true) {
		t.Fatalf("expected ControlPlane node to be authorized for admin endpoint, got HTTP %d", wCP.Code)
	}

	// Fail-closed when ControlPlaneNodeID is empty
	gNoCP := g.Clone()
	gNoCP.ControlPlaneNodeID = ""
	agentNoCP := newTestGraphAgent(t, dir, "node-b-nocp", nil, &model.ClusterConfig{Version: 1, Mode: "graph", Graph: gNoCP})
	rFail := httptest.NewRequest(http.MethodPost, "/api/v1/sync/config", nil)
	rFail.Header.Set(transport.HeaderNodeID, "node-a")
	wFail := httptest.NewRecorder()
	if agentNoCP.authorizeInbound(wFail, rFail, "", true) {
		t.Fatalf("SECURITY VIOLATION: empty ControlPlaneNodeID must fail-closed on requireAncestor=true")
	}
}

func TestGraphSecurity_PushEnforcesEdgeDirectionAndEnabled(t *testing.T) {
	dir := t.TempDir()
	ddl := []string{`CREATE TABLE items (id TEXT PRIMARY KEY, v TEXT);`}
	g, _ := topology.NewGraphTopology(1,
		[]*topology.GraphNode{
			{ID: "cp", Online: true},
			{ID: "a", Online: true},
			{ID: "b", Online: true},
		},
		[]*topology.SyncEdge{
			{ID: "e-ab", SourceNodeID: "a", TargetNodeID: "b", Enabled: true, Bidirectional: false},
			{ID: "e-disabled", SourceNodeID: "a", TargetNodeID: "b", Enabled: false, Bidirectional: true},
		}, nil, nil)
	g.ControlPlaneNodeID = "cp"
	cfg := &model.ClusterConfig{
		Version: 1, Mode: "graph", Graph: g,
		EdgeBindings: map[string]*rules.EdgeRuleBinding{
			"e-ab":       {EdgeID: "e-ab", TableRules: []*rules.EdgeTableRule{{ID: "r1", Enabled: true, SourceTable: "items", PrimaryKey: "id"}}},
			"e-disabled": {EdgeID: "e-disabled", TableRules: []*rules.EdgeTableRule{{ID: "r2", Enabled: true, SourceTable: "items", PrimaryKey: "id"}}},
		},
	}
	agentA := newTestGraphAgent(t, dir, "a", ddl, cfg)
	agentB := newTestGraphAgent(t, dir, "b", ddl, cfg)

	callPush := func(agent *NodeAgent, caller string, req model.PushRequest) *httptest.ResponseRecorder {
		body, _ := json.Marshal(req)
		r := httptest.NewRequest(http.MethodPost, "/api/v1/sync/push", bytes.NewReader(body))
		transport.SignRequest(r, "graph-sec-secret", caller, body)
		w := httptest.NewRecorder()
		agent.handlePush(w, r)
		return w
	}

	// 1. Missing edge_id in Graph mode -> rejected (400)
	if w := callPush(agentB, "a", model.PushRequest{FromNodeID: "a"}); w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on missing edge_id, got %d: %s", w.Code, w.Body.String())
	}
	// 2. Disabled edge -> rejected (403)
	if w := callPush(agentB, "a", model.PushRequest{FromNodeID: "a", EdgeID: "e-disabled"}); w.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on disabled edge, got %d: %s", w.Code, w.Body.String())
	}
	// 3. Reverse push B -> A on unidirectional edge A -> B -> rejected (403)
	if w := callPush(agentA, "b", model.PushRequest{FromNodeID: "b", EdgeID: "e-ab"}); w.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on reverse push over unidirectional edge, got %d: %s", w.Code, w.Body.String())
	}
	// 4. Spoofed FromNodeID != caller -> rejected (403)
	if w := callPush(agentB, "a", model.PushRequest{FromNodeID: "cp", EdgeID: "e-ab"}); w.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on spoofed FromNodeID, got %d: %s", w.Code, w.Body.String())
	}
	// 5. Event smuggling different EdgeID inside batch -> rejected (403)
	if w := callPush(agentB, "a", model.PushRequest{
		FromNodeID: "a", EdgeID: "e-ab",
		Events: []model.SyncEvent{{EventID: "ev1", EdgeID: "e-other", TableName: "items", PKColumn: "id", PKValue: "1"}},
	}); w.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on mismatched per-event EdgeID, got %d: %s", w.Code, w.Body.String())
	}
}

func TestGraphReconcile_WildcardNonIDPKExtraColsAndTombstoneProtection(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	srcDDL := []string{`CREATE TABLE biz_orders (order_id TEXT PRIMARY KEY, amount REAL);`}
	tgtDDL := []string{`CREATE TABLE biz_orders (order_id TEXT PRIMARY KEY, amount REAL, local_extra TEXT);`}

	g, _ := topology.NewGraphTopology(1,
		[]*topology.GraphNode{
			{ID: "src", Priority: 80, Online: true},
			{ID: "tgt", Priority: 60, Online: true},
		},
		[]*topology.SyncEdge{
			{ID: "e-wild", SourceNodeID: "src", TargetNodeID: "tgt", Bidirectional: true, Enabled: true},
		}, nil, nil)
	g.ControlPlaneNodeID = "src"
	cfg := &model.ClusterConfig{
		Version: 1, Mode: "graph", Graph: g,
		EdgeBindings: map[string]*rules.EdgeRuleBinding{
			"e-wild": {
				EdgeID: "e-wild",
				TableRules: []*rules.EdgeTableRule{
					{
						ID: "r-star", Enabled: true, SourceTable: "*",
						ConflictStrategy: rules.ConflictFieldMerge, SchemaMismatchPolicy: rules.SchemaIgnoreExtraCols,
					},
				},
			},
		},
	}

	agentSrc := newTestGraphAgent(t, dir, "src", srcDDL, cfg)
	agentTgt := newTestGraphAgent(t, dir, "tgt", tgtDDL, cfg)

	muxTgt := http.NewServeMux()
	agentTgt.RegisterDataPlaneRoutes(muxTgt)
	tsTgt := httptest.NewServer(muxTgt)
	defer tsTgt.Close()
	g.Nodes["tgt"].Endpoint = tsTgt.URL
	_ = agentSrc.Engine.HotReloadConfig(ctx, cfg)
	_ = agentTgt.Engine.HotReloadConfig(ctx, cfg)

	// Row 1: identical synced columns, extra local column on target -> MUST report 100% consistent!
	// Row 2: mismatched amount on target -> CompareEdge detects & RepairEdge heals cleanly via CAS!
	// Row 3: exists on src, intentionally deleted (tombstone) on tgt -> MERGE_KEEP_SOURCE MUST protect tombstone!
	_ = agentSrc.Engine.DB().DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{"order_id": "O1", "amount": 100.0})
	_ = agentSrc.Engine.DB().DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{"order_id": "O2", "amount": 200.0})
	_ = agentSrc.Engine.DB().DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{"order_id": "O3", "amount": 300.0})

	_ = agentTgt.Engine.DB().DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{"order_id": "O1", "amount": 100.0, "local_extra": "ignore-me"})
	_ = agentTgt.Engine.DB().DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{"order_id": "O2", "amount": 999.0, "local_extra": "keep-extra"})
	// Record deletion tombstone for O3 on target
	_ = agentTgt.Engine.DB().UpsertRowMeta(ctx, &conflict.RowMeta{
		TableName: "biz_orders", PKValue: "O3", LastHLC: agentTgt.Engine.Clock().Now(), LastOriginNode: "tgt",
		ColStamps: map[string]conflict.ColStamp{
			conflict.DeletedMetaSentinel: {HLC: agentTgt.Engine.Clock().Now(), OriginNode: "tgt"},
		},
	})

	rep, err := agentSrc.CompareEdge(ctx, "e-wild", "biz_orders")
	if err != nil {
		t.Fatalf("CompareEdge wildcard non-id PK failed: %v", err)
	}
	if rep.Consistent || len(rep.MismatchedRows) != 1 || len(rep.MissingOnTarget) != 1 {
		t.Fatalf("expected 1 mismatch (O2) and 1 missing (O3), O1 ignored extra col; got %+v", rep)
	}

	_, bd, err := agentSrc.RepairEdge(ctx, "e-wild", "biz_orders", model.RepairModeMergeKeepSource)
	if err != nil {
		t.Fatalf("RepairEdge MERGE_KEEP_SOURCE failed: %v", err)
	}
	if bd.AppliedCount != 1 || bd.TombstoneProtectedCount != 1 {
		t.Fatalf("expected AppliedCount=1 (O2) and TombstoneProtectedCount=1 (O3), got %+v", bd)
	}
	o2, _ := agentTgt.Engine.DB().GetRowByPK(ctx, "biz_orders", "order_id", "O2")
	if o2 == nil || o2["amount"] != 200.0 {
		t.Fatalf("expected O2 repaired to 200.0, got %+v", o2)
	}
	o3, _ := agentTgt.Engine.DB().GetRowByPK(ctx, "biz_orders", "order_id", "O3")
	if o3 != nil {
		t.Fatalf("tombstone O3 MUST NOT be resurrected in MERGE_KEEP_SOURCE, got %+v", o3)
	}
}
