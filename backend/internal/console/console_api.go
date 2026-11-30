package console

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/cluster"
	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/topology"
)

// Server exposes the TreeSync Control Plane REST API and Prometheus /metrics endpoint.
// Frontend UI is deployed independently (e.g. via Ferry static/Nginx deployment) and talks to this API.
type Server struct {
	mgr *cluster.Manager
}

// NewServer creates a pure API Control Plane server.
func NewServer(mgr *cluster.Manager) *Server {
	return &Server{mgr: mgr}
}

// Handler returns the root HTTP handler with CORS and API routing configured.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	// Service Info & Observability
	mux.HandleFunc("GET /{$}", s.handleRoot)
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /metrics", s.handleMetrics)

	// Overview & Topology
	mux.HandleFunc("GET /api/v1/cluster/overview", s.handleOverview)
	mux.HandleFunc("GET /api/v1/topology/nodes", s.handleListNodes)
	mux.HandleFunc("POST /api/v1/topology/nodes", s.handleAddNode)
	mux.HandleFunc("PUT /api/v1/topology/nodes/{id}", s.handleUpdateNode)
	mux.HandleFunc("DELETE /api/v1/topology/nodes/{id}", s.handleDeleteNode)
	mux.HandleFunc("POST /api/v1/topology/nodes/{id}/toggle", s.handleToggleNode)
	mux.HandleFunc("POST /api/v1/topology/config/sync", s.handleSyncConfig)
	mux.HandleFunc("GET /api/v1/topology/network-matrix", s.handleNetworkMatrix)

	// Sync Rules & Tables
	mux.HandleFunc("GET /api/v1/rules", s.handleListRules)
	mux.HandleFunc("POST /api/v1/rules", s.handleUpsertRule)
	mux.HandleFunc("DELETE /api/v1/rules/{id}", s.handleDeleteRule)
	mux.HandleFunc("GET /api/v1/tables", s.handleListTables)

	// Sync Control & Snapshots
	mux.HandleFunc("POST /api/v1/sync/trigger", s.handleTriggerSync)
	mux.HandleFunc("POST /api/v1/sync/snapshot", s.handleTriggerSnapshot)

	// Live Multi-Node Data Workbench
	mux.HandleFunc("GET /api/v1/workbench/{nodeId}/tables/{table}/rows", s.handleWorkbenchQuery)
	mux.HandleFunc("POST /api/v1/workbench/{nodeId}/tables/{table}/rows", s.handleWorkbenchUpsert)
	mux.HandleFunc("DELETE /api/v1/workbench/{nodeId}/tables/{table}/rows/{pk}", s.handleWorkbenchDelete)
	mux.HandleFunc("POST /api/v1/workbench/simulate-conflict", s.handleSimulateConflict)
	mux.HandleFunc("POST /api/v1/workbench/inject-drift", s.handleInjectDrift)

	// Conflicts
	mux.HandleFunc("GET /api/v1/conflicts", s.handleListConflicts)
	mux.HandleFunc("POST /api/v1/conflicts/{nodeId}/{conflictId}/resolve", s.handleResolveConflict)

	// Consistency Audit & Repair (Merkle / 16-Bucket)
	mux.HandleFunc("POST /api/v1/reconcile/compare", s.handleReconcileCompare)
	mux.HandleFunc("POST /api/v1/reconcile/repair", s.handleReconcileRepair)

	// Event Ledger & DLQ
	mux.HandleFunc("GET /api/v1/events", s.handleListEvents)
	mux.HandleFunc("GET /api/v1/dlq", s.handleListDLQ)
	mux.HandleFunc("POST /api/v1/dlq/{nodeId}/{dlqId}/retry", s.handleRetryDLQ)
	mux.HandleFunc("POST /api/v1/dlq/{nodeId}/{dlqId}/dismiss", s.handleDismissDLQ)

	return withCORS(mux)
}

func withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) handleRoot(w http.ResponseWriter, _ *http.Request) {
	cfg := s.mgr.Config()
	var ver int64
	if cfg != nil {
		ver = cfg.Version
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"service":        "treesync-api",
		"mode":           "api-only",
		"status":         "ok",
		"config_version": ver,
		"endpoints": []string{
			"/healthz",
			"/metrics",
			"/api/v1/cluster/overview",
			"/api/v1/topology/nodes",
			"/api/v1/topology/config/sync",
			"/api/v1/rules",
		},
	})
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "service": "treesync", "time": time.Now().Format(time.RFC3339)})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	ov := s.mgr.Overview(r.Context())
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprintf(w, "# HELP treesync_nodes_total Total configured nodes in hierarchy\n")
	fmt.Fprintf(w, "# TYPE treesync_nodes_total gauge\n")
	fmt.Fprintf(w, "treesync_nodes_total %d\n", ov.TotalNodes)
	fmt.Fprintf(w, "# HELP treesync_nodes_online Currently online nodes\n")
	fmt.Fprintf(w, "# TYPE treesync_nodes_online gauge\n")
	fmt.Fprintf(w, "treesync_nodes_online %d\n", ov.OnlineNodes)
	fmt.Fprintf(w, "# HELP treesync_config_version Current cluster configuration version\n")
	fmt.Fprintf(w, "# TYPE treesync_config_version gauge\n")
	fmt.Fprintf(w, "treesync_config_version %d\n", ov.ConfigVersion)
	fmt.Fprintf(w, "# HELP treesync_events_applied_total Total idempotently applied sync events per node\n")
	fmt.Fprintf(w, "# TYPE treesync_events_applied_total counter\n")
	for _, n := range ov.Nodes {
		fmt.Fprintf(w, "treesync_events_applied_total{node=%q,role=%q,level=%q} %d\n", n.NodeID, n.Role, strconv.Itoa(n.Level), n.AppliedCount)
		fmt.Fprintf(w, "treesync_outbox_seq{node=%q} %d\n", n.NodeID, n.OutboxSeq)
		fmt.Fprintf(w, "treesync_conflicts_pending{node=%q} %d\n", n.NodeID, n.PendingConflicts)
		fmt.Fprintf(w, "treesync_dlq_pending{node=%q} %d\n", n.NodeID, n.PendingDLQ)
	}
}

func (s *Server) handleOverview(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.mgr.Overview(r.Context()))
}

func (s *Server) handleListNodes(w http.ResponseWriter, _ *http.Request) {
	cfg := s.mgr.Config()
	writeJSON(w, http.StatusOK, map[string]any{
		"version": cfg.Version,
		"nodes":   cfg.Topology.AllSorted(),
	})
}

func (s *Server) handleAddNode(w http.ResponseWriter, r *http.Request) {
	var node topology.Node
	if err := json.NewDecoder(r.Body).Decode(&node); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	created, err := s.mgr.AddNode(r.Context(), &node)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusCreated, created)
}

func (s *Server) handleUpdateNode(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var patch topology.Node
	if err := json.NewDecoder(r.Body).Decode(&patch); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	updated, err := s.mgr.UpdateNode(r.Context(), id, &patch)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleDeleteNode(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := s.mgr.DeleteNode(r.Context(), id); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"deleted": id})
}

func (s *Server) handleToggleNode(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var body struct {
		Online bool `json:"online"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if err := s.mgr.ToggleNodeOnline(r.Context(), id, body.Online); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	// Run a sync wave immediately so failover or recovery takes effect seamlessly
	s.mgr.TriggerFullSync(r.Context(), 2)
	writeJSON(w, http.StatusOK, map[string]any{"node_id": id, "online": body.Online})
}

func (s *Server) handleSyncConfig(w http.ResponseWriter, r *http.Request) {
	ver, errs := s.mgr.PropagateConfig(r.Context())
	writeJSON(w, http.StatusOK, map[string]any{
		"status":         "synced",
		"config_version": ver,
		"errors":         errs,
	})
}

func (s *Server) handleNetworkMatrix(w http.ResponseWriter, _ *http.Request) {
	cfg := s.mgr.Config()
	nodes := cfg.Topology.AllSorted()
	type cell struct {
		FromID         string `json:"from_id"`
		ToID           string `json:"to_id"`
		Allowed        bool   `json:"allowed"`
		RequireBastion bool   `json:"require_bastion"`
		Reason         string `json:"reason"`
	}
	var matrix []cell
	for _, a := range nodes {
		for _, b := range nodes {
			dec := cfg.Topology.CheckAsymmetricNetworkPolicy(a.ID, b.ID)
			matrix = append(matrix, cell{
				FromID:         a.ID,
				ToID:           b.ID,
				Allowed:        dec.Allowed,
				RequireBastion: dec.RequireBastion,
				Reason:         dec.Reason,
			})
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"nodes": nodes, "matrix": matrix})
}

func (s *Server) handleListRules(w http.ResponseWriter, _ *http.Request) {
	cfg := s.mgr.Config()
	writeJSON(w, http.StatusOK, map[string]any{
		"version": cfg.Version,
		"rules":   cfg.Rules,
	})
}

func (s *Server) handleUpsertRule(w http.ResponseWriter, r *http.Request) {
	var rule rules.SyncRule
	if err := json.NewDecoder(r.Body).Decode(&rule); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	saved, err := s.mgr.UpsertRule(r.Context(), &rule)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleDeleteRule(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := s.mgr.DeleteRule(r.Context(), id); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"deleted": id})
}

func (s *Server) handleListTables(w http.ResponseWriter, r *http.Request) {
	root := s.mgr.RootAgent()
	if root == nil {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("root agent unavailable"))
		return
	}
	tables, err := root.Engine.DB().ListTables(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	type tableMeta struct {
		Name    string   `json:"name"`
		Columns []string `json:"columns"`
	}
	out := make([]tableMeta, 0, len(tables))
	for _, t := range tables {
		cols, _ := root.Engine.DB().GetTableColumns(r.Context(), t)
		out = append(out, tableMeta{Name: t, Columns: cols})
	}
	writeJSON(w, http.StatusOK, map[string]any{"tables": out})
}

func (s *Server) handleTriggerSync(w http.ResponseWriter, r *http.Request) {
	s.mgr.TriggerFullSync(r.Context(), 3)
	writeJSON(w, http.StatusOK, map[string]any{"status": "synced", "overview": s.mgr.Overview(r.Context())})
}

func (s *Server) handleTriggerSnapshot(w http.ResponseWriter, r *http.Request) {
	var body struct {
		TableName    string `json:"table_name"`
		SourceNodeID string `json:"source_node_id"`
		TargetNodeID string `json:"target_node_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if body.SourceNodeID == "" {
		body.SourceNodeID = "group-hq"
	}
	n, err := s.mgr.BootstrapSnapshot(r.Context(), body.TableName, body.SourceNodeID, body.TargetNodeID)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"applied_rows": n, "table_name": body.TableName, "target_node_id": body.TargetNodeID})
}

func (s *Server) handleWorkbenchQuery(w http.ResponseWriter, r *http.Request) {
	nodeID := r.PathValue("nodeId")
	table := r.PathValue("table")
	if agent, ok := s.mgr.GetAgent(nodeID); ok {
		pkCol := "id"
		if rule, exists := agent.Engine.GetRule(table); exists {
			pkCol = rule.PrimaryKey
		} else if cols, err := agent.Engine.DB().GetTableColumns(r.Context(), table); err == nil && len(cols) > 0 {
			pkCol = cols[0]
		}
		cols, _ := agent.Engine.DB().GetTableColumns(r.Context(), table)
		rows, err := agent.Engine.DB().QueryRows(r.Context(), table, pkCol, "", 500)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		if rows == nil {
			rows = []map[string]any{}
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"node_id": nodeID,
			"table":   table,
			"pk_col":  pkCol,
			"columns": cols,
			"rows":    rows,
		})
		return
	}
	// Remote multi-server federation: proxy authenticated query to target node
	root := s.mgr.RootAgent()
	cfg := s.mgr.Config()
	tgt, ok := cfg.Topology.Get(nodeID)
	if !ok || root == nil {
		writeErr(w, http.StatusNotFound, fmt.Errorf("node %q not found", nodeID))
		return
	}
	me, _ := cfg.Topology.Get(root.Engine.NodeID())
	resp, err := root.Client.FetchRemoteTableRows(r.Context(), cfg.Topology, tgt, me, table)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleWorkbenchUpsert(w http.ResponseWriter, r *http.Request) {
	nodeID := r.PathValue("nodeId")
	table := r.PathValue("table")
	var row map[string]any
	if err := json.NewDecoder(r.Body).Decode(&row); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if agent, ok := s.mgr.GetAgent(nodeID); ok {
		pkCol := "id"
		if rule, exists := agent.Engine.GetRule(table); exists {
			pkCol = rule.PrimaryKey
		} else if cols, err := agent.Engine.DB().GetTableColumns(r.Context(), table); err == nil && len(cols) > 0 {
			pkCol = cols[0]
		}
		if err := agent.Engine.DB().DirectUpsertRow(r.Context(), table, pkCol, row); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		_, _ = agent.Engine.CaptureLocalChanges(r.Context(), 50)
		if r.URL.Query().Get("sync") != "false" {
			s.mgr.TriggerFullSync(r.Context(), 2)
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "saved", "node_id": nodeID, "table": table})
		return
	}
	root := s.mgr.RootAgent()
	cfg := s.mgr.Config()
	tgt, ok := cfg.Topology.Get(nodeID)
	if !ok || root == nil {
		writeErr(w, http.StatusNotFound, fmt.Errorf("node %q not found", nodeID))
		return
	}
	me, _ := cfg.Topology.Get(root.Engine.NodeID())
	if err := root.Client.UpsertRemoteTableRow(r.Context(), cfg.Topology, tgt, me, table, row); err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	if r.URL.Query().Get("sync") != "false" {
		s.mgr.TriggerFullSync(r.Context(), 2)
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "saved", "node_id": nodeID, "table": table})
}

func (s *Server) handleWorkbenchDelete(w http.ResponseWriter, r *http.Request) {
	nodeID := r.PathValue("nodeId")
	table := r.PathValue("table")
	pk := r.PathValue("pk")
	if agent, ok := s.mgr.GetAgent(nodeID); ok {
		pkCol := "id"
		if rule, exists := agent.Engine.GetRule(table); exists {
			pkCol = rule.PrimaryKey
		} else if cols, err := agent.Engine.DB().GetTableColumns(r.Context(), table); err == nil && len(cols) > 0 {
			pkCol = cols[0]
		}
		if err := agent.Engine.DB().DirectDeleteRow(r.Context(), table, pkCol, pk); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		_, _ = agent.Engine.CaptureLocalChanges(r.Context(), 50)
		if r.URL.Query().Get("sync") != "false" {
			s.mgr.TriggerFullSync(r.Context(), 2)
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "deleted", "pk": pk})
		return
	}
	root := s.mgr.RootAgent()
	cfg := s.mgr.Config()
	tgt, ok := cfg.Topology.Get(nodeID)
	if !ok || root == nil {
		writeErr(w, http.StatusNotFound, fmt.Errorf("node %q not found", nodeID))
		return
	}
	me, _ := cfg.Topology.Get(root.Engine.NodeID())
	if err := root.Client.DeleteRemoteTableRow(r.Context(), cfg.Topology, tgt, me, table, pk); err != nil {
		writeErr(w, http.StatusBadGateway, err)
		return
	}
	if r.URL.Query().Get("sync") != "false" {
		s.mgr.TriggerFullSync(r.Context(), 2)
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "deleted", "pk": pk})
}

// handleSimulateConflict simulates concurrent disconnected edits on Group and Station-E1
// to showcase either FIELD_MERGE (on biz_work_orders) or MANUAL_REVIEW (on biz_finance_audit).
func (s *Server) handleSimulateConflict(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Scenario string `json:"scenario"` // "manual_finance" | "field_merge_order"
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	if body.Scenario == "" {
		body.Scenario = "manual_finance"
	}

	groupAgent, okG := s.mgr.GetAgent("group-hq")
	stAgent, okS := s.mgr.GetAgent("station-e1")
	if !okG || !okS {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("requires group-hq and station-e1"))
		return
	}

	ctx := r.Context()
	// Temporarily pause station-e1 to create genuine concurrent edits while partitioned
	_ = s.mgr.ToggleNodeOnline(ctx, "station-e1", false)

	switch body.Scenario {
	case "field_merge_order":
		// Group changes status='APPROVED', Station changes notes='现场已复核完毕' concurrently!
		gRow, _ := groupAgent.Engine.DB().GetRowByPK(ctx, "biz_work_orders", "order_id", "WO-E1-1001")
		sRow, _ := stAgent.Engine.DB().GetRowByPK(ctx, "biz_work_orders", "order_id", "WO-E1-1001")
		if gRow != nil && sRow != nil {
			gRow["status"] = "APPROVED"
			gRow["updated_by"] = "group-hq"
			_ = groupAgent.Engine.DB().DirectUpsertRow(ctx, "biz_work_orders", "order_id", gRow)
			_, _ = groupAgent.Engine.CaptureLocalChanges(ctx, 50)

			sRow["notes"] = "现场已完成双人复核（离线期间修改）"
			sRow["updated_by"] = "station-e1"
			_ = stAgent.Engine.DB().DirectUpsertRow(ctx, "biz_work_orders", "order_id", sRow)
			_, _ = stAgent.Engine.CaptureLocalChanges(ctx, 50)
		}
	default:
		// MANUAL_REVIEW on biz_finance_audit: Group sets amount=11800, Station sets amount=13200 concurrently!
		gRow, _ := groupAgent.Engine.DB().GetRowByPK(ctx, "biz_finance_audit", "audit_id", "FIN-E1-01")
		sRow, _ := stAgent.Engine.DB().GetRowByPK(ctx, "biz_finance_audit", "audit_id", "FIN-E1-01")
		if gRow != nil && sRow != nil {
			gRow["amount"] = 11800.0
			gRow["approval_state"] = "GROUP_ADJUSTED"
			gRow["remark"] = "集团财务核减至 11800 元"
			_ = groupAgent.Engine.DB().DirectUpsertRow(ctx, "biz_finance_audit", "audit_id", gRow)
			_, _ = groupAgent.Engine.CaptureLocalChanges(ctx, 50)

			sRow["amount"] = 13200.0
			sRow["approval_state"] = "STATION_REVISED"
			sRow["remark"] = "站级补录运费调整至 13200 元"
			_ = stAgent.Engine.DB().DirectUpsertRow(ctx, "biz_finance_audit", "audit_id", sRow)
			_, _ = stAgent.Engine.CaptureLocalChanges(ctx, 50)
		}
	}

	// Bring station-e1 back online and run full sync to trigger conflict detection!
	_ = s.mgr.ToggleNodeOnline(ctx, "station-e1", true)
	s.mgr.TriggerFullSync(ctx, 3)

	writeJSON(w, http.StatusOK, map[string]any{
		"status":    "simulated",
		"scenario":  body.Scenario,
		"conflicts": s.mgr.ListAllConflicts(ctx, "ALL"),
	})
}

// handleInjectDrift simulates silent DB drift (e.g., an old backup restore bypassing CDC) on targetNode
// so operators can demonstrate Merkle 16-Bucket Consistency Audit & One-Click Repair.
func (s *Server) handleInjectDrift(w http.ResponseWriter, r *http.Request) {
	var body struct {
		TargetNodeID string `json:"target_node_id"`
		TableName    string `json:"table_name"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	if body.TargetNodeID == "" {
		body.TargetNodeID = "station-e1"
	}
	if body.TableName == "" {
		body.TableName = "biz_work_orders"
	}

	agent, ok := s.mgr.GetAgent(body.TargetNodeID)
	if !ok {
		writeErr(w, http.StatusNotFound, fmt.Errorf("node %q not found", body.TargetNodeID))
		return
	}
	rule, ok := agent.Engine.GetRule(body.TableName)
	if !ok {
		writeErr(w, http.StatusNotFound, fmt.Errorf("rule for %q not found", body.TableName))
		return
	}

	ctx := r.Context()
	rows, err := agent.Engine.DB().QueryRows(ctx, body.TableName, rule.PrimaryKey, "", 10)
	if err != nil || len(rows) == 0 {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("no rows on %s.%s to tamper", body.TargetNodeID, body.TableName))
		return
	}
	// Mutate first synced row silently using loop-suppressed ApplyRemoteEventTx so CDC does not emit it!
	var targetRow map[string]any
	for _, rw := range rows {
		if rule.MatchesRow(rw) {
			targetRow = rw
			break
		}
	}
	if targetRow == nil {
		targetRow = rows[0]
	}
	pk := fmt.Sprint(targetRow[rule.PrimaryKey])
	tampered := make(map[string]any, len(targetRow))
	for k, v := range targetRow {
		tampered[k] = v
	}
	if _, ok := tampered["notes"]; ok {
		tampered["notes"] = "[DRIFT] 模拟底层异常篡改/旧备份覆盖"
	} else if _, ok := tampered["remark"]; ok {
		tampered["remark"] = "[DRIFT] 模拟底层异常篡改"
	} else if _, ok := tampered["dict_value"]; ok {
		tampered["dict_value"] = "[DRIFT] 异常值"
	}

	fakeEvt := model.SyncEvent{
		EventID:      "drift-inject-" + uuid.NewString(),
		TableName:    body.TableName,
		Op:           model.OpUpdate,
		PKColumn:     rule.PrimaryKey,
		PKValue:      pk,
		OriginNodeID: "silent-drift",
		HLC:          agent.Engine.Clock().Now(),
	}
	_, err = agent.Engine.DB().ApplyRemoteEventTx(ctx, fakeEvt, string(conflict.ActionApplyRemote), tampered, nil)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":         "drift_injected",
		"target_node_id": body.TargetNodeID,
		"table_name":     body.TableName,
		"pk_value":       pk,
	})
}

func (s *Server) handleListConflicts(w http.ResponseWriter, r *http.Request) {
	status := r.URL.Query().Get("status")
	writeJSON(w, http.StatusOK, map[string]any{
		"conflicts": s.mgr.ListAllConflicts(r.Context(), status),
	})
}

func (s *Server) handleResolveConflict(w http.ResponseWriter, r *http.Request) {
	nodeID := r.PathValue("nodeId")
	conflictID := r.PathValue("conflictId")
	var body struct {
		Choice     string         `json:"choice"` // KEEP_LOCAL | ACCEPT_REMOTE | CUSTOM_MERGE
		CustomData map[string]any `json:"custom_data,omitempty"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	evt, err := s.mgr.ResolveConflict(r.Context(), nodeID, conflictID, body.Choice, body.CustomData)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	// Propagate authoritative resolution across the entire tree immediately
	s.mgr.TriggerFullSync(r.Context(), 3)
	writeJSON(w, http.StatusOK, map[string]any{"status": "resolved", "event": evt})
}

func (s *Server) handleReconcileCompare(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SourceNodeID string `json:"source_node_id"`
		TargetNodeID string `json:"target_node_id"`
		TableName    string `json:"table_name"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if body.SourceNodeID == "" {
		body.SourceNodeID = "group-hq"
	}
	srcAgent, ok := s.mgr.GetAgent(body.SourceNodeID)
	if !ok {
		writeErr(w, http.StatusNotFound, fmt.Errorf("source node %q not found", body.SourceNodeID))
		return
	}
	cfg := s.mgr.Config()
	tgtNode, ok := cfg.Topology.Get(body.TargetNodeID)
	if !ok {
		writeErr(w, http.StatusNotFound, fmt.Errorf("target node %q not found", body.TargetNodeID))
		return
	}
	report, err := srcAgent.CompareWithTarget(r.Context(), body.TableName, tgtNode)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, report)
}

func (s *Server) handleReconcileRepair(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SourceNodeID string `json:"source_node_id"`
		TargetNodeID string `json:"target_node_id"`
		TableName    string `json:"table_name"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if body.SourceNodeID == "" {
		body.SourceNodeID = "group-hq"
	}
	srcAgent, ok := s.mgr.GetAgent(body.SourceNodeID)
	if !ok {
		writeErr(w, http.StatusNotFound, fmt.Errorf("source node %q not found", body.SourceNodeID))
		return
	}
	cfg := s.mgr.Config()
	tgtNode, ok := cfg.Topology.Get(body.TargetNodeID)
	if !ok {
		writeErr(w, http.StatusNotFound, fmt.Errorf("target node %q not found", body.TargetNodeID))
		return
	}
	report, repaired, err := srcAgent.RepairTarget(r.Context(), body.TableName, tgtNode)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"repaired_count": repaired,
		"report":         report,
	})
}

func (s *Server) handleListEvents(w http.ResponseWriter, r *http.Request) {
	nodeID := r.URL.Query().Get("node_id")
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 {
		limit = 80
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"events": s.mgr.ListAllEvents(r.Context(), nodeID, limit),
	})
}

func (s *Server) handleListDLQ(w http.ResponseWriter, r *http.Request) {
	status := r.URL.Query().Get("status")
	writeJSON(w, http.StatusOK, map[string]any{
		"items": s.mgr.ListAllDLQ(r.Context(), status),
	})
}

func (s *Server) handleRetryDLQ(w http.ResponseWriter, r *http.Request) {
	nodeID := r.PathValue("nodeId")
	dlqID := r.PathValue("dlqId")
	if err := s.mgr.RetryDLQ(r.Context(), nodeID, dlqID); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "retried", "dlq_id": dlqID})
}

func (s *Server) handleDismissDLQ(w http.ResponseWriter, r *http.Request) {
	nodeID := r.PathValue("nodeId")
	dlqID := r.PathValue("dlqId")
	if err := s.mgr.DismissDLQ(r.Context(), nodeID, dlqID); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "dismissed", "dlq_id": dlqID})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]string{"error": err.Error()})
}

// ListenAndServe starts the console HTTP server and blocks until context cancellation.
func (s *Server) ListenAndServe(ctx context.Context, addr string) error {
	srv := &http.Server{
		Addr:              addr,
		Handler:           s.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = srv.Shutdown(shutCtx)
		cancel()
	}()
	err := srv.ListenAndServe()
	if err == http.ErrServerClosed {
		return nil
	}
	return err
}
