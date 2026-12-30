package console

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/cluster"
	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/reconcile"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
	"github.com/treesync/treesync/internal/version"
)

const defaultControlPlaneMaxBodyBytes int64 = 4 * 1024 * 1024

// ServerOptions configures security, account authentication, RBAC, CORS, and TLS settings for the Control Plane API.
// By default, account-based authentication backed by the sidecar database is enabled.
type ServerOptions struct {
	DisableAuth                    bool
	DefaultAdminUsername           string
	DefaultAdminPassword           string
	DefaultAdminMustChangePassword *bool
	SessionTTL                     time.Duration
	MetricsToken                   string
	AllowedOrigins                 []string
	EnableDemoEndpoints            bool
	MaxBodyBytes                   int64
	TLSConfig                      *tls.Config
}

// Server exposes the TreeSync Control Plane REST API and Prometheus /metrics endpoint.
// Frontend UI is deployed independently (e.g. via Ferry static/Nginx deployment) and talks to this API.
type Server struct {
	mgr   *cluster.Manager
	opts  ServerOptions
	store storage.AuthStore

	adminSeedMu  sync.Mutex
	adminChecked bool
	adminSeeded  bool

	tablesCacheMu sync.RWMutex
	tablesCache   []storage.TableSummary
	tablesCacheAt time.Time
	auditReports  auditReportCache

	loginLimitMu     sync.Mutex
	loginAttempts    map[string][]time.Time
	loginLastPruneAt time.Time
	sessionPruneAt   time.Time
	loginUserLocks   [64]sync.Mutex
}

func (s *Server) invalidateTablesCache() {
	s.tablesCacheMu.Lock()
	s.tablesCache = nil
	s.tablesCacheAt = time.Time{}
	s.tablesCacheMu.Unlock()
}

// NewServer creates an internal/test Control Plane server with authentication bypassed and demo endpoints enabled.
// Production `serve` and `demo` entrypoints use NewServerWithOptions with sidecar account authentication enabled.
func NewServer(mgr *cluster.Manager) *Server {
	return NewServerWithOptions(mgr, ServerOptions{
		DisableAuth:         true,
		EnableDemoEndpoints: true,
		MaxBodyBytes:        defaultControlPlaneMaxBodyBytes,
	})
}

// NewServerWithOptions creates a Control Plane server with sidecar DB account auth, RBAC, CORS, TLS, and production gating.
func NewServerWithOptions(mgr *cluster.Manager, opts ServerOptions) *Server {
	if opts.MaxBodyBytes <= 0 {
		opts.MaxBodyBytes = defaultControlPlaneMaxBodyBytes
	}
	opts.DefaultAdminUsername = strings.TrimSpace(opts.DefaultAdminUsername)
	opts.MetricsToken = strings.TrimSpace(opts.MetricsToken)
	s := &Server{mgr: mgr, opts: opts}
	if mgr != nil {
		if root := mgr.RootAgent(); root != nil && root.Engine != nil {
			s.store = storage.NewAuthStore(root.Engine.DB())
			if !opts.DisableAuth && root.IsLeader() {
				seedCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				if fencedCtx, leader := root.LeaderWriteContext(seedCtx); leader {
					if err := s.ensureDefaultAdminSeeded(fencedCtx); err != nil {
						log.Printf("[TreeSync Auth] WARN: initial default admin seeding deferred: %v", err)
					}
				}
				cancel()
			}
		}
	}
	return s
}

// Handler returns the root HTTP handler with recovery, CORS, body-size guard, audit log, account RBAC auth, and API routing.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	// Service Info, Account Auth & Observability
	mux.HandleFunc("GET /{$}", s.handleRoot)
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /readyz", s.handleReadyz)
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	mux.HandleFunc("GET /api/v1/auth/status", s.handleAuthStatus)
	mux.HandleFunc("POST /api/v1/auth/login", s.handleLogin)
	mux.HandleFunc("POST /api/v1/auth/logout", s.handleLogout)
	mux.HandleFunc("POST /api/v1/auth/change-password", s.handleChangePassword)

	// Admin-Only User & Role Management (sidecar DB backed)
	mux.HandleFunc("GET /api/v1/users", s.handleListUsers)
	mux.HandleFunc("POST /api/v1/users", s.handleCreateUser)
	mux.HandleFunc("PATCH /api/v1/users/{id}", s.handleUpdateUser)
	mux.HandleFunc("POST /api/v1/users/{id}/reset-password", s.handleResetUserPassword)
	mux.HandleFunc("POST /api/v1/users/{id}/unlock", s.handleUnlockUser)
	mux.HandleFunc("DELETE /api/v1/users/{id}", s.handleDeleteUser)

	// Overview, Runtime Diagnostics & Topology
	mux.HandleFunc("GET /api/v1/cluster/overview", s.handleOverview)
	s.registerGraphRoutes(mux)
	mux.HandleFunc("GET /api/v1/cluster/runtime", s.handleClusterRuntime)
	mux.HandleFunc("GET /api/v1/cluster/gaps", s.handleListHistoryGaps)
	mux.HandleFunc("GET /api/v1/cluster/gaps/jobs", s.handleListGapRecoveryJobs)
	mux.HandleFunc("POST /api/v1/cluster/gaps/{nodeId}/{gapId}/resolve", s.handleResolveHistoryGap)
	mux.HandleFunc("POST /api/v1/cluster/gaps/{nodeId}/{gapId}/rebuild", s.handleRebuildHistoryGap)
	mux.HandleFunc("POST /api/v1/gc/run", s.handleRunGC)
	mux.HandleFunc("GET /api/v1/topology/nodes", s.handleListNodes)
	mux.HandleFunc("POST /api/v1/topology/nodes", s.handleAddNode)
	mux.HandleFunc("PUT /api/v1/topology/nodes/{id}", s.handleUpdateNode)
	mux.HandleFunc("DELETE /api/v1/topology/nodes/{id}", s.handleDeleteNode)
	mux.HandleFunc("POST /api/v1/topology/nodes/{id}/toggle", s.handleToggleNode)
	mux.HandleFunc("POST /api/v1/topology/nodes/{id}/probe", s.handleProbeNode)
	mux.HandleFunc("POST /api/v1/topology/config/sync", s.handleSyncConfig)
	mux.HandleFunc("GET /api/v1/topology/config/publish-status", s.handleConfigPublishStatus)
	mux.HandleFunc("GET /api/v1/topology/network-matrix", s.handleNetworkMatrix)

	// Sync Rules & Tables
	mux.HandleFunc("GET /api/v1/rules", s.handleListRules)
	mux.HandleFunc("POST /api/v1/rules/preview", s.handlePreviewRule)
	mux.HandleFunc("POST /api/v1/rules", s.handleUpsertRule)
	mux.HandleFunc("DELETE /api/v1/rules/{id}", s.handleDeleteRule)
	mux.HandleFunc("GET /api/v1/tables", s.handleListTables)

	// Sync Control, Snapshots & Whole-DB Bootstrap / Schema Discovery
	mux.HandleFunc("POST /api/v1/sync/trigger", s.handleTriggerSync)
	mux.HandleFunc("POST /api/v1/sync/snapshot", s.handleTriggerSnapshot)
	mux.HandleFunc("POST /api/v1/sync/bootstrap-preview", s.handleBootstrapPreview)
	mux.HandleFunc("POST /api/v1/sync/bootstrap-db", s.handleBootstrapWholeDB)
	mux.HandleFunc("POST /api/v1/schema/discover", s.handleDiscoverSchema)

	// Live Multi-Node Data Workbench
	mux.HandleFunc("GET /api/v1/workbench/{nodeId}/tables/{table}/rows", s.handleWorkbenchQuery)
	mux.HandleFunc("GET /api/v1/workbench/{nodeId}/tables/{table}/rows/{pk}", s.handleWorkbenchGetRow)
	mux.HandleFunc("POST /api/v1/workbench/{nodeId}/tables/{table}/rows", s.handleWorkbenchUpsert)
	mux.HandleFunc("DELETE /api/v1/workbench/{nodeId}/tables/{table}/rows/{pk}", s.handleWorkbenchDelete)
	mux.HandleFunc("POST /api/v1/workbench/simulate-conflict", s.handleSimulateConflict)
	mux.HandleFunc("POST /api/v1/workbench/inject-drift", s.handleInjectDrift)
	mux.HandleFunc("POST /api/v1/ownership/assign", s.handleAssignRowOwner)

	// Conflicts
	mux.HandleFunc("GET /api/v1/conflicts", s.handleListConflicts)
	mux.HandleFunc("POST /api/v1/conflicts/{nodeId}/{conflictId}/resolve", s.handleResolveConflict)

	// Consistency Audit & Repair (Merkle / 16-Bucket — single table & whole-DB)
	mux.HandleFunc("POST /api/v1/reconcile/compare", s.handleReconcileCompare)
	mux.HandleFunc("POST /api/v1/reconcile/repair", s.handleReconcileRepair)
	mux.HandleFunc("POST /api/v1/reconcile/compare-db", s.handleReconcileCompareDB)
	mux.HandleFunc("POST /api/v1/reconcile/repair-db", s.handleReconcileRepairDB)
	mux.HandleFunc("GET "+auditReportPath+"{id}", s.handleAuditReportDetails)
	mux.HandleFunc("GET "+auditReportPath+"{id}/rows/{row}", s.handleAuditReportDetails)
	mux.HandleFunc("DELETE "+auditReportPath+"{id}", s.handleDiscardAuditReport)

	// Event Ledger & DLQ
	mux.HandleFunc("GET /api/v1/events", s.handleListEvents)
	mux.HandleFunc("GET /api/v1/events/{nodeId}/{eventId}", s.handleGetEventDetail)
	mux.HandleFunc("GET /api/v1/dlq", s.handleListDLQ)
	mux.HandleFunc("GET /api/v1/dlq/{nodeId}/{dlqId}", s.handleGetDLQDetail)
	mux.HandleFunc("POST /api/v1/dlq/retry-all", s.handleRetryAllDLQ)
	mux.HandleFunc("POST /api/v1/dlq/{nodeId}/{dlqId}/retry", s.handleRetryDLQ)
	mux.HandleFunc("POST /api/v1/dlq/{nodeId}/{dlqId}/dismiss", s.handleDismissDLQ)

	return withRecovery(s.withSecurityHeaders(s.withCORS(s.withMaxBody(s.withAuditLog(s.withAuth(s.withLeaderGuard(mux)))))))
}

func (s *Server) withSecurityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Referrer-Policy", "no-referrer")
		if strings.HasPrefix(r.URL.Path, "/api/v1/") || r.URL.Path == "/metrics" {
			w.Header().Set("Cache-Control", "no-store")
		}
		next.ServeHTTP(w, r)
	})
}

func withRecovery(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				log.Printf("[TreeSync ControlPlane] recovered panic on %s %s: %v\n%s", r.Method, r.URL.Path, rec, string(debug.Stack()))
				http.Error(w, "internal server error", http.StatusInternalServerError)
			}
		}()
		next.ServeHTTP(w, r)
	})
}

func (s *Server) withMaxBody(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body != nil && s.opts.MaxBodyBytes > 0 {
			r.Body = http.MaxBytesReader(w, r.Body, s.opts.MaxBodyBytes)
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if len(s.opts.AllowedOrigins) == 0 {
			w.Header().Set("Access-Control-Allow-Origin", "*")
		} else if origin != "" {
			allowed := false
			for _, o := range s.opts.AllowedOrigins {
				if o == "*" || strings.EqualFold(strings.TrimRight(o, "/"), strings.TrimRight(origin, "/")) {
					allowed = true
					break
				}
			}
			if allowed {
				w.Header().Set("Access-Control-Allow-Origin", origin)
				w.Header().Set("Vary", "Origin")
			}
		}
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-TreeSync-Token")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

type auditStatusWriter struct {
	http.ResponseWriter
	status int
}

func (w *auditStatusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *auditStatusWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func isMutatingMethod(method string) bool {
	switch method {
	case http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch:
		return true
	default:
		return false
	}
}

func (s *Server) withAuditLog(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !isMutatingMethod(r.Method) || !strings.HasPrefix(r.URL.Path, "/api/v1/") {
			next.ServeHTTP(w, r)
			return
		}
		start := time.Now()
		ident := &auditIdentity{Username: "anonymous", Role: "anonymous"}
		r = r.WithContext(context.WithValue(r.Context(), auditIdentityKey{}, ident))
		aw := &auditStatusWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(aw, r)
		log.Printf("[TreeSync Audit] method=%s path=%q status=%d user=%q role=%q remote=%q dur_ms=%d",
			r.Method, r.URL.Path, aw.status, ident.Username, ident.Role, r.RemoteAddr, time.Since(start).Milliseconds())
	})
}

func (s *Server) withLeaderGuard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if root := s.mgr.RootAgent(); root != nil && isMutatingMethod(r.Method) && strings.HasPrefix(r.URL.Path, "/api/v1/") {
			ctx, leader := root.LeaderWriteContext(r.Context())
			if !leader {
				writeJSON(w, http.StatusServiceUnavailable, map[string]any{
					"error":   "node is warm standby (not active leader)",
					"standby": true,
				})
				return
			}
			r = r.WithContext(ctx)
		}
		next.ServeHTTP(w, r)
	})
}

func validateEndpointURL(raw string) error {
	ep := strings.TrimSpace(raw)
	if ep == "" {
		return nil
	}
	if strings.ContainsAny(ep, "?#") {
		return fmt.Errorf("endpoint %q must contain only scheme and host[:port] (no query or fragment)", raw)
	}
	u, err := url.Parse(ep)
	if err != nil {
		return fmt.Errorf("invalid endpoint URL %q: %w", raw, err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.Hostname() == "" {
		return fmt.Errorf("endpoint %q must be a valid http:// or https:// URL with host", raw)
	}
	if p := u.Port(); p != "" {
		portNum, pErr := strconv.Atoi(p)
		if pErr != nil || portNum < 1 || portNum > 65535 {
			return fmt.Errorf("endpoint %q has invalid port %q (must be 1..65535)", raw, p)
		}
	}
	if u.User != nil || u.ForceQuery || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return fmt.Errorf("endpoint %q must contain only scheme and host[:port] (no credentials, path, query, or fragment)", raw)
	}
	return nil
}

// validateBastionAPIInput forbids supplying server-local file paths via the HTTP REST API so authenticated
// callers cannot probe or exfiltrate arbitrary local filesystem paths via SSH bastion configuration.
// Operators using REST APIs must provide inline private_key_pem + host_key_fingerprint; file paths
// may only be configured directly in the server's local YAML file.
func validateBastionAPIInput(b topology.BastionConfig) error {
	if strings.TrimSpace(b.PrivateKeyPath) != "" {
		return fmt.Errorf("bastion.private_key_path cannot be set via REST API (use private_key_pem or configure local YAML)")
	}
	if strings.TrimSpace(b.KnownHostsPath) != "" {
		return fmt.Errorf("bastion.known_hosts_path cannot be set via REST API (use host_key_fingerprint or configure local YAML)")
	}
	return nil
}

func decodeOptionalJSON(r *http.Request, dst any) (bool, error) {
	if r == nil || r.Body == nil {
		return false, nil
	}
	err := json.NewDecoder(r.Body).Decode(dst)
	if errors.Is(err, io.EOF) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func writeDecodeErr(w http.ResponseWriter, err error, fallbackMsg string) {
	var maxErr *http.MaxBytesError
	if errors.As(err, &maxErr) {
		writeErr(w, http.StatusRequestEntityTooLarge, fmt.Errorf("请求体超出最大大小限制（%d 字节）", maxErr.Limit))
		return
	}
	if fallbackMsg != "" {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("%s", fallbackMsg))
		return
	}
	writeErr(w, http.StatusBadRequest, err)
}

func promLabelEscape(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('"')
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			// Prometheus 0.0.4 text format only permits \\, \", \n escapes; map CR to space.
			b.WriteByte(' ')
		default:
			b.WriteByte(s[i])
		}
	}
	b.WriteByte('"')
	return b.String()
}

func (s *Server) handleRoot(w http.ResponseWriter, _ *http.Request) {
	cfg := s.mgr.Config()
	var ver int64
	if cfg != nil {
		ver = cfg.Version
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"service":        "treesync-api",
		"version":        version.Version,
		"mode":           "api-only",
		"status":         "ok",
		"auth_required":  s.authEnabled(),
		"auth_mode":      "account",
		"config_version": ver,
		"endpoints": []string{
			"/healthz",
			"/readyz",
			"/metrics",
			"/api/v1/auth/status",
			"/api/v1/auth/login",
			"/api/v1/auth/logout",
			"/api/v1/auth/change-password",
			"/api/v1/users",
			"/api/v1/cluster/overview",
			"/api/v1/cluster/runtime",
			"/api/v1/gc/run",
			"/api/v1/topology/nodes",
			"/api/v1/topology/nodes/{id}/probe",
			"/api/v1/topology/config/sync",
			"/api/v1/rules",
			"/api/v1/rules/preview",
			"/api/v1/schema/discover",
			"/api/v1/sync/bootstrap-preview",
			"/api/v1/sync/bootstrap-db",
			"/api/v1/reconcile/compare-db",
			"/api/v1/reconcile/repair-db",
		},
	})
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "service": "treesync", "time": time.Now().Format(time.RFC3339)})
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	ready := server.NodeReadiness{Capture: model.CaptureStatus{State: "unavailable"}}
	if root := s.mgr.RootAgent(); root != nil {
		ready = root.Readiness(r.Context())
	}
	code := http.StatusOK
	if !ready.Ready {
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, struct {
		server.NodeReadiness
		Time string `json:"time"`
	}{ready, time.Now().Format(time.RFC3339)})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	cfg := s.mgr.Config()
	var ov cluster.ClusterOverview
	var gov *cluster.GraphOverview
	if cfg != nil && cfg.IsGraphMode() && cfg.Graph != nil {
		g := s.mgr.GraphOverview(r.Context())
		gov = g
		if g != nil {
			policyRestricted := 0
			for _, n := range g.Nodes {
				if n.Status == model.NodeStatusPolicyRestricted {
					policyRestricted++
				}
			}
			observable := g.TotalNodes - policyRestricted
			if observable < 0 {
				observable = 0
			}
			ov = cluster.ClusterOverview{
				Mode:                  "graph",
				ConfigVersion:         g.ConfigVersion,
				Nodes:                 g.Nodes,
				TotalOutbox:           g.TotalOutbox,
				TotalApplied:          g.TotalApplied,
				PendingConflicts:      g.PendingConflicts,
				PendingDLQ:            g.PendingDLQ,
				OpenHistoryGaps:       g.OpenHistoryGaps,
				OnlineNodes:           g.OnlineNodes,
				TotalNodes:            g.TotalNodes,
				ObservableNodes:       observable,
				PolicyRestrictedNodes: policyRestricted,
				PausedNodes:           g.PausedNodes,
				UnreachableNodes:      g.UnreachableNodes,
			}
		}
	} else {
		ov = s.mgr.Overview(r.Context())
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprintf(w, "# HELP treesync_nodes_total Total configured nodes in hierarchy\n")
	fmt.Fprintf(w, "# TYPE treesync_nodes_total gauge\n")
	fmt.Fprintf(w, "treesync_nodes_total %d\n", ov.TotalNodes)
	fmt.Fprintf(w, "# HELP treesync_nodes_online Currently online nodes from this console observer perspective\n")
	fmt.Fprintf(w, "# TYPE treesync_nodes_online gauge\n")
	fmt.Fprintf(w, "treesync_nodes_online %d\n", ov.OnlineNodes)
	fmt.Fprintf(w, "# HELP treesync_nodes_observable Configured nodes directly observable by this console under network policy\n")
	fmt.Fprintf(w, "# TYPE treesync_nodes_observable gauge\n")
	fmt.Fprintf(w, "treesync_nodes_observable %d\n", ov.ObservableNodes)
	fmt.Fprintf(w, "# HELP treesync_nodes_policy_restricted Configured nodes blocked from direct probe by asymmetric network policy\n")
	fmt.Fprintf(w, "# TYPE treesync_nodes_policy_restricted gauge\n")
	fmt.Fprintf(w, "treesync_nodes_policy_restricted %d\n", ov.PolicyRestrictedNodes)
	fmt.Fprintf(w, "# HELP treesync_nodes_unreachable Observable nodes that failed live reachability probes\n")
	fmt.Fprintf(w, "# TYPE treesync_nodes_unreachable gauge\n")
	fmt.Fprintf(w, "treesync_nodes_unreachable %d\n", ov.UnreachableNodes)
	fmt.Fprintf(w, "# HELP treesync_nodes_paused Manually paused nodes\n")
	fmt.Fprintf(w, "# TYPE treesync_nodes_paused gauge\n")
	fmt.Fprintf(w, "treesync_nodes_paused %d\n", ov.PausedNodes)
	fmt.Fprintf(w, "# HELP treesync_config_version Current cluster configuration version\n")
	fmt.Fprintf(w, "# TYPE treesync_config_version gauge\n")
	fmt.Fprintf(w, "treesync_config_version %d\n", ov.ConfigVersion)
	fmt.Fprintf(w, "# HELP treesync_events_applied_total Total idempotently applied sync events per node\n")
	fmt.Fprintf(w, "# TYPE treesync_events_applied_total counter\n")
	for _, n := range ov.Nodes {
		fmt.Fprintf(w, "treesync_events_applied_total{node=%s,role=%s,level=%s} %d\n",
			promLabelEscape(n.NodeID), promLabelEscape(n.Role), promLabelEscape(strconv.Itoa(n.Level)), n.AppliedCount)
	}
	fmt.Fprintf(w, "# HELP treesync_outbox_seq Latest outbox sequence ID per node\n")
	fmt.Fprintf(w, "# TYPE treesync_outbox_seq counter\n")
	for _, n := range ov.Nodes {
		fmt.Fprintf(w, "treesync_outbox_seq{node=%s} %d\n", promLabelEscape(n.NodeID), n.OutboxSeq)
	}
	fmt.Fprintf(w, "# HELP treesync_conflicts_pending Pending manual conflict count per node\n")
	fmt.Fprintf(w, "# TYPE treesync_conflicts_pending gauge\n")
	for _, n := range ov.Nodes {
		fmt.Fprintf(w, "treesync_conflicts_pending{node=%s} %d\n", promLabelEscape(n.NodeID), n.PendingConflicts)
	}
	fmt.Fprintf(w, "# HELP treesync_dlq_pending Pending dead-letter queue count per node\n")
	fmt.Fprintf(w, "# TYPE treesync_dlq_pending gauge\n")
	for _, n := range ov.Nodes {
		fmt.Fprintf(w, "treesync_dlq_pending{node=%s} %d\n", promLabelEscape(n.NodeID), n.PendingDLQ)
	}
	fmt.Fprintf(w, "# HELP treesync_open_history_gaps Number of unresolved durable history gaps (binlog purged / outbox force-pruned) across the cluster\n")
	fmt.Fprintf(w, "# TYPE treesync_open_history_gaps gauge\n")
	fmt.Fprintf(w, "treesync_open_history_gaps %d\n", ov.OpenHistoryGaps)
	if gov != nil {
		fmt.Fprintf(w, "# HELP treesync_graph_edges_total Total configured edges in GraphSync topology\n")
		fmt.Fprintf(w, "# TYPE treesync_graph_edges_total gauge\n")
		fmt.Fprintf(w, "treesync_graph_edges_total %d\n", gov.TotalEdges)
		fmt.Fprintf(w, "# HELP treesync_graph_edges_active Active enabled edges in GraphSync topology\n")
		fmt.Fprintf(w, "# TYPE treesync_graph_edges_active gauge\n")
		fmt.Fprintf(w, "treesync_graph_edges_active %d\n", gov.ActiveEdges)
		fmt.Fprintf(w, "# HELP treesync_graph_subgraphs_total Connected subgraph count in GraphSync topology\n")
		fmt.Fprintf(w, "# TYPE treesync_graph_subgraphs_total gauge\n")
		fmt.Fprintf(w, "treesync_graph_subgraphs_total %d\n", gov.TotalSubgraphs)
		fmt.Fprintf(w, "# HELP treesync_graph_edge_ws_connected Whether a GraphSync edge WebSocket tunnel is connected (1=up, 0=down)\n")
		fmt.Fprintf(w, "# TYPE treesync_graph_edge_ws_connected gauge\n")
		for _, ev := range gov.Edges {
			if ev.Edge == nil {
				continue
			}
			wsVal := 0
			if ev.WSConnected {
				wsVal = 1
			}
			fmt.Fprintf(w, "treesync_graph_edge_ws_connected{edge=%s,source=%s,target=%s,status=%s} %d\n",
				promLabelEscape(ev.Edge.ID), promLabelEscape(ev.Edge.SourceNodeID), promLabelEscape(ev.Edge.TargetNodeID), promLabelEscape(ev.Status), wsVal)
		}
		fmt.Fprintf(w, "# HELP treesync_graph_edge_push_cursor Latest committed outbox push cursor per GraphSync edge\n")
		fmt.Fprintf(w, "# TYPE treesync_graph_edge_push_cursor gauge\n")
		for _, ev := range gov.Edges {
			if ev.Edge != nil {
				fmt.Fprintf(w, "treesync_graph_edge_push_cursor{edge=%s} %d\n", promLabelEscape(ev.Edge.ID), ev.PushCursor)
			}
		}
	}
	fmt.Fprintf(w, "# HELP treesync_schema_extra_cols_dropped_total Cumulative missing target columns stripped under IGNORE_EXTRA_COLS per node\n")
	fmt.Fprintf(w, "# TYPE treesync_schema_extra_cols_dropped_total counter\n")
	for _, n := range ov.Nodes {
		fmt.Fprintf(w, "treesync_schema_extra_cols_dropped_total{node=%s} %d\n", promLabelEscape(n.NodeID), n.SchemaExtraColsDroppedTotal)
	}
	fmt.Fprintf(w, "# HELP treesync_raw_capture_paused_no_rules Whether trigger_outbox raw capture draining is paused because no sync rules are configured (1=paused, 0=active)\n")
	fmt.Fprintf(w, "# TYPE treesync_raw_capture_paused_no_rules gauge\n")
	for _, n := range ov.Nodes {
		pausedVal := 0
		if n.RawCapturePausedNoRules {
			pausedVal = 1
		}
		fmt.Fprintf(w, "treesync_raw_capture_paused_no_rules{node=%s} %d\n", promLabelEscape(n.NodeID), pausedVal)
	}
	fmt.Fprintf(w, "# HELP treesync_raw_capture_unmatched_discarded_total Cumulative raw capture rows discarded for tables without any configured sync rule per node\n")
	fmt.Fprintf(w, "# TYPE treesync_raw_capture_unmatched_discarded_total counter\n")
	for _, n := range ov.Nodes {
		fmt.Fprintf(w, "treesync_raw_capture_unmatched_discarded_total{node=%s} %d\n", promLabelEscape(n.NodeID), n.RawCaptureUnmatchedDiscarded)
	}
	if root := s.mgr.RootAgent(); root != nil {
		openCount := len(root.CircuitBreaker().OpenPeers())
		gcStats := root.GCStats()
		fmt.Fprintf(w, "# HELP treesync_circuit_open_peers Number of peers currently in OPEN/offline circuit breaker state\n")
		fmt.Fprintf(w, "# TYPE treesync_circuit_open_peers gauge\n")
		fmt.Fprintf(w, "treesync_circuit_open_peers %d\n", openCount)
		fmt.Fprintf(w, "# HELP treesync_reconcile_drift_total Cumulative drift detections from background Merkle watchdog\n")
		fmt.Fprintf(w, "# TYPE treesync_reconcile_drift_total counter\n")
		fmt.Fprintf(w, "treesync_reconcile_drift_total %d\n", root.ReconcileDriftTotal())
		fmt.Fprintf(w, "# HELP treesync_gc_pruned_total Cumulative sidecar rows safely pruned by bounded retention GC\n")
		fmt.Fprintf(w, "# TYPE treesync_gc_pruned_total counter\n")
		fmt.Fprintf(w, "treesync_gc_pruned_total{table=\"outbox\"} %d\n", gcStats.OutboxDeleted)
		fmt.Fprintf(w, "treesync_gc_pruned_total{table=\"applied\"} %d\n", gcStats.AppliedDeleted)
		fmt.Fprintf(w, "treesync_gc_pruned_total{table=\"conflicts\"} %d\n", gcStats.ConflictsDeleted)
		fmt.Fprintf(w, "treesync_gc_pruned_total{table=\"dlq\"} %d\n", gcStats.DLQDeleted)
		fmt.Fprintf(w, "treesync_gc_pruned_total{table=\"row_meta_tombstones\"} %d\n", gcStats.TombstonesDeleted)
		fmt.Fprintf(w, "# HELP treesync_outbox_backlog_rows Remaining _sync_outbox rows retained after the last GC pass (guards against stuck offline peers)\n")
		fmt.Fprintf(w, "# TYPE treesync_outbox_backlog_rows gauge\n")
		fmt.Fprintf(w, "treesync_outbox_backlog_rows %d\n", gcStats.OutboxBacklogRows)
		root.WriteSidecarMetrics(w)
		leaderVal := 0
		if root.IsLeader() {
			leaderVal = 1
		}
		fmt.Fprintf(w, "# HELP treesync_node_is_leader Whether this agent holds active HA leadership (1=active leader, 0=warm standby)\n")
		fmt.Fprintf(w, "# TYPE treesync_node_is_leader gauge\n")
		fmt.Fprintf(w, "treesync_node_is_leader %d\n", leaderVal)
		fmt.Fprintf(w, "# HELP treesync_ws_frames_sent_total Cumulative outbound Reverse WebSocket push frames\n")
		fmt.Fprintf(w, "# TYPE treesync_ws_frames_sent_total counter\n")
		fmt.Fprintf(w, "treesync_ws_frames_sent_total %d\n", root.Tunnel.FramesSent())
		fmt.Fprintf(w, "# HELP treesync_tunnel_dropped_events_total Cumulative WS micro-batch dropped push events (recovered by pull cursor)\n")
		fmt.Fprintf(w, "# TYPE treesync_tunnel_dropped_events_total counter\n")
		fmt.Fprintf(w, "treesync_tunnel_dropped_events_total %d\n", root.Tunnel.DroppedEvents())
		fmt.Fprintf(w, "# HELP treesync_bastion_fallback_total Cumulative parent direct-sync fallbacks during SSH bastion outages\n")
		fmt.Fprintf(w, "# TYPE treesync_bastion_fallback_total counter\n")
		fmt.Fprintf(w, "treesync_bastion_fallback_total %d\n", root.BastionFallbackTotal())

		var fencingTerm int64
		if g := root.LeaseGuard(); g != nil {
			fencingTerm = g.FencingTerm()
		}
		fmt.Fprintf(w, "# HELP treesync_ha_fencing_term Monotonic HA leader lease fencing term on root agent\n")
		fmt.Fprintf(w, "# TYPE treesync_ha_fencing_term gauge\n")
		fmt.Fprintf(w, "treesync_ha_fencing_term %d\n", fencingTerm)
		fmt.Fprintf(w, "# HELP treesync_circuit_breaker_open_peers Number of peers currently in OPEN/offline circuit breaker state\n")
		fmt.Fprintf(w, "# TYPE treesync_circuit_breaker_open_peers gauge\n")
		fmt.Fprintf(w, "treesync_circuit_breaker_open_peers %d\n", openCount)
		fmt.Fprintf(w, "# HELP treesync_ws_dedup_skipped_total Cumulative HTTP push/pull events deduplicated via active Reverse WS ACKs\n")
		fmt.Fprintf(w, "# TYPE treesync_ws_dedup_skipped_total counter\n")
		fmt.Fprintf(w, "treesync_ws_dedup_skipped_total %d\n", root.WSDedupSkippedTotal())
		if root.Engine != nil {
			ringHits, ringMisses := root.Engine.OutboxRingStats()
			fmt.Fprintf(w, "# HELP treesync_outbox_ring_hits_total Cumulative hot outbox ring cache hits (zero-DB fan-out)\n")
			fmt.Fprintf(w, "# TYPE treesync_outbox_ring_hits_total counter\n")
			fmt.Fprintf(w, "treesync_outbox_ring_hits_total %d\n", ringHits)
			fmt.Fprintf(w, "# HELP treesync_outbox_ring_misses_total Cumulative hot outbox ring cache misses (DB fallback)\n")
			fmt.Fprintf(w, "# TYPE treesync_outbox_ring_misses_total counter\n")
			fmt.Fprintf(w, "treesync_outbox_ring_misses_total %d\n", ringMisses)
			fmt.Fprintf(w, "# HELP treesync_apply_shards_in_use Concurrent DB apply shards currently executing on root agent\n")
			fmt.Fprintf(w, "# TYPE treesync_apply_shards_in_use gauge\n")
			fmt.Fprintf(w, "treesync_apply_shards_in_use %d\n", root.Engine.ApplyShardsInUse())
			if poolDB, ok := root.Engine.DB().(storage.DBPoolStatsAdapter); ok {
				st := poolDB.DBStats()
				fmt.Fprintf(w, "# HELP treesync_db_pool_open_conns Total open DB connections in root primary pool\n")
				fmt.Fprintf(w, "# TYPE treesync_db_pool_open_conns gauge\n")
				fmt.Fprintf(w, "treesync_db_pool_open_conns %d\n", st.OpenConnections)
				fmt.Fprintf(w, "# HELP treesync_db_pool_in_use_conns Active in-use DB connections in root primary pool\n")
				fmt.Fprintf(w, "# TYPE treesync_db_pool_in_use_conns gauge\n")
				fmt.Fprintf(w, "treesync_db_pool_in_use_conns %d\n", st.InUse)
				fmt.Fprintf(w, "# HELP treesync_db_pool_wait_total Cumulative waits for a free DB connection in root primary pool\n")
				fmt.Fprintf(w, "# TYPE treesync_db_pool_wait_total counter\n")
				fmt.Fprintf(w, "treesync_db_pool_wait_total %d\n", st.WaitCount)
			}
		}
	}
}

func (s *Server) handleOverview(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.mgr.Overview(r.Context()))
}

func (s *Server) handleListHistoryGaps(w http.ResponseWriter, r *http.Request) {
	nodeID := strings.TrimSpace(r.URL.Query().Get("node_id"))
	gaps := s.mgr.ListHistoryGaps(r.Context(), nodeID)
	openCount := 0
	for _, g := range gaps {
		if g.Status == model.GapStatusOpen {
			openCount++
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"gaps":       gaps,
		"open_count": openCount,
	})
}

func (s *Server) handleResolveHistoryGap(w http.ResponseWriter, r *http.Request) {
	nodeID := r.PathValue("nodeId")
	gapID := r.PathValue("gapId")
	var body struct {
		Note             string `json:"note,omitempty"`
		HistoryComplete  *bool  `json:"history_complete,omitempty"`
		ExpectedRevision *int64 `json:"expected_revision,omitempty"`
	}
	if _, err := decodeOptionalJSON(r, &body); err != nil {
		writeDecodeErr(w, err, "")
		return
	}
	if err := s.mgr.ResolveHistoryGapWithNote(r.Context(), nodeID, gapID, body.Note, body.HistoryComplete, body.ExpectedRevision); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"resolved": true,
		"node_id":  nodeID,
		"gap_id":   gapID,
	})
}

func (s *Server) handleListGapRecoveryJobs(w http.ResponseWriter, r *http.Request) {
	jobs := s.mgr.ListGapRecoveryJobs(r.Context())
	writeJSON(w, http.StatusOK, map[string]any{
		"jobs": jobs,
	})
}

func (s *Server) handleRebuildHistoryGap(w http.ResponseWriter, r *http.Request) {
	nodeID := r.PathValue("nodeId")
	gapID := r.PathValue("gapId")
	var opts cluster.GapRebuildOptions
	if _, err := decodeOptionalJSON(r, &opts); err != nil {
		writeDecodeErr(w, err, "")
		return
	}
	opCtx, cancel := context.WithTimeout(r.Context(), 30*time.Minute)
	defer cancel()
	job, err := s.mgr.RebuildHistoryGap(opCtx, nodeID, gapID, opts)
	if err != nil {
		if job != nil {
			writeJSON(w, http.StatusOK, map[string]any{
				"job":   job,
				"error": err.Error(),
			})
			return
		}
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"job": job,
	})
}

// handleClusterRuntime returns live HA leadership, circuit-breaker peers, bounded sidecar GC statistics,
// and whole-DB schema discovery telemetry for the Web Console diagnostics panel.
func (s *Server) handleClusterRuntime(w http.ResponseWriter, r *http.Request) {
	root := s.mgr.RootAgent()
	if root == nil || root.Engine == nil {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("root agent unavailable"))
		return
	}
	openPeers := root.CircuitBreaker().OpenPeers()
	if openPeers == nil {
		openPeers = []string{}
	}
	activeTables := root.Engine.ActiveSyncedTables(r.Context())
	if activeTables == nil {
		activeTables = []string{}
	}
	skippedNoPK := root.Engine.SkippedNoPKTables()
	if skippedNoPK == nil {
		skippedNoPK = []string{}
	}
	autoIncWarn := root.Engine.AutoIncWarningTables()
	if autoIncWarn == nil {
		autoIncWarn = []string{}
	}
	ringHits, ringMisses := root.Engine.OutboxRingStats()
	var fencingTerm int64
	if g := root.LeaseGuard(); g != nil {
		fencingTerm = g.FencingTerm()
	}
	resp := map[string]any{
		"version":                  version.Version,
		"node_id":                  root.Engine.NodeID(),
		"online":                   root.IsOnline(),
		"is_leader":                root.IsLeader(),
		"fencing_term":             fencingTerm,
		"open_peers":               openPeers,
		"gc_stats":                 root.GCStats(),
		"reconcile_drift_total":    root.ReconcileDriftTotal(),
		"bastion_fallback_total":   root.BastionFallbackTotal(),
		"ws_frames_sent":           root.Tunnel.FramesSent(),
		"ws_dedup_skipped_total":   root.WSDedupSkippedTotal(),
		"outbox_ring_hits":         ringHits,
		"outbox_ring_misses":       ringMisses,
		"apply_shards_in_use":      root.Engine.ApplyShardsInUse(),
		"active_synced_tables":     activeTables,
		"skipped_no_pk_tables":     skippedNoPK,
		"auto_inc_warn_tables":     autoIncWarn,
		"blocked_oversized_events": root.BlockedOversizedEvents(),
	}
	if poolDB, ok := root.Engine.DB().(storage.DBPoolStatsAdapter); ok {
		st := poolDB.DBStats()
		resp["db_pool"] = map[string]any{
			"open_conns":   st.OpenConnections,
			"in_use_conns": st.InUse,
			"idle_conns":   st.Idle,
			"wait_total":   st.WaitCount,
		}
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleRunGC manually triggers a single bounded chunked sidecar GC pass on the target (or root) node.
func (s *Server) handleRunGC(w http.ResponseWriter, r *http.Request) {
	var body struct {
		NodeID string `json:"node_id,omitempty"`
	}
	if _, err := decodeOptionalJSON(r, &body); err != nil {
		writeDecodeErr(w, err, "")
		return
	}

	agent := s.mgr.RootAgent()
	if nid := strings.TrimSpace(body.NodeID); nid != "" {
		a, ok := s.mgr.GetAgent(nid)
		if !ok {
			writeErr(w, http.StatusNotFound, fmt.Errorf("local agent %q not found on this console node", nid))
			return
		}
		agent = a
	}
	if agent == nil {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("target agent unavailable"))
		return
	}
	gcCtx, cancel := context.WithTimeout(r.Context(), 5*time.Minute)
	defer cancel()
	rep, err := agent.RunSidecarGC(gcCtx)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"node_id":    agent.Engine.NodeID(),
		"report":     rep,
		"cumulative": agent.GCStats(),
	})
}

func (s *Server) handleListNodes(w http.ResponseWriter, r *http.Request) {
	ver, nodes := s.mgr.ListNodesWithStatus(r.Context())
	writeJSON(w, http.StatusOK, map[string]any{
		"version": ver,
		"nodes":   nodes,
	})
}

func (s *Server) handleAddNode(w http.ResponseWriter, r *http.Request) {
	var node topology.Node
	if err := json.NewDecoder(r.Body).Decode(&node); err != nil {
		writeDecodeErr(w, err, "")
		return
	}
	if err := validateEndpointURL(node.Endpoint); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if err := validateBastionAPIInput(node.Bastion); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	created, pub, err := s.mgr.AddNodeWithReport(r.Context(), &node)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	type nodeCreateResp struct {
		*cluster.TopologyNodeView
		ConfigVersion   int64                      `json:"config_version,omitempty"`
		Publish         *model.ConfigPublishResult `json:"publish,omitempty"`
		PropagateErrors map[string]string          `json:"propagate_errors,omitempty"`
	}
	resp := nodeCreateResp{
		TopologyNodeView: created,
		Publish:          pub,
	}
	if pub != nil {
		resp.ConfigVersion = pub.ConfigVersion
		resp.PropagateErrors = pub.PropagateErrors
	}
	writeJSON(w, http.StatusCreated, resp)
}

func (s *Server) handleUpdateNode(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	rawBody, err := io.ReadAll(r.Body)
	if err != nil {
		writeDecodeErr(w, err, "")
		return
	}
	var rawFields map[string]json.RawMessage
	if err := json.Unmarshal(rawBody, &rawFields); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	var patch topology.Node
	if err := json.Unmarshal(rawBody, &patch); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if err := validateEndpointURL(patch.Endpoint); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if err := validateBastionAPIInput(patch.Bastion); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	_, hasFailover := rawFields["allow_direct_failover"]
	_, hasBastion := rawFields["bastion"]
	var hasDBSchema, hasDBMetaDB bool
	if dbRaw, ok := rawFields["db"]; ok && len(dbRaw) > 0 {
		var dbFields map[string]json.RawMessage
		if err := json.Unmarshal(dbRaw, &dbFields); err == nil {
			_, hasDBSchema = dbFields["schema"]
			_, hasDBMetaDB = dbFields["meta_db"]
		}
	}
	updated, pub, err := s.mgr.UpdateNodeMaskedWithReport(r.Context(), id, &patch, cluster.NodeUpdateMask{
		HasAllowDirectFailover: hasFailover,
		HasBastion:             hasBastion,
		HasDBSchema:            hasDBSchema,
		HasDBMetaDB:            hasDBMetaDB,
	})
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	type nodeUpdateResp struct {
		*topology.Node
		ConfigVersion   int64                      `json:"config_version,omitempty"`
		Publish         *model.ConfigPublishResult `json:"publish,omitempty"`
		PropagateErrors map[string]string          `json:"propagate_errors,omitempty"`
	}
	resp := nodeUpdateResp{
		Node:    updated,
		Publish: pub,
	}
	if pub != nil {
		resp.ConfigVersion = pub.ConfigVersion
		resp.PropagateErrors = pub.PropagateErrors
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleDeleteNode(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	pub, err := s.mgr.DeleteNodeWithReport(r.Context(), id)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	out := map[string]any{"deleted": id}
	if pub != nil {
		out["config_version"] = pub.ConfigVersion
		out["publish"] = pub
		if len(pub.PropagateErrors) > 0 {
			out["propagate_errors"] = pub.PropagateErrors
		}
	}
	writeJSON(w, http.StatusOK, out)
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
	res, err := s.mgr.ToggleNodeOnlineWithReport(r.Context(), id, body.Online)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	// Trigger immediate sync wave when pausing (activates failover bypass) or when resuming a reachable node.
	// Skip full-tree sync when resuming an already-unreachable node to avoid stacking redundant dial timeouts.
	if !body.Online || res.Reachable {
		s.mgr.TriggerFullSync(r.Context(), 2)
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleProbeNode(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	res, err := s.mgr.ProbeNode(r.Context(), id)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleSyncConfig(w http.ResponseWriter, r *http.Request) {
	pub := s.mgr.PropagateConfigWithReport(r.Context())
	errs := make(map[string]string)
	for k, v := range pub.PropagateErrors {
		errs[k] = v
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":         "synced",
		"config_version": pub.ConfigVersion,
		"errors":         errs,
		"publish":        pub,
	})
}

func (s *Server) handleConfigPublishStatus(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"publish": s.mgr.LatestPublishReport(),
	})
}

func (s *Server) handleNetworkMatrix(w http.ResponseWriter, _ *http.Request) {
	cfg := s.mgr.Config()
	type cell struct {
		FromID         string `json:"from_id"`
		ToID           string `json:"to_id"`
		Allowed        bool   `json:"allowed"`
		RequireBastion bool   `json:"require_bastion"`
		Reason         string `json:"reason"`
	}
	if cfg != nil && cfg.IsGraphMode() && cfg.Graph != nil {
		gNodes := cfg.Graph.AllNodesSorted()
		nodes := make([]*topology.Node, 0, len(gNodes))
		for _, gn := range gNodes {
			nodes = append(nodes, gn.ToLegacyNode())
		}
		var matrix []cell
		for _, a := range gNodes {
			for _, b := range gNodes {
				dec := cfg.Graph.CheckZonePolicy(a.ID, b.ID)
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
		return
	}
	if cfg == nil || cfg.Topology == nil {
		writeJSON(w, http.StatusOK, map[string]any{"nodes": []*topology.Node{}, "matrix": []cell{}})
		return
	}
	nodes := cfg.Topology.AllSorted()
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
	list := cfg.Rules
	if list == nil {
		list = []*rules.SyncRule{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"version": cfg.Version,
		"mode":    cfg.Mode,
		"rules":   list,
	})
}

func (s *Server) handlePreviewRule(w http.ResponseWriter, r *http.Request) {
	var rule rules.SyncRule
	if err := json.NewDecoder(r.Body).Decode(&rule); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	preview, err := s.mgr.PreviewRule(r.Context(), &rule)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, preview)
}

func (s *Server) handleUpsertRule(w http.ResponseWriter, r *http.Request) {
	var rule rules.SyncRule
	if err := json.NewDecoder(r.Body).Decode(&rule); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	var expectedVersion int64
	if r.URL.Query().Has("expected_config_version") {
		var err error
		expectedVersion, err = strconv.ParseInt(r.URL.Query().Get("expected_config_version"), 10, 64)
		if err != nil || expectedVersion <= 0 {
			writeErr(w, http.StatusBadRequest, errors.New("expected_config_version must be a positive integer"))
			return
		}
	}
	saved, pub, err := s.mgr.UpsertRuleAtVersion(r.Context(), &rule, expectedVersion)
	if err != nil {
		var mismatch *cluster.RuleVersionMismatchError
		if errors.As(err, &mismatch) {
			writeErr(w, http.StatusConflict, err)
		} else {
			writeErr(w, http.StatusBadRequest, err)
		}
		return
	}
	s.invalidateTablesCache()
	type ruleUpsertResp struct {
		*rules.SyncRule
		ConfigVersion   int64                      `json:"config_version,omitempty"`
		Publish         *model.ConfigPublishResult `json:"publish,omitempty"`
		PropagateErrors map[string]string          `json:"propagate_errors,omitempty"`
	}
	resp := ruleUpsertResp{
		SyncRule: saved,
		Publish:  pub,
	}
	if pub != nil {
		resp.ConfigVersion = pub.ConfigVersion
		resp.PropagateErrors = pub.PropagateErrors
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleDeleteRule(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	pub, err := s.mgr.DeleteRuleWithReport(r.Context(), id)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	s.invalidateTablesCache()
	out := map[string]any{"deleted": id}
	if pub != nil {
		out["config_version"] = pub.ConfigVersion
		out["publish"] = pub
		if len(pub.PropagateErrors) > 0 {
			out["propagate_errors"] = pub.PropagateErrors
		}
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleListTables(w http.ResponseWriter, r *http.Request) {
	root := s.mgr.RootAgent()
	if root == nil {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("root agent unavailable"))
		return
	}
	forceRefresh := r.URL.Query().Get("refresh") == "1" || r.URL.Query().Get("refresh") == "true"

	var summaries []storage.TableSummary
	if !forceRefresh {
		s.tablesCacheMu.RLock()
		if len(s.tablesCache) > 0 && time.Since(s.tablesCacheAt) < 10*time.Second {
			summaries = s.tablesCache
		}
		s.tablesCacheMu.RUnlock()
	}

	if summaries == nil {
		db := root.Engine.DB()
		if batchMeta, ok := db.(storage.BatchTableSummaryAdapter); ok {
			// O(1) constant 2-query catalog summary (176 tables: 881 SQL -> 2 SQL!)
			list, err := batchMeta.ListTableSummaries(r.Context())
			if err != nil {
				writeErr(w, http.StatusInternalServerError, err)
				return
			}
			summaries = list
		} else {
			tables, err := db.ListTables(r.Context())
			if err != nil {
				writeErr(w, http.StatusInternalServerError, err)
				return
			}
			introspector, _ := db.(storage.SchemaIntrospectAdapter)
			summaries = make([]storage.TableSummary, 0, len(tables))
			for _, t := range tables {
				ts := storage.TableSummary{Name: t}
				if introspector != nil {
					if sc, sErr := introspector.GetTableSchema(r.Context(), t); sErr == nil && sc != nil {
						cols := make([]string, 0, len(sc.Columns))
						for _, c := range sc.Columns {
							cols = append(cols, c.Name)
						}
						ts.Columns = cols
						ts.PrimaryKeys = sc.PrimaryKeys
						ts.HasAutoIncPK = sc.HasAutoIncPK
					}
				}
				if len(ts.Columns) == 0 {
					ts.Columns, _ = db.GetTableColumns(r.Context(), t)
					if introspector != nil && len(ts.PrimaryKeys) == 0 {
						ts.PrimaryKeys, _ = introspector.GetTablePrimaryKeys(r.Context(), t)
					}
				}
				summaries = append(summaries, ts)
			}
		}
		s.tablesCacheMu.Lock()
		s.tablesCache = summaries
		s.tablesCacheAt = time.Now()
		s.tablesCacheMu.Unlock()
	}

	type tableMeta struct {
		Name            string   `json:"name"`
		Columns         []string `json:"columns"`
		PrimaryKeys     []string `json:"primary_keys,omitempty"`
		HasAutoIncPK    bool     `json:"has_auto_inc_pk,omitempty"`
		MatchedRuleID   string   `json:"matched_rule_id,omitempty"`
		MatchedRuleName string   `json:"matched_rule_name,omitempty"`
		IsWildcardMatch bool     `json:"is_wildcard_match,omitempty"`
	}
	out := make([]tableMeta, 0, len(summaries))
	for _, ts := range summaries {
		tm := tableMeta{
			Name:         ts.Name,
			Columns:      ts.Columns,
			PrimaryKeys:  ts.PrimaryKeys,
			HasAutoIncPK: ts.HasAutoIncPK,
		}
		if rule, ok := root.Engine.GetRule(ts.Name); ok && rule != nil {
			tm.MatchedRuleID = rule.ID
			tm.MatchedRuleName = rule.Name
			tm.IsWildcardMatch = rule.IsWildcard() || rule.DeclaredRuleID != ""
		}
		out = append(out, tm)
	}
	writeJSON(w, http.StatusOK, map[string]any{"tables": out})
}

func (s *Server) handleTriggerSync(w http.ResponseWriter, r *http.Request) {
	errs := s.mgr.TriggerFullSyncReport(r.Context(), 3)
	status := "synced"
	if len(errs) > 0 {
		status = "incomplete"
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":   status,
		"errors":   errs,
		"overview": s.mgr.Overview(r.Context()),
	})
}

func (s *Server) handleTriggerSnapshot(w http.ResponseWriter, r *http.Request) {
	if cfg := s.mgr.Config(); cfg != nil && cfg.IsGraphMode() {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("tree snapshot bootstrap is not supported in graph mode; use POST /api/v1/graph/edges/{edgeId}/bootstrap"))
		return
	}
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
		if root := s.mgr.RootAgent(); root != nil {
			body.SourceNodeID = root.Engine.NodeID()
		} else {
			body.SourceNodeID = "group-hq"
		}
	}
	opCtx, cancel := context.WithTimeout(r.Context(), 30*time.Minute)
	defer cancel()
	n, err := s.mgr.BootstrapSnapshot(opCtx, body.TableName, body.SourceNodeID, body.TargetNodeID)
	if err != nil {
		status := http.StatusInternalServerError
		if server.IsSnapshotClockDrift(err) {
			w.Header().Set("X-TreeSync-Error", server.SnapshotClockDriftCode)
			status = http.StatusBadRequest
		}
		writeErr(w, status, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"applied_rows": n, "table_name": body.TableName, "target_node_id": body.TargetNodeID})
}

type bootstrapRequestBody struct {
	SourceNodeID   string   `json:"source_node_id"`
	TargetNodeID   string   `json:"target_node_id"`
	SyncDDL        *bool    `json:"sync_ddl,omitempty"`
	RuleID         string   `json:"rule_id,omitempty"`
	ConfigVersion  int64    `json:"config_version,omitempty"`
	Tables         []string `json:"tables,omitempty"`
	AllowNarrowing bool     `json:"allow_narrowing,omitempty"`
}

func (s *Server) resolveBootstrapEndpoints(body *bootstrapRequestBody) (*server.NodeAgent, *topology.Node, server.WholeDBBootstrapOptions, int, error) {
	if body.SourceNodeID == "" {
		if root := s.mgr.RootAgent(); root != nil {
			body.SourceNodeID = root.Engine.NodeID()
		} else {
			body.SourceNodeID = "group-hq"
		}
	}
	syncDDL := true
	if body.SyncDDL != nil {
		syncDDL = *body.SyncDDL
	}
	srcAgent, ok := s.mgr.GetAgent(body.SourceNodeID)
	if !ok {
		return nil, nil, server.WholeDBBootstrapOptions{}, http.StatusBadRequest, fmt.Errorf("存量初始化需在源节点「%s」所在的控制面发起（当前控制面所在节点不支持代理拉取远端库）", body.SourceNodeID)
	}
	cfg := s.mgr.Config()
	if cfg == nil || cfg.IsGraphMode() || cfg.Topology == nil {
		return nil, nil, server.WholeDBBootstrapOptions{}, http.StatusBadRequest, fmt.Errorf("树形整库初始化不适用于自由图拓扑模式，请在对应连线上使用「边级存量初始化」(POST /api/v1/graph/edges/{edgeId}/bootstrap)")
	}
	tgtNode, ok := cfg.Topology.Get(body.TargetNodeID)
	if !ok {
		return nil, nil, server.WholeDBBootstrapOptions{}, http.StatusNotFound, fmt.Errorf("target node %q not found", body.TargetNodeID)
	}
	opts := server.WholeDBBootstrapOptions{
		SyncDDL:        syncDDL,
		RuleID:         strings.TrimSpace(body.RuleID),
		ConfigVersion:  body.ConfigVersion,
		Tables:         body.Tables,
		AllowNarrowing: body.AllowNarrowing,
	}
	return srcAgent, tgtNode, opts, http.StatusOK, nil
}

func (s *Server) handleBootstrapPreview(w http.ResponseWriter, r *http.Request) {
	var body bootstrapRequestBody
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	srcAgent, tgtNode, opts, code, err := s.resolveBootstrapEndpoints(&body)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	opCtx, cancel := context.WithTimeout(r.Context(), 5*time.Minute)
	defer cancel()
	preview, err := srcAgent.PreviewBootstrapToTarget(opCtx, tgtNode, opts)
	if err != nil {
		var verErr *engine.BootstrapVersionMismatchError
		if errors.As(err, &verErr) {
			writeErr(w, http.StatusConflict, err)
			return
		}
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, preview)
}

func (s *Server) handleBootstrapWholeDB(w http.ResponseWriter, r *http.Request) {
	var body bootstrapRequestBody
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	srcAgent, tgtNode, opts, code, err := s.resolveBootstrapEndpoints(&body)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	opCtx, cancel := context.WithTimeout(r.Context(), 30*time.Minute)
	defer cancel()
	rep, err := srcAgent.PushWholeDatabaseToTargetWithOptions(opCtx, tgtNode, opts)
	if err != nil {
		var verErr *engine.BootstrapVersionMismatchError
		if errors.As(err, &verErr) {
			writeErr(w, http.StatusConflict, err)
			return
		}
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, rep)
}

func (s *Server) handleDiscoverSchema(w http.ResponseWriter, r *http.Request) {
	s.invalidateTablesCache()
	var body struct {
		NodeID string `json:"node_id,omitempty"`
	}
	if _, err := decodeOptionalJSON(r, &body); err != nil {
		writeDecodeErr(w, err, "")
		return
	}

	cfg := s.mgr.Config()
	root := s.mgr.RootAgent()
	var reports []model.SchemaDiscoveryReport

	if body.NodeID != "" {
		if agent, ok := s.mgr.GetAgent(body.NodeID); ok {
			rep, err := agent.DiscoverSchema(r.Context())
			if err != nil {
				writeErr(w, http.StatusInternalServerError, err)
				return
			}
			reports = append(reports, rep)
		} else if root != nil && cfg != nil {
			if cfg.IsGraphMode() && cfg.Graph != nil {
				gn, ok := cfg.Graph.GetNode(body.NodeID)
				if !ok || gn == nil {
					writeErr(w, http.StatusNotFound, fmt.Errorf("node %q not found", body.NodeID))
					return
				}
				var me *topology.Node
				if rgn, ok := cfg.Graph.GetNode(root.Engine.NodeID()); ok && rgn != nil {
					me = rgn.ToLegacyNode()
				}
				rep, err := root.Client.TriggerRemoteSchemaDiscover(r.Context(), nil, gn.ToLegacyNode(), me)
				if err != nil {
					writeErr(w, http.StatusBadGateway, err)
					return
				}
				reports = append(reports, *rep)
			} else if cfg.Topology != nil {
				tgt, ok := cfg.Topology.Get(body.NodeID)
				if !ok {
					writeErr(w, http.StatusNotFound, fmt.Errorf("node %q not found", body.NodeID))
					return
				}
				me, _ := cfg.Topology.Get(root.Engine.NodeID())
				rep, err := root.Client.TriggerRemoteSchemaDiscover(r.Context(), cfg.Topology, tgt, me)
				if err != nil {
					writeErr(w, http.StatusBadGateway, err)
					return
				}
				reports = append(reports, *rep)
			}
		}
		writeJSON(w, http.StatusOK, map[string]any{"reports": reports})
		return
	}

	// Discover across all online nodes concurrently with bounded fan-out (sem 16)
	type discTarget struct {
		nodeID string
		topo   *topology.Topology
		tgt    *topology.Node
		me     *topology.Node
	}
	var targets []discTarget
	if cfg != nil && cfg.IsGraphMode() && cfg.Graph != nil {
		var me *topology.Node
		if root != nil {
			if rgn, ok := cfg.Graph.GetNode(root.Engine.NodeID()); ok && rgn != nil {
				me = rgn.ToLegacyNode()
			}
		}
		for _, gn := range cfg.Graph.AllNodesSorted() {
			if !gn.Online {
				continue
			}
			targets = append(targets, discTarget{nodeID: gn.ID, tgt: gn.ToLegacyNode(), me: me})
		}
	} else if cfg != nil && cfg.Topology != nil {
		var me *topology.Node
		if root != nil {
			me, _ = cfg.Topology.Get(root.Engine.NodeID())
		}
		for _, n := range cfg.Topology.AllSorted() {
			if !n.Online {
				continue
			}
			targets = append(targets, discTarget{nodeID: n.ID, topo: cfg.Topology, tgt: n, me: me})
		}
	}
	results := make([]*model.SchemaDiscoveryReport, len(targets))
	errMap := make(map[string]string)
	var errMu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, 16)
	for i, dt := range targets {
		if r.Context().Err() != nil {
			break
		}
		if agent, ok := s.mgr.GetAgent(dt.nodeID); ok {
			if rep, err := agent.DiscoverSchema(r.Context()); err == nil {
				cp := rep
				results[i] = &cp
			} else {
				errMu.Lock()
				errMap[dt.nodeID] = err.Error()
				errMu.Unlock()
			}
			continue
		}
		if root == nil || dt.tgt == nil || dt.tgt.Endpoint == "" {
			continue
		}
		select {
		case sem <- struct{}{}:
		case <-r.Context().Done():
			continue
		}
		wg.Add(1)
		go func(idx int, t discTarget) {
			defer wg.Done()
			defer func() { <-sem }()
			rCtx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
			defer cancel()
			if rep, err := root.Client.TriggerRemoteSchemaDiscover(rCtx, t.topo, t.tgt, t.me); err == nil && rep != nil {
				results[idx] = rep
			} else if err != nil {
				errMu.Lock()
				errMap[t.nodeID] = err.Error()
				errMu.Unlock()
			}
		}(i, dt)
	}
	wg.Wait()
	for _, rep := range results {
		if rep != nil {
			reports = append(reports, *rep)
		}
	}
	resp := map[string]any{"reports": reports}
	if len(errMap) > 0 {
		resp["errors"] = errMap
	}
	writeJSON(w, http.StatusOK, resp)
}

func isForbiddenSystemTable(table string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(table)), "_sync_")
}

func resolveLocalWorkbenchRule(ctx context.Context, agent *server.NodeAgent, nodeID, table string) (*rules.SyncRule, string, bool) {
	if rule, exists := agent.Engine.GetRule(table); exists && rule != nil {
		return rule, rule.PrimaryKey, true
	}
	cfg := agent.Engine.Config()
	if cfg == nil || !cfg.IsGraphMode() || cfg.Graph == nil {
		return nil, "", false
	}
	for _, inView := range cfg.Graph.LogicalInEdges(nodeID) {
		if inView.Edge == nil || !inView.Edge.Enabled {
			continue
		}
		eff := rules.ResolveEffectiveEdgeRules(inView.Edge, cfg.RuleTemplates, cfg.EdgeBindings)
		if er, matched := rules.MatchEdgeTargetRule(eff, table); matched && er != nil {
			pk := er.EffectiveTargetPKFor(er.PrimaryKey)
			if pk == "" {
				if intro, ok := agent.Engine.DB().(storage.SchemaIntrospectAdapter); ok {
					if sch, err := intro.GetTableSchema(ctx, table); err == nil && sch != nil && len(sch.PrimaryKeys) > 0 {
						pk = strings.Join(sch.PrimaryKeys, ",")
					}
				}
			}
			rule := er.ToSyncRule(table, pk)
			return rule, rule.PrimaryKey, true
		}
	}
	return nil, "", false
}

func (s *Server) queryWorkbenchTable(ctx context.Context, nodeID, table string, req transport.RemoteTableRowsQuery) (*transport.RemoteTableRowsResponse, int, error) {
	if isForbiddenSystemTable(table) {
		return nil, http.StatusForbidden, fmt.Errorf("direct access to internal TreeSync metadata table %q is forbidden", table)
	}
	req.Table = table
	req.Limit = storage.NormalizePageLimit(req.Limit)
	if agent, ok := s.mgr.GetAgent(nodeID); ok {
		rule, pkCol, exists := resolveLocalWorkbenchRule(ctx, agent, nodeID, table)
		if !exists || rule == nil {
			return nil, http.StatusForbidden, fmt.Errorf("table %q is not configured in sync rules", table)
		}
		if pkCol == "" {
			return nil, http.StatusBadRequest, fmt.Errorf("table %q primary key could not be resolved", table)
		}
		cols, _ := agent.Engine.DB().GetTableColumns(ctx, table)
		page, err := storage.QueryTablePage(ctx, agent.Engine.DB(), storage.TablePageQuery{
			TableName:  table,
			PKCol:      pkCol,
			AfterPK:    req.AfterPK,
			Limit:      req.Limit,
			PKExact:    req.PKExact,
			Search:     req.Search,
			Columns:    cols,
			MaxCellLen: req.MaxCellLen,
		})
		if err != nil {
			return nil, http.StatusInternalServerError, err
		}
		var rowOwners map[string]string
		ownerMode := string(rule.EffectiveOwnerMode())
		if rule.ScopeType == rules.ScopeSubtreeRouted && len(page.Rows) > 0 {
			pkVals := make([]string, len(page.Rows))
			for i, row := range page.Rows {
				pkVals[i] = reconcile.ExtractPKValue(row, pkCol)
			}
			rowOwners = agent.Engine.GetRowOwners(ctx, table, page.Rows, pkVals)
		}
		return &transport.RemoteTableRowsResponse{
			NodeID:        nodeID,
			Table:         table,
			PKCol:         pkCol,
			Columns:       cols,
			Rows:          page.Rows,
			OwnerMode:     ownerMode,
			RowOwners:     rowOwners,
			HasMore:       page.HasMore,
			NextAfterPK:   page.NextAfterPK,
			Limit:         page.Limit,
			TruncatedCols: page.TruncatedCols,
			TotalApprox:   page.TotalApprox,
		}, http.StatusOK, nil
	}
	// Remote multi-server federation: proxy authenticated paginated query to target node (Tree or Graph mode)
	root := s.mgr.RootAgent()
	cfg := s.mgr.Config()
	if root == nil || cfg == nil {
		return nil, http.StatusNotFound, fmt.Errorf("node %q not found", nodeID)
	}
	var (
		topo    *topology.Topology
		tgt, me *topology.Node
		ok      bool
	)
	if cfg.IsGraphMode() && cfg.Graph != nil {
		var gn *topology.GraphNode
		gn, ok = cfg.Graph.GetNode(nodeID)
		if ok && gn != nil {
			tgt = gn.ToLegacyNode()
			if rgn, rok := cfg.Graph.GetNode(root.Engine.NodeID()); rok && rgn != nil {
				me = rgn.ToLegacyNode()
			}
		}
	} else if cfg.Topology != nil {
		topo = cfg.Topology
		tgt, ok = cfg.Topology.Get(nodeID)
		me, _ = cfg.Topology.Get(root.Engine.NodeID())
	}
	if !ok || tgt == nil {
		return nil, http.StatusNotFound, fmt.Errorf("node %q not found", nodeID)
	}
	resp, err := root.Client.FetchRemoteTableRowsPage(ctx, topo, tgt, me, req)
	if err != nil {
		return nil, http.StatusBadGateway, err
	}
	if resp.Rows == nil {
		resp.Rows = []map[string]any{}
	}
	if resp.Limit <= 0 {
		resp.Limit = req.Limit
	}
	return resp, http.StatusOK, nil
}

func (s *Server) handleWorkbenchQuery(w http.ResponseWriter, r *http.Request) {
	nodeID := r.PathValue("nodeId")
	table := r.PathValue("table")
	qParams := r.URL.Query()
	limit, _ := strconv.Atoi(qParams.Get("limit"))

	// Default large-cell preview truncation to 512 runes unless caller explicitly passes max_cell_len=0 or full=1.
	maxCellLen := storage.DefaultWorkbenchMaxCellLen
	if qParams.Get("full") == "1" || strings.EqualFold(qParams.Get("full"), "true") {
		maxCellLen = 0
	} else if raw := qParams.Get("max_cell_len"); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil && parsed >= 0 {
			maxCellLen = parsed
		}
	}
	// Cap untruncated or oversized cell queries (>4096 runes) to <= 20 rows per page to prevent RAM spikes on wide TEXT/BLOB tables.
	if (maxCellLen == 0 || maxCellLen > 4096) && (limit <= 0 || limit > 20) {
		limit = 20
	}

	resp, code, err := s.queryWorkbenchTable(r.Context(), nodeID, table, transport.RemoteTableRowsQuery{
		Table:      table,
		AfterPK:    qParams.Get("after_pk"),
		Limit:      limit,
		PKExact:    qParams.Get("pk"),
		Search:     qParams.Get("q"),
		MaxCellLen: maxCellLen,
	})
	if err != nil {
		writeErr(w, code, err)
		return
	}
	prepareWorkbenchRows(resp)
	writeJSON(w, http.StatusOK, resp)
}

// The browser uses the same canonical keys as sync and storage. Large numeric
// cells are encoded as strings so a read/edit round trip preserves their value.
func prepareWorkbenchRows(resp *transport.RemoteTableRowsResponse) {
	const maxSafeInteger = 1<<53 - 1
	resp.RowKeys = make([]string, len(resp.Rows))
	for i, row := range resp.Rows {
		resp.RowKeys[i] = reconcile.ExtractPKValue(row, resp.PKCol)
		for col, value := range row {
			switch n := value.(type) {
			case int64:
				if n < -maxSafeInteger || n > maxSafeInteger {
					row[col] = strconv.FormatInt(n, 10)
				}
			case uint64:
				if n > maxSafeInteger {
					row[col] = strconv.FormatUint(n, 10)
				}
			}
		}
	}
}

func (s *Server) handleWorkbenchGetRow(w http.ResponseWriter, r *http.Request) {
	nodeID := r.PathValue("nodeId")
	table := r.PathValue("table")
	pkVal := r.PathValue("pk")
	resp, code, err := s.queryWorkbenchTable(r.Context(), nodeID, table, transport.RemoteTableRowsQuery{
		Table:      table,
		PKExact:    pkVal,
		Limit:      1,
		MaxCellLen: 0, // full untruncated row for inspect & edit
	})
	if err != nil {
		writeErr(w, code, err)
		return
	}
	if len(resp.Rows) == 0 {
		writeErr(w, http.StatusNotFound, fmt.Errorf("row %q not found in %s on %s", pkVal, table, nodeID))
		return
	}
	prepareWorkbenchRows(resp)
	out := map[string]any{
		"node_id": resp.NodeID,
		"table":   resp.Table,
		"pk_col":  resp.PKCol,
		"columns": resp.Columns,
		"row":     resp.Rows[0],
	}
	if resp.OwnerMode != "" {
		out["owner_mode"] = resp.OwnerMode
	}
	if resp.RowOwners != nil {
		owner := ""
		if len(resp.RowKeys) > 0 {
			owner = resp.RowOwners[resp.RowKeys[0]]
		}
		if owner == "" {
			owner = resp.RowOwners[pkVal]
		}
		if owner != "" {
			out["owner_node_id"] = owner
		}
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleAssignRowOwner(w http.ResponseWriter, r *http.Request) {
	var req struct {
		NodeID      string `json:"node_id"`
		TableName   string `json:"table_name"`
		PKValue     string `json:"pk_value"`
		OwnerNodeID string `json:"owner_node_id"`
		Sync        *bool  `json:"sync,omitempty"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if isForbiddenSystemTable(req.TableName) {
		writeErr(w, http.StatusForbidden, fmt.Errorf("direct access to internal TreeSync metadata table %q is forbidden", req.TableName))
		return
	}
	executedNodeID, eventID, err := s.mgr.AssignRowOwner(r.Context(), req.NodeID, req.TableName, req.PKValue, req.OwnerNodeID)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	shouldSync := req.Sync == nil || *req.Sync
	if shouldSync {
		s.mgr.TriggerFullSync(r.Context(), 3)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":        "assigned",
		"node_id":       executedNodeID,
		"table_name":    req.TableName,
		"pk_value":      req.PKValue,
		"owner_node_id": req.OwnerNodeID,
		"event_id":      eventID,
	})
}

func (s *Server) handleWorkbenchUpsert(w http.ResponseWriter, r *http.Request) {
	nodeID := r.PathValue("nodeId")
	table := r.PathValue("table")
	if isForbiddenSystemTable(table) {
		writeErr(w, http.StatusForbidden, fmt.Errorf("direct writes to internal TreeSync metadata table %q are forbidden", table))
		return
	}
	var row map[string]any
	if err := model.DecodeJSONReaderPreserveNumbers(r.Body, &row); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	model.NormalizeJSONMap(row)
	if agent, ok := s.mgr.GetAgent(nodeID); ok {
		rule, pkCol, exists := resolveLocalWorkbenchRule(r.Context(), agent, nodeID, table)
		if !exists || rule == nil {
			writeErr(w, http.StatusForbidden, fmt.Errorf("table %q is not configured in sync rules", table))
			return
		}
		if pkCol == "" {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("table %q primary key could not be resolved", table))
			return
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
	if root == nil || cfg == nil {
		writeErr(w, http.StatusNotFound, fmt.Errorf("node %q not found", nodeID))
		return
	}
	var (
		topo    *topology.Topology
		tgt, me *topology.Node
		ok      bool
	)
	if cfg.IsGraphMode() && cfg.Graph != nil {
		if gn, gok := cfg.Graph.GetNode(nodeID); gok && gn != nil {
			ok = true
			tgt = gn.ToLegacyNode()
			if rgn, rok := cfg.Graph.GetNode(root.Engine.NodeID()); rok && rgn != nil {
				me = rgn.ToLegacyNode()
			}
		}
	} else if cfg.Topology != nil {
		topo = cfg.Topology
		tgt, ok = cfg.Topology.Get(nodeID)
		me, _ = cfg.Topology.Get(root.Engine.NodeID())
	}
	if !ok || tgt == nil {
		writeErr(w, http.StatusNotFound, fmt.Errorf("node %q not found", nodeID))
		return
	}
	if err := root.Client.UpsertRemoteTableRow(r.Context(), topo, tgt, me, table, row); err != nil {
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
	if isForbiddenSystemTable(table) {
		writeErr(w, http.StatusForbidden, fmt.Errorf("direct deletes on internal TreeSync metadata table %q are forbidden", table))
		return
	}
	if agent, ok := s.mgr.GetAgent(nodeID); ok {
		rule, pkCol, exists := resolveLocalWorkbenchRule(r.Context(), agent, nodeID, table)
		if !exists || rule == nil {
			writeErr(w, http.StatusForbidden, fmt.Errorf("table %q is not configured in sync rules", table))
			return
		}
		if pkCol == "" {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("table %q primary key could not be resolved", table))
			return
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
	if root == nil || cfg == nil {
		writeErr(w, http.StatusNotFound, fmt.Errorf("node %q not found", nodeID))
		return
	}
	var (
		topo    *topology.Topology
		tgt, me *topology.Node
		ok      bool
	)
	if cfg.IsGraphMode() && cfg.Graph != nil {
		if gn, gok := cfg.Graph.GetNode(nodeID); gok && gn != nil {
			ok = true
			tgt = gn.ToLegacyNode()
			if rgn, rok := cfg.Graph.GetNode(root.Engine.NodeID()); rok && rgn != nil {
				me = rgn.ToLegacyNode()
			}
		}
	} else if cfg.Topology != nil {
		topo = cfg.Topology
		tgt, ok = cfg.Topology.Get(nodeID)
		me, _ = cfg.Topology.Get(root.Engine.NodeID())
	}
	if !ok || tgt == nil {
		writeErr(w, http.StatusNotFound, fmt.Errorf("node %q not found", nodeID))
		return
	}
	if err := root.Client.DeleteRemoteTableRow(r.Context(), topo, tgt, me, table, pk); err != nil {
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
	if !s.opts.EnableDemoEndpoints {
		writeErr(w, http.StatusForbidden, fmt.Errorf("simulate-conflict endpoint is disabled in production mode (set enable_demo_endpoints: true to enable)"))
		return
	}
	var body struct {
		Scenario string `json:"scenario"` // "manual_finance" | "field_merge_order"
	}
	if _, err := decodeOptionalJSON(r, &body); err != nil {
		writeDecodeErr(w, err, "")
		return
	}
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
	if !s.opts.EnableDemoEndpoints {
		writeErr(w, http.StatusForbidden, fmt.Errorf("inject-drift endpoint is disabled in production mode (set enable_demo_endpoints: true to enable)"))
		return
	}
	var body struct {
		TargetNodeID string `json:"target_node_id"`
		TableName    string `json:"table_name"`
	}
	if _, err := decodeOptionalJSON(r, &body); err != nil {
		writeDecodeErr(w, err, "")
		return
	}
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

func parseBoolDefaultTrue(raw string) bool {
	v := strings.TrimSpace(raw)
	if v == "0" || strings.EqualFold(v, "false") {
		return false
	}
	return true
}

func (s *Server) handleListConflicts(w http.ResponseWriter, r *http.Request) {
	qp := r.URL.Query()
	status := qp.Get("status")
	nodeID := qp.Get("node_id")
	search := qp.Get("q")
	page, _ := strconv.Atoi(qp.Get("page"))
	pageSize, _ := strconv.Atoi(qp.Get("page_size"))
	if qp.Get("page") == "" && qp.Get("page_size") == "" {
		// Preserve legacy default (up to 100 items) when called without explicit pagination params.
		page = 1
		pageSize = 100
	}
	res := s.mgr.QueryConflictsPaged(r.Context(), nodeID, status, search, page, pageSize)
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleResolveConflict(w http.ResponseWriter, r *http.Request) {
	nodeID := r.PathValue("nodeId")
	conflictID := r.PathValue("conflictId")
	var body struct {
		Choice     string         `json:"choice"` // KEEP_LOCAL | ACCEPT_REMOTE | CUSTOM_MERGE
		CustomData map[string]any `json:"custom_data,omitempty"`
	}
	if err := model.DecodeJSONReaderPreserveNumbers(r.Body, &body); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	model.NormalizeJSONMap(body.CustomData)
	evt, err := s.mgr.ResolveConflict(r.Context(), nodeID, conflictID, body.Choice, body.CustomData)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	// Propagate authoritative resolution across the entire tree immediately
	s.mgr.TriggerFullSync(r.Context(), 3)
	writeJSON(w, http.StatusOK, map[string]any{"status": "resolved", "event": evt})
}

// resolveReconcileRunner resolves sourceNode, targetNode, and the local agent that will orchestrate
// bidirectional Merkle comparison / repair. Works on Group HQ, Branch, and Station consoles alike,
// and supports both top-down (Group -> Station) and bottom-up (Station -> Group) directions.
func (s *Server) resolveReconcileRunner(sourceNodeID, targetNodeID string) (*server.NodeAgent, *topology.Node, *topology.Node, int, error) {
	cfg := s.mgr.Config()
	root := s.mgr.RootAgent()
	if cfg != nil && cfg.IsGraphMode() {
		return nil, nil, nil, http.StatusBadRequest, fmt.Errorf("当前为自由多子图拓扑模式，请使用「按同步边对账 (Graph)」选择任意同步边进行 Merkle v2 对账与修复")
	}
	if cfg == nil || cfg.Topology == nil || root == nil {
		return nil, nil, nil, http.StatusInternalServerError, fmt.Errorf("集群配置或本地节点服务尚未就绪")
	}
	if sourceNodeID == "" {
		sourceNodeID = root.Engine.NodeID()
	}
	srcNode, ok := cfg.Topology.Get(sourceNodeID)
	if !ok {
		return nil, nil, nil, http.StatusNotFound, fmt.Errorf("基准节点 %q 不存在于集群拓扑中", sourceNodeID)
	}
	tgtNode, ok := cfg.Topology.Get(targetNodeID)
	if !ok {
		return nil, nil, nil, http.StatusNotFound, fmt.Errorf("目标节点 %q 不存在于集群拓扑中", targetNodeID)
	}
	if srcNode.ID == tgtNode.ID {
		return nil, nil, nil, http.StatusBadRequest, fmt.Errorf("基准节点与目标节点不能相同（%s）", srcNode.Name)
	}

	canReach := func(a *server.NodeAgent, peer *topology.Node) (bool, string) {
		if a.Engine.NodeID() == peer.ID {
			return true, ""
		}
		dec := cfg.Topology.CheckAsymmetricNetworkPolicy(a.Engine.NodeID(), peer.ID)
		return dec.Allowed, dec.Reason
	}

	// Prefer local RootAgent if it can reach both endpoints (standard distributed production & Group HQ).
	okSrc, reasonSrc := canReach(root, srcNode)
	okTgt, reasonTgt := canReach(root, tgtNode)
	if okSrc && okTgt {
		return root, srcNode, tgtNode, http.StatusOK, nil
	}

	// In multi-node local demo mode, check if another in-process agent can reach both endpoints.
	for _, candID := range []string{srcNode.ID, tgtNode.ID} {
		if a, ok := s.mgr.GetAgent(candID); ok && a != root {
			aSrc, _ := canReach(a, srcNode)
			aTgt, _ := canReach(a, tgtNode)
			if aSrc && aTgt {
				return a, srcNode, tgtNode, http.StatusOK, nil
			}
		}
	}

	localNode, _ := cfg.Topology.Get(root.Engine.NodeID())
	localName := root.Engine.NodeID()
	if localNode != nil && localNode.Name != "" {
		localName = localNode.Name
	}
	blockedNode := srcNode
	reason := reasonSrc
	if okSrc {
		blockedNode = tgtNode
		reason = reasonTgt
	}
	return nil, nil, nil, http.StatusForbidden, fmt.Errorf(
		"当前节点「%s」受非对称防火墙策略限制，无法主动拨号连接「%s」（%s）。请在集团/上级节点控制面发起此对账（支持「集团为准」「子级为准」及「双向安全补齐」），或在当前节点仅与直连上/下级对账",
		localName, blockedNode.Name, reason,
	)
}

func (s *Server) handleReconcileCompare(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SourceNodeID string `json:"source_node_id"`
		TargetNodeID string `json:"target_node_id"`
		TableName    string `json:"table_name"`
		Paged        bool   `json:"paged"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	runner, srcNode, tgtNode, code, err := s.resolveReconcileRunner(body.SourceNodeID, body.TargetNodeID)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	opCtx, cancel := context.WithTimeout(r.Context(), 5*time.Minute)
	defer cancel()
	if body.Paged {
		s.writePagedAudit(w, r, func(file *server.AuditDetails) ([]*model.AuditReport, any, error) {
			report, err := runner.CompareNodesWithDetails(opCtx, body.TableName, srcNode, tgtNode, file)
			return []*model.AuditReport{report}, report, err
		})
		return
	}
	report, err := runner.CompareNodes(opCtx, body.TableName, srcNode, tgtNode)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, report)
}

func (s *Server) handleReconcileRepair(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SourceNodeID string                    `json:"source_node_id"`
		TargetNodeID string                    `json:"target_node_id"`
		TableName    string                    `json:"table_name"`
		RepairMode   model.ReconcileRepairMode `json:"repair_mode,omitempty"`
		RepairID     string                    `json:"repair_id,omitempty"`
		MaxPages     int                       `json:"max_pages_per_run,omitempty"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	validatedMode, err := server.ValidateRepairMode(body.RepairMode)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if body.MaxPages < 0 || (body.MaxPages > 0 && strings.TrimSpace(body.RepairID) == "") {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("分批修复需要非空 repair_id 和正数 max_pages_per_run"))
		return
	}
	runner, srcNode, tgtNode, code, err := s.resolveReconcileRunner(body.SourceNodeID, body.TargetNodeID)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	opCtx, cancel := context.WithTimeout(r.Context(), 30*time.Minute)
	defer cancel()
	report, bd, err := runner.RepairNodesBatch(opCtx, body.TableName, srcNode, tgtNode, validatedMode, body.RepairID, body.MaxPages)
	if err != nil {
		if writeRepairStorageError(w, err) {
			return
		}
		code := http.StatusInternalServerError
		var peerErr *transport.PeerHTTPError
		if errors.Is(err, storage.ErrLeaseFenced) || errors.Is(err, server.ErrSidecarCapacity) || storage.IsCapacityError(err) ||
			(errors.As(err, &peerErr) && peerErr.ErrorCode == transport.SidecarCapacityCode) {
			code = http.StatusServiceUnavailable
		}
		writeErr(w, code, err)
		return
	}
	if bd.AppliedCount > 0 && bd.PendingCount == 0 && bd.PagesProcessed > 0 {
		syncCtx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		s.mgr.TriggerFullSync(syncCtx, 2)
		cancel()
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"repair_id":                 bd.RepairID,
		"planned_count":             bd.PlannedCount,
		"repaired_count":            bd.TotalRepaired,
		"applied_count":             bd.AppliedCount,
		"skipped_count":             bd.SkippedCount,
		"concurrent_skipped_count":  bd.ConcurrentSkippedCount,
		"tombstone_protected_count": bd.TombstoneProtectedCount,
		"dlq_count":                 bd.DLQCount,
		"to_target_count":           bd.ToTargetRows,
		"to_source_count":           bd.ToSourceRows,
		"deleted_count":             bd.DeletedRows,
		"repair_mode":               bd.RepairMode,
		"verified":                  bd.Verified,
		"verify_status":             bd.VerifyStatus,
		"verified_count":            bd.VerifiedCount,
		"source_node_id":            bd.SourceNodeID,
		"target_node_id":            bd.TargetNodeID,
		"rows":                      bd.Rows,
		"rows_truncated":            bd.RowsTruncated,
		"pending_count":             bd.PendingCount,
		"pages_processed":           bd.PagesProcessed,
		"verify_error":              bd.VerifyError,
		"report":                    report,
	})
}

func (s *Server) handleReconcileCompareDB(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SourceNodeID string `json:"source_node_id"`
		TargetNodeID string `json:"target_node_id"`
		Paged        bool   `json:"paged"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	runner, srcNode, tgtNode, code, err := s.resolveReconcileRunner(body.SourceNodeID, body.TargetNodeID)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	opCtx, cancel := context.WithTimeout(r.Context(), 15*time.Minute)
	defer cancel()
	if body.Paged {
		s.writePagedAudit(w, r, func(file *server.AuditDetails) ([]*model.AuditReport, any, error) {
			report, err := runner.CompareWholeDatabaseWithDetails(opCtx, srcNode, tgtNode, file)
			if err != nil {
				return nil, nil, err
			}
			tables := make([]*model.AuditReport, len(report.Reports))
			for i := range report.Reports {
				tables[i] = &report.Reports[i]
			}
			return tables, report, nil
		})
		return
	}
	report, err := runner.CompareWholeDatabaseBetween(opCtx, srcNode, tgtNode)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, report)
}

func (s *Server) handleReconcileRepairDB(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SourceNodeID string                    `json:"source_node_id"`
		TargetNodeID string                    `json:"target_node_id"`
		RepairMode   model.ReconcileRepairMode `json:"repair_mode,omitempty"`
		RepairID     string                    `json:"repair_id,omitempty"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	validatedMode, err := server.ValidateRepairMode(body.RepairMode)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	runner, srcNode, tgtNode, code, err := s.resolveReconcileRunner(body.SourceNodeID, body.TargetNodeID)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	opCtx, cancel := context.WithTimeout(r.Context(), 30*time.Minute)
	defer cancel()
	report, err := runner.RepairWholeDatabaseBetweenWithID(opCtx, srcNode, tgtNode, validatedMode, body.RepairID)
	if err != nil {
		if writeRepairStorageError(w, err) {
			return
		}
		code := http.StatusInternalServerError
		var peerErr *transport.PeerHTTPError
		if errors.Is(err, server.ErrSidecarCapacity) || storage.IsCapacityError(err) || errors.Is(err, storage.ErrLeaseFenced) ||
			(errors.As(err, &peerErr) && peerErr.ErrorCode == transport.SidecarCapacityCode) {
			code = http.StatusServiceUnavailable
		}
		writeErr(w, code, err)
		return
	}
	if report != nil && report.TotalAppliedRows > 0 {
		syncCtx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		s.mgr.TriggerFullSync(syncCtx, 2)
		cancel()
	}
	writeJSON(w, http.StatusOK, report)
}

func writeRepairStorageError(w http.ResponseWriter, err error) bool {
	switch {
	case errors.Is(err, storage.ErrRepairQuota):
		writeJSON(w, http.StatusInsufficientStorage, map[string]string{"code": "REPAIR_QUOTA_EXCEEDED", "error": err.Error()})
	case errors.Is(err, server.ErrRepairReceiptExpired):
		writeJSON(w, http.StatusGone, map[string]string{"code": "REPAIR_RECEIPT_EXPIRED", "error": err.Error()})
	default:
		return false
	}
	return true
}

func (s *Server) handleListEvents(w http.ResponseWriter, r *http.Request) {
	qp := r.URL.Query()
	nodeID := qp.Get("node_id")
	op := qp.Get("op")
	search := qp.Get("q")
	includePayload := parseBoolDefaultTrue(qp.Get("include_payload"))

	page, _ := strconv.Atoi(qp.Get("page"))
	pageSize, _ := strconv.Atoi(qp.Get("page_size"))
	if pageSize <= 0 {
		// Backward compatibility with legacy ?limit=N callers.
		pageSize, _ = strconv.Atoi(qp.Get("limit"))
	}
	if page <= 0 {
		page = 1
	}
	if pageSize <= 0 {
		pageSize = 80
	} else if pageSize > 500 {
		pageSize = 500
	}

	res := s.mgr.QueryEventsPaged(r.Context(), nodeID, op, search, page, pageSize, includePayload)
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleGetEventDetail(w http.ResponseWriter, r *http.Request) {
	nodeID := r.PathValue("nodeId")
	eventID := r.PathValue("eventId")
	item, err := s.mgr.GetEventDetail(r.Context(), nodeID, eventID)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if item == nil {
		writeErr(w, http.StatusNotFound, fmt.Errorf("未在节点 %s 上找到事件 %s", nodeID, eventID))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"event": item})
}

func (s *Server) handleListDLQ(w http.ResponseWriter, r *http.Request) {
	qp := r.URL.Query()
	status := qp.Get("status")
	nodeID := qp.Get("node_id")
	search := qp.Get("q")
	includePayload := parseBoolDefaultTrue(qp.Get("include_payload"))

	page, _ := strconv.Atoi(qp.Get("page"))
	pageSize, _ := strconv.Atoi(qp.Get("page_size"))
	if qp.Get("page") == "" && qp.Get("page_size") == "" {
		// Preserve legacy default (up to 100 items) when called without explicit pagination params.
		page = 1
		pageSize = 100
	}
	res := s.mgr.QueryDLQPaged(r.Context(), nodeID, status, search, page, pageSize, includePayload)
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleGetDLQDetail(w http.ResponseWriter, r *http.Request) {
	nodeID := r.PathValue("nodeId")
	dlqID := r.PathValue("dlqId")
	item, err := s.mgr.GetDLQDetail(r.Context(), nodeID, dlqID)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if item == nil {
		writeErr(w, http.StatusNotFound, fmt.Errorf("未在节点 %s 上找到死信记录 %s", nodeID, dlqID))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"item": item})
}

func (s *Server) handleRetryAllDLQ(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Minute)
	defer cancel()
	// Paginate per-node (directSingle) without fetching heavy event payloads so backlogs >1,000
	// are NOT silently truncated at MaxAuditQueryWindow and O(P^2) multi-node RPC fan-out is eliminated.
	var nodeIDs []string
	if cfg := s.mgr.Config(); cfg != nil {
		if cfg.IsGraphMode() && cfg.Graph != nil {
			for _, n := range cfg.Graph.AllNodesSorted() {
				if n != nil {
					nodeIDs = append(nodeIDs, n.ID)
				}
			}
		} else if cfg.Topology != nil {
			for _, n := range cfg.Topology.AllSorted() {
				if n != nil {
					nodeIDs = append(nodeIDs, n.ID)
				}
			}
		}
	}
	if len(nodeIDs) == 0 {
		nodeIDs = []string{"ALL"}
	}
	const (
		pageSize     = 200
		maxBatch     = 10000
		maxErrDetail = 200
	)
	itemsByNode := make(map[string][]cluster.ClusterDLQItem)
	totalItems := 0
	var errs []string
	seenQueryErr := make(map[string]bool)
	for _, nid := range nodeIDs {
		for page := 1; page <= 50 && totalItems < maxBatch; page++ {
			if ctx.Err() != nil {
				break
			}
			res := s.mgr.QueryDLQPaged(ctx, nid, "PENDING", "", page, pageSize, false)
			if page == 1 {
				for _, nc := range res.Coverage.Nodes {
					if nc.Status != "ok" && !seenQueryErr[nc.NodeID] {
						seenQueryErr[nc.NodeID] = true
						if len(errs) < maxErrDetail {
							msg := nc.Error
							if msg == "" {
								msg = nc.Status
							}
							errs = append(errs, fmt.Sprintf("%s (query %s): %s", nc.NodeID, nc.Status, msg))
						}
					}
				}
			}
			for _, it := range res.Items {
				if totalItems >= maxBatch {
					break
				}
				itemsByNode[it.NodeID] = append(itemsByNode[it.NodeID], it)
				totalItems++
			}
			if !res.HasMore || len(res.Items) == 0 {
				break
			}
		}
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, 8)
	retried := 0
	// Replay sequentially oldest-first within each node (preserving FK & causal order!) while parallelizing across nodes.
	for _, list := range itemsByNode {
		nodeItems := list
		sort.Slice(nodeItems, func(i, j int) bool {
			if !nodeItems[i].CreatedAt.Equal(nodeItems[j].CreatedAt) {
				return nodeItems[i].CreatedAt.Before(nodeItems[j].CreatedAt)
			}
			return nodeItems[i].DLQID < nodeItems[j].DLQID
		})
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			continue
		}
		wg.Add(1)
		go func(batch []cluster.ClusterDLQItem) {
			defer wg.Done()
			defer func() { <-sem }()
			for _, item := range batch {
				if ctx.Err() != nil {
					return
				}
				itemCtx, itemCancel := context.WithTimeout(ctx, 15*time.Second)
				err := s.mgr.RetryDLQ(itemCtx, item.NodeID, item.DLQID)
				itemCancel()
				mu.Lock()
				if err != nil {
					if len(errs) < maxErrDetail {
						errs = append(errs, fmt.Sprintf("%s/%s: %v", item.NodeID, item.DLQID, err))
					}
				} else {
					retried++
				}
				mu.Unlock()
			}
		}(nodeItems)
	}
	wg.Wait()
	writeJSON(w, http.StatusOK, map[string]any{
		"total_pending": totalItems,
		"retried":       retried,
		"errors":        errs,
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

func sanitizeClientError(err error) string {
	if err == nil {
		return ""
	}
	var peerErr *transport.PeerHTTPError
	if errors.As(err, &peerErr) {
		body := strings.TrimSpace(peerErr.Body)
		lower := strings.ToLower(body)
		if strings.HasPrefix(lower, "<html") || strings.HasPrefix(lower, "<!doctype") || len(body) > 512 {
			return fmt.Sprintf("peer %s returned HTTP %d", peerErr.PeerID, peerErr.StatusCode)
		}
	}
	msg := err.Error()
	if len(msg) > 1024 {
		msg = msg[:1024] + "..."
	}
	return msg
}

func writeErr(w http.ResponseWriter, status int, err error) {
	var maxErr *http.MaxBytesError
	if errors.As(err, &maxErr) {
		status = http.StatusRequestEntityTooLarge
	}
	writeJSON(w, status, map[string]string{"error": sanitizeClientError(err)})
}

// ListenAndServe starts the console HTTP(S) server with hardened timeouts and blocks until context cancellation.
func (s *Server) ListenAndServe(ctx context.Context, addr string) error {
	defer s.auditReports.close()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	if s.opts.TLSConfig != nil {
		ln = tls.NewListener(ln, s.opts.TLSConfig.Clone())
	}
	baseCtx, cancelBase := context.WithCancel(context.Background())
	defer cancelBase()
	srv := &http.Server{
		Addr:              addr,
		Handler:           s.Handler(),
		BaseContext:       func(net.Listener) context.Context { return baseCtx },
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      0, // Long-running audits/snapshots/repairs are bound by per-handler request ctx deadlines
		IdleTimeout:       90 * time.Second,
	}
	seedCtx, cancelSeed := context.WithCancel(ctx)
	seedDone := make(chan struct{})
	if s.consoleAuthEnabled() && s.mgr != nil {
		go func() {
			defer close(seedDone)
			backoff := 150 * time.Millisecond
			const maxBackoff = 5 * time.Second
			timer := time.NewTimer(backoff)
			defer timer.Stop()
			for {
				root := s.mgr.RootAgent()
				if root == nil || root.IsLeader() {
					callCtx, callCancel := context.WithTimeout(seedCtx, 10*time.Second)
					runCtx := callCtx
					canSeed := true
					if root != nil {
						runCtx, canSeed = root.LeaderWriteContext(callCtx)
					}
					var err error
					if canSeed {
						err = s.ensureDefaultAdminSeeded(runCtx)
					}
					callCancel()
					if canSeed && err == nil {
						return
					}
					if err != nil {
						log.Printf("[TreeSync Auth] WARN: leader default admin seeding retry pending: %v", err)
					}
					if backoff < maxBackoff {
						backoff *= 2
						if backoff > maxBackoff {
							backoff = maxBackoff
						}
					}
				} else {
					// Standby node: back off to 5s instead of spinning at 150ms indefinitely.
					backoff = maxBackoff
				}
				timer.Reset(backoff)
				select {
				case <-seedCtx.Done():
					return
				case <-timer.C:
				}
			}
		}()
	} else {
		close(seedDone)
	}
	defer func() {
		cancelSeed()
		<-seedDone
	}()

	serveDone := make(chan struct{})
	shutDone := make(chan struct{})
	go func() {
		defer close(shutDone)
		select {
		case <-ctx.Done():
			// Phase 1 (7s): graceful shutdown for short in-flight requests.
			shutCtx, cancel := context.WithTimeout(context.Background(), 7*time.Second)
			shutErr := srv.Shutdown(shutCtx)
			cancel()
			// Phase 2 (3s): cancel long-running handler contexts (compare/repair/bootstrap) and wait
			// briefly for them to unwind cleanly BEFORE force-closing sockets and releasing DB pools!
			cancelBase()
			if shutErr != nil {
				drainCtx, drainCancel := context.WithTimeout(context.Background(), 3*time.Second)
				if err2 := srv.Shutdown(drainCtx); err2 != nil {
					_ = srv.Close()
				}
				drainCancel()
			}
		case <-serveDone:
		}
	}()
	err = srv.Serve(ln)
	close(serveDone)
	<-shutDone
	if err == http.ErrServerClosed {
		return nil
	}
	return err
}
