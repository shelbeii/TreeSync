//go:build graph_e2e

package e2e

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
)

const (
	graphConsoleURL       = "http://127.0.0.1:29320"
	graphAdminUser        = "admin"
	graphAdminInitPwd     = "Admin@123"
	graphAdminRotatedPwd  = "Admin#GraphE2E2026!"
	graphOperatorUser     = "graph_op"
	graphOperatorPwd      = "GraphOp#2026!"
	graphViewerUser       = "graph_view"
	graphViewerPwd        = "GraphView#2026!"
)

type graphNodeDBSpec struct {
	Driver  string
	DSN     string
	MetaDSN string
}

var graphNodeDBs = map[string]graphNodeDBSpec{
	"hq-main": {
		Driver:  "mysql",
		DSN:     "treesync:treesync123@tcp(127.0.0.1:33401)/treesync_biz?parseTime=true&charset=utf8mb4",
		MetaDSN: "treesync:treesync123@tcp(127.0.0.1:33401)/treesync_meta?parseTime=true&charset=utf8mb4",
	},
	"branch-east": {
		Driver:  "mysql",
		DSN:     "treesync:treesync123@tcp(127.0.0.1:33402)/treesync_biz?parseTime=true&charset=utf8mb4",
		MetaDSN: "treesync:treesync123@tcp(127.0.0.1:33402)/treesync_meta?parseTime=true&charset=utf8mb4",
	},
	"station-sh": {
		Driver:  "pgx",
		DSN:     "postgres://treesync:treesync123@127.0.0.1:54403/treesync_biz?sslmode=disable",
		MetaDSN: "postgres://treesync:treesync123@127.0.0.1:54403/treesync_biz?sslmode=disable&search_path=treesync_meta",
	},
	"dc-beijing": {
		Driver:  "mysql",
		DSN:     "treesync:treesync123@tcp(127.0.0.1:33404)/treesync_biz?parseTime=true&charset=utf8mb4",
		MetaDSN: "treesync:treesync123@tcp(127.0.0.1:33404)/treesync_meta?parseTime=true&charset=utf8mb4",
	},
	"dc-shenzhen": {
		Driver:  "mysql",
		DSN:     "treesync:treesync123@tcp(127.0.0.1:33405)/treesync_biz?parseTime=true&charset=utf8mb4",
		MetaDSN: "treesync:treesync123@tcp(127.0.0.1:33405)/treesync_meta?parseTime=true&charset=utf8mb4",
	},
	"dc-hangzhou": {
		Driver:  "pgx",
		DSN:     "postgres://treesync:treesync123@127.0.0.1:54406/treesync_biz?sslmode=disable",
		MetaDSN: "postgres://treesync:treesync123@127.0.0.1:54406/treesync_biz?sslmode=disable&search_path=treesync_meta",
	},
	"shop-alpha": {
		Driver:  "mysql",
		DSN:     "treesync:treesync123@tcp(127.0.0.1:33407)/treesync_biz?parseTime=true&charset=utf8mb4",
		MetaDSN: "treesync:treesync123@tcp(127.0.0.1:33407)/treesync_meta?parseTime=true&charset=utf8mb4",
	},
	"shop-beta": {
		Driver:  "pgx",
		DSN:     "postgres://treesync:treesync123@127.0.0.1:54408/treesync_biz?sslmode=disable",
		MetaDSN: "postgres://treesync:treesync123@127.0.0.1:54408/treesync_biz?sslmode=disable&search_path=treesync_meta",
	},
	"bi-warehouse": {
		Driver:  "mysql",
		DSN:     "treesync:treesync123@tcp(127.0.0.1:33409)/treesync_biz?parseTime=true&charset=utf8mb4",
		MetaDSN: "treesync:treesync123@tcp(127.0.0.1:33409)/treesync_meta?parseTime=true&charset=utf8mb4",
	},
	"archive-cold": {
		Driver:  "mysql",
		DSN:     "treesync:treesync123@tcp(127.0.0.1:33410)/treesync_biz?parseTime=true&charset=utf8mb4",
		MetaDSN: "treesync:treesync123@tcp(127.0.0.1:33410)/treesync_meta?parseTime=true&charset=utf8mb4",
	},
}

var (
	graphTokMu    sync.Mutex
	graphTokCache string
)

func openGraphDB(t *testing.T, nodeID string) *sql.DB {
	t.Helper()
	spec, ok := graphNodeDBs[nodeID]
	if !ok {
		t.Fatalf("unknown graph node %q", nodeID)
	}
	db, err := sql.Open(spec.Driver, spec.DSN)
	if err != nil {
		t.Fatalf("open %s (%s): %v", nodeID, spec.Driver, err)
	}
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(4)
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Ping(); err != nil {
		t.Fatalf("ping %s (%s): %v", nodeID, spec.Driver, err)
	}
	return db
}

func openGraphMetaDB(t *testing.T, nodeID string) *sql.DB {
	t.Helper()
	spec, ok := graphNodeDBs[nodeID]
	if !ok {
		t.Fatalf("unknown graph node %q", nodeID)
	}
	db, err := sql.Open(spec.Driver, spec.MetaDSN)
	if err != nil {
		t.Fatalf("open meta %s (%s): %v", nodeID, spec.Driver, err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Ping(); err != nil {
		t.Fatalf("ping meta %s (%s): %v", nodeID, spec.Driver, err)
	}
	return db
}

func isPGNode(nodeID string) bool {
	return graphNodeDBs[nodeID].Driver == "pgx"
}

// rebindSQL translates ? placeholders to $1, $2, ... when targeting PostgreSQL.
func rebindSQL(nodeID, query string) string {
	if !isPGNode(nodeID) {
		return query
	}
	var b strings.Builder
	argIdx := 1
	for i := 0; i < len(query); i++ {
		if query[i] == '?' {
			fmt.Fprintf(&b, "$%d", argIdx)
			argIdx++
		} else {
			b.WriteByte(query[i])
		}
	}
	return b.String()
}

func graphExec(t *testing.T, nodeID string, db *sql.DB, query string, args ...any) {
	t.Helper()
	if _, err := db.Exec(rebindSQL(nodeID, query), args...); err != nil {
		t.Fatalf("exec on %s failed (%s): %v", nodeID, query, err)
	}
}

func graphQueryInt(t *testing.T, nodeID string, db *sql.DB, query string, args ...any) int {
	t.Helper()
	var n int
	if err := db.QueryRow(rebindSQL(nodeID, query), args...).Scan(&n); err != nil {
		t.Fatalf("query int on %s failed (%s): %v", nodeID, query, err)
	}
	return n
}

func graphQueryString(t *testing.T, nodeID string, db *sql.DB, query string, args ...any) (string, bool) {
	t.Helper()
	var s string
	err := db.QueryRow(rebindSQL(nodeID, query), args...).Scan(&s)
	if err == sql.ErrNoRows {
		return "", false
	}
	if err != nil {
		t.Fatalf("query string on %s failed (%s): %v", nodeID, query, err)
	}
	return s, true
}

func waitGraphCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for: %s", timeout, desc)
}

func graphLoginWith(t *testing.T, username, password string) (int, string, bool, []byte) {
	t.Helper()
	cli := &http.Client{Timeout: 10 * time.Second}
	body, _ := json.Marshal(map[string]string{"username": username, "password": password})
	req, err := http.NewRequest(http.MethodPost, graphConsoleURL+"/api/v1/auth/login", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := cli.Do(req)
	if err != nil {
		t.Fatalf("login %s failed: %v", username, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, "", false, raw
	}
	var out struct {
		Token string `json:"token"`
		User  struct {
			MustChangePassword bool `json:"must_change_password"`
		} `json:"user"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode login response: %v (%s)", err, string(raw))
	}
	return resp.StatusCode, out.Token, out.User.MustChangePassword, raw
}

func graphAdminToken(t *testing.T) string {
	t.Helper()
	graphTokMu.Lock()
	if graphTokCache != "" {
		tok := graphTokCache
		graphTokMu.Unlock()
		return tok
	}
	graphTokMu.Unlock()

	code, tok, mustChange, raw := graphLoginWith(t, graphAdminUser, graphAdminRotatedPwd)
	curPwd := graphAdminRotatedPwd
	if code != http.StatusOK {
		code, tok, mustChange, raw = graphLoginWith(t, graphAdminUser, graphAdminInitPwd)
		curPwd = graphAdminInitPwd
	}
	if code != http.StatusOK || tok == "" {
		t.Fatalf("graph admin login failed (HTTP %d): %s", code, string(raw))
	}
	if mustChange {
		cli := &http.Client{Timeout: 10 * time.Second}
		body, _ := json.Marshal(map[string]string{
			"current_password": curPwd,
			"new_password":     graphAdminRotatedPwd,
		})
		req, _ := http.NewRequest(http.MethodPost, graphConsoleURL+"/api/v1/auth/change-password", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := cli.Do(req)
		if err != nil {
			t.Fatalf("change-password failed: %v", err)
		}
		defer resp.Body.Close()
		chRaw, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("change-password HTTP %d: %s", resp.StatusCode, string(chRaw))
		}
		var chOut struct {
			Token string `json:"token"`
		}
		if json.Unmarshal(chRaw, &chOut) == nil && chOut.Token != "" {
			tok = chOut.Token
		}
	}

	graphTokMu.Lock()
	graphTokCache = tok
	graphTokMu.Unlock()
	return tok
}

func resetGraphTokenCache() {
	graphTokMu.Lock()
	graphTokCache = ""
	graphTokMu.Unlock()
}

func graphAPIWithToken(t *testing.T, token, method, path string, body any, out any) (int, []byte) {
	t.Helper()
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, graphConsoleURL+path, r)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	cli := &http.Client{Timeout: 45 * time.Second}
	resp, err := cli.Do(req)
	if err != nil {
		t.Fatalf("HTTP %s %s failed: %v", method, path, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if out != nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
		if err := json.Unmarshal(raw, out); err != nil {
			t.Fatalf("decode %s %s (HTTP %d): %v\nbody=%s", method, path, resp.StatusCode, err, string(raw))
		}
	}
	return resp.StatusCode, raw
}

func graphAPI(t *testing.T, method, path string, body any, out any) (int, []byte) {
	t.Helper()
	return graphAPIWithToken(t, graphAdminToken(t), method, path, body, out)
}

func dockerCmd(t *testing.T, args ...string) string {
	t.Helper()
	cmd := exec.Command("docker", args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("docker %s failed: %v\n%s", strings.Join(args, " "), err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func graphCompareEdge(t *testing.T, edgeID, tableName string) (bool, []map[string]any) {
	t.Helper()
	var body any
	if tableName != "" {
		body = map[string]string{"table_name": tableName}
	}
	var resp struct {
		EdgeID     string           `json:"edge_id"`
		Consistent bool             `json:"consistent"`
		Reports    []map[string]any `json:"reports"`
	}
	code, raw := graphAPI(t, http.MethodPost, "/api/v1/graph/edges/"+edgeID+"/compare", body, &resp)
	if code != http.StatusOK {
		t.Fatalf("CompareEdge(%s, %s) HTTP %d: %s", edgeID, tableName, code, string(raw))
	}
	return resp.Consistent, resp.Reports
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func maxOutboxSeqOnNode(t *testing.T, nodeID string) int64 {
	t.Helper()
	mdb := openGraphMetaDB(t, nodeID)
	var seq sql.NullInt64
	table := "_sync_outbox"
	if isPGNode(nodeID) {
		table = "treesync_meta._sync_outbox"
	}
	if err := mdb.QueryRow("SELECT COALESCE(MAX(seq_id), 0) FROM " + table).Scan(&seq); err != nil {
		t.Fatalf("max outbox seq on %s: %v", nodeID, err)
	}
	return seq.Int64
}

// ============================================================================
// TestGraphE2E01: Auth, RBAC, 10-Container Multi-DB Cluster Health & Zero-Intrusion
// ============================================================================
func TestGraphE2E01_AuthRBACAndClusterHealth(t *testing.T) {
	// 1. Unauthenticated call must return 401
	code, _ := graphAPIWithToken(t, "", http.MethodGet, "/api/v1/graph/overview", nil, nil)
	if code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthenticated /api/v1/graph/overview, got %d", code)
	}

	// 2. Admin login + forced password rotation + verify all 10 heterogeneous nodes online
	var ov struct {
		Mode             string `json:"mode"`
		ConfigVersion    int64  `json:"config_version"`
		TotalNodes       int    `json:"total_nodes"`
		OnlineNodes      int    `json:"online_nodes"`
		TotalEdges       int    `json:"total_edges"`
		ActiveEdges      int    `json:"active_edges"`
		TotalSubgraphs   int    `json:"total_subgraphs"`
		PendingConflicts int64  `json:"pending_conflicts"`
		PendingDLQ       int64  `json:"pending_dlq"`
		Validation       struct {
			Valid  bool  `json:"valid"`
			Errors []any `json:"errors"`
		} `json:"validation"`
		Nodes []struct {
			NodeID      string `json:"node_id"`
			Status      string `json:"status"`
			Driver      string `json:"driver"`
			CaptureMode string `json:"capture_mode"`
			ProbeError  string `json:"probe_error"`
		} `json:"nodes"`
	}
	waitGraphCondition(t, 45*time.Second, "all 10 GraphSync nodes online (including firewalled shop-beta & SSH-bastion archive-cold)", func() bool {
		c, _ := graphAPI(t, http.MethodGet, "/api/v1/graph/overview", nil, &ov)
		return c == http.StatusOK && ov.OnlineNodes == 10 && ov.TotalNodes == 10
	})
	if ov.Mode != "graph" {
		t.Fatalf("expected mode=graph, got %q", ov.Mode)
	}
	if ov.TotalEdges != 6 || ov.ActiveEdges != 6 {
		t.Fatalf("expected 6/6 active initial edges, got %d/%d", ov.ActiveEdges, ov.TotalEdges)
	}
	if !ov.Validation.Valid || len(ov.Validation.Errors) != 0 {
		t.Fatalf("expected valid initial graph with 0 errors, got valid=%v errors=%v", ov.Validation.Valid, ov.Validation.Errors)
	}
	t.Logf("[E2E01] Cluster healthy: %d/%d nodes online across %d subgraphs, %d edges, config v%d",
		ov.OnlineNodes, ov.TotalNodes, ov.TotalSubgraphs, ov.TotalEdges, ov.ConfigVersion)

	// 3. Create operator & viewer accounts and enforce RBAC on /api/v1/graph/*
	for _, u := range []map[string]any{
		{"username": graphOperatorUser, "password": graphOperatorPwd, "role": "operator", "display_name": "Graph Operator"},
		{"username": graphViewerUser, "password": graphViewerPwd, "role": "viewer", "display_name": "Graph Viewer"},
	} {
		c, raw := graphAPI(t, http.MethodPost, "/api/v1/users", u, nil)
		if c != http.StatusCreated && c != http.StatusOK && c != http.StatusConflict {
			t.Fatalf("create user %s failed (HTTP %d): %s", u["username"], c, string(raw))
		}
	}
	loginRotated := func(user, pwd string) string {
		c, tok, mustCh, raw := graphLoginWith(t, user, pwd)
		if c != http.StatusOK || tok == "" {
			t.Fatalf("login %s failed (HTTP %d): %s", user, c, string(raw))
		}
		if mustCh {
			newPwd := pwd + "9"
			chCode, chRaw := graphAPIWithToken(t, tok, http.MethodPost, "/api/v1/auth/change-password", map[string]string{
				"current_password": pwd,
				"new_password":     newPwd,
			}, nil)
			if chCode != http.StatusOK {
				t.Fatalf("rotate %s pwd HTTP %d: %s", user, chCode, string(chRaw))
			}
			_, tok, _, _ = graphLoginWith(t, user, newPwd)
		}
		return tok
	}
	viewerTok := loginRotated(graphViewerUser, graphViewerPwd)
	opTok := loginRotated(graphOperatorUser, graphOperatorPwd)

	if c, _ := graphAPIWithToken(t, viewerTok, http.MethodGet, "/api/v1/graph/state", nil, nil); c != http.StatusOK {
		t.Fatalf("viewer GET /api/v1/graph/state expected 200, got %d", c)
	}
	if c, _ := graphAPIWithToken(t, viewerTok, http.MethodPut, "/api/v1/graph/layout", map[string]any{"positions": map[string]any{}}, nil); c != http.StatusForbidden {
		t.Fatalf("viewer PUT /api/v1/graph/layout expected 403, got %d", c)
	}
	if c, _ := graphAPIWithToken(t, viewerTok, http.MethodPost, "/api/v1/graph/publish", map[string]any{}, nil); c != http.StatusForbidden {
		t.Fatalf("viewer POST /api/v1/graph/publish expected 403, got %d", c)
	}
	if c, raw := graphAPIWithToken(t, opTok, http.MethodPut, "/api/v1/graph/layout", map[string]any{
		"positions": map[string]any{"hq-main": map[string]float64{"x": 190, "y": 60}},
	}, nil); c != http.StatusOK {
		t.Fatalf("operator PUT /api/v1/graph/layout expected 200, got %d: %s", c, string(raw))
	}

	// 4. Verify zero-trigger Binlog on dc-beijing AND strict sidecar isolation on all 10 DBs
	bjDB := openGraphDB(t, "dc-beijing")
	trigCount := graphQueryInt(t, "dc-beijing", bjDB,
		"SELECT COUNT(*) FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = 'treesync_biz' AND TRIGGER_NAME LIKE '_sync_%'")
	if trigCount != 0 {
		t.Fatalf("dc-beijing (mysql_binlog) must have 0 CDC triggers on treesync_biz, found %d", trigCount)
	}
	for nodeID := range graphNodeDBs {
		db := openGraphDB(t, nodeID)
		var polluted int
		if isPGNode(nodeID) {
			polluted = graphQueryInt(t, nodeID, db,
				"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'public' AND table_name LIKE '_sync_%'")
		} else {
			polluted = graphQueryInt(t, nodeID, db,
				"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'treesync_biz' AND table_name LIKE '_sync_%'")
		}
		if polluted != 0 {
			t.Fatalf("node %s polluted business DB/schema with %d _sync_* tables (expected 0; dedicated treesync_meta required)", nodeID, polluted)
		}
	}
	t.Logf("[E2E01] Verified RBAC, zero-trigger mysql_binlog on dc-beijing, and 10/10 strict treesync_meta sidecar isolation!")
}

// ============================================================================
// TestGraphE2E02: Subgraph 1 — Heterogeneous 3-Tier Tree (MySQL 8.4 <-> MariaDB 11.4 <-> PG 17)
// ============================================================================
func TestGraphE2E02_Subgraph1HeterogeneousTreeSync(t *testing.T) {
	hqDB := openGraphDB(t, "hq-main")
	brDB := openGraphDB(t, "branch-east")
	shDB := openGraphDB(t, "station-sh")
	bjDB := openGraphDB(t, "dc-beijing")
	biDB := openGraphDB(t, "bi-warehouse")

	// 1. Insert active order + LOCAL_DRAFT on PG 17 station-sh -> propagate up to MariaDB & MySQL 8.4
	graphExec(t, "station-sh", shDB,
		"INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by) VALUES (?,?,?,?,?,?,?,?)",
		"WO-HET-01", "station-sh", "上海PG站巡检", "OPEN", 4500.5, "PG原始备注", "PG-SECRET-CACHE", "station-sh")
	graphExec(t, "station-sh", shDB,
		"INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by) VALUES (?,?,?,?,?,?,?,?)",
		"WO-HET-DRAFT", "station-sh", "本地草稿不应同步", "LOCAL_DRAFT", 10.0, "草稿", "DRAFT-TAG", "station-sh")

	waitGraphCondition(t, 20*time.Second, "WO-HET-01 synced PG17 -> MariaDB11.4 -> MySQL8.4", func() bool {
		_, ok1 := graphQueryString(t, "branch-east", brDB, "SELECT title FROM biz_work_orders WHERE order_id = ?", "WO-HET-01")
		_, ok2 := graphQueryString(t, "hq-main", hqDB, "SELECT title FROM biz_work_orders WHERE order_id = ?", "WO-HET-01")
		return ok1 && ok2
	})

	// Verify ExcludeColumns stripped local_cache_tag
	hqTag, _ := graphQueryString(t, "hq-main", hqDB, "SELECT local_cache_tag FROM biz_work_orders WHERE order_id = ?", "WO-HET-01")
	if hqTag != "" {
		t.Fatalf("expected ExcludeColumns to strip local_cache_tag on hq-main, got %q", hqTag)
	}
	// Verify LOCAL_DRAFT filtered out
	if n := graphQueryInt(t, "hq-main", hqDB, "SELECT COUNT(*) FROM biz_work_orders WHERE order_id = ?", "WO-HET-DRAFT"); n != 0 {
		t.Fatalf("LOCAL_DRAFT must not sync to hq-main, found %d", n)
	}
	// Verify strict Subgraph isolation (SG1 data must NEVER leak to SG2 or SG3)
	if n := graphQueryInt(t, "dc-beijing", bjDB, "SELECT COUNT(*) FROM biz_work_orders WHERE order_id = ?", "WO-HET-01"); n != 0 {
		t.Fatalf("Subgraph 1 row leaked into Subgraph 2 dc-beijing!")
	}
	if n := graphQueryInt(t, "bi-warehouse", biDB, "SELECT COUNT(*) FROM biz_work_orders WHERE order_id = ?", "WO-HET-01"); n != 0 {
		t.Fatalf("Subgraph 1 row leaked into Subgraph 3 bi-warehouse!")
	}

	// 2. Filter-Entry Promotion (LOCAL_DRAFT -> OPEN) and Filter-Exit REVOKE_DELETE (OPEN -> LOCAL_DRAFT)
	graphExec(t, "station-sh", shDB, "UPDATE biz_work_orders SET status = ? WHERE order_id = ?", "OPEN", "WO-HET-DRAFT")
	waitGraphCondition(t, 20*time.Second, "WO-HET-DRAFT filter-entry promoted to hq-main", func() bool {
		return graphQueryInt(t, "hq-main", hqDB, "SELECT COUNT(*) FROM biz_work_orders WHERE order_id = ?", "WO-HET-DRAFT") == 1
	})
	graphExec(t, "station-sh", shDB, "UPDATE biz_work_orders SET status = ? WHERE order_id = ?", "LOCAL_DRAFT", "WO-HET-DRAFT")
	waitGraphCondition(t, 20*time.Second, "WO-HET-DRAFT filter-exit REVOKE_DELETE removed from hq-main & branch-east", func() bool {
		return graphQueryInt(t, "hq-main", hqDB, "SELECT COUNT(*) FROM biz_work_orders WHERE order_id = ?", "WO-HET-DRAFT") == 0 &&
			graphQueryInt(t, "branch-east", brDB, "SELECT COUNT(*) FROM biz_work_orders WHERE order_id = ?", "WO-HET-DRAFT") == 0
	})
	if n := graphQueryInt(t, "station-sh", shDB, "SELECT COUNT(*) FROM biz_work_orders WHERE order_id = ?", "WO-HET-DRAFT"); n != 1 {
		t.Fatalf("WO-HET-DRAFT must remain locally on station-sh after filter-exit revoke")
	}

	// 3. Concurrent CRDT FIELD_MERGE across MySQL 8.4 <-> MariaDB 11.4 <-> PG 17
	// Pause middle hop branch-east briefly so hq-main & station-sh diverge concurrently, then resume!
	dockerCmd(t, "pause", "ts-graph-branch-east")
	graphExec(t, "hq-main", hqDB, "UPDATE biz_work_orders SET title = ? WHERE order_id = ?", "总部并发修改标题", "WO-HET-01")
	graphExec(t, "station-sh", shDB, "UPDATE biz_work_orders SET notes = ? WHERE order_id = ?", "上海站并发修改备注", "WO-HET-01")
	// Also test NODE_PRIORITY_WINS on sys_dict (P100 hq-main beats P60 station-sh)
	graphExec(t, "hq-main", hqDB, "INSERT INTO sys_dict(dict_key, dict_group, dict_value, remark) VALUES (?,?,?,?)",
		"PRIO_KEY_01", "SYSTEM", "HQ_AUTHORITATIVE_P100", "hq-main")
	time.Sleep(120 * time.Millisecond) // station-sh has a LATER wall clock, yet lower priority (60 < 100)!
	graphExec(t, "station-sh", shDB, "INSERT INTO sys_dict(dict_key, dict_group, dict_value, remark) VALUES (?,?,?,?)",
		"PRIO_KEY_01", "SYSTEM", "STATION_LOW_P60", "station-sh")
	dockerCmd(t, "unpause", "ts-graph-branch-east")

	waitGraphCondition(t, 25*time.Second, "FIELD_MERGE and NODE_PRIORITY_WINS converged across MySQL8.4/MariaDB11.4/PG17", func() bool {
		for _, pair := range []struct {
			id string
			db *sql.DB
		}{{"hq-main", hqDB}, {"branch-east", brDB}, {"station-sh", shDB}} {
			var title, notes string
			if err := pair.db.QueryRow(rebindSQL(pair.id, "SELECT title, notes FROM biz_work_orders WHERE order_id = ?"), "WO-HET-01").Scan(&title, &notes); err != nil {
				return false
			}
			if title != "总部并发修改标题" || notes != "上海站并发修改备注" {
				return false
			}
			val, ok := graphQueryString(t, pair.id, pair.db, "SELECT dict_value FROM sys_dict WHERE dict_key = ?", "PRIO_KEY_01")
			if !ok || val != "HQ_AUTHORITATIVE_P100" {
				return false
			}
		}
		return true
	})
	t.Logf("[E2E02] Subgraph 1 heterogeneous 3-tier tree verified: PG17 <-> MariaDB11.4 <-> MySQL8.4, FIELD_MERGE, NODE_PRIORITY_WINS, ExcludeColumns, Filter Entry/Exit REVOKE_DELETE!")
}

// ============================================================================
// TestGraphE2E03: Subgraph 2 — MySQL 8.4 Native Binlog <-> MySQL 8.0 Active-Active + Manual Conflict
// ============================================================================
func TestGraphE2E03_Subgraph2BinlogActiveActiveAndConflict(t *testing.T) {
	bjDB := openGraphDB(t, "dc-beijing")
	szDB := openGraphDB(t, "dc-shenzhen")

	// 1. Real-time bidirectional sync over Reverse WS Tunnel (MySQL 8.4 Binlog <-> MySQL 8.0 Trigger)
	graphExec(t, "dc-beijing", bjDB,
		"INSERT INTO biz_orders(order_id, customer_name, phone, email, id_card, contact_token, status, amount, secret_cost, notes) VALUES (?,?,?,?,?,?,?,?,?,?)",
		"AA-BINLOG-01", "北京客户", "13800001111", "bj@dc.cn", "110101199001011111", "bj-tok", "PAID", 1888.5, 620.0, "来自MySQL8.4 Binlog")
	graphExec(t, "dc-shenzhen", szDB,
		"INSERT INTO biz_orders(order_id, customer_name, phone, email, id_card, contact_token, status, amount, secret_cost, notes) VALUES (?,?,?,?,?,?,?,?,?,?)",
		"AA-TRIG-01", "深圳客户", "13900002222", "sz@dc.cn", "440301199202022222", "sz-tok", "PAID", 2999.0, 950.0, "来自MySQL8.0 Trigger")

	waitGraphCondition(t, 20*time.Second, "Active-Active Binlog <-> Trigger orders converged", func() bool {
		return graphQueryInt(t, "dc-shenzhen", szDB, "SELECT COUNT(*) FROM biz_orders WHERE order_id = ?", "AA-BINLOG-01") == 1 &&
			graphQueryInt(t, "dc-beijing", bjDB, "SELECT COUNT(*) FROM biz_orders WHERE order_id = ?", "AA-TRIG-01") == 1
	})

	// 2. Concurrent FIELD_MERGE across Binlog <-> Trigger
	dockerCmd(t, "pause", "ts-graph-dc-shenzhen")
	graphExec(t, "dc-beijing", bjDB, "UPDATE biz_orders SET notes = ? WHERE order_id = ?", "北京Binlog改备注", "AA-BINLOG-01")
	graphExec(t, "dc-shenzhen", szDB, "UPDATE biz_orders SET amount = ? WHERE order_id = ?", 3333.25, "AA-BINLOG-01")
	// 3. Simultaneously stage a MANUAL_REVIEW conflict on biz_finance_audit!
	dockerCmd(t, "unpause", "ts-graph-dc-shenzhen")

	waitGraphCondition(t, 20*time.Second, "Active-Active FIELD_MERGE converged", func() bool {
		for _, pair := range []struct {
			id string
			db *sql.DB
		}{{"dc-beijing", bjDB}, {"dc-shenzhen", szDB}} {
			var notes string
			var amt float64
			if err := pair.db.QueryRow("SELECT notes, amount FROM biz_orders WHERE order_id = ?", "AA-BINLOG-01").Scan(&notes, &amt); err != nil {
				return false
			}
			if notes != "北京Binlog改备注" || amt != 3333.25 {
				return false
			}
		}
		return true
	})

	// Stage deterministic MANUAL_REVIEW conflict on biz_finance_audit
	graphExec(t, "dc-beijing", bjDB,
		"INSERT INTO biz_finance_audit(audit_id, station_id, subject, amount, approval_state, remark) VALUES (?,?,?,?,?,?)",
		"FIN-CONFLICT-01", "dc-beijing", "跨中心财务核销", 10000.0, "PENDING", "初始金额")
	waitGraphCondition(t, 15*time.Second, "FIN-CONFLICT-01 baseline synced to dc-shenzhen", func() bool {
		return graphQueryInt(t, "dc-shenzhen", szDB, "SELECT COUNT(*) FROM biz_finance_audit WHERE audit_id = ?", "FIN-CONFLICT-01") == 1
	})

	dockerCmd(t, "pause", "ts-graph-dc-shenzhen")
	graphExec(t, "dc-beijing", bjDB, "UPDATE biz_finance_audit SET amount = ?, remark = ? WHERE audit_id = ?", 12500.0, "北京财务修订", "FIN-CONFLICT-01")
	graphExec(t, "dc-shenzhen", szDB, "UPDATE biz_finance_audit SET amount = ?, remark = ? WHERE audit_id = ?", 15800.0, "深圳财务修订", "FIN-CONFLICT-01")
	dockerCmd(t, "unpause", "ts-graph-dc-shenzhen")

	var conflictID, conflictNode string
	waitGraphCondition(t, 25*time.Second, "MANUAL_REVIEW conflict queued via Control Plane remote query", func() bool {
		var page struct {
			Conflicts []struct {
				ConflictID string `json:"conflict_id"`
				NodeID     string `json:"node_id"`
				PKValue    string `json:"pk_value"`
				Status     string `json:"status"`
			} `json:"conflicts"`
		}
		c, _ := graphAPI(t, http.MethodGet, "/api/v1/conflicts?status=PENDING", nil, &page)
		if c != http.StatusOK {
			return false
		}
		for _, item := range page.Conflicts {
			if item.PKValue == "FIN-CONFLICT-01" && item.Status == "PENDING" {
				conflictID = item.ConflictID
				conflictNode = item.NodeID
				return true
			}
		}
		return false
	})

	// Resolve manual conflict via Control Plane remote proxy using CUSTOM_MERGE
	resCode, resRaw := graphAPI(t, http.MethodPost, "/api/v1/conflicts/"+conflictNode+"/"+conflictID+"/resolve", map[string]any{
		"choice": "CUSTOM_MERGE",
		"custom_data": map[string]any{
			"audit_id":       "FIN-CONFLICT-01",
			"station_id":     "dc-beijing",
			"subject":        "跨中心财务核销",
			"amount":         14000.0,
			"approval_state": "APPROVED",
			"remark":         "人工仲裁终审金额14000",
		},
	}, nil)
	if resCode != http.StatusOK {
		t.Fatalf("resolve remote conflict %s on %s failed (HTTP %d): %s", conflictID, conflictNode, resCode, string(resRaw))
	}

	// If the peer also recorded a symmetric pending conflict for the same row, resolve or verify convergence
	waitGraphCondition(t, 25*time.Second, "resolved MANUAL_REVIEW converged on both dc-beijing & dc-shenzhen", func() bool {
		// Auto-clear any symmetric pending conflict on the other node if both queued simultaneously
		var page struct {
			Conflicts []struct {
				ConflictID string `json:"conflict_id"`
				NodeID     string `json:"node_id"`
				PKValue    string `json:"pk_value"`
				Status     string `json:"status"`
			} `json:"conflicts"`
		}
		if c, _ := graphAPI(t, http.MethodGet, "/api/v1/conflicts?status=PENDING", nil, &page); c == http.StatusOK {
			for _, item := range page.Conflicts {
				if item.PKValue == "FIN-CONFLICT-01" && item.Status == "PENDING" {
					_, _ = graphAPI(t, http.MethodPost, "/api/v1/conflicts/"+item.NodeID+"/"+item.ConflictID+"/resolve", map[string]any{
						"choice": "KEEP_LOCAL",
					}, nil)
				}
			}
		}
		for _, pair := range []struct {
			id string
			db *sql.DB
		}{{"dc-beijing", bjDB}, {"dc-shenzhen", szDB}} {
			var amt float64
			var state string
			if err := pair.db.QueryRow("SELECT amount, approval_state FROM biz_finance_audit WHERE audit_id = ?", "FIN-CONFLICT-01").Scan(&amt, &state); err != nil {
				return false
			}
			if amt != 14000.0 || state != "APPROVED" {
				return false
			}
		}
		return true
	})
	t.Logf("[E2E03] Subgraph 2 MySQL8.4 Binlog <-> MySQL8.0 Active-Active + remote MANUAL_REVIEW conflict resolution verified!")
}

// ============================================================================
// TestGraphE2E04: Subgraph 3 — Fan-In Colliding PK, Reverse-Pull Firewall, All 6 Transforms, Cron + SSH Bastion
// ============================================================================
func TestGraphE2E04_Subgraph3FanInFirewallReversePullMaskingAndCronBastion(t *testing.T) {
	alphaDB := openGraphDB(t, "shop-alpha")
	betaDB := openGraphDB(t, "shop-beta")
	biDB := openGraphDB(t, "bi-warehouse")
	archDB := openGraphDB(t, "archive-cold")

	// 1. ProbeEdge real container-level firewall detection on edge-beta-bi
	var probe struct {
		SourceToTargetOK     bool   `json:"source_to_target_ok"`
		TargetToSourceOK     bool   `json:"target_to_source_ok"`
		RecommendedDial      string `json:"recommended_dial"`
		RecommendedTransport string `json:"recommended_transport"`
	}
	pCode, pRaw := graphAPI(t, http.MethodPost, "/api/v1/graph/edges/edge-beta-bi/probe", nil, &probe)
	if pCode != http.StatusOK {
		t.Fatalf("ProbeEdge(edge-beta-bi) HTTP %d: %s", pCode, string(pRaw))
	}
	if probe.SourceToTargetOK || !probe.TargetToSourceOK || probe.RecommendedDial != "target_to_source" {
		t.Fatalf("expected directional firewall probe s2t=false t2s=true rec=target_to_source, got %+v", probe)
	}
	t.Logf("[E2E04] Real Docker firewall ProbeEdge(edge-beta-bi) verified: s2t=%v t2s=%v recommended=%s (%s)",
		probe.SourceToTargetOK, probe.TargetToSourceOK, probe.RecommendedDial, probe.RecommendedTransport)

	// 2. Multi-source Fan-In with DELIBERATELY COLLIDING PK "ORD-FANIN-001" across MySQL 8.4 + PG 17 -> MySQL 8.4 ods_orders!
	graphExec(t, "shop-alpha", alphaDB,
		"INSERT INTO biz_orders(order_id, customer_name, phone, email, id_card, contact_token, status, amount, secret_cost, notes) VALUES (?,?,?,?,?,?,?,?,?,?)",
		"ORD-FANIN-001", "王五华东", "13812345678", "wangwu@east.cn", "310101199001011234", "token-east-001", "PAID", 599.5, 210.0, "华东MySQL来源")
	graphExec(t, "shop-alpha", alphaDB,
		"INSERT INTO biz_orders(order_id, customer_name, phone, email, id_card, contact_token, status, amount, secret_cost, notes) VALUES (?,?,?,?,?,?,?,?,?,?)",
		"ORD-FANIN-DRAFT", "草稿订单", "13000000000", "draft@east.cn", "110101200001010000", "token-draft", "DRAFT", 0.0, 0.0, "应被过滤")
	graphExec(t, "shop-beta", betaDB,
		"INSERT INTO biz_orders(order_id, customer_name, phone, email, id_card, contact_token, status, amount, secret_cost, notes) VALUES (?,?,?,?,?,?,?,?,?,?)",
		"ORD-FANIN-001", "赵六华南", "13987654321", "zhaoliu@south.cn", "440301199202025678", "token-south-001", "PAID", 899.25, 350.0, "华南PG反拉来源")

	waitGraphCondition(t, 25*time.Second, "Both Fan-In colliding PKs landed cleanly in bi-warehouse.ods_orders", func() bool {
		return graphQueryInt(t, "bi-warehouse", biDB, "SELECT COUNT(*) FROM ods_orders WHERE order_id = ?", "ORD-FANIN-001") == 2
	})

	// Verify DRAFT never arrived
	if n := graphQueryInt(t, "bi-warehouse", biDB, "SELECT COUNT(*) FROM ods_orders WHERE order_id = ?", "ORD-FANIN-DRAFT"); n != 0 {
		t.Fatalf("DRAFT order leaked into bi-warehouse.ods_orders (%d rows)", n)
	}

	// Verify ALL 6 ColumnTransforms + ColumnMapping (customer_name -> cust_name) on BOTH Fan-In rows!
	verifyODS := func(srcNode, expCust, expPhone, expEmail, expIDCard, rawTok string, expAmt float64) {
		var cust, phone, email, idCard, tok, channel string
		var amt float64
		err := biDB.QueryRow(
			"SELECT cust_name, phone, email, id_card, contact_token, ingest_channel, amount FROM ods_orders WHERE _src_node = ? AND order_id = ?",
			srcNode, "ORD-FANIN-001").Scan(&cust, &phone, &email, &idCard, &tok, &channel, &amt)
		if err != nil {
			t.Fatalf("query ods_orders for %s failed: %v", srcNode, err)
		}
		if cust != expCust {
			t.Fatalf("[%s] ColumnMapping cust_name expected %q, got %q", srcNode, expCust, cust)
		}
		if phone != expPhone {
			t.Fatalf("[%s] MASK_PHONE expected %q, got %q", srcNode, expPhone, phone)
		}
		if email != expEmail {
			t.Fatalf("[%s] MASK_EMAIL expected %q, got %q", srcNode, expEmail, email)
		}
		if idCard != expIDCard {
			t.Fatalf("[%s] MASK_IDCARD expected %q, got %q", srcNode, expIDCard, idCard)
		}
		if tok != sha256Hex(rawTok) {
			t.Fatalf("[%s] SHA256 expected %s, got %s", srcNode, sha256Hex(rawTok), tok)
		}
		if channel != "ECOMMERCE_FANIN" {
			t.Fatalf("[%s] CONST_VALUE ingest_channel expected ECOMMERCE_FANIN, got %q", srcNode, channel)
		}
		if amt != expAmt {
			t.Fatalf("[%s] amount expected %v, got %v", srcNode, expAmt, amt)
		}
	}
	verifyODS("shop-alpha", "王五华东", "138****5678", "wa***@east.cn", "310101********1234", "token-east-001", 599.5)
	verifyODS("shop-beta", "赵六华南", "139****4321", "zh***@south.cn", "440301********5678", "token-south-001", 899.25)

	// 3. Filter-exit REVOKE_DELETE on shop-alpha must remove ONLY ('shop-alpha', 'ORD-FANIN-001') without touching shop-beta!
	graphExec(t, "shop-alpha", alphaDB, "UPDATE biz_orders SET status = ? WHERE order_id = ?", "DRAFT", "ORD-FANIN-001")
	waitGraphCondition(t, 20*time.Second, "shop-alpha filter-exit REVOKE_DELETE removed only alpha row from ods_orders", func() bool {
		return graphQueryInt(t, "bi-warehouse", biDB, "SELECT COUNT(*) FROM ods_orders WHERE _src_node = ? AND order_id = ?", "shop-alpha", "ORD-FANIN-001") == 0
	})
	if n := graphQueryInt(t, "bi-warehouse", biDB, "SELECT COUNT(*) FROM ods_orders WHERE _src_node = ? AND order_id = ?", "shop-beta", "ORD-FANIN-001"); n != 1 {
		t.Fatalf("shop-beta Fan-In sibling row was wrongly deleted! count=%d", n)
	}
	// Flip shop-alpha back to PAID -> filter-entry INSERT restores it cleanly!
	graphExec(t, "shop-alpha", alphaDB, "UPDATE biz_orders SET status = ? WHERE order_id = ?", "PAID", "ORD-FANIN-001")
	waitGraphCondition(t, 20*time.Second, "shop-alpha row restored via filter-entry promotion", func() bool {
		return graphQueryInt(t, "bi-warehouse", biDB, "SELECT COUNT(*) FROM ods_orders WHERE _src_node = ? AND order_id = ?", "shop-alpha", "ORD-FANIN-001") == 1
	})

	// 4. Cron Batch (0 2 * * *) holds back archive-cold until explicit TriggerEdgeSync, then streams through REAL SSH Bastion!
	time.Sleep(1500 * time.Millisecond)
	if n := graphQueryInt(t, "archive-cold", archDB, "SELECT COUNT(*) FROM ods_orders WHERE order_id = ?", "ORD-FANIN-001"); n != 0 {
		t.Fatalf("Cron 02:00 edge-bi-archive should hold back automatically, yet archive-cold already has %d rows", n)
	}
	tCode, tRaw := graphAPI(t, http.MethodPost, "/api/v1/graph/edges/edge-bi-archive/trigger", nil, nil)
	if tCode != http.StatusOK {
		t.Fatalf("TriggerEdgeSync(edge-bi-archive) over SSH bastion failed (HTTP %d): %s", tCode, string(tRaw))
	}
	waitGraphCondition(t, 15*time.Second, "archive-cold (MariaDB 11.4 via SSH Bastion) received both Fan-In rows", func() bool {
		return graphQueryInt(t, "archive-cold", archDB, "SELECT COUNT(*) FROM ods_orders WHERE order_id = ?", "ORD-FANIN-001") == 2
	})
	t.Logf("[E2E04] Subgraph 3 verified: colliding PK Fan-In, PG17 reverse-pull firewall traversal, all 6 transforms + ColumnMapping, filter-exit REVOKE_DELETE, Cron hold-back + SSH Bastion delivery!")
}

// ============================================================================
// TestGraphE2E05: Static Graph Validator Guards, Draft Lifecycle & Optimistic Lock
// ============================================================================
func TestGraphE2E05_StaticValidatorGuardsAndDraftLifecycle(t *testing.T) {
	var state struct {
		ConfigVersion int64          `json:"config_version"`
		Live          map[string]any `json:"live"`
	}
	if c, raw := graphAPI(t, http.MethodGet, "/api/v1/graph/state", nil, &state); c != http.StatusOK {
		t.Fatalf("GET /api/v1/graph/state HTTP %d: %s", c, string(raw))
	}

	cloneLive := func() map[string]any {
		raw, _ := json.Marshal(state.Live)
		var cp map[string]any
		_ = json.Unmarshal(raw, &cp)
		return cp
	}

	validateDraft := func(draft map[string]any) (bool, []string, []string) {
		var rep struct {
			Valid  bool `json:"valid"`
			Errors []struct {
				Code string `json:"code"`
			} `json:"errors"`
			Warnings []struct {
				Code string `json:"code"`
			} `json:"warnings"`
		}
		c, raw := graphAPI(t, http.MethodPost, "/api/v1/graph/validate", draft, &rep)
		if c != http.StatusOK {
			t.Fatalf("POST /api/v1/graph/validate HTTP %d: %s", c, string(raw))
		}
		var errs, warns []string
		for _, e := range rep.Errors {
			errs = append(errs, e.Code)
		}
		for _, w := range rep.Warnings {
			warns = append(warns, w.Code)
		}
		return rep.Valid, errs, warns
	}

	hasCode := func(list []string, target string) bool {
		for _, c := range list {
			if c == target {
				return true
			}
		}
		return false
	}

	// Guard 1: Bidirectional + lossy/masked template -> MUST BLOCK (lossy transform + rename cycle!)
	d1 := cloneLive()
	d1["graph"].(map[string]any)["edges"].(map[string]any)["edge-alpha-bi"].(map[string]any)["bidirectional"] = true
	if valid, errs, _ := validateDraft(d1); valid || !hasCode(errs, "BIDIRECTIONAL_LOSSY_TRANSFORM") || !hasCode(errs, "CROSS_TABLE_RENAME_CYCLE") {
		t.Fatalf("expected BIDIRECTIONAL_LOSSY_TRANSFORM + CROSS_TABLE_RENAME_CYCLE errors, got valid=%v errs=%v", valid, errs)
	}

	// Guard 2: Cycle with non-convergent SOURCE_WINS strategy -> MUST BLOCK
	d2 := cloneLive()
	edges2 := d2["graph"].(map[string]any)["edges"].(map[string]any)
	bindings2 := d2["edge_bindings"].(map[string]any)
	edges2["edge-bad-cyc-1"] = map[string]any{
		"id": "edge-bad-cyc-1", "source_node_id": "dc-shenzhen", "target_node_id": "dc-hangzhou",
		"bidirectional": false, "enabled": true, "sync_mode": "interval_poll", "interval_ms": 1000,
	}
	edges2["edge-bad-cyc-2"] = map[string]any{
		"id": "edge-bad-cyc-2", "source_node_id": "dc-hangzhou", "target_node_id": "dc-beijing",
		"bidirectional": false, "enabled": true, "sync_mode": "interval_poll", "interval_ms": 1000,
	}
	badRule := map[string]any{
		"edge_id": "edge-bad-cyc-1",
		"table_rules": []map[string]any{{
			"id": "tr-sw", "enabled": true, "source_table": "biz_orders", "primary_key": "order_id",
			"conflict_strategy": "SOURCE_WINS",
		}},
	}
	bindings2["edge-bad-cyc-1"] = badRule
	bindings2["edge-bad-cyc-2"] = map[string]any{
		"edge_id": "edge-bad-cyc-2",
		"table_rules": []map[string]any{{
			"id": "tr-sw2", "enabled": true, "source_table": "biz_orders", "primary_key": "order_id",
			"conflict_strategy": "SOURCE_WINS",
		}},
	}
	if valid, errs, _ := validateDraft(d2); valid || !hasCode(errs, "CYCLE_NON_CONVERGENT_CONFLICT") {
		t.Fatalf("expected CYCLE_NON_CONVERGENT_CONFLICT error, got valid=%v errs=%v", valid, errs)
	}

	// Guard 3: Invalid Cron expression -> MUST BLOCK
	d3 := cloneLive()
	d3["graph"].(map[string]any)["edges"].(map[string]any)["edge-bi-archive"].(map[string]any)["cron_expr"] = "99 99 * * *"
	if valid, errs, _ := validateDraft(d3); valid || !hasCode(errs, "EDGE_INVALID_CRON") {
		t.Fatalf("expected EDGE_INVALID_CRON error, got valid=%v errs=%v", valid, errs)
	}

	// Guard 4: Self-loop edge -> MUST BLOCK
	d4 := cloneLive()
	d4["graph"].(map[string]any)["edges"].(map[string]any)["edge-self"] = map[string]any{
		"id": "edge-self", "source_node_id": "hq-main", "target_node_id": "hq-main", "enabled": true,
	}
	if valid, errs, _ := validateDraft(d4); valid || !hasCode(errs, "EDGE_SELF_LOOP") {
		t.Fatalf("expected EDGE_SELF_LOOP error, got valid=%v errs=%v", valid, errs)
	}

	// Guard 5: Draft save -> optimistic version mismatch 409 -> discard draft cleanly
	d5 := cloneLive()
	d5["graph"].(map[string]any)["nodes"].(map[string]any)["dc-hangzhou"].(map[string]any)["name"] = "杭州临时草稿名"
	if c, raw := graphAPI(t, http.MethodPut, "/api/v1/graph/draft", d5, nil); c != http.StatusOK {
		t.Fatalf("PUT /api/v1/graph/draft HTTP %d: %s", c, string(raw))
	}
	if c, _ := graphAPI(t, http.MethodPost, "/api/v1/graph/publish", map[string]any{"expected_version": state.ConfigVersion + 99}, nil); c != http.StatusConflict {
		t.Fatalf("expected 409 Conflict on stale expected_version, got %d", c)
	}
	var afterDiscard struct {
		Draft any `json:"draft"`
	}
	if c, raw := graphAPI(t, http.MethodDelete, "/api/v1/graph/draft", nil, &afterDiscard); c != http.StatusOK || afterDiscard.Draft != nil {
		t.Fatalf("DELETE /api/v1/graph/draft failed (HTTP %d, draft=%v): %s", c, afterDiscard.Draft, string(raw))
	}
	t.Logf("[E2E05] All static graph validation guards, draft save/discard, and 409 optimistic lock verified!")
}

// ============================================================================
// TestGraphE2E06: Dynamic Hot-Publish — 3-Hop Lossless Cycle, Parallel Multi-Edges, LOCAL_ONLY Relay & Union Fan-Out
// ============================================================================
func TestGraphE2E06_DynamicHotPublish3HopCycleParallelAndFanOut(t *testing.T) {
	var st struct {
		ConfigVersion int64          `json:"config_version"`
		Live          map[string]any `json:"live"`
	}
	if c, raw := graphAPI(t, http.MethodGet, "/api/v1/graph/state", nil, &st); c != http.StatusOK {
		t.Fatalf("GET /api/v1/graph/state HTTP %d: %s", c, string(raw))
	}
	draft := st.Live
	edges := draft["graph"].(map[string]any)["edges"].(map[string]any)
	bindings := draft["edge_bindings"].(map[string]any)

	// 1. Connect dc-hangzhou (PG 17) into a 3-HOP LOSSLESS HETEROGENEOUS CYCLE:
	//    dc-beijing (MySQL 8.4 Binlog) <-> dc-shenzhen (MySQL 8.0) <-> dc-hangzhou (PG 17) <-> dc-beijing!
	edges["edge-sz-hz"] = map[string]any{
		"id": "edge-sz-hz", "name": "深杭环路通道", "source_node_id": "dc-shenzhen", "target_node_id": "dc-hangzhou",
		"bidirectional": true, "enabled": true, "dial_direction": "source_to_target",
		"transport_mode": "reverse_ws_tunnel", "sync_mode": "realtime_ws", "relay_policy": "relay_all",
		"template_id": "tpl-aa-bidi",
	}
	bindings["edge-sz-hz"] = map[string]any{"edge_id": "edge-sz-hz", "template_id": "tpl-aa-bidi"}

	edges["edge-hz-bj"] = map[string]any{
		"id": "edge-hz-bj", "name": "杭京闭环通道", "source_node_id": "dc-hangzhou", "target_node_id": "dc-beijing",
		"bidirectional": true, "enabled": true, "dial_direction": "source_to_target",
		"transport_mode": "direct_push_pull", "sync_mode": "interval_poll", "interval_ms": 450,
		"relay_policy": "relay_all", "template_id": "tpl-aa-bidi",
	}
	bindings["edge-hz-bj"] = map[string]any{"edge_id": "edge-hz-bj", "template_id": "tpl-aa-bidi"}

	// 2. Parallel 2nd Edge between hq-main & branch-east on biz_parallel_metrics + LOCAL_ONLY relay edge to station-sh!
	edges["edge-hq-branch-metrics"] = map[string]any{
		"id": "edge-hq-branch-metrics", "name": "总部⇄华东并行指标边", "source_node_id": "hq-main", "target_node_id": "branch-east",
		"bidirectional": true, "enabled": true, "dial_direction": "source_to_target",
		"transport_mode": "direct_push_pull", "sync_mode": "interval_poll", "interval_ms": 450,
		"relay_policy": "local_only",
	}
	bindings["edge-hq-branch-metrics"] = map[string]any{
		"edge_id": "edge-hq-branch-metrics",
		"table_rules": []map[string]any{{
			"id": "tr-par-met-1", "enabled": true, "source_table": "biz_parallel_metrics",
			"primary_key": "metric_id", "conflict_strategy": "HLC_LWW", "schema_mismatch_policy": "IGNORE_EXTRA_COLS",
		}},
	}
	edges["edge-branch-sh-metrics"] = map[string]any{
		"id": "edge-branch-sh-metrics", "name": "华东→上海站指标边(LOCAL_ONLY)", "source_node_id": "branch-east", "target_node_id": "station-sh",
		"bidirectional": false, "enabled": true, "dial_direction": "source_to_target",
		"transport_mode": "direct_push_pull", "sync_mode": "interval_poll", "interval_ms": 450,
		"relay_policy": "local_only",
	}
	bindings["edge-branch-sh-metrics"] = map[string]any{
		"edge_id": "edge-branch-sh-metrics",
		"table_rules": []map[string]any{{
			"id": "tr-par-met-2", "enabled": true, "source_table": "biz_parallel_metrics",
			"primary_key": "metric_id", "conflict_strategy": "SOURCE_WINS", "schema_mismatch_policy": "IGNORE_EXTRA_COLS",
		}},
	}

	// 3. One-Source Heterogeneous Fan-Out: dc-beijing (Binlog) ALSO fans out masked orders to bi-warehouse.ods_orders!
	edges["edge-bj-bi-fanout"] = map[string]any{
		"id": "edge-bj-bi-fanout", "name": "北京双活脱敏旁路汇聚数仓", "source_node_id": "dc-beijing", "target_node_id": "bi-warehouse",
		"bidirectional": false, "enabled": true, "dial_direction": "source_to_target",
		"transport_mode": "direct_push_pull", "sync_mode": "interval_poll", "interval_ms": 450,
		"relay_policy": "relay_all", "init_mode": "snapshot_and_cdc", "template_id": "tpl-masked-fanin",
	}
	bindings["edge-bj-bi-fanout"] = map[string]any{"edge_id": "edge-bj-bi-fanout", "template_id": "tpl-masked-fanin"}

	// Save draft -> Preview -> Atomic Publish!
	if c, raw := graphAPI(t, http.MethodPut, "/api/v1/graph/draft", draft, nil); c != http.StatusOK {
		t.Fatalf("PUT /api/v1/graph/draft HTTP %d: %s", c, string(raw))
	}
	var preview struct {
		NextVersion int64 `json:"next_version"`
		Diff        struct {
			AddedEdges []string `json:"added_edges"`
		} `json:"diff"`
		Validation struct {
			Valid bool `json:"valid"`
		} `json:"validation"`
	}
	if c, raw := graphAPI(t, http.MethodPost, "/api/v1/graph/publish/preview", nil, &preview); c != http.StatusOK {
		t.Fatalf("POST /api/v1/graph/publish/preview HTTP %d: %s", c, string(raw))
	}
	if !preview.Validation.Valid || len(preview.Diff.AddedEdges) != 5 {
		t.Fatalf("unexpected publish preview: valid=%v added_edges=%v", preview.Validation.Valid, preview.Diff.AddedEdges)
	}

	var pubResp struct {
		Publish struct {
			ConfigVersion int64             `json:"config_version"`
			TotalNodes    int               `json:"total_nodes"`
			AppliedNodes  int               `json:"applied_nodes"`
			FailedNodes   int               `json:"failed_nodes"`
			PropagateErrs map[string]string `json:"propagate_errors"`
		} `json:"publish"`
	}
	if c, raw := graphAPI(t, http.MethodPost, "/api/v1/graph/publish", map[string]any{"expected_version": st.ConfigVersion}, &pubResp); c != http.StatusOK {
		t.Fatalf("POST /api/v1/graph/publish HTTP %d: %s", c, string(raw))
	}
	if pubResp.Publish.AppliedNodes != 10 || pubResp.Publish.FailedNodes != 0 {
		t.Fatalf("expected 10/10 nodes applied config v%d, got applied=%d failed=%d errs=%v",
			pubResp.Publish.ConfigVersion, pubResp.Publish.AppliedNodes, pubResp.Publish.FailedNodes, pubResp.Publish.PropagateErrs)
	}
	t.Logf("[E2E06] Hot-published graph config v%d cleanly to 10/10 real containers (including firewalled shop-beta & SSH-bastion archive-cold)!", pubResp.Publish.ConfigVersion)

	// Bootstrap pre-existing orders from dc-beijing onto the newly attached edge-bj-bi-fanout (real production workflow!)
	if c, raw := graphAPI(t, http.MethodPost, "/api/v1/graph/edges/edge-bj-bi-fanout/bootstrap", nil, nil); c != http.StatusOK {
		t.Fatalf("BootstrapEdge(edge-bj-bi-fanout) HTTP %d: %s", c, string(raw))
	}

	// Verify A: 3-Hop Lossless Heterogeneous Cycle writes from ALL 3 nodes converge with ZERO loop storm!
	bjDB := openGraphDB(t, "dc-beijing")
	szDB := openGraphDB(t, "dc-shenzhen")
	hzDB := openGraphDB(t, "dc-hangzhou")
	biDB := openGraphDB(t, "bi-warehouse")

	graphExec(t, "dc-beijing", bjDB,
		"INSERT INTO biz_orders(order_id, customer_name, phone, email, id_card, contact_token, status, amount, secret_cost, notes) VALUES (?,?,?,?,?,?,?,?,?,?)",
		"CYC-BJ-01", "北京环路订单", "13611112222", "cycbj@corp.cn", "110101199101011234", "cyc-bj-tok", "PAID", 777.0, 222.0, "Origin=Beijing")
	graphExec(t, "dc-shenzhen", szDB,
		"INSERT INTO biz_orders(order_id, customer_name, phone, email, id_card, contact_token, status, amount, secret_cost, notes) VALUES (?,?,?,?,?,?,?,?,?,?)",
		"CYC-SZ-01", "深圳环路订单", "13733334444", "cycsz@corp.cn", "440301199303034567", "cyc-sz-tok", "PAID", 888.0, 333.0, "Origin=Shenzhen")
	graphExec(t, "dc-hangzhou", hzDB,
		"INSERT INTO biz_orders(order_id, customer_name, phone, email, id_card, contact_token, status, amount, secret_cost, notes) VALUES (?,?,?,?,?,?,?,?,?,?)",
		"CYC-HZ-01", "杭州PG环路订单", "13555556666", "cychz@corp.cn", "330101199505057890", "cyc-hz-tok", "PAID", 999.0, 444.0, "Origin=Hangzhou")

	waitGraphCondition(t, 25*time.Second, "all 3 cycle rows converged on MySQL8.4 Binlog, MySQL8.0, and PG17", func() bool {
		for _, pair := range []struct {
			id string
			db *sql.DB
		}{{"dc-beijing", bjDB}, {"dc-shenzhen", szDB}, {"dc-hangzhou", hzDB}} {
			if graphQueryInt(t, pair.id, pair.db, "SELECT COUNT(*) FROM biz_orders WHERE order_id IN (?,?,?)", "CYC-BJ-01", "CYC-SZ-01", "CYC-HZ-01") != 3 {
				return false
			}
		}
		return true
	})

	// Verify ZERO loop storm in the 3-hop cycle: wait 2.5s and verify outbox seq stops growing completely!
	time.Sleep(1200 * time.Millisecond)
	seqBJ1, seqSZ1, seqHZ1 := maxOutboxSeqOnNode(t, "dc-beijing"), maxOutboxSeqOnNode(t, "dc-shenzhen"), maxOutboxSeqOnNode(t, "dc-hangzhou")
	time.Sleep(2500 * time.Millisecond)
	seqBJ2, seqSZ2, seqHZ2 := maxOutboxSeqOnNode(t, "dc-beijing"), maxOutboxSeqOnNode(t, "dc-shenzhen"), maxOutboxSeqOnNode(t, "dc-hangzhou")
	if seqBJ2 != seqBJ1 || seqSZ2 != seqSZ1 || seqHZ2 != seqHZ1 {
		t.Fatalf("LOOP STORM DETECTED in 3-hop cycle! outbox grew during quiescence: bj %d->%d, sz %d->%d, hz %d->%d",
			seqBJ1, seqBJ2, seqSZ1, seqSZ2, seqHZ1, seqHZ2)
	}

	// Verify B: One-Source Heterogeneous Fan-Out from dc-beijing (Binlog):
	// dc-hangzhou got UNMASKED CYC-BJ-01 (raw phone + secret_cost), while bi-warehouse.ods_orders got MASKED CYC-BJ-01!
	hzPhone, _ := graphQueryString(t, "dc-hangzhou", hzDB, "SELECT phone FROM biz_orders WHERE order_id = ?", "CYC-BJ-01")
	if hzPhone != "13611112222" {
		t.Fatalf("lossless cycle peer dc-hangzhou expected raw phone 13611112222, got %q", hzPhone)
	}
	waitGraphCondition(t, 20*time.Second, "Fan-Out masked CYC-BJ-01 & relayed CYC-SZ-01/CYC-HZ-01 landed in bi-warehouse.ods_orders", func() bool {
		p, ok := graphQueryString(t, "bi-warehouse", biDB, "SELECT phone FROM ods_orders WHERE _src_node = ? AND order_id = ?", "dc-beijing", "CYC-BJ-01")
		n := graphQueryInt(t, "bi-warehouse", biDB, "SELECT COUNT(*) FROM ods_orders WHERE _src_node = ? AND order_id IN (?,?,?)", "dc-beijing", "CYC-BJ-01", "CYC-SZ-01", "CYC-HZ-01")
		return ok && p == "136****2222" && n == 3
	})

	// Verify C: Parallel Multi-Edges + LOCAL_ONLY Relay Blocking
	hqDB := openGraphDB(t, "hq-main")
	brDB := openGraphDB(t, "branch-east")
	shDB := openGraphDB(t, "station-sh")

	graphExec(t, "hq-main", hqDB, "INSERT INTO biz_parallel_metrics(metric_id, source_node, metric_val, remark) VALUES (?,?,?,?)",
		"MET-HQ-LOCALONLY", "hq-main", 42.5, "Should stop at branch-east")
	graphExec(t, "branch-east", brDB, "INSERT INTO biz_parallel_metrics(metric_id, source_node, metric_val, remark) VALUES (?,?,?,?)",
		"MET-BR-ORIGIN", "branch-east", 99.5, "Origin on branch-east -> reaches BOTH hq-main and station-sh")

	waitGraphCondition(t, 20*time.Second, "Parallel edge + LOCAL_ONLY metrics synced", func() bool {
		return graphQueryInt(t, "branch-east", brDB, "SELECT COUNT(*) FROM biz_parallel_metrics WHERE metric_id = ?", "MET-HQ-LOCALONLY") == 1 &&
			graphQueryInt(t, "hq-main", hqDB, "SELECT COUNT(*) FROM biz_parallel_metrics WHERE metric_id = ?", "MET-BR-ORIGIN") == 1 &&
			graphQueryInt(t, "station-sh", shDB, "SELECT COUNT(*) FROM biz_parallel_metrics WHERE metric_id = ?", "MET-BR-ORIGIN") == 1
	})
	time.Sleep(1500 * time.Millisecond)
	if n := graphQueryInt(t, "station-sh", shDB, "SELECT COUNT(*) FROM biz_parallel_metrics WHERE metric_id = ?", "MET-HQ-LOCALONLY"); n != 0 {
		t.Fatalf("LOCAL_ONLY relay policy violated! MET-HQ-LOCALONLY relayed across branch-east to station-sh (%d rows)", n)
	}
	t.Logf("[E2E06] Verified 3-hop heterogeneous cycle (zero loop storm!), parallel multi-edges + LOCAL_ONLY relay break, and Binlog one-source union Fan-Out!")
}

// ============================================================================
// TestGraphE2E07: Edge-Scoped Merkle v2 Reconcile, Drift Repair & BootstrapEdge
// ============================================================================
func TestGraphE2E07_EdgeScopedMerkleV2AuditRepairAndBootstrap(t *testing.T) {
	biDB := openGraphDB(t, "bi-warehouse")
	shDB := openGraphDB(t, "station-sh")
	hqDB := openGraphDB(t, "hq-main")

	// 1. Trigger archive-cold sync so all Fan-In rows (including dc-beijing Fan-Out) are archived first
	if c, raw := graphAPI(t, http.MethodPost, "/api/v1/graph/edges/edge-bi-archive/trigger", nil, nil); c != http.StatusOK {
		t.Fatalf("trigger archive HTTP %d: %s", c, string(raw))
	}

	// 2. Zero false drift on heterogeneous masked/renamed/Fan-In & SSH-Bastion edges
	for _, tc := range []struct {
		edgeID string
		table  string
	}{
		{"edge-hq-branch", "biz_work_orders"},
		{"edge-branch-sh", "biz_work_orders"},
		{"edge-alpha-bi", "biz_orders"},
		{"edge-beta-bi", "biz_orders"},
		{"edge-bj-bi-fanout", "biz_orders"},
		{"edge-bi-archive", "ods_orders"},
	} {
		ok, reps := graphCompareEdge(t, tc.edgeID, tc.table)
		if !ok {
			t.Fatalf("expected 0 false drift on edge %s (%s), got reports=%+v", tc.edgeID, tc.table, reps)
		}
	}
	t.Logf("[E2E07] Verified 0 false Merkle v2 drift across 6 heterogeneous masked/Fan-In/SSH-Bastion edges!")

	// 3. Inject real SQL drift directly into bi-warehouse.ods_orders:
	//    - Corrupt shop-beta's row cust_name
	//    - Delete shop-alpha's row
	graphExec(t, "bi-warehouse", biDB, "UPDATE ods_orders SET cust_name = ? WHERE _src_node = ? AND order_id = ?", "DRIFT_CORRUPTED", "shop-beta", "ORD-FANIN-001")
	graphExec(t, "bi-warehouse", biDB, "DELETE FROM ods_orders WHERE _src_node = ? AND order_id = ?", "shop-alpha", "ORD-FANIN-001")

	if ok, _ := graphCompareEdge(t, "edge-beta-bi", "biz_orders"); ok {
		t.Fatalf("CompareEdge(edge-beta-bi) failed to detect injected cust_name drift!")
	}
	if ok, _ := graphCompareEdge(t, "edge-alpha-bi", "biz_orders"); ok {
		t.Fatalf("CompareEdge(edge-alpha-bi) failed to detect injected row deletion drift!")
	}

	// Repair edge-beta-bi (PG17 -> MySQL8.4) -> must heal shop-beta cleanly WITHOUT restoring shop-alpha yet!
	var repBeta struct {
		Report struct {
			Consistent bool `json:"consistent"`
		} `json:"report"`
		Breakdown struct {
			AppliedCount int  `json:"applied_count"`
			Verified     bool `json:"verified"`
		} `json:"breakdown"`
	}
	if c, raw := graphAPI(t, http.MethodPost, "/api/v1/graph/edges/edge-beta-bi/repair", map[string]string{
		"table_name": "biz_orders", "repair_mode": "SOURCE_WINS",
	}, &repBeta); c != http.StatusOK || !repBeta.Report.Consistent || !repBeta.Breakdown.Verified {
		t.Fatalf("RepairEdge(edge-beta-bi) failed (HTTP %d): %+v raw=%s", c, repBeta, string(raw))
	}
	if n := graphQueryInt(t, "bi-warehouse", biDB, "SELECT COUNT(*) FROM ods_orders WHERE _src_node = ? AND order_id = ?", "shop-alpha", "ORD-FANIN-001"); n != 0 {
		t.Fatalf("RepairEdge(edge-beta-bi) should NOT have touched sibling shop-alpha row")
	}

	// Repair edge-alpha-bi (MySQL8.4 -> MySQL8.4) -> heals shop-alpha row cleanly!
	var repAlpha struct {
		Report struct {
			Consistent bool `json:"consistent"`
		} `json:"report"`
		Breakdown struct {
			Verified bool `json:"verified"`
		} `json:"breakdown"`
	}
	if c, raw := graphAPI(t, http.MethodPost, "/api/v1/graph/edges/edge-alpha-bi/repair", map[string]string{
		"table_name": "biz_orders", "repair_mode": "SOURCE_WINS",
	}, &repAlpha); c != http.StatusOK || !repAlpha.Report.Consistent || !repAlpha.Breakdown.Verified {
		t.Fatalf("RepairEdge(edge-alpha-bi) failed (HTTP %d): %+v raw=%s", c, repAlpha, string(raw))
	}

	// 4. BootstrapEdge on a newly added manual_once edge (station-sh PG17 -> hq-main MySQL8.4) with 15 pre-existing rows!
	for i := 1; i <= 15; i++ {
		graphExec(t, "station-sh", shDB, "INSERT INTO biz_parallel_metrics(metric_id, source_node, metric_val, remark) VALUES (?,?,?,?)",
			fmt.Sprintf("BOOT-PG-%02d", i), "station-sh", float64(i)*10.5, "pre-existing PG row")
	}
	var st struct {
		ConfigVersion int64          `json:"config_version"`
		Live          map[string]any `json:"live"`
	}
	_, _ = graphAPI(t, http.MethodGet, "/api/v1/graph/state", nil, &st)
	st.Live["graph"].(map[string]any)["edges"].(map[string]any)["edge-sh-hq-boot"] = map[string]any{
		"id": "edge-sh-hq-boot", "name": "上海站→总部手动Bootstrap边",
		"source_node_id": "station-sh", "target_node_id": "hq-main",
		"bidirectional": false, "enabled": true, "dial_direction": "source_to_target",
		"transport_mode": "direct_push_pull", "sync_mode": "manual_once",
		"relay_policy": "local_only", "init_mode": "snapshot_and_cdc",
	}
	st.Live["edge_bindings"].(map[string]any)["edge-sh-hq-boot"] = map[string]any{
		"edge_id": "edge-sh-hq-boot",
		"table_rules": []map[string]any{{
			"id": "tr-boot-met", "enabled": true, "source_table": "biz_parallel_metrics",
			"primary_key": "metric_id",
			"row_filters": []map[string]any{{"column": "source_node", "op": "=", "value": "station-sh"}},
			"conflict_strategy": "SOURCE_WINS", "schema_mismatch_policy": "IGNORE_EXTRA_COLS",
		}},
	}
	if c, raw := graphAPI(t, http.MethodPost, "/api/v1/graph/publish", map[string]any{
		"expected_version": st.ConfigVersion, "draft": st.Live,
	}, nil); c != http.StatusOK {
		t.Fatalf("publish bootstrap edge HTTP %d: %s", c, string(raw))
	}

	var bootRes struct {
		AppliedRows int `json:"applied_rows"`
	}
	if c, raw := graphAPI(t, http.MethodPost, "/api/v1/graph/edges/edge-sh-hq-boot/bootstrap", nil, &bootRes); c != http.StatusOK {
		t.Fatalf("BootstrapEdge(edge-sh-hq-boot) HTTP %d: %s", c, string(raw))
	}
	if bootRes.AppliedRows < 15 {
		t.Fatalf("expected >=15 bootstrapped rows, got %d", bootRes.AppliedRows)
	}
	if n := graphQueryInt(t, "hq-main", hqDB, "SELECT COUNT(*) FROM biz_parallel_metrics WHERE metric_id LIKE 'BOOT-PG-%'"); n != 15 {
		t.Fatalf("expected 15 BOOT-PG rows on hq-main, got %d", n)
	}
	if ok, reps := graphCompareEdge(t, "edge-sh-hq-boot", "biz_parallel_metrics"); !ok {
		t.Fatalf("post-bootstrap CompareEdge failed: %+v", reps)
	}
	t.Logf("[E2E07] Verified Edge-Scoped Merkle v2 drift repair + BootstrapEdge (15 PG17->MySQL8.4 rows)!")
}

// ============================================================================
// TestGraphE2E08: Layout Persistence Across Container Restart + Stop/Start Partition Chaos (RPO=0)
// ============================================================================
func TestGraphE2E08_LayoutPersistenceAndContainerRestartChaos(t *testing.T) {
	// 1. Save custom canvas layout via PUT /api/v1/graph/layout -> verify ZERO config_version bump
	var stBefore struct {
		ConfigVersion int64 `json:"config_version"`
	}
	_, _ = graphAPI(t, http.MethodGet, "/api/v1/graph/state", nil, &stBefore)

	if c, raw := graphAPI(t, http.MethodPut, "/api/v1/graph/layout", map[string]any{
		"positions": map[string]any{
			"hq-main":    map[string]float64{"x": 333, "y": 111},
			"dc-beijing": map[string]float64{"x": 888, "y": 222},
		},
	}, nil); c != http.StatusOK {
		t.Fatalf("PUT /api/v1/graph/layout HTTP %d: %s", c, string(raw))
	}

	var stAfterSave struct {
		ConfigVersion int64 `json:"config_version"`
	}
	_, _ = graphAPI(t, http.MethodGet, "/api/v1/graph/state", nil, &stAfterSave)
	if stAfterSave.ConfigVersion != stBefore.ConfigVersion {
		t.Fatalf("pure layout save must NOT bump config_version (%d -> %d)", stBefore.ConfigVersion, stAfterSave.ConfigVersion)
	}

	// 2. REAL docker restart of hq-main Control Plane container!
	dockerCmd(t, "restart", "ts-graph-hq-main")
	resetGraphTokenCache()

	waitGraphCondition(t, 45*time.Second, "hq-main restarted and all 10 nodes reachable (including SSH-bastion archive-cold!)", func() bool {
		cli := &http.Client{Timeout: 3 * time.Second}
		resp, err := cli.Get(graphConsoleURL + "/api/v1/auth/status")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return false
		}
		var ov struct {
			OnlineNodes int `json:"online_nodes"`
		}
		c, _ := graphAPI(t, http.MethodGet, "/api/v1/graph/overview", nil, &ov)
		return c == http.StatusOK && ov.OnlineNodes == 10
	})

	// Verify persisted node coordinates survived container restart!
	var stRestart struct {
		ConfigVersion int64 `json:"config_version"`
		Live          struct {
			Graph struct {
				Nodes map[string]struct {
					Position struct {
						X float64 `json:"x"`
						Y float64 `json:"y"`
					} `json:"position"`
				} `json:"nodes"`
			} `json:"graph"`
		} `json:"live"`
	}
	if c, raw := graphAPI(t, http.MethodGet, "/api/v1/graph/state", nil, &stRestart); c != http.StatusOK {
		t.Fatalf("GET /api/v1/graph/state post-restart HTTP %d: %s", c, string(raw))
	}
	if stRestart.ConfigVersion != stBefore.ConfigVersion {
		t.Fatalf("expected persisted config v%d after restart, got v%d", stBefore.ConfigVersion, stRestart.ConfigVersion)
	}
	if p := stRestart.Live.Graph.Nodes["hq-main"].Position; p.X != 333 || p.Y != 111 {
		t.Fatalf("hq-main layout position lost on restart! got (%v, %v), want (333, 111)", p.X, p.Y)
	}
	if p := stRestart.Live.Graph.Nodes["dc-beijing"].Position; p.X != 888 || p.Y != 222 {
		t.Fatalf("dc-beijing layout position lost on restart! got (%v, %v), want (888, 222)", p.X, p.Y)
	}
	t.Logf("[E2E08] Verified zero-bump layout persistence AND SSH-bastion secret preservation across real `docker restart ts-graph-hq-main`!")

	// 3. Chaos Partition: stop branch-east (SG1 middle hop) & shop-beta (SG3 PG source) while writing 150 rows!
	hqDB := openGraphDB(t, "hq-main")
	brDB := openGraphDB(t, "branch-east")
	shDB := openGraphDB(t, "station-sh")
	betaDB := openGraphDB(t, "shop-beta")
	biDB := openGraphDB(t, "bi-warehouse")

	dockerCmd(t, "stop", "ts-graph-branch-east", "ts-graph-shop-beta")
	for i := 1; i <= 50; i++ {
		graphExec(t, "hq-main", hqDB,
			"INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, updated_by) VALUES (?,?,?,?,?,?,?)",
			fmt.Sprintf("CHAOS-HQ-%03d", i), "hq-main", "宕机期间总部工单", "OPEN", float64(i)*10, "RPO0", "hq-main")
		graphExec(t, "station-sh", shDB,
			"INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, updated_by) VALUES (?,?,?,?,?,?,?)",
			fmt.Sprintf("CHAOS-SH-%03d", i), "station-sh", "宕机期间上海站工单", "OPEN", float64(i)*20, "RPO0", "station-sh")
		graphExec(t, "shop-beta", betaDB,
			"INSERT INTO biz_orders(order_id, customer_name, phone, email, id_card, contact_token, status, amount, secret_cost, notes) VALUES (?,?,?,?,?,?,?,?,?,?)",
			fmt.Sprintf("CHAOS-BETA-%03d", i), "断网华南客户", "13911112222", "chaos@south.cn", "440301199901011234", fmt.Sprintf("ctok-%d", i), "PAID", float64(i)*15, 5.0, "Offline PG insert")
	}

	// Bring containers back up!
	dockerCmd(t, "start", "ts-graph-branch-east", "ts-graph-shop-beta")

	waitGraphCondition(t, 45*time.Second, "RPO=0 recovery of all 150 chaos rows after container restart", func() bool {
		return graphQueryInt(t, "hq-main", hqDB, "SELECT COUNT(*) FROM biz_work_orders WHERE order_id LIKE 'CHAOS-%'") == 100 &&
			graphQueryInt(t, "branch-east", brDB, "SELECT COUNT(*) FROM biz_work_orders WHERE order_id LIKE 'CHAOS-%'") == 100 &&
			graphQueryInt(t, "station-sh", shDB, "SELECT COUNT(*) FROM biz_work_orders WHERE order_id LIKE 'CHAOS-%'") == 100 &&
			graphQueryInt(t, "bi-warehouse", biDB, "SELECT COUNT(*) FROM ods_orders WHERE _src_node = ? AND order_id LIKE 'CHAOS-BETA-%'", "shop-beta") == 50
	})
	for _, pair := range [][2]string{
		{"edge-hq-branch", "biz_work_orders"},
		{"edge-branch-sh", "biz_work_orders"},
		{"edge-beta-bi", "biz_orders"},
	} {
		if ok, reps := graphCompareEdge(t, pair[0], pair[1]); !ok {
			t.Fatalf("post-chaos Merkle v2 failed on %s: %+v", pair[0], reps)
		}
	}
	t.Logf("[E2E08] Chaos partition recovery verified (RPO=0 across 150 offline writes + 100%% Merkle v2 consistency)!")
}

// ============================================================================
// TestGraphE2E09: High-Concurrency Multi-Subgraph Stress & Throughput Benchmark
// ============================================================================
func TestGraphE2E09_HighConcurrencyStressAndThroughput(t *testing.T) {
	hqDB := openGraphDB(t, "hq-main")
	brDB := openGraphDB(t, "branch-east")
	shDB := openGraphDB(t, "station-sh")
	bjDB := openGraphDB(t, "dc-beijing")
	szDB := openGraphDB(t, "dc-shenzhen")
	hzDB := openGraphDB(t, "dc-hangzhou")
	alphaDB := openGraphDB(t, "shop-alpha")
	betaDB := openGraphDB(t, "shop-beta")
	biDB := openGraphDB(t, "bi-warehouse")
	archDB := openGraphDB(t, "archive-cold")

	const (
		treePerSide   = 600 // 600 hq + 600 station-sh = 1,200 rows across 3-tier MySQL8.4 <-> MariaDB11.4 <-> PG17
		cyclePerNode  = 500 // 500 bj (Binlog) + 500 sz (MySQL8.0) + 500 hz (PG17) = 1,500 rows across 3-hop cycle!
		fanInPerSrc   = 500 // 500 alpha (MySQL8.4) + 500 beta (PG17 reverse pull) with 500 COLLIDING PKs = 1,000 ods_orders!
		totalInserted = treePerSide*2 + cyclePerNode*3 + fanInPerSrc*2 // 3,700 logical source rows -> 10,100+ replicated row deliveries!
	)

	startTime := time.Now()
	var writeErrors atomic.Int64
	var wg sync.WaitGroup

	runWorkers := func(workers, total int, fn func(i int) error) {
		ch := make(chan int, total)
		for i := 1; i <= total; i++ {
			ch <- i
		}
		close(ch)
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for idx := range ch {
					if err := fn(idx); err != nil {
						writeErrors.Add(1)
						t.Errorf("stress write error: %v", err)
						return
					}
				}
			}()
		}
	}

	// Workload A: Subgraph 1 Tree (concurrent bidirectional inserts on MySQL 8.4 + PG 17)
	runWorkers(6, treePerSide, func(i int) error {
		_, err := hqDB.Exec("INSERT INTO biz_stress_items(item_id, batch_tag, seq_num, payload, amount) VALUES (?,?,?,?,?)",
			fmt.Sprintf("ST-HQ-%04d", i), "SG1_TREE", i, fmt.Sprintf("hq-payload-%d", i), float64(i)*1.25)
		return err
	})
	runWorkers(6, treePerSide, func(i int) error {
		_, err := shDB.Exec(rebindSQL("station-sh", "INSERT INTO biz_stress_items(item_id, batch_tag, seq_num, payload, amount) VALUES (?,?,?,?,?)"),
			fmt.Sprintf("ST-SH-%04d", i), "SG1_TREE", i, fmt.Sprintf("sh-payload-%d", i), float64(i)*1.5)
		return err
	})

	// Workload B: Subgraph 2 3-Hop Cycle (concurrent writes on MySQL 8.4 Binlog + MySQL 8.0 + PG 17!)
	runWorkers(5, cyclePerNode, func(i int) error {
		_, err := bjDB.Exec("INSERT INTO biz_stress_items(item_id, batch_tag, seq_num, payload, amount) VALUES (?,?,?,?,?)",
			fmt.Sprintf("CY-BJ-%04d", i), "SG2_CYCLE", i, fmt.Sprintf("bj-binlog-%d", i), float64(i)*2.0)
		return err
	})
	runWorkers(5, cyclePerNode, func(i int) error {
		_, err := szDB.Exec("INSERT INTO biz_stress_items(item_id, batch_tag, seq_num, payload, amount) VALUES (?,?,?,?,?)",
			fmt.Sprintf("CY-SZ-%04d", i), "SG2_CYCLE", i, fmt.Sprintf("sz-mysql80-%d", i), float64(i)*2.5)
		return err
	})
	runWorkers(5, cyclePerNode, func(i int) error {
		_, err := hzDB.Exec(rebindSQL("dc-hangzhou", "INSERT INTO biz_stress_items(item_id, batch_tag, seq_num, payload, amount) VALUES (?,?,?,?,?)"),
			fmt.Sprintf("CY-HZ-%04d", i), "SG2_CYCLE", i, fmt.Sprintf("hz-pg17-%d", i), float64(i)*3.0)
		return err
	})

	// Workload C: Subgraph 3 Multi-Source Colliding-PK Fan-In with All 6 Masks (MySQL 8.4 + PG 17 Reverse Pull -> MySQL 8.4)
	runWorkers(5, fanInPerSrc, func(i int) error {
		_, err := alphaDB.Exec("INSERT INTO biz_orders(order_id, customer_name, phone, email, id_card, contact_token, status, amount, secret_cost, notes) VALUES (?,?,?,?,?,?,?,?,?,?)",
			fmt.Sprintf("ST-ORD-%04d", i), fmt.Sprintf("AlphaCust-%d", i), fmt.Sprintf("138%08d", i),
			fmt.Sprintf("a%d@east.cn", i), fmt.Sprintf("3101011990%08d", i), fmt.Sprintf("atok-%d", i), "PAID", float64(i)*3.5, 99.0, "stress-alpha")
		return err
	})
	runWorkers(5, fanInPerSrc, func(i int) error {
		_, err := betaDB.Exec(rebindSQL("shop-beta", "INSERT INTO biz_orders(order_id, customer_name, phone, email, id_card, contact_token, status, amount, secret_cost, notes) VALUES (?,?,?,?,?,?,?,?,?,?)"),
			fmt.Sprintf("ST-ORD-%04d", i), fmt.Sprintf("BetaCust-%d", i), fmt.Sprintf("139%08d", i),
			fmt.Sprintf("b%d@south.cn", i), fmt.Sprintf("4403011992%08d", i), fmt.Sprintf("btok-%d", i), "PAID", float64(i)*4.5, 88.0, "stress-beta")
		return err
	})

	wg.Wait()
	writeDur := time.Since(startTime)
	if writeErrors.Load() != 0 {
		t.Fatalf("stress writer encountered %d SQL errors", writeErrors.Load())
	}

	// Wait for 100% convergence across ALL 3 heterogeneous subgraphs!
	waitGraphCondition(t, 90*time.Second, "all 3,700 high-concurrency stress rows converged across all 3 heterogeneous subgraphs", func() bool {
		cHQ := graphQueryInt(t, "hq-main", hqDB, "SELECT COUNT(*) FROM biz_stress_items WHERE batch_tag = 'SG1_TREE'")
		cBR := graphQueryInt(t, "branch-east", brDB, "SELECT COUNT(*) FROM biz_stress_items WHERE batch_tag = 'SG1_TREE'")
		cSH := graphQueryInt(t, "station-sh", shDB, "SELECT COUNT(*) FROM biz_stress_items WHERE batch_tag = 'SG1_TREE'")
		cBJ := graphQueryInt(t, "dc-beijing", bjDB, "SELECT COUNT(*) FROM biz_stress_items WHERE batch_tag = 'SG2_CYCLE'")
		cSZ := graphQueryInt(t, "dc-shenzhen", szDB, "SELECT COUNT(*) FROM biz_stress_items WHERE batch_tag = 'SG2_CYCLE'")
		cHZ := graphQueryInt(t, "dc-hangzhou", hzDB, "SELECT COUNT(*) FROM biz_stress_items WHERE batch_tag = 'SG2_CYCLE'")
		cBI := graphQueryInt(t, "bi-warehouse", biDB, "SELECT COUNT(*) FROM ods_orders WHERE order_id LIKE 'ST-ORD-%'")
		return cHQ == treePerSide*2 && cBR == treePerSide*2 && cSH == treePerSide*2 &&
			cBJ == cyclePerNode*3 && cSZ == cyclePerNode*3 && cHZ == cyclePerNode*3 &&
			cBI == fanInPerSrc*2
	})
	convergeDur := time.Since(startTime)
	// Total replicated row applications across all destinations:
	// SG1: 1200*2 hops = 2400; SG2: 1500*2 peers = 3000; SG3: 1000 masked fan-in = 1000 -> 6,400 replicated row applies!
	const totalReplicated = treePerSide*2*2 + cyclePerNode*3*2 + fanInPerSrc*2
	t.Logf("[E2E09 BENCHMARK] 37 concurrent writers inserted %d rows in %v; ALL %d cross-DB replicated deliveries converged in %v (%.1f source rows/s, %.1f replicated deliveries/s)!",
		totalInserted, writeDur.Round(time.Millisecond), totalReplicated, convergeDur.Round(time.Millisecond),
		float64(totalInserted)/convergeDur.Seconds(), float64(totalReplicated)/convergeDur.Seconds())

	// Verify 0 loop-storm echoes in the 3-hop cycle post-stress!
	time.Sleep(1500 * time.Millisecond)
	sBJ1, sSZ1, sHZ1 := maxOutboxSeqOnNode(t, "dc-beijing"), maxOutboxSeqOnNode(t, "dc-shenzhen"), maxOutboxSeqOnNode(t, "dc-hangzhou")
	time.Sleep(2500 * time.Millisecond)
	sBJ2, sSZ2, sHZ2 := maxOutboxSeqOnNode(t, "dc-beijing"), maxOutboxSeqOnNode(t, "dc-shenzhen"), maxOutboxSeqOnNode(t, "dc-hangzhou")
	if sBJ2 != sBJ1 || sSZ2 != sSZ1 || sHZ2 != sHZ1 {
		t.Fatalf("POST-STRESS LOOP STORM! outbox grew during quiescence: bj %d->%d, sz %d->%d, hz %d->%d",
			sBJ1, sBJ2, sSZ1, sSZ2, sHZ1, sHZ2)
	}

	// Stream all 1,000+ stressed Fan-In rows through SSH Bastion into MariaDB archive-cold!
	archStart := time.Now()
	if c, raw := graphAPI(t, http.MethodPost, "/api/v1/graph/edges/edge-bi-archive/trigger", nil, nil); c != http.StatusOK {
		t.Fatalf("post-stress TriggerEdgeSync(edge-bi-archive) HTTP %d: %s", c, string(raw))
	}
	waitGraphCondition(t, 45*time.Second, "archive-cold (MariaDB 11.4 via SSH Bastion) received all 1,000 stressed ods_orders", func() bool {
		return graphQueryInt(t, "archive-cold", archDB, "SELECT COUNT(*) FROM ods_orders WHERE order_id LIKE 'ST-ORD-%'") == fanInPerSrc*2
	})
	t.Logf("[E2E09 BENCHMARK] Streamed %d ods_orders through RFC 4254 SSH Bastion into MariaDB 11.4 in %v!", fanInPerSrc*2, time.Since(archStart).Round(time.Millisecond))

	// Post-stress Edge-Scoped Merkle v2 full audit across EVERY active subgraph edge!
	for _, tc := range [][2]string{
		{"edge-hq-branch", "biz_stress_items"},
		{"edge-branch-sh", "biz_stress_items"},
		{"edge-bj-sz", "biz_stress_items"},
		{"edge-sz-hz", "biz_stress_items"},
		{"edge-hz-bj", "biz_stress_items"},
		{"edge-alpha-bi", "biz_orders"},
		{"edge-beta-bi", "biz_orders"},
		{"edge-bi-archive", "ods_orders"},
	} {
		if ok, reps := graphCompareEdge(t, tc[0], tc[1]); !ok {
			t.Fatalf("post-stress Merkle v2 drift on edge %s (%s): %+v", tc[0], tc[1], reps)
		}
	}
	t.Logf("[E2E09] Post-stress 100%% Edge-Scoped Merkle v2 consistency verified across ALL 8 heterogeneous edges with 0 loop echoes!")
}

// ============================================================================
// TestGraphE2E10: Remote Heterogeneous Schema Catalog, Zero DLQ/Conflicts & Metrics
// ============================================================================
func TestGraphE2E10_RemoteSchemaCatalogAndFinalTelemetry(t *testing.T) {
	// 1. Verify GET /api/v1/graph/nodes/{id}/tables across all 4 DB engines (including firewalled PG17 & SSH-bastion MariaDB11.4!)
	for _, nodeID := range []string{"hq-main", "branch-east", "station-sh", "dc-beijing", "dc-shenzhen", "dc-hangzhou", "shop-beta", "bi-warehouse", "archive-cold"} {
		var resp struct {
			NodeID string `json:"node_id"`
			Tables []struct {
				Name        string   `json:"name"`
				Columns     []string `json:"columns"`
				PrimaryKeys []string `json:"primary_keys"`
			} `json:"tables"`
		}
		c, raw := graphAPI(t, http.MethodGet, "/api/v1/graph/nodes/"+nodeID+"/tables", nil, &resp)
		if c != http.StatusOK || len(resp.Tables) < 5 {
			t.Fatalf("GET /api/v1/graph/nodes/%s/tables failed (HTTP %d, tables=%d): %s", nodeID, c, len(resp.Tables), string(raw))
		}
		foundOrders := false
		for _, tbl := range resp.Tables {
			if tbl.Name == "biz_orders" && len(tbl.PrimaryKeys) == 1 && tbl.PrimaryKeys[0] == "order_id" {
				foundOrders = true
			}
		}
		if !foundOrders {
			t.Fatalf("node %s catalog missing biz_orders with PK order_id: %+v", nodeID, resp.Tables)
		}
	}

	// 2. Final cluster overview health: 10/10 nodes online, 0 pending DLQ, 0 pending conflicts,
	//    AND remote edge runtime telemetry (cursors + WS connected status)!
	var ov struct {
		TotalNodes       int   `json:"total_nodes"`
		OnlineNodes      int   `json:"online_nodes"`
		PendingConflicts int64 `json:"pending_conflicts"`
		PendingDLQ       int64 `json:"pending_dlq"`
		TotalApplied     int64 `json:"total_applied"`
		TotalOutbox      int64 `json:"total_outbox"`
		Edges            []struct {
			Edge struct {
				ID string `json:"id"`
			} `json:"edge"`
			Status      string `json:"status"`
			PushCursor  int64  `json:"push_cursor"`
			PullCursor  int64  `json:"pull_cursor"`
			WSConnected bool   `json:"ws_connected"`
		} `json:"edges"`
	}
	if c, raw := graphAPI(t, http.MethodGet, "/api/v1/graph/overview", nil, &ov); c != http.StatusOK {
		t.Fatalf("final overview HTTP %d: %s", c, string(raw))
	}
	if ov.OnlineNodes != 10 || ov.TotalNodes != 10 {
		t.Fatalf("expected 10/10 online nodes at end of suite, got %d/%d", ov.OnlineNodes, ov.TotalNodes)
	}
	if ov.PendingDLQ != 0 {
		t.Fatalf("expected 0 pending DLQ items after full E2E + stress suite, got %d", ov.PendingDLQ)
	}
	if ov.PendingConflicts != 0 {
		t.Fatalf("expected 0 pending conflicts after resolution, got %d", ov.PendingConflicts)
	}
	// Verify remote (non-CP) edges report live non-zero cursors from GraphOverview remote EdgeSnapshots!
	remoteCursorObserved := false
	for _, ev := range ov.Edges {
		if (ev.Edge.ID == "edge-bj-sz" || ev.Edge.ID == "edge-alpha-bi") && (ev.PushCursor > 0 || ev.PullCursor > 0) {
			remoteCursorObserved = true
		}
	}
	if !remoteCursorObserved {
		t.Fatalf("expected remote non-CP edges (edge-bj-sz / edge-alpha-bi) to report non-zero cursors in GraphOverview, got %+v", ov.Edges)
	}

	// 3. Verify legacy Tree-only write endpoints return clean HTTP 400 (zero panic!) in Graph mode
	if code, raw := graphAPI(t, http.MethodPost, "/api/v1/topology/nodes", map[string]any{"id": "bad", "name": "Bad"}, nil); code != http.StatusBadRequest {
		t.Fatalf("expected HTTP 400 for legacy POST /api/v1/topology/nodes in Graph mode, got %d: %s", code, string(raw))
	}
	if code, raw := graphAPI(t, http.MethodPost, "/api/v1/rules", map[string]any{"table_name": "biz_orders", "enabled": true}, nil); code != http.StatusBadRequest {
		t.Fatalf("expected HTTP 400 for legacy POST /api/v1/rules in Graph mode, got %d: %s", code, string(raw))
	}

	// 4. Verify Control Plane Prometheus /metrics endpoint reports all 10 online nodes & Graph edge gauges
	code, metricsRaw := graphAPI(t, http.MethodGet, "/metrics", nil, nil)
	if code != http.StatusOK ||
		!strings.Contains(string(metricsRaw), "treesync_nodes_online 10") ||
		!strings.Contains(string(metricsRaw), "treesync_config_version ") ||
		!strings.Contains(string(metricsRaw), "treesync_graph_edges_total ") ||
		!strings.Contains(string(metricsRaw), "treesync_graph_edges_active ") {
		t.Fatalf("GET /metrics failed (HTTP %d, body sample=%q)", code, string(metricsRaw[:min(len(metricsRaw), 350)]))
	}
	t.Logf("[E2E10] Final telemetry clean: %d/%d online, remote edge cursors live, legacy routes guarded, total_outbox=%d, total_applied=%d, pending_dlq=0, pending_conflicts=0!",
		ov.OnlineNodes, ov.TotalNodes, ov.TotalOutbox, ov.TotalApplied)
}
