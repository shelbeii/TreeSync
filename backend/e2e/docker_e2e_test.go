//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"golang.org/x/crypto/ssh"
)

const (
	consoleBaseURL = "http://127.0.0.1:18088"
)

var mysqlDSNs = map[string]string{
	"group-hq":        "treesync:treesync123@tcp(127.0.0.1:33100)/treesync_biz?parseTime=true&charset=utf8mb4",
	"branch-east":     "treesync:treesync123@tcp(127.0.0.1:33101)/treesync_biz?parseTime=true&charset=utf8mb4",
	"branch-west":     "treesync:treesync123@tcp(127.0.0.1:33102)/treesync_biz?parseTime=true&charset=utf8mb4",
	"station-e1":      "treesync:treesync123@tcp(127.0.0.1:33103)/treesync_biz?parseTime=true&charset=utf8mb4",
	"station-e2":      "treesync:treesync123@tcp(127.0.0.1:33104)/treesync_biz?parseTime=true&charset=utf8mb4",
	"station-w1":      "treesync:treesync123@tcp(127.0.0.1:33105)/treesync_biz?parseTime=true&charset=utf8mb4",
	"sub-station-e1a": "treesync:treesync123@tcp(127.0.0.1:33103)/treesync_sub_e1a?parseTime=true&charset=utf8mb4",
}

// mysqlMetaDSNs points to the sidecar metadata DB for each node (station-e2 uses dedicated treesync_meta).
var mysqlMetaDSNs = map[string]string{
	"group-hq":    "treesync:treesync123@tcp(127.0.0.1:33100)/treesync_biz?parseTime=true&charset=utf8mb4",
	"branch-east": "treesync:treesync123@tcp(127.0.0.1:33101)/treesync_biz?parseTime=true&charset=utf8mb4",
	"branch-west": "treesync:treesync123@tcp(127.0.0.1:33102)/treesync_biz?parseTime=true&charset=utf8mb4",
	"station-e1":  "treesync:treesync123@tcp(127.0.0.1:33103)/treesync_biz?parseTime=true&charset=utf8mb4",
	"station-e2":  "treesync:treesync123@tcp(127.0.0.1:33104)/treesync_meta?parseTime=true&charset=utf8mb4",
	"station-w1":  "treesync:treesync123@tcp(127.0.0.1:33105)/treesync_biz?parseTime=true&charset=utf8mb4",
}

func openDSN(t *testing.T, label, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatalf("open mysql %s: %v", label, err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Ping(); err != nil {
		t.Fatalf("ping mysql %s: %v", label, err)
	}
	return db
}

func openDB(t *testing.T, nodeID string) *sql.DB {
	t.Helper()
	dsn, ok := mysqlDSNs[nodeID]
	if !ok {
		t.Fatalf("unknown node DSN: %s", nodeID)
	}
	return openDSN(t, nodeID, dsn)
}

func openMetaDB(t *testing.T, nodeID string) *sql.DB {
	t.Helper()
	dsn, ok := mysqlMetaDSNs[nodeID]
	if !ok {
		t.Fatalf("unknown node meta DSN: %s", nodeID)
	}
	return openDSN(t, nodeID+"-meta", dsn)
}

func mustExec(t *testing.T, db *sql.DB, query string, args ...any) {
	t.Helper()
	if _, err := db.Exec(query, args...); err != nil {
		t.Fatalf("SQL exec failed (%s): %v", query, err)
	}
}

const (
	e2eDefaultAdminUser    = "admin"
	e2eDefaultAdminInitPwd = "Admin@123"
	e2eAdminRotatedPwd     = "Admin#E2E2026!"
)

var (
	e2eTokenMu    sync.Mutex
	e2eTokenCache = map[string]string{}
)

// getE2ESessionToken logs into a Control Plane using the sidecar admin account,
// completes the mandatory first-login password change if required, and caches
// the resulting Bearer session token per baseURL.
func getE2ESessionToken(t *testing.T, cli *http.Client, baseURL string) string {
	t.Helper()
	e2eTokenMu.Lock()
	if tok := e2eTokenCache[baseURL]; tok != "" {
		e2eTokenMu.Unlock()
		return tok
	}
	e2eTokenMu.Unlock()

	if cli == nil {
		cli = &http.Client{Timeout: 10 * time.Second}
	}
	tryLogin := func(password string) (int, string, bool, []byte) {
		body, _ := json.Marshal(map[string]string{
			"username": e2eDefaultAdminUser,
			"password": password,
		})
		req, err := http.NewRequest(http.MethodPost, baseURL+"/api/v1/auth/login", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := cli.Do(req)
		if err != nil {
			t.Fatalf("POST %s/api/v1/auth/login failed: %v", baseURL, err)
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

	code, tok, mustChange, raw := tryLogin(e2eAdminRotatedPwd)
	currentPwd := e2eAdminRotatedPwd
	if code != http.StatusOK {
		code, tok, mustChange, raw = tryLogin(e2eDefaultAdminInitPwd)
		currentPwd = e2eDefaultAdminInitPwd
	}
	if code != http.StatusOK || tok == "" {
		t.Fatalf("E2E admin login to %s failed (HTTP %d): %s", baseURL, code, string(raw))
	}
	if mustChange {
		body, _ := json.Marshal(map[string]string{
			"current_password": currentPwd,
			"new_password":     e2eAdminRotatedPwd,
		})
		req, err := http.NewRequest(http.MethodPost, baseURL+"/api/v1/auth/change-password", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := cli.Do(req)
		if err != nil {
			t.Fatalf("POST %s/api/v1/auth/change-password failed: %v", baseURL, err)
		}
		defer resp.Body.Close()
		chRaw, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("E2E admin change-password failed (HTTP %d): %s", resp.StatusCode, string(chRaw))
		}
		var chOut struct {
			Token string `json:"token"`
		}
		if err := json.Unmarshal(chRaw, &chOut); err == nil && chOut.Token != "" {
			tok = chOut.Token
		}
	}

	e2eTokenMu.Lock()
	e2eTokenCache[baseURL] = tok
	e2eTokenMu.Unlock()
	return tok
}

func apiJSON(t *testing.T, method, path string, body any, out any) int {
	t.Helper()
	code, raw := apiRaw(t, consoleBaseURL, method, path, nil, body)
	if out != nil && code >= 200 && code < 300 {
		if err := json.Unmarshal(raw, out); err != nil {
			t.Fatalf("%s %s returned invalid JSON (HTTP %d): %v", method, path, code, err)
		}
	}
	return code
}

func apiRaw(t *testing.T, baseURL, method, path string, headers map[string]string, body any) (int, []byte) {
	t.Helper()
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, baseURL+path, r)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	if baseURL == consoleBaseURL {
		req.Header.Set("Authorization", "Bearer "+getE2ESessionToken(t, nil, consoleBaseURL))
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	cli := &http.Client{Timeout: 25 * time.Second}
	resp, err := cli.Do(req)
	if err != nil {
		t.Fatalf("HTTP %s %s%s failed: %v", method, baseURL, path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read HTTP %s %s%s response: %v", method, baseURL, path, err)
	}
	if resp.StatusCode >= 400 {
		t.Logf("HTTP %s %s returned %d: %s", method, path, resp.StatusCode, string(raw))
	}
	return resp.StatusCode, raw
}

func checkEmptyAuditPage(code int, raw []byte, collection string) error {
	if code != http.StatusOK {
		return fmt.Errorf("expected HTTP 200, got %d", code)
	}
	var page map[string]json.RawMessage
	if err := json.Unmarshal(raw, &page); err != nil {
		return err
	}
	var total *int64
	var items []json.RawMessage
	if err := json.Unmarshal(page["total"], &total); err != nil || total == nil || *total != 0 {
		return fmt.Errorf("expected a reported total of zero, got %s", page["total"])
	}
	if err := json.Unmarshal(page[collection], &items); err != nil || items == nil || len(items) != 0 {
		return fmt.Errorf("expected an empty %s array, got %s", collection, page[collection])
	}
	return nil
}

func TestEmptyAuditPageRequiresSuccessfulCompleteResponse(t *testing.T) {
	for _, sample := range []struct {
		name string
		code int
		body string
		ok   bool
	}{
		{"valid", 200, `{"total":0,"items":[]}`, true},
		{"unavailable", 503, `{"error":"unavailable"}`, false},
		{"not-json", 200, "temporary error", false},
		{"missing-total", 200, `{"items":[]}`, false},
		{"missing-items", 200, `{"total":0}`, false},
		{"null-items", 200, `{"total":0,"items":null}`, false},
		{"pending-records", 200, `{"total":1,"items":[{}]}`, false},
	} {
		t.Run(sample.name, func(t *testing.T) {
			if err := checkEmptyAuditPage(sample.code, []byte(sample.body), "items"); (err == nil) != sample.ok {
				t.Fatalf("unexpected audit verdict: %v", err)
			}
		})
	}
}

func fetchMetrics(t *testing.T) string {
	t.Helper()
	status, body := apiRaw(t, consoleBaseURL, http.MethodGet, "/metrics", nil, nil)
	if status != http.StatusOK {
		t.Fatalf("GET /metrics returned HTTP %d: %s", status, string(body))
	}
	return string(body)
}

func parseMetricInt64(body, metricName string) (int64, bool) {
	prefix := metricName + " "
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, prefix) {
			valStr := strings.TrimSpace(strings.TrimPrefix(line, prefix))
			v, err := strconv.ParseInt(valStr, 10, 64)
			if err == nil {
				return v, true
			}
		}
	}
	return 0, false
}

func parseAppliedCounters(body string) map[string]int64 {
	out := map[string]int64{}
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "treesync_events_applied_total{") {
			continue
		}
		idx := strings.LastIndexByte(line, ' ')
		if idx < 0 {
			continue
		}
		key := line[:idx]
		v, err := strconv.ParseInt(strings.TrimSpace(line[idx+1:]), 10, 64)
		if err == nil {
			out[key] = v
		}
	}
	return out
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(350 * time.Millisecond)
	}
	t.Fatalf("timeout after %s waiting for: %s", timeout, desc)
}

func queryCol(db *sql.DB, query string, args ...any) (string, bool) {
	var v sql.NullString
	for attempt := 0; attempt < 3; attempt++ {
		err := db.QueryRow(query, args...).Scan(&v)
		if err == nil {
			return v.String, true
		}
		if err == sql.ErrNoRows {
			return "", false
		}
		time.Sleep(100 * time.Millisecond)
	}
	return "", false
}

func runDocker(t *testing.T, args ...string) (string, error) {
	t.Helper()
	cmd := exec.Command("docker", args...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func composeFile(t *testing.T) string {
	t.Helper()
	if p := os.Getenv("TREESYNC_E2E_COMPOSE"); p != "" {
		return p
	}
	wd, _ := os.Getwd()
	return filepath.Clean(filepath.Join(wd, "..", "..", "deploy", "e2e", "docker-compose.e2e.yml"))
}

// resolveContainerNetwork returns the full Docker network name matching suffix (e.g. "net_east_edge") and its current IP.
func resolveContainerNetwork(t *testing.T, container, suffix string) (string, string) {
	t.Helper()
	out, err := runDocker(t, "inspect", "-f", `{{range $k,$v := .NetworkSettings.Networks}}{{$k}}={{$v.IPAddress}} {{end}}`, container)
	if err != nil {
		t.Fatalf("docker inspect networks of %s failed: %v (%s)", container, err, out)
	}
	for _, tok := range strings.Fields(out) {
		parts := strings.SplitN(tok, "=", 2)
		if len(parts) == 2 && strings.HasSuffix(parts[0], suffix) {
			return parts[0], parts[1]
		}
	}
	t.Fatalf("network suffix %q not found on container %s (networks: %s)", suffix, container, out)
	return "", ""
}

// E2E-01: Verify REAL Linux Kernel TCP/IP Asymmetric Network Isolation, HMAC Auth, and SSH Bastion SSRF Allowlist!
func TestE2E01_RealLinuxAsymmetricFirewallProof(t *testing.T) {
	// Wait until Group Control Plane reports healthy
	waitUntil(t, 30*time.Second, "group console /healthz", func() bool {
		resp, err := http.Get(consoleBaseURL + "/healthz")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == 200
	})

	// 1. REAL TCP-level isolation checks using `nc -z -w 2` (eliminates HTTP 401 false-positive of wget!):
	blockedPaths := []struct {
		from   string
		target string
		desc   string
	}{
		{"ts-e2e-station-e1", "172.29.0.10", "station-e1 -> group-hq direct"},
		{"ts-e2e-branch-east", "172.29.0.10", "branch-east -> group-hq direct without bastion"},
		{"ts-e2e-branch-west", "172.29.0.10", "branch-west -> group-hq direct"},
		{"ts-e2e-station-e1", "172.29.2.30", "station-e1 -> station-w1 cross-branch"},
	}
	for _, tc := range blockedPaths {
		if out, err := runDocker(t, "exec", tc.from, "nc", "-z", "-w", "2", tc.target, "18080"); err == nil {
			t.Fatalf("REAL FIREWALL FAILURE (%s): TCP connect to %s:18080 unexpectedly succeeded! out=%s", tc.desc, tc.target, out)
		}
	}

	// 2. Group -> Station-E1 & Branch-West TCP port MUST be reachable, AND unauthenticated HTTP MUST return 401 (HMAC enforced)!
	if out, err := runDocker(t, "exec", "ts-e2e-group", "sh", "-c", "nc -z -w 2 172.29.1.30 18080 && nc -z -w 2 172.29.2.20 18080"); err != nil {
		t.Fatalf("expected group-hq to have direct TCP reachability to station-e1 & branch-west: %v (%s)", err, out)
	}
	hmacOut, hmacErr := runDocker(t, "exec", "ts-e2e-group", "wget", "-S", "-T", "2", "-O", "/dev/null", "http://172.29.1.30:18080/api/v1/sync/health")
	if hmacErr == nil || !strings.Contains(hmacOut, "401") {
		t.Fatalf("expected unauthenticated Data Plane request to return HTTP 401 Unauthorized, got err=%v out=%s", hmacErr, hmacOut)
	}

	// 3. Branch-East -> SSH Bastion (172.29.1.11:2222) TCP port MUST be reachable!
	if out, err := runDocker(t, "exec", "ts-e2e-branch-east", "nc", "-z", "-w", "2", "172.29.1.11", "2222"); err != nil {
		t.Fatalf("expected branch-east to reach ssh-bastion:2222: %v (%s)", err, out)
	}

	// 4. REAL SSH Bastion --allow-targets SSRF Protection Proof:
	//    Allowed target 172.29.0.10:18080 MUST succeed; unauthorized internal MySQL 172.29.0.20:3306 MUST be REJECTED!
	var sshCli *ssh.Client
	waitUntil(t, 15*time.Second, "SSH bastion 127.0.0.1:22222 ready", func() bool {
		c, err := ssh.Dial("tcp", "127.0.0.1:22222", &ssh.ClientConfig{
			User:            "jumpuser",
			Auth:            []ssh.AuthMethod{ssh.Password("jump-pass-2026")},
			HostKeyCallback: ssh.InsecureIgnoreHostKey(),
			Timeout:         3 * time.Second,
		})
		if err != nil {
			return false
		}
		sshCli = c
		return true
	})
	defer sshCli.Close()

	allowedConn, err := sshCli.Dial("tcp", "172.29.0.10:18080")
	if err != nil {
		t.Fatalf("SSH bastion rejected allowlisted target 172.29.0.10:18080: %v", err)
	}
	_ = allowedConn.Close()

	if badConn, err := sshCli.Dial("tcp", "172.29.0.20:3306"); err == nil {
		_ = badConn.Close()
		t.Fatal("SSRF ALLOWLIST FAILURE: SSH bastion allowed forwarding to non-allowlisted MySQL 172.29.0.20:3306!")
	}
}

// E2E-02: Control Plane Federation, /readyz, Metrics, Secret Redaction & Dedicated meta_db Zero-Trigger Verification
func TestE2E02_ControlPlaneFederationAndMetrics(t *testing.T) {
	waitUntil(t, 25*time.Second, "6/6 real MySQL 8.4 containers online in Group Overview", func() bool {
		var ov struct {
			OnlineNodes int `json:"online_nodes"`
			TotalNodes  int `json:"total_nodes"`
		}
		code := apiJSON(t, http.MethodGet, "/api/v1/cluster/overview", nil, &ov)
		return code == 200 && ov.TotalNodes == 6 && ov.OnlineNodes == 6
	})

	// 1. /readyz MUST report ready=true & leader=true
	var ready struct {
		Ready  bool   `json:"ready"`
		Online bool   `json:"online"`
		Leader bool   `json:"leader"`
		NodeID string `json:"node_id"`
	}
	if code := apiJSON(t, http.MethodGet, "/readyz", nil, &ready); code != 200 || !ready.Ready || !ready.Leader || ready.NodeID != "group-hq" {
		t.Fatalf("unexpected /readyz response (code=%d): %+v", code, ready)
	}

	// 2. Prometheus /metrics must expose online count, leader gauge, and Stage 3 runtime telemetry
	metricsBody := fetchMetrics(t)
	if v, ok := parseMetricInt64(metricsBody, "treesync_nodes_online"); !ok || v != 6 {
		t.Fatalf("expected treesync_nodes_online 6 in /metrics, got:\n%s", metricsBody)
	}
	if v, ok := parseMetricInt64(metricsBody, "treesync_node_is_leader"); !ok || v != 1 {
		t.Fatalf("expected treesync_node_is_leader 1 in /metrics, got:\n%s", metricsBody)
	}
	for _, m := range []string{
		"treesync_ha_fencing_term",
		"treesync_db_pool_open_conns",
		"treesync_outbox_ring_hits_total",
		"treesync_apply_shards_in_use",
		"treesync_circuit_breaker_open_peers",
		"treesync_tunnel_dropped_events_total",
	} {
		if !strings.Contains(metricsBody, m) {
			t.Fatalf("expected Stage 3 Prometheus metric %q in /metrics, got:\n%s", m, metricsBody)
		}
	}
	var runtimeResp struct {
		Version string `json:"version"`
		DBPool  *struct {
			OpenConns int `json:"open_conns"`
		} `json:"db_pool"`
	}
	if code := apiJSON(t, http.MethodGet, "/api/v1/cluster/runtime", nil, &runtimeResp); code != 200 || runtimeResp.DBPool == nil || runtimeResp.DBPool.OpenConns <= 0 {
		t.Fatalf("unexpected /api/v1/cluster/runtime response (code=%d): %+v", code, runtimeResp)
	}

	// 3. Secret Redaction Proof: topology API must NEVER leak DB DSNs, bastion password, or cluster secret!
	code, rawNodes := apiRaw(t, consoleBaseURL, http.MethodGet, "/api/v1/topology/nodes", nil, nil)
	if code != 200 {
		t.Fatalf("GET /api/v1/topology/nodes returned HTTP %d", code)
	}
	nodesStr := string(rawNodes)
	for _, secret := range []string{"treesync123", "jump-pass-2026", "treesync-e2e-hmac-secret-2026"} {
		if strings.Contains(nodesStr, secret) {
			t.Fatalf("SECRET LEAK: /api/v1/topology/nodes exposed sensitive credential %q!", secret)
		}
	}

	// 4. Verify station-e2 (real containerized mysql_binlog + dedicated meta_db=treesync_meta):
	//    ZERO _sync_* tables and ZERO triggers inside business DB `treesync_biz`!
	dbSE2 := openDB(t, "station-e2")
	var sidecarInBiz, triggersInBiz int
	if err := dbSE2.QueryRow(`SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'treesync_biz' AND TABLE_NAME LIKE '\_sync\_%'`).Scan(&sidecarInBiz); err != nil {
		t.Fatalf("check station-e2 biz tables: %v", err)
	}
	if sidecarInBiz != 0 {
		t.Fatalf("station-e2 meta_db isolation failed: found %d _sync_* tables inside treesync_biz", sidecarInBiz)
	}
	if err := dbSE2.QueryRow(`SELECT COUNT(*) FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = 'treesync_biz'`).Scan(&triggersInBiz); err != nil {
		t.Fatalf("check station-e2 triggers: %v", err)
	}
	if triggersInBiz != 0 {
		t.Fatalf("station-e2 native mysql_binlog mode failed: found %d triggers in treesync_biz (want 0)", triggersInBiz)
	}
	dbSE2Meta := openMetaDB(t, "station-e2")
	var metaTables int
	if err := dbSE2Meta.QueryRow(`SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'treesync_meta' AND TABLE_NAME LIKE '\_sync\_%'`).Scan(&metaTables); err != nil || metaTables < 10 {
		t.Fatalf("expected >= 10 sidecar tables in station-e2 treesync_meta, got count=%d err=%v", metaTables, err)
	}
}

// E2E-03: Real MySQL 8.4 Bidirectional Sync via Real SSH Bastion (East), Real Reverse WS Tunnel (West),
// AND Real Containerized Native MySQL Binlog (Station-E2) + Transport Channel Metrics Proof!
func TestE2E03_RealMySQL_BidirectionalSyncViaSSHBastionAndReverseWS(t *testing.T) {
	dbGroup := openDB(t, "group-hq")
	dbBE := openDB(t, "branch-east")
	dbBW := openDB(t, "branch-west")
	dbSE1 := openDB(t, "station-e1")
	dbSE2 := openDB(t, "station-e2")
	dbSW1 := openDB(t, "station-w1")

	// Snapshot steady-state bastion fallback counter BEFORE E2E-03 writes (ignores any single cold-boot race
	// when branch-east started milliseconds before group-hq finished binding its Data Plane listener).
	fbBefore, _ := parseMetricInt64(fetchMetrics(t), "treesync_bastion_fallback_total")
	wsBefore, _ := parseMetricInt64(fetchMetrics(t), "treesync_ws_frames_sent_total")

	// 1. Insert on Station-E1 MySQL (trigger_outbox) -> Branch-East -> REAL SSH BASTION -> Group MySQL!
	mustExec(t, dbSE1, `INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-E2E-EAST-1', 'station-e1', '上海一号站真MySQL工单', 'OPEN', 4800, 'east-init', 'SE1-SECRET-TAG', 'station-e1')`)

	// 2. Insert on Station-E2 MySQL (NATIVE mysql_binlog + dedicated meta_db, ZERO triggers!) -> Branch-East -> Group!
	mustExec(t, dbSE2, `INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-E2E-BINLOG-1', 'station-e2', '杭州二号站原生Binlog工单', 'OPEN', 5300, 'binlog-init', 'SE2-TAG', 'station-e2')`)

	// 3. Insert on Station-W1 MySQL -> Branch-West -> REAL REVERSE WS TUNNEL (Group-dialed, NO bastion!) -> Group MySQL!
	mustExec(t, dbSW1, `INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-E2E-WEST-1', 'station-w1', '成都一号站反向WS工单', 'OPEN', 9200, 'west-init', 'SW1-SECRET-TAG', 'station-w1')`)

	waitUntil(t, 18*time.Second, "East, Binlog-E2 & West orders arrive in Group & Branch MySQLs", func() bool {
		_, okE := queryCol(dbGroup, "SELECT title FROM biz_work_orders WHERE order_id = ?", "WO-E2E-EAST-1")
		_, okB2 := queryCol(dbGroup, "SELECT title FROM biz_work_orders WHERE order_id = ?", "WO-E2E-BINLOG-1")
		_, okW := queryCol(dbGroup, "SELECT title FROM biz_work_orders WHERE order_id = ?", "WO-E2E-WEST-1")
		_, okBE := queryCol(dbBE, "SELECT title FROM biz_work_orders WHERE order_id = ?", "WO-E2E-EAST-1")
		_, okBE2 := queryCol(dbBE, "SELECT title FROM biz_work_orders WHERE order_id = ?", "WO-E2E-BINLOG-1")
		_, okBW := queryCol(dbBW, "SELECT title FROM biz_work_orders WHERE order_id = ?", "WO-E2E-WEST-1")
		return okE && okB2 && okW && okBE && okBE2 && okBW
	})

	// Strict Sibling Isolation on REAL MySQL servers!
	if _, leaked := queryCol(dbBW, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-E2E-EAST-1"); leaked {
		t.Fatal("ISOLATION BREACH: East order leaked to Branch-West MySQL!")
	}
	if _, leaked := queryCol(dbSE2, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-E2E-EAST-1"); leaked {
		t.Fatal("ISOLATION BREACH: Station-E1 order leaked to sibling Station-E2 MySQL!")
	}
	if _, leaked := queryCol(dbSE1, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-E2E-BINLOG-1"); leaked {
		t.Fatal("ISOLATION BREACH: Station-E2 order leaked to sibling Station-E1 MySQL!")
	}
	if _, leaked := queryCol(dbBE, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-E2E-WEST-1"); leaked {
		t.Fatal("ISOLATION BREACH: West order leaked to Branch-East MySQL!")
	}

	// 4. Group MySQL updates ALL 3 orders -> must sync DOWN to Station-E1, Station-E2 (Binlog!), and Station-W1 (Reverse WS!)
	mustExec(t, dbGroup, `UPDATE biz_work_orders SET status = 'HQ_DISPATCHED' WHERE order_id IN ('WO-E2E-EAST-1', 'WO-E2E-BINLOG-1', 'WO-E2E-WEST-1')`)
	waitUntil(t, 18*time.Second, "Group downward update arrives on Station-E1, Station-E2 (Binlog) & Station-W1 (Reverse WS)", func() bool {
		s1, _ := queryCol(dbSE1, "SELECT status FROM biz_work_orders WHERE order_id = ?", "WO-E2E-EAST-1")
		s2, _ := queryCol(dbSE2, "SELECT status FROM biz_work_orders WHERE order_id = ?", "WO-E2E-BINLOG-1")
		s3, _ := queryCol(dbSW1, "SELECT status FROM biz_work_orders WHERE order_id = ?", "WO-E2E-WEST-1")
		return s1 == "HQ_DISPATCHED" && s2 == "HQ_DISPATCHED" && s3 == "HQ_DISPATCHED"
	})

	// 5. TRANSPORT CHANNEL PROOF: verify Reverse WS actually carried new frames AND East did NOT fall back from SSH Bastion!
	metricsBody := fetchMetrics(t)
	if wsFrames, ok := parseMetricInt64(metricsBody, "treesync_ws_frames_sent_total"); !ok || wsFrames <= wsBefore {
		t.Fatalf("expected treesync_ws_frames_sent_total to grow above %d proving real Reverse WS Tunnel usage, got ok=%v val=%d", wsBefore, ok, wsFrames)
	}
	if fbTotal, ok := parseMetricInt64(metricsBody, "treesync_bastion_fallback_total"); !ok || fbTotal != fbBefore {
		t.Fatalf("expected treesync_bastion_fallback_total unchanged (%d) proving Branch-East used real SSH Bastion without fallback, got ok=%v val=%d", fbBefore, ok, fbTotal)
	}

	// 6. Branch-East MySQL updates WO-E2E-EAST-1 -> must sync BOTH UP to Group AND DOWN to Station-E1!
	mustExec(t, dbBE, `UPDATE biz_work_orders SET notes = 'branch-east-confirmed' WHERE order_id = 'WO-E2E-EAST-1'`)
	waitUntil(t, 15*time.Second, "Branch-East update propagates UP to Group and DOWN to Station-E1", func() bool {
		gN, _ := queryCol(dbGroup, "SELECT notes FROM biz_work_orders WHERE order_id = ?", "WO-E2E-EAST-1")
		sN, _ := queryCol(dbSE1, "SELECT notes FROM biz_work_orders WHERE order_id = ?", "WO-E2E-EAST-1")
		return gN == "branch-east-confirmed" && sN == "branch-east-confirmed"
	})

	// 7. Station-E2 (native mysql_binlog!) INSERT then DELETE -> propagates cleanly up to Group!
	mustExec(t, dbSE2, `INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-E2E-DEL', 'station-e2', 'Temp Binlog Order', 'OPEN', 100, '', '', 'station-e2')`)
	waitUntil(t, 12*time.Second, "WO-E2E-DEL arrives in Group MySQL", func() bool {
		_, ok := queryCol(dbGroup, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-E2E-DEL")
		return ok
	})
	mustExec(t, dbSE2, `DELETE FROM biz_work_orders WHERE order_id = 'WO-E2E-DEL'`)
	waitUntil(t, 12*time.Second, "WO-E2E-DEL deleted from Group & Branch-East MySQL", func() bool {
		_, okG := queryCol(dbGroup, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-E2E-DEL")
		_, okB := queryCol(dbBE, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-E2E-DEL")
		return !okG && !okB
	})
}

// E2E-04: Loop Prevention Proof on Real MySQL 8.4 (Zero Outbox Growth & Zero Applied-Event Growth Across Idle Cycles!)
func TestE2E04_RealMySQL_LoopPreventionAndZeroEcho(t *testing.T) {
	metaDBs := map[string]*sql.DB{
		"group-hq":    openMetaDB(t, "group-hq"),
		"branch-east": openMetaDB(t, "branch-east"),
		"branch-west": openMetaDB(t, "branch-west"),
		"station-e1":  openMetaDB(t, "station-e1"),
		"station-e2":  openMetaDB(t, "station-e2"),
		"station-w1":  openMetaDB(t, "station-w1"),
	}
	// Let any in-flight relays finish settling
	time.Sleep(2 * time.Second)
	beforeSeq := map[string]int64{}
	for id, db := range metaDBs {
		var seq sql.NullInt64
		if err := db.QueryRow("SELECT MAX(seq_id) FROM _sync_outbox").Scan(&seq); err != nil {
			t.Fatalf("query _sync_outbox MAX(seq_id) on %s: %v", id, err)
		}
		beforeSeq[id] = seq.Int64
	}
	beforeApplied := parseAppliedCounters(fetchMetrics(t))

	// Wait 3 full seconds (6 background sync cycles at 500ms!) with ZERO user writes
	time.Sleep(3 * time.Second)

	for id, db := range metaDBs {
		var seq sql.NullInt64
		if err := db.QueryRow("SELECT MAX(seq_id) FROM _sync_outbox").Scan(&seq); err != nil {
			t.Fatalf("re-query _sync_outbox MAX(seq_id) on %s: %v", id, err)
		}
		if seq.Int64 != beforeSeq[id] {
			t.Fatalf("REAL MYSQL INFINITE LOOP on %s: _sync_outbox grew from %d to %d!", id, beforeSeq[id], seq.Int64)
		}
	}
	afterApplied := parseAppliedCounters(fetchMetrics(t))
	for k, afterVal := range afterApplied {
		if beforeVal := beforeApplied[k]; afterVal != beforeVal {
			t.Fatalf("ECHO LOOP DETECTED in metrics %s: applied grew %d -> %d with zero user writes!", k, beforeVal, afterVal)
		}
	}
}

// E2E-05: Selective Sync (Disabled Table + Excluded Column Bidirectional Preservation + Row Filter + Filter-Exit + UP_ONLY Direction)
func TestE2E05_RealMySQL_SelectiveSyncAndFilterExit(t *testing.T) {
	dbGroup := openDB(t, "group-hq")
	dbBE := openDB(t, "branch-east")
	dbSE1 := openDB(t, "station-e1")

	// 1. Excluded column `local_cache_tag` MUST NOT have leaked from E2E-03!
	tag, ok := queryCol(dbGroup, "SELECT local_cache_tag FROM biz_work_orders WHERE order_id = ?", "WO-E2E-EAST-1")
	if !ok || tag == "SE1-SECRET-TAG" {
		t.Fatalf("excluded column local_cache_tag leaked to Group MySQL: %q", tag)
	}

	// 1b. Reverse non-clobber check: Group updates WO-E2E-EAST-1.title -> Station-E1 receives new title
	//     WHILE preserving Station-E1's local excluded column `local_cache_tag = 'SE1-SECRET-TAG'`!
	mustExec(t, dbGroup, `UPDATE biz_work_orders SET title = '集团回写保留排除列' WHERE order_id = 'WO-E2E-EAST-1'`)
	waitUntil(t, 12*time.Second, "Station-E1 gets Group title update without clobbering local_cache_tag", func() bool {
		ttl, _ := queryCol(dbSE1, "SELECT title FROM biz_work_orders WHERE order_id = ?", "WO-E2E-EAST-1")
		return ttl == "集团回写保留排除列"
	})
	localTag, _ := queryCol(dbSE1, "SELECT local_cache_tag FROM biz_work_orders WHERE order_id = ?", "WO-E2E-EAST-1")
	if localTag != "SE1-SECRET-TAG" {
		t.Fatalf("EXCLUDED COLUMN CLOBBERED: expected Station-E1 local_cache_tag='SE1-SECRET-TAG', got %q", localTag)
	}

	// 2. Disabled table `local_audit_logs` + filtered row `LOCAL_DRAFT` + valid sentinel row
	mustExec(t, dbSE1, `INSERT INTO local_audit_logs(log_id, node_id, message) VALUES ('LOG-LOCAL-1', 'station-e1', 'never sync')`)
	mustExec(t, dbSE1, `INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-DRAFT-1', 'station-e1', 'Local Draft', 'LOCAL_DRAFT', 0, '', '', 'station-e1')`)
	mustExec(t, dbSE1, `INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-FILTER-EXIT-1', 'station-e1', 'Will Exit Filter', 'OPEN', 500, 'open', '', 'station-e1')`)

	// Wait for sentinel row to arrive at Group
	waitUntil(t, 12*time.Second, "WO-FILTER-EXIT-1 arrives in Group MySQL", func() bool {
		_, exists := queryCol(dbGroup, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-FILTER-EXIT-1")
		return exists
	})

	// Verify disabled table & LOCAL_DRAFT did NOT replicate!
	if _, leaked := queryCol(dbGroup, "SELECT log_id FROM local_audit_logs WHERE log_id = ?", "LOG-LOCAL-1"); leaked {
		t.Fatal("disabled table local_audit_logs leaked to Group MySQL!")
	}
	if _, leaked := queryCol(dbGroup, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-DRAFT-1"); leaked {
		t.Fatal("filtered LOCAL_DRAFT row leaked to Group MySQL!")
	}

	// 3. Update WO-FILTER-EXIT-1 -> LOCAL_DRAFT -> MUST auto-revoke from Branch-East & Group MySQL!
	mustExec(t, dbSE1, `UPDATE biz_work_orders SET status = 'LOCAL_DRAFT' WHERE order_id = 'WO-FILTER-EXIT-1'`)
	waitUntil(t, 12*time.Second, "Filter-exit REVOKE_DELETE clears Group & Branch-East MySQL", func() bool {
		_, okG := queryCol(dbGroup, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-FILTER-EXIT-1")
		_, okB := queryCol(dbBE, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-FILTER-EXIT-1")
		return !okG && !okB
	})

	// 4. UP_ONLY Direction Enforcement (`biz_sensor_uplink`):
	//    Station-E1 -> Branch-East -> Group MUST succeed; Group -> Station-E1 MUST be blocked!
	mustExec(t, dbSE1, `INSERT INTO biz_sensor_uplink(reading_id, station_id, val, tag) VALUES ('READ-UP-1', 'station-e1', 36.5, 'station-sensor')`)
	waitUntil(t, 12*time.Second, "UP_ONLY READ-UP-1 propagates up to Branch-East and Group", func() bool {
		_, okB := queryCol(dbBE, "SELECT reading_id FROM biz_sensor_uplink WHERE reading_id = ?", "READ-UP-1")
		_, okG := queryCol(dbGroup, "SELECT reading_id FROM biz_sensor_uplink WHERE reading_id = ?", "READ-UP-1")
		return okB && okG
	})
	mustExec(t, dbGroup, `INSERT INTO biz_sensor_uplink(reading_id, station_id, val, tag) VALUES ('READ-DN-BLOCKED', 'station-e1', 99.9, 'group-only')`)
	mustExec(t, dbGroup, `UPDATE biz_work_orders SET notes = 'up-only-sentinel' WHERE order_id = 'WO-E2E-EAST-1'`)
	waitUntil(t, 12*time.Second, "downward sentinel reaches Station-E1", func() bool {
		n, _ := queryCol(dbSE1, "SELECT notes FROM biz_work_orders WHERE order_id = ?", "WO-E2E-EAST-1")
		return n == "up-only-sentinel"
	})
	if _, leaked := queryCol(dbSE1, "SELECT reading_id FROM biz_sensor_uplink WHERE reading_id = ?", "READ-DN-BLOCKED"); leaked {
		t.Fatal("UP_ONLY VIOLATION: Group insert leaked DOWN to Station-E1!")
	}
	if _, leaked := queryCol(dbBE, "SELECT reading_id FROM biz_sensor_uplink WHERE reading_id = ?", "READ-DN-BLOCKED"); leaked {
		t.Fatal("UP_ONLY VIOLATION: Group insert leaked DOWN to Branch-East!")
	}
}

// E2E-06: Cross-Branch Ownership Migration on Real MySQL 8.4 (station-e1 -> station-w1)
func TestE2E06_RealMySQL_CrossBranchOwnershipMigration(t *testing.T) {
	dbGroup := openDB(t, "group-hq")
	dbBE := openDB(t, "branch-east")
	dbBW := openDB(t, "branch-west")
	dbSE1 := openDB(t, "station-e1")
	dbSW1 := openDB(t, "station-w1")

	mustExec(t, dbSE1, `INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-MIGRATE-1', 'station-e1', '跨区调拨设备工单', 'OPEN', 3000, 'origin-east', '', 'station-e1')`)
	waitUntil(t, 12*time.Second, "WO-MIGRATE-1 arrives at Group MySQL", func() bool {
		_, ok := queryCol(dbGroup, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-MIGRATE-1")
		return ok
	})

	// Group transfers ownership from station-e1 (East) -> station-w1 (West)!
	mustExec(t, dbGroup, `UPDATE biz_work_orders SET station_id = 'station-w1', notes = 'transferred-to-west' WHERE order_id = 'WO-MIGRATE-1'`)

	waitUntil(t, 15*time.Second, "Ownership migration converges across all 5 MySQL servers", func() bool {
		w1, okW1 := queryCol(dbSW1, "SELECT station_id FROM biz_work_orders WHERE order_id = ?", "WO-MIGRATE-1")
		bw, okBW := queryCol(dbBW, "SELECT station_id FROM biz_work_orders WHERE order_id = ?", "WO-MIGRATE-1")
		_, stillBE := queryCol(dbBE, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-MIGRATE-1")
		_, stillE1 := queryCol(dbSE1, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-MIGRATE-1")
		return okW1 && w1 == "station-w1" && okBW && bw == "station-w1" && !stillBE && !stillE1
	})
}

// E2E-07: Global Broadcast (sys_dict) & Cascading Subtree Policy (biz_pricing_policy)
func TestE2E07_RealMySQL_BroadcastAndCascadingPolicy(t *testing.T) {
	dbGroup := openDB(t, "group-hq")
	dbBE := openDB(t, "branch-east")
	dbBW := openDB(t, "branch-west")
	dbSE1 := openDB(t, "station-e1")
	dbSE2 := openDB(t, "station-e2")
	dbSW1 := openDB(t, "station-w1")

	mustExec(t, dbGroup, `INSERT INTO sys_dict(dict_key, dict_group, dict_value, remark) VALUES ('E2E_GLOBAL_KEY', 'SYS', '全网统一值', 'group-broadcast')`)
	mustExec(t, dbBE, `INSERT INTO biz_pricing_policy(policy_id, org_id, product_name, unit_price, effective_date) VALUES ('POL-E2E-EAST', 'branch-east', '华东专属电价', 0.88, '2026-12-01')`)

	waitUntil(t, 15*time.Second, "sys_dict broadcasts to all 6 MySQLs (incl. Binlog station-e2) and POL-E2E-EAST cascades to East subtree + Group", func() bool {
		for _, db := range []*sql.DB{dbGroup, dbBE, dbBW, dbSE1, dbSE2, dbSW1} {
			if _, ok := queryCol(db, "SELECT dict_value FROM sys_dict WHERE dict_key = ?", "E2E_GLOBAL_KEY"); !ok {
				return false
			}
		}
		for _, db := range []*sql.DB{dbGroup, dbBE, dbSE1, dbSE2} {
			if _, ok := queryCol(db, "SELECT product_name FROM biz_pricing_policy WHERE policy_id = ?", "POL-E2E-EAST"); !ok {
				return false
			}
		}
		return true
	})

	if _, leaked := queryCol(dbBW, "SELECT policy_id FROM biz_pricing_policy WHERE policy_id = ?", "POL-E2E-EAST"); leaked {
		t.Fatal("POL-E2E-EAST leaked to Branch-West MySQL!")
	}
	if _, leaked := queryCol(dbSW1, "SELECT policy_id FROM biz_pricing_policy WHERE policy_id = ?", "POL-E2E-EAST"); leaked {
		t.Fatal("POL-E2E-EAST leaked to Station-W1 MySQL!")
	}
}

// E2E-08: REAL `docker kill -s SIGKILL` Branch Hard Crash -> Automatic Group Direct Failover Bypass -> Auto-Recovery & Failover Disengage!
func TestE2E08_RealDockerCrash_AutoFailoverBypassAndRecovery(t *testing.T) {
	dbGroup := openDB(t, "group-hq")
	dbBE := openDB(t, "branch-east")
	dbSE1 := openDB(t, "station-e1")

	// Literally SIGKILL the real Branch-East container (hard crash, zero graceful shutdown)!
	if out, err := runDocker(t, "kill", "-s", "SIGKILL", "ts-e2e-branch-east"); err != nil {
		t.Fatalf("docker kill ts-e2e-branch-east failed: %v (%s)", err, out)
	}
	t.Cleanup(func() { _, _ = runDocker(t, "start", "ts-e2e-branch-east") })

	// Verify Group Overview automatically detects branch-east offline & activates failover_active=true!
	waitUntil(t, 15*time.Second, "Group auto-detects SIGKILLed branch-east and activates failover bypass", func() bool {
		var ov struct {
			OnlineNodes    int  `json:"online_nodes"`
			FailoverActive bool `json:"failover_active"`
		}
		code := apiJSON(t, http.MethodGet, "/api/v1/cluster/overview", nil, &ov)
		return code == 200 && ov.OnlineNodes == 5 && ov.FailoverActive
	})

	// While branch-east container is COMPLETELY DEAD, write on Station-E1 AND Group!
	mustExec(t, dbSE1, `INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-DOCKER-BYPASS-UP', 'station-e1', '分公司强杀宕机期间站级直报集团', 'URGENT', 7500, 'bypass-up', '', 'station-e1')`)
	mustExec(t, dbGroup, `INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-DOCKER-BYPASS-DOWN', 'station-e1', '分公司强杀宕机期间集团直达站级', 'URGENT', 8600, 'bypass-down', '', 'group-hq')`)

	waitUntil(t, 15*time.Second, "Bidirectional sync succeeds via Group->Station direct failover bypass", func() bool {
		_, upOK := queryCol(dbGroup, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-DOCKER-BYPASS-UP")
		_, downOK := queryCol(dbSE1, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-DOCKER-BYPASS-DOWN")
		return upOK && downOK
	})

	// Confirm dead branch-east MySQL does NOT have them yet
	if _, has := queryCol(dbBE, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-DOCKER-BYPASS-UP"); has {
		t.Fatal("dead branch-east should not have synced while container was killed")
	}

	// Now START branch-east container back up!
	if out, err := runDocker(t, "start", "ts-e2e-branch-east"); err != nil {
		t.Fatalf("docker start ts-e2e-branch-east failed: %v (%s)", err, out)
	}

	// Branch-East MUST automatically recover, catch up BOTH missed records, AND disengage failover_active!
	waitUntil(t, 25*time.Second, "Restarted branch-east catches up both missed bypass events & disengages failover", func() bool {
		_, upOK := queryCol(dbBE, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-DOCKER-BYPASS-UP")
		_, downOK := queryCol(dbBE, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-DOCKER-BYPASS-DOWN")
		if !upOK || !downOK {
			return false
		}
		var ov struct {
			OnlineNodes    int  `json:"online_nodes"`
			FailoverActive bool `json:"failover_active"`
		}
		code := apiJSON(t, http.MethodGet, "/api/v1/cluster/overview", nil, &ov)
		return code == 200 && ov.OnlineNodes == 6 && !ov.FailoverActive
	})
}

// E2E-08b: REAL `docker stop ts-e2e-ssh-bastion` -> Auto-Fallback Without Config Change ->
// Restart Bastion -> PROVE Automatic Switchback Back to SSH Bastion!
func TestE2E08b_RealDockerBastionCrash_AutoFallbackWithoutConfigChange(t *testing.T) {
	dbGroup := openDB(t, "group-hq")
	dbBE := openDB(t, "branch-east")

	// Literally STOP the real SSH Bastion container while keeping branch-east in `ssh_bastion` mode!
	if out, err := runDocker(t, "stop", "ts-e2e-ssh-bastion"); err != nil {
		t.Fatalf("docker stop ts-e2e-ssh-bastion failed: %v (%s)", err, out)
	}
	t.Cleanup(func() { _, _ = runDocker(t, "start", "ts-e2e-ssh-bastion") })

	// Write bidirectionally on BOTH Branch-East and Group while SSH Bastion is DEAD (no manual config change!)
	mustExec(t, dbBE, `INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-BASTION-DEAD-UP', 'station-e1', '跳板机宕机自动降级上报', 'URGENT', 6100, 'bastion-fallback-up', '', 'branch-east')`)
	mustExec(t, dbGroup, `INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-BASTION-DEAD-DN', 'station-e1', '跳板机宕机自动降级下发', 'URGENT', 6200, 'bastion-fallback-dn', '', 'group-hq')`)

	// Group MUST detect UnreachablePeers=["group-hq"] on Branch-East and auto-sync bidirectionally!
	// Note: 3 circuit-breaker failures * 5s SSH bastion dial timeout + sync loop ticks can take ~20s on stopped container ARP timeout.
	waitUntil(t, 35*time.Second, "Bidirectional sync succeeds via automatic bastion fallback while ts-e2e-ssh-bastion is stopped", func() bool {
		_, upOK := queryCol(dbGroup, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-BASTION-DEAD-UP")
		_, downOK := queryCol(dbBE, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-BASTION-DEAD-DN")
		return upOK && downOK
	})

	fbDuringOutage, ok := parseMetricInt64(fetchMetrics(t), "treesync_bastion_fallback_total")
	if !ok || fbDuringOutage < 1 {
		t.Fatalf("expected treesync_bastion_fallback_total >= 1 during bastion outage, got ok=%v val=%d", ok, fbDuringOutage)
	}

	// Restart SSH Bastion and PROVE automatic switchback (subsequent write syncs via SSH Bastion with ZERO new fallbacks!)
	if out, err := runDocker(t, "start", "ts-e2e-ssh-bastion"); err != nil {
		t.Fatalf("docker start ts-e2e-ssh-bastion failed: %v (%s)", err, out)
	}
	// Wait until Branch-East SSH circuit closes & bastion_fallback_total stops incrementing for 2 consecutive seconds
	var stableFB int64
	waitUntil(t, 25*time.Second, "Branch-East recovers SSH bastion link and fallback counter stabilizes", func() bool {
		v1, ok1 := parseMetricInt64(fetchMetrics(t), "treesync_bastion_fallback_total")
		time.Sleep(2 * time.Second)
		v2, ok2 := parseMetricInt64(fetchMetrics(t), "treesync_bastion_fallback_total")
		if ok1 && ok2 && v1 == v2 {
			stableFB = v2
			return true
		}
		return false
	})

	mustExec(t, dbBE, `INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-BASTION-SWITCHBACK-1', 'station-e1', '跳板机恢复自动回切验证', 'OPEN', 6300, 'bastion-restored', '', 'branch-east')`)
	waitUntil(t, 15*time.Second, "WO-BASTION-SWITCHBACK-1 reaches Group after bastion recovery", func() bool {
		_, ok := queryCol(dbGroup, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-BASTION-SWITCHBACK-1")
		return ok
	})
	fbAfterSwitchback, _ := parseMetricInt64(fetchMetrics(t), "treesync_bastion_fallback_total")
	if fbAfterSwitchback != stableFB {
		t.Fatalf("AUTO-SWITCHBACK FAILURE: bastion_fallback_total kept growing (%d -> %d) after SSH bastion recovered!", stableFB, fbAfterSwitchback)
	}
}

// E2E-09: REAL Linux Network Partition (`docker network disconnect` while agent stays RUNNING & capturing!) +
// ALL 5 Conflict Strategies (FIELD_MERGE + post-merge write, HIGHER_LEVEL_WINS, LOWER_LEVEL_WINS, HLC_LWW,
// MANUAL_REVIEW UPDATE & DELETE conflicts) + Remote Arbitration!
func TestE2E09_RealMySQL_ConflictStrategiesAndRemoteArbitration(t *testing.T) {
	dbGroup := openDB(t, "group-hq")
	dbBE := openDB(t, "branch-east")
	dbSE1 := openDB(t, "station-e1")

	// Seed rows for all 5 conflict strategies on station-e1 and wait for initial convergence
	mustExec(t, dbSE1, `INSERT INTO biz_device_telemetry(device_id, station_id, metric_name, metric_value, health_status, updated_by)
		VALUES ('DEV-E2E-1', 'station-e1', '温度', 45.0, 'NORMAL', 'station-e1')`)
	mustExec(t, dbSE1, `INSERT INTO biz_finance_audit(audit_id, station_id, subject, amount, approval_state, remark)
		VALUES ('FIN-E2E-1', 'station-e1', '高敏备件核销', 10000, 'PENDING', 'init')`)
	mustExec(t, dbSE1, `INSERT INTO biz_finance_audit(audit_id, station_id, subject, amount, approval_state, remark)
		VALUES ('FIN-DEL-1', 'station-e1', '高敏删除冲突核销', 20000, 'PENDING', 'init-del')`)
	mustExec(t, dbSE1, `INSERT INTO biz_station_notes(note_id, station_id, content, updated_by)
		VALUES ('NOTE-LWW-1', 'station-e1', 'lww-init', 'station-e1')`)

	waitUntil(t, 15*time.Second, "Seed rows for all 5 conflict strategies converge to Group & Branch-East MySQL", func() bool {
		_, okD := queryCol(dbGroup, "SELECT device_id FROM biz_device_telemetry WHERE device_id = ?", "DEV-E2E-1")
		_, okF := queryCol(dbGroup, "SELECT audit_id FROM biz_finance_audit WHERE audit_id = ?", "FIN-E2E-1")
		_, okFD := queryCol(dbGroup, "SELECT audit_id FROM biz_finance_audit WHERE audit_id = ?", "FIN-DEL-1")
		_, okN := queryCol(dbGroup, "SELECT note_id FROM biz_station_notes WHERE note_id = ?", "NOTE-LWW-1")
		return okD && okF && okFD && okN
	})

	// REAL WAN NETWORK PARTITION: disconnect ONLY `net_east_edge` while keeping `ts-e2e-station-e1` RUNNING
	// and connected to its local MySQL over `net_station_e1_db`!
	eastNet, stationIP := resolveContainerNetwork(t, "ts-e2e-station-e1", "net_east_edge")
	if out, err := runDocker(t, "network", "disconnect", eastNet, "ts-e2e-station-e1"); err != nil {
		t.Fatalf("docker network disconnect %s ts-e2e-station-e1 failed: %v (%s)", eastNet, err, out)
	}
	reconnected := false
	reconnect := func() {
		if reconnected {
			return
		}
		if out, err := runDocker(t, "network", "connect", "--ip", stationIP, eastNet, "ts-e2e-station-e1"); err != nil {
			t.Fatalf("docker network connect --ip %s %s ts-e2e-station-e1 failed: %v (%s)", stationIP, eastNet, err, out)
		}
		reconnected = true
	}
	t.Cleanup(func() {
		if !reconnected {
			_, _ = runDocker(t, "network", "connect", "--ip", stationIP, eastNet, "ts-e2e-station-e1")
		}
	})
	time.Sleep(1 * time.Second)

	// Concurrent edits while WAN-partitioned (both agents RUNNING and actively capturing into _sync_outbox!):
	// A. FIELD_MERGE: Group changes status='GROUP_MERGED', Station changes notes='STATION_MERGED'
	mustExec(t, dbGroup, `UPDATE biz_work_orders SET status = 'GROUP_MERGED' WHERE order_id = 'WO-E2E-EAST-1'`)
	mustExec(t, dbSE1, `UPDATE biz_work_orders SET notes = 'STATION_MERGED' WHERE order_id = 'WO-E2E-EAST-1'`)

	// B. HIGHER_LEVEL_WINS: Group sets price=1.25, Station sets price=0.55
	mustExec(t, dbGroup, `UPDATE biz_pricing_policy SET unit_price = 1.25 WHERE policy_id = 'POL-E2E-EAST'`)
	mustExec(t, dbSE1, `UPDATE biz_pricing_policy SET unit_price = 0.55 WHERE policy_id = 'POL-E2E-EAST'`)

	// C. LOWER_LEVEL_WINS: Group sets metric_value=50.0, Station sets metric_value=88.8
	mustExec(t, dbGroup, `UPDATE biz_device_telemetry SET metric_value = 50.0 WHERE device_id = 'DEV-E2E-1'`)
	mustExec(t, dbSE1, `UPDATE biz_device_telemetry SET metric_value = 88.8 WHERE device_id = 'DEV-E2E-1'`)

	// D. HLC_LWW: Group edits first; wait until group-hq actually captures it into _sync_outbox
	// (stamping its HLC) before Station writes so Station's HLC is deterministically greater
	// regardless of 500ms trigger_outbox ticker phase alignment -> Station MUST win!
	mustExec(t, dbGroup, `UPDATE biz_station_notes SET content = 'group-earlier-lww', updated_by = 'group-hq' WHERE note_id = 'NOTE-LWW-1'`)
	waitUntil(t, 10*time.Second, "group-hq captures NOTE-LWW-1 into _sync_outbox before Station writes", func() bool {
		var cnt int
		err := dbGroup.QueryRow(`SELECT COUNT(*) FROM _sync_outbox WHERE table_name = 'biz_station_notes' AND pk_value = 'NOTE-LWW-1' AND after_json LIKE '%group-earlier-lww%'`).Scan(&cnt)
		return err == nil && cnt > 0
	})
	time.Sleep(50 * time.Millisecond)
	mustExec(t, dbSE1, `UPDATE biz_station_notes SET content = 'station-later-lww', updated_by = 'station-e1' WHERE note_id = 'NOTE-LWW-1'`)

	// E1. MANUAL_REVIEW UPDATE conflict: Group sets amount=11000, Station sets amount=14500
	mustExec(t, dbGroup, `UPDATE biz_finance_audit SET amount = 11000, remark = 'group-11000' WHERE audit_id = 'FIN-E2E-1'`)
	mustExec(t, dbSE1, `UPDATE biz_finance_audit SET amount = 14500, remark = 'station-14500' WHERE audit_id = 'FIN-E2E-1'`)

	// E2. MANUAL_REVIEW DELETE vs UPDATE conflict: Group deletes FIN-DEL-1 while Station concurrently updates amount=22000!
	mustExec(t, dbGroup, `DELETE FROM biz_finance_audit WHERE audit_id = 'FIN-DEL-1'`)
	mustExec(t, dbSE1, `UPDATE biz_finance_audit SET amount = 22000, remark = 'station-concurrent-update' WHERE audit_id = 'FIN-DEL-1'`)

	// Let BOTH running agents capture their edits into _sync_outbox while partitioned!
	time.Sleep(1800 * time.Millisecond)

	// Heal the WAN partition (re-attach net_east_edge with original static IP — zero container restart!)
	reconnect()

	// Verify A, B, C, D converge identically across all 3 real MySQL servers!
	// Wait window (45s) exceeds default CircuitMaxBackoffMS (30s) in case the 3s WAN partition opened backoff.
	dbNames := []string{"group-hq", "branch-east", "station-e1"}
	dbs := []*sql.DB{dbGroup, dbBE, dbSE1}
	var lastSnap string
	deadline := time.Now().Add(45 * time.Second)
	converged := false
	for time.Now().Before(deadline) {
		allOK := true
		var sb strings.Builder
		for i, db := range dbs {
			st, _ := queryCol(db, "SELECT status FROM biz_work_orders WHERE order_id = ?", "WO-E2E-EAST-1")
			nt, _ := queryCol(db, "SELECT notes FROM biz_work_orders WHERE order_id = ?", "WO-E2E-EAST-1")
			pr, _ := queryCol(db, "SELECT unit_price FROM biz_pricing_policy WHERE policy_id = ?", "POL-E2E-EAST")
			mv, _ := queryCol(db, "SELECT metric_value FROM biz_device_telemetry WHERE device_id = ?", "DEV-E2E-1")
			lc, _ := queryCol(db, "SELECT content FROM biz_station_notes WHERE note_id = ?", "NOTE-LWW-1")
			fmt.Fprintf(&sb, "%s(st=%q,nt=%q,pr=%q,mv=%q,lc=%q) ", dbNames[i], st, nt, pr, mv, lc)
			if st != "GROUP_MERGED" || nt != "STATION_MERGED" || pr != "1.25" || mv != "88.8" || lc != "station-later-lww" {
				allOK = false
			}
		}
		lastSnap = sb.String()
		if allOK {
			converged = true
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	if !converged {
		t.Fatalf("timeout after 45s waiting for FIELD_MERGE/HIGHER_LEVEL_WINS/LOWER_LEVEL_WINS/HLC_LWW convergence across all 3 MySQLs; last state: %s", lastSnap)
	}

	// Regression Proof (v1.3.7 P0): Post-FIELD_MERGE sequential same-origin update MUST NOT be dropped!
	mustExec(t, dbSE1, `UPDATE biz_work_orders SET notes = 'STATION_MERGED_V2' WHERE order_id = 'WO-E2E-EAST-1'`)
	waitUntil(t, 15*time.Second, "Post-FIELD_MERGE sequential same-origin update converges to Group & Branch-East", func() bool {
		for _, db := range []*sql.DB{dbGroup, dbBE, dbSE1} {
			st, _ := queryCol(db, "SELECT status FROM biz_work_orders WHERE order_id = ?", "WO-E2E-EAST-1")
			nt, _ := queryCol(db, "SELECT notes FROM biz_work_orders WHERE order_id = ?", "WO-E2E-EAST-1")
			if st != "GROUP_MERGED" || nt != "STATION_MERGED_V2" {
				return false
			}
		}
		return true
	})

	// Verify E1 & E2: MANUAL_REVIEW created PENDING conflicts for BOTH FIN-E2E-1 (UPDATE) and FIN-DEL-1 (DELETE vs UPDATE)!
	type conflictItem struct {
		NodeID     string `json:"node_id"`
		ConflictID string `json:"conflict_id"`
		TableName  string `json:"table_name"`
		PKValue    string `json:"pk_value"`
		Status     string `json:"status"`
	}
	type conflictResp struct {
		Conflicts []conflictItem `json:"conflicts"`
	}
	var cList conflictResp
	waitUntil(t, 20*time.Second, "PENDING manual conflicts for BOTH FIN-E2E-1 and FIN-DEL-1 appear via federated API", func() bool {
		apiJSON(t, http.MethodGet, "/api/v1/conflicts?status=PENDING", nil, &cList)
		hasUpd, hasDel := false, false
		for _, c := range cList.Conflicts {
			if c.PKValue == "FIN-E2E-1" {
				hasUpd = true
			}
			if c.PKValue == "FIN-DEL-1" {
				hasDel = true
			}
		}
		return hasUpd && hasDel
	})

	// Confirm FIN-DEL-1 was NOT silently deleted on Station-E1 while awaiting human arbitration!
	if amt, ok := queryCol(dbSE1, "SELECT amount FROM biz_finance_audit WHERE audit_id = ?", "FIN-DEL-1"); !ok || amt != "22000" {
		t.Fatalf("MANUAL_REVIEW DELETE protection failed: expected FIN-DEL-1 preserved at 22000 on Station-E1, got ok=%v amt=%q", ok, amt)
	}

	// Resolve FIN-E2E-1 with CUSTOM_MERGE 12800 AND resolve FIN-DEL-1 with CUSTOM_MERGE 22500!
	var finUpdTarget, finDelTarget *conflictItem
	for i := range cList.Conflicts {
		c := &cList.Conflicts[i]
		if c.PKValue == "FIN-E2E-1" && finUpdTarget == nil {
			finUpdTarget = c
		}
		if c.PKValue == "FIN-DEL-1" && finDelTarget == nil {
			finDelTarget = c
		}
	}
	if code := apiJSON(t, http.MethodPost, fmt.Sprintf("/api/v1/conflicts/%s/%s/resolve", finUpdTarget.NodeID, finUpdTarget.ConflictID), map[string]any{
		"choice": "CUSTOM_MERGE",
		"custom_data": map[string]any{
			"audit_id": "FIN-E2E-1", "station_id": "station-e1", "subject": "高敏备件核销",
			"amount": 12800.0, "approval_state": "ARBITRATED", "remark": "Docker真集群人工仲裁定稿",
		},
	}, nil); code != 200 {
		t.Fatalf("resolve FIN-E2E-1 conflict returned HTTP %d", code)
	}
	if code := apiJSON(t, http.MethodPost, fmt.Sprintf("/api/v1/conflicts/%s/%s/resolve", finDelTarget.NodeID, finDelTarget.ConflictID), map[string]any{
		"choice": "CUSTOM_MERGE",
		"custom_data": map[string]any{
			"audit_id": "FIN-DEL-1", "station_id": "station-e1", "subject": "高敏删除冲突核销",
			"amount": 22500.0, "approval_state": "RESTORED_BY_ADMIN", "remark": "删除冲突人工仲裁保留",
		},
	}, nil); code != 200 {
		t.Fatalf("resolve FIN-DEL-1 conflict returned HTTP %d", code)
	}

	// Verify ALL 3 MySQL servers converge to 12800 & 22500 AND all PENDING conflicts auto-close to 0!
	waitUntil(t, 30*time.Second, "Both manual resolutions converge across all 3 MySQLs and close all pending conflicts", func() bool {
		for _, db := range []*sql.DB{dbGroup, dbBE, dbSE1} {
			a1, _ := queryCol(db, "SELECT amount FROM biz_finance_audit WHERE audit_id = ?", "FIN-E2E-1")
			a2, _ := queryCol(db, "SELECT amount FROM biz_finance_audit WHERE audit_id = ?", "FIN-DEL-1")
			if a1 != "12800" || a2 != "22500" {
				return false
			}
		}
		var rem conflictResp
		apiJSON(t, http.MethodGet, "/api/v1/conflicts?status=PENDING", nil, &rem)
		return len(rem.Conflicts) == 0
	})
}

// E2E-10: Real MySQL 8.4 Schema Evolution (ALTER TABLE ADD COLUMN) + IGNORE_EXTRA_COLS + Strict SEND_TO_DLQ +
// Remote RetryDLQ Tree Relay Proof (Station-E1 -> Branch-East DLQ Retry -> Relays to Group-HQ DLQ Retry -> 0 Pending DLQ)!
func TestE2E10_RealMySQL_SchemaEvolutionAndDLQRetry(t *testing.T) {
	dbGroup := openDB(t, "group-hq")
	dbBE := openDB(t, "branch-east")
	dbSE1 := openDB(t, "station-e1")

	// Add column `fw_ver` ONLY on Station-E1 MySQL!
	mustExec(t, dbSE1, `ALTER TABLE biz_device_telemetry ADD COLUMN fw_ver VARCHAR(32) NOT NULL DEFAULT 'v2.0'`)

	// Trigger rule hot-reload so station-e1 MySQL triggers regenerate with `fw_ver`
	var rulesResp struct {
		Rules []map[string]any `json:"rules"`
	}
	apiJSON(t, http.MethodGet, "/api/v1/rules", nil, &rulesResp)
	var devRule map[string]any
	for _, r := range rulesResp.Rules {
		if r["table_name"] == "biz_device_telemetry" {
			devRule = r
			break
		}
	}
	if devRule == nil {
		t.Fatal("biz_device_telemetry rule not found")
	}
	if code := apiJSON(t, http.MethodPost, "/api/v1/rules", devRule, nil); code != 200 {
		t.Fatalf("hot reload rule failed: HTTP %d", code)
	}

	// 1. Under IGNORE_EXTRA_COLS: station-e1 writes new row with fw_ver='v2.9' -> MUST sync cleanly into older-schema Branch-East & Group!
	mustExec(t, dbSE1, `INSERT INTO biz_device_telemetry(device_id, station_id, metric_name, metric_value, health_status, updated_by, fw_ver)
		VALUES ('DEV-V2-COMPAT', 'station-e1', '频率', 50.0, 'OK', 'station-e1', 'v2.9')`)
	waitUntil(t, 15*time.Second, "IGNORE_EXTRA_COLS syncs DEV-V2-COMPAT to older-schema Group MySQL", func() bool {
		_, ok := queryCol(dbGroup, "SELECT device_id FROM biz_device_telemetry WHERE device_id = ?", "DEV-V2-COMPAT")
		return ok
	})

	// 2. Switch rule to strict SEND_TO_DLQ via API (propagates to all containers!)
	devRule["schema_mismatch_policy"] = "SEND_TO_DLQ"
	if code := apiJSON(t, http.MethodPost, "/api/v1/rules", devRule, nil); code != 200 {
		t.Fatalf("update rule to SEND_TO_DLQ failed: HTTP %d", code)
	}
	t.Cleanup(func() {
		devRule["schema_mismatch_policy"] = "IGNORE_EXTRA_COLS"
		apiJSON(t, http.MethodPost, "/api/v1/rules", devRule, nil)
	})

	mustExec(t, dbSE1, `INSERT INTO biz_device_telemetry(device_id, station_id, metric_name, metric_value, health_status, updated_by, fw_ver)
		VALUES ('DEV-V2-DLQ', 'station-e1', '功率', 99.5, 'OK', 'station-e1', 'v3.1')`)

	type dlqResp struct {
		Items []struct {
			NodeID  string `json:"node_id"`
			DLQID   string `json:"dlq_id"`
			PKValue string `json:"pk_value"`
			Status  string `json:"status"`
		} `json:"items"`
	}
	var dlq dlqResp
	waitUntil(t, 15*time.Second, "Strict schema mismatch quarantined into branch-east DLQ", func() bool {
		apiJSON(t, http.MethodGet, "/api/v1/dlq?status=PENDING", nil, &dlq)
		for _, it := range dlq.Items {
			if it.NodeID == "branch-east" && it.PKValue == "DEV-V2-DLQ" {
				return true
			}
		}
		return false
	})

	// 3. DBA upgrades branch-east MySQL DDL, then retries branch-east DLQ via Group federated REST API!
	mustExec(t, dbBE, `ALTER TABLE biz_device_telemetry ADD COLUMN fw_ver VARCHAR(32) NOT NULL DEFAULT ''`)
	for _, it := range dlq.Items {
		if it.NodeID == "branch-east" && it.PKValue == "DEV-V2-DLQ" {
			if code := apiJSON(t, http.MethodPost, fmt.Sprintf("/api/v1/dlq/%s/%s/retry", it.NodeID, it.DLQID), nil, nil); code != 200 {
				t.Fatalf("remote RetryDLQ on branch-east failed: HTTP %d", code)
			}
		}
	}
	fwBE, okBE := queryCol(dbBE, "SELECT fw_ver FROM biz_device_telemetry WHERE device_id = ?", "DEV-V2-DLQ")
	if !okBE || fwBE != "v3.1" {
		t.Fatalf("expected DEV-V2-DLQ with fw_ver=v3.1 on branch-east after RetryDLQ, got ok=%v fw=%q", okBE, fwBE)
	}

	// 4. TREE RELAY PROOF: RetryDLQ on branch-east MUST relay DEV-V2-DLQ upward to group-hq!
	//    Since group-hq does not yet have `fw_ver` under SEND_TO_DLQ, it quarantines into group-hq DLQ!
	var grpDLQ dlqResp
	waitUntil(t, 18*time.Second, "Retried branch-east DLQ relays up to group-hq and hits group-hq DLQ", func() bool {
		apiJSON(t, http.MethodGet, "/api/v1/dlq?status=PENDING", nil, &grpDLQ)
		for _, it := range grpDLQ.Items {
			if it.NodeID == "group-hq" && it.PKValue == "DEV-V2-DLQ" {
				return true
			}
		}
		return false
	})

	// 5. DBA upgrades group-hq MySQL DDL, retries group-hq DLQ -> DEV-V2-DLQ lands in group-hq with fw_ver='v3.1' & 0 PENDING DLQ!
	mustExec(t, dbGroup, `ALTER TABLE biz_device_telemetry ADD COLUMN fw_ver VARCHAR(32) NOT NULL DEFAULT ''`)
	for _, it := range grpDLQ.Items {
		if it.NodeID == "group-hq" && it.PKValue == "DEV-V2-DLQ" {
			if code := apiJSON(t, http.MethodPost, fmt.Sprintf("/api/v1/dlq/%s/%s/retry", it.NodeID, it.DLQID), nil, nil); code != 200 {
				t.Fatalf("RetryDLQ on group-hq failed: HTTP %d", code)
			}
		}
	}
	fwG, okG := queryCol(dbGroup, "SELECT fw_ver FROM biz_device_telemetry WHERE device_id = ?", "DEV-V2-DLQ")
	if !okG || fwG != "v3.1" {
		t.Fatalf("expected DEV-V2-DLQ with fw_ver=v3.1 on group-hq after RetryDLQ, got ok=%v fw=%q", okG, fwG)
	}

	// Verify 0 pending DLQ across entire cluster!
	var remDLQ dlqResp
	apiJSON(t, http.MethodGet, "/api/v1/dlq?status=PENDING", nil, &remDLQ)
	if len(remDLQ.Items) != 0 {
		t.Fatalf("expected 0 pending DLQ items after retries, got %+v", remDLQ.Items)
	}

	// Restore IGNORE_EXTRA_COLS & trigger hot-reload so branch-east/group-hq triggers include fw_ver,
	// then update DEV-V2-COMPAT & DEV-E2E-1 so fw_ver converges across all 3 aligned schemas for E2E-14!
	devRule["schema_mismatch_policy"] = "IGNORE_EXTRA_COLS"
	if code := apiJSON(t, http.MethodPost, "/api/v1/rules", devRule, nil); code != 200 {
		t.Fatalf("restore IGNORE_EXTRA_COLS failed: HTTP %d", code)
	}
	mustExec(t, dbSE1, `UPDATE biz_device_telemetry SET metric_value = 50.1 WHERE device_id = 'DEV-V2-COMPAT'`)
	mustExec(t, dbSE1, `UPDATE biz_device_telemetry SET health_status = 'ONLINE' WHERE device_id = 'DEV-E2E-1'`)
	waitUntil(t, 15*time.Second, "Post-DDL alignment syncs fw_ver for DEV-V2-COMPAT & DEV-E2E-1 to Group & Branch-East", func() bool {
		g1, _ := queryCol(dbGroup, "SELECT fw_ver FROM biz_device_telemetry WHERE device_id = ?", "DEV-V2-COMPAT")
		b1, _ := queryCol(dbBE, "SELECT fw_ver FROM biz_device_telemetry WHERE device_id = ?", "DEV-V2-COMPAT")
		g2, _ := queryCol(dbGroup, "SELECT fw_ver FROM biz_device_telemetry WHERE device_id = ?", "DEV-E2E-1")
		b2, _ := queryCol(dbBE, "SELECT fw_ver FROM biz_device_telemetry WHERE device_id = ?", "DEV-E2E-1")
		return g1 == "v2.9" && b1 == "v2.9" && g2 == "v2.0" && b2 == "v2.0"
	})
}

// E2E-11: Real MySQL 8.4 Silent Drift Injection + 16-Bucket Merkle Audit +
// BOTH `SOURCE_WINS` (Authoritative Overwrite + Rogue Deletion) AND Default `MERGE_KEEP_SOURCE` (Non-Destructive Bidirectional Merge)
// WITH DIRECT MYSQL ROW-LEVEL VERIFICATION!
func TestE2E11_RealMySQL_MerkleAuditAndOneClickRepair(t *testing.T) {
	dbGroup := openDB(t, "group-hq")
	dbBE := openDB(t, "branch-east")
	dbSE1 := openDB(t, "station-e1")

	execSilent := func(db *sql.DB, stmts ...string) {
		ctx := context.Background()
		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if _, err := conn.ExecContext(ctx, `SET @treesync_applying = 1`); err != nil {
			t.Fatal(err)
		}
		for _, s := range stmts {
			if _, err := conn.ExecContext(ctx, s); err != nil {
				t.Fatalf("silent exec %q: %v", s, err)
			}
		}
		_, _ = conn.ExecContext(ctx, `SET @treesync_applying = NULL`)
	}

	// ---- PART A: Explicit `SOURCE_WINS` MUST restore tampered row AND DELETE rogue extra row (zero pollution to Group!) ----
	execSilent(dbSE1,
		`UPDATE biz_work_orders SET notes = 'SILENT_MYSQL_CORRUPTION' WHERE order_id = 'WO-E2E-EAST-1'`,
		`INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
			VALUES ('WO-ROGUE-MYSQL', 'station-e1', 'Rogue Extra Row', 'OPEN', 1, 'rogue', '', 'rogue')`,
	)

	type auditResp struct {
		Consistent      bool  `json:"consistent"`
		MismatchedRows  []any `json:"mismatched_rows"`
		ExtraOnTarget   []any `json:"extra_on_target"`
		MissingOnTarget []any `json:"missing_on_target"`
	}
	var rep auditResp
	if code := apiJSON(t, http.MethodPost, "/api/v1/reconcile/compare", map[string]string{
		"source_node_id": "group-hq",
		"target_node_id": "station-e1",
		"table_name":     "biz_work_orders",
	}, &rep); code != 200 {
		t.Fatalf("compare HTTP %d", code)
	}
	if rep.Consistent || len(rep.MismatchedRows) != 1 || len(rep.ExtraOnTarget) != 1 {
		t.Fatalf("expected Merkle audit to catch 1 mismatch + 1 extra row on real MySQL, got %+v", rep)
	}

	var repairResp struct {
		RepairedCount int       `json:"repaired_count"`
		ToTargetCount int       `json:"to_target_count"`
		ToSourceCount int       `json:"to_source_count"`
		DeletedCount  int       `json:"deleted_count"`
		RepairMode    string    `json:"repair_mode"`
		Report        auditResp `json:"report"`
	}
	if code := apiJSON(t, http.MethodPost, "/api/v1/reconcile/repair", map[string]string{
		"source_node_id": "group-hq",
		"target_node_id": "station-e1",
		"table_name":     "biz_work_orders",
		"repair_mode":    "SOURCE_WINS",
	}, &repairResp); code != 200 {
		t.Fatalf("SOURCE_WINS repair HTTP %d", code)
	}
	if repairResp.RepairedCount != 2 || repairResp.DeletedCount != 1 || repairResp.ToTargetCount != 1 || !repairResp.Report.Consistent {
		t.Fatalf("expected SOURCE_WINS repaired=2 (to_target=1 deleted=1) & consistent, got %+v", repairResp)
	}
	// DIRECT MYSQL PROOF: tampered notes MUST be restored AND rogue row MUST be gone from Station-E1, Branch-East & Group!
	if nt, ok := queryCol(dbSE1, "SELECT notes FROM biz_work_orders WHERE order_id = ?", "WO-E2E-EAST-1"); !ok || nt != "STATION_MERGED_V2" {
		t.Fatalf("SOURCE_WINS failed to restore WO-E2E-EAST-1.notes on station-e1: got ok=%v notes=%q", ok, nt)
	}
	if _, exists := queryCol(dbSE1, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-ROGUE-MYSQL"); exists {
		t.Fatal("SOURCE_WINS FAILURE: WO-ROGUE-MYSQL still exists on station-e1!")
	}
	if _, polluted := queryCol(dbGroup, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-ROGUE-MYSQL"); polluted {
		t.Fatal("CRITICAL POLLUTION: WO-ROGUE-MYSQL leaked up into Group HQ MySQL!")
	}
	if _, polluted := queryCol(dbBE, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-ROGUE-MYSQL"); polluted {
		t.Fatal("CRITICAL POLLUTION: WO-ROGUE-MYSQL leaked into Branch-East MySQL!")
	}

	// ---- PART B: Default (omitted repair_mode -> `MERGE_KEEP_SOURCE`) MUST merge BOTH sides without deleting! ----
	execSilent(dbSE1,
		`INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
			VALUES ('WO-MERGE-ONLY-SE1', 'station-e1', '站端独有静默行', 'OPEN', 111, 'se1-only', '', 'station-e1')`)
	execSilent(dbGroup,
		`INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
			VALUES ('WO-MERGE-ONLY-GRP', 'station-e1', '集团独有静默行', 'OPEN', 222, 'grp-only', '', 'group-hq')`)

	var mergeResp struct {
		RepairedCount int       `json:"repaired_count"`
		ToTargetCount int       `json:"to_target_count"`
		ToSourceCount int       `json:"to_source_count"`
		DeletedCount  int       `json:"deleted_count"`
		RepairMode    string    `json:"repair_mode"`
		Report        auditResp `json:"report"`
	}
	if code := apiJSON(t, http.MethodPost, "/api/v1/reconcile/repair", map[string]string{
		"source_node_id": "group-hq",
		"target_node_id": "station-e1",
		"table_name":     "biz_work_orders",
	}, &mergeResp); code != 200 {
		t.Fatalf("default MERGE_KEEP_SOURCE repair HTTP %d", code)
	}
	if mergeResp.RepairMode != "MERGE_KEEP_SOURCE" || mergeResp.DeletedCount != 0 || mergeResp.ToTargetCount != 1 || mergeResp.ToSourceCount != 1 || !mergeResp.Report.Consistent {
		t.Fatalf("expected default MERGE_KEEP_SOURCE (to_target=1 to_source=1 deleted=0) & consistent, got %+v", mergeResp)
	}
	// DIRECT MYSQL PROOF: BOTH silent rows must exist on Group, Branch-East & Station-E1!
	waitUntil(t, 15*time.Second, "Both MERGE_KEEP_SOURCE rows exist across Group, Branch-East & Station-E1", func() bool {
		for _, db := range []*sql.DB{dbGroup, dbBE, dbSE1} {
			_, ok1 := queryCol(db, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-MERGE-ONLY-SE1")
			_, ok2 := queryCol(db, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-MERGE-ONLY-GRP")
			if !ok1 || !ok2 {
				return false
			}
		}
		return true
	})
}

// E2E-12: Hot-Switch Transport Mode (ssh_bastion -> parent_pull_push) & Prove Bidirectional Zero Bastion Dependency,
// then cleanly restore ssh_bastion mode!
func TestE2E12_RealMySQL_HotSwitchTransportModeWithoutBastion(t *testing.T) {
	dbGroup := openDB(t, "group-hq")
	dbSE1 := openDB(t, "station-e1")

	// Switch branch-east from ssh_bastion -> parent_pull_push live via REST API!
	if code := apiJSON(t, http.MethodPut, "/api/v1/topology/nodes/branch-east", map[string]any{
		"transport_mode": "parent_pull_push",
		"bastion":        map[string]any{"enabled": false},
	}, nil); code != 200 {
		t.Fatalf("update branch-east transport_mode failed: HTTP %d", code)
	}
	t.Cleanup(func() {
		_, _ = runDocker(t, "start", "ts-e2e-ssh-bastion")
		apiJSON(t, http.MethodPut, "/api/v1/topology/nodes/branch-east", map[string]any{
			"transport_mode": "ssh_bastion",
			"bastion": map[string]any{
				"enabled":  true,
				"host":     "172.29.1.11",
				"port":     2222,
				"username": "jumpuser",
			},
		}, nil)
	})

	// Literally STOP the SSH Bastion container to PROVE bastion is no longer needed!
	if out, err := runDocker(t, "stop", "ts-e2e-ssh-bastion"); err != nil {
		t.Fatalf("stop ssh-bastion: %v (%s)", err, out)
	}

	// 1. Upward: Station-E1 writes new order -> Branch-East -> Group Pulls Directly (Parent Pull/Push, NO bastion!)
	mustExec(t, dbSE1, `INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-NO-BASTION-UP', 'station-e1', '免跳板机上行拉取验证', 'OPEN', 3600, 'parent-pull-up', '', 'station-e1')`)
	waitUntil(t, 15*time.Second, "WO-NO-BASTION-UP reaches Group MySQL with SSH bastion stopped", func() bool {
		_, ok := queryCol(dbGroup, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-NO-BASTION-UP")
		return ok
	})

	// 2. Downward: Group writes new order -> pushes directly to Branch-East -> Station-E1 (NO bastion!)
	mustExec(t, dbGroup, `INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-NO-BASTION-DN', 'station-e1', '免跳板机下行推送验证', 'OPEN', 3700, 'parent-push-dn', '', 'group-hq')`)
	waitUntil(t, 15*time.Second, "WO-NO-BASTION-DN reaches Station-E1 MySQL with SSH bastion stopped", func() bool {
		_, ok := queryCol(dbSE1, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-NO-BASTION-DN")
		return ok
	})
}

// E2E-13: Dynamic 4th-Level (L3) Container & Independent MySQL DB Extension + Snapshot Bootstrap + Clean Teardown!
func TestE2E13_RealMySQL_DynamicFourthLevelNodeContainer(t *testing.T) {
	dbGroup := openDB(t, "group-hq")
	dbBE := openDB(t, "branch-east")
	dbSE1 := openDB(t, "station-e1")
	dbL3 := openDB(t, "sub-station-e1a")

	// Launch real 7th container `ts-e2e-sub-e1a` connected to its own independent MySQL DB `treesync_sub_e1a`!
	cf := composeFile(t)
	if out, err := runDocker(t, "compose", "-f", cf, "--profile", "l3", "up", "-d", "treesync-sub-e1a"); err != nil {
		t.Fatalf("start L3 container failed: %v (%s)", err, out)
	}
	t.Cleanup(func() {
		// Delete temporary L3 work order while sub-station-e1a is still in topology so its ancestors
		// (branch-east & station-e1) do not retain orphaned rows owned by a deleted topology node!
		_, _ = dbGroup.Exec(`DELETE FROM biz_work_orders WHERE order_id = 'WO-L3-DOCKER-1'`)
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			_, inBE := queryCol(dbBE, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-L3-DOCKER-1")
			_, inSE1 := queryCol(dbSE1, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-L3-DOCKER-1")
			if !inBE && !inSE1 {
				break
			}
			time.Sleep(250 * time.Millisecond)
		}
		// Cleanly unregister L3 node from cluster topology BEFORE stopping container so E2E-14 stays 6/6 online!
		apiJSON(t, http.MethodDelete, "/api/v1/topology/nodes/sub-station-e1a", nil, nil)
		_, _ = runDocker(t, "stop", "ts-e2e-sub-e1a")
	})

	// Dynamically register L3 node `sub-station-e1a` WITHOUT passing any DB password/DSN over REST API!
	code := apiJSON(t, http.MethodPost, "/api/v1/topology/nodes", map[string]any{
		"id":                    "sub-station-e1a",
		"name":                  "上海一号站·子站A (L3)",
		"role":                  "sub_station",
		"parent_id":             "station-e1",
		"endpoint":              "http://172.29.1.50:18080",
		"transport_mode":        "direct_push_pull",
		"allow_direct_failover": true,
		"db": map[string]any{
			"driver":       "mysql",
			"capture_mode": "trigger_outbox",
		},
	}, nil)
	if code != 201 && code != 200 {
		t.Fatalf("register L3 node returned HTTP %d", code)
	}

	// Wait for 7/7 nodes online in federated Overview
	waitUntil(t, 20*time.Second, "7/7 real MySQL containers online including L3 sub-station-e1a", func() bool {
		var ov struct {
			OnlineNodes int `json:"online_nodes"`
			TotalNodes  int `json:"total_nodes"`
		}
		apiJSON(t, http.MethodGet, "/api/v1/cluster/overview", nil, &ov)
		return ov.TotalNodes == 7 && ov.OnlineNodes == 7
	})

	// Trigger remote snapshot bootstrap of global sys_dict from Group -> L3!
	if code := apiJSON(t, http.MethodPost, "/api/v1/sync/snapshot", map[string]string{
		"table_name":     "sys_dict",
		"source_node_id": "group-hq",
		"target_node_id": "sub-station-e1a",
	}, nil); code != 200 {
		var activation json.RawMessage
		apiJSON(t, http.MethodGet, "/api/v1/topology/config/publish-status", nil, &activation)
		t.Fatalf("L3 snapshot bootstrap returned HTTP %d; config activation: %s", code, activation)
	}
	if _, ok := queryCol(dbL3, "SELECT dict_value FROM sys_dict WHERE dict_key = ?", "E2E_GLOBAL_KEY"); !ok {
		t.Fatal("L3 MySQL DB did not receive sys_dict via snapshot bootstrap")
	}

	// Insert work order at L3 MySQL -> must traverse 4 hops (L3 -> L2 -> L1 -> L0)!
	mustExec(t, dbL3, `INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-L3-DOCKER-1', 'sub-station-e1a', '四级子站真MySQL上报', 'OPEN', 1680, 'from-L3', '', 'sub-station-e1a')`)
	waitUntil(t, 20*time.Second, "WO-L3-DOCKER-1 traverses 4 hops L3->L2->L1->L0", func() bool {
		_, ok2 := queryCol(dbSE1, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-L3-DOCKER-1")
		_, ok1 := queryCol(dbBE, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-L3-DOCKER-1")
		_, ok0 := queryCol(dbGroup, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-L3-DOCKER-1")
		return ok2 && ok1 && ok0
	})

	// Group updates WO-L3-DOCKER-1 -> traverses 4 hops back DOWN L0->L1->L2->L3!
	mustExec(t, dbGroup, `UPDATE biz_work_orders SET status = 'L0_CONFIRMED' WHERE order_id = 'WO-L3-DOCKER-1'`)
	waitUntil(t, 20*time.Second, "Group update cascades 4 hops down to L3 MySQL", func() bool {
		st, _ := queryCol(dbL3, "SELECT status FROM biz_work_orders WHERE order_id = ?", "WO-L3-DOCKER-1")
		return st == "L0_CONFIRMED"
	})

	// Merkle-verify L3 against Group HQ before cleanup removes L3!
	var l3Rep struct {
		Consistent bool `json:"consistent"`
	}
	if code := apiJSON(t, http.MethodPost, "/api/v1/reconcile/compare", map[string]string{
		"source_node_id": "group-hq",
		"target_node_id": "sub-station-e1a",
		"table_name":     "biz_work_orders",
	}, &l3Rep); code != 200 || !l3Rep.Consistent {
		t.Fatalf("L3 Merkle check failed (code=%d): %+v", code, l3Rep)
	}
}

// E2E-14: Final Global Merkle Consistency Sweep Across ALL 6 Active Bidirectional Tables & All 5 Child Nodes +
// Zero Pending Conflicts, Zero Pending DLQ, and Manual Bounded GC API Smoke!
func TestE2E14_RealMySQL_FinalGlobalMerkleConsistencySweep(t *testing.T) {
	// Wait for 6/6 online after E2E-12 & E2E-13 cleanups settle
	waitUntil(t, 20*time.Second, "6/6 real MySQL containers online before global sweep", func() bool {
		var ov struct {
			OnlineNodes int `json:"online_nodes"`
			TotalNodes  int `json:"total_nodes"`
		}
		code := apiJSON(t, http.MethodGet, "/api/v1/cluster/overview", nil, &ov)
		return code == 200 && ov.TotalNodes == 6 && ov.OnlineNodes == 6
	})

	targets := []string{"branch-east", "branch-west", "station-e1", "station-e2", "station-w1"}
	tables := []string{
		"biz_work_orders",
		"biz_device_telemetry",
		"biz_pricing_policy",
		"sys_dict",
		"biz_finance_audit",
		"biz_station_notes",
	}

	for _, tbl := range tables {
		for _, tgt := range targets {
			var rep struct {
				Consistent      bool  `json:"consistent"`
				SourceRowCount  int   `json:"source_row_count"`
				TargetRowCount  int   `json:"target_row_count"`
				MatchedCount    int   `json:"matched_count"`
				MissingOnTarget []any `json:"missing_on_target"`
				ExtraOnTarget   []any `json:"extra_on_target"`
				MismatchedRows  []any `json:"mismatched_rows"`
			}
			deadline := time.Now().Add(15 * time.Second)
			for time.Now().Before(deadline) {
				code := apiJSON(t, http.MethodPost, "/api/v1/reconcile/compare", map[string]string{
					"source_node_id": "group-hq",
					"target_node_id": tgt,
					"table_name":     tbl,
				}, &rep)
				if code == 200 && rep.Consistent {
					break
				}
				time.Sleep(300 * time.Millisecond)
			}
			if !rep.Consistent {
				t.Fatalf("Merkle mismatch after 15s: group-hq <-> %s (%s): src=%d tgt=%d matched=%d missing=%v extra=%v mismatched=%v",
					tgt, tbl, rep.SourceRowCount, rep.TargetRowCount, rep.MatchedCount, rep.MissingOnTarget, rep.ExtraOnTarget, rep.MismatchedRows)
			}
		}
	}

	// Cluster-wide hygiene checks: 0 pending conflicts, 0 pending DLQ
	for path, collection := range map[string]string{"conflicts": "conflicts", "dlq": "items"} {
		code, body := apiRaw(t, consoleBaseURL, http.MethodGet, "/api/v1/"+path+"?status=PENDING", nil, nil)
		if err := checkEmptyAuditPage(code, body, collection); err != nil {
			t.Fatalf("pending %s: %v", path, err)
		}
	}
	for _, node := range append([]string{"group-hq"}, targets...) {
		db := openMetaDB(t, node)
		for _, table := range []string{"_sync_conflicts", "_sync_dlq"} {
			var total int
			if err := db.QueryRow("SELECT COUNT(*) FROM "+table+" WHERE status = ?", "PENDING").Scan(&total); err != nil || total != 0 {
				t.Fatalf("%s %s: pending=%d, err=%v", node, table, total, err)
			}
		}
	}

	// Verify POST /api/v1/gc/run executes cleanly on live Group HQ container
	var gcResp struct {
		NodeID string `json:"node_id"`
	}
	if code := apiJSON(t, http.MethodPost, "/api/v1/gc/run", map[string]string{"node_id": "group-hq"}, &gcResp); code != 200 || gcResp.NodeID != "group-hq" {
		t.Fatalf("POST /api/v1/gc/run failed (code=%d): %+v", code, gcResp)
	}
}
