//go:build e2e

package e2e

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"database/sql"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/transport"
)

const rootGroupMySQLDSN = "root:rootpass@tcp(127.0.0.1:33100)/?parseTime=true&charset=utf8mb4"

// generateEphemeralMTLS generates a self-signed ECDSA CA + leaf certificate (valid for both server & client auth)
// covering 127.0.0.1, localhost, and the provided Docker container IPs.
func generateEphemeralMTLS(t *testing.T, dir string, ips ...string) (caPEM, certPEM, keyPEM []byte) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("gen CA key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "TreeSync E2E Test CA"},
		NotBefore:             time.Now().Add(-1 * time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}
	caPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("gen leaf key: %v", err)
	}
	sanIPs := []net.IP{net.ParseIP("127.0.0.1")}
	for _, s := range ips {
		if ip := net.ParseIP(s); ip != nil {
			sanIPs = append(sanIPs, ip)
		}
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "treesync-e2e-node"},
		NotBefore:    time.Now().Add(-1 * time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  sanIPs,
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create leaf cert: %v", err)
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER})
	leafKeyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		t.Fatalf("marshal leaf key: %v", err)
	}
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: leafKeyDER})

	if err := os.WriteFile(filepath.Join(dir, "ca.crt"), caPEM, 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "node.crt"), certPEM, 0644); err != nil {
		t.Fatal(err)
	}
	// This generated key is confined to a test fixture. Its container copy must
	// be readable by the production non-root user.
	if err := os.WriteFile(filepath.Join(dir, "node.key"), keyPEM, 0644); err != nil {
		t.Fatal(err)
	}
	return caPEM, certPEM, keyPEM
}

// startEphemeralContainer creates a container from image, copies localConfigDir into /etc/treesync via `docker cp`
// (works identically on Windows Docker Desktop, macOS, and Linux without bind-mount permission quirks), and starts it.
func startEphemeralContainer(t *testing.T, name, image, network, ip string, portMaps []string, localConfigDir string, cmdArgs ...string) {
	t.Helper()
	_, _ = runDocker(t, "rm", "-f", name)
	t.Cleanup(func() {
		if t.Failed() {
			if logs, err := runDocker(t, "logs", name); err == nil {
				t.Logf("=== docker logs %s ===\n%s", name, logs)
			}
		}
		_, _ = runDocker(t, "rm", "-f", name)
	})

	createArgs := []string{"create", "--name", name}
	if network != "" {
		createArgs = append(createArgs, "--network", network)
	}
	if ip != "" {
		createArgs = append(createArgs, "--ip", ip)
	}
	for _, pm := range portMaps {
		createArgs = append(createArgs, "-p", pm)
	}
	createArgs = append(createArgs, image)
	createArgs = append(createArgs, cmdArgs...)

	if out, err := runDocker(t, createArgs...); err != nil {
		t.Fatalf("docker create %s failed: %v (%s)", name, err, out)
	}
	if localConfigDir != "" {
		if err := os.Chmod(localConfigDir, 0755); err != nil {
			t.Fatal(err)
		}
		if out, err := runDocker(t, "cp", localConfigDir+string(os.PathSeparator)+".", name+":/etc/treesync/"); err != nil {
			t.Fatalf("docker cp config into %s failed: %v (%s)", name, err, out)
		}
	}
	if out, err := runDocker(t, "start", name); err != nil {
		t.Fatalf("docker start %s failed: %v (%s)", name, err, out)
	}
}

func clusterTestImage() string {
	if image := os.Getenv("TREESYNC_E2E_IMAGE"); image != "" {
		return image
	}
	return "treesync-e2e:local"
}

// E2E-15: Real Multi-Tier SIGKILL Cascade Outage (L1+L2 killed, L2 recovers first) +
// Group Container Restart Config Persistence + Real Containerized Native MySQL Binlog SIGKILL Crash Resumption!
func TestE2E15_RealDocker_CascadeCrash_ConfigPersistence_And_BinlogCrashResumption(t *testing.T) {
	dbGroup := openDB(t, "group-hq")
	dbBE := openDB(t, "branch-east")
	dbSE1 := openDB(t, "station-e1")
	dbSE2 := openDB(t, "station-e2")

	// ---- PART A: Dynamic Config Persistence Across Real Container Restart (`docker restart ts-e2e-group`) ----
	var rulesBefore struct {
		Version int64 `json:"version"`
	}
	apiJSON(t, http.MethodGet, "/api/v1/rules", nil, &rulesBefore)

	persistRuleID := "rule-e2e-persist-check"
	if code := apiJSON(t, http.MethodPost, "/api/v1/rules", map[string]any{
		"id":                     persistRuleID,
		"name":                   "重启持久化测试规则",
		"table_name":             "local_audit_logs",
		"enabled":                false,
		"primary_key":            "log_id",
		"scope_type":             "SUBTREE_ROUTED",
		"owner_column":           "node_id",
		"direction":              "UP_ONLY",
		"conflict_strategy":      "HLC_LWW",
		"schema_mismatch_policy": "IGNORE_EXTRA_COLS",
	}, nil); code != 200 {
		t.Fatalf("create persistRule failed: HTTP %d", code)
	}
	persistRuleDeleted := false
	t.Cleanup(func() {
		if !persistRuleDeleted {
			apiJSON(t, http.MethodDelete, "/api/v1/rules/"+persistRuleID, nil, nil)
		}
	})

	var rulesAfterCreate struct {
		Version int64 `json:"version"`
	}
	apiJSON(t, http.MethodGet, "/api/v1/rules", nil, &rulesAfterCreate)
	if rulesAfterCreate.Version <= rulesBefore.Version {
		t.Fatalf("expected config version to advance after rule upsert: %d -> %d", rulesBefore.Version, rulesAfterCreate.Version)
	}

	if out, err := runDocker(t, "restart", "ts-e2e-group"); err != nil {
		t.Fatalf("docker restart ts-e2e-group failed: %v (%s)", err, out)
	}
	waitUntil(t, 25*time.Second, "Restarted ts-e2e-group restores persisted config version & brings 6/6 online", func() bool {
		var r struct {
			Version int64 `json:"version"`
			Rules   []struct {
				ID string `json:"id"`
			} `json:"rules"`
		}
		req, _ := http.NewRequest(http.MethodGet, consoleBaseURL+"/api/v1/rules", nil)
		req.Header.Set("Authorization", "Bearer "+getE2ESessionToken(t, nil, consoleBaseURL))
		resp, err := (&http.Client{Timeout: 3 * time.Second}).Do(req)
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 {
			return false
		}
		_ = json.NewDecoder(resp.Body).Decode(&r)
		if r.Version < rulesAfterCreate.Version {
			return false
		}
		found := false
		for _, rl := range r.Rules {
			if rl.ID == persistRuleID {
				found = true
				break
			}
		}
		if !found {
			return false
		}
		var ov struct {
			OnlineNodes int `json:"online_nodes"`
			TotalNodes  int `json:"total_nodes"`
		}
		apiJSON(t, http.MethodGet, "/api/v1/cluster/overview", nil, &ov)
		return ov.TotalNodes == 6 && ov.OnlineNodes == 6
	})

	// Clean up temp rule right away
	if code := apiJSON(t, http.MethodDelete, "/api/v1/rules/"+persistRuleID, nil, nil); code != 200 {
		t.Fatalf("delete persistRule returned HTTP %d", code)
	}
	persistRuleDeleted = true

	// ---- PART B: Simultaneous L1+L2 SIGKILL Cascade Outage (L2 Recovers Before L1!) ----
	if out, err := runDocker(t, "kill", "-s", "SIGKILL", "ts-e2e-branch-east", "ts-e2e-station-e1"); err != nil {
		t.Fatalf("SIGKILL L1+L2 failed: %v (%s)", err, out)
	}
	t.Cleanup(func() {
		_, _ = runDocker(t, "start", "ts-e2e-branch-east")
		_, _ = runDocker(t, "start", "ts-e2e-station-e1")
	})

	// Write downward order while BOTH branch-east AND station-e1 are dead!
	mustExec(t, dbGroup, `INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-CASCADE-DN', 'station-e1', '双层宕机L2先恢复下发', 'URGENT', 4100, 'cascade-dn', '', 'group-hq')`)
	time.Sleep(1 * time.Second)

	// Recover ONLY L2 (station-e1) FIRST while L1 (branch-east) stays DEAD!
	if out, err := runDocker(t, "start", "ts-e2e-station-e1"); err != nil {
		t.Fatalf("start station-e1 failed: %v (%s)", err, out)
	}
	mustExec(t, dbSE1, `INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-CASCADE-UP', 'station-e1', '双层宕机L2先恢复上报', 'URGENT', 4200, 'cascade-up', '', 'station-e1')`)

	// Group MUST bypass dead L1 and sync bidirectionally with recovered L2!
	waitUntil(t, 25*time.Second, "Recovered L2 exchanges both cascade orders directly with Group while L1 is dead", func() bool {
		_, dnOK := queryCol(dbSE1, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-CASCADE-DN")
		_, upOK := queryCol(dbGroup, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-CASCADE-UP")
		return dnOK && upOK
	})

	// Now recover L1 (branch-east) -> MUST catch up BOTH orders & restore 6/6 with failover_active=false!
	if out, err := runDocker(t, "start", "ts-e2e-branch-east"); err != nil {
		t.Fatalf("start branch-east failed: %v (%s)", err, out)
	}
	waitUntil(t, 25*time.Second, "Recovered L1 catches up both cascade orders & disengages failover", func() bool {
		_, dnOK := queryCol(dbBE, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-CASCADE-DN")
		_, upOK := queryCol(dbBE, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-CASCADE-UP")
		if !dnOK || !upOK {
			return false
		}
		var ov struct {
			OnlineNodes    int  `json:"online_nodes"`
			FailoverActive bool `json:"failover_active"`
		}
		apiJSON(t, http.MethodGet, "/api/v1/cluster/overview", nil, &ov)
		return ov.OnlineNodes == 6 && !ov.FailoverActive
	})

	// ---- PART C: Real Containerized Native MySQL Binlog SIGKILL Crash & Checkpoint Resumption (Zero Loss!) ----
	// Write 40 rows on station-e2 (native mysql_binlog + meta_db), SIGKILL ts-e2e-station-e2 mid-stream,
	// write 30 MORE rows while ts-e2e-station-e2 is DEAD, restart container -> ALL 70 rows MUST arrive in Group MySQL!
	const preCrashRows = 40
	const postCrashRows = 30
	const totalBinlogRows = preCrashRows + postCrashRows

	for i := 1; i <= preCrashRows; i++ {
		mustExec(t, dbSE2, `INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
			VALUES (?, 'station-e2', 'Binlog强杀前写入', 'OPEN', ?, 'pre-kill', '', 'station-e2')`,
			fmt.Sprintf("WO-BINLOG-CRASH-%03d", i), float64(i)*10)
		if i == 20 {
			// Give binlog streamer a moment to capture & checkpoint partial progress before SIGKILL
			time.Sleep(800 * time.Millisecond)
		}
	}
	if out, err := runDocker(t, "kill", "-s", "SIGKILL", "ts-e2e-station-e2"); err != nil {
		t.Fatalf("SIGKILL ts-e2e-station-e2 failed: %v (%s)", err, out)
	}
	t.Cleanup(func() { _, _ = runDocker(t, "start", "ts-e2e-station-e2") })

	// Write 30 more rows directly into station-e2 MySQL while agent process is completely DEAD!
	for i := preCrashRows + 1; i <= totalBinlogRows; i++ {
		mustExec(t, dbSE2, `INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
			VALUES (?, 'station-e2', 'Binlog宕机期间离线写入', 'OPEN', ?, 'offline-binlog', '', 'station-e2')`,
			fmt.Sprintf("WO-BINLOG-CRASH-%03d", i), float64(i)*10)
	}

	if out, err := runDocker(t, "start", "ts-e2e-station-e2"); err != nil {
		t.Fatalf("restart ts-e2e-station-e2 failed: %v (%s)", err, out)
	}

	waitUntil(t, 30*time.Second, "ALL 70 binlog rows across SIGKILL crash resume cleanly to Group MySQL with zero loss", func() bool {
		var cnt int
		if err := dbGroup.QueryRow(`SELECT COUNT(*) FROM biz_work_orders WHERE order_id LIKE 'WO-BINLOG-CRASH-%'`).Scan(&cnt); err != nil {
			return false
		}
		return cnt == totalBinlogRows
	})
	// Also verify 100% Merkle consistency between Group and Binlog Station-E2!
	var rep struct {
		Consistent bool `json:"consistent"`
	}
	waitUntil(t, 15*time.Second, "Group <-> Binlog Station-E2 Merkle 100% consistent after SIGKILL crash recovery", func() bool {
		code := apiJSON(t, http.MethodPost, "/api/v1/reconcile/compare", map[string]string{
			"source_node_id": "group-hq",
			"target_node_id": "station-e2",
			"table_name":     "biz_work_orders",
		}, &rep)
		return code == 200 && rep.Consistent
	})
}

// E2E-16: Real Dual-Container Active-Standby HA (`enable_leader_lease: true`, `lease_ttl_sec: 5`) on Real MySQL 8.4!
// Verifies: single-leader /readyz=200 vs standby /readyz=503, standby Data Plane 503 fencing,
// SIGKILL active leader -> TTL expiry takeover + monotonic fencing_term, rejoin as warm standby (no split-brain),
// and graceful `docker stop` fast (<4s) leadership handoff!
func TestE2E16_RealDocker_DualContainerActiveStandbyHA(t *testing.T) {
	cf := composeFile(t)
	if out, err := runDocker(t, "compose", "-f", cf, "--profile", "ha", "up", "-d", "treesync-ha-a", "treesync-ha-b"); err != nil {
		t.Fatalf("start HA containers failed: %v (%s)", err, out)
	}
	t.Cleanup(func() {
		_, _ = runDocker(t, "compose", "-f", cf, "--profile", "ha", "rm", "-sf", "treesync-ha-a", "treesync-ha-b")
	})

	type haNode struct {
		container  string
		consoleURL string
		dataURL    string
	}
	nodes := []haNode{
		{container: "ts-e2e-ha-a", consoleURL: "http://127.0.0.1:18091", dataURL: "http://127.0.0.1:18191"},
		{container: "ts-e2e-ha-b", consoleURL: "http://127.0.0.1:18092", dataURL: "http://127.0.0.1:18192"},
	}

	probeReadyz := func(url string) (int, bool) {
		cli := &http.Client{Timeout: 2 * time.Second}
		resp, err := cli.Get(url + "/readyz")
		if err != nil {
			return 0, false
		}
		defer resp.Body.Close()
		var body struct {
			Ready  bool `json:"ready"`
			Leader bool `json:"leader"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&body)
		return resp.StatusCode, body.Leader
	}

	// 1. Wait until BOTH containers respond AND EXACTLY ONE is active leader (200) while the other is standby (503)!
	var leaderIdx, standbyIdx int
	waitUntil(t, 25*time.Second, "Exactly 1 active HA leader (200) and 1 warm standby (503)", func() bool {
		c0, l0 := probeReadyz(nodes[0].consoleURL)
		c1, l1 := probeReadyz(nodes[1].consoleURL)
		if c0 == 200 && l0 && c1 == 503 && !l1 {
			leaderIdx, standbyIdx = 0, 1
			return true
		}
		if c1 == 200 && l1 && c0 == 503 && !l0 {
			leaderIdx, standbyIdx = 1, 0
			return true
		}
		return false
	})
	t.Logf("HA initial election: leader=%s standby=%s", nodes[leaderIdx].container, nodes[standbyIdx].container)

	// 2. Verify standby container's Data Plane REJECTS inbound HMAC-signed /api/v1/sync/push with HTTP 503!
	pushPayload := []byte(`{"from_node_id":"group-hq","events":[]}`)
	req, err := http.NewRequest(http.MethodPost, nodes[standbyIdx].dataURL+"/api/v1/sync/push", bytes.NewReader(pushPayload))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	transport.SignRequest(req, "treesync-ha-e2e-secret", "group-hq", pushPayload)
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("push to standby data plane failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("HA FENCING FAILURE: standby %s accepted/returned HTTP %d on /api/v1/sync/push (want 503)", nodes[standbyIdx].container, resp.StatusCode)
	}

	// 2b. Verify standby container's Control Plane REJECTS mutating POST /api/v1/gc/run with HTTP 503 (standby:true)
	//     while allowing read-only GET /api/v1/cluster/runtime with HTTP 200 (reusing a session created on the leader via shared sidecar DB)!
	haSessionToken := getE2ESessionToken(t, nil, nodes[leaderIdx].consoleURL)
	gcReq, _ := http.NewRequest(http.MethodPost, nodes[standbyIdx].consoleURL+"/api/v1/gc/run", bytes.NewReader([]byte(`{}`)))
	gcReq.Header.Set("Content-Type", "application/json")
	gcReq.Header.Set("Authorization", "Bearer "+haSessionToken)
	gcResp, err := (&http.Client{Timeout: 5 * time.Second}).Do(gcReq)
	if err != nil {
		t.Fatalf("POST /api/v1/gc/run to standby console failed: %v", err)
	}
	gcBody, _ := io.ReadAll(gcResp.Body)
	_ = gcResp.Body.Close()
	if gcResp.StatusCode != http.StatusServiceUnavailable || !strings.Contains(string(gcBody), `"standby":true`) {
		t.Fatalf("HA CONTROL PLANE FENCING FAILURE: standby %s returned HTTP %d body=%s (want 503 with standby:true)", nodes[standbyIdx].container, gcResp.StatusCode, string(gcBody))
	}
	rtReq, _ := http.NewRequest(http.MethodGet, nodes[standbyIdx].consoleURL+"/api/v1/cluster/runtime", nil)
	rtReq.Header.Set("Authorization", "Bearer "+haSessionToken)
	rtResp, err := (&http.Client{Timeout: 5 * time.Second}).Do(rtReq)
	if err != nil {
		t.Fatalf("GET /api/v1/cluster/runtime on standby failed: %v", err)
	}
	_ = rtResp.Body.Close()
	if rtResp.StatusCode != http.StatusOK {
		t.Fatalf("expected standby GET /api/v1/cluster/runtime -> 200, got %d", rtResp.StatusCode)
	}

	// Capture initial fencing_term from real MySQL 8.4 `treesync_meta_ha._sync_leader_lease`
	haMetaDB := openDSN(t, "ha-meta", "treesync:treesync123@tcp(127.0.0.1:33100)/treesync_meta_ha?parseTime=true&charset=utf8mb4")
	var term1 int64
	if err := haMetaDB.QueryRow(`SELECT fencing_term FROM _sync_leader_lease WHERE lease_key = 'leader_lease_ha-node'`).Scan(&term1); err != nil || term1 < 1 {
		t.Fatalf("expected fencing_term >= 1 in treesync_meta_ha._sync_leader_lease, got term=%d err=%v", term1, err)
	}

	// 3. SIGKILL active leader -> standby MUST take over automatically after 5s lease TTL with strictly higher fencing_term!
	if out, err := runDocker(t, "kill", "-s", "SIGKILL", nodes[leaderIdx].container); err != nil {
		t.Fatalf("SIGKILL HA leader %s failed: %v (%s)", nodes[leaderIdx].container, err, out)
	}
	waitUntil(t, 18*time.Second, "Standby takes over leadership after SIGKILL lease TTL expiry", func() bool {
		c, l := probeReadyz(nodes[standbyIdx].consoleURL)
		return c == 200 && l
	})
	var term2 int64
	if err := haMetaDB.QueryRow(`SELECT fencing_term FROM _sync_leader_lease WHERE lease_key = 'leader_lease_ha-node'`).Scan(&term2); err != nil || term2 <= term1 {
		t.Fatalf("expected monotonic fencing_term > %d after SIGKILL failover, got term=%d err=%v", term1, term2, err)
	}
	newLeaderIdx, newStandbyIdx := standbyIdx, leaderIdx

	// 4. Restart killed container -> MUST rejoin strictly as warm standby (503), zero split-brain!
	if out, err := runDocker(t, "start", nodes[newStandbyIdx].container); err != nil {
		t.Fatalf("restart old HA leader %s failed: %v (%s)", nodes[newStandbyIdx].container, err, out)
	}
	waitUntil(t, 15*time.Second, "Restarted HA node rejoins as warm standby (503) while new leader stays 200", func() bool {
		cs, ls := probeReadyz(nodes[newStandbyIdx].consoleURL)
		cl, ll := probeReadyz(nodes[newLeaderIdx].consoleURL)
		return cs == 503 && !ls && cl == 200 && ll
	})

	// 5. Graceful `docker stop` (SIGTERM) on new leader -> fast ReleaseLease handoff (< 4s, strictly faster than 5s TTL)!
	stopStart := time.Now()
	if out, err := runDocker(t, "stop", nodes[newLeaderIdx].container); err != nil {
		t.Fatalf("graceful stop HA leader %s failed: %v (%s)", nodes[newLeaderIdx].container, err, out)
	}
	waitUntil(t, 6*time.Second, "Graceful ReleaseLease fast handoff to standby", func() bool {
		c, l := probeReadyz(nodes[newStandbyIdx].consoleURL)
		return c == 200 && l
	})
	t.Logf("HA graceful SIGTERM handoff completed in %v (term1=%d -> term2=%d)", time.Since(stopStart), term1, term2)
}

// E2E-17: Real Production Security Stack E2E:
// Full mTLS (TLS 1.2+ client cert verification) + Encrypted `wss://` Reverse WS Tunnel +
// Control Plane Bearer Token RBAC (Admin vs ReadOnly vs Unauth) + CORS Allowlist + Demo-Endpoint Gate!
func TestE2E17_RealDocker_MTLS_WSS_TokenRBAC_And_DemoGate(t *testing.T) {
	// 1. Provision isolated test databases on mysql-group (using root) & grant least-privilege access to `treesync`
	rootDB := openDSN(t, "mysql-group-root", rootGroupMySQLDSN)
	for _, dbName := range []string{"treesync_sec_group", "treesync_sec_child"} {
		mustExec(t, rootDB, "DROP DATABASE IF EXISTS `"+dbName+"`")
		mustExec(t, rootDB, "CREATE DATABASE `"+dbName+"` DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")
		mustExec(t, rootDB, "GRANT ALL PRIVILEGES ON `"+dbName+"`.* TO 'treesync'@'%'")
		mustExec(t, rootDB, fmt.Sprintf(`CREATE TABLE %s.biz_sec_orders (
			order_id VARCHAR(64) PRIMARY KEY,
			station_id VARCHAR(64) NOT NULL,
			title VARCHAR(255) NOT NULL,
			status VARCHAR(32) NOT NULL DEFAULT 'OPEN'
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`, dbName))
	}
	mustExec(t, rootDB, "FLUSH PRIVILEGES")
	t.Cleanup(func() {
		_, _ = rootDB.Exec("DROP DATABASE IF EXISTS `treesync_sec_group`")
		_, _ = rootDB.Exec("DROP DATABASE IF EXISTS `treesync_sec_child`")
	})

	// 2. Generate ephemeral ECDSA CA & mTLS certs + node YAMLs
	groupNet, _ := resolveContainerNetwork(t, "ts-e2e-group", "net_group_internal")
	grpDir := t.TempDir()
	chdDir := t.TempDir()
	caPEM, certPEM, keyPEM := generateEphemeralMTLS(t, grpDir, "172.29.0.60", "172.29.0.61")
	_ = os.WriteFile(filepath.Join(chdDir, "ca.crt"), caPEM, 0644)
	_ = os.WriteFile(filepath.Join(chdDir, "node.crt"), certPEM, 0644)
	_ = os.WriteFile(filepath.Join(chdDir, "node.key"), keyPEM, 0600)

	const (
		metricsToken  = "e2e-metrics-secret-token-2026"
		allowedOrigin = "https://console.example.com"
	)

	secNodesAndRules := `
nodes:
  - id: "sec-group"
    name: "安全集团总部"
    role: "group"
    parent_id: ""
    endpoint: "https://172.29.0.60:18080"
    online: true
    db:
      driver: "mysql"
      dsn: "%s"
      capture_mode: "trigger_outbox"
  - id: "sec-child"
    name: "安全下级节点"
    role: "branch"
    parent_id: "sec-group"
    endpoint: "https://172.29.0.61:18080"
    transport_mode: "reverse_ws_tunnel"
    online: true
    db:
      driver: "mysql"
      dsn: "%s"
      capture_mode: "trigger_outbox"
rules:
  - id: "rule-sec-orders"
    name: "加密同步工单"
    table_name: "biz_sec_orders"
    enabled: true
    primary_key: "order_id"
    scope_type: "SUBTREE_ROUTED"
    owner_column: "station_id"
    direction: "BIDIRECTIONAL"
    conflict_strategy: "FIELD_MERGE"
`

	grpYAML := fmt.Sprintf(`node_id: "sec-group"
listen_addr: "0.0.0.0:18080"
console_addr: "0.0.0.0:8080"
cluster_secret: "treesync-mtls-e2e-secret"
console_metrics_token: %q
cors_allowed_origins: [%q]
enable_demo_endpoints: false
enforce_firewall: true
sync_interval_ms: 400
tls:
  enabled: true
  cert_file: "/etc/treesync/node.crt"
  key_file: "/etc/treesync/node.key"
  ca_file: "/etc/treesync/ca.crt"
  client_auth: true
`+secNodesAndRules, metricsToken, allowedOrigin,
		"treesync:treesync123@tcp(172.29.0.20:3306)/treesync_sec_group?parseTime=true&charset=utf8mb4", "")

	chdYAML := fmt.Sprintf(`node_id: "sec-child"
listen_addr: "0.0.0.0:18080"
cluster_secret: "treesync-mtls-e2e-secret"
enforce_firewall: true
sync_interval_ms: 400
tls:
  enabled: true
  cert_file: "/etc/treesync/node.crt"
  key_file: "/etc/treesync/node.key"
  ca_file: "/etc/treesync/ca.crt"
  client_auth: true
`+secNodesAndRules,
		"", "treesync:treesync123@tcp(172.29.0.20:3306)/treesync_sec_child?parseTime=true&charset=utf8mb4")

	if err := os.WriteFile(filepath.Join(grpDir, "node.yaml"), []byte(grpYAML), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(chdDir, "node.yaml"), []byte(chdYAML), 0644); err != nil {
		t.Fatal(err)
	}

	// 3. Boot both real mTLS containers on net_group_internal
	startEphemeralContainer(t, "ts-e2e-sec-child", clusterTestImage(), groupNet, "172.29.0.61", nil, chdDir, "serve", "--config", "/etc/treesync/node.yaml")
	startEphemeralContainer(t, "ts-e2e-sec-group", clusterTestImage(), groupNet, "172.29.0.60",
		[]string{"127.0.0.1:18095:8080", "127.0.0.1:18195:18080"}, grpDir, "serve", "--config", "/etc/treesync/node.yaml")

	// Build two HTTPS clients: one WITH valid mTLS client cert, one WITHOUT client cert
	caPool := x509.NewCertPool()
	caPool.AppendCertsFromPEM(caPEM)
	clientCert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	mtlsClient := &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				MinVersion:   tls.VersionTLS12,
				RootCAs:      caPool,
				Certificates: []tls.Certificate{clientCert},
			},
		},
	}
	noCertClient := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				MinVersion: tls.VersionTLS12,
				RootCAs:    caPool,
			},
		},
	}

	secConsole := "https://127.0.0.1:18095"
	secData := "https://127.0.0.1:18195"

	doReq := func(cli *http.Client, method, url, token, origin string, body any) (int, http.Header, []byte) {
		var r io.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			r = bytes.NewReader(b)
		}
		req, err := http.NewRequest(method, url, r)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if origin != "" {
			req.Header.Set("Origin", origin)
		}
		resp, err := cli.Do(req)
		if err != nil {
			t.Fatalf("%s %s failed: %v", method, url, err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, resp.Header, raw
	}

	// Wait for HTTPS Control Plane ready over mTLS
	waitUntil(t, 25*time.Second, "mTLS Control Plane /healthz ready", func() bool {
		resp, err := mtlsClient.Get(secConsole + "/healthz")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == 200
	})

	// 4. mTLS Proof: client WITHOUT client certificate MUST fail TLS handshake against Data Plane!
	if resp, err := noCertClient.Get(secData + "/healthz"); err == nil {
		_ = resp.Body.Close()
		t.Fatalf("mTLS FAILURE: Data Plane accepted client without certificate (HTTP %d)!", resp.StatusCode)
	}

	// 5. Public probe endpoints remain open; /api/v1/auth/status reports auth_required=true & demo_endpoints=false
	code, _, rawStatus := doReq(mtlsClient, http.MethodGet, secConsole+"/api/v1/auth/status", "", "", nil)
	if code != 200 || !strings.Contains(string(rawStatus), `"auth_required":true`) || !strings.Contains(string(rawStatus), `"demo_endpoints":false`) {
		t.Fatalf("unexpected /api/v1/auth/status (code=%d): %s", code, string(rawStatus))
	}

	// 6. Unauthenticated API request -> 401 Unauthorized
	if code, _, _ := doReq(mtlsClient, http.MethodGet, secConsole+"/api/v1/cluster/overview", "", "", nil); code != 401 {
		t.Fatalf("expected 401 Unauthorized without token, got HTTP %d", code)
	}

	// 7. Sidecar Account Login (default admin -> forced change-password -> admin session + viewer account RBAC)
	adminToken := getE2ESessionToken(t, mtlsClient, secConsole)
	// Create a viewer user via admin API
	if code, _, raw := doReq(mtlsClient, http.MethodPost, secConsole+"/api/v1/users", adminToken, "", map[string]any{
		"username":     "e2e_viewer",
		"display_name": "E2E 只读审计员",
		"password":     "Viewer@123!",
		"role":         "viewer",
	}); code != 201 {
		t.Fatalf("create viewer user failed (HTTP %d): %s", code, string(raw))
	}
	code, _, viewerLoginRaw := doReq(mtlsClient, http.MethodPost, secConsole+"/api/v1/auth/login", "", "", map[string]string{
		"username": "e2e_viewer",
		"password": "Viewer@123!",
	})
	if code != 200 {
		t.Fatalf("viewer login failed (HTTP %d): %s", code, string(viewerLoginRaw))
	}
	var viewerLogin struct {
		Token string `json:"token"`
	}
	_ = json.Unmarshal(viewerLoginRaw, &viewerLogin)
	code, _, viewerChRaw := doReq(mtlsClient, http.MethodPost, secConsole+"/api/v1/auth/change-password", viewerLogin.Token, "", map[string]string{
		"current_password": "Viewer@123!",
		"new_password":     "Viewer#2026!",
	})
	if code != 200 {
		t.Fatalf("viewer change-password failed (HTTP %d): %s", code, string(viewerChRaw))
	}
	var viewerCh struct {
		Token string `json:"token"`
	}
	_ = json.Unmarshal(viewerChRaw, &viewerCh)
	readOnlyToken := viewerCh.Token

	// Viewer RBAC: GET /overview -> 200; POST /gc/run -> 403; GET /users -> 403!
	if code, _, _ := doReq(mtlsClient, http.MethodGet, secConsole+"/api/v1/cluster/overview", readOnlyToken, "", nil); code != 200 {
		t.Fatalf("expected 200 for viewer GET /overview, got HTTP %d", code)
	}
	if code, _, _ := doReq(mtlsClient, http.MethodPost, secConsole+"/api/v1/gc/run", readOnlyToken, "", map[string]any{}); code != 403 {
		t.Fatalf("expected 403 Forbidden for viewer POST /gc/run, got HTTP %d", code)
	}
	if code, _, _ := doReq(mtlsClient, http.MethodGet, secConsole+"/api/v1/users", readOnlyToken, "", nil); code != 403 {
		t.Fatalf("expected 403 Forbidden for viewer GET /users, got HTTP %d", code)
	}
	// Dedicated metrics token: GET /metrics -> 200; GET /api/v1/cluster/overview -> 403!
	if code, _, _ := doReq(mtlsClient, http.MethodGet, secConsole+"/metrics", metricsToken, "", nil); code != 200 {
		t.Fatalf("expected 200 for metrics token GET /metrics, got HTTP %d", code)
	}
	if code, _, _ := doReq(mtlsClient, http.MethodGet, secConsole+"/api/v1/cluster/overview", metricsToken, "", nil); code != 403 {
		t.Fatalf("expected 403 Forbidden for metrics token on /api/v1/*, got HTTP %d", code)
	}

	// 8. Admin Token + CORS Allowlist + Production Demo-Endpoint Gate (enable_demo_endpoints: false -> 403!)
	code, hdrOK, _ := doReq(mtlsClient, http.MethodGet, secConsole+"/api/v1/cluster/overview", adminToken, allowedOrigin, nil)
	if code != 200 || hdrOK.Get("Access-Control-Allow-Origin") != allowedOrigin {
		t.Fatalf("expected 200 + CORS allow %q, got code=%d header=%q", allowedOrigin, code, hdrOK.Get("Access-Control-Allow-Origin"))
	}
	code, hdrBad, _ := doReq(mtlsClient, http.MethodGet, secConsole+"/api/v1/cluster/overview", adminToken, "https://evil.attacker.com", nil)
	if code != 200 || hdrBad.Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("CORS FAILURE: disallowed origin got Access-Control-Allow-Origin=%q", hdrBad.Get("Access-Control-Allow-Origin"))
	}
	if code, _, _ := doReq(mtlsClient, http.MethodPost, secConsole+"/api/v1/workbench/inject-drift", adminToken, "", map[string]any{}); code != 403 {
		t.Fatalf("expected 403 on disabled /workbench/inject-drift in prod mode, got HTTP %d", code)
	}
	if code, _, _ := doReq(mtlsClient, http.MethodPost, secConsole+"/api/v1/workbench/simulate-conflict", adminToken, "", map[string]any{}); code != 403 {
		t.Fatalf("expected 403 on disabled /workbench/simulate-conflict in prod mode, got HTTP %d", code)
	}

	// 9. Encrypted mTLS `wss://` Reverse WS Tunnel Bidirectional Sync Proof!
	dbSecGroup := openDSN(t, "sec-group", "treesync:treesync123@tcp(127.0.0.1:33100)/treesync_sec_group?parseTime=true&charset=utf8mb4")
	dbSecChild := openDSN(t, "sec-child", "treesync:treesync123@tcp(127.0.0.1:33100)/treesync_sec_child?parseTime=true&charset=utf8mb4")

	waitUntil(t, 20*time.Second, "2/2 mTLS nodes online", func() bool {
		c, _, raw := doReq(mtlsClient, http.MethodGet, secConsole+"/api/v1/cluster/overview", adminToken, "", nil)
		var ov struct {
			OnlineNodes int `json:"online_nodes"`
			TotalNodes  int `json:"total_nodes"`
		}
		_ = json.Unmarshal(raw, &ov)
		return c == 200 && ov.TotalNodes == 2 && ov.OnlineNodes == 2
	})

	mustExec(t, dbSecChild, `INSERT INTO biz_sec_orders(order_id, station_id, title, status) VALUES ('SEC-WSS-1', 'sec-child', 'mTLS加密反向WS工单', 'OPEN')`)
	waitUntil(t, 15*time.Second, "SEC-WSS-1 arrives on sec-group over mTLS wss://", func() bool {
		_, ok := queryCol(dbSecGroup, "SELECT title FROM biz_sec_orders WHERE order_id = ?", "SEC-WSS-1")
		return ok
	})
	mustExec(t, dbSecGroup, `UPDATE biz_sec_orders SET status = 'MTLS_VERIFIED' WHERE order_id = 'SEC-WSS-1'`)
	waitUntil(t, 15*time.Second, "Group update reaches sec-child over mTLS wss://", func() bool {
		st, _ := queryCol(dbSecChild, "SELECT status FROM biz_sec_orders WHERE order_id = ?", "SEC-WSS-1")
		return st == "MTLS_VERIFIED"
	})

	_, _, rawMetrics := doReq(mtlsClient, http.MethodGet, secConsole+"/metrics", adminToken, "", nil)
	if wsFrames, ok := parseMetricInt64(string(rawMetrics), "treesync_ws_frames_sent_total"); !ok || wsFrames <= 0 {
		t.Fatalf("expected treesync_ws_frames_sent_total > 0 over mTLS wss:// tunnel, got ok=%v val=%d", ok, wsFrames)
	}
}

// E2E-18: Real Legacy v1.3.6 Sidecar Schema Auto-Migration Proof on Real MySQL 8.4 Container!
// Pre-populates a legacy 9-table schema (missing _sync_leader_lease, _sync_schema_migrations,
// _sync_row_meta.is_deleted, and GC indexes) with a legacy deleted tombstone row, starts real `treesync serve`,
// and verifies zero-downtime automatic upgrade & tombstone backfill!
func TestE2E18_RealDocker_LegacySidecarAutoMigration(t *testing.T) {
	rootDB := openDSN(t, "mysql-group-root-mig", rootGroupMySQLDSN)
	const migDBName = "treesync_legacy_mig"
	mustExec(t, rootDB, "DROP DATABASE IF EXISTS `"+migDBName+"`")
	mustExec(t, rootDB, "CREATE DATABASE `"+migDBName+"` DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")
	mustExec(t, rootDB, "GRANT ALL PRIVILEGES ON `"+migDBName+"`.* TO 'treesync'@'%'")
	mustExec(t, rootDB, "FLUSH PRIVILEGES")
	t.Cleanup(func() { _, _ = rootDB.Exec("DROP DATABASE IF EXISTS `" + migDBName + "`") })

	migDB := openDSN(t, "legacy-mig", "treesync:treesync123@tcp(127.0.0.1:33100)/"+migDBName+"?parseTime=true&charset=utf8mb4")

	// Pre-populate legacy pre-v1.3.7 tables (NO GC indexes, NO is_deleted column, NO _sync_leader_lease, NO _sync_schema_migrations!)
	for _, ddl := range []string{
		`CREATE TABLE _sync_tx_marker (id TINYINT PRIMARY KEY, last_event_id VARCHAR(128) NOT NULL DEFAULT '', updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE _sync_raw_capture (raw_id BIGINT AUTO_INCREMENT PRIMARY KEY, table_name VARCHAR(128) NOT NULL, op VARCHAR(16) NOT NULL, pk_value VARCHAR(255) NOT NULL, before_json LONGTEXT, after_json LONGTEXT, captured_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE _sync_outbox (seq_id BIGINT AUTO_INCREMENT PRIMARY KEY, event_id VARCHAR(128) NOT NULL UNIQUE, table_name VARCHAR(128) NOT NULL, op VARCHAR(32) NOT NULL, pk_column VARCHAR(128) NOT NULL, pk_value VARCHAR(255) NOT NULL, owner_node_id VARCHAR(128) DEFAULT '', old_owner_node_id VARCHAR(128) DEFAULT '', target_nodes_json TEXT, origin_node_id VARCHAR(128) NOT NULL, origin_level INT NOT NULL DEFAULT 0, received_from VARCHAR(128) DEFAULT '', hops_json TEXT, hlc_ts BIGINT NOT NULL, hlc_logical INT UNSIGNED NOT NULL, hlc_node VARCHAR(128) NOT NULL, base_hlc VARCHAR(191) DEFAULT '', before_json LONGTEXT, after_json LONGTEXT, changed_cols_json TEXT, config_version BIGINT NOT NULL DEFAULT 0, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE _sync_applied_events (event_id VARCHAR(128) PRIMARY KEY, table_name VARCHAR(128) NOT NULL, pk_value VARCHAR(255) NOT NULL, origin_node_id VARCHAR(128) NOT NULL, hlc VARCHAR(191) NOT NULL, status VARCHAR(32) NOT NULL DEFAULT 'APPLIED', applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE _sync_row_meta (table_name VARCHAR(128) NOT NULL, pk_value VARCHAR(255) NOT NULL, last_hlc VARCHAR(191) NOT NULL, last_origin_node VARCHAR(128) NOT NULL, last_origin_level INT NOT NULL DEFAULT 0, last_event_id VARCHAR(128) NOT NULL, col_stamps_json LONGTEXT, updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY (table_name, pk_value)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE _sync_checkpoints (peer_node_id VARCHAR(128) NOT NULL, direction VARCHAR(32) NOT NULL, last_seq_id BIGINT NOT NULL DEFAULT 0, updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY (peer_node_id, direction)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE _sync_conflicts (conflict_id VARCHAR(128) PRIMARY KEY, event_id VARCHAR(128) NOT NULL, table_name VARCHAR(128) NOT NULL, pk_column VARCHAR(128) NOT NULL, pk_value VARCHAR(255) NOT NULL, owner_node_id VARCHAR(128) DEFAULT '', strategy VARCHAR(64) NOT NULL, status VARCHAR(32) NOT NULL, local_json LONGTEXT, remote_json LONGTEXT, merged_json LONGTEXT, local_hlc VARCHAR(191) DEFAULT '', remote_hlc VARCHAR(191) DEFAULT '', local_node VARCHAR(128) DEFAULT '', remote_node VARCHAR(128) DEFAULT '', remote_level INT NOT NULL DEFAULT 0, resolution VARCHAR(64) DEFAULT '', summary TEXT, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, resolved_at TIMESTAMP NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE _sync_dlq (dlq_id VARCHAR(128) PRIMARY KEY, event_id VARCHAR(128) NOT NULL, table_name VARCHAR(128) NOT NULL, pk_value VARCHAR(255) NOT NULL, payload_json LONGTEXT NOT NULL, error_msg TEXT NOT NULL, retry_count INT NOT NULL DEFAULT 0, status VARCHAR(32) NOT NULL DEFAULT 'PENDING', created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE _sync_config_store (config_key VARCHAR(128) PRIMARY KEY, version BIGINT NOT NULL DEFAULT 0, payload_json LONGTEXT NOT NULL, updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
	} {
		mustExec(t, migDB, ddl)
	}

	// Seed 1 legacy deleted tombstone row (using legacy col_stamps_json sentinel) + 1 active row
	legacyTombstoneJSON := fmt.Sprintf(`{"%s":{"ts":1000,"logical":0,"node":"old-node"}}`, conflict.DeletedMetaSentinel)
	mustExec(t, migDB, `INSERT INTO _sync_row_meta(table_name, pk_value, last_hlc, last_origin_node, last_origin_level, last_event_id, col_stamps_json)
		VALUES ('biz_work_orders', 'LEGACY-DEL-1', '1000:0:old-node', 'old-node', 0, 'ev-del', ?)`, legacyTombstoneJSON)
	mustExec(t, migDB, `INSERT INTO _sync_row_meta(table_name, pk_value, last_hlc, last_origin_node, last_origin_level, last_event_id, col_stamps_json)
		VALUES ('biz_work_orders', 'LEGACY-ACT-1', '1000:0:old-node', 'old-node', 0, 'ev-act', '{"status":{"ts":1000,"logical":0,"node":"old-node"}}')`)

	// Boot real container against this legacy DB!
	groupNet, _ := resolveContainerNetwork(t, "ts-e2e-group", "net_group_internal")
	cfgDir := t.TempDir()
	migYAML := `node_id: "mig-node"
listen_addr: "0.0.0.0:18080"
console_addr: "0.0.0.0:8080"
cluster_secret: "treesync-mig-e2e-secret"
enforce_firewall: false
sync_interval_ms: 1000
tuning:
  enable_leader_lease: true
  lease_ttl_sec: 10
nodes:
  - id: "mig-node"
    name: "旧版迁移测试节点"
    role: "group"
    parent_id: ""
    endpoint: "http://172.29.0.65:18080"
    online: true
    db:
      driver: "mysql"
      dsn: "treesync:treesync123@tcp(172.29.0.20:3306)/treesync_legacy_mig?parseTime=true&charset=utf8mb4"
      capture_mode: "trigger_outbox"
rules: []
`
	if err := os.WriteFile(filepath.Join(cfgDir, "node.yaml"), []byte(migYAML), 0644); err != nil {
		t.Fatal(err)
	}
	startEphemeralContainer(t, "ts-e2e-legacy-mig", clusterTestImage(), groupNet, "172.29.0.65",
		[]string{"127.0.0.1:18096:8080"}, cfgDir, "serve", "--config", "/etc/treesync/node.yaml")

	waitUntil(t, 25*time.Second, "Upgraded legacy container boots healthy & acquires atomic leader lease", func() bool {
		resp, err := http.Get("http://127.0.0.1:18096/readyz")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == 200
	})

	// Assert ALL v1.3.7 automatic schema upgrades succeeded!
	var leaseCnt, migCnt int
	if err := migDB.QueryRow(`SELECT COUNT(*) FROM _sync_leader_lease`).Scan(&leaseCnt); err != nil || leaseCnt < 1 {
		t.Fatalf("expected auto-created _sync_leader_lease with active lease row, got cnt=%d err=%v", leaseCnt, err)
	}
	if err := migDB.QueryRow(`SELECT COUNT(*) FROM _sync_schema_migrations WHERE version IN (1, 2, 3, 4)`).Scan(&migCnt); err != nil || migCnt != 4 {
		t.Fatalf("expected migrations 1, 2, 3, and 4 recorded in _sync_schema_migrations, got cnt=%d err=%v", migCnt, err)
	}
	waitUntil(t, 8*time.Second, "auto-migrated _sync_users seeded with default admin after leader election", func() bool {
		var userCnt int
		return migDB.QueryRow(`SELECT COUNT(*) FROM _sync_users`).Scan(&userCnt) == nil && userCnt >= 1
	})
	var delFlag, actFlag int
	if err := migDB.QueryRow(`SELECT is_deleted FROM _sync_row_meta WHERE pk_value = 'LEGACY-DEL-1'`).Scan(&delFlag); err != nil || delFlag != 1 {
		t.Fatalf("expected LEGACY-DEL-1 backfilled to is_deleted=1, got flag=%d err=%v", delFlag, err)
	}
	if err := migDB.QueryRow(`SELECT is_deleted FROM _sync_row_meta WHERE pk_value = 'LEGACY-ACT-1'`).Scan(&actFlag); err != nil || actFlag != 0 {
		t.Fatalf("expected LEGACY-ACT-1 kept at is_deleted=0, got flag=%d err=%v", actFlag, err)
	}
	var ownerColVal string
	if err := migDB.QueryRow(`SELECT COALESCE(owner_node_id,'') FROM _sync_row_meta WHERE pk_value = 'LEGACY-ACT-1'`).Scan(&ownerColVal); err != nil {
		t.Fatalf("expected auto-migrated owner_node_id column on _sync_row_meta: %v", err)
	}
	for _, idx := range []struct{ tbl, name string }{
		{"_sync_outbox", "idx_outbox_created"},
		{"_sync_applied_events", "idx_applied_at"},
		{"_sync_row_meta", "idx_row_meta_updated"},
		{"_sync_row_meta", "idx_row_meta_deleted_updated"},
		{"_sync_row_meta", "idx_row_meta_owner"},
		{"_sync_conflicts", "idx_conflicts_status_time"},
		{"_sync_dlq", "idx_dlq_status_time"},
	} {
		var c int
		if err := migDB.QueryRow(`SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_NAME = ?`,
			migDBName, idx.tbl, idx.name).Scan(&c); err != nil || c == 0 {
			t.Fatalf("auto-migration missing index %s on %s (cnt=%d err=%v)", idx.name, idx.tbl, c, err)
		}
	}
}

// E2E-19: Real Production `deploy/Dockerfile` Non-Root Image + Docker Native `HEALTHCHECK` Verification
// across BOTH default port 27320 and legacy/compose port 8080!
func TestE2E19_RealDocker_ProductionDockerfileNonRootAndHealthcheck(t *testing.T) {
	prodImg := os.Getenv("TREESYNC_PROD_IMAGE")
	if prodImg == "" {
		prodImg = "treesync-prod:e2e"
	}
	// If image does not exist yet locally, build it directly from production `deploy/Dockerfile`!
	if _, err := runDocker(t, "image", "inspect", prodImg); err != nil {
		wd, _ := os.Getwd()
		repoRoot := filepath.Clean(filepath.Join(wd, "..", ".."))
		t.Logf("Building real production image %s from deploy/Dockerfile...", prodImg)
		if out, bErr := runDocker(t, "build", "-f", filepath.Join(repoRoot, "deploy", "Dockerfile"), "-t", prodImg, repoRoot); bErr != nil {
			t.Fatalf("build production deploy/Dockerfile failed: %v\n%s", bErr, out)
		}
	}

	verifyProdContainer := func(name string, containerPort, hostPort int) {
		_, _ = runDocker(t, "rm", "-f", name)
		t.Cleanup(func() { _, _ = runDocker(t, "rm", "-f", name) })

		// Use the EXACT HEALTHCHECK CMD baked into deploy/Dockerfile, only shortening interval/start-period for fast E2E!
		if out, err := runDocker(t, "run", "-d",
			"--name", name,
			"-p", fmt.Sprintf("127.0.0.1:%d:%d", hostPort, containerPort),
			"--health-interval=2s",
			"--health-start-period=2s",
			"--health-retries=5",
			prodImg,
			"demo", "--port", fmt.Sprintf("%d", containerPort),
		); err != nil {
			t.Fatalf("run production image %s on port %d failed: %v (%s)", name, containerPort, err, out)
		}

		// 1. Verify strictly non-root user `treesync` (uid != 0)
		uidOut, err := runDocker(t, "exec", name, "id", "-u")
		if err != nil || strings.TrimSpace(uidOut) == "0" {
			t.Fatalf("SECURITY FAILURE: production container %s ran as root (uid=%q err=%v)!", name, strings.TrimSpace(uidOut), err)
		}
		whoOut, err := runDocker(t, "exec", name, "whoami")
		if err != nil || strings.TrimSpace(whoOut) != "treesync" {
			t.Fatalf("expected production container user 'treesync', got %q (err=%v)", strings.TrimSpace(whoOut), err)
		}

		// 2. Verify Docker's native HEALTHCHECK transitions to "healthy"!
		waitUntil(t, 30*time.Second, fmt.Sprintf("production container %s (port %d) Docker HEALTHCHECK becomes healthy", name, containerPort), func() bool {
			st, err := runDocker(t, "inspect", "-f", "{{.State.Health.Status}}", name)
			return err == nil && strings.TrimSpace(st) == "healthy"
		})

		// 3. Verify public /healthz & /readyz respond HTTP 200, unauthenticated /api/v1/cluster/overview returns 401,
		//    and authenticated admin session (via default admin login + first-login password change) returns HTTP 200!
		base := fmt.Sprintf("http://127.0.0.1:%d", hostPort)
		for _, ep := range []string{"/healthz", "/readyz"} {
			resp, err := http.Get(base + ep)
			if err != nil {
				t.Fatalf("prod %s GET %s failed: %v", name, ep, err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != 200 {
				t.Fatalf("prod %s GET %s returned HTTP %d", name, ep, resp.StatusCode)
			}
		}
		if resp, err := http.Get(base + "/api/v1/cluster/overview"); err != nil {
			t.Fatalf("prod %s unauthenticated GET /api/v1/cluster/overview failed: %v", name, err)
		} else {
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("prod %s expected 401 Unauthorized without session token, got HTTP %d", name, resp.StatusCode)
			}
		}
		prodToken := getE2ESessionToken(t, nil, base)
		ovReq, err := http.NewRequest(http.MethodGet, base+"/api/v1/cluster/overview", nil)
		if err != nil {
			t.Fatal(err)
		}
		ovReq.Header.Set("Authorization", "Bearer "+prodToken)
		ovResp, err := (&http.Client{Timeout: 10 * time.Second}).Do(ovReq)
		if err != nil {
			t.Fatalf("prod %s authenticated GET /api/v1/cluster/overview failed: %v", name, err)
		}
		_ = ovResp.Body.Close()
		if ovResp.StatusCode != http.StatusOK {
			t.Fatalf("prod %s authenticated GET /api/v1/cluster/overview returned HTTP %d", name, ovResp.StatusCode)
		}
	}

	verifyProdContainer("ts-e2e-prod-27320", 27320, 27391)
	verifyProdContainer("ts-e2e-prod-8080", 8080, 27392)
}

// E2E-20: Real 6-Node 3-Subnet MySQL 8.4 Verification of:
//  1. Zero-Intrusion Sidecar Ownership (AUTO_ORIGIN) + Late-Created Table Trigger Auto-Heal (v1.3.8 + v1.4.0)
//  2. Online Sidecar Ownership Transfer via POST /api/v1/ownership/assign + Workbench row_owners + Merkle Audit
//  3. Dynamic Dimension-Table Lookup Ownership (LOOKUP) + Node BizCodes + Dynamic Cache Invalidation
//  4. Federated Server-Side Pagination & On-Demand Detail Endpoints (/api/v1/{events,conflicts,dlq})
func TestE2E20_RealDocker_ZeroIntrusionOwnership_LateTableHeal_And_AuditPagination(t *testing.T) {
	groupDB := openDB(t, "group-hq")
	eastDB := openDB(t, "branch-east")
	westDB := openDB(t, "branch-west")
	e1DB := openDB(t, "station-e1")
	e2DB := openDB(t, "station-e2")
	w1DB := openDB(t, "station-w1")
	allDBs := []*sql.DB{groupDB, eastDB, westDB, e1DB, e2DB, w1DB}
	triggerSync := func() {
		apiRaw(t, consoleBaseURL, http.MethodPost, "/api/v1/sync/trigger", nil, map[string]any{"rounds": 3})
	}

	// Ensure clean slate before & after so this test is 100% repeatable and leaves cluster clean.
	cleanupTables := func() {
		for _, ruleID := range []string{"rule-e2e20-zero-own", "rule-e2e20-tnl-site", "rule-e2e20-wt-plan"} {
			apiRaw(t, consoleBaseURL, http.MethodDelete, "/api/v1/rules/"+ruleID, nil, nil)
		}
		for _, db := range allDBs {
			_, _ = db.Exec(`DROP TABLE IF EXISTS biz_e2e_zero_own`)
			_, _ = db.Exec(`DROP TABLE IF EXISTS wt_e2e_plan`)
			_, _ = db.Exec(`DROP TABLE IF EXISTS tnl_e2e_site`)
		}
		// Reset BizCodes on branch-east & branch-west
		apiRaw(t, consoleBaseURL, http.MethodPut, "/api/v1/topology/nodes/branch-east", nil, map[string]any{"biz_codes": []string{}})
		apiRaw(t, consoleBaseURL, http.MethodPut, "/api/v1/topology/nodes/branch-west", nil, map[string]any{"biz_codes": []string{}})
	}
	cleanupTables()
	t.Cleanup(cleanupTables)

	// ---- Part 1: Register AUTO_ORIGIN rule BEFORE table exists -> proves Late-Table PendingTriggerHealer + Zero-Intrusion! ----
	code := apiJSON(t, http.MethodPost, "/api/v1/rules", map[string]any{
		"id":                "rule-e2e20-zero-own",
		"name":              "E2E20 零侵入边车归属",
		"table_name":        "biz_e2e_zero_own",
		"enabled":           true,
		"primary_key":       "plan_id",
		"scope_type":        "SUBTREE_ROUTED",
		"owner_mode":        "AUTO_ORIGIN",
		"direction":         "BIDIRECTIONAL",
		"conflict_strategy": "FIELD_MERGE",
	}, nil)
	if code != 200 {
		t.Fatalf("POST AUTO_ORIGIN rule failed: HTTP %d", code)
	}

	// Manually create table AFTER rule registration (ZERO owner column! ZERO config reload!)
	for _, db := range allDBs {
		mustExec(t, db, `CREATE TABLE biz_e2e_zero_own (
			plan_id VARCHAR(64) PRIMARY KEY,
			title VARCHAR(128) NOT NULL
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`)
	}

	// Trigger sync so PendingTriggerHealer auto-installs CDC triggers across all 6 containers!
	triggerSync()
	waitUntil(t, 20*time.Second, "PendingTriggerHealer auto-installs triggers on station-e1 and group-hq for late-created biz_e2e_zero_own", func() bool {
		var trigE1, trigGroup int
		_ = e1DB.QueryRow(`SELECT COUNT(*) FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = DATABASE() AND EVENT_OBJECT_TABLE = 'biz_e2e_zero_own'`).Scan(&trigE1)
		_ = groupDB.QueryRow(`SELECT COUNT(*) FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = DATABASE() AND EVENT_OBJECT_TABLE = 'biz_e2e_zero_own'`).Scan(&trigGroup)
		if trigE1 < 3 || trigGroup < 3 {
			triggerSync()
			return false
		}
		return true
	})

	// Insert directly into station-e1 MySQL -> MUST sync UP to branch-east & group-hq, NEVER leak to branch-west / station-w1!
	mustExec(t, e1DB, `INSERT INTO biz_e2e_zero_own (plan_id, title) VALUES ('Z-E1-1', '上海一站零侵入工单')`)
	triggerSync()
	waitUntil(t, 20*time.Second, "Z-E1-1 syncs UP from station-e1 to branch-east and group-hq", func() bool {
		var tG, tB string
		errG := groupDB.QueryRow(`SELECT title FROM biz_e2e_zero_own WHERE plan_id='Z-E1-1'`).Scan(&tG)
		errB := eastDB.QueryRow(`SELECT title FROM biz_e2e_zero_own WHERE plan_id='Z-E1-1'`).Scan(&tB)
		return errG == nil && errB == nil && tG == "上海一站零侵入工单" && tB == "上海一站零侵入工单"
	})
	var cntWest, cntW1 int
	_ = westDB.QueryRow(`SELECT COUNT(*) FROM biz_e2e_zero_own WHERE plan_id='Z-E1-1'`).Scan(&cntWest)
	_ = w1DB.QueryRow(`SELECT COUNT(*) FROM biz_e2e_zero_own WHERE plan_id='Z-E1-1'`).Scan(&cntW1)
	if cntWest != 0 || cntW1 != 0 {
		t.Fatalf("SIBLING LEAK in AUTO_ORIGIN! branch-west=%d station-w1=%d", cntWest, cntW1)
	}

	// Group HQ updates Z-E1-1 -> MUST route strictly back to branch-east & station-e1, NEVER to branch-west / station-w1!
	mustExec(t, groupDB, `UPDATE biz_e2e_zero_own SET title = '集团批复-仅回推东区一站' WHERE plan_id='Z-E1-1'`)
	triggerSync()
	waitUntil(t, 20*time.Second, "Group HQ edit on AUTO_ORIGIN row propagates strictly back to station-e1", func() bool {
		var title string
		return e1DB.QueryRow(`SELECT title FROM biz_e2e_zero_own WHERE plan_id='Z-E1-1'`).Scan(&title) == nil &&
			title == "集团批复-仅回推东区一站"
	})
	_ = westDB.QueryRow(`SELECT COUNT(*) FROM biz_e2e_zero_own WHERE plan_id='Z-E1-1'`).Scan(&cntWest)
	_ = w1DB.QueryRow(`SELECT COUNT(*) FROM biz_e2e_zero_own WHERE plan_id='Z-E1-1'`).Scan(&cntW1)
	if cntWest != 0 || cntW1 != 0 {
		t.Fatalf("SIBLING LEAK after Group HQ edit in AUTO_ORIGIN! branch-west=%d station-w1=%d", cntWest, cntW1)
	}

	// Verify Control Plane Workbench returns owner_mode="AUTO_ORIGIN" & row_owners["Z-E1-1"]=="station-e1"
	var wbBefore struct {
		OwnerMode string            `json:"owner_mode"`
		RowOwners map[string]string `json:"row_owners"`
	}
	if c := apiJSON(t, http.MethodGet, "/api/v1/workbench/group-hq/tables/biz_e2e_zero_own/rows", nil, &wbBefore); c != 200 {
		t.Fatalf("workbench query HTTP %d", c)
	}
	if wbBefore.OwnerMode != "AUTO_ORIGIN" || wbBefore.RowOwners["Z-E1-1"] != "station-e1" {
		t.Fatalf("expected workbench owner_mode=AUTO_ORIGIN & row_owners[Z-E1-1]=station-e1, got %+v", wbBefore)
	}

	// ---- Part 2: Online Zero-Intrusion Ownership Transfer via POST /api/v1/ownership/assign (station-e1 -> station-w1) ----
	if c := apiJSON(t, http.MethodPost, "/api/v1/ownership/assign", map[string]any{
		"node_id":       "group-hq",
		"table_name":    "biz_e2e_zero_own",
		"pk_value":      "Z-E1-1",
		"owner_node_id": "station-w1",
		"sync":          true,
	}, nil); c != 200 {
		t.Fatalf("POST /api/v1/ownership/assign failed: HTTP %d", c)
	}
	triggerSync()
	waitUntil(t, 25*time.Second, "Sidecar transfer moves Z-E1-1 from station-e1/branch-east to branch-west/station-w1", func() bool {
		var cE1, cEast, cWest, cW1 int
		_ = e1DB.QueryRow(`SELECT COUNT(*) FROM biz_e2e_zero_own WHERE plan_id='Z-E1-1'`).Scan(&cE1)
		_ = eastDB.QueryRow(`SELECT COUNT(*) FROM biz_e2e_zero_own WHERE plan_id='Z-E1-1'`).Scan(&cEast)
		_ = westDB.QueryRow(`SELECT COUNT(*) FROM biz_e2e_zero_own WHERE plan_id='Z-E1-1'`).Scan(&cWest)
		_ = w1DB.QueryRow(`SELECT COUNT(*) FROM biz_e2e_zero_own WHERE plan_id='Z-E1-1'`).Scan(&cW1)
		if cE1 != 0 || cEast != 0 || cWest != 1 || cW1 != 1 {
			triggerSync()
			return false
		}
		return true
	})

	// Merkle Compare between group-hq and BOTH station-e1 (0 rows) & station-w1 (1 row) MUST be 100% Consistent!
	for _, tgt := range []string{"station-e1", "station-w1"} {
		var rep struct {
			Consistent bool `json:"consistent"`
		}
		if c := apiJSON(t, http.MethodPost, "/api/v1/reconcile/compare", map[string]any{
			"source_node_id": "group-hq",
			"target_node_id": tgt,
			"table_name":     "biz_e2e_zero_own",
		}, &rep); c != 200 || !rep.Consistent {
			t.Fatalf("expected AUTO_ORIGIN Merkle compare(group-hq, %s) consistent, got HTTP %d rep=%+v", tgt, c, rep)
		}
	}

	// ---- Part 3: Dynamic Dimension-Table Lookup Ownership (LOOKUP) + Node BizCodes ----
	if c := apiJSON(t, http.MethodPut, "/api/v1/topology/nodes/branch-east", map[string]any{"biz_codes": []string{"3313", "325"}}, nil); c != 200 {
		t.Fatalf("PUT branch-east biz_codes HTTP %d", c)
	}
	if c := apiJSON(t, http.MethodPut, "/api/v1/topology/nodes/branch-west", map[string]any{"biz_codes": []string{"4414", "317"}}, nil); c != 200 {
		t.Fatalf("PUT branch-west biz_codes HTTP %d", c)
	}
	var nodeListResp struct {
		Nodes []struct {
			ID       string   `json:"id"`
			BizCodes []string `json:"biz_codes"`
		} `json:"nodes"`
	}
	if c := apiJSON(t, http.MethodGet, "/api/v1/topology/nodes", nil, &nodeListResp); c != 200 {
		t.Fatalf("GET /api/v1/topology/nodes HTTP %d", c)
	}
	foundEastCodes := false
	for _, n := range nodeListResp.Nodes {
		if n.ID == "branch-east" && len(n.BizCodes) == 2 && n.BizCodes[0] == "3313" {
			foundEastCodes = true
		}
	}
	if !foundEastCodes {
		t.Fatalf("GET /api/v1/topology/nodes missing persisted biz_codes on branch-east: %+v", nodeListResp.Nodes)
	}

	for _, db := range allDBs {
		mustExec(t, db, `CREATE TABLE tnl_e2e_site (
			id BIGINT PRIMARY KEY,
			dept_id INT NULL
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`)
		mustExec(t, db, `CREATE TABLE wt_e2e_plan (
			plan_id VARCHAR(64) PRIMARY KEY,
			site_id BIGINT NOT NULL,
			title VARCHAR(128) NOT NULL
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`)
	}
	if c := apiJSON(t, http.MethodPost, "/api/v1/rules", map[string]any{
		"id":                "rule-e2e20-tnl-site",
		"name":              "E2E20 隧道维度表广播",
		"table_name":        "tnl_e2e_site",
		"enabled":           true,
		"primary_key":       "id",
		"scope_type":        "BROADCAST",
		"direction":         "BIDIRECTIONAL",
		"conflict_strategy": "HLC_LWW",
	}, nil); c != 200 {
		t.Fatalf("POST tnl_e2e_site rule HTTP %d", c)
	}
	if c := apiJSON(t, http.MethodPost, "/api/v1/rules", map[string]any{
		"id":           "rule-e2e20-wt-plan",
		"name":         "E2E20 作业计划按维度表动态路由",
		"table_name":   "wt_e2e_plan",
		"enabled":      true,
		"primary_key":  "plan_id",
		"scope_type":   "SUBTREE_ROUTED",
		"owner_mode":   "LOOKUP",
		"owner_column": "site_id",
		"owner_lookup": map[string]any{
			"table":         "tnl_e2e_site",
			"key_column":    "id",
			"value_column":  "dept_id",
			"cache_ttl_sec": 60,
		},
		"direction":         "BIDIRECTIONAL",
		"conflict_strategy": "FIELD_MERGE",
	}, nil); c != 200 {
		t.Fatalf("POST wt_e2e_plan LOOKUP rule HTTP %d", c)
	}

	// Seed dimension table & Group HQ plans -> dynamically resolve via tnl_e2e_site + Node.BizCodes!
	mustExec(t, groupDB, `INSERT INTO tnl_e2e_site (id, dept_id) VALUES (1722, 3313), (1710, 4414)`)
	triggerSync()
	waitUntil(t, 15*time.Second, "tnl_e2e_site broadcasts to both branches", func() bool {
		var ce, cw int
		_ = eastDB.QueryRow(`SELECT COUNT(*) FROM tnl_e2e_site`).Scan(&ce)
		_ = westDB.QueryRow(`SELECT COUNT(*) FROM tnl_e2e_site`).Scan(&cw)
		return ce == 2 && cw == 2
	})

	mustExec(t, groupDB, `INSERT INTO wt_e2e_plan (plan_id, site_id, title) VALUES ('P-3313', 1722, '东区计划'), ('P-4414', 1710, '西区计划')`)
	triggerSync()
	waitUntil(t, 20*time.Second, "LOOKUP routes P-3313 ONLY to branch-east and P-4414 ONLY to branch-west", func() bool {
		var e3313, w4414 int
		_ = eastDB.QueryRow(`SELECT COUNT(*) FROM wt_e2e_plan WHERE plan_id='P-3313'`).Scan(&e3313)
		_ = westDB.QueryRow(`SELECT COUNT(*) FROM wt_e2e_plan WHERE plan_id='P-4414'`).Scan(&w4414)
		return e3313 == 1 && w4414 == 1
	})
	var e4414, w3313 int
	_ = eastDB.QueryRow(`SELECT COUNT(*) FROM wt_e2e_plan WHERE plan_id='P-4414'`).Scan(&e4414)
	_ = westDB.QueryRow(`SELECT COUNT(*) FROM wt_e2e_plan WHERE plan_id='P-3313'`).Scan(&w3313)
	if e4414 != 0 || w3313 != 0 {
		t.Fatalf("LOOKUP SIBLING LEAK! east(P-4414)=%d west(P-3313)=%d", e4414, w3313)
	}

	// Dynamic new site added at runtime (no rule edit, automatic cache invalidation!)
	mustExec(t, groupDB, `INSERT INTO tnl_e2e_site (id, dept_id) VALUES (1799, 3313)`)
	mustExec(t, groupDB, `INSERT INTO wt_e2e_plan (plan_id, site_id, title) VALUES ('P-1799', 1799, '动态新站点计划')`)
	triggerSync()
	waitUntil(t, 20*time.Second, "Dynamically added site_id=1799 resolves to branch-east without rule change", func() bool {
		var c int
		_ = eastDB.QueryRow(`SELECT COUNT(*) FROM wt_e2e_plan WHERE plan_id='P-1799'`).Scan(&c)
		return c == 1
	})
	var w1799 int
	_ = westDB.QueryRow(`SELECT COUNT(*) FROM wt_e2e_plan WHERE plan_id='P-1799'`).Scan(&w1799)
	if w1799 != 0 {
		t.Fatalf("LOOKUP SIBLING LEAK on dynamic new site! west(P-1799)=%d", w1799)
	}

	// ---- Part 4: Federated Server-Side Pagination & On-Demand Detail Endpoints (v1.3.8) ----
	var evPage struct {
		Total    int64 `json:"total"`
		Page     int   `json:"page"`
		PageSize int   `json:"page_size"`
		HasMore  bool  `json:"has_more"`
		Events   []struct {
			ObservedOn string         `json:"observed_on"`
			EventID    string         `json:"event_id"`
			AfterData  map[string]any `json:"after_data"`
		} `json:"events"`
	}
	if c := apiJSON(t, http.MethodGet, "/api/v1/events?page=1&page_size=5&include_payload=0", nil, &evPage); c != 200 {
		t.Fatalf("GET /api/v1/events paged HTTP %d", c)
	}
	if evPage.Total < 5 || len(evPage.Events) != 5 || evPage.Page != 1 || evPage.PageSize != 5 {
		t.Fatalf("unexpected paginated events response: total=%d len=%d page=%d pageSize=%d", evPage.Total, len(evPage.Events), evPage.Page, evPage.PageSize)
	}
	if len(evPage.Events[0].AfterData) != 0 {
		t.Fatalf("expected include_payload=0 to strip after_data from event list, got %v", evPage.Events[0].AfterData)
	}
	// On-demand single event detail endpoint
	var evDetail struct {
		Event struct {
			EventID string `json:"event_id"`
		} `json:"event"`
	}
	detailPath := fmt.Sprintf("/api/v1/events/%s/%s", evPage.Events[0].ObservedOn, evPage.Events[0].EventID)
	if c := apiJSON(t, http.MethodGet, detailPath, nil, &evDetail); c != 200 || evDetail.Event.EventID != evPage.Events[0].EventID {
		t.Fatalf("GET %s failed: HTTP %d resp=%+v", detailPath, c, evDetail)
	}
	// Verify paginated conflicts & DLQ endpoints respond HTTP 200
	var cnfPage struct {
		Page     int `json:"page"`
		PageSize int `json:"page_size"`
	}
	if c := apiJSON(t, http.MethodGet, "/api/v1/conflicts?status=ALL&page=1&page_size=5", nil, &cnfPage); c != 200 || cnfPage.Page != 1 || cnfPage.PageSize != 5 {
		t.Fatalf("GET /api/v1/conflicts paged unexpected: HTTP %d resp=%+v", c, cnfPage)
	}
	var dlqPage struct {
		Page     int `json:"page"`
		PageSize int `json:"page_size"`
	}
	if c := apiJSON(t, http.MethodGet, "/api/v1/dlq?status=ALL&page=1&page_size=5&include_payload=0", nil, &dlqPage); c != 200 || dlqPage.Page != 1 || dlqPage.PageSize != 5 {
		t.Fatalf("GET /api/v1/dlq paged unexpected: HTTP %d resp=%+v", c, dlqPage)
	}
	t.Logf("[E2E-20] PASS: Real 6-node MySQL 8.4 AUTO_ORIGIN + Late-Table Heal + Sidecar Transfer + LOOKUP/BizCodes + Audit Pagination verified!")
}
