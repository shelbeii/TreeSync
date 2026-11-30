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
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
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

func openDB(t *testing.T, nodeID string) *sql.DB {
	t.Helper()
	dsn, ok := mysqlDSNs[nodeID]
	if !ok {
		t.Fatalf("unknown node DSN: %s", nodeID)
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatalf("open mysql %s: %v", nodeID, err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Ping(); err != nil {
		t.Fatalf("ping mysql %s: %v", nodeID, err)
	}
	return db
}

func apiJSON(t *testing.T, method, path string, body any, out any) int {
	t.Helper()
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, consoleBaseURL+path, r)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	cli := &http.Client{Timeout: 20 * time.Second}
	resp, err := cli.Do(req)
	if err != nil {
		t.Fatalf("HTTP %s %s failed: %v", method, path, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if out != nil && len(raw) > 0 {
		_ = json.Unmarshal(raw, out)
	}
	if resp.StatusCode >= 400 {
		t.Logf("HTTP %s %s returned %d: %s", method, path, resp.StatusCode, string(raw))
	}
	return resp.StatusCode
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
	err := db.QueryRow(query, args...).Scan(&v)
	if err != nil {
		return "", false
	}
	return v.String, true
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

// E2E-01: Verify REAL Linux Kernel TCP/IP Asymmetric Network Isolation inside containers!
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

	// 1. Station-E1 -> Group (172.29.0.10:18080) MUST FAIL at Linux TCP level!
	if out, err := runDocker(t, "exec", "ts-e2e-station-e1", "wget", "-q", "-T", "2", "-O", "-", "http://172.29.0.10:18080/api/v1/sync/health"); err == nil {
		t.Fatalf("REAL FIREWALL FAILURE: station-e1 reached group directly! out=%s", out)
	}

	// 2. Branch-East -> Group (172.29.0.10:18080) DIRECT MUST FAIL at Linux TCP level!
	if out, err := runDocker(t, "exec", "ts-e2e-branch-east", "wget", "-q", "-T", "2", "-O", "-", "http://172.29.0.10:18080/api/v1/sync/health"); err == nil {
		t.Fatalf("REAL FIREWALL FAILURE: branch-east reached group directly without bastion! out=%s", out)
	}

	// 3. Branch-West -> Group (172.29.0.10:18080) DIRECT MUST FAIL at Linux TCP level!
	if out, err := runDocker(t, "exec", "ts-e2e-branch-west", "wget", "-q", "-T", "2", "-O", "-", "http://172.29.0.10:18080/api/v1/sync/health"); err == nil {
		t.Fatalf("REAL FIREWALL FAILURE: branch-west reached group directly! out=%s", out)
	}

	// 4. Station-E1 -> Station-W1 cross-branch MUST FAIL at Linux TCP level!
	if out, err := runDocker(t, "exec", "ts-e2e-station-e1", "wget", "-q", "-T", "2", "-O", "-", "http://172.29.2.30:18080/api/v1/sync/health"); err == nil {
		t.Fatalf("REAL FIREWALL FAILURE: station-e1 reached cross-branch station-w1! out=%s", out)
	}

	// 5. Group -> Station-E1 (172.29.1.30:18080) TCP port MUST be reachable (returns 401 Unauthorized because HMAC enforced!)
	if out, err := runDocker(t, "exec", "ts-e2e-group", "sh", "-c", "nc -z -w 2 172.29.1.30 18080 && nc -z -w 2 172.29.2.20 18080"); err != nil {
		t.Fatalf("expected group-hq to have direct TCP reachability to station-e1 & branch-west: %v (%s)", err, out)
	}

	// 6. Branch-East -> SSH Bastion (172.29.1.11:2222) TCP port MUST be reachable!
	if out, err := runDocker(t, "exec", "ts-e2e-branch-east", "nc", "-z", "-w", "2", "172.29.1.11", "2222"); err != nil {
		t.Fatalf("expected branch-east to reach ssh-bastion:2222: %v (%s)", err, out)
	}
}

// E2E-02: Control Plane Remote Federation & Prometheus Metrics
func TestE2E02_ControlPlaneFederationAndMetrics(t *testing.T) {
	waitUntil(t, 25*time.Second, "6/6 real MySQL 8.4 containers online in Group Overview", func() bool {
		var ov struct {
			OnlineNodes int `json:"online_nodes"`
			TotalNodes  int `json:"total_nodes"`
		}
		code := apiJSON(t, http.MethodGet, "/api/v1/cluster/overview", nil, &ov)
		return code == 200 && ov.TotalNodes == 6 && ov.OnlineNodes == 6
	})

	resp, err := http.Get(consoleBaseURL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(body), "treesync_nodes_online 6") {
		t.Fatalf("expected treesync_nodes_online 6 in /metrics, got:\n%s", string(body))
	}
}

// E2E-03: Real MySQL 8.4 Bidirectional Sync via Real SSH Bastion (East) & Real Reverse WS Tunnel (West) + Isolation
func TestE2E03_RealMySQL_BidirectionalSyncViaSSHBastionAndReverseWS(t *testing.T) {
	dbGroup := openDB(t, "group-hq")
	dbBE := openDB(t, "branch-east")
	dbBW := openDB(t, "branch-west")
	dbSE1 := openDB(t, "station-e1")
	dbSE2 := openDB(t, "station-e2")
	dbSW1 := openDB(t, "station-w1")

	// 1. Insert on Station-E1 MySQL -> Branch-East -> REAL SSH BASTION -> Group MySQL!
	_, err := dbSE1.Exec(`INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-E2E-EAST-1', 'station-e1', '上海一号站真MySQL工单', 'OPEN', 4800, 'east-init', 'SE1-SECRET-TAG', 'station-e1')`)
	if err != nil {
		t.Fatal(err)
	}

	// 2. Insert on Station-W1 MySQL -> Branch-West -> REAL REVERSE WS TUNNEL (Group-dialed, NO bastion!) -> Group MySQL!
	_, err = dbSW1.Exec(`INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-E2E-WEST-1', 'station-w1', '成都一号站反向WS工单', 'OPEN', 9200, 'west-init', 'SW1-SECRET-TAG', 'station-w1')`)
	if err != nil {
		t.Fatal(err)
	}

	waitUntil(t, 15*time.Second, "East & West orders arrive in Group MySQL", func() bool {
		_, okE := queryCol(dbGroup, "SELECT title FROM biz_work_orders WHERE order_id = ?", "WO-E2E-EAST-1")
		_, okW := queryCol(dbGroup, "SELECT title FROM biz_work_orders WHERE order_id = ?", "WO-E2E-WEST-1")
		_, okBE := queryCol(dbBE, "SELECT title FROM biz_work_orders WHERE order_id = ?", "WO-E2E-EAST-1")
		_, okBW := queryCol(dbBW, "SELECT title FROM biz_work_orders WHERE order_id = ?", "WO-E2E-WEST-1")
		return okE && okW && okBE && okBW
	})

	// Strict Sibling Isolation on REAL MySQL servers!
	if _, leaked := queryCol(dbBW, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-E2E-EAST-1"); leaked {
		t.Fatal("ISOLATION BREACH: East order leaked to Branch-West MySQL!")
	}
	if _, leaked := queryCol(dbSE2, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-E2E-EAST-1"); leaked {
		t.Fatal("ISOLATION BREACH: Station-E1 order leaked to sibling Station-E2 MySQL!")
	}
	if _, leaked := queryCol(dbBE, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-E2E-WEST-1"); leaked {
		t.Fatal("ISOLATION BREACH: West order leaked to Branch-East MySQL!")
	}

	// 3. Group MySQL updates BOTH orders -> must sync DOWN to their respective Branches & Stations!
	_, err = dbGroup.Exec(`UPDATE biz_work_orders SET status = 'HQ_DISPATCHED' WHERE order_id IN ('WO-E2E-EAST-1', 'WO-E2E-WEST-1')`)
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 15*time.Second, "Group downward update arrives on Station-E1 & Station-W1 MySQL", func() bool {
		s1, _ := queryCol(dbSE1, "SELECT status FROM biz_work_orders WHERE order_id = ?", "WO-E2E-EAST-1")
		s2, _ := queryCol(dbSW1, "SELECT status FROM biz_work_orders WHERE order_id = ?", "WO-E2E-WEST-1")
		return s1 == "HQ_DISPATCHED" && s2 == "HQ_DISPATCHED"
	})

	// 4. Branch-East MySQL updates WO-E2E-EAST-1 -> must sync BOTH UP to Group AND DOWN to Station-E1!
	_, err = dbBE.Exec(`UPDATE biz_work_orders SET notes = 'branch-east-confirmed' WHERE order_id = 'WO-E2E-EAST-1'`)
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 15*time.Second, "Branch-East update propagates UP to Group and DOWN to Station-E1", func() bool {
		gN, _ := queryCol(dbGroup, "SELECT notes FROM biz_work_orders WHERE order_id = ?", "WO-E2E-EAST-1")
		sN, _ := queryCol(dbSE1, "SELECT notes FROM biz_work_orders WHERE order_id = ?", "WO-E2E-EAST-1")
		return gN == "branch-east-confirmed" && sN == "branch-east-confirmed"
	})

	// 5. Station-E2 INSERT then DELETE -> propagates cleanly up to Group!
	_, err = dbSE2.Exec(`INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-E2E-DEL', 'station-e2', 'Temp Order', 'OPEN', 100, '', '', 'station-e2')`)
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 12*time.Second, "WO-E2E-DEL arrives in Group MySQL", func() bool {
		_, ok := queryCol(dbGroup, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-E2E-DEL")
		return ok
	})
	_, err = dbSE2.Exec(`DELETE FROM biz_work_orders WHERE order_id = 'WO-E2E-DEL'`)
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 12*time.Second, "WO-E2E-DEL deleted from Group & Branch-East MySQL", func() bool {
		_, okG := queryCol(dbGroup, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-E2E-DEL")
		_, okB := queryCol(dbBE, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-E2E-DEL")
		return !okG && !okB
	})
}

// E2E-04: Loop Prevention Proof on Real MySQL 8.4 (Zero Outbox Growth Across Idle Cycles!)
func TestE2E04_RealMySQL_LoopPreventionAndZeroEcho(t *testing.T) {
	dbs := map[string]*sql.DB{
		"group-hq":    openDB(t, "group-hq"),
		"branch-east": openDB(t, "branch-east"),
		"branch-west": openDB(t, "branch-west"),
		"station-e1":  openDB(t, "station-e1"),
		"station-e2":  openDB(t, "station-e2"),
		"station-w1":  openDB(t, "station-w1"),
	}
	// Let any in-flight relays finish settling
	time.Sleep(2 * time.Second)
	before := map[string]int64{}
	for id, db := range dbs {
		var seq sql.NullInt64
		_ = db.QueryRow("SELECT MAX(seq_id) FROM _sync_outbox").Scan(&seq)
		before[id] = seq.Int64
	}

	// Wait 3 full seconds (6 background sync cycles at 500ms!) with ZERO user writes
	time.Sleep(3 * time.Second)

	for id, db := range dbs {
		var seq sql.NullInt64
		_ = db.QueryRow("SELECT MAX(seq_id) FROM _sync_outbox").Scan(&seq)
		if seq.Int64 != before[id] {
			t.Fatalf("REAL MYSQL INFINITE LOOP on %s: _sync_outbox grew from %d to %d!", id, before[id], seq.Int64)
		}
	}
}

// E2E-05: Selective Sync (Disabled Table + Excluded Column + Row Filter + Filter-Exit Revocation)
func TestE2E05_RealMySQL_SelectiveSyncAndFilterExit(t *testing.T) {
	dbGroup := openDB(t, "group-hq")
	dbBE := openDB(t, "branch-east")
	dbSE1 := openDB(t, "station-e1")

	// 1. Excluded column `local_cache_tag` MUST NOT have leaked from E2E-03!
	tag, ok := queryCol(dbGroup, "SELECT local_cache_tag FROM biz_work_orders WHERE order_id = ?", "WO-E2E-EAST-1")
	if !ok || tag == "SE1-SECRET-TAG" {
		t.Fatalf("excluded column local_cache_tag leaked to Group MySQL: %q", tag)
	}

	// 2. Disabled table `local_audit_logs` + filtered row `LOCAL_DRAFT` + valid sentinel row
	_, _ = dbSE1.Exec(`INSERT INTO local_audit_logs(log_id, node_id, message) VALUES ('LOG-LOCAL-1', 'station-e1', 'never sync')`)
	_, _ = dbSE1.Exec(`INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-DRAFT-1', 'station-e1', 'Local Draft', 'LOCAL_DRAFT', 0, '', '', 'station-e1')`)
	_, _ = dbSE1.Exec(`INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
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
	_, err := dbSE1.Exec(`UPDATE biz_work_orders SET status = 'LOCAL_DRAFT' WHERE order_id = 'WO-FILTER-EXIT-1'`)
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 12*time.Second, "Filter-exit REVOKE_DELETE clears Group & Branch-East MySQL", func() bool {
		_, okG := queryCol(dbGroup, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-FILTER-EXIT-1")
		_, okB := queryCol(dbBE, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-FILTER-EXIT-1")
		return !okG && !okB
	})
}

// E2E-06: Cross-Branch Ownership Migration on Real MySQL 8.4 (station-e1 -> station-w1)
func TestE2E06_RealMySQL_CrossBranchOwnershipMigration(t *testing.T) {
	dbGroup := openDB(t, "group-hq")
	dbBE := openDB(t, "branch-east")
	dbBW := openDB(t, "branch-west")
	dbSE1 := openDB(t, "station-e1")
	dbSW1 := openDB(t, "station-w1")

	_, err := dbSE1.Exec(`INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-MIGRATE-1', 'station-e1', '跨区调拨设备工单', 'OPEN', 3000, 'origin-east', '', 'station-e1')`)
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 12*time.Second, "WO-MIGRATE-1 arrives at Group MySQL", func() bool {
		_, ok := queryCol(dbGroup, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-MIGRATE-1")
		return ok
	})

	// Group transfers ownership from station-e1 (East) -> station-w1 (West)!
	_, err = dbGroup.Exec(`UPDATE biz_work_orders SET station_id = 'station-w1', notes = 'transferred-to-west' WHERE order_id = 'WO-MIGRATE-1'`)
	if err != nil {
		t.Fatal(err)
	}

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

	_, err := dbGroup.Exec(`INSERT INTO sys_dict(dict_key, dict_group, dict_value, remark) VALUES ('E2E_GLOBAL_KEY', 'SYS', '全网统一值', 'group-broadcast')`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = dbBE.Exec(`INSERT INTO biz_pricing_policy(policy_id, org_id, product_name, unit_price, effective_date) VALUES ('POL-E2E-EAST', 'branch-east', '华东专属电价', 0.88, '2026-12-01')`)
	if err != nil {
		t.Fatal(err)
	}

	waitUntil(t, 15*time.Second, "sys_dict broadcasts to all 6 MySQLs and POL-E2E-EAST cascades to East subtree + Group", func() bool {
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

// E2E-08: REAL `docker stop` Branch Crash -> Automatic Group Direct Failover Bypass -> `docker start` Auto-Recovery!
func TestE2E08_RealDockerCrash_AutoFailoverBypassAndRecovery(t *testing.T) {
	dbGroup := openDB(t, "group-hq")
	dbBE := openDB(t, "branch-east")
	dbSE1 := openDB(t, "station-e1")

	// Literally STOP the real Branch-East container!
	if out, err := runDocker(t, "stop", "ts-e2e-branch-east"); err != nil {
		t.Fatalf("docker stop ts-e2e-branch-east failed: %v (%s)", err, out)
	}
	// Ensure we always restart it even if test fails midway
	t.Cleanup(func() { _, _ = runDocker(t, "start", "ts-e2e-branch-east") })

	// Verify Group Overview automatically detects branch-east offline & activates failover_active=true!
	waitUntil(t, 15*time.Second, "Group auto-detects stopped branch-east and activates failover bypass", func() bool {
		var ov struct {
			OnlineNodes    int  `json:"online_nodes"`
			FailoverActive bool `json:"failover_active"`
		}
		code := apiJSON(t, http.MethodGet, "/api/v1/cluster/overview", nil, &ov)
		return code == 200 && ov.OnlineNodes == 5 && ov.FailoverActive
	})

	// While branch-east container is COMPLETELY STOPPED, write on Station-E1 AND Group!
	_, err := dbSE1.Exec(`INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-DOCKER-BYPASS-UP', 'station-e1', '分公司宕机期间站级直报集团', 'URGENT', 7500, 'bypass-up', '', 'station-e1')`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = dbGroup.Exec(`INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-DOCKER-BYPASS-DOWN', 'station-e1', '分公司宕机期间集团直达站级', 'URGENT', 8600, 'bypass-down', '', 'group-hq')`)
	if err != nil {
		t.Fatal(err)
	}

	waitUntil(t, 15*time.Second, "Bidirectional sync succeeds via Group->Station direct failover bypass", func() bool {
		_, upOK := queryCol(dbGroup, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-DOCKER-BYPASS-UP")
		_, downOK := queryCol(dbSE1, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-DOCKER-BYPASS-DOWN")
		return upOK && downOK
	})

	// Confirm dead branch-east MySQL does NOT have them yet
	if _, has := queryCol(dbBE, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-DOCKER-BYPASS-UP"); has {
		t.Fatal("stopped branch-east should not have synced while container was stopped")
	}

	// Now literally START branch-east container back up!
	if out, err := runDocker(t, "start", "ts-e2e-branch-east"); err != nil {
		t.Fatalf("docker start ts-e2e-branch-east failed: %v (%s)", err, out)
	}

	// Branch-East MUST automatically recover and idempotently catch up BOTH missed records!
	waitUntil(t, 20*time.Second, "Restarted branch-east catches up both missed bypass events automatically", func() bool {
		_, upOK := queryCol(dbBE, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-DOCKER-BYPASS-UP")
		_, downOK := queryCol(dbBE, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-DOCKER-BYPASS-DOWN")
		return upOK && downOK
	})
}

// E2E-09: Real Partition + All Conflict Strategies (FIELD_MERGE, HIGHER_LEVEL_WINS, LOWER_LEVEL_WINS, MANUAL_REVIEW)
func TestE2E09_RealMySQL_ConflictStrategiesAndRemoteArbitration(t *testing.T) {
	dbGroup := openDB(t, "group-hq")
	dbBE := openDB(t, "branch-east")
	dbSE1 := openDB(t, "station-e1")

	// Seed device telemetry & finance audit rows on station-e1 and wait for initial sync
	_, _ = dbSE1.Exec(`INSERT INTO biz_device_telemetry(device_id, station_id, metric_name, metric_value, health_status, updated_by)
		VALUES ('DEV-E2E-1', 'station-e1', '温度', 45.0, 'NORMAL', 'station-e1')`)
	_, _ = dbSE1.Exec(`INSERT INTO biz_finance_audit(audit_id, station_id, subject, amount, approval_state, remark)
		VALUES ('FIN-E2E-1', 'station-e1', '高敏备件核销', 10000, 'PENDING', 'init')`)
	waitUntil(t, 12*time.Second, "Seed rows for conflict test converge to Group MySQL", func() bool {
		_, okD := queryCol(dbGroup, "SELECT device_id FROM biz_device_telemetry WHERE device_id = ?", "DEV-E2E-1")
		_, okF := queryCol(dbGroup, "SELECT audit_id FROM biz_finance_audit WHERE audit_id = ?", "FIN-E2E-1")
		return okD && okF
	})

	// Stop station-e1 container to simulate genuine network partition!
	if out, err := runDocker(t, "stop", "ts-e2e-station-e1"); err != nil {
		t.Fatalf("stop station-e1: %v (%s)", err, out)
	}
	t.Cleanup(func() { _, _ = runDocker(t, "start", "ts-e2e-station-e1") })
	time.Sleep(1 * time.Second)

	// Concurrent edits while partitioned:
	// A. FIELD_MERGE: Group changes status='GROUP_MERGED', Station changes notes='STATION_MERGED'
	_, _ = dbGroup.Exec(`UPDATE biz_work_orders SET status = 'GROUP_MERGED' WHERE order_id = 'WO-E2E-EAST-1'`)
	_, _ = dbSE1.Exec(`UPDATE biz_work_orders SET notes = 'STATION_MERGED' WHERE order_id = 'WO-E2E-EAST-1'`)

	// B. HIGHER_LEVEL_WINS: Group sets price=1.25, Station sets price=0.55
	_, _ = dbGroup.Exec(`UPDATE biz_pricing_policy SET unit_price = 1.25 WHERE policy_id = 'POL-E2E-EAST'`)
	_, _ = dbSE1.Exec(`UPDATE biz_pricing_policy SET unit_price = 0.55 WHERE policy_id = 'POL-E2E-EAST'`)

	// C. LOWER_LEVEL_WINS: Group sets metric_value=50.0, Station sets metric_value=88.8
	_, _ = dbGroup.Exec(`UPDATE biz_device_telemetry SET metric_value = 50.0 WHERE device_id = 'DEV-E2E-1'`)
	_, _ = dbSE1.Exec(`UPDATE biz_device_telemetry SET metric_value = 88.8 WHERE device_id = 'DEV-E2E-1'`)

	// D. MANUAL_REVIEW: Group sets amount=11000, Station sets amount=14500
	_, _ = dbGroup.Exec(`UPDATE biz_finance_audit SET amount = 11000, remark = 'group-11000' WHERE audit_id = 'FIN-E2E-1'`)
	_, _ = dbSE1.Exec(`UPDATE biz_finance_audit SET amount = 14500, remark = 'station-14500' WHERE audit_id = 'FIN-E2E-1'`)

	// Wait 1.5s so Group captures & propagates its edits to Branch-East while Station-E1 is still down
	time.Sleep(1500 * time.Millisecond)

	// Reconnect Station-E1!
	if out, err := runDocker(t, "start", "ts-e2e-station-e1"); err != nil {
		t.Fatalf("start station-e1: %v (%s)", err, out)
	}

	// Verify A, B, C converge identically across all 3 real MySQL servers!
	waitUntil(t, 20*time.Second, "FIELD_MERGE, HIGHER_LEVEL_WINS, LOWER_LEVEL_WINS converge across all 3 MySQLs", func() bool {
		for _, db := range []*sql.DB{dbGroup, dbBE, dbSE1} {
			st, _ := queryCol(db, "SELECT status FROM biz_work_orders WHERE order_id = ?", "WO-E2E-EAST-1")
			nt, _ := queryCol(db, "SELECT notes FROM biz_work_orders WHERE order_id = ?", "WO-E2E-EAST-1")
			pr, _ := queryCol(db, "SELECT unit_price FROM biz_pricing_policy WHERE policy_id = ?", "POL-E2E-EAST")
			mv, _ := queryCol(db, "SELECT metric_value FROM biz_device_telemetry WHERE device_id = ?", "DEV-E2E-1")
			if st != "GROUP_MERGED" || nt != "STATION_MERGED" || pr != "1.25" || mv != "88.8" {
				return false
			}
		}
		return true
	})

	// Verify D: MANUAL_REVIEW created PENDING conflict(s) visible via Group federated API
	type conflictResp struct {
		Conflicts []struct {
			NodeID     string `json:"node_id"`
			ConflictID string `json:"conflict_id"`
			TableName  string `json:"table_name"`
			PKValue    string `json:"pk_value"`
			Status     string `json:"status"`
		} `json:"conflicts"`
	}
	var cList conflictResp
	waitUntil(t, 15*time.Second, "PENDING manual conflict appears via federated API", func() bool {
		apiJSON(t, http.MethodGet, "/api/v1/conflicts?status=PENDING", nil, &cList)
		return len(cList.Conflicts) > 0
	})

	// Resolve ONCE via Group Console REST API with CUSTOM_MERGE amount=12800!
	target := cList.Conflicts[0]
	code := apiJSON(t, http.MethodPost, fmt.Sprintf("/api/v1/conflicts/%s/%s/resolve", target.NodeID, target.ConflictID), map[string]any{
		"choice": "CUSTOM_MERGE",
		"custom_data": map[string]any{
			"audit_id": "FIN-E2E-1", "station_id": "station-e1", "subject": "高敏备件核销",
			"amount": 12800.0, "approval_state": "ARBITRATED", "remark": "Docker真集群人工仲裁定稿",
		},
	}, nil)
	if code != 200 {
		t.Fatalf("resolve conflict returned HTTP %d", code)
	}

	// Verify ALL 3 MySQL servers converge to 12800 AND all duplicate PENDING conflicts auto-close to 0!
	waitUntil(t, 18*time.Second, "Manual resolution converges to 12800 across all 3 MySQLs and closes all pending conflicts", func() bool {
		for _, db := range []*sql.DB{dbGroup, dbBE, dbSE1} {
			amt, _ := queryCol(db, "SELECT amount FROM biz_finance_audit WHERE audit_id = ?", "FIN-E2E-1")
			if amt != "12800" {
				return false
			}
		}
		var rem conflictResp
		apiJSON(t, http.MethodGet, "/api/v1/conflicts?status=PENDING", nil, &rem)
		return len(rem.Conflicts) == 0
	})
}

// E2E-10: Real MySQL 8.4 Schema Evolution (ALTER TABLE ADD COLUMN) + IGNORE_EXTRA_COLS + Strict SEND_TO_DLQ & Retry!
func TestE2E10_RealMySQL_SchemaEvolutionAndDLQRetry(t *testing.T) {
	dbGroup := openDB(t, "group-hq")
	dbBE := openDB(t, "branch-east")
	dbSE1 := openDB(t, "station-e1")

	// Add column `fw_ver` ONLY on Station-E1 MySQL!
	_, err := dbSE1.Exec(`ALTER TABLE biz_device_telemetry ADD COLUMN fw_ver VARCHAR(32) NOT NULL DEFAULT 'v2.0'`)
	if err != nil {
		t.Fatal(err)
	}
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
	_, err = dbSE1.Exec(`INSERT INTO biz_device_telemetry(device_id, station_id, metric_name, metric_value, health_status, updated_by, fw_ver)
		VALUES ('DEV-V2-COMPAT', 'station-e1', '频率', 50.0, 'OK', 'station-e1', 'v2.9')`)
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 15*time.Second, "IGNORE_EXTRA_COLS syncs DEV-V2-COMPAT to older-schema Group MySQL", func() bool {
		_, ok := queryCol(dbGroup, "SELECT device_id FROM biz_device_telemetry WHERE device_id = ?", "DEV-V2-COMPAT")
		return ok
	})

	// 2. Switch rule to strict SEND_TO_DLQ via API (propagates to all containers!)
	devRule["schema_mismatch_policy"] = "SEND_TO_DLQ"
	if code := apiJSON(t, http.MethodPost, "/api/v1/rules", devRule, nil); code != 200 {
		t.Fatalf("update rule to SEND_TO_DLQ failed: HTTP %d", code)
	}

	_, err = dbSE1.Exec(`INSERT INTO biz_device_telemetry(device_id, station_id, metric_name, metric_value, health_status, updated_by, fw_ver)
		VALUES ('DEV-V2-DLQ', 'station-e1', '功率', 99.5, 'OK', 'station-e1', 'v3.1')`)
	if err != nil {
		t.Fatal(err)
	}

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

	// DBA upgrades branch-east MySQL DDL, then retries DLQ via Group federated REST API!
	if _, err := dbBE.Exec(`ALTER TABLE biz_device_telemetry ADD COLUMN fw_ver VARCHAR(32) NOT NULL DEFAULT ''`); err != nil {
		t.Fatal(err)
	}
	for _, it := range dlq.Items {
		if it.NodeID == "branch-east" && it.PKValue == "DEV-V2-DLQ" {
			if code := apiJSON(t, http.MethodPost, fmt.Sprintf("/api/v1/dlq/%s/%s/retry", it.NodeID, it.DLQID), nil, nil); code != 200 {
				t.Fatalf("remote RetryDLQ failed: HTTP %d", code)
			}
		}
	}
	fw, ok := queryCol(dbBE, "SELECT fw_ver FROM biz_device_telemetry WHERE device_id = ?", "DEV-V2-DLQ")
	if !ok || fw != "v3.1" {
		t.Fatalf("expected DEV-V2-DLQ with fw_ver=v3.1 on branch-east after RetryDLQ, got ok=%v fw=%q", ok, fw)
	}

	// Restore IGNORE_EXTRA_COLS so subsequent tests stay clean
	devRule["schema_mismatch_policy"] = "IGNORE_EXTRA_COLS"
	apiJSON(t, http.MethodPost, "/api/v1/rules", devRule, nil)
}

// E2E-11: Real MySQL 8.4 Silent Drift Injection + 16-Bucket Merkle Audit + One-Click Auto-Repair!
func TestE2E11_RealMySQL_MerkleAuditAndOneClickRepair(t *testing.T) {
	dbSE1 := openDB(t, "station-e1")

	// Simulate silent DB corruption / old backup restore bypassing MySQL triggers via @treesync_applying = 1
	ctx := context.Background()
	conn, err := dbSE1.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, _ = conn.ExecContext(ctx, `SET @treesync_applying = 1`)
	_, err = conn.ExecContext(ctx, `UPDATE biz_work_orders SET notes = 'SILENT_MYSQL_CORRUPTION' WHERE order_id = 'WO-E2E-EAST-1'`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = conn.ExecContext(ctx, `INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-ROGUE-MYSQL', 'station-e1', 'Rogue Extra Row', 'OPEN', 1, 'rogue', '', 'rogue')`)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = conn.ExecContext(ctx, `SET @treesync_applying = NULL`)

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
		Report        auditResp `json:"report"`
	}
	if code := apiJSON(t, http.MethodPost, "/api/v1/reconcile/repair", map[string]string{
		"source_node_id": "group-hq",
		"target_node_id": "station-e1",
		"table_name":     "biz_work_orders",
	}, &repairResp); code != 200 {
		t.Fatalf("repair HTTP %d", code)
	}
	if repairResp.RepairedCount != 2 || !repairResp.Report.Consistent {
		t.Fatalf("expected 2 repaired & 100%% consistent, got %+v", repairResp)
	}
}

// E2E-12: Hot-Switch Transport Mode (ssh_bastion -> parent_pull_push) & Prove Zero Bastion Dependency!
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

	// Literally STOP the SSH Bastion container to PROVE bastion is no longer needed!
	if out, err := runDocker(t, "stop", "ts-e2e-ssh-bastion"); err != nil {
		t.Fatalf("stop ssh-bastion: %v (%s)", err, out)
	}
	t.Cleanup(func() { _, _ = runDocker(t, "start", "ts-e2e-ssh-bastion") })

	// Station-E1 writes new order -> Branch-East -> Group Pulls Directly (Parent Pull/Push, NO bastion!)
	_, err := dbSE1.Exec(`INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-NO-BASTION-1', 'station-e1', '免跳板机上级主动拉推验证', 'OPEN', 3600, 'parent-pull-push', '', 'station-e1')`)
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 15*time.Second, "WO-NO-BASTION-1 reaches Group MySQL with SSH bastion stopped", func() bool {
		_, ok := queryCol(dbGroup, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-NO-BASTION-1")
		return ok
	})
}

// E2E-13: Dynamic 4th-Level (L3) Container & Independent MySQL DB Extension + Snapshot Bootstrap!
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
	t.Cleanup(func() { _, _ = runDocker(t, "stop", "ts-e2e-sub-e1a") })

	// Dynamically register L3 node `sub-station-e1a` into live cluster topology via Control Plane API!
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
			"dsn":          "treesync:treesync123@tcp(172.29.1.31:3306)/treesync_sub_e1a?parseTime=true&charset=utf8mb4",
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
		t.Fatalf("L3 snapshot bootstrap returned HTTP %d", code)
	}
	if _, ok := queryCol(dbL3, "SELECT dict_value FROM sys_dict WHERE dict_key = ?", "E2E_GLOBAL_KEY"); !ok {
		t.Fatal("L3 MySQL DB did not receive sys_dict via snapshot bootstrap")
	}

	// Insert work order at L3 MySQL -> must traverse 4 hops (L3 -> L2 -> L1 -> L0)!
	_, err := dbL3.Exec(`INSERT INTO biz_work_orders(order_id, station_id, title, status, amount, notes, local_cache_tag, updated_by)
		VALUES ('WO-L3-DOCKER-1', 'sub-station-e1a', '四级子站真MySQL上报', 'OPEN', 1680, 'from-L3', '', 'sub-station-e1a')`)
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 20*time.Second, "WO-L3-DOCKER-1 traverses 4 hops L3->L2->L1->L0", func() bool {
		_, ok2 := queryCol(dbSE1, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-L3-DOCKER-1")
		_, ok1 := queryCol(dbBE, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-L3-DOCKER-1")
		_, ok0 := queryCol(dbGroup, "SELECT order_id FROM biz_work_orders WHERE order_id = ?", "WO-L3-DOCKER-1")
		return ok2 && ok1 && ok0
	})

	// Group updates WO-L3-DOCKER-1 -> traverses 4 hops back DOWN L0->L1->L2->L3!
	_, err = dbGroup.Exec(`UPDATE biz_work_orders SET status = 'L0_CONFIRMED' WHERE order_id = 'WO-L3-DOCKER-1'`)
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 20*time.Second, "Group update cascades 4 hops down to L3 MySQL", func() bool {
		st, _ := queryCol(dbL3, "SELECT status FROM biz_work_orders WHERE order_id = ?", "WO-L3-DOCKER-1")
		return st == "L0_CONFIRMED"
	})
}

// E2E-14: Final Global Merkle Consistency Sweep Across Every Node & Core Table!
func TestE2E14_RealMySQL_FinalGlobalMerkleConsistencySweep(t *testing.T) {
	targets := []string{"branch-east", "branch-west", "station-e1", "station-e2", "station-w1"}
	tables := []string{"biz_work_orders", "sys_dict", "biz_pricing_policy"}

	for _, tbl := range tables {
		for _, tgt := range targets {
			var rep struct {
				Consistent      bool `json:"consistent"`
				SourceRowCount  int  `json:"source_row_count"`
				TargetRowCount  int  `json:"target_row_count"`
				MatchedCount    int  `json:"matched_count"`
			}
			waitUntil(t, 12*time.Second, fmt.Sprintf("Merkle 100%% consistent: group-hq <-> %s (%s)", tgt, tbl), func() bool {
				code := apiJSON(t, http.MethodPost, "/api/v1/reconcile/compare", map[string]string{
					"source_node_id": "group-hq",
					"target_node_id": tgt,
					"table_name":     tbl,
				}, &rep)
				return code == 200 && rep.Consistent
			})
		}
	}
}
