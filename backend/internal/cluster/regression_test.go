package cluster

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/topology"
	"golang.org/x/crypto/ssh"
)

func newTestCluster(t *testing.T) *Manager {
	t.Helper()
	// Long background interval so tests control sync waves deterministically without flakes
	mgr, err := NewDemoClusterManager(t.TempDir(), "reg-test-secret", 30*time.Second)
	if err != nil {
		t.Fatalf("boot demo cluster: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })
	return mgr
}

func getRow(t *testing.T, mgr *Manager, nodeID, table, pkCol, pkVal string) map[string]any {
	t.Helper()
	a, ok := mgr.GetAgent(nodeID)
	if !ok {
		t.Fatalf("node %s not found", nodeID)
	}
	row, err := a.Engine.DB().GetRowByPK(context.Background(), table, pkCol, pkVal)
	if err != nil {
		t.Fatalf("GetRowByPK %s.%s[%s]: %v", nodeID, table, pkVal, err)
	}
	return row
}

// REG-01: Scoped Bidirectional Sync (Station <-> Branch <-> Group) & Strict Sibling Isolation
func TestREG01_ScopedBidirectionalAndSiblingIsolation(t *testing.T) {
	mgr := newTestCluster(t)
	ctx := context.Background()

	// 1. Station-E1 creates a new work order -> must arrive at Branch-East & Group, NEVER at Branch-West / Station-E2 / Station-W1!
	se1, _ := mgr.GetAgent("station-e1")
	if err := se1.Engine.DB().DirectUpsertRow(ctx, "biz_work_orders", "order_id", map[string]any{
		"order_id": "WO-REG01-S", "station_id": "station-e1", "title": "Station Originated",
		"status": "OPEN", "amount": 1500.0, "notes": "from-e1", "local_cache_tag": "ONLY-E1", "updated_by": "station-e1",
	}); err != nil {
		t.Fatal(err)
	}
	mgr.TriggerFullSync(ctx, 3)

	for _, mustHave := range []string{"station-e1", "branch-east", "group-hq"} {
		row := getRow(t, mgr, mustHave, "biz_work_orders", "order_id", "WO-REG01-S")
		if row == nil || row["title"] != "Station Originated" {
			t.Fatalf("expected WO-REG01-S on %s, got %v", mustHave, row)
		}
	}
	for _, mustNotHave := range []string{"branch-west", "station-e2", "station-w1"} {
		if row := getRow(t, mgr, mustNotHave, "biz_work_orders", "order_id", "WO-REG01-S"); row != nil {
			t.Fatalf("DATA LEAK: WO-REG01-S should NOT exist on %s, got %v", mustNotHave, row)
		}
	}

	// 2. Group modifies WO-REG01-S -> must sync DOWN to Branch-East & Station-E1 ONLY!
	grp, _ := mgr.GetAgent("group-hq")
	gRow := getRow(t, mgr, "group-hq", "biz_work_orders", "order_id", "WO-REG01-S")
	gRow["status"] = "GROUP_APPROVED"
	if err := grp.Engine.DB().DirectUpsertRow(ctx, "biz_work_orders", "order_id", gRow); err != nil {
		t.Fatal(err)
	}
	mgr.TriggerFullSync(ctx, 3)

	for _, mustHave := range []string{"group-hq", "branch-east", "station-e1"} {
		row := getRow(t, mgr, mustHave, "biz_work_orders", "order_id", "WO-REG01-S")
		if row == nil || row["status"] != "GROUP_APPROVED" {
			t.Fatalf("expected GROUP_APPROVED on %s, got %v", mustHave, row)
		}
	}

	// 3. Branch-East modifies WO-REG01-S -> must sync BOTH UP to Group AND DOWN to Station-E1!
	be, _ := mgr.GetAgent("branch-east")
	bRow := getRow(t, mgr, "branch-east", "biz_work_orders", "order_id", "WO-REG01-S")
	bRow["notes"] = "branch-east-reviewed"
	if err := be.Engine.DB().DirectUpsertRow(ctx, "biz_work_orders", "order_id", bRow); err != nil {
		t.Fatal(err)
	}
	mgr.TriggerFullSync(ctx, 3)

	for _, mustHave := range []string{"group-hq", "branch-east", "station-e1"} {
		row := getRow(t, mgr, mustHave, "biz_work_orders", "order_id", "WO-REG01-S")
		if row == nil || row["notes"] != "branch-east-reviewed" {
			t.Fatalf("expected branch-east-reviewed on %s, got %v", mustHave, row)
		}
	}
}

// REG-02: Zero Infinite Loop & Exactly-Once Idempotency
func TestREG02_LoopPreventionAndIdempotency(t *testing.T) {
	mgr := newTestCluster(t)
	ctx := context.Background()

	// After initial convergence, record every node's outbox seq
	mgr.TriggerFullSync(ctx, 3)
	beforeSeq := map[string]int64{}
	for _, n := range mgr.Config().Topology.AllSorted() {
		a, _ := mgr.GetAgent(n.ID)
		beforeSeq[n.ID], _ = a.Engine.DB().MaxOutboxSeq(ctx)
	}

	// Run 5 extra full sync waves with NO new business writes -> outbox seq MUST NOT grow at all!
	mgr.TriggerFullSync(ctx, 5)
	for _, n := range mgr.Config().Topology.AllSorted() {
		a, _ := mgr.GetAgent(n.ID)
		afterSeq, _ := a.Engine.DB().MaxOutboxSeq(ctx)
		if afterSeq != beforeSeq[n.ID] {
			t.Fatalf("INFINITE LOOP DETECTED on %s: outbox grew from %d to %d with zero user writes!", n.ID, beforeSeq[n.ID], afterSeq)
		}
	}

	// Replay the same Push batch 5 times -> must skip 100% duplicates via _sync_applied_events!
	grp, _ := mgr.GetAgent("group-hq")
	be, _ := mgr.GetAgent("branch-east")
	evts, _ := be.Engine.DB().FetchOutboxAfter(ctx, 0, 5)
	if len(evts) == 0 {
		t.Fatal("expected events in branch-east outbox")
	}
	for i := 0; i < 5; i++ {
		resp, err := grp.Engine.ApplyBatch(ctx, "branch-east", evts)
		if err != nil {
			t.Fatal(err)
		}
		if resp.Applied != 0 || resp.SkippedIdemp != len(evts) {
			t.Fatalf("idempotency violation on replay #%d: applied=%d skipped=%d wantSkipped=%d", i, resp.Applied, resp.SkippedIdemp, len(evts))
		}
	}
}

// REG-03: Selective Sync (Disabled Table + Excluded Column + Row Filter + Filter-Exit Revocation)
func TestREG03_SelectiveTableColumnRowFilterAndFilterExit(t *testing.T) {
	mgr := newTestCluster(t)
	ctx := context.Background()

	// 1. Disabled table `local_audit_logs` on station-e1 MUST NOT appear on branch-east or group-hq
	if row := getRow(t, mgr, "station-e1", "local_audit_logs", "log_id", "LOG-E1-01"); row == nil {
		t.Fatal("expected local log on station-e1")
	}
	if row := getRow(t, mgr, "group-hq", "local_audit_logs", "log_id", "LOG-E1-01"); row != nil {
		t.Fatalf("disabled table local_audit_logs leaked to group-hq: %v", row)
	}

	// 2. Excluded column `local_cache_tag` on biz_work_orders MUST NOT replicate to branch-east or group-hq
	se1Row := getRow(t, mgr, "station-e1", "biz_work_orders", "order_id", "WO-E1-1001")
	grpRow := getRow(t, mgr, "group-hq", "biz_work_orders", "order_id", "WO-E1-1001")
	if se1Row["local_cache_tag"] != "SH-LOCAL-ONLY" {
		t.Fatalf("expected SH-LOCAL-ONLY locally on station-e1, got %v", se1Row["local_cache_tag"])
	}
	if grpRow["local_cache_tag"] == "SH-LOCAL-ONLY" {
		t.Fatalf("excluded column local_cache_tag leaked to group-hq!")
	}

	// 3. Row Filter (`status != 'LOCAL_DRAFT'`): WO-E1-DRAFT MUST stay strictly local on station-e1
	if row := getRow(t, mgr, "station-e1", "biz_work_orders", "order_id", "WO-E1-DRAFT"); row == nil {
		t.Fatal("expected WO-E1-DRAFT locally on station-e1")
	}
	if row := getRow(t, mgr, "group-hq", "biz_work_orders", "order_id", "WO-E1-DRAFT"); row != nil {
		t.Fatalf("filtered LOCAL_DRAFT row leaked to group-hq: %v", row)
	}

	// 4. Filter-Exit Revocation: changing a synced row's status -> LOCAL_DRAFT removes it from parent nodes!
	se1, _ := mgr.GetAgent("station-e1")
	_ = se1.Engine.DB().DirectUpsertRow(ctx, "biz_work_orders", "order_id", map[string]any{
		"order_id": "WO-FILTER-EXIT", "station_id": "station-e1", "title": "Will Become Draft",
		"status": "OPEN", "amount": 500.0, "notes": "open", "local_cache_tag": "", "updated_by": "station-e1",
	})
	mgr.TriggerFullSync(ctx, 3)
	if getRow(t, mgr, "group-hq", "biz_work_orders", "order_id", "WO-FILTER-EXIT") == nil {
		t.Fatal("expected WO-FILTER-EXIT on group-hq while OPEN")
	}
	// Now change status to LOCAL_DRAFT -> exits filter -> triggers REVOKE_DELETE up the tree!
	_ = se1.Engine.DB().DirectUpsertRow(ctx, "biz_work_orders", "order_id", map[string]any{
		"order_id": "WO-FILTER-EXIT", "station_id": "station-e1", "title": "Will Become Draft",
		"status": "LOCAL_DRAFT", "amount": 500.0, "notes": "reverted to draft", "local_cache_tag": "", "updated_by": "station-e1",
	})
	mgr.TriggerFullSync(ctx, 3)
	if row := getRow(t, mgr, "group-hq", "biz_work_orders", "order_id", "WO-FILTER-EXIT"); row != nil {
		t.Fatalf("expected REVOKE_DELETE to remove WO-FILTER-EXIT from group-hq, still found: %v", row)
	}
	if row := getRow(t, mgr, "branch-east", "biz_work_orders", "order_id", "WO-FILTER-EXIT"); row != nil {
		t.Fatalf("expected REVOKE_DELETE to remove WO-FILTER-EXIT from branch-east, still found: %v", row)
	}
}

// REG-04: Cross-Branch Ownership Migration (station-e1 -> station-w1)
func TestREG04_CrossBranchOwnershipMigration(t *testing.T) {
	mgr := newTestCluster(t)
	ctx := context.Background()

	// Group transfers WO-E1-1001 from station-e1 (East) to station-w1 (West)
	grp, _ := mgr.GetAgent("group-hq")
	row := getRow(t, mgr, "group-hq", "biz_work_orders", "order_id", "WO-E1-1001")
	if row == nil {
		t.Fatal("seed row WO-E1-1001 missing on group-hq")
	}
	row["station_id"] = "station-w1"
	row["notes"] = "跨大区调拨至成都一号站"
	if err := grp.Engine.DB().DirectUpsertRow(ctx, "biz_work_orders", "order_id", row); err != nil {
		t.Fatal(err)
	}
	mgr.TriggerFullSync(ctx, 4)

	// New scope {group-hq, branch-west, station-w1} MUST have the transferred order
	for _, mustHave := range []string{"group-hq", "branch-west", "station-w1"} {
		r := getRow(t, mgr, mustHave, "biz_work_orders", "order_id", "WO-E1-1001")
		if r == nil || r["station_id"] != "station-w1" {
			t.Fatalf("expected migrated WO-E1-1001 on %s, got %v", mustHave, r)
		}
	}
	// Old scope {branch-east, station-e1} MUST have automatically revoked/deleted it!
	for _, mustRevoke := range []string{"branch-east", "station-e1"} {
		if r := getRow(t, mgr, mustRevoke, "biz_work_orders", "order_id", "WO-E1-1001"); r != nil {
			t.Fatalf("ownership migration failed to revoke WO-E1-1001 from %s: %v", mustRevoke, r)
		}
	}
}

// REG-05: Cascading Subtree Policy Table & Global Broadcast Table
func TestREG05_CascadeAndBroadcastTables(t *testing.T) {
	mgr := newTestCluster(t)

	// 1. sys_dict (BROADCAST) seeded at Group MUST exist on ALL 6 nodes
	for _, n := range mgr.Config().Topology.AllSorted() {
		if r := getRow(t, mgr, n.ID, "sys_dict", "dict_key", "ORDER_STATUS_OPEN"); r == nil {
			t.Fatalf("BROADCAST sys_dict missing on %s", n.ID)
		}
	}

	// 2. biz_pricing_policy (CascadeToDescendants=true) owned by branch-east MUST exist on {group-hq, branch-east, station-e1, station-e2}, NEVER on west!
	for _, mustHave := range []string{"group-hq", "branch-east", "station-e1", "station-e2"} {
		if r := getRow(t, mgr, mustHave, "biz_pricing_policy", "policy_id", "POL-EAST-01"); r == nil {
			t.Fatalf("cascading policy POL-EAST-01 missing on %s", mustHave)
		}
	}
	for _, mustNot := range []string{"branch-west", "station-w1"} {
		if r := getRow(t, mgr, mustNot, "biz_pricing_policy", "policy_id", "POL-EAST-01"); r != nil {
			t.Fatalf("branch-east policy leaked to %s: %v", mustNot, r)
		}
	}
}

// startTestSSHBastion starts a genuine in-process Go SSH Server supporting RFC 4254 `direct-tcpip` port forwarding!
func startTestSSHBastion(t *testing.T, user, password string) (string, int) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := ssh.NewSignerFromKey(key)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &ssh.ServerConfig{
		PasswordCallback: func(c ssh.ConnMetadata, pass []byte) (*ssh.Permissions, error) {
			if c.User() == user && string(pass) == password {
				return nil, nil
			}
			return nil, fmt.Errorf("unauthorized")
		},
	}
	cfg.AddHostKey(signer)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		for {
			rawConn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(nc net.Conn) {
				defer nc.Close()
				sshConn, chans, reqs, err := ssh.NewServerConn(nc, cfg)
				if err != nil {
					return
				}
				defer sshConn.Close()
				go ssh.DiscardRequests(reqs)
				for newChan := range chans {
					if newChan.ChannelType() != "direct-tcpip" {
						_ = newChan.Reject(ssh.UnknownChannelType, "unsupported")
						continue
					}
					var payload struct {
						DestAddr   string
						DestPort   uint32
						OriginAddr string
						OriginPort uint32
					}
					if err := ssh.Unmarshal(newChan.ExtraData(), &payload); err != nil {
						_ = newChan.Reject(ssh.Prohibited, err.Error())
						continue
					}
					dest, err := net.DialTimeout("tcp", fmt.Sprintf("%s:%d", payload.DestAddr, payload.DestPort), 5*time.Second)
					if err != nil {
						_ = newChan.Reject(ssh.ConnectionFailed, err.Error())
						continue
					}
					ch, chReqs, err := newChan.Accept()
					if err != nil {
						_ = dest.Close()
						continue
					}
					go ssh.DiscardRequests(chReqs)
					go func() {
						defer ch.Close()
						defer dest.Close()
						_, _ = io.Copy(dest, ch)
					}()
					go func() {
						defer ch.Close()
						defer dest.Close()
						_, _ = io.Copy(ch, dest)
					}()
				}
			}(rawConn)
		}
	}()

	tcpAddr := ln.Addr().(*net.TCPAddr)
	return tcpAddr.IP.String(), tcpAddr.Port
}

// REG-06: Asymmetric Firewall Enforcement + Real SSH Bastion Jump-Host Tunnel!
func TestREG06_FirewallGuardAndRealSSHBastionTunnel(t *testing.T) {
	mgr := newTestCluster(t)
	ctx := context.Background()

	topo := mgr.Config().Topology
	groupNode, _ := topo.Get("group-hq")
	branchNode, _ := topo.Get("branch-east")
	stationNode, _ := topo.Get("station-e1")

	// 1. Station -> Group direct dial MUST be denied by firewall guard!
	se1, _ := mgr.GetAgent("station-e1")
	if _, err := se1.Client.Health(ctx, topo, groupNode, stationNode); err == nil {
		t.Fatal("FIREWALL BREACH: station-e1 -> group-hq direct dial must be denied!")
	}

	// 2. Branch -> Group direct dial WITHOUT SSH bastion MUST be denied by firewall guard!
	be, _ := mgr.GetAgent("branch-east")
	if _, err := be.Client.Health(ctx, topo, groupNode, branchNode); err == nil {
		t.Fatal("FIREWALL BREACH: branch-east -> group-hq without SSH bastion must be denied!")
	}

	// 3. Spin up REAL SSH Bastion jump host server and switch branch-east to `ssh_bastion` mode!
	host, port := startTestSSHBastion(t, "jumpuser", "secret-bastion-pass")
	_, err := mgr.UpdateNode(ctx, "branch-east", &topology.Node{
		TransportMode: topology.TransportSSHBastion,
		Bastion: topology.BastionConfig{
			Enabled:  true,
			Host:     host,
			Port:     port,
			Username: "jumpuser",
			Password: "secret-bastion-pass",
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Verify Branch -> Group now succeeds THROUGH the real SSH Bastion port-forwarding tunnel!
	updatedTopo := mgr.Config().Topology
	bUpdated, _ := updatedTopo.Get("branch-east")
	gUpdated, _ := updatedTopo.Get("group-hq")
	if _, err := be.Client.Health(ctx, updatedTopo, gUpdated, bUpdated); err != nil {
		t.Fatalf("SSH bastion tunneled health check failed: %v", err)
	}

	// Write a new order on branch-east and run ONLY branch-east.SyncOnce (Group does NOT pull!)
	// to prove data actually traveled Branch -> SSH Bastion -> Group!
	if err := be.Engine.DB().DirectUpsertRow(ctx, "biz_work_orders", "order_id", map[string]any{
		"order_id": "WO-VIA-SSH-BASTION", "station_id": "station-e1", "title": "Sent Over Real SSH Jump Host",
		"status": "OPEN", "amount": 7777.0, "notes": "ssh-tunneled", "local_cache_tag": "", "updated_by": "branch-east",
	}); err != nil {
		t.Fatal(err)
	}
	if err := be.SyncOnce(ctx); err != nil {
		t.Fatalf("branch-east SyncOnce via SSH bastion failed: %v", err)
	}

	row := getRow(t, mgr, "group-hq", "biz_work_orders", "order_id", "WO-VIA-SSH-BASTION")
	if row == nil || row["notes"] != "ssh-tunneled" {
		t.Fatalf("expected WO-VIA-SSH-BASTION to arrive at group-hq via SSH bastion tunnel, got %v", row)
	}
}

// REG-07: Reverse WebSocket Full-Duplex Tunnel (Group dials Branch-West -> real-time upstream push!)
func TestREG07_ReverseWebSocketDuplexTunnel(t *testing.T) {
	mgr := newTestCluster(t)
	ctx := context.Background()

	// Ensure Group dials Reverse WS Tunnel to branch-west (Parent initiates TCP connection!)
	grp, _ := mgr.GetAgent("group-hq")
	bw, _ := mgr.GetAgent("branch-west")
	if err := grp.SyncOnce(ctx); err != nil {
		t.Fatal(err)
	}

	// Wait briefly for reverse WS handshake to settle
	deadline := time.Now().Add(3 * time.Second)
	for !bw.Tunnel.IsConnected("group-hq") && time.Now().Before(deadline) {
		time.Sleep(30 * time.Millisecond)
	}
	if !bw.Tunnel.IsConnected("group-hq") {
		t.Fatal("expected branch-west to hold parent-initiated reverse WS tunnel from group-hq")
	}

	// Write directly on branch-west -> CaptureLocalChanges fires onOutboxHook -> pushes immediately over Reverse WS to group-hq WITHOUT group polling!
	if err := bw.Engine.DB().DirectUpsertRow(ctx, "biz_work_orders", "order_id", map[string]any{
		"order_id": "WO-REVERSE-WS", "station_id": "station-w1", "title": "Real-Time Reverse WS Push",
		"status": "OPEN", "amount": 2222.0, "notes": "sub-second-ws", "local_cache_tag": "", "updated_by": "branch-west",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := bw.Engine.CaptureLocalChanges(ctx, 50); err != nil {
		t.Fatal(err)
	}

	// Poll up to 2s WITHOUT calling grp.SyncOnce() -> proves real-time Reverse WS push worked!
	var arrived map[string]any
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		arrived = getRow(t, mgr, "group-hq", "biz_work_orders", "order_id", "WO-REVERSE-WS")
		if arrived != nil {
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	if arrived == nil || arrived["notes"] != "sub-second-ws" {
		t.Fatalf("expected WO-REVERSE-WS to arrive at group-hq instantaneously via Reverse WS Tunnel, got %v", arrived)
	}
}

// REG-08: Branch Outage -> Group Direct Failover Bypass to Station -> Branch Recovery Auto-Reconciliation!
func TestREG08_BranchOutageDirectFailoverAndRecovery(t *testing.T) {
	mgr := newTestCluster(t)
	ctx := context.Background()

	// 1. Take branch-east OFFLINE!
	if err := mgr.ToggleNodeOnline(ctx, "branch-east", false); err != nil {
		t.Fatal(err)
	}

	// 2. While branch-east is DOWN, Station-E1 writes an urgent order AND Group writes an urgent dispatch for Station-E1!
	se1, _ := mgr.GetAgent("station-e1")
	grp, _ := mgr.GetAgent("group-hq")
	_ = se1.Engine.DB().DirectUpsertRow(ctx, "biz_work_orders", "order_id", map[string]any{
		"order_id": "WO-FAILOVER-UP", "station_id": "station-e1", "title": "Urgent Station Report During Branch Outage",
		"status": "OPEN", "amount": 6100.0, "notes": "bypass-up", "local_cache_tag": "", "updated_by": "station-e1",
	})
	_ = grp.Engine.DB().DirectUpsertRow(ctx, "biz_work_orders", "order_id", map[string]any{
		"order_id": "WO-FAILOVER-DOWN", "station_id": "station-e1", "title": "Urgent Group Command During Branch Outage",
		"status": "URGENT", "amount": 8800.0, "notes": "bypass-down", "local_cache_tag": "", "updated_by": "group-hq",
	})

	// Run sync -> Group directly bypasses offline branch-east to sync with station-e1!
	mgr.TriggerFullSync(ctx, 3)

	if r := getRow(t, mgr, "group-hq", "biz_work_orders", "order_id", "WO-FAILOVER-UP"); r == nil {
		t.Fatal("failover bypass UP failed: group-hq did not receive WO-FAILOVER-UP while branch-east offline")
	}
	if r := getRow(t, mgr, "station-e1", "biz_work_orders", "order_id", "WO-FAILOVER-DOWN"); r == nil {
		t.Fatal("failover bypass DOWN failed: station-e1 did not receive WO-FAILOVER-DOWN while branch-east offline")
	}
	// Offline branch-east still does NOT have them yet
	if r := getRow(t, mgr, "branch-east", "biz_work_orders", "order_id", "WO-FAILOVER-UP"); r != nil {
		t.Fatal("offline branch-east should not have received events while offline")
	}

	// 3. Bring branch-east BACK ONLINE -> must automatically catch up BOTH missed events with zero duplicates!
	if err := mgr.ToggleNodeOnline(ctx, "branch-east", true); err != nil {
		t.Fatal(err)
	}
	mgr.TriggerFullSync(ctx, 4)

	if r := getRow(t, mgr, "branch-east", "biz_work_orders", "order_id", "WO-FAILOVER-UP"); r == nil {
		t.Fatal("recovery failed: branch-east missing WO-FAILOVER-UP after reconnect")
	}
	if r := getRow(t, mgr, "branch-east", "biz_work_orders", "order_id", "WO-FAILOVER-DOWN"); r == nil {
		t.Fatal("recovery failed: branch-east missing WO-FAILOVER-DOWN after reconnect")
	}

	// Verify 100% Merkle consistency between group-hq and branch-east after recovery!
	beNode, _ := mgr.Config().Topology.Get("branch-east")
	report, err := grp.CompareWithTarget(ctx, "biz_work_orders", beNode)
	if err != nil {
		t.Fatal(err)
	}
	if !report.Consistent {
		t.Fatalf("expected 100%% Merkle consistency after branch recovery, got report: %+v", report)
	}
}

// REG-09: End-to-End Conflict Resolution Across FIELD_MERGE, HIGHER_LEVEL_WINS, LOWER_LEVEL_WINS & MANUAL_REVIEW
func TestREG09_ConflictPoliciesEndToEnd(t *testing.T) {
	mgr := newTestCluster(t)
	ctx := context.Background()

	grp, _ := mgr.GetAgent("group-hq")
	se1, _ := mgr.GetAgent("station-e1")

	// Partition station-e1 so concurrent writes occur cleanly
	_ = mgr.ToggleNodeOnline(ctx, "station-e1", false)

	// A. FIELD_MERGE on biz_work_orders: Group edits `status`, Station edits `notes`
	gWO := getRow(t, mgr, "group-hq", "biz_work_orders", "order_id", "WO-E1-1001")
	sWO := getRow(t, mgr, "station-e1", "biz_work_orders", "order_id", "WO-E1-1001")
	gWO["status"] = "APPROVED_BY_GROUP"
	sWO["notes"] = "FIXED_BY_STATION"
	_ = grp.Engine.DB().DirectUpsertRow(ctx, "biz_work_orders", "order_id", gWO)
	_, _ = grp.Engine.CaptureLocalChanges(ctx, 50)
	_ = se1.Engine.DB().DirectUpsertRow(ctx, "biz_work_orders", "order_id", sWO)
	_, _ = se1.Engine.CaptureLocalChanges(ctx, 50)

	// B. HIGHER_LEVEL_WINS on biz_pricing_policy: Group sets price=0.95, Station sets price=0.50 -> Group MUST win!
	gPol := getRow(t, mgr, "group-hq", "biz_pricing_policy", "policy_id", "POL-EAST-01")
	sPol := getRow(t, mgr, "station-e1", "biz_pricing_policy", "policy_id", "POL-EAST-01")
	gPol["unit_price"] = 0.95
	sPol["unit_price"] = 0.50
	_ = grp.Engine.DB().DirectUpsertRow(ctx, "biz_pricing_policy", "policy_id", gPol)
	_, _ = grp.Engine.CaptureLocalChanges(ctx, 50)
	_ = se1.Engine.DB().DirectUpsertRow(ctx, "biz_pricing_policy", "policy_id", sPol)
	_, _ = se1.Engine.CaptureLocalChanges(ctx, 50)

	// C. LOWER_LEVEL_WINS on biz_device_telemetry: Group sets value=60, Station sets value=72.5 -> Station MUST win!
	gDev := getRow(t, mgr, "group-hq", "biz_device_telemetry", "device_id", "DEV-E1-01")
	sDev := getRow(t, mgr, "station-e1", "biz_device_telemetry", "device_id", "DEV-E1-01")
	gDev["metric_value"] = 60.0
	sDev["metric_value"] = 72.5
	_ = grp.Engine.DB().DirectUpsertRow(ctx, "biz_device_telemetry", "device_id", gDev)
	_, _ = grp.Engine.CaptureLocalChanges(ctx, 50)
	_ = se1.Engine.DB().DirectUpsertRow(ctx, "biz_device_telemetry", "device_id", sDev)
	_, _ = se1.Engine.CaptureLocalChanges(ctx, 50)

	// D. MANUAL_REVIEW on biz_finance_audit: Group sets amount=11000, Station sets amount=13500 -> enters PENDING queue!
	gFin := getRow(t, mgr, "group-hq", "biz_finance_audit", "audit_id", "FIN-E1-01")
	sFin := getRow(t, mgr, "station-e1", "biz_finance_audit", "audit_id", "FIN-E1-01")
	gFin["amount"] = 11000.0
	sFin["amount"] = 13500.0
	_ = grp.Engine.DB().DirectUpsertRow(ctx, "biz_finance_audit", "audit_id", gFin)
	_, _ = grp.Engine.CaptureLocalChanges(ctx, 50)
	_ = se1.Engine.DB().DirectUpsertRow(ctx, "biz_finance_audit", "audit_id", sFin)
	_, _ = se1.Engine.CaptureLocalChanges(ctx, 50)

	// Reconnect station-e1 and converge!
	_ = mgr.ToggleNodeOnline(ctx, "station-e1", true)
	mgr.TriggerFullSync(ctx, 4)

	// Verify A: FIELD_MERGE converged identically on Group, Branch-East, and Station-E1 with BOTH edits preserved!
	for _, nid := range []string{"group-hq", "branch-east", "station-e1"} {
		r := getRow(t, mgr, nid, "biz_work_orders", "order_id", "WO-E1-1001")
		if r["status"] != "APPROVED_BY_GROUP" || r["notes"] != "FIXED_BY_STATION" {
			t.Fatalf("FIELD_MERGE convergence failed on %s: got status=%v notes=%v", nid, r["status"], r["notes"])
		}
	}

	// Verify B: HIGHER_LEVEL_WINS converged to Group's 0.95 everywhere!
	for _, nid := range []string{"group-hq", "branch-east", "station-e1"} {
		r := getRow(t, mgr, nid, "biz_pricing_policy", "policy_id", "POL-EAST-01")
		if fmt.Sprint(r["unit_price"]) != "0.95" {
			t.Fatalf("HIGHER_LEVEL_WINS failed on %s: got unit_price=%v, want 0.95", nid, r["unit_price"])
		}
	}

	// Verify C: LOWER_LEVEL_WINS converged to Station's 72.5 everywhere!
	for _, nid := range []string{"group-hq", "branch-east", "station-e1"} {
		r := getRow(t, mgr, nid, "biz_device_telemetry", "device_id", "DEV-E1-01")
		if fmt.Sprint(r["metric_value"]) != "72.5" {
			t.Fatalf("LOWER_LEVEL_WINS failed on %s: got metric_value=%v, want 72.5", nid, r["metric_value"])
		}
	}

	// Verify D: MANUAL_REVIEW created PENDING conflict(s); operator resolves with custom merged amount=12000 -> ALL nodes converge to 12000!
	pending := mgr.ListAllConflicts(ctx, "PENDING")
	if len(pending) == 0 {
		t.Fatal("expected PENDING conflict for biz_finance_audit under MANUAL_REVIEW")
	}
	targetConflict := pending[0]
	resAgent, _ := mgr.GetAgent(targetConflict.NodeID)
	custom := map[string]any{
		"audit_id": "FIN-E1-01", "station_id": "station-e1", "subject": "备件采购核销",
		"amount": 12000.0, "approval_state": "ARBITRATED", "remark": "人工仲裁定稿 12000",
	}
	if _, err := resAgent.Engine.ResolveManualConflict(ctx, targetConflict.ConflictID, "CUSTOM_MERGE", custom); err != nil {
		t.Fatalf("ResolveManualConflict failed: %v", err)
	}
	mgr.TriggerFullSync(ctx, 4)

	for _, nid := range []string{"group-hq", "branch-east", "station-e1"} {
		r := getRow(t, mgr, nid, "biz_finance_audit", "audit_id", "FIN-E1-01")
		if fmt.Sprint(r["amount"]) != "12000" || r["approval_state"] != "ARBITRATED" {
			t.Fatalf("MANUAL_REVIEW resolution did not converge on %s: got %v", nid, r)
		}
	}
	// Resolving once on any node must automatically close duplicate PENDING conflicts across all sibling/ancestor nodes!
	if rem := mgr.ListAllConflicts(ctx, "PENDING"); len(rem) != 0 {
		t.Fatalf("expected 0 remaining PENDING conflicts after single authoritative resolution, got %d", len(rem))
	}
}

// REG-10: Schema Evolution (Forward-Compat IGNORE_EXTRA_COLS & Strict SEND_TO_DLQ + Retry!)
func TestREG10_SchemaEvolutionAndDLQRetry(t *testing.T) {
	mgr := newTestCluster(t)
	ctx := context.Background()

	// Upgrade station-e1's biz_device_telemetry table with a brand-new v2 column `firmware_ver`
	// while branch-east and group-hq have NOT migrated yet!
	se1, _ := mgr.GetAgent("station-e1")
	be, _ := mgr.GetAgent("branch-east")
	if err := se1.Engine.DB().ExecDDL(ctx, `ALTER TABLE biz_device_telemetry ADD COLUMN firmware_ver TEXT DEFAULT 'v2.1'`); err != nil {
		t.Fatal(err)
	}
	// Reload config so station-e1 trigger includes the new column
	_ = se1.Engine.HotReloadConfig(ctx, mgr.Config())

	// Mode 1: IGNORE_EXTRA_COLS (default) -> smoothly strips unknown column and syncs without error!
	_ = se1.Engine.DB().DirectUpsertRow(ctx, "biz_device_telemetry", "device_id", map[string]any{
		"device_id": "DEV-V2-COMPAT", "station_id": "station-e1", "metric_name": "电压",
		"metric_value": 220.5, "health_status": "OK", "updated_by": "station-e1", "firmware_ver": "v2.5",
	})
	mgr.TriggerFullSync(ctx, 3)

	if r := getRow(t, mgr, "group-hq", "biz_device_telemetry", "device_id", "DEV-V2-COMPAT"); r == nil {
		t.Fatal("IGNORE_EXTRA_COLS failed: DEV-V2-COMPAT did not sync to older-schema group-hq")
	}

	// Mode 2: Switch rule to SEND_TO_DLQ -> branch-east quarantines event into _sync_dlq!
	var devRule *rules.SyncRule
	for _, r := range mgr.Config().Rules {
		if r.TableName == "biz_device_telemetry" {
			cp := *r
			cp.SchemaMismatchPolicy = rules.SchemaSendToDLQ
			devRule = &cp
		}
	}
	if _, err := mgr.UpsertRule(ctx, devRule); err != nil {
		t.Fatal(err)
	}

	_ = se1.Engine.DB().DirectUpsertRow(ctx, "biz_device_telemetry", "device_id", map[string]any{
		"device_id": "DEV-V2-STRICT", "station_id": "station-e1", "metric_name": "功率",
		"metric_value": 99.0, "health_status": "OK", "updated_by": "station-e1", "firmware_ver": "v3.0",
	})
	mgr.TriggerFullSync(ctx, 2)

	dlqItems, err := be.Engine.DB().ListDLQ(ctx, "PENDING", 20)
	if err != nil || len(dlqItems) == 0 {
		t.Fatalf("expected strict schema mismatch to enter branch-east DLQ, got %d items", len(dlqItems))
	}

	// Now DBA runs the DDL migration on branch-east and clicks RetryDLQ -> succeeds!
	if err := be.Engine.DB().ExecDDL(ctx, `ALTER TABLE biz_device_telemetry ADD COLUMN firmware_ver TEXT DEFAULT ''`); err != nil {
		t.Fatal(err)
	}
	if err := be.Engine.RetryDLQ(ctx, dlqItems[0].DLQID); err != nil {
		t.Fatalf("RetryDLQ after DDL fix failed: %v", err)
	}
	if r := getRow(t, mgr, "branch-east", "biz_device_telemetry", "device_id", "DEV-V2-STRICT"); r == nil || r["firmware_ver"] != "v3.0" {
		t.Fatalf("expected DEV-V2-STRICT with firmware_ver=v3.0 on branch-east after DLQ retry, got %v", r)
	}
}

// REG-11: Merkle 16-Bucket Consistency Audit & One-Click Auto-Repair
func TestREG11_MerkleConsistencyAuditAndAutoRepair(t *testing.T) {
	mgr := newTestCluster(t)
	ctx := context.Background()

	grp, _ := mgr.GetAgent("group-hq")
	se1, _ := mgr.GetAgent("station-e1")
	se1Node, _ := mgr.Config().Topology.Get("station-e1")

	// Initially 100% consistent
	rep0, err := grp.CompareWithTarget(ctx, "biz_work_orders", se1Node)
	if err != nil || !rep0.Consistent {
		t.Fatalf("expected clean initial consistency, err=%v rep=%+v", err, rep0)
	}

	// Inject silent corruption bypassing CDC: (1) tamper existing row, (2) insert rogue extra row
	tampered := getRow(t, mgr, "station-e1", "biz_work_orders", "order_id", "WO-E1-1001")
	tampered["notes"] = "CORRUPTED_BY_OLD_BACKUP"
	_, _ = se1.Engine.DB().ApplyRemoteEventTx(ctx, model.SyncEvent{
		EventID: "silent-corrupt-1", TableName: "biz_work_orders", Op: model.OpUpdate,
		PKColumn: "order_id", PKValue: "WO-E1-1001", OriginNodeID: "backup", HLC: se1.Engine.Clock().Now(),
	}, string(conflict.ActionApplyRemote), tampered, nil)

	_, _ = se1.Engine.DB().ApplyRemoteEventTx(ctx, model.SyncEvent{
		EventID: "silent-extra-1", TableName: "biz_work_orders", Op: model.OpInsert,
		PKColumn: "order_id", PKValue: "WO-ROGUE-999", OriginNodeID: "backup", HLC: se1.Engine.Clock().Now(),
	}, string(conflict.ActionApplyRemote), map[string]any{
		"order_id": "WO-ROGUE-999", "station_id": "station-e1", "title": "Rogue Row",
		"status": "OPEN", "amount": 1.0, "notes": "rogue", "local_cache_tag": "", "updated_by": "rogue",
	}, nil)

	// Audit must detect both anomalies!
	rep1, err := grp.CompareWithTarget(ctx, "biz_work_orders", se1Node)
	if err != nil {
		t.Fatal(err)
	}
	if rep1.Consistent || len(rep1.MismatchedRows) != 1 || len(rep1.ExtraOnTarget) != 1 {
		t.Fatalf("expected 1 mismatched + 1 extra row, got %+v", rep1)
	}

	// One-Click Repair heals both and re-verifies 100% consistency!
	rep2, repaired, err := grp.RepairTarget(ctx, "biz_work_orders", se1Node)
	if err != nil {
		t.Fatal(err)
	}
	if repaired != 2 || !rep2.Consistent {
		t.Fatalf("expected 2 repaired & Consistent=true, got repaired=%d consistent=%v", repaired, rep2.Consistent)
	}
}

// REG-12: Dynamic 4-Level Hierarchy Extension (L0 -> L1 -> L2 -> L3) & Snapshot Bootstrap
func TestREG12_FourLevelDynamicHierarchyExtension(t *testing.T) {
	mgr := newTestCluster(t)
	ctx := context.Background()

	// Dynamically attach a Level-3 sub-station under station-e1!
	created, err := mgr.AddNode(ctx, &topology.Node{
		ID:                  "sub-station-e1a",
		Name:                "上海一号站·子站A (L3)",
		Role:                "sub_station",
		ParentID:            "station-e1",
		TransportMode:       topology.TransportDirectPushPull,
		AllowDirectFailover: true,
	})
	if err != nil {
		t.Fatalf("AddNode L3 failed: %v", err)
	}
	if created.Level != 3 || created.Path != "/group-hq/branch-east/station-e1/sub-station-e1a/" {
		t.Fatalf("unexpected L3 metadata: %+v", created)
	}

	// Snapshot bootstrap must have automatically populated global sys_dict & cascading POL-EAST-01 onto L3!
	if r := getRow(t, mgr, "sub-station-e1a", "sys_dict", "dict_key", "ORDER_STATUS_OPEN"); r == nil {
		t.Fatal("L3 node did not receive sys_dict snapshot bootstrap")
	}
	if r := getRow(t, mgr, "sub-station-e1a", "biz_pricing_policy", "policy_id", "POL-EAST-01"); r == nil {
		t.Fatal("L3 node did not receive cascading branch-east pricing policy bootstrap")
	}

	// Insert an order at L3 (sub-station-e1a) -> must propagate 4 hops UP: L3 -> L2(station-e1) -> L1(branch-east) -> L0(group-hq), NEVER to West or E2!
	l3, _ := mgr.GetAgent("sub-station-e1a")
	_ = l3.Engine.DB().DirectUpsertRow(ctx, "biz_work_orders", "order_id", map[string]any{
		"order_id": "WO-L3-EDGE", "station_id": "sub-station-e1a", "title": "4th Tier Edge Ticket",
		"status": "OPEN", "amount": 990.0, "notes": "from-L3", "local_cache_tag": "", "updated_by": "sub-station-e1a",
	})
	mgr.TriggerFullSync(ctx, 4)

	for _, mustHave := range []string{"sub-station-e1a", "station-e1", "branch-east", "group-hq"} {
		if r := getRow(t, mgr, mustHave, "biz_work_orders", "order_id", "WO-L3-EDGE"); r == nil {
			t.Fatalf("4-level upward sync missing WO-L3-EDGE on %s", mustHave)
		}
	}
	for _, mustNot := range []string{"station-e2", "branch-west", "station-w1"} {
		if r := getRow(t, mgr, mustNot, "biz_work_orders", "order_id", "WO-L3-EDGE"); r != nil {
			t.Fatalf("4-level isolation breach on %s: %v", mustNot, r)
		}
	}

	// Group edits WO-L3-EDGE -> must cascade 4 hops DOWN back to L3!
	grp, _ := mgr.GetAgent("group-hq")
	gRow := getRow(t, mgr, "group-hq", "biz_work_orders", "order_id", "WO-L3-EDGE")
	gRow["status"] = "HQ_CLOSED"
	_ = grp.Engine.DB().DirectUpsertRow(ctx, "biz_work_orders", "order_id", gRow)
	mgr.TriggerFullSync(ctx, 4)

	if r := getRow(t, mgr, "sub-station-e1a", "biz_work_orders", "order_id", "WO-L3-EDGE"); r == nil || r["status"] != "HQ_CLOSED" {
		t.Fatalf("4-level downward sync failed on L3: got %v", r)
	}
}
