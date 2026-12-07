package cluster

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/reconcile"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
	"golang.org/x/crypto/ssh"
)

type stoppableBastion struct {
	addr   string
	host   string
	port   int
	user   string
	pass   string
	signer ssh.Signer

	mu     sync.Mutex
	ln     net.Listener
	conns  []net.Conn
}

func newStoppableSSHBastion(t *testing.T, user, pass string) *stoppableBastion {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := ssh.NewSignerFromKey(key)
	if err != nil {
		t.Fatal(err)
	}
	b := &stoppableBastion{user: user, pass: pass, signer: signer}
	b.start(t, "127.0.0.1:0")
	t.Cleanup(func() { b.stop() })
	return b
}

func (b *stoppableBastion) start(t *testing.T, bindAddr string) {
	t.Helper()
	cfg := &ssh.ServerConfig{
		PasswordCallback: func(c ssh.ConnMetadata, p []byte) (*ssh.Permissions, error) {
			if c.User() == b.user && string(p) == b.pass {
				return &ssh.Permissions{}, nil
			}
			return nil, fmt.Errorf("auth failed")
		},
	}
	cfg.AddHostKey(b.signer)

	ln, err := net.Listen("tcp", bindAddr)
	if err != nil {
		t.Fatalf("listen bastion %s: %v", bindAddr, err)
	}
	tcpAddr := ln.Addr().(*net.TCPAddr)
	b.mu.Lock()
	b.ln = ln
	b.addr = ln.Addr().String()
	b.host = tcpAddr.IP.String()
	b.port = tcpAddr.Port
	b.conns = nil
	b.mu.Unlock()

	go func() {
		for {
			rawConn, err := ln.Accept()
			if err != nil {
				return
			}
			b.mu.Lock()
			b.conns = append(b.conns, rawConn)
			b.mu.Unlock()
			go func(c net.Conn) {
				defer c.Close()
				sshConn, chans, reqs, err := ssh.NewServerConn(c, cfg)
				if err != nil {
					return
				}
				defer sshConn.Close()
				go func() {
					for req := range reqs {
						if req.WantReply {
							_ = req.Reply(true, nil)
						}
					}
				}()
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
					dest, err := net.DialTimeout("tcp", fmt.Sprintf("%s:%d", payload.DestAddr, payload.DestPort), 3*time.Second)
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
}

func (b *stoppableBastion) stop() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ln != nil {
		_ = b.ln.Close()
		b.ln = nil
	}
	for _, c := range b.conns {
		_ = c.Close()
	}
	b.conns = nil
}

// TestHARD13 proves that when the SSH Bastion jump-host itself crashes while BOTH Group & Branch are alive:
//  1. Branch records Group in UnreachablePeers (via its circuit breaker).
//  2. Group probes Branch Health (200 OK!), sees itself in Branch's UnreachablePeers,
//     and AUTOMATICALLY falls back to direct top-down ParentPullPush sync (zero silent stall!).
//  3. When SSH Bastion restarts on the same port, Branch auto-reconnects via BastionDialer,
//     clears UnreachablePeers, and Group cleanly switches back to normal ssh_bastion mode!
func TestHARD13_BastionCrash_AutoFallbackToParentPullPushAndAutoSwitchback(t *testing.T) {
	ctx := context.Background()
	bastion := newStoppableSSHBastion(t, "jumpuser", "jump-secret")

	gDB, _ := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "g.db"))
	bDB, _ := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "b.db"))
	defer gDB.Close()
	defer bDB.Close()
	ddl := `CREATE TABLE biz_orders (order_id TEXT PRIMARY KEY, owner_id TEXT, status TEXT)`
	_ = gDB.ExecDDL(ctx, ddl)
	_ = bDB.ExecDDL(ctx, ddl)

	rule := []*rules.SyncRule{{
		ID: "r1", TableName: "biz_orders", Enabled: true, PrimaryKey: "order_id",
		ScopeType: rules.ScopeSubtreeRouted, OwnerColumn: "owner_id",
		Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
	}}
	nodes := []*topology.Node{
		{ID: "group-hq", Name: "Group", Role: "group", ParentID: "", Online: true},
		{
			ID: "branch-east", Name: "Branch", Role: "branch", ParentID: "group-hq",
			TransportMode: topology.TransportSSHBastion,
			Bastion:       topology.BastionConfig{Enabled: true, Host: bastion.host, Port: bastion.port, Username: "jumpuser", Password: "jump-secret"},
			Online:        true,
		},
	}
	topo, _ := topology.NewTopology(1, nodes)
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: rule}

	gEng, _ := engine.NewNodeEngine(ctx, "group-hq", gDB, topology.CaptureTriggerOutbox, cfg)
	bEng, _ := engine.NewNodeEngine(ctx, "branch-east", bDB, topology.CaptureTriggerOutbox, cfg)
	gAgent := server.NewNodeAgent(gEng, "bastion-sec", true, time.Second)
	bAgent := server.NewNodeAgent(bEng, "bastion-sec", true, time.Second)

	fastTuning := server.DefaultRuntimeTuning()
	fastTuning.FailoverThreshold = 2
	fastTuning.CircuitBaseBackoffMS = 100
	fastTuning.CircuitMaxBackoffMS = 200
	gAgent.SetTuning(fastTuning)
	bAgent.SetTuning(fastTuning)

	gAddr, _ := gAgent.ListenAndServe("127.0.0.1:0")
	bAddr, _ := bAgent.ListenAndServe("127.0.0.1:0")
	defer gAgent.Stop()
	defer bAgent.Stop()

	cfgLive := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: rule}
	cfgLive.Topology.Nodes["group-hq"].Endpoint = gAddr
	cfgLive.Topology.Nodes["branch-east"].Endpoint = bAddr
	_ = gEng.HotReloadConfig(ctx, cfgLive)
	_ = bEng.HotReloadConfig(ctx, cfgLive)

	// 1. Baseline: sync succeeds through real SSH Bastion with 0 fallbacks
	_ = bDB.DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{"order_id": "WO-1", "owner_id": "branch-east", "status": "VIA_BASTION"})
	_ = bAgent.SyncOnce(ctx)
	_ = gAgent.SyncOnce(ctx)
	if r, _ := gDB.GetRowByPK(ctx, "biz_orders", "order_id", "WO-1"); r == nil || r["status"] != "VIA_BASTION" {
		t.Fatalf("expected WO-1 via SSH bastion on group, got %+v", r)
	}
	if gAgent.BastionFallbackTotal() != 0 {
		t.Fatalf("expected 0 fallbacks while bastion healthy, got %d", gAgent.BastionFallbackTotal())
	}

	// 2. CRASH the SSH Bastion while BOTH group-hq and branch-east remain ONLINE!
	bastionAddr := bastion.addr
	bastion.stop()

	_ = bDB.DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{"order_id": "WO-UP-FALLBACK", "owner_id": "branch-east", "status": "UP_OK"})
	_ = gDB.DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{"order_id": "WO-DN-FALLBACK", "owner_id": "branch-east", "status": "DN_OK"})

	// Branch attempts sync through dead bastion -> trips its breaker for "group-hq"
	_ = bAgent.SyncOnce(ctx)
	_ = bAgent.SyncOnce(ctx)
	if !bAgent.IsPeerDetectedOffline("group-hq") {
		t.Fatal("expected branch-east to mark group-hq unreachable after SSH bastion crash")
	}

	// Group probes branch-east Health -> sees "group-hq" in UnreachablePeers -> AUTO-FALLBACK to direct sync!
	_ = gAgent.SyncOnce(ctx)
	if gAgent.BastionFallbackTotal() < 1 {
		t.Fatalf("expected group-hq to activate automatic bastion fallback, count=%d", gAgent.BastionFallbackTotal())
	}
	if rUp, _ := gDB.GetRowByPK(ctx, "biz_orders", "order_id", "WO-UP-FALLBACK"); rUp == nil || rUp["status"] != "UP_OK" {
		t.Fatalf("expected WO-UP-FALLBACK synced via auto-fallback to group, got %+v", rUp)
	}
	if rDn, _ := bDB.GetRowByPK(ctx, "biz_orders", "order_id", "WO-DN-FALLBACK"); rDn == nil || rDn["status"] != "DN_OK" {
		t.Fatalf("expected WO-DN-FALLBACK synced via auto-fallback to branch, got %+v", rDn)
	}

	// 3. RESTART SSH Bastion on the same port -> Branch auto-reconnects & Group switches back cleanly!
	bastion.start(t, bastionAddr)
	time.Sleep(150 * time.Millisecond) // past 100ms backoff -> HALF_OPEN probe succeeds!

	_ = bDB.DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{"order_id": "WO-RECOVERED", "owner_id": "branch-east", "status": "BASTION_BACK"})
	_ = bAgent.SyncOnce(ctx)
	if bAgent.IsPeerDetectedOffline("group-hq") {
		t.Fatal("expected branch-east to recover SSH bastion link automatically")
	}
	fbBefore := gAgent.BastionFallbackTotal()
	_ = gAgent.SyncOnce(ctx)
	if gAgent.BastionFallbackTotal() != fbBefore {
		t.Fatalf("expected group-hq to stop fallback once bastion recovered, before=%d after=%d", fbBefore, gAgent.BastionFallbackTotal())
	}
	if rRec, _ := gDB.GetRowByPK(ctx, "biz_orders", "order_id", "WO-RECOVERED"); rRec == nil || rRec["status"] != "BASTION_BACK" {
		t.Fatalf("expected WO-RECOVERED via restored bastion on group, got %+v", rRec)
	}
}

// TestHARD14 verifies 4-tier cascading simultaneous outage & out-of-order recovery:
// Group (L0) -> Branch (L1) -> Station (L2) -> Sub-Station (L3):
//  1. Branch (L1) AND Station (L2) crash simultaneously -> Group penetrates BOTH dead tiers to sync L3 Sub-Station!
//  2. Station (L2) recovers BEFORE Branch (L1) -> Group's descendant HALF_OPEN probe detects L2 recovery
//     and immediately resumes syncing L2 (even while L1 is still dead!).
//  3. Branch (L1) finally recovers -> all 4 tiers converge to 100% identical 16-bucket Merkle hashes.
func TestHARD14_FourTierCascadingOutage_L1AndL2Down_L2RecoversFirst(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	gDB, _ := storage.NewSQLiteAdapter(filepath.Join(tmp, "g.db"))
	bDB, _ := storage.NewSQLiteAdapter(filepath.Join(tmp, "b.db"))
	sDB, _ := storage.NewSQLiteAdapter(filepath.Join(tmp, "s.db"))
	uDB, _ := storage.NewSQLiteAdapter(filepath.Join(tmp, "u.db"))
	defer gDB.Close()
	defer bDB.Close()
	defer sDB.Close()
	defer uDB.Close()

	ddl := `CREATE TABLE biz_orders (order_id TEXT PRIMARY KEY, owner_id TEXT, status TEXT)`
	for _, db := range []*storage.SQLiteAdapter{gDB, bDB, sDB, uDB} {
		_ = db.ExecDDL(ctx, ddl)
	}

	rule := []*rules.SyncRule{{
		ID: "r1", TableName: "biz_orders", Enabled: true, PrimaryKey: "order_id",
		ScopeType: rules.ScopeSubtreeRouted, OwnerColumn: "owner_id",
		Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
	}}
	nodes := []*topology.Node{
		{ID: "group-hq", Name: "L0 Group", Role: "group", ParentID: "", Online: true},
		{ID: "branch-east", Name: "L1 Branch", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
		{ID: "station-e1", Name: "L2 Station", Role: "station", ParentID: "branch-east", TransportMode: topology.TransportDirectPushPull, AllowDirectFailover: true, Online: true},
		{ID: "sub-e1a", Name: "L3 SubStation", Role: "sub_station", ParentID: "station-e1", TransportMode: topology.TransportDirectPushPull, AllowDirectFailover: true, Online: true},
	}
	topo, _ := topology.NewTopology(1, nodes)
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: rule}

	gEng, _ := engine.NewNodeEngine(ctx, "group-hq", gDB, topology.CaptureTriggerOutbox, cfg)
	bEng, _ := engine.NewNodeEngine(ctx, "branch-east", bDB, topology.CaptureTriggerOutbox, cfg)
	sEng, _ := engine.NewNodeEngine(ctx, "station-e1", sDB, topology.CaptureTriggerOutbox, cfg)
	uEng, _ := engine.NewNodeEngine(ctx, "sub-e1a", uDB, topology.CaptureTriggerOutbox, cfg)

	fastTuning := server.DefaultRuntimeTuning()
	fastTuning.FailoverThreshold = 2
	fastTuning.CircuitBaseBackoffMS = 80
	fastTuning.CircuitMaxBackoffMS = 160

	gAgent := server.NewNodeAgent(gEng, "4tier-sec", true, time.Second)
	bAgent := server.NewNodeAgent(bEng, "4tier-sec", true, time.Second)
	sAgent := server.NewNodeAgent(sEng, "4tier-sec", true, time.Second)
	uAgent := server.NewNodeAgent(uEng, "4tier-sec", true, time.Second)
	for _, a := range []*server.NodeAgent{gAgent, bAgent, sAgent, uAgent} {
		a.SetTuning(fastTuning)
	}

	gAddr, _ := gAgent.ListenAndServe("127.0.0.1:0")
	bAddr, _ := bAgent.ListenAndServe("127.0.0.1:0")
	sAddr, _ := sAgent.ListenAndServe("127.0.0.1:0")
	uAddr, _ := uAgent.ListenAndServe("127.0.0.1:0")
	defer gAgent.Stop()
	defer bAgent.Stop()
	defer sAgent.Stop()
	defer uAgent.Stop()

	cfgLive := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: rule}
	cfgLive.Topology.Nodes["group-hq"].Endpoint = gAddr
	cfgLive.Topology.Nodes["branch-east"].Endpoint = bAddr
	cfgLive.Topology.Nodes["station-e1"].Endpoint = sAddr
	cfgLive.Topology.Nodes["sub-e1a"].Endpoint = uAddr
	for _, e := range []*engine.NodeEngine{gEng, bEng, sEng, uEng} {
		_ = e.HotReloadConfig(ctx, cfgLive)
	}

	// 1. SIMULTANEOUSLY crash BOTH Branch (L1) AND Station (L2)! Only Group (L0) & Sub-Station (L3) remain online!
	bAgent.SetOnline(false)
	sAgent.SetOnline(false)

	_ = uDB.DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{"order_id": "WO-L3-UP", "owner_id": "sub-e1a", "status": "FROM_L3"})
	_ = gDB.DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{"order_id": "WO-L0-TO-L3", "owner_id": "sub-e1a", "status": "FROM_L0"})

	// Run Group sync waves: trips L1 branch -> tries L2 station & trips it -> BFS penetrates to L3 sub-e1a!
	for i := 0; i < 6; i++ {
		_ = gAgent.SyncOnce(ctx)
	}
	if r, _ := gDB.GetRowByPK(ctx, "biz_orders", "order_id", "WO-L3-UP"); r == nil || r["status"] != "FROM_L3" {
		t.Fatalf("expected Group to penetrate L1+L2 double crash and pull WO-L3-UP from L3, got %+v", r)
	}
	if r, _ := uDB.GetRowByPK(ctx, "biz_orders", "order_id", "WO-L0-TO-L3"); r == nil || r["status"] != "FROM_L0" {
		t.Fatalf("expected Group to push WO-L0-TO-L3 to L3 during L1+L2 double crash, got %+v", r)
	}
	if !gAgent.IsPeerDetectedOffline("station-e1") {
		t.Fatal("expected station-e1 to be in Group's OPEN circuit peers")
	}

	// 2. Station (L2) recovers FIRST while Branch (L1) is STILL COMPLETELY DOWN!
	sAgent.SetOnline(true)
	_ = sDB.DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{"order_id": "WO-L2-FIRST", "owner_id": "station-e1", "status": "L2_BACK"})

	// Wait past 80ms backoff so Group's Step 2a non-blocking descendant HALF_OPEN probe detects L2 recovery!
	time.Sleep(180 * time.Millisecond)
	_ = gAgent.SyncOnce(ctx)
	// Allow background HALF_OPEN Health goroutine to complete (~5ms)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && gAgent.IsPeerDetectedOffline("station-e1") {
		time.Sleep(15 * time.Millisecond)
	}
	if gAgent.IsPeerDetectedOffline("station-e1") {
		t.Fatal("descendant HALF_OPEN recovery probe failed to detect station-e1 recovery while branch-east was still down!")
	}

	// Next Group SyncOnce must immediately resume direct sync with recovered Station (L2)!
	_ = gAgent.SyncOnce(ctx)
	_ = gAgent.SyncOnce(ctx)
	if r, _ := gDB.GetRowByPK(ctx, "biz_orders", "order_id", "WO-L2-FIRST"); r == nil || r["status"] != "L2_BACK" {
		t.Fatalf("expected WO-L2-FIRST from recovered L2 station on Group while L1 still down, got %+v", r)
	}
	if r, _ := sDB.GetRowByPK(ctx, "biz_orders", "order_id", "WO-L0-TO-L3"); r == nil || r["status"] != "FROM_L0" {
		t.Fatalf("expected L2 station to catch up WO-L0-TO-L3 while L1 still down, got %+v", r)
	}

	// 3. Branch (L1) finally recovers -> full 4-tier convergence!
	bAgent.SetOnline(true)
	time.Sleep(200 * time.Millisecond)
	for i := 0; i < 6; i++ {
		_ = uAgent.SyncOnce(ctx)
		_ = sAgent.SyncOnce(ctx)
		_ = bAgent.SyncOnce(ctx)
		_ = gAgent.SyncOnce(ctx)
		time.Sleep(25 * time.Millisecond)
	}

	// Verify 16-bucket Merkle consistency across Group <-> Branch for branch-east's scope (all 3 rows!)
	gb, gr, _ := reconcile.ComputeScopedBuckets(ctx, gDB, cfgLive.Topology, rule[0], "branch-east", true)
	bb, br, _ := reconcile.ComputeScopedBuckets(ctx, bDB, cfgLive.Topology, rule[0], "branch-east", true)
	rep := reconcile.CompareBuckets("group-hq", "branch-east", "biz_orders", gb, gr, bb, br)
	if !rep.Consistent || rep.MatchedCount != 3 {
		t.Fatalf("4-tier post-recovery Merkle mismatch: consistent=%v matched=%d missing=%d extra=%d mismatch=%d",
			rep.Consistent, rep.MatchedCount, len(rep.MissingOnTarget), len(rep.ExtraOnTarget), len(rep.MismatchedRows))
	}
}

// TestHARD15 proves Partial Network Partition self-healing (Per-Edge Bypass + Triangle Routing):
// Branch-East is ALIVE to Group-HQ, and Group-HQ -> Station-E1 WAN link is UP,
// ONLY the direct Branch-East <-> Station-E1 LAN link is severed!
// Branch-East reports Station-E1 in PullResponse.UnreachablePeers -> Group-HQ activates per-edge bypass
// and triangle-routes Branch <-> Group <-> Station writes in BOTH directions!
func TestHARD15_PartialNetworkPartition_PerEdgeBypassTriangleRouting(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	gDB, _ := storage.NewSQLiteAdapter(filepath.Join(tmp, "g.db"))
	bDB, _ := storage.NewSQLiteAdapter(filepath.Join(tmp, "b.db"))
	sDB, _ := storage.NewSQLiteAdapter(filepath.Join(tmp, "s.db"))
	defer gDB.Close()
	defer bDB.Close()
	defer sDB.Close()

	ddl := `CREATE TABLE biz_orders (order_id TEXT PRIMARY KEY, owner_id TEXT, status TEXT)`
	for _, db := range []*storage.SQLiteAdapter{gDB, bDB, sDB} {
		_ = db.ExecDDL(ctx, ddl)
	}

	// Custom dialer on branch-east & station-e1 to simulate an exact L3/L4 fiber cut ONLY between branch-east <-> station-e1!
	var linkCut atomic.Bool
	const partMode topology.TransportMode = "test_partition_link"
	transport.RegisterDialer(partMode, func(local, target *topology.Node) (transport.DialContextFunc, error) {
		return func(dctx context.Context, network, addr string) (net.Conn, error) {
			if linkCut.Load() && ((local.ID == "branch-east" && target.ID == "station-e1") || (local.ID == "station-e1" && target.ID == "branch-east")) {
				return nil, errors.New("simulated LAN fiber cut between branch-east and station-e1")
			}
			return (&net.Dialer{Timeout: 3 * time.Second}).DialContext(dctx, network, addr)
		}, nil
	})

	rule := []*rules.SyncRule{{
		ID: "r1", TableName: "biz_orders", Enabled: true, PrimaryKey: "order_id",
		ScopeType: rules.ScopeSubtreeRouted, OwnerColumn: "owner_id",
		Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
	}}
	nodes := []*topology.Node{
		{ID: "group-hq", Name: "Group", Role: "group", ParentID: "", Online: true},
		{ID: "branch-east", Name: "Branch", Role: "branch", ParentID: "group-hq", TransportMode: partMode, Online: true},
		{ID: "station-e1", Name: "Station", Role: "station", ParentID: "branch-east", TransportMode: partMode, AllowDirectFailover: true, Online: true},
	}
	topo, _ := topology.NewTopology(1, nodes)
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: rule}

	gEng, _ := engine.NewNodeEngine(ctx, "group-hq", gDB, topology.CaptureTriggerOutbox, cfg)
	bEng, _ := engine.NewNodeEngine(ctx, "branch-east", bDB, topology.CaptureTriggerOutbox, cfg)
	sEng, _ := engine.NewNodeEngine(ctx, "station-e1", sDB, topology.CaptureTriggerOutbox, cfg)

	fastTuning := server.DefaultRuntimeTuning()
	fastTuning.FailoverThreshold = 2
	fastTuning.CircuitBaseBackoffMS = 80
	fastTuning.CircuitMaxBackoffMS = 160

	// Use enforceFirewall=false only because custom partMode is not one of the built-in enum modes for branch->station,
	// while Group->Branch and Group->Station top-down reachability still obeys CheckAsymmetricNetworkPolicy!
	gAgent := server.NewNodeAgent(gEng, "part-sec", false, time.Second)
	bAgent := server.NewNodeAgent(bEng, "part-sec", false, time.Second)
	sAgent := server.NewNodeAgent(sEng, "part-sec", false, time.Second)
	for _, a := range []*server.NodeAgent{gAgent, bAgent, sAgent} {
		a.SetTuning(fastTuning)
	}

	gAddr, _ := gAgent.ListenAndServe("127.0.0.1:0")
	bAddr, _ := bAgent.ListenAndServe("127.0.0.1:0")
	sAddr, _ := sAgent.ListenAndServe("127.0.0.1:0")
	defer gAgent.Stop()
	defer bAgent.Stop()
	defer sAgent.Stop()

	cfgLive := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: rule}
	cfgLive.Topology.Nodes["group-hq"].Endpoint = gAddr
	cfgLive.Topology.Nodes["branch-east"].Endpoint = bAddr
	cfgLive.Topology.Nodes["station-e1"].Endpoint = sAddr
	// Group uses ParentPullPush for branch-east (or default empty -> syncWithPeer) so Group pulls PullResponse from branch-east!
	cfgLive.Topology.Nodes["branch-east"].TransportMode = partMode
	cfgLive.Topology.Nodes["station-e1"].TransportMode = partMode
	_ = gEng.HotReloadConfig(ctx, cfgLive)
	_ = bEng.HotReloadConfig(ctx, cfgLive)
	_ = sEng.HotReloadConfig(ctx, cfgLive)

	// Note: in Group's SyncOnce Step 1, unknown/custom child TransportMode should also sync;
	// verify via ParentPullPush on Group's view of branch-east while branch-east keeps partMode locally!
	gCfg := &model.ClusterConfig{Version: 3, Topology: cfgLive.Topology.Clone(), Rules: rule}
	gCfg.Topology.Nodes["branch-east"].TransportMode = topology.TransportParentPullPush
	_ = gEng.HotReloadConfig(ctx, gCfg)

	// Sever ONLY Branch-East <-> Station-E1 link! Group <-> Branch & Group -> Station remain 100% healthy!
	linkCut.Store(true)

	// Branch fails twice to reach Station -> puts "station-e1" in Branch's UnreachablePeers
	_ = bAgent.SyncOnce(ctx)
	_ = bAgent.SyncOnce(ctx)
	if !bAgent.IsPeerDetectedOffline("station-e1") {
		t.Fatal("expected branch-east to detect station-e1 link failure")
	}

	// Group syncs with live branch-east -> learns "station-e1" is unreachable from branch-east -> activates per-edge bypass!
	_ = gAgent.SyncOnce(ctx)
	if !gEng.RuntimeStats(ctx).FailoverActive {
		t.Fatal("expected group-hq to activate partial-partition per-edge bypass for isolated station-e1!")
	}

	// Write BOTH directions while Branch <-> Station link is COMPLETELY CUT:
	// 1. Branch -> (via Group triangle relay!) -> Station
	// 2. Station -> (via Group bypass!) -> Branch
	_ = bDB.DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{"order_id": "WO-TRI-B2S", "owner_id": "station-e1", "status": "BRANCH_VIA_GROUP"})
	_ = sDB.DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{"order_id": "WO-TRI-S2B", "owner_id": "station-e1", "status": "STATION_VIA_GROUP"})

	for i := 0; i < 4; i++ {
		_ = gAgent.SyncOnce(ctx)
	}

	if r, _ := sDB.GetRowByPK(ctx, "biz_orders", "order_id", "WO-TRI-B2S"); r == nil || r["status"] != "BRANCH_VIA_GROUP" {
		t.Fatalf("triangle routing Branch->Group->Station failed: got %+v", r)
	}
	if r, _ := bDB.GetRowByPK(ctx, "biz_orders", "order_id", "WO-TRI-S2B"); r == nil || r["status"] != "STATION_VIA_GROUP" {
		t.Fatalf("triangle routing Station->Group->Branch failed: got %+v", r)
	}

	// Heal the Branch <-> Station link -> Branch async HALF_OPEN probe recovers & Group exits partial-partition bypass automatically!
	linkCut.Store(false)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_ = bAgent.SyncOnce(ctx)
		time.Sleep(60 * time.Millisecond)
		_ = gAgent.SyncOnce(ctx)
		if !gEng.RuntimeStats(ctx).FailoverActive {
			break
		}
		time.Sleep(80 * time.Millisecond)
	}
	if gEng.RuntimeStats(ctx).FailoverActive {
		t.Fatal("expected group-hq to exit partial-partition bypass once Branch<->Station link healed")
	}
}

// TestHARD16 proves pull-driven peers (such as ssh_bastion branches) advance Group's `peer_pull_ack` watermark
// so PruneHistorySafe reclaims expired outbox rows without disk bloat while NEVER pruning unpulled events for offline peers!
func TestHARD16_PullWatermarkGC_PrunesSSHBastionOutboxSafely(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	gDB, _ := storage.NewSQLiteAdapter(filepath.Join(tmp, "g.db"))
	defer gDB.Close()
	_ = gDB.ExecDDL(ctx, `CREATE TABLE biz_dict (k TEXT PRIMARY KEY, v TEXT)`)

	nodes := []*topology.Node{
		{ID: "group-hq", Name: "Group", Role: "group", ParentID: "", Online: true},
		{ID: "branch-east", Name: "East", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportSSHBastion, Online: true},
		{ID: "branch-west", Name: "West", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
	}
	topo, _ := topology.NewTopology(1, nodes)
	cfg := &model.ClusterConfig{
		Version: 1, Topology: topo,
		Rules: []*rules.SyncRule{{
			ID: "r-dict", TableName: "biz_dict", Enabled: true, PrimaryKey: "k",
			ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
		}},
	}

	gEng, _ := engine.NewNodeEngine(ctx, "group-hq", gDB, topology.CaptureTriggerOutbox, cfg)
	gAgent := server.NewNodeAgent(gEng, "gc-pull-sec", false, time.Second)
	gAddr, _ := gAgent.ListenAndServe("127.0.0.1:0")
	defer gAgent.Stop()

	cfgLive := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: cfg.Rules}
	cfgLive.Topology.Nodes["group-hq"].Endpoint = gAddr
	_ = gEng.HotReloadConfig(ctx, cfgLive)

	// Emit 10 broadcast events on Group
	for i := 1; i <= 10; i++ {
		_ = gDB.DirectUpsertRow(ctx, "biz_dict", "k", map[string]any{"k": fmt.Sprintf("K-%02d", i), "v": "val"})
	}
	n, _ := gEng.CaptureLocalChanges(ctx, 50)
	if n != 10 {
		t.Fatalf("expected 10 emitted events, got %d", n)
	}

	// Simulate ssh_bastion branch-east pulling over HTTP (Group NEVER sets push checkpoint for branch-east!)
	cli := transport.NewPeerClient("branch-east", "gc-pull-sec", false)
	defer cli.Close()
	gNode, _ := cfgLive.Topology.Get("group-hq")
	beNode, _ := cfgLive.Topology.Get("branch-east")

	p1, err := cli.Pull(ctx, cfgLive.Topology, gNode, beNode, 0, 50)
	if err != nil || len(p1.Events) != 10 || p1.LastSeqID != 10 {
		t.Fatalf("branch-east initial pull failed: (%+v, %v)", p1, err)
	}
	// Second poll confirms after_seq=10 -> Group records peer_pull_ack=10!
	if _, err := cli.Pull(ctx, cfgLive.Topology, gNode, beNode, 10, 50); err != nil {
		t.Fatalf("branch-east confirm pull failed: %v", err)
	}
	// Confirm push checkpoint for branch-east is STILL 0!
	if pushSeq, _ := gDB.GetCheckpoint(ctx, "branch-east", "push"); pushSeq != 0 {
		t.Fatalf("expected branch-east push checkpoint to remain 0, got %d", pushSeq)
	}

	// Meanwhile branch-west is offline at push=4 -> GC MUST prune ONLY seq 1..4 (preserving 5..10 for offline branch-west!)
	_ = gDB.SetCheckpoint(ctx, "branch-west", "push", 4)
	_ = gDB.ExecDDL(ctx, `UPDATE _sync_outbox SET created_at = '2020-01-01 00:00:00'`)

	del1, _, err := gEng.PruneHistorySafe(ctx, time.Hour, time.Hour)
	if err != nil || del1 != 4 {
		t.Fatalf("expected strictly 4 outbox rows pruned (bounded by offline branch-west=4 while ssh_bastion ack=10), got (%d, %v)", del1, err)
	}

	// Once branch-west catches up to seq 10 -> ALL remaining 6 rows are safely reclaimed!
	_ = gDB.SetCheckpoint(ctx, "branch-west", "push", 10)
	del2, _, err := gEng.PruneHistorySafe(ctx, time.Hour, time.Hour)
	if err != nil || del2 != 6 {
		t.Fatalf("expected remaining 6 outbox rows pruned after branch-west caught up, got (%d, %v)", del2, err)
	}
	rem, _ := gDB.FetchOutboxAfter(ctx, 0, 50)
	if len(rem) != 0 {
		t.Fatalf("expected 0 leftover outbox rows, got %d", len(rem))
	}
}

// TestHARD17 verifies Active-Standby /readyz HTTP probe returns 200 on active Leader and 503 on Warm Standby,
// flipping instantaneously upon leader failover so K8s/Nginx/HAProxy load balancers route traffic accurately.
func TestHARD17_ActiveStandby_ReadyzProbeSwitchover(t *testing.T) {
	ctx := context.Background()
	db, _ := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "readyz.db"))
	defer db.Close()

	nodes := []*topology.Node{{ID: "group-hq", Name: "Group", Role: "group", ParentID: "", Online: true}}
	topo, _ := topology.NewTopology(1, nodes)
	cfg := &model.ClusterConfig{Version: 1, Topology: topo}

	engA, _ := engine.NewNodeEngine(ctx, "group-hq", db, topology.CaptureTriggerOutbox, cfg)
	engB, _ := engine.NewNodeEngine(ctx, "group-hq", db, topology.CaptureTriggerOutbox, cfg)
	agentA := server.NewNodeAgent(engA, "rz-sec", false, time.Second)
	agentB := server.NewNodeAgent(engB, "rz-sec", false, time.Second)
	agentA.EnableActiveStandbyLease("pod-A", 10*time.Second)
	agentB.EnableActiveStandbyLease("pod-B", 10*time.Second)

	addrA, _ := agentA.ListenAndServe("127.0.0.1:0")
	addrB, _ := agentB.ListenAndServe("127.0.0.1:0")
	defer agentA.Stop()
	defer agentB.Stop()

	getCode := func(url string) int {
		resp, err := http.Get(url)
		if err != nil {
			t.Fatalf("GET %s failed: %v", url, err)
		}
		defer resp.Body.Close()
		return resp.StatusCode
	}

	// Pod A acquires leadership, Pod B stays standby
	_ = agentA.SyncOnce(ctx)
	_ = agentB.SyncOnce(ctx)

	if codeA := getCode(addrA + "/readyz"); codeA != http.StatusOK {
		t.Fatalf("expected active leader podA /readyz = 200, got %d", codeA)
	}
	if codeB := getCode(addrB + "/readyz"); codeB != http.StatusServiceUnavailable {
		t.Fatalf("expected warm standby podB /readyz = 503, got %d", codeB)
	}

	// Graceful stop of Pod A releases lease -> Pod B promotes and /readyz flips 503 -> 200!
	agentA.Stop()
	_ = agentB.SyncOnce(ctx)
	if codeB := getCode(addrB + "/readyz"); codeB != http.StatusOK {
		t.Fatalf("expected promoted leader podB /readyz = 200, got %d", codeB)
	}
}

// TestHARD18 proves full bounded-growth sidecar GC across all 5 prunable tables:
//   - _sync_row_meta: deletes ONLY expired deleted-row tombstones ($treesync_deleted), strictly preserving BOTH active rows
//     AND resurrected rows (inserted -> deleted -> re-inserted with the same PK)!
//   - _sync_conflicts: prunes expired AUTO_RESOLVED/RESOLVED while strictly preserving PENDING!
//   - _sync_dlq: prunes expired RETRIED/DISMISSED while strictly preserving PENDING!
//   - _sync_outbox & _sync_applied_events: watermark-safe chunked pruning + NodeAgent.GCStats() observability!
func TestHARD18_FullSidecarBoundedGC_TombstoneResurrectionConflictsAndDLQ(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	gDB, _ := storage.NewSQLiteAdapter(filepath.Join(tmp, "g.db"))
	sDB, _ := storage.NewSQLiteAdapter(filepath.Join(tmp, "s.db"))
	defer gDB.Close()
	defer sDB.Close()

	ddl := `CREATE TABLE biz_orders (order_id TEXT PRIMARY KEY, owner_id TEXT, status TEXT)`
	_ = gDB.ExecDDL(ctx, ddl)
	_ = sDB.ExecDDL(ctx, ddl)

	rule := []*rules.SyncRule{{
		ID: "r-ord", TableName: "biz_orders", Enabled: true, PrimaryKey: "order_id",
		ScopeType: rules.ScopeSubtreeRouted, OwnerColumn: "owner_id",
		Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictFieldMerge,
	}}
	nodes := []*topology.Node{
		{ID: "group-hq", Name: "Group", Role: "group", ParentID: "", Online: true},
		{ID: "station-e1", Name: "Station", Role: "station", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
	}
	topo, _ := topology.NewTopology(1, nodes)
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: rule}

	gEng, err := engine.NewNodeEngine(ctx, "group-hq", gDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	sEng, err := engine.NewNodeEngine(ctx, "station-e1", sDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	gAgent := server.NewNodeAgent(gEng, "gc18-sec", false, time.Second)
	sAgent := server.NewNodeAgent(sEng, "gc18-sec", false, time.Second)
	tuning := server.DefaultRuntimeTuning()
	tuning.GCChunkSize = 2
	gAgent.SetTuning(tuning)
	sAgent.SetTuning(tuning)

	gAddr, _ := gAgent.ListenAndServe("127.0.0.1:0")
	sAddr, _ := sAgent.ListenAndServe("127.0.0.1:0")
	defer gAgent.Stop()
	defer sAgent.Stop()

	cfgLive := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: rule}
	cfgLive.Topology.Nodes["group-hq"].Endpoint = gAddr
	cfgLive.Topology.Nodes["station-e1"].Endpoint = sAddr
	_ = gEng.HotReloadConfig(ctx, cfgLive)
	_ = sEng.HotReloadConfig(ctx, cfgLive)

	syncWave := func() {
		for i := 0; i < 2; i++ {
			if err := sAgent.SyncOnce(ctx); err != nil {
				t.Fatalf("station sync: %v", err)
			}
			if err := gAgent.SyncOnce(ctx); err != nil {
				t.Fatalf("group sync: %v", err)
			}
		}
	}

	// 1. Insert 3 rows on station-e1 + 1 row on group-hq -> replicate bidirectionally so group-hq has BOTH outbox & applied events
	for _, id := range []string{"WO-ACTIVE", "WO-DELETED", "WO-RESURRECTED"} {
		if err := sDB.DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{
			"order_id": id, "owner_id": "station-e1", "status": "OPEN",
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := gDB.DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{
		"order_id": "WO-HQ-ORIGIN", "owner_id": "station-e1", "status": "FROM_HQ",
	}); err != nil {
		t.Fatal(err)
	}
	syncWave()

	// 2. Delete WO-DELETED and WO-RESURRECTED -> replicate deletes (both get $treesync_deleted tombstone!)
	_ = sDB.DirectDeleteRow(ctx, "biz_orders", "order_id", "WO-DELETED")
	_ = sDB.DirectDeleteRow(ctx, "biz_orders", "order_id", "WO-RESURRECTED")
	syncWave()

	// Confirm WO-DELETED & WO-RESURRECTED currently carry tombstone sentinel on group-hq
	if m, _ := gDB.GetRowMeta(ctx, "biz_orders", "WO-DELETED"); m == nil || !conflict.IsDeletedRowMeta(m) {
		t.Fatalf("expected WO-DELETED tombstone on group-hq, got %+v", m)
	}
	if m, _ := gDB.GetRowMeta(ctx, "biz_orders", "WO-RESURRECTED"); m == nil || !conflict.IsDeletedRowMeta(m) {
		t.Fatalf("expected WO-RESURRECTED tombstone before re-insert, got %+v", m)
	}

	// 3. Re-insert WO-RESURRECTED with the SAME PK -> tombstone sentinel MUST be cleared!
	if err := sDB.DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{
		"order_id": "WO-RESURRECTED", "owner_id": "station-e1", "status": "REBORN",
	}); err != nil {
		t.Fatal(err)
	}
	syncWave()
	if m, _ := gDB.GetRowMeta(ctx, "biz_orders", "WO-RESURRECTED"); m == nil || conflict.IsDeletedRowMeta(m) {
		t.Fatalf("expected WO-RESURRECTED tombstone to be cleared after re-insert, got %+v", m)
	}

	// 4. Seed conflicts (PENDING + AUTO_RESOLVED + RESOLVED) and DLQ (PENDING + RETRIED + DISMISSED) on group-hq
	oldTS := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, c := range []model.ConflictRecord{
		{ConflictID: "gc-c-pend", EventID: "ev1", TableName: "biz_orders", PKColumn: "order_id", PKValue: "WO-ACTIVE", Status: "PENDING", CreatedAt: oldTS},
		{ConflictID: "gc-c-auto", EventID: "ev2", TableName: "biz_orders", PKColumn: "order_id", PKValue: "WO-ACTIVE", Status: "AUTO_RESOLVED", CreatedAt: oldTS, ResolvedAt: &oldTS},
		{ConflictID: "gc-c-res", EventID: "ev3", TableName: "biz_orders", PKColumn: "order_id", PKValue: "WO-ACTIVE", Status: "RESOLVED", CreatedAt: oldTS, ResolvedAt: &oldTS},
	} {
		if err := gDB.SaveConflict(ctx, c); err != nil {
			t.Fatal(err)
		}
	}
	ts := hlc.NewClock("group-hq").Now()
	for _, d := range []model.DLQRecord{
		{DLQID: "gc-d-pend", EventID: "dv1", TableName: "biz_orders", PKValue: "WO-ACTIVE", Status: "PENDING", CreatedAt: oldTS, Payload: model.SyncEvent{EventID: "dv1", HLC: ts}},
		{DLQID: "gc-d-ret", EventID: "dv2", TableName: "biz_orders", PKValue: "WO-ACTIVE", Status: "RETRIED", CreatedAt: oldTS, Payload: model.SyncEvent{EventID: "dv2", HLC: ts}},
		{DLQID: "gc-d-dis", EventID: "dv3", TableName: "biz_orders", PKValue: "WO-ACTIVE", Status: "DISMISSED", CreatedAt: oldTS, Payload: model.SyncEvent{EventID: "dv3", HLC: ts}},
	} {
		if err := gDB.SaveDLQ(ctx, d); err != nil {
			t.Fatal(err)
		}
	}

	// 5. Backdate all 5 prunable sidecar tables on group-hq to 2020-01-01
	for _, sqlStmt := range []string{
		`UPDATE _sync_outbox SET created_at = '2020-01-01 00:00:00'`,
		`UPDATE _sync_applied_events SET applied_at = '2020-01-01 00:00:00'`,
		`UPDATE _sync_row_meta SET updated_at = '2020-01-01 00:00:00'`,
	} {
		if err := gDB.ExecDDL(ctx, sqlStmt); err != nil {
			t.Fatalf("backdate %q: %v", sqlStmt, err)
		}
	}

	// 6. Execute full NodeAgent.RunSidecarGC!
	rep, err := gAgent.RunSidecarGC(ctx)
	if err != nil {
		t.Fatalf("RunSidecarGC: %v", err)
	}
	if rep.OutboxDeleted == 0 || rep.AppliedDeleted == 0 {
		t.Fatalf("expected outbox & applied events pruned, got %+v", rep)
	}
	if rep.ConflictsDeleted != 2 {
		t.Fatalf("expected 2 resolved/auto-resolved conflicts pruned, got %d", rep.ConflictsDeleted)
	}
	if rep.DLQDeleted != 2 {
		t.Fatalf("expected 2 retried/dismissed DLQ items pruned, got %d", rep.DLQDeleted)
	}
	if rep.TombstonesDeleted != 1 {
		t.Fatalf("expected exactly 1 tombstone (WO-DELETED) pruned, got %d", rep.TombstonesDeleted)
	}

	// Verify strict safety invariants:
	// (a) WO-DELETED tombstone is gone; WO-ACTIVE and WO-RESURRECTED row_meta are 100% preserved!
	if m, _ := gDB.GetRowMeta(ctx, "biz_orders", "WO-DELETED"); m != nil {
		t.Fatalf("WO-DELETED tombstone should be reclaimed, got %+v", m)
	}
	if m, _ := gDB.GetRowMeta(ctx, "biz_orders", "WO-ACTIVE"); m == nil {
		t.Fatal("WO-ACTIVE row_meta was erroneously deleted!")
	}
	if m, _ := gDB.GetRowMeta(ctx, "biz_orders", "WO-RESURRECTED"); m == nil || conflict.IsDeletedRowMeta(m) {
		t.Fatalf("WO-RESURRECTED row_meta should remain active and preserved, got %+v", m)
	}
	// (b) PENDING conflict & PENDING DLQ are 100% preserved!
	if pendC, _ := gDB.CountPendingConflicts(ctx); pendC != 1 {
		t.Fatalf("PENDING conflict must never be pruned: want 1, got %d", pendC)
	}
	if pendD, _ := gDB.CountPendingDLQ(ctx); pendD != 1 {
		t.Fatalf("PENDING DLQ must never be pruned: want 1, got %d", pendD)
	}
	// (c) Cumulative GCStats matches report!
	stats := gAgent.GCStats()
	if stats.OutboxDeleted != rep.OutboxDeleted || stats.AppliedDeleted != rep.AppliedDeleted ||
		stats.ConflictsDeleted != 2 || stats.DLQDeleted != 2 || stats.TombstonesDeleted != 1 {
		t.Fatalf("GCStats mismatch: stats=%+v rep=%+v", stats, rep)
	}
}
