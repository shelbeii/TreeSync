package server

import (
	"context"
	"errors"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

func TestStage3_CircuitBreakerNoTripOnAuthErrorAndPrune(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "cb-auth.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	topo, _ := topology.NewTopology(1, []*topology.Node{
		{ID: "group-hq", Name: "HQ", Role: "group", Level: 0, Online: true},
		{ID: "branch-a", Name: "A", Role: "branch", ParentID: "group-hq", Level: 1, Online: true},
	})
	eng, err := engine.NewNodeEngine(ctx, "group-hq", db, topology.CaptureTriggerOutbox, &model.ClusterConfig{Version: 1, Topology: topo})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	agent := NewNodeAgent(eng, "sec-1", false, time.Second)
	defer agent.Stop()

	// Auth / config errors (400/401/403) and context.Canceled MUST NOT trip the peer's circuit breaker!
	for _, nonTripErr := range []error{
		&transport.PeerHTTPError{PeerID: "branch-a", StatusCode: http.StatusUnauthorized, Body: "bad hmac"},
		&transport.PeerHTTPError{PeerID: "branch-a", StatusCode: http.StatusForbidden, Body: "cert mismatch"},
		&transport.PeerHTTPError{PeerID: "branch-a", StatusCode: http.StatusBadRequest, Body: "bad req"},
		context.Canceled,
	} {
		agent.recordPeerProbe("branch-a", nonTripErr)
		agent.recordPeerProbe("branch-a", nonTripErr)
	}
	if agent.cb.IsOffline("branch-a") {
		t.Fatal("auth/config/canceled errors must NEVER trip peer circuit breaker")
	}

	// Real 503/network outages MUST still trip the circuit breaker cleanly.
	agent.recordPeerProbe("branch-a", &transport.PeerHTTPError{PeerID: "branch-a", StatusCode: http.StatusServiceUnavailable, Body: "standby"})
	agent.recordPeerProbe("branch-a", errors.New("connection refused"))
	if !agent.cb.IsOffline("branch-a") {
		t.Fatal("expected 503 + connection refused to trip circuit breaker")
	}

	// Concurrent RLock fast-path stress on Allow + IsForcedOffline + PrunePeers
	agent.cb.MarkForcedOffline("branch-old", true)
	if !agent.cb.IsForcedOffline("branch-old") {
		t.Fatal("expected IsForcedOffline == true for branch-old")
	}
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				_ = agent.cb.Allow("healthy-peer")
				_ = agent.cb.Allow("branch-a")
			}
		}()
	}
	wg.Wait()

	agent.cb.PrunePeers(map[string]bool{"branch-a": true})
	if agent.cb.IsForcedOffline("branch-old") {
		t.Fatal("PrunePeers must remove deleted peers from circuit breaker")
	}
}

func TestStage3_DualSecretRotationAndConsistentMultiPageSnapshotHLC(t *testing.T) {
	ctx := context.Background()
	dbHQ, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "hq.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer dbHQ.Close()
	if err := dbHQ.ExecDDL(ctx, `CREATE TABLE orders (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"O-1", "O-2", "O-3", "O-4", "O-5"} {
		if err := dbHQ.DirectUpsertRow(ctx, "orders", "id", map[string]any{"id": id, "val": "v-" + id}); err != nil {
			t.Fatal(err)
		}
	}

	topo, _ := topology.NewTopology(1, []*topology.Node{
		{ID: "group-hq", Name: "HQ", Role: "group", Level: 0, Online: true},
		{ID: "branch-a", Name: "A", Role: "branch", ParentID: "group-hq", Level: 1, Online: true, TransportMode: topology.TransportDirectPushPull},
	})
	cfg := &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules: []*rules.SyncRule{
			{ID: "r1", Name: "Orders", TableName: "orders", Enabled: true, PrimaryKey: "id", ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW},
		},
	}

	engHQ, err := engine.NewNodeEngine(ctx, "group-hq", dbHQ, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer engHQ.Close()

	// HQ rotated to "secret-v2" while accepting "secret-v1" as previous_cluster_secret!
	agentHQ := NewNodeAgent(engHQ, "secret-v2", false, time.Second)
	agentHQ.SetPreviousSecret("secret-v1")
	addrHQ, err := agentHQ.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer agentHQ.Stop()

	hqNode, _ := topo.Get("group-hq")
	hqNode.Endpoint = addrHQ
	branchNode, _ := topo.Get("branch-a")

	// Client still signing with "secret-v1" must succeed across /health AND multi-page /snapshot!
	oldClient := transport.NewPeerClient("branch-a", "secret-v1", false)
	if _, err := oldClient.Health(ctx, topo, hqNode, branchNode); err != nil {
		t.Fatalf("client using previous_cluster_secret failed /health: %v", err)
	}

	// Fetch 3 pages (limit=2) pinning page 1's SnapshotHLC -> all 3 pages MUST carry the exact same SnapshotHLC!
	p1, err := oldClient.FetchSnapshotPageWithHLC(ctx, topo, hqNode, branchNode, "orders", "branch-a", "", 2, "")
	if err != nil || len(p1.Rows) != 2 || p1.SnapshotHLC.IsZero() {
		t.Fatalf("page 1 unexpected: %+v err=%v", p1, err)
	}
	pinned := p1.SnapshotHLC.String()
	p2, err := oldClient.FetchSnapshotPageWithHLC(ctx, topo, hqNode, branchNode, "orders", "branch-a", p1.NextPK, 2, pinned)
	if err != nil || len(p2.Rows) != 2 {
		t.Fatalf("page 2 unexpected: %+v err=%v", p2, err)
	}
	p3, err := oldClient.FetchSnapshotPageWithHLC(ctx, topo, hqNode, branchNode, "orders", "branch-a", p2.NextPK, 2, pinned)
	if err != nil || len(p3.Rows) != 1 {
		t.Fatalf("page 3 unexpected: %+v err=%v", p3, err)
	}
	if p2.SnapshotHLC != p1.SnapshotHLC || p3.SnapshotHLC != p1.SnapshotHLC {
		t.Fatalf("multi-page SnapshotHLC drifted: p1=%s p2=%s p3=%s", p1.SnapshotHLC, p2.SnapshotHLC, p3.SnapshotHLC)
	}
}

func TestStage3_DedicatedLeaseDBAndDataPlaneMetrics(t *testing.T) {
	ctx := context.Background()
	dbMain, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "main.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer dbMain.Close()
	dbLease, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "lease.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer dbLease.Close()
	if err := dbLease.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}

	topo, _ := topology.NewTopology(1, []*topology.Node{
		{ID: "group-hq", Name: "HQ", Role: "group", Level: 0, Online: true},
	})
	eng, err := engine.NewNodeEngine(ctx, "group-hq", dbMain, topology.CaptureTriggerOutbox, &model.ClusterConfig{Version: 1, Topology: topo})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	agent := NewNodeAgent(eng, "sec", false, time.Second)
	agent.SetLeaseDB(dbLease)
	guard := agent.EnableActiveStandbyLease("hq-1", 10*time.Second)
	ok, err := guard.TryAcquireOrRenew(ctx)
	if err != nil || !ok {
		t.Fatalf("dedicated leaseDB acquire failed: ok=%v err=%v", ok, err)
	}

	addr, err := agent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer agent.Stop()

	resp, err := http.Get(addr + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	body := string(raw)

	for _, metric := range []string{
		"treesync_ha_fencing_term",
		"treesync_outbox_ring_hits_total",
		"treesync_outbox_ring_misses_total",
		"treesync_ws_dedup_skipped_total",
		"treesync_apply_shards_in_use",
		"treesync_circuit_breaker_open_peers",
		"treesync_db_pool_open_conns",
		"treesync_db_pool_in_use_conns",
		"treesync_db_pool_wait_total",
	} {
		if !strings.Contains(body, metric) {
			t.Fatalf("Data Plane /metrics missing expected Stage 3 metric %q", metric)
		}
	}
}

func TestStage3_ReviewFixes_SemNoLeakStandbyGuardsAuthAndHalfOpenRelease(t *testing.T) {
	ctx := context.Background()

	// 1. BuildTLSConfigs must reject verify_peer_identity without client_auth
	if _, _, err := (TLSConfig{Enabled: true, ClientAuth: false, VerifyPeerIdentity: true}).BuildTLSConfigs(); err == nil {
		t.Fatal("BuildTLSConfigs must reject verify_peer_identity=true when client_auth=false")
	}
	if _, _, err := (TLSConfig{Enabled: false, VerifyPeerIdentity: true}).BuildTLSConfigs(); err == nil {
		t.Fatal("BuildTLSConfigs must reject verify_peer_identity=true when tls.enabled=false")
	}

	// 2. PeerCircuitBreaker.ReleaseHalfOpen must free HALF_OPEN probe gate on auth/canceled errors
	cb := NewPeerCircuitBreaker(1, 10*time.Millisecond, 100*time.Millisecond)
	cb.RecordFailure("peer-1", errors.New("connection refused"))
	time.Sleep(15 * time.Millisecond)
	if !cb.Allow("peer-1") {
		t.Fatal("expected HALF_OPEN probe to be allowed after backoff")
	}
	if cb.Allow("peer-1") {
		t.Fatal("expected second concurrent HALF_OPEN probe to be blocked while first is in flight")
	}
	cb.ReleaseHalfOpen("peer-1")
	if !cb.Allow("peer-1") {
		t.Fatal("expected HALF_OPEN probe to be immediately re-allowed after ReleaseHalfOpen")
	}

	// 3. Canceled SyncOnce must never leave a peer turn active.
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "sem-test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	topo, _ := topology.NewTopology(1, []*topology.Node{
		{ID: "group-hq", Name: "HQ", Role: "group", Level: 0, Online: true},
		{ID: "b1", Name: "B1", Role: "branch", ParentID: "group-hq", Level: 1, Online: true, Endpoint: "http://127.0.0.1:1"},
		{ID: "b2", Name: "B2", Role: "branch", ParentID: "group-hq", Level: 1, Online: true, Endpoint: "http://127.0.0.1:1"},
		{ID: "b3", Name: "B3", Role: "branch", ParentID: "group-hq", Level: 1, Online: true, Endpoint: "http://127.0.0.1:1"},
	})
	eng, err := engine.NewNodeEngine(ctx, "group-hq", db, topology.CaptureTriggerOutbox, &model.ClusterConfig{Version: 1, Topology: topo})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	agent := NewNodeAgent(eng, "sec-new", false, time.Second)
	agent.SetPreviousSecret("sec-old")
	tuning := DefaultRuntimeTuning()
	tuning.MaxConcurrency = 2
	agent.SetTuning(tuning)
	addr, err := agent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer agent.Stop()

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	for i := 0; i < 10; i++ {
		_ = agent.SyncOnce(canceledCtx)
	}
	agent.peerSyncMu.Lock()
	leaked := len(agent.activePeerSyncs)
	agent.peerSyncMu.Unlock()
	if leaked != 0 {
		t.Fatalf("leaked %d peer turns across canceled SyncOnce calls", leaked)
	}

	// 4. /api/v1/sync/schema must accept previous_cluster_secret via verifyInbound
	reqSchema, _ := http.NewRequest(http.MethodGet, addr+"/api/v1/sync/schema", nil)
	transport.SignRequest(reqSchema, "sec-old", "b1", nil)
	respSchema, err := http.DefaultClient.Do(reqSchema)
	if err != nil {
		t.Fatal(err)
	}
	_ = respSchema.Body.Close()
	if respSchema.StatusCode != http.StatusOK {
		t.Fatalf("expected /api/v1/sync/schema to accept previous_cluster_secret (200), got %d", respSchema.StatusCode)
	}

	// 5. /api/v1/sync/table/rows must authenticate BEFORE probing table existence (401, not 403)
	respUnauth, err := http.Get(addr + "/api/v1/sync/table/rows?table=secret_unconfigured_table")
	if err != nil {
		t.Fatal(err)
	}
	_ = respUnauth.Body.Close()
	if respUnauth.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 Unauthorized before table lookup on /api/v1/sync/table/rows, got %d", respUnauth.StatusCode)
	}

	// 6. Warm standby must reject BOTH /api/v1/sync/pull AND /api/v1/sync/config/apply with HTTP 503
	agent.EnableActiveStandbyLease("standby-1", 10*time.Second) // Not acquired -> warm standby!
	reqPull, _ := http.NewRequest(http.MethodGet, addr+"/api/v1/sync/pull?for_node=b1&after_seq=0", nil)
	transport.SignRequest(reqPull, "sec-new", "b1", nil)
	respPull, err := http.DefaultClient.Do(reqPull)
	if err != nil {
		t.Fatal(err)
	}
	_ = respPull.Body.Close()
	if respPull.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected warm standby /api/v1/sync/pull -> 503, got %d", respPull.StatusCode)
	}

	cfgBody := []byte(`{"version":2}`)
	reqCfg, _ := http.NewRequest(http.MethodPost, addr+"/api/v1/sync/config/apply", strings.NewReader(string(cfgBody)))
	transport.SignRequest(reqCfg, "sec-new", "b1", cfgBody)
	respCfg, err := http.DefaultClient.Do(reqCfg)
	if err != nil {
		t.Fatal(err)
	}
	_ = respCfg.Body.Close()
	if respCfg.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected warm standby /api/v1/sync/config/apply -> 503, got %d", respCfg.StatusCode)
	}
}
