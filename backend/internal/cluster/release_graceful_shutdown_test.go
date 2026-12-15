package cluster

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

// slowCaptureCommitAdapter wraps SQLiteAdapter to pause once inside CommitLocalCaptureBatchExactTx,
// letting tests trigger Manager.Close() mid-commit and verify ctx is NOT cancelled prematurely.
type slowCaptureCommitAdapter struct {
	*storage.SQLiteAdapter
	armed      atomic.Bool
	entered    chan struct{}
	release    chan struct{}
	enterOnce  sync.Once
	ctxErrSeen atomic.Value // stores string ("<nil>" or err.Error())
}

func (s *slowCaptureCommitAdapter) CommitLocalCaptureBatchExactTx(ctx context.Context, items []storage.BatchCaptureItem, deleteRawIDs []int64) (int, error) {
	if s.armed.Load() && len(items) > 0 {
		s.enterOnce.Do(func() {
			close(s.entered)
		})
		<-s.release
		if err := ctx.Err(); err != nil {
			s.ctxErrSeen.Store(err.Error())
		} else {
			s.ctxErrSeen.Store("<nil>")
		}
	}
	return s.SQLiteAdapter.CommitLocalCaptureBatchExactTx(ctx, items, deleteRawIDs)
}

// TestStandaloneManagerCloseDrainsInFlightSyncBeforeCancel verifies REL-01:
// Manager.Close() must drain active NodeAgent background sync transactions via agent.Stop()
// BEFORE cancelling the manager context so in-flight DB commits complete instead of aborting with context.Canceled.
func TestStandaloneManagerCloseDrainsInFlightSyncBeforeCancel(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "graceful.db")
	rawDB, err := storage.NewSQLiteAdapter(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := rawDB.ExecDDL(ctx, `CREATE TABLE biz_items (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatal(err)
	}

	spy := &slowCaptureCommitAdapter{
		SQLiteAdapter: rawDB,
		entered:       make(chan struct{}),
		release:       make(chan struct{}),
	}

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules: []*rules.SyncRule{{
			ID: "r-items", TableName: "biz_items", PrimaryKey: "id", Enabled: true,
			ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
		}},
	}
	eng, err := engine.NewNodeEngine(ctx, "hq", spy, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	agent := server.NewNodeAgent(eng, "graceful-secret", false, 40*time.Millisecond)
	if _, err := agent.ListenAndServe("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}

	// Seed a business write and arm the slow commit hook BEFORE starting the background loop.
	if err := rawDB.DirectUpsertRow(ctx, "biz_items", "id", map[string]any{"id": "k1", "val": "must-commit"}); err != nil {
		t.Fatal(err)
	}
	spy.armed.Store(true)

	mgr := NewStandaloneManager(agent, cfg)

	// Wait until primary-sync-loop enters CommitLocalCaptureBatchExactTx.
	select {
	case <-spy.entered:
	case <-time.After(3 * time.Second):
		close(spy.release)
		mgr.Close()
		t.Fatal("timed out waiting for background sync loop to enter CommitLocalCaptureBatchExactTx")
	}

	// Trigger Manager.Close() concurrently while the DB write is still in-flight.
	closeDone := make(chan struct{})
	go func() {
		defer close(closeDone)
		mgr.Close()
	}()

	// Hold the in-flight commit open for 200ms after Close() starts to prove Close() does NOT prematurely cancel ctx.
	time.Sleep(200 * time.Millisecond)
	close(spy.release)

	select {
	case <-closeDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Manager.Close() did not return promptly after in-flight commit finished")
	}

	if got, _ := spy.ctxErrSeen.Load().(string); got != "<nil>" {
		t.Fatalf("in-flight sync ctx was cancelled prematurely during Manager.Close(): ctx.Err()=%q", got)
	}

	// Re-open DB after shutdown to confirm the outbox event was durably committed and raw_capture drained!
	verifyDB, err := storage.NewSQLiteAdapter(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer verifyDB.Close()

	evts, err := verifyDB.FetchOutboxAfter(ctx, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(evts) != 1 || evts[0].PKValue != "k1" {
		t.Fatalf("expected 1 committed outbox event for k1 after graceful Close, got %+v", evts)
	}
	if rawRem, err := verifyDB.FetchRawChanges(ctx, 0, 10); err != nil || len(rawRem) != 0 {
		t.Fatalf("expected _sync_raw_capture drained cleanly, got len=%d err=%v", len(rawRem), err)
	}
}

// TestStandaloneManagerCloseReleasesHALeaseAfterDrain verifies that with EnableLeaderLease enabled,
// Manager.Close() lets an in-flight sync finish and then cleanly releases the HA leader lease so a
// restarted process or warm standby can take over immediately without waiting for LeaseTTL.
func TestStandaloneManagerCloseReleasesHALeaseAfterDrain(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "ha-graceful.db")
	rawDB, err := storage.NewSQLiteAdapter(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := rawDB.ExecDDL(ctx, `CREATE TABLE biz_items (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatal(err)
	}

	spy := &slowCaptureCommitAdapter{
		SQLiteAdapter: rawDB,
		entered:       make(chan struct{}),
		release:       make(chan struct{}),
	}

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules: []*rules.SyncRule{{
			ID: "r-items", TableName: "biz_items", PrimaryKey: "id", Enabled: true,
			ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
		}},
	}
	eng, err := engine.NewNodeEngineWithOptions(ctx, "hq", spy, topology.CaptureTriggerOutbox, cfg, true)
	if err != nil {
		t.Fatal(err)
	}
	agent := server.NewNodeAgent(eng, "ha-graceful-secret", false, 40*time.Millisecond)
	tuning := server.DefaultRuntimeTuning()
	tuning.EnableLeaderLease = true
	tuning.LeaseTTLSec = 20
	agent.SetTuning(tuning)
	if _, err := agent.ListenAndServe("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}

	mgr := NewStandaloneManager(agent, cfg)

	// Wait until leader lease is acquired.
	deadline := time.Now().Add(3 * time.Second)
	for !agent.IsLeader() && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if !agent.IsLeader() {
		mgr.Close()
		t.Fatal("agent failed to acquire initial HA leader lease")
	}

	// Arm slow commit hook, write a row, wait for sync loop to enter commit.
	spy.armed.Store(true)
	if err := rawDB.DirectUpsertRow(ctx, "biz_items", "id", map[string]any{"id": "ha-1", "val": "fenced-commit"}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-spy.entered:
	case <-time.After(3 * time.Second):
		close(spy.release)
		mgr.Close()
		t.Fatal("timed out waiting for HA leader sync loop to enter commit")
	}

	closeDone := make(chan struct{})
	go func() {
		defer close(closeDone)
		mgr.Close()
	}()
	time.Sleep(150 * time.Millisecond)
	close(spy.release)

	select {
	case <-closeDone:
	case <-time.After(5 * time.Second):
		t.Fatal("HA Manager.Close() timed out")
	}

	if got, _ := spy.ctxErrSeen.Load().(string); got != "<nil>" {
		t.Fatalf("HA leader in-flight commit was cancelled early: %q", got)
	}

	// A new standby/restarted process must acquire the lease IMMEDIATELY (without waiting 20s TTL)
	// and observe the committed outbox row.
	verifyDB, err := storage.NewSQLiteAdapter(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer verifyDB.Close()

	nextGuard := server.NewLeaseGuard(verifyDB, "hq", "hq-new-release", 20*time.Second)
	acquired, err := nextGuard.TryAcquireOrRenew(ctx)
	if err != nil || !acquired {
		t.Fatalf("expected immediate lease acquisition after graceful drain release (TTL=20s), acquired=%v err=%v", acquired, err)
	}
	evts, err := verifyDB.FetchOutboxAfter(ctx, 0, 10)
	if err != nil || len(evts) != 1 || evts[0].PKValue != "ha-1" {
		t.Fatalf("expected committed HA outbox row ha-1, got evts=%+v err=%v", evts, err)
	}
}

// TestRollingRestartZeroDataLossEndToEnd simulates a 3-tier rolling upgrade (Group -> Branch -> Station)
// while business writes continuously hit each database (including while its own TreeSync agent is stopped),
// verifying 100% convergence with 0 lost rows, 0 DLQ, and 0 history gaps via Merkle v2 comparison.
func TestRollingRestartZeroDataLossEndToEnd(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	const secret = "rolling-zero-loss-secret"

	dbPaths := map[string]string{
		"group-hq":   filepath.Join(tmp, "group-hq.db"),
		"branch-smx": filepath.Join(tmp, "branch-smx.db"),
		"station-s1": filepath.Join(tmp, "station-s1.db"),
	}
	ddl := `CREATE TABLE biz_tunnel (
		id TEXT PRIMARY KEY,
		site_id TEXT NOT NULL,
		title TEXT NOT NULL,
		note TEXT NOT NULL DEFAULT ''
	)`
	for id, p := range dbPaths {
		db, err := storage.NewSQLiteAdapter(p)
		if err != nil {
			t.Fatalf("init %s: %v", id, err)
		}
		if err := db.ExecDDL(ctx, ddl); err != nil {
			_ = db.Close()
			t.Fatalf("ddl %s: %v", id, err)
		}
		_ = db.Close()
	}

	makeConfig := func(endpoints map[string]string) *model.ClusterConfig {
		nodes := []*topology.Node{
			{
				ID: "group-hq", Name: "HQ", Role: "group", ParentID: "",
				Endpoint: endpoints["group-hq"], Online: true,
				DB: topology.DBConfig{Driver: "sqlite", DSN: dbPaths["group-hq"], CaptureMode: topology.CaptureTriggerOutbox},
			},
			{
				ID: "branch-smx", Name: "Branch", Role: "branch", ParentID: "group-hq",
				Endpoint: endpoints["branch-smx"], TransportMode: topology.TransportReverseWSTunnel,
				AllowDirectFailover: false, Online: true,
				DB: topology.DBConfig{Driver: "sqlite", DSN: dbPaths["branch-smx"], CaptureMode: topology.CaptureTriggerOutbox},
			},
			{
				ID: "station-s1", Name: "Station1", Role: "station", ParentID: "branch-smx",
				Endpoint: endpoints["station-s1"], TransportMode: topology.TransportDirectPushPull,
				AllowDirectFailover: true, Online: true,
				DB: topology.DBConfig{Driver: "sqlite", DSN: dbPaths["station-s1"], CaptureMode: topology.CaptureTriggerOutbox},
			},
		}
		topo, err := topology.NewTopology(1, nodes)
		if err != nil {
			t.Fatal(err)
		}
		return &model.ClusterConfig{
			Version:  1,
			Topology: topo,
			Rules: []*rules.SyncRule{{
				ID:                   "rule-tunnel",
				TableName:            "biz_tunnel",
				PrimaryKey:           "id",
				Enabled:              true,
				ScopeType:            rules.ScopeSubtreeRouted,
				OwnerColumn:          "site_id",
				OwnerMapping:         map[string]string{"1722": "station-s1"},
				Direction:            rules.DirectionBidirectional,
				ConflictStrategy:     rules.ConflictFieldMerge,
				SchemaMismatchPolicy: rules.SchemaIgnoreExtraCols,
			}},
		}
	}

	type liveNode struct {
		db    *storage.SQLiteAdapter
		eng   *engine.NodeEngine
		agent *server.NodeAgent
		mgr   *Manager
		addr  string
	}
	endpoints := map[string]string{}
	live := map[string]*liveNode{}

	startNode := func(id string, listenAddr string) *liveNode {
		t.Helper()
		db, err := storage.NewSQLiteAdapter(dbPaths[id])
		if err != nil {
			t.Fatalf("open %s: %v", id, err)
		}
		cfg := makeConfig(endpoints)
		activeCfg, _ := engine.ResolveStartupConfig(ctx, id, db, cfg)
		eng, err := engine.NewNodeEngine(ctx, id, db, topology.CaptureTriggerOutbox, activeCfg)
		if err != nil {
			_ = db.Close()
			t.Fatalf("engine %s: %v", id, err)
		}
		agent := server.NewNodeAgent(eng, secret, true, 120*time.Millisecond)
		bound, err := agent.ListenAndServe(listenAddr)
		if err != nil {
			_ = eng.Close()
			_ = db.Close()
			t.Fatalf("listen %s: %v", id, err)
		}
		endpoints[id] = bound
		ln := &liveNode{db: db, eng: eng, agent: agent, addr: bound}
		live[id] = ln
		return ln
	}

	// Boot all 3 nodes and align their endpoints in memory & DB.
	for _, id := range []string{"group-hq", "branch-smx", "station-s1"} {
		startNode(id, "127.0.0.1:0")
	}
	initialCfg := makeConfig(endpoints)
	for _, id := range []string{"group-hq", "branch-smx", "station-s1"} {
		if err := live[id].eng.HotReloadConfig(ctx, initialCfg); err != nil {
			t.Fatalf("align config on %s: %v", id, err)
		}
		live[id].mgr = NewStandaloneManager(live[id].agent, initialCfg)
	}
	defer func() {
		for _, ln := range live {
			if ln != nil && ln.mgr != nil {
				ln.mgr.Close()
			}
		}
	}()

	directWrite := func(nodeID, pk, title, note string) {
		t.Helper()
		db, err := storage.NewSQLiteAdapter(dbPaths[nodeID])
		if err != nil {
			t.Fatalf("direct open %s: %v", nodeID, err)
		}
		defer db.Close()
		if err := db.DirectUpsertRow(ctx, "biz_tunnel", "id", map[string]any{
			"id": pk, "site_id": "1722", "title": title, "note": note,
		}); err != nil {
			t.Fatalf("direct write %s/%s: %v", nodeID, pk, err)
		}
	}

	// Pre-release baseline writes across all 3 tiers.
	directWrite("station-s1", "row-s1-pre", "from-station-pre", "n1")
	directWrite("branch-smx", "row-br-pre", "from-branch-pre", "n2")
	directWrite("group-hq", "row-hq-pre", "from-hq-pre", "n3")

	// Rolling restart in recommended order: group-hq -> branch-smx -> station-s1.
	// While each node is stopped, keep writing directly to BOTH the stopped node's DB and live peers!
	for step, targetID := range []string{"group-hq", "branch-smx", "station-s1"} {
		old := live[targetID]
		hostPort := strings.TrimPrefix(old.addr, "http://")
		old.mgr.Close()
		live[targetID] = nil

		// Business writes while targetID is completely offline (triggers stay active in DB!).
		directWrite(targetID, fmt.Sprintf("row-%s-down-%d", targetID, step), "written-while-down", "offline-capture")
		for _, other := range []string{"group-hq", "branch-smx", "station-s1"} {
			if other != targetID {
				directWrite(other, fmt.Sprintf("row-%s-peer-%d", other, step), "written-during-peer-deploy", "peer")
			}
		}
		time.Sleep(150 * time.Millisecond)

		// Restart targetID on the same endpoint (simulating Ferry binary restart).
		restarted := startNode(targetID, hostPort)
		restarted.mgr = NewStandaloneManager(restarted.agent, restarted.eng.Config())
	}

	// Trigger explicit convergence rounds and verify every node has all 12 rows with 0 DLQ & 0 gaps!
	expectedTotal := 3 + 3*3 // 3 pre + 3 steps * (1 down + 2 peer) = 12
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		for _, id := range []string{"station-s1", "branch-smx", "group-hq"} {
			_ = live[id].agent.SyncOnce(ctx)
		}
		allMatch := true
		for _, id := range []string{"group-hq", "branch-smx", "station-s1"} {
			rows, err := live[id].db.QueryRows(ctx, "biz_tunnel", "id", "", 100)
			if err != nil || len(rows) != expectedTotal {
				allMatch = false
				break
			}
		}
		if allMatch {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	hq := live["group-hq"].agent
	cfgNow := hq.Engine.Config()
	for _, id := range []string{"branch-smx", "station-s1"} {
		peerNode, _ := cfgNow.Topology.Get(id)
		rep, err := hq.CompareWithTarget(ctx, "biz_tunnel", peerNode)
		if err != nil {
			t.Fatalf("CompareWithTarget(%s): %v", id, err)
		}
		if !rep.Consistent {
			t.Fatalf("Merkle drift detected between group-hq and %s after rolling restart: missing=%d extra=%d mismatch=%d",
				id, len(rep.MissingOnTarget), len(rep.ExtraOnTarget), len(rep.MismatchedRows))
		}
	}
	for _, id := range []string{"group-hq", "branch-smx", "station-s1"} {
		rows, err := live[id].db.QueryRows(ctx, "biz_tunnel", "id", "", 100)
		if err != nil || len(rows) != expectedTotal {
			t.Fatalf("node %s expected %d converged rows, got %d (err=%v)", id, expectedTotal, len(rows), err)
		}
		st := live[id].eng.RuntimeStats(ctx)
		if st.PendingDLQ != 0 || st.OpenHistoryGaps != 0 {
			t.Fatalf("node %s has unexpected errors after rolling restart: dlq=%d gaps=%d", id, st.PendingDLQ, st.OpenHistoryGaps)
		}
	}
}

// TestDataPlaneMetricsExposeReleaseZeroLossCounters verifies that /metrics on Data Plane exposes
// the new release zero-loss diagnostic metrics and /readyz reports ready=true.
func TestDataPlaneMetricsExposeReleaseZeroLossCounters(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "dp-metrics.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	eng, err := engine.NewNodeEngine(ctx, "hq", db, topology.CaptureTriggerOutbox, &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules:    nil,
	})
	if err != nil {
		t.Fatal(err)
	}
	agent := server.NewNodeAgent(eng, "metrics-secret", false, time.Second)
	endpoint, err := agent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer agent.Stop()

	// Check /readyz returns 200 OK.
	readyResp, err := http.Get(endpoint + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	readyBody, _ := io.ReadAll(readyResp.Body)
	readyResp.Body.Close()
	if readyResp.StatusCode != http.StatusOK || !strings.Contains(string(readyBody), `"ready":true`) {
		t.Fatalf("expected /readyz 200 ready=true, got code=%d body=%s", readyResp.StatusCode, string(readyBody))
	}

	// Check /metrics exposes the 3 new metrics with paused_no_rules=1 on rules:[].
	mResp, err := http.Get(endpoint + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	mBodyBytes, _ := io.ReadAll(mResp.Body)
	mResp.Body.Close()
	mBody := string(mBodyBytes)
	for _, want := range []string{
		`treesync_schema_extra_cols_dropped_total{node="hq"} 0`,
		`treesync_raw_capture_paused_no_rules{node="hq"} 1`,
		`treesync_raw_capture_unmatched_discarded_total{node="hq"} 0`,
	} {
		if mResp.StatusCode != http.StatusOK || !strings.Contains(mBody, want) {
			t.Fatalf("data plane /metrics missing %q: code=%d body=%s", want, mResp.StatusCode, mBody)
		}
	}
}
