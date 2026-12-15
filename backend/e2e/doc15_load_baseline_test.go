//go:build dbmatrix && loadbaseline

package e2e

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/reconcile"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/testutil"
	"github.com/treesync/treesync/internal/topology"
)

const (
	loadWriters      = 4
	loadBatchRows    = 20
	loadRowBytes     = 256
	loadFirstID      = 10000
	loadPoolSize     = 12
	loadPollInterval = 100 * time.Millisecond
	loadSyncInterval = 200 * time.Millisecond
)

var loadPeers = [...]string{"east", "west"}

func TestLoadBaseline_MySQLToPostgres(t *testing.T) {
	runMySQLToPostgresLoad(t, false)
}

func TestLoadCloseout_MultiHop(t *testing.T) {
	runMySQLToPostgresLoad(t, true)
}

func runMySQLToPostgresLoad(t *testing.T, multiHop bool) {
	t.Helper()
	steady := time.Duration(loadParam(t, "TREESYNC_LOAD_SECONDS", 60, 3, 600)) * time.Second
	interval := time.Duration(loadParam(t, "TREESYNC_LOAD_WRITE_TICK_MS", 200, 25, 1000)) * time.Millisecond
	snapshotRows := loadParam(t, "TREESYNC_LOAD_SNAPSHOT_ROWS", 30000, 500, 100000)
	ctx, cancel := context.WithTimeout(context.Background(), 2*steady+6*time.Minute)
	defer cancel()
	fixture := coldMySQLFixture{ctx: ctx, t: t}
	sourceDB, mysqlContainer := fixture.boot(fixture.volume("load"), "--binlog-format=ROW", "--binlog-row-image=FULL")
	pgDSN, pgContainer := bootLoadPostgres(t, fixture)
	sourceDB.DB().SetMaxOpenConns(loadPoolSize)
	sourceDB.DB().SetMaxIdleConns(loadPoolSize)
	loadSQL(t, ctx, sourceDB, "CREATE TABLE load_orders (id BIGINT PRIMARY KEY, revision BIGINT NOT NULL, payload VARCHAR(256) NOT NULL)",
		"CREATE TABLE load_inventory (id BIGINT PRIMARY KEY, payload VARCHAR(256) NOT NULL)")
	loadSQL(t, ctx, sourceDB, fmt.Sprintf(`INSERT INTO load_inventory (id,payload)
		WITH RECURSIVE digit AS (SELECT 0 AS d UNION ALL SELECT d+1 FROM digit WHERE d<9)
		SELECT id, REPEAT(SHA2(CONCAT('inventory',id),256),4)
		FROM (SELECT 1+a.d+10*b.d+100*c.d+1000*e.d+10000*f.d AS id
		      FROM digit a CROSS JOIN digit b CROSS JOIN digit c CROSS JOIN digit e CROSS JOIN digit f) AS ids
		WHERE id<=%d`, snapshotRows))

	newTarget := func(name, dsn string) *storage.PostgresAdapter {
		t.Helper()
		schema := "load_" + name
		pg, err := storage.NewPostgresAdapterWithAdapterOptions(storage.AdapterOptions{
			DSN: dsn, BizSchema: schema, MetaDB: schema + "_meta", MaxOpenConns: loadPoolSize, MaxIdleConns: loadPoolSize,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = pg.Close() })
		loadSQL(t, ctx, pg, "CREATE SCHEMA "+schema,
			"CREATE TABLE "+schema+".load_orders (id BIGINT PRIMARY KEY, revision BIGINT NOT NULL, payload VARCHAR(256) NOT NULL)",
			"CREATE TABLE "+schema+".load_inventory (id BIGINT PRIMARY KEY, payload VARCHAR(256) NOT NULL)")
		return pg
	}
	targetDB := [2]*storage.PostgresAdapter{newTarget("east", pgDSN), newTarget("west", pgDSN)}
	nodes := []*topology.Node{
		{ID: "hq", Role: "group", Online: true},
		{ID: "east", Role: "branch", ParentID: "hq", Online: true, TransportMode: topology.TransportParentPullPush},
		{ID: "west", Role: "branch", ParentID: "hq", Online: true, TransportMode: topology.TransportParentPullPush},
	}
	var leafDB *storage.PostgresAdapter
	if multiHop {
		leafDSN, _ := bootLoadPostgres(t, fixture)
		leafDB = newTarget("leaf", leafDSN)
		nodes = append(nodes, &topology.Node{ID: "leaf", Role: "station", ParentID: "west", Online: true, TransportMode: topology.TransportParentPullPush})
	}
	topo, err := topology.NewTopology(1, nodes)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo}
	for _, name := range []string{"load_orders", "load_inventory"} {
		cfg.Rules = append(cfg.Rules, &rules.SyncRule{ID: name, TableName: name, PrimaryKey: "id", Enabled: true,
			ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW})
	}
	bootAgent := func(id string, db storage.DBAdapter, mode topology.CaptureMode) (*server.NodeAgent, string) {
		t.Helper()
		eng, err := engine.NewNodeEngine(ctx, id, db, mode, cfg)
		if err != nil {
			t.Fatal(err)
		}
		agent := server.NewNodeAgent(eng, "doc15-load-fixture", false, loadSyncInterval)
		t.Cleanup(agent.Stop)
		addr, err := agent.ListenAndServe("127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		return agent, addr
	}
	source, sourceAddr := bootAgent("hq", sourceDB, topology.CaptureMySQLBinlog)
	east, eastAddr := bootAgent("east", targetDB[0], topology.CaptureTriggerOutbox)
	west, westAddr := bootAgent("west", targetDB[1], topology.CaptureTriggerOutbox)
	agents := []*server.NodeAgent{source, east, west}
	var leafAddr string
	if multiHop {
		leaf, addr := bootAgent("leaf", leafDB, topology.CaptureTriggerOutbox)
		agents = append(agents, leaf)
		delay := time.Duration(loadParam(t, "TREESYNC_LOAD_ONE_WAY_MS", 20, 1, 100)) * time.Millisecond
		sourceAddr = delayLoadHTTP(t, sourceAddr, delay)
		eastAddr = delayLoadHTTP(t, eastAddr, delay)
		westAddr = delayLoadHTTP(t, westAddr, delay)
		leafAddr = delayLoadHTTP(t, addr, delay)
		t.Logf("Multi-hop HTTP fixture adds %s per direction, seed databases on separate container from leaf, all writers update the same key", delay)
	}
	westUpstream := strings.TrimPrefix(westAddr, "http://")
	proxy := testutil.StartSwitchingTCPProxy(t, westUpstream)
	active := topo.Clone()
	active.Version++
	active.Nodes["hq"].Endpoint = sourceAddr
	active.Nodes["east"].Endpoint = eastAddr
	active.Nodes["west"].Endpoint = "http://" + proxy.Addr()
	if multiHop {
		active.Nodes["leaf"].Endpoint = leafAddr
	}
	cfg = &model.ClusterConfig{Version: active.Version, Topology: active, Rules: cfg.Rules}
	for _, a := range agents {
		if err := a.Engine.HotReloadConfig(ctx, cfg); err != nil {
			t.Fatal(err)
		}
	}
	tuning := source.Tuning()
	tuning.CircuitMaxBackoffMS = loadParam(t, "TREESYNC_LOAD_CIRCUIT_MAX_BACKOFF_MS", tuning.CircuitMaxBackoffMS, tuning.CircuitBaseBackoffMS, 30000)
	tuning.MaxBatchesPerCycle = loadParam(t, "TREESYNC_LOAD_MAX_BATCHES_PER_CYCLE", tuning.MaxBatchesPerCycle, 1, 20)
	source.SetTuning(tuning)
	source.StartBackgroundLoop(ctx)
	if multiHop {
		west.SetTuning(tuning)
		west.StartBackgroundLoop(ctx)
	}
	for i := 1; i <= loadWriters; i++ {
		loadSQL(t, ctx, sourceDB, fmt.Sprintf("INSERT INTO load_orders VALUES (%d,1,REPEAT('s',%d))", i, loadRowBytes))
	}
	waitForLoadAck(t, ctx, sourceDB, loadWriters)
	var versions [2]string
	if err := sourceDB.DB().QueryRowContext(ctx, "SELECT VERSION()").Scan(&versions[0]); err != nil {
		t.Fatal(err)
	}
	if err := targetDB[0].DB().QueryRowContext(ctx, "SHOW server_version").Scan(&versions[1]); err != nil {
		t.Fatal(err)
	}
	t.Logf("MySQL %s (%s), PostgreSQL %s (%s), writer tick %s, steady window %s", versions[0], fixture.docker("inspect", "--format", "{{.Image}}", mysqlContainer),
		versions[1], fixture.docker("inspect", "--format", "{{.Image}}", pgContainer), interval, steady)
	t.Logf("source breaker base %d ms, maximum %d ms, batches per cycle %d", tuning.CircuitBaseBackoffMS, tuning.CircuitMaxBackoffMS, tuning.MaxBatchesPerCycle)

	probe := loadProbe{source: sourceDB, agents: [2]*server.NodeAgent{east, west}, markers: make(map[int64]int64)}
	if multiHop {
		probe.relay = &loadRelayProbe{west: targetDB[1], markers: make(map[int64]int64)}
		// The probe has to observe seed sequences before exercising their retention and cleanup.
		probe.sample(t, ctx)
		if _, err := sourceDB.DB().ExecContext(ctx, "UPDATE treesync_meta._sync_outbox SET created_at='2000-01-01 00:00:00' WHERE seq_id<=?", loadWriters); err != nil {
			t.Fatal(err)
		}
	}
	base := probe.sample(t, ctx)
	stop := make(chan struct{})
	stopWriters := sync.OnceFunc(func() { close(stop) })
	var writers sync.WaitGroup
	var writes [loadWriters]loadWriterReport
	defer func() { stopWriters(); writers.Wait() }()
	for i := range writes {
		hotID := i + 1
		if multiHop {
			hotID = 1
		}
		writers.Go(func() { writes[i] = measureLoadWriter(ctx, sourceDB.DB(), stop, interval, i, hotID) })
	}
	var windows []loadWindow
	steadyEnd := probe.run(t, ctx, base.At.Add(steady), nil)
	windows = append(windows, loadWindow{"steady", base, steadyEnd})

	proxy.SwitchTo("")
	offlineStart := probe.sample(t, ctx)
	offlineEnd := probe.run(t, ctx, offlineStart.At.Add(steady/2), nil)
	windows = append(windows, loadWindow{"partition", offlineStart, offlineEnd})
	// A response that reached the source before the cut may still persist its checkpoint.
	if offlineEnd.Ack[1] > max(offlineStart.Seq, offlineStart.Ack[1]) || offlineEnd.Pending[1] <= offlineStart.Pending[1] || offlineEnd.Ack[0] <= offlineStart.Ack[0] {
		t.Fatalf("partition did not isolate west while east advanced: from %+v to %+v", offlineStart, offlineEnd)
	}
	breaker := source.CircuitBreaker().Snapshot()["west"]
	reconnected := time.Now()
	proxy.SwitchTo(westUpstream)
	recoveryWindow := time.Minute
	if multiHop {
		recoveryWindow = 3 * time.Minute
	}
	catchUp := probe.run(t, ctx, reconnected.Add(recoveryWindow), func(p loadPoint) bool {
		return p.Ack[1] >= offlineEnd.Seq && p.Pending[1] <= loadWriters*loadBatchRows
	})
	if catchUp.Ack[1] < offlineEnd.Seq || catchUp.Pending[1] > loadWriters*loadBatchRows {
		t.Fatalf("west did not drain the partition backlog in %s: reconnect=%+v end=%+v", recoveryWindow, offlineEnd, catchUp)
	}
	windows = append(windows, loadWindow{"recovery", offlineEnd, catchUp})

	// Pull a real online snapshot into east while both peers continue to receive live writes.
	snapshotStart := probe.sample(t, ctx)
	snapshot := make(chan loadSnapshotResult, 1)
	snapshotCtx, stopSnapshot := context.WithCancel(ctx)
	defer stopSnapshot()
	var snapshotChecks loadSnapshotOverlap
	go func() {
		if multiHop {
			var copied loadSnapshotResult
			copied, snapshotChecks = measureCloseoutSnapshots(snapshotCtx, source, east, west, active.Nodes["hq"])
			snapshot <- copied
		} else {
			snapshot <- measureLoadSnapshot(snapshotCtx, east, active.Nodes["hq"], "load_inventory")
		}
	}()
	var copied loadSnapshotResult
	finished := false
	snapshotEnd := probe.run(t, ctx, snapshotStart.At.Add(175*time.Second), func(loadPoint) bool {
		select {
		case copied = <-snapshot:
			finished = true
			return true
		default:
			return false
		}
	})
	if !finished || copied.err != nil || copied.rows != snapshotRows {
		t.Fatalf("online snapshot completed=%t applied=%d want %d, err=%v", finished, copied.rows, snapshotRows, copied.err)
	}
	windows = append(windows, loadWindow{"snapshot", snapshotStart, snapshotEnd})
	stopWriters()
	writers.Wait()
	var writeSamples []loadCommit
	var deleted []int64
	for _, w := range writes {
		if w.Err != nil {
			t.Fatal(w.Err)
		}
		writeSamples = append(writeSamples, w.Commits...)
		deleted = append(deleted, w.Deleted...)
	}
	// Seed one INSERT per writer. Each measured transaction inserts a batch and updates one hot key.
	finalEventCount := loadWriters + len(writeSamples)*(loadBatchRows+1) + len(deleted)
	final := probe.run(t, ctx, time.Now().Add(time.Minute), func(p loadPoint) bool {
		return probe.captured > finalEventCount || (probe.captured == finalEventCount && p.Ack[0] == p.Seq && p.Ack[1] == p.Seq &&
			(probe.relay == nil || probe.relay.captured == finalEventCount && p.LeafAck == probe.relay.seq))
	})
	if probe.captured != finalEventCount || final.Ack != [2]int64{final.Seq, final.Seq} {
		t.Fatalf("expected %d outbox events on both targets, captured=%d final=%+v", finalEventCount, probe.captured, final)
	}
	for _, a := range agents {
		db := a.Engine.DB()
		gaps, err := a.Engine.HistoryGaps(ctx)
		if err != nil || len(gaps) != 0 {
			t.Fatalf("%s history gaps: %v %v", a.Engine.NodeID(), gaps, err)
		}
		if n, err := db.CountPendingDLQ(ctx); n != 0 || err != nil {
			t.Fatalf("%s dead letters: %d %v", a.Engine.NodeID(), n, err)
		}
	}
	finalRows := loadWriters + len(writeSamples)*loadBatchRows - len(deleted)
	for i, peer := range loadPeers {
		verifyLoadTable(t, ctx, sourceDB, targetDB[i], cfg, peer, cfg.Rules[0], finalRows)
		verifyLoadTombstones(t, ctx, targetDB[i], peer, deleted)
	}
	verifyLoadTable(t, ctx, sourceDB, targetDB[0], cfg, "east", cfg.Rules[1], snapshotRows)
	if multiHop {
		if probe.relay.captured != finalEventCount || final.LeafAck != probe.relay.seq || snapshotChecks.west.rows != snapshotRows {
			t.Fatalf("multi-hop convergence: relay captured %d/%d, leaf checkpoint %d/%d, west snapshot %d/%d", probe.relay.captured,
				finalEventCount, final.LeafAck, probe.relay.seq, snapshotChecks.west.rows, snapshotRows)
		}
		verifyLoadTable(t, ctx, sourceDB, leafDB, cfg, "leaf", cfg.Rules[0], finalRows)
		verifyLoadTombstones(t, ctx, leafDB, "leaf", deleted)
		verifyLoadTable(t, ctx, sourceDB, targetDB[1], cfg, "west", cfg.Rules[1], snapshotRows)
		logLoadRelay(t, probe, windows, writeSamples, snapshotChecks, final)
	}
	emitLoadJSON(t, "load_snapshot_pages", map[string]any{
		"rows": copied.rows, "fetch": loadQuantiles(copied.fetch), "apply": loadQuantiles(copied.apply),
	})
	logLoadReport(t, probe, windows, writeSamples, reconnected, breaker, catchUp, finalRows, finalEventCount, len(deleted), copied.rows, final.Seq)
}

func loadParam(t *testing.T, key string, fallback, min, max int) int {
	t.Helper()
	raw := os.Getenv(key)
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < min || n > max {
		t.Fatalf("%s needs an integer in [%d,%d]", key, min, max)
	}
	return n
}

func loadSQL(t *testing.T, ctx context.Context, db storage.DBAdapter, statements ...string) {
	t.Helper()
	for _, stmt := range statements {
		if err := db.ExecDDL(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
}

func bootLoadPostgres(t *testing.T, fixture coldMySQLFixture) (string, string) {
	t.Helper()
	id := fixture.docker("run", "--rm", "-d", "-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD=load-fixture", "postgres:17")
	fixture.cleanup("rm", "-f", id)
	addr := fixture.docker("port", id, "5432/tcp")
	dsn := "postgres://postgres:load-fixture@" + addr + "/postgres?sslmode=disable&connect_timeout=2"
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(fixture.ctx, time.Minute)
	defer cancel()
	for {
		if err := db.PingContext(ctx); err == nil {
			return dsn, id
		}
		select {
		case <-ctx.Done():
			t.Fatalf("PostgreSQL did not become ready: %s", fixture.docker("logs", "--tail", "20", id))
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func waitForLoadAck(t *testing.T, ctx context.Context, db storage.DBAdapter, want int64) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	var east, west int64
	for time.Now().Before(deadline) {
		var err error
		east, err = db.GetCheckpoint(ctx, "east", "push")
		if err != nil {
			t.Fatal(err)
		}
		west, err = db.GetCheckpoint(ctx, "west", "push")
		if err != nil {
			t.Fatal(err)
		}
		if east >= want && west >= want {
			return
		}
		time.Sleep(loadPollInterval)
	}
	t.Fatalf("fixture seed acknowledgements east=%d west=%d, want both at least %d", east, west, want)
}

func verifyLoadTable(t *testing.T, ctx context.Context, source, target storage.DBAdapter, cfg *model.ClusterConfig, peer string, rule *rules.SyncRule, want int) {
	t.Helper()
	sb, sr, err := reconcile.ComputeScopedBuckets(ctx, source, cfg.Topology, rule, peer, true)
	if err != nil {
		t.Fatal(err)
	}
	tb, tr, err := reconcile.ComputeScopedBuckets(ctx, target, cfg.Topology, rule, peer, true)
	if err != nil {
		t.Fatal(err)
	}
	audit := reconcile.CompareBuckets("hq", peer, rule.TableName, sb, sr, tb, tr)
	if !audit.Consistent || audit.MatchedCount != want {
		t.Fatalf("%s %s audit: %+v want %d rows", peer, rule.TableName, audit, want)
	}
}
