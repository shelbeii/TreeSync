//go:build dbmatrix && loadbaseline

package e2e

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

const (
	sameTableSnapshot = "load_same_table"
	sameTableWriter   = "treesync_same_table_writer"
	sameTableFirstID  = 1000000
	sameTableBatch    = 10
	sameTableWriteGap = 50 * time.Millisecond
)

func TestLoadPostgresSameTableSnapshot(t *testing.T) {
	const steady = 10 * time.Second
	rows := loadParam(t, "TREESYNC_LOAD_SNAPSHOT_ROWS", 30000, 500, 100000)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	dsn, container := bootLoadPostgres(t, coldMySQLFixture{ctx: ctx, t: t})
	t.Logf("PostgreSQL fixture %s, %d-row snapshot, four %s writers", container, rows, sameTableWriteGap)
	dbs := map[string]*storage.PostgresAdapter{}
	for _, node := range []string{"hq", "east"} {
		schema := "same_" + node
		db, err := storage.NewPostgresAdapterWithAdapterOptions(storage.AdapterOptions{DSN: dsn,
			BizSchema: schema, MetaDB: schema + "_meta", MaxOpenConns: 12, MaxIdleConns: 12})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		table := schema + "." + sameTableSnapshot
		loadSQL(t, ctx, db, "CREATE SCHEMA "+schema,
			"CREATE TABLE "+table+" (id BIGINT PRIMARY KEY, revision BIGINT NOT NULL, payload VARCHAR(256) NOT NULL)",
			"INSERT INTO "+table+" SELECT -i, 1, REPEAT('h', 256) FROM generate_series(1, 4) AS i")
		if node == "hq" {
			loadSQL(t, ctx, db, fmt.Sprintf("INSERT INTO %s SELECT i, 1, REPEAT(MD5(i::text),8) FROM generate_series(1,%d) AS i", table, rows))
		}
		dbs[node] = db
	}
	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true},
		{ID: "east", Role: "branch", ParentID: "hq", Online: true, TransportMode: topology.TransportDirectPushPull},
	})
	if err != nil {
		t.Fatal(err)
	}
	rule := &rules.SyncRule{ID: sameTableSnapshot, TableName: sameTableSnapshot, PrimaryKey: "id", Enabled: true,
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW}
	cfg := &model.ClusterConfig{Version: topo.Version, Topology: topo, Rules: []*rules.SyncRule{rule}}
	agents := map[string]*server.NodeAgent{}
	var pushProbe sameTablePushProbe
	active := topo.Clone()
	active.Version++
	for _, node := range []string{"hq", "east"} {
		eng, err := engine.NewNodeEngine(ctx, node, dbs[node], topology.CaptureTriggerOutbox, cfg)
		if err != nil {
			t.Fatal(err)
		}
		a := server.NewNodeAgent(eng, "doc15-same-table-fixture", false, loadSyncInterval)
		t.Cleanup(a.Stop)
		if node == "hq" {
			mux := http.NewServeMux()
			a.RegisterDataPlaneRoutes(mux)
			httpServer := httptest.NewServer(pushProbe.wrap(mux))
			t.Cleanup(httpServer.Close)
			active.Nodes[node].Endpoint = httpServer.URL
		} else {
			addr, err := a.ListenAndServe("127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			active.Nodes[node].Endpoint = addr
		}
		agents[node] = a
	}
	cfg = &model.ClusterConfig{Version: active.Version, Topology: active, Rules: cfg.Rules}
	for node, a := range agents {
		if err := a.Engine.HotReloadConfig(ctx, cfg); err != nil {
			t.Fatalf("%s config: %v", node, err)
		}
	}
	local := dbs["east"]
	writerDB, err := sql.Open("pgx", dsn+"&application_name="+sameTableWriter)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writerDB.Close() })
	writerDB.SetMaxOpenConns(loadWriters)
	writerDB.SetMaxIdleConns(loadWriters)
	agents["east"].StartBackgroundLoop(ctx)

	stop := make(chan struct{})
	stopWriting := sync.OnceFunc(func() { close(stop) })
	var running sync.WaitGroup
	var written [loadWriters]loadWriterReport
	defer func() { stopWriting(); running.Wait() }()
	for i := range written {
		running.Go(func() { written[i] = writeSameTable(ctx, writerDB, stop, i) })
	}
	probe := sameTableProbe{db: local, markers: make(map[int64]sameTableMarker)}
	started := time.Now()
	probe.until(t, ctx, func(p sameTablePoint) bool { return p.at.Sub(started) >= steady })
	snapshotStart := time.Now()
	snapshot := make(chan loadSnapshotResult, 1)
	go func() {
		snapshot <- measureLoadSnapshot(ctx, agents["east"], active.Nodes["hq"], sameTableSnapshot)
	}()
	var copied loadSnapshotResult
	snapshotEnd := probe.until(t, ctx, func(p sameTablePoint) bool {
		select {
		case copied = <-snapshot:
			return true
		default:
			return false
		}
	}).at
	stopWriting()
	running.Wait()
	if copied.err != nil || copied.rows != rows {
		t.Fatalf("snapshot applied %d of %d rows: %v", copied.rows, rows, copied.err)
	}
	var commits []loadCommit
	for _, w := range written {
		if w.Err != nil {
			t.Fatal(w.Err)
		}
		commits = append(commits, w.Commits...)
	}
	final := probe.until(t, ctx, func(p sameTablePoint) bool {
		return probe.read >= len(commits)*(sameTableBatch+1) && p.ack >= probe.seq
	})
	if probe.read != len(commits)*(sameTableBatch+1) {
		t.Fatalf("expected %d captured rows, observed %d", len(commits)*(sameTableBatch+1), probe.read)
	}
	verifyLoadTable(t, ctx, dbs["hq"], local, cfg, "east", rule, rows+loadWriters+len(commits)*sameTableBatch)
	probe.report(t, "business_only", commits, &pushProbe, started, snapshotStart)
	probe.report(t, "same_table_snapshot", commits, &pushProbe, snapshotStart, snapshotEnd)
	emitLoadJSON(t, "same_table_verified", map[string]any{"snapshot_rows": copied.rows, "final_push_cursor": final.ack,
		"final_rows": rows + loadWriters + len(commits)*sameTableBatch, "fetch": loadQuantiles(copied.fetch), "apply": loadQuantiles(copied.apply)})
}

func writeSameTable(ctx context.Context, db *sql.DB, stop <-chan struct{}, worker int) (out loadWriterReport) {
	ticker := time.NewTicker(sameTableWriteGap)
	defer ticker.Stop()
	id := int64(sameTableFirstID + worker*sameTableBatch + 1)
	for {
		select {
		case <-stop:
			return out
		case <-ctx.Done():
			out.Err = ctx.Err()
			return out
		case <-ticker.C:
		}
		started := time.Now()
		// The statement updates the writer's own hot row and adds one batch atomically.
		_, err := db.ExecContext(ctx, `WITH touched AS (
			UPDATE same_east.load_same_table SET revision=revision+1 WHERE id=$1
		) INSERT INTO same_east.load_same_table
		SELECT i,1,REPEAT(MD5(i::text),8) FROM generate_series($2::bigint,$3::bigint) AS i`,
			-worker-1, id, id+sameTableBatch-1)
		if err != nil {
			out.Err = fmt.Errorf("target writer %d: %w", worker, err)
			return out
		}
		out.Commits = append(out.Commits, loadCommit{ID: id, At: time.Now(), Latency: time.Since(started)})
		id += loadWriters * sameTableBatch
	}
}

type sameTablePoint struct {
	at            time.Time
	ack           int64
	relationWaits int
}

type sameTableMarker struct {
	seq int64
	at  time.Time
}

type sameTablePushProbe struct {
	mu      sync.Mutex
	samples []loadCommit
}

func (p *sameTablePushProbe) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		next.ServeHTTP(w, r)
		if r.URL.Path == "/api/v1/sync/push" {
			p.mu.Lock()
			p.samples = append(p.samples, loadCommit{At: started, Latency: time.Since(started)})
			p.mu.Unlock()
		}
	})
}

func (p *sameTablePushProbe) percentiles(from, to time.Time) loadPercentiles {
	p.mu.Lock()
	defer p.mu.Unlock()
	var times []time.Duration
	for _, call := range p.samples {
		if !call.At.Before(from) && call.At.Before(to) {
			times = append(times, call.Latency)
		}
	}
	return loadQuantiles(times)
}

type sameTableProbe struct {
	db      *storage.PostgresAdapter
	seq     int64
	read    int
	markers map[int64]sameTableMarker
	points  []sameTablePoint
}

func (p *sameTableProbe) until(t *testing.T, ctx context.Context, ready func(sameTablePoint) bool) sameTablePoint {
	t.Helper()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		point, err := p.sample(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if ready(point) {
			return point
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

func (p *sameTableProbe) sample(ctx context.Context) (sameTablePoint, error) {
	var point sameTablePoint
	rows, err := p.db.DB().QueryContext(ctx, `SELECT seq_id,pk_value FROM same_east_meta._sync_outbox WHERE seq_id>$1 ORDER BY seq_id`, p.seq)
	if err != nil {
		return point, err
	}
	for rows.Next() {
		var pk int64
		if err := rows.Scan(&p.seq, &pk); err != nil {
			rows.Close()
			return point, err
		}
		p.read++
		if pk > sameTableFirstID && (pk-sameTableFirstID)%sameTableBatch == 1 {
			p.markers[pk] = sameTableMarker{seq: p.seq, at: time.Now()}
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return point, err
	}
	if point.ack, err = p.db.GetCheckpoint(ctx, "hq", "push"); err != nil {
		return point, err
	}
	err = p.db.DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM pg_stat_activity
		WHERE application_name=$1 AND wait_event_type='Lock' AND wait_event='relation'`, sameTableWriter).Scan(&point.relationWaits)
	if err == nil {
		point.at = time.Now()
		p.points = append(p.points, point)
	}
	return point, err
}

func (p *sameTableProbe) report(t *testing.T, name string, commits []loadCommit, pushes *sameTablePushProbe, from, to time.Time) {
	t.Helper()
	var commit, ack, capture, delivery []time.Duration
	var samples, blocked, peak int
	for _, point := range p.points {
		if !point.at.Before(from) && point.at.Before(to) {
			samples++
			if point.relationWaits > 0 {
				blocked++
				peak = max(peak, point.relationWaits)
			}
		}
	}
	for _, c := range commits {
		if c.At.Before(from) || !c.At.Before(to) {
			continue
		}
		commit = append(commit, c.Latency)
		marker := p.markers[c.ID]
		i := sort.Search(len(p.points), func(i int) bool { return p.points[i].ack >= marker.seq })
		if marker.seq == 0 || i == len(p.points) {
			t.Fatalf("no confirmed marker for target row %d", c.ID)
		}
		confirmed := p.points[i].at
		total := max(0, confirmed.Sub(c.At))
		untilCapture := min(total, max(0, marker.at.Sub(c.At)))
		ack = append(ack, total)
		capture = append(capture, untilCapture)
		delivery = append(delivery, total-untilCapture)
	}
	if len(commit) == 0 {
		t.Fatalf("no business commits in %s", name)
	}
	emitLoadJSON(t, "same_table_phase", map[string]any{"name": name, "seconds": to.Sub(from).Seconds(),
		"inserted_per_sec": float64(len(commit)*sameTableBatch) / to.Sub(from).Seconds(), "commit": loadQuantiles(commit),
		"replication_ack": loadQuantiles(ack), "commit_to_outbox_observation": loadQuantiles(capture),
		"outbox_observation_to_ack": loadQuantiles(delivery), "push_handler": pushes.percentiles(from, to),
		"relation_wait_samples": blocked, "total_samples": samples, "peak_waiting_writers": peak})
}
