//go:build dbmatrix && loadbaseline

package e2e

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/metrics"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/reconcile"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func TestLoadAuditLargeBuckets(t *testing.T) {
	for _, tc := range []struct {
		name     string
		rows     int
		rowBytes int
		single   bool
		diffs    int
	}{
		{"broad", loadParam(t, "TREESYNC_AUDIT_ROWS", 280000, 500, 1000000), 256, false, reconcile.DefaultBucketCount},
		{"single_bucket", loadParam(t, "TREESYNC_AUDIT_SINGLE_ROWS", 20000, 500, 100000), 2048, true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			defer cancel()
			spoolDir := t.TempDir()
			t.Setenv("TMPDIR", spoolDir)
			t.Setenv("TMP", spoolDir)
			dsn, _ := bootLoadPostgres(t, coldMySQLFixture{ctx: ctx, t: t})
			const table = "audit_load"
			topo, err := topology.NewTopology(1, []*topology.Node{
				{ID: "hq", Role: "group", Online: true},
				{ID: "east", Role: "branch", ParentID: "hq", Online: true},
			})
			if err != nil {
				t.Fatal(err)
			}
			rule := &rules.SyncRule{ID: table, TableName: table, PrimaryKey: "id", Enabled: true,
				ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW}
			cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: []*rules.SyncRule{rule}}
			active := topo.Clone()
			active.Version++
			var source *server.NodeAgent
			agents := make([]*server.NodeAgent, 0, 2)
			selection, keys := auditLoadKeys(tc.rows, tc.single)
			for _, id := range []string{"hq", "east"} {
				schema := "audit_" + id
				db, err := storage.NewPostgresAdapterWithAdapterOptions(storage.AdapterOptions{
					DSN: dsn, BizSchema: schema, MetaDB: schema + "_meta", MaxOpenConns: 6, MaxIdleConns: 6,
				})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = db.Close() })
				tbl := schema + "." + table
				loadSQL(t, ctx, db, "CREATE SCHEMA "+schema,
					"CREATE TABLE "+tbl+" (id BIGINT PRIMARY KEY, payload TEXT NOT NULL)",
					fmt.Sprintf("INSERT INTO %s SELECT id, REPEAT(MD5(id::text),%d) FROM (%s) AS seed", tbl, tc.rowBytes/32, selection))
				if id == "east" {
					loadSQL(t, ctx, db, "UPDATE "+tbl+" SET payload='different' WHERE id IN ("+strings.Join(keys, ",")+")")
				}
				eng, err := engine.NewNodeEngine(ctx, id, db, topology.CaptureTriggerOutbox, cfg)
				if err != nil {
					t.Fatal(err)
				}
				agent := server.NewNodeAgent(eng, "doc15-audit-load", false, time.Second)
				t.Cleanup(agent.Stop)
				addr, err := agent.ListenAndServe("127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				active.Nodes[id].Endpoint = addr
				agents = append(agents, agent)
				if id == "hq" {
					source = agent
				}
			}
			cfg = &model.ClusterConfig{Version: active.Version, Topology: active, Rules: cfg.Rules}
			for _, a := range agents {
				if err := a.Engine.HotReloadConfig(ctx, cfg); err != nil {
					t.Fatal(err)
				}
			}
			t.Logf("PostgreSQL audit with %d rows per side, %d-byte payload, %d differing rows", tc.rows, tc.rowBytes, tc.diffs)
			runtime.GC()
			baseline := auditLoadHeap()
			peak, elapsed, report, err := measureAuditLoad(ctx, source, table, active.Nodes["east"], baseline, spoolDir)
			data := map[string]any{"scenario": tc.name, "rows_per_side": tc.rows, "payload_bytes": tc.rowBytes,
				"baseline_heap_bytes": baseline, "peak_heap_bytes": peak.heap, "peak_heap_growth_bytes": peak.heap - baseline,
				"peak_spool_bytes": peak.spool,
				"elapsed_seconds":  elapsed.Seconds()}
			if err != nil {
				data["error"] = err.Error()
			} else if report != nil {
				data["differences"] = len(report.MismatchedRows)
				data["matched"] = report.MatchedCount
			}
			emitLoadJSON(t, "large_audit", data)
			if files, statErr := filepath.Glob(filepath.Join(spoolDir, "treesync-audit-*.sqlite")); statErr != nil || len(files) != 0 {
				t.Fatalf("audit left temporary files: %v %v", files, statErr)
			}
			if err != nil || report == nil || report.Consistent || report.MatchedCount != tc.rows-tc.diffs ||
				len(report.MismatchedRows) != tc.diffs || len(report.ExtraOnTarget)+len(report.MissingOnTarget) != 0 {
				t.Fatalf("large audit did not return all expected differences: %+v %v", report, err)
			}
			for _, d := range report.MismatchedRows {
				payload, ok := d.SourceRow["payload"].(string)
				if !ok || len(payload) != tc.rowBytes || d.TargetRow["payload"] != "different" || d.SourceHash == d.TargetHash {
					t.Fatalf("incorrect difference for row %s", d.PKValue)
				}
			}
		})
	}
}

func auditLoadKeys(count int, single bool) (string, []string) {
	if single {
		keys := make([]string, 0, count)
		for i := 1; len(keys) < count; i++ {
			id := strconv.Itoa(i)
			if reconcile.BucketOf(id, reconcile.DefaultBucketCount) == 0 {
				keys = append(keys, id)
			}
		}
		return "SELECT unnest(ARRAY[" + strings.Join(keys, ",") + "]::bigint[]) AS id", keys[:1]
	}
	keys := make([]string, reconcile.DefaultBucketCount)
	for i, missing := 1, len(keys); missing > 0; i++ {
		id := strconv.Itoa(i)
		bucket := reconcile.BucketOf(id, len(keys))
		if keys[bucket] == "" {
			keys[bucket] = id
			missing--
		}
	}
	return fmt.Sprintf("SELECT generate_series(1,%d) AS id", count), keys
}

func auditLoadHeap() uint64 {
	sample := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(sample)
	return sample[0].Value.Uint64()
}

type auditLoadPeak struct {
	heap  uint64
	spool int64
}

func measureAuditLoad(ctx context.Context, source *server.NodeAgent, table string, target *topology.Node, baseline uint64, spoolDir string) (auditLoadPeak, time.Duration, *model.AuditReport, error) {
	stop, peak := make(chan struct{}), make(chan auditLoadPeak, 1)
	go func() {
		sampled := auditLoadPeak{heap: baseline}
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for sample := 0; ; sample++ {
			sampled.heap = max(sampled.heap, auditLoadHeap())
			if sample%10 == 0 {
				var bytes int64
				files, _ := filepath.Glob(filepath.Join(spoolDir, "treesync-audit-*.sqlite"))
				for _, path := range files {
					if file, err := os.Stat(path); err == nil {
						bytes += file.Size()
					}
				}
				sampled.spool = max(sampled.spool, bytes)
			}
			select {
			case <-stop:
				peak <- sampled
				return
			case <-ticker.C:
			}
		}
	}()
	started := time.Now()
	report, err := source.CompareWithTarget(ctx, table, target)
	elapsed := time.Since(started)
	close(stop)
	return <-peak, elapsed, report, err
}
