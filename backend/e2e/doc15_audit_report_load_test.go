//go:build dbmatrix && loadbaseline

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/cluster"
	"github.com/treesync/treesync/internal/console"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func TestLoadAuditDenseReport(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	t.Setenv("TMP", dir)
	rows := loadParam(t, "TREESYNC_REPORT_ROWS", 100000, 400, 400000)
	rows -= rows % 4
	paged := os.Getenv("TREESYNC_REPORT_PAGED") == "1"
	dsn, _ := bootLoadPostgres(t, coldMySQLFixture{ctx: ctx, t: t})
	const table = "audit_dense"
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
	var agents []*server.NodeAgent
	for _, node := range []string{"hq", "east"} {
		schema := "dense_" + node
		db, err := storage.NewPostgresAdapterWithAdapterOptions(storage.AdapterOptions{
			DSN: dsn, BizSchema: schema, MetaDB: schema + "_meta", MaxOpenConns: 6, MaxIdleConns: 6,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		start, end, seed := 1, rows, "id::text"
		if node == "east" {
			start, end = rows/4+1, 5*rows/4
			seed = fmt.Sprintf("CASE WHEN id>%d THEN id::text || 'east' ELSE id::text END", rows/2)
		}
		qualified := schema + "." + table
		loadSQL(t, ctx, db, "CREATE SCHEMA "+schema, "CREATE TABLE "+qualified+" (id BIGINT PRIMARY KEY, payload TEXT NOT NULL)",
			fmt.Sprintf("INSERT INTO %s SELECT id, repeat(md5(%s),32) FROM generate_series(%d,%d) AS id", qualified, seed, start, end))
		engine, err := engine.NewNodeEngine(ctx, node, db, topology.CaptureTriggerOutbox, cfg)
		if err != nil {
			t.Fatal(err)
		}
		agent := server.NewNodeAgent(engine, "doc15-dense-report", false, time.Hour)
		t.Cleanup(agent.Stop)
		addr, err := agent.ListenAndServe("127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		active.Nodes[node].Endpoint = addr
		agents = append(agents, agent)
	}
	cfg = &model.ClusterConfig{Version: active.Version, Topology: active, Rules: cfg.Rules}
	for _, agent := range agents {
		if err := agent.Engine.HotReloadConfig(ctx, cfg); err != nil {
			t.Fatal(err)
		}
	}
	mgr := cluster.NewStandaloneManager(agents[0], cfg)
	defer mgr.Close()
	api := httptest.NewServer(console.NewServer(mgr).Handler())
	defer api.Close()
	compare := fmt.Sprintf(`{"source_node_id":"hq","target_node_id":"east","table_name":%q,"paged":%t}`, table, paged)
	runtime.GC()
	baseline := auditLoadHeap()
	stop := make(chan struct{})
	peak := make(chan uint64, 1)
	go func() {
		maxHeap := baseline
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			maxHeap = max(maxHeap, auditLoadHeap())
			select {
			case <-stop:
				peak <- maxHeap
				return
			case <-ticker.C:
			}
		}
	}()
	started := time.Now()
	report, responseBytes, err := readDenseAuditResponse(ctx, api, compare)
	duration := time.Since(started)
	close(stop)
	peakHeap := <-peak
	if err != nil {
		t.Fatal(err)
	}
	if report.counts != [3]int{rows / 4, rows / 2, rows / 4} || report.matched != rows/4 || paged != (report.detailID != "") {
		t.Fatalf("incomplete dense report: %+v", report)
	}
	stats := map[string]any{
		"paged": paged, "rows_per_side": rows, "payload_bytes": 1024, "differences": report.counts,
		"matched": report.matched, "seconds": duration.Seconds(), "response_bytes": responseBytes,
		"baseline_heap_bytes": baseline, "peak_heap_bytes": peakHeap,
	}
	if paged {
		path := api.URL + "/api/v1/reconcile/reports/" + report.detailID
		defer func() {
			req, _ := http.NewRequest(http.MethodDelete, path, nil)
			res, err := api.Client().Do(req)
			if err != nil {
				t.Error(err)
				return
			}
			res.Body.Close()
			if res.StatusCode != http.StatusNoContent {
				t.Errorf("discard report returned %s", res.Status)
			}
		}()
		files, err := filepath.Glob(filepath.Join(dir, "treesync-report-details-*.sqlite"))
		if err != nil || len(files) != 1 {
			t.Fatalf("expected one retained report file: %v %v", files, err)
		}
		info, err := os.Stat(files[0])
		if err != nil {
			t.Fatal(err)
		}
		stats["detail_file_bytes"] = info.Size()
		for _, page := range []int{1, rows / 100} {
			start := time.Now()
			resp, err := api.Client().Get(fmt.Sprintf("%s?table=%s&page_size=100&page=%d", path, table, page))
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			var result struct {
				Items []model.AuditRowDiff
				Total int
				Page  int
			}
			if err != nil || resp.StatusCode != http.StatusOK || json.Unmarshal(body, &result) != nil ||
				result.Total != rows || result.Page != page || len(result.Items) != 100 || result.Items[0].PKValue == "" {
				t.Fatalf("invalid dense detail page %d: HTTP %s, bytes=%d, err=%v", page, resp.Status, len(body), err)
			}
			stats[fmt.Sprintf("page_%d_bytes", page)] = len(body)
			stats[fmt.Sprintf("page_%d_ms", page)] = time.Since(start).Seconds() * 1000
		}
	}
	emitLoadJSON(t, "dense_audit_report", stats)
}

type denseAuditResponse struct {
	counts   [3]int
	matched  int
	detailID string
}

type denseAuditCounter struct {
	io.Reader
	size int64
}

func (r *denseAuditCounter) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	r.size += int64(n)
	return n, err
}

func readDenseAuditResponse(ctx context.Context, api *httptest.Server, body string) (denseAuditResponse, int64, error) {
	var result denseAuditResponse
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, api.URL+"/api/v1/reconcile/compare", strings.NewReader(body))
	if err != nil {
		return result, 0, err
	}
	res, err := api.Client().Do(req)
	if err != nil {
		return result, 0, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		message, err := io.ReadAll(io.LimitReader(res.Body, 4096))
		return result, 0, fmt.Errorf("compare returned %s: %s %v", res.Status, message, err)
	}
	counted := &denseAuditCounter{Reader: res.Body}
	dec := json.NewDecoder(counted)
	if _, err := dec.Token(); err != nil {
		return result, counted.size, err
	}
	for dec.More() {
		field, err := dec.Token()
		if err != nil {
			return result, counted.size, err
		}
		switch field {
		case "missing_on_target", "mismatched_rows", "extra_on_target":
			kinds := map[any]int{"missing_on_target": 0, "mismatched_rows": 1, "extra_on_target": 2}
			if _, err := dec.Token(); err != nil {
				return result, counted.size, err
			}
			for dec.More() {
				var row json.RawMessage
				if err := dec.Decode(&row); err != nil {
					return result, counted.size, err
				}
				result.counts[kinds[field]]++
			}
			_, err = dec.Token()
		case "matched_count":
			err = dec.Decode(&result.matched)
		case "detail_id":
			err = dec.Decode(&result.detailID)
		case "difference_counts":
			var counts struct{ Missing, Mismatch, Extra int }
			err = dec.Decode(&counts)
			result.counts = [3]int{counts.Missing, counts.Mismatch, counts.Extra}
		default:
			var ignored json.RawMessage
			err = dec.Decode(&ignored)
		}
		if err != nil {
			return result, counted.size, err
		}
	}
	_, err = dec.Token()
	return result, counted.size, err
}
