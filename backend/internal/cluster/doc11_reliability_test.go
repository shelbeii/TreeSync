package cluster

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"path/filepath"
	"strings"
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

type doc11FaultAdapter struct {
	storage.DBAdapter
	storage.BatchCapableAdapter
	storage.ExactRawDeleteBatchAdapter

	failCommitRemaining     atomic.Int32
	failSaveConfigKey       string
	failSaveConfigRemaining atomic.Int32
}

func (f *doc11FaultAdapter) CommitLocalCaptureBatchTx(ctx context.Context, items []storage.BatchCaptureItem, deleteRawUpTo int64) (int, error) {
	if f.failCommitRemaining.Add(-1) >= 0 {
		return 0, errors.New("injected capture batch commit failure")
	}
	return f.BatchCapableAdapter.CommitLocalCaptureBatchTx(ctx, items, deleteRawUpTo)
}

func (f *doc11FaultAdapter) CommitLocalCaptureBatchExactTx(ctx context.Context, items []storage.BatchCaptureItem, deleteRawIDs []int64) (int, error) {
	if f.failCommitRemaining.Add(-1) >= 0 {
		return 0, errors.New("injected exact capture batch commit failure")
	}
	return f.ExactRawDeleteBatchAdapter.CommitLocalCaptureBatchExactTx(ctx, items, deleteRawIDs)
}

func (f *doc11FaultAdapter) AppendOutbox(ctx context.Context, evt *model.SyncEvent) (int64, error) {
	if f.failCommitRemaining.Add(-1) >= 0 {
		return 0, errors.New("injected append outbox failure")
	}
	return f.DBAdapter.AppendOutbox(ctx, evt)
}

func (f *doc11FaultAdapter) SaveConfig(ctx context.Context, key string, version int64, payload []byte) error {
	if key == f.failSaveConfigKey && f.failSaveConfigRemaining.Add(-1) >= 0 {
		return errors.New("injected checkpoint save failure")
	}
	return f.DBAdapter.SaveConfig(ctx, key, version, payload)
}

// Issue 3: Fault-injected WatermarkPollCapture end-to-end crash durability & restart idempotency.
func TestDoc11_WatermarkPollCrashFaultInjection(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	hqDB, err := storage.NewSQLiteAdapter(filepath.Join(tmp, "hq.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer hqDB.Close()

	branchDBPath := filepath.Join(tmp, "branch.db")
	branchDB, err := storage.NewSQLiteAdapter(branchDBPath)
	if err != nil {
		t.Fatal(err)
	}
	defer branchDB.Close()

	ddl := `CREATE TABLE biz_orders (
		order_id TEXT PRIMARY KEY,
		title TEXT NOT NULL,
		updated_at TEXT NOT NULL
	)`
	if err := hqDB.ExecDDL(ctx, ddl); err != nil {
		t.Fatal(err)
	}
	if err := branchDB.ExecDDL(ctx, ddl); err != nil {
		t.Fatal(err)
	}

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "group-hq", Name: "HQ", Role: "group", Online: true},
		{ID: "branch-east", Name: "East", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	ruleList := []*rules.SyncRule{{
		ID: "r-orders", TableName: "biz_orders", Enabled: true, PrimaryKey: "order_id",
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional,
	}}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: ruleList}

	hqEng, err := engine.NewNodeEngine(ctx, "group-hq", hqDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer hqEng.Close()

	faultBranch := &doc11FaultAdapter{
		DBAdapter:                  branchDB,
		BatchCapableAdapter:        branchDB,
		ExactRawDeleteBatchAdapter: branchDB,
		failSaveConfigKey:          "watermark_poll_checkpoint",
	}

	brEng1, err := engine.NewNodeEngine(ctx, "branch-east", faultBranch, topology.CaptureWatermarkPoll, cfg)
	if err != nil {
		t.Fatal(err)
	}

	// Fault 1: Fail BEFORE Outbox commit -> retry must still capture and deliver order O-1.
	if err := branchDB.DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{
		"order_id": "O-1", "title": "before-commit-fault", "updated_at": "2026-12-01T00:00:01Z",
	}); err != nil {
		t.Fatal(err)
	}
	faultBranch.failCommitRemaining.Store(1)
	if _, err := brEng1.DrainLocalChanges(ctx, 50, 5); err == nil {
		t.Fatal("expected injected Outbox commit failure")
	}
	outboxBeforeRetry, err := branchDB.FetchOutboxAfter(ctx, 0, 20)
	if err != nil || len(outboxBeforeRetry) != 0 {
		t.Fatalf("expected 0 outbox rows after failed commit, got %d err=%v", len(outboxBeforeRetry), err)
	}

	// Retry succeeds and emits O-1.
	emitted, err := brEng1.DrainLocalChanges(ctx, 50, 5)
	if err != nil || emitted != 1 {
		t.Fatalf("expected 1 emitted event on retry, got emitted=%d err=%v", emitted, err)
	}

	// Fault 2: Fail AFTER Outbox commit (during watermark_poll_checkpoint Ack persistence),
	// then simulate immediate process crash & cold restart on the same SQLite DB!
	if err := branchDB.DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{
		"order_id": "O-2", "title": "after-commit-crash", "updated_at": "2026-12-01T00:00:02Z",
	}); err != nil {
		t.Fatal(err)
	}
	faultBranch.failSaveConfigRemaining.Store(1)
	if _, err := brEng1.DrainLocalChanges(ctx, 50, 5); err == nil {
		t.Fatal("expected injected checkpoint Ack failure after Outbox commit")
	}
	outboxAfterCrash, err := branchDB.FetchOutboxAfter(ctx, 0, 20)
	if err != nil || len(outboxAfterCrash) != 2 {
		t.Fatalf("expected O-1 and O-2 committed in outbox before Ack crash, got %d err=%v", len(outboxAfterCrash), err)
	}
	brEng1.Close()

	// Cold restart: brand-new NodeEngine + WatermarkPollCapture on the exact same DB.
	brEng2, err := engine.NewNodeEngine(ctx, "branch-east", branchDB, topology.CaptureWatermarkPoll, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer brEng2.Close()

	// Drain on restarted engine MUST NOT emit a duplicate outbox event for O-2 (same deterministic EventID)!
	reEmitted, err := brEng2.DrainLocalChanges(ctx, 50, 5)
	if err != nil {
		t.Fatalf("restarted DrainLocalChanges: %v", err)
	}
	if reEmitted != 0 {
		t.Fatalf("expected 0 duplicate emissions after restart, got %d", reEmitted)
	}
	outboxFinal, err := branchDB.FetchOutboxAfter(ctx, 0, 20)
	if err != nil || len(outboxFinal) != 2 {
		t.Fatalf("expected exactly 2 unique outbox events (O-1, O-2), got %d err=%v", len(outboxFinal), err)
	}

	// Apply outbox to HQ and verify both orders arrive cleanly with zero duplicate effects.
	resp, err := hqEng.ApplyBatch(ctx, "branch-east", outboxFinal)
	if err != nil || resp.Applied != 2 || resp.SkippedIdemp != 0 {
		t.Fatalf("expected 2 applied events on HQ, got %+v err=%v", resp, err)
	}
	row1, err := hqDB.GetRowByPK(ctx, "biz_orders", "order_id", "O-1")
	if err != nil || row1["title"] != "before-commit-fault" {
		t.Fatalf("O-1 mismatch on HQ: %+v err=%v", row1, err)
	}
	row2, err := hqDB.GetRowByPK(ctx, "biz_orders", "order_id", "O-2")
	if err != nil || row2["title"] != "after-commit-crash" {
		t.Fatalf("O-2 mismatch on HQ: %+v err=%v", row2, err)
	}
	for i, wm := range []string{"2026-12-01T00:00:02Z", "2026-12-01T00:00:01Z", "2026-12-01T00:00:02Z"} {
		if err := branchDB.DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{
			"order_id": "O-1", "title": fmt.Sprintf("transition-%d", i+1), "updated_at": wm,
		}); err != nil {
			t.Fatal(err)
		}
		if n, err := brEng2.DrainLocalChanges(ctx, 50, 5); err != nil || n != 1 {
			t.Fatalf("confirmed A→B→A→B must emit each mutation; step %d emitted %d: %v", i+1, n, err)
		}
	}
	later, err := branchDB.FetchOutboxAfter(ctx, outboxFinal[1].SeqID, 10)
	if err != nil || len(later) != 3 {
		t.Fatalf("expected all three later mutations: %+v err=%v", later, err)
	}
	if resp, err := hqEng.ApplyBatch(ctx, "branch-east", later); err != nil || resp.Applied != 3 || resp.SkippedIdemp != 0 {
		t.Fatalf("all repeated-watermark mutations must reach the peer: %+v err=%v", resp, err)
	}
	if row, err := hqDB.GetRowByPK(ctx, "biz_orders", "order_id", "O-1"); err != nil || row["title"] != "transition-3" {
		t.Fatalf("target should contain the final observed mutation: %+v err=%v", row, err)
	}

}

// Issue 6: Byte-budgeted HTTP Pull/Push batch splitting (including asymmetric limits) + oversized single event recovery.
func TestDoc11_HTTPBatchByteBudgetSplitAndOversizedRecovery(t *testing.T) {
	runDirection := func(t *testing.T, direction string, hqLimit, branchLimit, proxyLimit int64) {
		ctx := context.Background()
		tmp := t.TempDir()

		hqDB, err := storage.NewSQLiteAdapter(filepath.Join(tmp, "hq.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer hqDB.Close()
		brDB, err := storage.NewSQLiteAdapter(filepath.Join(tmp, "br.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer brDB.Close()

		ddl := `CREATE TABLE wide_rows (id TEXT PRIMARY KEY, payload TEXT NOT NULL)`
		if err := hqDB.ExecDDL(ctx, ddl); err != nil {
			t.Fatal(err)
		}
		if err := brDB.ExecDDL(ctx, ddl); err != nil {
			t.Fatal(err)
		}

		topo, err := topology.NewTopology(1, []*topology.Node{
			{ID: "group-hq", Name: "HQ", Role: "group", Online: true},
			{ID: "branch-east", Name: "East", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		ruleList := []*rules.SyncRule{{
			ID: "r-wide", TableName: "wide_rows", Enabled: true, PrimaryKey: "id",
			ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional,
		}}
		cfg1 := &model.ClusterConfig{Version: 1, Topology: topo, Rules: ruleList}

		hqEng, err := engine.NewNodeEngine(ctx, "group-hq", hqDB, topology.CaptureTriggerOutbox, cfg1)
		if err != nil {
			t.Fatal(err)
		}
		defer hqEng.Close()
		brEng, err := engine.NewNodeEngine(ctx, "branch-east", brDB, topology.CaptureTriggerOutbox, cfg1)
		if err != nil {
			t.Fatal(err)
		}
		defer brEng.Close()

		hqAgent := server.NewNodeAgent(hqEng, "doc11-budget-secret", false, time.Second)
		brAgent := server.NewNodeAgent(brEng, "doc11-budget-secret", false, time.Second)
		hqAddr, err := hqAgent.ListenAndServe("127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer hqAgent.Stop()
		brAddr, err := brAgent.ListenAndServe("127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer brAgent.Stop()

		var rejected atomic.Int32
		if proxyLimit > 0 {
			target, err := url.Parse(brAddr)
			if err != nil {
				t.Fatal(err)
			}
			reverse := httputil.NewSingleHostReverseProxy(target)
			proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/v1/sync/push" {
					reverse.ServeHTTP(w, r)
					return
				}
				wire, err := io.ReadAll(r.Body)
				r.Body.Close()
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				r.Body = io.NopCloser(bytes.NewReader(wire))
				size := int64(len(wire))
				if r.Header.Get("Content-Encoding") == "gzip" {
					gz, err := gzip.NewReader(bytes.NewReader(wire))
					if err != nil {
						http.Error(w, err.Error(), http.StatusBadRequest)
						return
					}
					size, err = io.Copy(io.Discard, gz)
					gz.Close()
					if err != nil {
						http.Error(w, err.Error(), http.StatusBadRequest)
						return
					}
				}
				if size > proxyLimit {
					rejected.Add(1)
					http.Error(w, "Request Entity Too Large", http.StatusRequestEntityTooLarge)
					return
				}
				reverse.ServeHTTP(w, r)
			}))
			defer proxy.Close()
			brAddr = proxy.URL
		}

		topo2 := topo.Clone()
		topo2.Nodes["group-hq"].Endpoint = hqAddr
		topo2.Nodes["branch-east"].Endpoint = brAddr
		cfg2 := &model.ClusterConfig{Version: 2, Topology: topo2, Rules: ruleList}
		if err := hqEng.HotReloadConfig(ctx, cfg2); err != nil {
			t.Fatal(err)
		}
		if err := brEng.HotReloadConfig(ctx, cfg2); err != nil {
			t.Fatal(err)
		}

		hqAgent.SetMaxHTTPBodyBytes(hqLimit)
		brAgent.SetMaxHTTPBodyBytes(branchLimit)

		var srcDB, dstDB *storage.SQLiteAdapter
		var srcEng *engine.NodeEngine
		if direction == "pull" {
			// Child (branch-east) writes -> Parent (HQ) pulls via hqAgent.SyncOnce (TransportParentPullPush).
			srcDB, dstDB, srcEng = brDB, hqDB, brEng
		} else {
			// Parent (HQ) writes -> Parent (HQ) pushes to Child (branch-east) via hqAgent.SyncOnce.
			srcDB, dstDB, srcEng = hqDB, brDB, hqEng
		}

		if proxyLimit > 0 {
			for i, size := range []int{48 * 1024, 20 * 1024} {
				id := fmt.Sprintf("proxy-%d", i)
				if err := srcDB.DirectUpsertRow(ctx, "wide_rows", "id", map[string]any{"id": id, "payload": strings.Repeat("X", size)}); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := srcEng.DrainLocalChanges(ctx, 100, 10); err != nil {
				t.Fatal(err)
			}
			for range 3 {
				if err := hqAgent.SyncOnce(ctx); err != nil {
					t.Fatalf("hintless 413 should split by event count: %v", err)
				}
			}
			rows, err := dstDB.QueryRows(ctx, "wide_rows", "id", "", 10)
			if err != nil || len(rows) != 2 || rejected.Load() == 0 || len(hqAgent.BlockedOversizedEvents()) != 0 {
				t.Fatalf("two admissible rows must sync after hintless 413: rows=%d rejections=%d blocked=%+v err=%v", len(rows), rejected.Load(), hqAgent.BlockedOversizedEvents(), err)
			}
			return
		}

		// Group 1: 12 wide rows (~3 KiB each), total > 36 KiB against 12 KiB HTTP limit.
		payload3K := strings.Repeat("W", 3072)
		for i := 1; i <= 12; i++ {
			id := fmt.Sprintf("WIDE-%02d", i)
			if err := srcDB.DirectUpsertRow(ctx, "wide_rows", "id", map[string]any{"id": id, "payload": payload3K}); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := srcEng.DrainLocalChanges(ctx, 100, 10); err != nil {
			t.Fatal(err)
		}

		// Run SyncOnce until caught up (byte-budgeted splitting auto-drains all 12 rows).
		for round := 0; round < 20; round++ {
			if err := hqAgent.SyncOnce(ctx); err != nil {
				t.Fatalf("Group 1 %s SyncOnce round %d failed unexpectedly: %v", direction, round, err)
			}
			rows, err := dstDB.QueryRows(ctx, "wide_rows", "id", "", 100)
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) == 12 {
				break
			}
		}
		rows, err := dstDB.QueryRows(ctx, "wide_rows", "id", "", 100)
		if err != nil || len(rows) != 12 {
			t.Fatalf("Group 1 %s expected 12 synced wide rows, got %d err=%v", direction, len(rows), err)
		}
		if snap := hqAgent.CircuitBreaker().Snapshot()["branch-east"]; snap.State != "" && snap.State != "CLOSED" {
			t.Fatalf("Group 1 %s circuit breaker must stay CLOSED, got %+v", direction, snap)
		}

		// Group 2: [OK-1 (1 KiB), BIG-1 (20 KiB > 12 KiB), OK-2 (1 KiB)]
		if err := srcDB.DirectUpsertRow(ctx, "wide_rows", "id", map[string]any{"id": "OK-1", "payload": strings.Repeat("A", 1024)}); err != nil {
			t.Fatal(err)
		}
		if err := srcDB.DirectUpsertRow(ctx, "wide_rows", "id", map[string]any{"id": "BIG-1", "payload": strings.Repeat("B", 20*1024)}); err != nil {
			t.Fatal(err)
		}
		if err := srcDB.DirectUpsertRow(ctx, "wide_rows", "id", map[string]any{"id": "OK-2", "payload": strings.Repeat("C", 1024)}); err != nil {
			t.Fatal(err)
		}
		if _, err := srcEng.DrainLocalChanges(ctx, 100, 10); err != nil {
			t.Fatal(err)
		}

		for round := 0; round < 5; round++ {
			_ = hqAgent.SyncOnce(ctx)
			if blocked := hqAgent.BlockedOversizedEvents(); len(blocked) > 0 {
				break
			}
		}
		blocked := hqAgent.BlockedOversizedEvents()
		if len(blocked) == 0 {
			t.Fatalf("Group 2 %s did not record BlockedOversizedEvents for BIG-1", direction)
		}
		gotOversized := blocked[0]
		if gotOversized.TableName != "wide_rows" || gotOversized.PKValue != "BIG-1" || gotOversized.EventBytes <= gotOversized.MaxBytes {
			t.Fatalf("unexpected OversizedEventError diagnostics: %+v", gotOversized)
		}

		// OK-1 MUST have synced and committed; BIG-1 and OK-2 MUST NOT have been skipped!
		if r, err := dstDB.GetRowByPK(ctx, "wide_rows", "id", "OK-1"); err != nil || r == nil {
			t.Fatalf("OK-1 should have synced before oversized BIG-1, got %+v err=%v", r, err)
		}
		if r, err := dstDB.GetRowByPK(ctx, "wide_rows", "id", "BIG-1"); err != nil || r != nil {
			t.Fatalf("BIG-1 must not be present yet, got %+v err=%v", r, err)
		}
		if r, err := dstDB.GetRowByPK(ctx, "wide_rows", "id", "OK-2"); err != nil || r != nil {
			t.Fatalf("OK-2 must not skip ahead of BIG-1, got %+v err=%v", r, err)
		}
		// Circuit breaker MUST NOT trip on oversized payload errors!
		if snap := hqAgent.CircuitBreaker().Snapshot()["branch-east"]; snap.State != "" && snap.State != "CLOSED" {
			t.Fatalf("Group 2 %s circuit breaker must NOT trip on 413/OversizedEventError, got %+v", direction, snap)
		}

		// Raise HTTP body limit to 64 KiB on both nodes -> sync resumes cleanly from original cursor!
		hqAgent.SetMaxHTTPBodyBytes(64 * 1024)
		brAgent.SetMaxHTTPBodyBytes(64 * 1024)
		for round := 0; round < 5; round++ {
			if err := hqAgent.SyncOnce(ctx); err != nil {
				t.Fatalf("Recovery %s SyncOnce round %d failed: %v", direction, round, err)
			}
		}
		for _, id := range []string{"OK-1", "BIG-1", "OK-2"} {
			if r, err := dstDB.GetRowByPK(ctx, "wide_rows", "id", id); err != nil || r == nil {
				t.Fatalf("Recovery %s missing %s after raising body limit: %+v err=%v", direction, id, r, err)
			}
		}
		if blocked := hqAgent.BlockedOversizedEvents(); len(blocked) != 0 {
			t.Fatalf("expected BlockedOversizedEvents cleared after recovery, got %+v", blocked)
		}
	}

	t.Run("pull_symmetric_12k", func(t *testing.T) { runDirection(t, "pull", 12*1024, 12*1024, 0) })
	t.Run("push_symmetric_12k", func(t *testing.T) { runDirection(t, "push", 12*1024, 12*1024, 0) })
	t.Run("push_asymmetric_receiver_smaller", func(t *testing.T) { runDirection(t, "push", 64*1024, 12*1024, 0) })
	t.Run("pull_asymmetric_client_smaller", func(t *testing.T) { runDirection(t, "pull", 12*1024, 64*1024, 0) })
	t.Run("push_proxy_413_without_size_hint", func(t *testing.T) { runDirection(t, "push", 128*1024, 128*1024, 64*1024) })
}

// Issue 7: 6-node cluster federated query coverage reporting (offline + timeout + instant recovery).
func TestDoc11_ClusterQueryNodeCoverage(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	const secret = "doc11-cov-secret"

	nodeSpecs := []struct {
		id, name, role, parent string
	}{
		{"group-hq", "Group HQ", "group", ""},
		{"branch-east", "Branch East", "branch", "group-hq"},
		{"branch-west", "Branch West", "branch", "group-hq"},
		{"station-e1", "Station E1", "station", "branch-east"},
		{"station-e2", "Station E2", "station", "branch-east"},
		{"station-w1", "Station W1", "station", "branch-west"},
	}

	var nodes []*topology.Node
	for _, s := range nodeSpecs {
		nodes = append(nodes, &topology.Node{
			ID: s.id, Name: s.name, Role: s.role, ParentID: s.parent,
			TransportMode: topology.TransportParentPullPush, Online: true,
		})
	}
	topo, err := topology.NewTopology(1, nodes)
	if err != nil {
		t.Fatal(err)
	}
	cfg1 := &model.ClusterConfig{Version: 1, Topology: topo}

	dbs := make(map[string]*storage.SQLiteAdapter, len(nodeSpecs))
	engines := make(map[string]*engine.NodeEngine, len(nodeSpecs))
	agents := make(map[string]*server.NodeAgent, len(nodeSpecs))
	addrs := make(map[string]string, len(nodeSpecs))

	for _, s := range nodeSpecs {
		db, err := storage.NewSQLiteAdapter(filepath.Join(tmp, s.id+".db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		eng, err := engine.NewNodeEngine(ctx, s.id, db, topology.CaptureTriggerOutbox, cfg1)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { eng.Close() })
		ag := server.NewNodeAgent(eng, secret, false, time.Second)
		addr, err := ag.ListenAndServe("127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		dbs[s.id] = db
		engines[s.id] = eng
		agents[s.id] = ag
		addrs[s.id] = addr
		if s.id != "station-w1" {
			t.Cleanup(func() { ag.Stop() })
		}
	}

	topo2 := topo.Clone()
	for id, addr := range addrs {
		topo2.Nodes[id].Endpoint = addr
	}
	cfg2 := &model.ClusterConfig{Version: 2, Topology: topo2}
	for _, eng := range engines {
		if err := eng.HotReloadConfig(ctx, cfg2); err != nil {
			t.Fatal(err)
		}
	}

	// Standalone manager holds ONLY group-hq locally; the other 5 nodes are real remote HTTP agents!
	mgr := NewStandaloneManager(agents["group-hq"], cfg2)
	defer mgr.Close()

	// Seed 1 pending conflict and 1 pending DLQ item on station-w1 before taking it offline.
	if err := dbs["station-w1"].SaveConflict(ctx, model.ConflictRecord{
		ConflictID: "cf-w1-1", TableName: "biz_orders", PKValue: "O-99",
		Status: "PENDING", Resolution: "MANUAL", CreatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := dbs["station-w1"].SaveDLQ(ctx, model.DLQRecord{
		DLQID: "dlq-w1-1", EventID: "evt-w1-1", TableName: "biz_orders", PKValue: "O-99",
		Status: "PENDING", ErrorMsg: "unique conflict", CreatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}

	// Case A: Stop station-w1 -> connection refused ("offline"). 5 healthy nodes have 0 conflicts/DLQ.
	agents["station-w1"].Stop()

	cfAll := mgr.QueryConflictsPaged(ctx, "", "PENDING", "", 1, 20)
	if cfAll.Coverage.Scope != "all" || cfAll.Coverage.RequestedNodes != 6 || cfAll.Coverage.QueriedNodes != 5 ||
		cfAll.Coverage.Complete || cfAll.Coverage.CountScope != CountScopeReachable {
		t.Fatalf("Case A conflicts coverage mismatch: %+v", cfAll.Coverage)
	}
	if len(cfAll.Coverage.MissingNodes) != 1 || cfAll.Coverage.MissingNodes[0] != "station-w1" {
		t.Fatalf("Case A missing_nodes mismatch: %+v", cfAll.Coverage.MissingNodes)
	}
	dlqAll := mgr.QueryDLQPaged(ctx, "", "PENDING", "", 1, 20, false)
	if dlqAll.Coverage.QueriedNodes != 5 || dlqAll.Coverage.RequestedNodes != 6 || dlqAll.Coverage.Complete || dlqAll.Coverage.CountScope != CountScopeReachable {
		t.Fatalf("Case A DLQ coverage mismatch: %+v", dlqAll.Coverage)
	}
	evtAll := mgr.QueryEventsPaged(ctx, "", "", "", 1, 20, false)
	if evtAll.Coverage.QueriedNodes != 5 || evtAll.Coverage.RequestedNodes != 6 || evtAll.Coverage.Complete || evtAll.Coverage.CountScope != CountScopeReachable {
		t.Fatalf("Case A Events coverage mismatch: %+v", evtAll.Coverage)
	}

	// Single-node query targeting the unreachable station-w1 MUST explicitly report 0/1 & no_reachable_nodes!
	cfSingle := mgr.QueryConflictsPaged(ctx, "station-w1", "PENDING", "", 1, 20)
	if cfSingle.Coverage.Scope != "single" || cfSingle.Coverage.RequestedNodes != 1 || cfSingle.Coverage.QueriedNodes != 0 ||
		cfSingle.Coverage.Complete || cfSingle.Coverage.CountScope != CountScopeNone ||
		len(cfSingle.Coverage.Nodes) != 1 || cfSingle.Coverage.Nodes[0].Status != NodeQueryOffline {
		t.Fatalf("Case A single-node coverage mismatch: %+v", cfSingle.Coverage)
	}

	// Case B: Point station-w1 at a hung blackhole HTTP server -> MUST report status="timeout".
	blockCh := make(chan struct{})
	blackhole := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-blockCh:
		case <-r.Context().Done():
		}
	}))
	defer blackhole.Close()
	defer close(blockCh)

	if _, err := mgr.UpdateNode(ctx, "station-w1", &topology.Node{
		ID: "station-w1", Name: "Station W1", Role: "station", ParentID: "branch-west",
		Endpoint: blackhole.URL, TransportMode: topology.TransportParentPullPush, Online: true,
	}); err != nil {
		t.Fatal(err)
	}
	shortCtx, cancel := context.WithTimeout(ctx, 350*time.Millisecond)
	defer cancel()
	cfTimeout := mgr.QueryConflictsPaged(shortCtx, "station-w1", "PENDING", "", 1, 20)
	if cfTimeout.Coverage.QueriedNodes != 0 || cfTimeout.Coverage.Complete ||
		len(cfTimeout.Coverage.Nodes) != 1 || cfTimeout.Coverage.Nodes[0].Status != NodeQueryTimeout {
		t.Fatalf("Case B expected timeout status for hung node, got %+v", cfTimeout.Coverage)
	}

	// Case C: Restore station-w1 on a fresh listener -> next query IMMEDIATELY recovers to 6/6, complete=true,
	// and surfaces the seeded conflict & DLQ record from station-w1!
	restoredAgent := server.NewNodeAgent(engines["station-w1"], secret, false, time.Second)
	restoredAddr, err := restoredAgent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer restoredAgent.Stop()

	if _, err := mgr.UpdateNode(ctx, "station-w1", &topology.Node{
		ID: "station-w1", Name: "Station W1", Role: "station", ParentID: "branch-west",
		Endpoint: restoredAddr, TransportMode: topology.TransportParentPullPush, Online: true,
	}); err != nil {
		t.Fatal(err)
	}

	cfRecovered := mgr.QueryConflictsPaged(ctx, "", "PENDING", "", 1, 20)
	if !cfRecovered.Coverage.Complete || cfRecovered.Coverage.QueriedNodes != 6 || cfRecovered.Coverage.RequestedNodes != 6 ||
		cfRecovered.Coverage.CountScope != CountScopeAllRequested || cfRecovered.PendingTotal != 1 || len(cfRecovered.Conflicts) != 1 {
		t.Fatalf("Case C conflicts did not recover cleanly: total=%d pending=%d cov=%+v",
			cfRecovered.Total, cfRecovered.PendingTotal, cfRecovered.Coverage)
	}
	dlqRecovered := mgr.QueryDLQPaged(ctx, "", "PENDING", "", 1, 20, false)
	if !dlqRecovered.Coverage.Complete || dlqRecovered.Coverage.QueriedNodes != 6 || dlqRecovered.PendingTotal != 1 || len(dlqRecovered.Items) != 1 {
		t.Fatalf("Case C DLQ did not recover cleanly: pending=%d cov=%+v", dlqRecovered.PendingTotal, dlqRecovered.Coverage)
	}
	var emptyJSON atomic.Bool
	invalidPage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if emptyJSON.Load() {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, "{}")
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer invalidPage.Close()
	if _, err := mgr.UpdateNode(ctx, "station-w1", &topology.Node{
		ID: "station-w1", Name: "Station W1", Role: "station", ParentID: "branch-west",
		Endpoint: invalidPage.URL, TransportMode: topology.TransportParentPullPush, Online: true,
	}); err != nil {
		t.Fatal(err)
	}

	for _, malformedJSON := range []bool{false, true} {
		emptyJSON.Store(malformedJSON)
		pages := map[string]QueryCoverage{
			"conflicts": mgr.QueryConflictsPaged(ctx, "", "PENDING", "", 1, 20).Coverage,
			"dlq":       mgr.QueryDLQPaged(ctx, "", "PENDING", "", 1, 20, false).Coverage,
			"events":    mgr.QueryEventsPaged(ctx, "", "", "", 1, 20, false).Coverage,
		}
		for name, cov := range pages {
			if cov.Complete || cov.QueriedNodes != 5 || cov.RequestedNodes != 6 ||
				cov.CountScope != CountScopeReachable || len(cov.MissingNodes) != 1 || cov.MissingNodes[0] != "station-w1" {
				t.Fatalf("%s invalid successful response must reduce coverage: %+v", name, cov)
			}
			for _, node := range cov.Nodes {
				if node.NodeID == "station-w1" && node.Status != NodeQueryFailed {
					t.Fatalf("%s malformed page is a query failure: %+v", name, node)
				}
			}
		}
	}
}
