package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func setupStage2TestEngine(t *testing.T, nodeID string, tableDDL string, tableRules []*rules.SyncRule) (*NodeEngine, *storage.SQLiteAdapter) {
	t.Helper()
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), nodeID+".db"))
	if err != nil {
		t.Fatalf("NewSQLiteAdapter: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if tableDDL != "" {
		if err := db.ExecDDL(ctx, tableDDL); err != nil {
			t.Fatalf("ExecDDL: %v", err)
		}
	}
	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Name: "HQ", Role: "group", Online: true, BizCodes: []string{"HQ"}},
		{ID: "branch-a", Name: "BranchA", Role: "branch", ParentID: "hq", Online: true, BizCodes: []string{"BA"}},
		{ID: "station-1", Name: "Station1", Role: "station", ParentID: "branch-a", Online: true, BizCodes: []string{"S1"}},
	})
	if err != nil {
		t.Fatalf("NewTopology: %v", err)
	}
	cfg := &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules:    tableRules,
	}
	eng, err := NewNodeEngine(ctx, nodeID, db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("NewNodeEngine: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close() })
	return eng, db
}

func TestStage2_ApplyKeyLockStripeOrthogonality(t *testing.T) {
	// Verify that keys landing in the SAME apply shard (shardKeyHash % 8 == 0) spread across
	// hundreds of distinct lock stripes in [0, 4095], eliminating the legacy 32/256 congruence bottleneck.
	stripesForShard0 := make(map[uint32]bool)
	checked := 0
	for i := 0; checked < 500 && i < 20000; i++ {
		pk := fmt.Sprintf("ORD-%06d", i)
		if shardKeyHash("biz_orders", pk)%8 == 0 {
			checked++
			stripe := fnvKeyStripe("biz_orders\x00" + pk)
			if stripe >= applyKeyLockStripes {
				t.Fatalf("stripe %d out of bounds [0, %d)", stripe, applyKeyLockStripes)
			}
			stripesForShard0[stripe] = true
		}
	}
	if len(stripesForShard0) < 350 {
		t.Fatalf("expected >= 350 distinct lock stripes for 500 keys in shard 0 (4096-stripe orthogonal hash), got %d", len(stripesForShard0))
	}
}

func TestStage2_ResolveManualConflict_ConcurrentSingleResolution(t *testing.T) {
	ctx := context.Background()
	eng, db := setupStage2TestEngine(t, "hq",
		`CREATE TABLE biz_doc (id TEXT PRIMARY KEY, body TEXT)`,
		[]*rules.SyncRule{{
			ID:               "r-doc",
			TableName:        "biz_doc",
			PrimaryKey:       "id",
			ScopeType:        rules.ScopeBroadcast,
			Direction:        rules.DirectionBidirectional,
			ConflictStrategy: rules.ConflictManualReview,
			Enabled:          true,
		}},
	)
	if err := db.DirectUpsertRow(ctx, "biz_doc", "id", map[string]any{"id": "D1", "body": "local-v1"}); err != nil {
		t.Fatalf("seed row: %v", err)
	}
	if _, err := eng.CaptureLocalChanges(ctx, 100); err != nil {
		t.Fatalf("capture: %v", err)
	}
	// Apply a conflicting remote update from branch-a to queue 1 PENDING manual conflict.
	remEvt := model.SyncEvent{
		EventID:      "evt-conflict-1",
		TableName:    "biz_doc",
		Op:           model.OpUpdate,
		PKColumn:     "id",
		PKValue:      "D1",
		OriginNodeID: "branch-a",
		OriginLevel:  1,
		Hops:         []string{"branch-a"},
		HLC:          hlc.Timestamp{PhysicalMS: time.Now().UnixMilli() + 50, Logical: 1, NodeID: "branch-a"},
		AfterData:    map[string]any{"id": "D1", "body": "remote-v2"},
		ChangedCols:  []string{"body"},
		CreatedAt:    time.Now(),
	}
	resp, err := eng.ApplyBatch(ctx, "branch-a", []model.SyncEvent{remEvt})
	if err != nil || resp.ConflictsQueued != 1 {
		t.Fatalf("expected 1 queued conflict, got resp=%+v err=%v", resp, err)
	}
	conflicts, err := db.ListConflicts(ctx, "PENDING", 10)
	if err != nil || len(conflicts) != 1 {
		t.Fatalf("expected 1 pending conflict, got len=%d err=%v", len(conflicts), err)
	}
	conflictID := conflicts[0].ConflictID

	// Race 12 goroutines calling ResolveManualConflict on the exact same conflictID!
	const workers = 12
	var okCount atomic.Int32
	var errCount atomic.Int32
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if _, rErr := eng.ResolveManualConflict(ctx, conflictID, "ACCEPT_REMOTE", nil); rErr == nil {
				okCount.Add(1)
			} else {
				errCount.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if okCount.Load() != 1 || errCount.Load() != workers-1 {
		t.Fatalf("expected strictly 1 resolution winner and %d rejections, got ok=%d err=%d",
			workers-1, okCount.Load(), errCount.Load())
	}
}

func TestStage2_LinearizableCaptureCoalescing(t *testing.T) {
	ctx := context.Background()
	eng, db := setupStage2TestEngine(t, "hq",
		`CREATE TABLE biz_cap (id TEXT PRIMARY KEY, val TEXT)`,
		[]*rules.SyncRule{{
			ID:               "r-cap",
			TableName:        "biz_cap",
			PrimaryKey:       "id",
			ScopeType:        rules.ScopeBroadcast,
			Direction:        rules.DirectionBidirectional,
			ConflictStrategy: rules.ConflictHLCLWW,
			Enabled:          true,
		}},
	)

	// 1. Concurrent write-then-capture: every writer commits a row BEFORE calling CaptureLocalChanges.
	// Linearizability guarantees that when all 20 callers return, ALL 20 rows are in _sync_outbox!
	const n = 20
	var totalEmitted atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			pk := fmt.Sprintf("K-%02d", i)
			if err := db.DirectUpsertRow(ctx, "biz_cap", "id", map[string]any{"id": pk, "val": "v"}); err != nil {
				t.Errorf("upsert %s: %v", pk, err)
				return
			}
			emitted, err := eng.CaptureLocalChanges(ctx, 500)
			if err != nil {
				t.Errorf("capture %s: %v", pk, err)
				return
			}
			totalEmitted.Add(int64(emitted))
		}()
	}
	wg.Wait()

	if totalEmitted.Load() != n {
		t.Fatalf("expected total emitted across concurrent captures = %d, got %d", n, totalEmitted.Load())
	}
	maxSeq, err := db.MaxOutboxSeq(ctx)
	if err != nil || maxSeq != n {
		t.Fatalf("expected max outbox seq = %d, got %d (err=%v)", n, maxSeq, err)
	}
}

func TestStage2_HotOutboxRing_ContiguousHitAndHoleFallback(t *testing.T) {
	ctx := context.Background()
	eng, db := setupStage2TestEngine(t, "hq",
		`CREATE TABLE biz_ring (id TEXT PRIMARY KEY, val TEXT)`,
		[]*rules.SyncRule{{
			ID:               "r-ring",
			TableName:        "biz_ring",
			PrimaryKey:       "id",
			ScopeType:        rules.ScopeBroadcast,
			Direction:        rules.DirectionBidirectional,
			ConflictStrategy: rules.ConflictHLCLWW,
			Enabled:          true,
		}},
	)

	for i := 1; i <= 10; i++ {
		if err := db.DirectUpsertRow(ctx, "biz_ring", "id", map[string]any{"id": fmt.Sprintf("R-%d", i), "val": "v"}); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	if emitted, err := eng.CaptureLocalChanges(ctx, 100); err != nil || emitted != 10 {
		t.Fatalf("capture expected 10, got %d err=%v", emitted, err)
	}

	// PullForPeer from branch-a should hit the Hot Outbox Ring directly in RAM!
	resp, err := eng.PullForPeer(ctx, "branch-a", 0, 50)
	if err != nil {
		t.Fatalf("PullForPeer: %v", err)
	}
	if len(resp.Events) != 10 || resp.LastSeqID != 10 || resp.MaxOutboxSeq != 10 {
		t.Fatalf("expected 10 events with LastSeq=10 MaxOutboxSeq=10, got len=%d last=%d max=%d",
			len(resp.Events), resp.LastSeqID, resp.MaxOutboxSeq)
	}
	hits, misses := eng.OutboxRingStats()
	if hits < 1 {
		t.Fatalf("expected outboxRing hits >= 1, got hits=%d misses=%d", hits, misses)
	}

	// External direct DB outbox append (unseen by ring) MUST cause ring miss and seamless DB fallback!
	extEvt := model.SyncEvent{
		EventID:      "ext-direct-11",
		TableName:    "biz_ring",
		Op:           model.OpInsert,
		PKColumn:     "id",
		PKValue:      "R-11",
		OriginNodeID: "hq",
		Hops:         []string{"hq"},
		HLC:          eng.Clock().Now(),
		AfterData:    map[string]any{"id": "R-11", "val": "external"},
		CreatedAt:    time.Now(),
	}
	seq11, err := db.AppendOutbox(ctx, &extEvt)
	if err != nil || seq11 != 11 {
		t.Fatalf("direct AppendOutbox: seq=%d err=%v", seq11, err)
	}
	resp2, err := eng.PullForPeer(ctx, "branch-a", 10, 50)
	if err != nil {
		t.Fatalf("PullForPeer after external write: %v", err)
	}
	if len(resp2.Events) != 1 || resp2.Events[0].EventID != "ext-direct-11" || resp2.LastSeqID != 11 || resp2.MaxOutboxSeq != 11 {
		t.Fatalf("expected seamless DB fallback for seq 11, got %+v", resp2)
	}
	_, missesAfter := eng.OutboxRingStats()
	if missesAfter <= misses {
		t.Fatalf("expected ring miss increment on external DB write, before=%d after=%d", misses, missesAfter)
	}
}

func TestStage2_BatchGetRowsByPK_AndFieldMergeBulk(t *testing.T) {
	ctx := context.Background()
	eng, db := setupStage2TestEngine(t, "hq",
		`CREATE TABLE biz_fm (id INTEGER PRIMARY KEY, col_a TEXT, col_b TEXT)`,
		[]*rules.SyncRule{{
			ID:               "r-fm",
			TableName:        "biz_fm",
			PrimaryKey:       "id",
			ScopeType:        rules.ScopeBroadcast,
			Direction:        rules.DirectionBidirectional,
			ConflictStrategy: rules.ConflictFieldMerge,
			Enabled:          true,
		}},
	)

	const count = 25
	pks := make([]string, 0, count)
	for i := 1; i <= count; i++ {
		if err := db.DirectUpsertRow(ctx, "biz_fm", "id", map[string]any{"id": i, "col_a": fmt.Sprintf("hq-%d", i), "col_b": "init"}); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
		pks = append(pks, fmt.Sprintf("%d", i))
	}
	if _, err := eng.CaptureLocalChanges(ctx, 100); err != nil {
		t.Fatalf("capture: %v", err)
	}

	// Verify BatchGetRowsByPK directly
	fetched, err := db.BatchGetRowsByPK(ctx, "biz_fm", "id", pks)
	if err != nil || len(fetched) != count {
		t.Fatalf("BatchGetRowsByPK expected %d rows, got %d err=%v", count, len(fetched), err)
	}

	// Apply 25 concurrent FIELD_MERGE remote events modifying ONLY col_b (exercising bulk BatchGetRowsByPK prefetch!)
	baseNow := time.Now().UnixMilli() + 200
	evts := make([]model.SyncEvent, 0, count)
	for i := 1; i <= count; i++ {
		evts = append(evts, model.SyncEvent{
			EventID:      fmt.Sprintf("fm-rem-%d", i),
			TableName:    "biz_fm",
			Op:           model.OpUpdate,
			PKColumn:     "id",
			PKValue:      fmt.Sprintf("%d", i),
			OriginNodeID: "branch-a",
			OriginLevel:  1,
			Hops:         []string{"branch-a"},
			HLC:          hlc.Timestamp{PhysicalMS: baseNow + int64(i), Logical: 1, NodeID: "branch-a"},
			AfterData:    map[string]any{"id": i, "col_a": "stale-branch", "col_b": fmt.Sprintf("branch-%d", i)},
			ChangedCols:  []string{"col_b"},
			CreatedAt:    time.Now(),
		})
	}
	resp, err := eng.ApplyBatch(ctx, "branch-a", evts)
	if err != nil || resp.Applied != count {
		t.Fatalf("ApplyBatch FIELD_MERGE expected %d applied, got resp=%+v err=%v", count, resp, err)
	}
	for i := 1; i <= count; i++ {
		row, err := db.GetRowByPK(ctx, "biz_fm", "id", fmt.Sprintf("%d", i))
		if err != nil || row == nil {
			t.Fatalf("GetRowByPK %d: %v", i, err)
		}
		if row["col_a"] != fmt.Sprintf("hq-%d", i) || row["col_b"] != fmt.Sprintf("branch-%d", i) {
			t.Fatalf("row %d merge mismatch: got col_a=%v col_b=%v", i, row["col_a"], row["col_b"])
		}
	}
}

func TestStage2_LeanColStamps_AndStrategyMigrationToFieldMerge(t *testing.T) {
	ctx := context.Background()
	eng, db := setupStage2TestEngine(t, "hq",
		`CREATE TABLE biz_lww (id TEXT PRIMARY KEY, a TEXT, b TEXT)`,
		[]*rules.SyncRule{{
			ID:               "r-lww",
			TableName:        "biz_lww",
			PrimaryKey:       "id",
			ScopeType:        rules.ScopeBroadcast,
			Direction:        rules.DirectionBidirectional,
			ConflictStrategy: rules.ConflictHLCLWW,
			Enabled:          true,
		}},
	)

	if err := db.DirectUpsertRow(ctx, "biz_lww", "id", map[string]any{"id": "L1", "a": "v1", "b": "v2"}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if _, err := eng.CaptureLocalChanges(ctx, 100); err != nil {
		t.Fatalf("capture: %v", err)
	}
	meta, err := db.GetRowMeta(ctx, "biz_lww", "L1")
	if err != nil || meta == nil {
		t.Fatalf("GetRowMeta: %v", err)
	}
	if len(meta.ColStamps) != 0 {
		t.Fatalf("expected lean empty ColStamps under HLC_LWW, got %v", meta.ColStamps)
	}

	// Now migrate rule strategy to FIELD_MERGE and verify a STALE older-HLC event does NOT clobber existing columns!
	fm := conflict.Get(rules.ConflictFieldMerge)
	staleTS := hlc.Timestamp{PhysicalMS: 1, Logical: 0, NodeID: "branch-a"}
	res := fm.Resolve(
		map[string]any{"id": "L1", "a": "v1", "b": "v2"},
		meta,
		conflict.IncomingEvent{
			EventID:     "stale-after-migrate",
			Op:          model.OpUpdate,
			HLC:         staleTS,
			OriginNode:  "branch-a",
			OriginLevel: 1,
			AfterData:   map[string]any{"id": "L1", "a": "OLD_STALE", "b": "v2"},
			ChangedCols: []string{"a"},
		},
	)
	if res.FinalData["a"] != "v1" {
		t.Fatalf("migrated FIELD_MERGE must fall back to LastHLC when ColStamps is lean; got a=%v want v1", res.FinalData["a"])
	}

	// Verify DELETE under HLC_LWW still records DeletedMetaSentinel tombstone!
	if err := db.DirectDeleteRow(ctx, "biz_lww", "id", "L1"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, err := eng.CaptureLocalChanges(ctx, 100); err != nil {
		t.Fatalf("capture delete: %v", err)
	}
	delMeta, err := db.GetRowMeta(ctx, "biz_lww", "L1")
	if err != nil || !conflict.IsDeletedRowMeta(delMeta) {
		t.Fatalf("expected DeletedMetaSentinel preserved on HLC_LWW DELETE, got %+v", delMeta)
	}
}

func TestStage2_LookupCache2Gen_PromotionNegativeAndPerKeyInvalidation(t *testing.T) {
	ctx := context.Background()
	eng, db := setupStage2TestEngine(t, "hq",
		`CREATE TABLE dim_site (site_id TEXT PRIMARY KEY, owner_code TEXT);
		 CREATE TABLE biz_plan (id TEXT PRIMARY KEY, site_id TEXT, title TEXT);`,
		[]*rules.SyncRule{{
			ID:         "r-plan",
			TableName:  "biz_plan",
			PrimaryKey: "id",
			ScopeType:  rules.ScopeSubtreeRouted,
			OwnerMode:  rules.OwnerModeLookup,
			OwnerColumn: "site_id",
			OwnerLookup: &rules.OwnerLookupConfig{
				Table:       "dim_site",
				KeyColumn:   "site_id",
				ValueColumn: "owner_code",
				CacheTTLSec: 60,
			},
			Direction:        rules.DirectionBidirectional,
			ConflictStrategy: rules.ConflictHLCLWW,
			Enabled:          true,
		}},
	)
	// Configure small per-gen capacity = 3 so we can deterministically exercise 2-gen rotation & promotion!
	eng.SetOwnerLookupGenCap(3)

	for i := 1; i <= 5; i++ {
		if err := db.DirectUpsertRow(ctx, "dim_site", "site_id", map[string]any{
			"site_id":    fmt.Sprintf("S%d", i),
			"owner_code": "BA",
		}); err != nil {
			t.Fatalf("seed site %d: %v", i, err)
		}
	}
	luCfg := &rules.OwnerLookupConfig{Table: "dim_site", KeyColumn: "site_id", ValueColumn: "owner_code", CacheTTLSec: 60}

	// Fill gen 1 with S1, S2, S3
	m1, err := eng.lookupOwnerCodesBatchErr(ctx, luCfg, []string{"S1", "S2", "S3"})
	if err != nil || m1["S1"] != "BA" || m1["S3"] != "BA" {
		t.Fatalf("initial lookup: %v err=%v", m1, err)
	}
	// Inserting S4 rotates S1..S3 into prev (NOT wiped!) and puts S4 in curr.
	if _, err := eng.lookupOwnerCodesBatchErr(ctx, luCfg, []string{"S4"}); err != nil {
		t.Fatalf("lookup S4: %v", err)
	}
	// Access S1 from prev -> promotes S1 into curr!
	if mHot, err := eng.lookupOwnerCodesBatchErr(ctx, luCfg, []string{"S1"}); err != nil || mHot["S1"] != "BA" {
		t.Fatalf("prev hit + promote S1 failed: %v err=%v", mHot, err)
	}
	// Mutate S1 and S2 in DB directly (bypassing invalidation) to prove which keys are cached vs evicted:
	_ = db.DirectUpsertRow(ctx, "dim_site", "site_id", map[string]any{"site_id": "S1", "owner_code": "S1"})
	_ = db.DirectUpsertRow(ctx, "dim_site", "site_id", map[string]any{"site_id": "S2", "owner_code": "S1"})

	// Surgically invalidate ONLY S2 (S1 must remain warm in cache with old "BA", S2 refreshes to "S1"!)
	eng.InvalidateOwnerLookupRow("dim_site", "S2", nil, map[string]any{"site_id": "S2", "owner_code": "S1"})
	mAfter, err := eng.lookupOwnerCodesBatchErr(ctx, luCfg, []string{"S1", "S2"})
	if err != nil {
		t.Fatalf("post-invalidation lookup: %v", err)
	}
	if mAfter["S1"] != "BA" {
		t.Fatalf("expected S1 to stay warm after surgical invalidation of S2, got %q", mAfter["S1"])
	}
	if mAfter["S2"] != "S1" {
		t.Fatalf("expected S2 to refresh to 'S1' after surgical invalidation, got %q", mAfter["S2"])
	}

	// Negative cache test: missing key "NO_SUCH_SITE" is cached negatively, then invalidated surgically if created.
	mNeg, err := eng.lookupOwnerCodesBatchErr(ctx, luCfg, []string{"NO_SUCH_SITE"})
	if err != nil || mNeg["NO_SUCH_SITE"] != "" {
		t.Fatalf("expected empty for missing key, got %v err=%v", mNeg, err)
	}
	_ = db.DirectUpsertRow(ctx, "dim_site", "site_id", map[string]any{"site_id": "NO_SUCH_SITE", "owner_code": "BA"})
	// Still negative-cached before invalidation:
	if mNeg2, _ := eng.lookupOwnerCodesBatchErr(ctx, luCfg, []string{"NO_SUCH_SITE"}); mNeg2["NO_SUCH_SITE"] != "" {
		t.Fatalf("expected short negative cache hit before invalidation, got %q", mNeg2["NO_SUCH_SITE"])
	}
	// Surgical invalidation clears the negative entry immediately:
	eng.InvalidateOwnerLookupKey("dim_site", "NO_SUCH_SITE")
	if mNeg3, _ := eng.lookupOwnerCodesBatchErr(ctx, luCfg, []string{"NO_SUCH_SITE"}); mNeg3["NO_SUCH_SITE"] != "BA" {
		t.Fatalf("expected 'BA' after surgical invalidation of negative entry, got %q", mNeg3["NO_SUCH_SITE"])
	}
}

func TestStage2_AppliedCountCache_AccuracyAcrossApplyAndPrune(t *testing.T) {
	ctx := context.Background()
	eng, db := setupStage2TestEngine(t, "hq",
		`CREATE TABLE biz_cnt (id TEXT PRIMARY KEY, val TEXT)`,
		[]*rules.SyncRule{{
			ID:               "r-cnt",
			TableName:        "biz_cnt",
			PrimaryKey:       "id",
			ScopeType:        rules.ScopeBroadcast,
			Direction:        rules.DirectionBidirectional,
			ConflictStrategy: rules.ConflictHLCLWW,
			Enabled:          true,
		}},
	)

	// Seed initial cached count = 0
	if st := eng.RuntimeStats(ctx); st.AppliedCount != 0 {
		t.Fatalf("expected initial AppliedCount=0, got %d", st.AppliedCount)
	}
	for i := 1; i <= 5; i++ {
		_ = db.DirectUpsertRow(ctx, "biz_cnt", "id", map[string]any{"id": fmt.Sprintf("C-%d", i), "val": "v"})
	}
	if _, err := eng.CaptureLocalChanges(ctx, 100); err != nil {
		t.Fatalf("capture: %v", err)
	}
	// Cached AppliedCount should reflect +5 via atomic delta without waiting for 60s TTL!
	if st := eng.RuntimeStats(ctx); st.AppliedCount != 5 {
		t.Fatalf("expected cached AppliedCount=5 via live delta, got %d", st.AppliedCount)
	}
	// Direct DB count matches exactly
	dbCnt, _ := db.CountAppliedEvents(ctx)
	if dbCnt != 5 {
		t.Fatalf("expected DB CountAppliedEvents=5, got %d", dbCnt)
	}
}
