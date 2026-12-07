package engine

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func setupTestTwoNodeConfig(t *testing.T, tableRules []*rules.SyncRule) *model.ClusterConfig {
	t.Helper()
	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "group-hq", Name: "HQ", Role: "group", ParentID: "", Online: true},
		{ID: "branch-a", Name: "BranchA", Role: "branch", ParentID: "group-hq", Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	return &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules:    tableRules,
	}
}

// TestColCacheConcurrentExtraColumnNoFatalCrash verifies CONC-P0-2:
// concurrent hasUncheckedExtraColumn + recordCheckedMissingColumns never races or fatals on map access.
func TestColCacheConcurrentExtraColumnNoFatalCrash(t *testing.T) {
	eng := &NodeEngine{
		colCache: map[string]cachedTableCols{
			"orders": {
				cols:      []string{"id", "title"},
				fetchedAt: time.Now(),
			},
		},
	}
	filtered := map[string]any{"id": "1", "title": "ok"}

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 400; i++ {
				extraCol := fmt.Sprintf("extra_%d_%d", id%4, i%12)
				data := map[string]any{"id": "1", "title": "ok", extraCol: "v"}
				if eng.hasUncheckedExtraColumn("orders", data, filtered) {
					eng.recordCheckedMissingColumns("orders", data, filtered)
				}
			}
		}(g)
	}
	wg.Wait()
}

// TestOutboxWriteTrackerSnapshotAndPanicDefer verifies CONC-P0-1 & REL-P1-1:
// Snapshot detects writers completing mid-scan via completedGen, and withOutboxWrite cleans up on panic.
func TestOutboxWriteTrackerSnapshotAndPanicDefer(t *testing.T) {
	eng := &NodeEngine{}

	// 1. Panic inside withOutboxWrite must still close the waiter channel via defer (never deadlocks PullForPeer!)
	func() {
		defer func() { _ = recover() }()
		_ = eng.withOutboxWrite(func() error {
			panic("simulated db panic")
		})
	}()
	if waiters := eng.outboxWriters.ActiveWaiters(); len(waiters) != 0 {
		t.Fatalf("expected 0 active waiters after recovered panic, got %d", len(waiters))
	}

	// 2. Snapshot completedGen catches writers that start and finish between pre- and post-scan snapshots.
	g0, w0 := eng.outboxWriters.Snapshot()
	if len(w0) != 0 {
		t.Fatalf("expected empty waiters initially, got %d", len(w0))
	}
	tok := eng.outboxWriters.Begin()
	eng.outboxWriters.End(tok)
	g1, w1 := eng.outboxWriters.Snapshot()
	if len(w1) != 0 {
		t.Fatalf("expected empty waiters after End, got %d", len(w1))
	}
	if g1 == g0 {
		t.Fatalf("expected completedGen to advance across Begin/End (g0=%d, g1=%d)", g0, g1)
	}
}

type mvccGapSpyDB struct {
	*storage.SQLiteAdapter
	onFetchAfter func()
	rangeErr     error
	rangeCalls   int
}

func (s *mvccGapSpyDB) FetchOutboxAfter(ctx context.Context, afterSeq int64, limit int) ([]model.SyncEvent, error) {
	evts, err := s.SQLiteAdapter.FetchOutboxAfter(ctx, afterSeq, limit)
	if s.onFetchAfter != nil {
		s.onFetchAfter()
	}
	return evts, err
}

func (s *mvccGapSpyDB) FetchOutboxRange(ctx context.Context, afterSeq, maxSeq int64) ([]model.SyncEvent, error) {
	s.rangeCalls++
	if s.rangeErr != nil {
		return nil, s.rangeErr
	}
	return s.SQLiteAdapter.FetchOutboxRange(ctx, afterSeq, maxSeq)
}

// TestPullForPeerMVCCGapGuardCatchesMidScanCommitAndPropagatesError verifies CONC-P0-1:
// when a writer finishes between FetchOutboxAfter and the post-read snapshot, PullForPeer MUST trigger
// FetchOutboxRange re-read AND strictly propagate any FetchOutboxRange error (never returning gapped events!).
func TestPullForPeerMVCCGapGuardCatchesMidScanCommitAndPropagatesError(t *testing.T) {
	ctx := context.Background()
	rawDB, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "mvcc_spy.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer rawDB.Close()

	if err := rawDB.ExecDDL(ctx, `CREATE TABLE docs (id TEXT PRIMARY KEY, body TEXT)`); err != nil {
		t.Fatal(err)
	}
	cfg := setupTestTwoNodeConfig(t, []*rules.SyncRule{
		{ID: "r-docs", TableName: "docs", PrimaryKey: "id", ScopeType: rules.ScopeBroadcast, Enabled: true},
	})
	spy := &mvccGapSpyDB{SQLiteAdapter: rawDB}
	eng, err := NewNodeEngine(ctx, "group-hq", spy, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// Seed 1 outbox event
	if err := rawDB.DirectUpsertRow(ctx, "docs", "id", map[string]any{"id": "D1", "body": "hello"}); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.CaptureLocalChanges(ctx, 100); err != nil {
		t.Fatal(err)
	}

	// Simulate Writer A starting BEFORE FetchOutboxAfter and committing+calling End() right DURING FetchOutboxAfter
	// so ActiveWaiters() is EMPTY by the time FetchOutboxAfter returns!
	tok := eng.outboxWriters.Begin()
	spy.onFetchAfter = func() {
		eng.outboxWriters.End(tok)
		spy.onFetchAfter = nil
	}
	spy.rangeErr = errors.New("simulated transient range re-read error")

	_, pullErr := eng.PullForPeer(ctx, "branch-a", 0, 50)
	if spy.rangeCalls != 1 {
		t.Fatalf("expected MVCC gap guard to invoke FetchOutboxRange on mid-scan writer completion, got %d calls", spy.rangeCalls)
	}
	if pullErr == nil {
		t.Fatal("expected PullForPeer to propagate FetchOutboxRange error instead of returning gapped events")
	}

	// Once re-read succeeds, PullForPeer returns the event cleanly.
	spy.rangeErr = nil
	resp, pullErr := eng.PullForPeer(ctx, "branch-a", 0, 50)
	if pullErr != nil {
		t.Fatalf("expected clean pull after error cleared, got %v", pullErr)
	}
	if len(resp.Events) != 1 || resp.Events[0].PKValue != "D1" {
		t.Fatalf("unexpected pull events: %+v", resp.Events)
	}
}

// TestApplyBatchRejectsRunawayFutureHLCIntoDLQ verifies P0-4:
// runaway future timestamps beyond maxDriftMS are quarantined into DLQ and never poison _sync_row_meta.
func TestApplyBatchRejectsRunawayFutureHLCIntoDLQ(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "hlc_drift.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.ExecDDL(ctx, `CREATE TABLE items (id TEXT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatal(err)
	}
	cfg := setupTestTwoNodeConfig(t, []*rules.SyncRule{
		{ID: "r-items", TableName: "items", PrimaryKey: "id", ScopeType: rules.ScopeBroadcast, ConflictStrategy: rules.ConflictHLCLWW, Enabled: true},
	})
	eng, err := NewNodeEngine(ctx, "group-hq", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// Inject a year-2099 poisoned event (+70 years ahead of now)
	poisonEvt := model.SyncEvent{
		EventID:      "evt-future-2099",
		TableName:    "items",
		Op:           model.OpInsert,
		PKColumn:     "id",
		PKValue:      "I1",
		OriginNodeID: "branch-a",
		OriginLevel:  1,
		Hops:         []string{"branch-a"},
		HLC:          hlc.Timestamp{PhysicalMS: time.Now().Add(70 * 365 * 24 * time.Hour).UnixMilli(), Logical: 1, NodeID: "branch-a"},
		AfterData:    map[string]any{"id": "I1", "name": "POISON_2099"},
	}
	resp, err := eng.ApplyBatch(ctx, "branch-a", []model.SyncEvent{poisonEvt})
	if err != nil {
		t.Fatalf("ApplyBatch returned unexpected err: %v", err)
	}
	if resp.DLQCount != 1 || resp.Applied != 0 {
		t.Fatalf("expected runaway HLC event quarantined into DLQ (DLQ=1, Applied=0), got %+v", resp)
	}

	// Row must NOT exist and _sync_row_meta must NOT be frozen at 2099
	if row, _ := db.GetRowByPK(ctx, "items", "id", "I1"); row != nil {
		t.Fatalf("poisoned 2099 row should not be persisted: %+v", row)
	}
	if meta, _ := db.GetRowMeta(ctx, "items", "I1"); meta != nil {
		t.Fatalf("poisoned 2099 row_meta should not be persisted: %+v", meta)
	}

	// Normal event on the same PK must apply cleanly (not frozen!)
	goodEvt := model.SyncEvent{
		EventID:      "evt-normal-now",
		TableName:    "items",
		Op:           model.OpInsert,
		PKColumn:     "id",
		PKValue:      "I1",
		OriginNodeID: "branch-a",
		OriginLevel:  1,
		Hops:         []string{"branch-a"},
		HLC:          eng.Clock().Now(),
		AfterData:    map[string]any{"id": "I1", "name": "HEALTHY"},
	}
	resp2, err := eng.ApplyBatch(ctx, "branch-a", []model.SyncEvent{goodEvt})
	if err != nil || resp2.Applied != 1 {
		t.Fatalf("expected healthy event to apply cleanly, got resp=%+v err=%v", resp2, err)
	}
	row, _ := db.GetRowByPK(ctx, "items", "id", "I1")
	if row == nil || row["name"] != "HEALTHY" {
		t.Fatalf("expected HEALTHY row, got %+v", row)
	}
}

// TestApplyBatchBinarySplitNoPoisonStateLeakageSamePK verifies REL-P0-5:
// when [E1(poison), E2(healthy)] mutate the SAME PK in one batch under FIELD_MERGE,
// quarantining E1 must NOT leak E1's rolled-back column values into E2's commit!
func TestApplyBatchBinarySplitNoPoisonStateLeakageSamePK(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "poison_split.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.ExecDDL(ctx, `CREATE TABLE accounts (
		id TEXT PRIMARY KEY,
		title TEXT NOT NULL,
		amount INTEGER NOT NULL CHECK (amount >= 0),
		notes TEXT NOT NULL
	)`); err != nil {
		t.Fatal(err)
	}
	cfg := setupTestTwoNodeConfig(t, []*rules.SyncRule{
		{
			ID:               "r-accounts",
			TableName:        "accounts",
			PrimaryKey:       "id",
			ScopeType:        rules.ScopeBroadcast,
			ConflictStrategy: rules.ConflictFieldMerge,
			Enabled:          true,
		},
	})
	eng, err := NewNodeEngine(ctx, "group-hq", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// Seed baseline row R1
	t0 := eng.Clock().Now()
	seed := model.SyncEvent{
		EventID:      "evt-seed-r1",
		TableName:    "accounts",
		Op:           model.OpInsert,
		PKColumn:     "id",
		PKValue:      "R1",
		OriginNodeID: "branch-a",
		OriginLevel:  1,
		Hops:         []string{"branch-a"},
		HLC:          t0,
		AfterData:    map[string]any{"id": "R1", "title": "orig_title", "amount": int64(10), "notes": "n0"},
		ChangedCols:  []string{"id", "title", "amount", "notes"},
	}
	if _, err := eng.ApplyBatch(ctx, "branch-a", []model.SyncEvent{seed}); err != nil {
		t.Fatalf("seed apply failed: %v", err)
	}

	// Send ONE batch with E1 (poison: amount=-999 violates CHECK, plus title='POISON_TITLE')
	// followed by E2 (healthy: updates only notes='clean_note' with concurrent BaseHLC=t0).
	t1 := hlc.Timestamp{PhysicalMS: t0.PhysicalMS + 10, Logical: 1, NodeID: "branch-a"}
	t2 := hlc.Timestamp{PhysicalMS: t0.PhysicalMS + 20, Logical: 1, NodeID: "branch-a"}

	e1Poison := model.SyncEvent{
		EventID:      "evt-e1-poison",
		TableName:    "accounts",
		Op:           model.OpUpdate,
		PKColumn:     "id",
		PKValue:      "R1",
		OriginNodeID: "branch-a",
		OriginLevel:  1,
		Hops:         []string{"branch-a"},
		HLC:          t1,
		BaseHLC:      t0,
		AfterData:    map[string]any{"id": "R1", "title": "POISON_TITLE", "amount": int64(-999), "notes": "n0"},
		ChangedCols:  []string{"title", "amount"},
	}
	e2Healthy := model.SyncEvent{
		EventID:      "evt-e2-healthy",
		TableName:    "accounts",
		Op:           model.OpUpdate,
		PKColumn:     "id",
		PKValue:      "R1",
		OriginNodeID: "branch-a",
		OriginLevel:  1,
		Hops:         []string{"branch-a"},
		HLC:          t2,
		BaseHLC:      t0,
		AfterData:    map[string]any{"id": "R1", "title": "orig_title", "amount": int64(10), "notes": "clean_note"},
		ChangedCols:  []string{"notes"},
	}

	resp, err := eng.ApplyBatch(ctx, "branch-a", []model.SyncEvent{e1Poison, e2Healthy})
	if err != nil {
		t.Fatalf("ApplyBatch failed: %v", err)
	}
	if resp.DLQCount != 1 || resp.Applied != 1 {
		t.Fatalf("expected DLQCount=1 and Applied=1, got %+v", resp)
	}

	row, err := db.GetRowByPK(ctx, "accounts", "id", "R1")
	if err != nil || row == nil {
		t.Fatalf("read R1 failed: row=%v err=%v", row, err)
	}
	if row["title"] != "orig_title" {
		t.Fatalf("POISON STATE LEAKED! Expected title='orig_title', got %q", row["title"])
	}
	if row["notes"] != "clean_note" {
		t.Fatalf("expected healthy E2 notes='clean_note', got %q", row["notes"])
	}
}

// TestPrimaryKeyUpdateSplitsDeleteOldAndInsertNew verifies P0-3:
// updating a row's primary key emits OpDelete(oldPK) + OpInsert(newPK) so peers never retain orphan duplicates.
func TestPrimaryKeyUpdateSplitsDeleteOldAndInsertNew(t *testing.T) {
	ctx := context.Background()
	srcDB, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "src_pk.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer srcDB.Close()
	dstDB, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "dst_pk.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer dstDB.Close()

	ddl := `CREATE TABLE widgets (id TEXT PRIMARY KEY, label TEXT NOT NULL)`
	if err := srcDB.ExecDDL(ctx, ddl); err != nil {
		t.Fatal(err)
	}
	if err := dstDB.ExecDDL(ctx, ddl); err != nil {
		t.Fatal(err)
	}
	cfg := setupTestTwoNodeConfig(t, []*rules.SyncRule{
		{ID: "r-widgets", TableName: "widgets", PrimaryKey: "id", ScopeType: rules.ScopeBroadcast, Enabled: true},
	})
	srcEng, err := NewNodeEngine(ctx, "group-hq", srcDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer srcEng.Close()
	dstEng, err := NewNodeEngine(ctx, "branch-a", dstDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer dstEng.Close()

	// 1. Insert OLD-1 on source and sync to dst
	if err := srcDB.DirectUpsertRow(ctx, "widgets", "id", map[string]any{"id": "OLD-1", "label": "v1"}); err != nil {
		t.Fatal(err)
	}
	pull1, err := srcEng.PullForPeer(ctx, "branch-a", 0, 50)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dstEng.ApplyBatch(ctx, "group-hq", pull1.Events); err != nil {
		t.Fatal(err)
	}

	// 2. Execute SQL UPDATE changing the primary key column value (OLD-1 -> NEW-1)
	if err := srcDB.ExecDDL(ctx, `UPDATE widgets SET id = 'NEW-1', label = 'v2' WHERE id = 'OLD-1'`); err != nil {
		t.Fatal(err)
	}
	pull2, err := srcEng.PullForPeer(ctx, "branch-a", pull1.LastSeqID, 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(pull2.Events) != 2 {
		t.Fatalf("expected PK UPDATE to emit 2 events (DELETE oldPK + INSERT newPK), got %d: %+v", len(pull2.Events), pull2.Events)
	}
	if pull2.Events[0].Op != model.OpDelete || pull2.Events[0].PKValue != "OLD-1" {
		t.Fatalf("expected first event OpDelete(OLD-1), got %+v", pull2.Events[0])
	}
	if pull2.Events[1].Op != model.OpInsert || pull2.Events[1].PKValue != "NEW-1" {
		t.Fatalf("expected second event OpInsert(NEW-1), got %+v", pull2.Events[1])
	}

	if _, err := dstEng.ApplyBatch(ctx, "group-hq", pull2.Events); err != nil {
		t.Fatal(err)
	}
	if oldRow, _ := dstDB.GetRowByPK(ctx, "widgets", "id", "OLD-1"); oldRow != nil {
		t.Fatalf("orphan duplicate OLD-1 remained on dst: %+v", oldRow)
	}
	if newRow, _ := dstDB.GetRowByPK(ctx, "widgets", "id", "NEW-1"); newRow == nil || newRow["label"] != "v2" {
		t.Fatalf("expected NEW-1 with label=v2 on dst, got %+v", newRow)
	}
}

// TestRetryDLQSupportsOpDDLAndRejectsAlreadyRetried verifies REL-P0-4:
// RetryDLQ dispatches quarantined OpDDL events to applyDDLEvent and blocks replaying non-PENDING records.
func TestRetryDLQSupportsOpDDLAndRejectsAlreadyRetried(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "retry_ddl_dlq.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	cfg := setupTestTwoNodeConfig(t, []*rules.SyncRule{
		{ID: "r-all", TableName: "*", ScopeType: rules.ScopeBroadcast, SyncDDL: true, AutoDiscover: true, Enabled: true},
	})
	eng, err := NewNodeEngine(ctx, "branch-a", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// Seed a PENDING OpDDL DLQ record (e.g. previously quarantined due to transient/manual issue)
	schema := &storage.TableSchema{
		TableName:   "dynamic_orders",
		PrimaryKeys: []string{"order_id"},
		Columns: []storage.ColumnSchema{
			{Name: "order_id", LogicalType: storage.LogicalString, RawType: "VARCHAR(64)", MaxLen: 64, Nullable: false},
			{Name: "title", LogicalType: storage.LogicalString, RawType: "VARCHAR(128)", MaxLen: 128, Nullable: true},
		},
	}
	ddlEvt := model.SyncEvent{
		EventID:      "ddl-retry-test-1",
		TableName:    "dynamic_orders",
		Op:           model.OpDDL,
		PKColumn:     "order_id",
		PKValue:      "CREATE_TABLE:dynamic_orders",
		OriginNodeID: "group-hq",
		ReceivedFrom: "group-hq",
		Hops:         []string{"group-hq"},
		HLC:          eng.Clock().Now(),
		AfterData: map[string]any{
			"ddl_action": ddlActionCreateTable,
			"schema":     toGenericMap(schema),
		},
	}
	dlqRec := model.DLQRecord{
		DLQID:     "dlq-ddl-1",
		EventID:   ddlEvt.EventID,
		TableName: ddlEvt.TableName,
		PKValue:   ddlEvt.PKValue,
		Payload:   ddlEvt,
		ErrorMsg:  "initial failure",
		Status:    "PENDING",
		CreatedAt: time.Now(),
	}
	if err := db.SaveDLQ(ctx, dlqRec); err != nil {
		t.Fatal(err)
	}

	// RetryDLQ must create the table cleanly via applyDDLEvent and mark status RETRIED
	if err := eng.RetryDLQ(ctx, "dlq-ddl-1"); err != nil {
		t.Fatalf("RetryDLQ for OpDDL failed: %v", err)
	}
	cols, err := db.GetTableColumns(ctx, "dynamic_orders")
	if err != nil || len(cols) != 2 {
		t.Fatalf("expected dynamic_orders table created with 2 columns, got cols=%v err=%v", cols, err)
	}

	// Re-retrying an already RETRIED DLQ record must be rejected (replay protection)
	if err := eng.RetryDLQ(ctx, "dlq-ddl-1"); err == nil {
		t.Fatal("expected RetryDLQ to reject already RETRIED record")
	}
}
