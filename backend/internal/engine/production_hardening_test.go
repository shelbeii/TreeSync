package engine

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func TestHardeningDrainBeforeRemoteApply(t *testing.T) {
	ctx := context.Background()
	rule := &rules.SyncRule{ID: "review", TableName: "biz_review", PrimaryKey: "id", Enabled: true,
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
		RowFilters: []rules.FilterCondition{{Column: "dept", Op: "=", Value: "replicate"}}}
	engine, db, _ := newIntegrityTestEngine(t, topology.CaptureTriggerOutbox, rule)
	if err := db.ExecDDL(ctx, "WITH RECURSIVE seq(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM seq WHERE x<500) INSERT INTO biz_review(id,dept,title) SELECT 'skip-' || x,'excluded','skip' FROM seq"); err != nil {
		t.Fatal(err)
	}
	if err := db.DirectUpsertRow(ctx, "biz_review", "id", map[string]any{"id": "only", "dept": "replicate", "title": "new local value"}); err != nil {
		t.Fatal(err)
	}
	event := model.SyncEvent{EventID: "old-remote", TableName: "biz_review", PKColumn: "id", PKValue: "only", OriginNodeID: "east", Op: model.OpUpdate, ConfigVersion: 1,
		AfterData: map[string]any{"id": "only", "dept": "replicate", "title": "old remote value"}, HLC: hlc.Timestamp{PhysicalMS: time.Now().Add(-time.Hour).UnixMilli(), NodeID: "east"}}
	response, err := engine.ApplyBatch(ctx, "east", []model.SyncEvent{event})
	if err != nil {
		t.Fatalf("apply: %v (%+v)", err, response)
	}
	beforeDrain, err := db.GetRowByPK(ctx, "biz_review", "id", "only")
	if err != nil {
		t.Fatal(err)
	}
	pending, err := db.FetchRawChanges(ctx, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.CaptureLocalChanges(ctx, 500); err != nil {
		t.Fatal(err)
	}
	afterDrain, err := db.GetRowByPK(ctx, "biz_review", "id", "only")
	if err != nil {
		t.Fatal(err)
	}
	if beforeDrain["title"] != "new local value" || afterDrain["title"] != "new local value" {
		t.Errorf("older remote overwrote local business row: after apply=%v pending_local_raw=%d after next capture=%v", beforeDrain["title"], len(pending), afterDrain["title"])
	}
}

func TestHardeningHLCRemainsMonotonicAfterSnapshotRestart(t *testing.T) {
	ctx := context.Background()
	engine, db, cfg := newIntegrityTestEngine(t, topology.CaptureTriggerOutbox, nil)
	snapHLC := hlc.Timestamp{PhysicalMS: time.Now().Add(3 * time.Minute).UnixMilli(), NodeID: "east"}
	page := &model.SnapshotPage{TableName: "biz_review", PKColumn: "id", SnapshotHLC: snapHLC, Rows: []map[string]any{{"id": "1", "title": "snapshot"}}}
	if n, err := engine.ApplySnapshotPage(ctx, page, "east", 1); err != nil || n != 1 {
		t.Fatalf("snapshot: %d %v", n, err)
	}
	old, err := db.GetRowMeta(ctx, "biz_review", "1")
	if err != nil || old == nil {
		t.Fatalf("old meta: %v %v", old, err)
	}
	seq, err := db.MaxOutboxSeq(ctx)
	if err != nil || seq != 0 {
		t.Fatalf("snapshot outbox: %d %v", seq, err)
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}
	restarted, err := NewNodeEngine(ctx, "hq", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = restarted.Close() })
	if err := db.DirectUpsertRow(ctx, "biz_review", "id", map[string]any{"id": "1", "title": "new local value"}); err != nil {
		t.Fatal(err)
	}
	if n, err := restarted.CaptureLocalChanges(ctx, 500); err != nil || n != 1 {
		t.Fatalf("capture: %d %v", n, err)
	}
	now, err := db.GetRowMeta(ctx, "biz_review", "1")
	if err != nil || now == nil {
		t.Fatalf("new meta: %v %v", now, err)
	}
	if hlc.Compare(now.LastHLC, old.LastHLC) <= 0 {
		t.Errorf("local HLC regressed after restart: previous=%s new=%s", old.LastHLC, now.LastHLC)
	}
}

func TestHardeningDrainReportsExhaustedBudget(t *testing.T) {
	ctx := context.Background()
	e, db, _ := newIntegrityTestEngine(t, topology.CaptureTriggerOutbox, nil)
	if err := db.ExecDDL(ctx, "INSERT INTO biz_review(id,title) VALUES ('1','first'), ('2','second')"); err != nil {
		t.Fatal(err)
	}
	if n, err := e.DrainLocalChanges(ctx, 1, 1); n != 1 || !errors.Is(err, ErrLocalCaptureBacklog) {
		t.Fatalf("bounded drain: emitted=%d err=%v", n, err)
	}
	if n, err := e.DrainLocalChanges(ctx, 1, 2); n != 1 || err != nil {
		t.Fatalf("drain to tail: emitted=%d err=%v", n, err)
	}
}

func TestReadPushBatchDrainsCommittedTriggerEventsBeforePolling(t *testing.T) {
	ctx := context.Background()
	e, db, _ := newIntegrityTestEngine(t, topology.CaptureTriggerOutbox, nil)
	if err := db.ExecDDL(ctx, "INSERT INTO biz_review(id,title) VALUES ('1','first'), ('2','second')"); err != nil {
		t.Fatal(err)
	}
	if n, err := e.CaptureLocalChanges(ctx, 1); err != nil || n != 1 {
		t.Fatalf("seed one durable event: captured=%d err=%v", n, err)
	}
	first, err := e.ReadPushBatch(ctx, "east", 0, 1)
	if err != nil || first == nil || len(first.Events) != 1 || first.Events[0].PKValue != "1" {
		t.Fatalf("read committed head: %+v %v", first, err)
	}
	if raw, err := db.FetchRawChanges(ctx, 0, 10); err != nil || len(raw) != 1 || raw[0].PKValue != "2" {
		t.Fatalf("reading the committed head polled for new changes: %+v %v", raw, err)
	}
	second, err := e.ReadPushBatch(ctx, "east", first.LastSeqID, 1)
	if err != nil || second == nil || len(second.Events) != 1 || second.Events[0].PKValue != "2" || second.LastSeqID <= first.LastSeqID {
		t.Fatalf("read fresh capture at the tail: %+v %v", second, err)
	}
}

func TestHardeningClockFloorSurvivesUpgradeAndPruning(t *testing.T) {
	ctx := context.Background()
	e, db, cfg := newIntegrityTestEngine(t, topology.CaptureTriggerOutbox, nil)
	snapHLC := hlc.Timestamp{PhysicalMS: time.Now().Add(3 * time.Minute).UnixMilli(), Logical: 17, NodeID: "east"}
	page := &model.SnapshotPage{TableName: "biz_review", PKColumn: "id", SnapshotHLC: snapHLC,
		Rows: []map[string]any{{"id": "original", "title": "snapshot"}}}
	if _, err := e.ApplySnapshotPage(ctx, page, "east", 1); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, "DELETE FROM _sync_config_store WHERE config_key = 'hlc_commit_floor'"); err != nil {
		t.Fatal(err)
	}
	standby, err := NewNodeEngineWithOptions(ctx, "hq", db, topology.CaptureTriggerOutbox, cfg, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = standby.Close() })
	newer := snapHLC
	newer.Logical++
	page.SnapshotHLC = newer
	page.Rows = []map[string]any{{"id": "other", "title": "later snapshot"}}
	if n, err := e.ApplySnapshotPage(ctx, page, "east", 1); n != 1 || err != nil {
		t.Fatalf("apply on prior leader: n=%d err=%v", n, err)
	}
	if err := db.ExecDDL(ctx, "DELETE FROM _sync_row_meta"); err != nil {
		t.Fatal(err)
	}
	if err := standby.EnsureLeaderClock(ctx, 2); err != nil {
		t.Fatal(err)
	}
	if err := db.DirectUpsertRow(ctx, "biz_review", "id", map[string]any{"id": "fresh", "title": "after pruning"}); err != nil {
		t.Fatal(err)
	}
	if n, err := standby.CaptureLocalChanges(ctx, 500); n != 1 || err != nil {
		t.Fatalf("capture on promoted node: n=%d err=%v", n, err)
	}
	meta, err := db.GetRowMeta(ctx, "biz_review", "fresh")
	if err != nil || meta == nil || hlc.Compare(meta.LastHLC, newer) <= 0 {
		t.Fatalf("promoted node did not preserve clock floor %s: meta=%+v err=%v", newer, meta, err)
	}
}

func TestHardeningWarmStandbyReadsLatestLegacyClockWhenPromoted(t *testing.T) {
	ctx := context.Background()
	e, db, cfg := newIntegrityTestEngine(t, topology.CaptureTriggerOutbox, nil)
	old := hlc.Timestamp{PhysicalMS: time.Now().Add(time.Minute).UnixMilli(), Logical: 1, NodeID: "east"}
	page := &model.SnapshotPage{TableName: "biz_review", PKColumn: "id", SnapshotHLC: old,
		Rows: []map[string]any{{"id": "row", "title": "old leader"}}}
	if n, err := e.ApplySnapshotPage(ctx, page, "east", 1); n != 1 || err != nil {
		t.Fatalf("initial snapshot: n=%d err=%v", n, err)
	}
	if err := db.ExecDDL(ctx, "DELETE FROM _sync_config_store WHERE config_key = 'hlc_commit_floor'"); err != nil {
		t.Fatal(err)
	}
	standby, err := NewNodeEngineWithOptions(ctx, "hq", db, topology.CaptureTriggerOutbox, cfg, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = standby.Close() })
	if _, _, found, err := db.LoadConfig(ctx, "hlc_commit_floor"); found || err != nil {
		t.Fatalf("standby seeded a floor before takeover: found=%v err=%v", found, err)
	}
	// A legacy writer stores its last row version before the new standby takes over.
	newer := old
	newer.Logical += 10
	if err := db.ExecDDL(ctx, "UPDATE _sync_row_meta SET last_hlc = '"+newer.String()+"' WHERE table_name = 'biz_review'"); err != nil {
		t.Fatal(err)
	}
	if err := standby.EnsureLeaderClock(ctx, 2); err != nil {
		t.Fatal(err)
	}
	if next := standby.Clock().Now(); hlc.Compare(next, newer) <= 0 {
		t.Fatalf("promoted clock did not read the legacy leader's last write: next=%s previous=%s", next, newer)
	}
}

type concurrentReviewStore struct {
	*storage.SQLiteAdapter
	checks      atomic.Int32
	bothChecked chan struct{}
}

func (db *concurrentReviewStore) BatchCheckApplied(ctx context.Context, ids []string) (map[string]bool, error) {
	found, err := db.SQLiteAdapter.BatchCheckApplied(ctx, ids)
	if err != nil || len(ids) != 1 || ids[0] != "remote-conflict" {
		return found, err
	}
	if db.checks.Add(1) == 2 {
		close(db.bothChecked)
	}
	select {
	case <-db.bothChecked:
		return found, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestHardeningConcurrentDeliveryQueuesOneManualConflict(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	rule := &rules.SyncRule{ID: "review", TableName: "biz_review", PrimaryKey: "id", Enabled: true,
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictManualReview}
	original, db, cfg := newIntegrityTestEngine(t, topology.CaptureTriggerOutbox, rule)
	if err := original.Close(); err != nil {
		t.Fatal(err)
	}
	wrapper := &concurrentReviewStore{SQLiteAdapter: db, bothChecked: make(chan struct{})}
	engine, err := NewNodeEngine(ctx, "hq", wrapper, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = engine.Close() })
	if err := db.DirectUpsertRow(ctx, "biz_review", "id", map[string]any{"id": "1", "title": "local"}); err != nil {
		t.Fatal(err)
	}
	if n, err := engine.CaptureLocalChanges(ctx, 500); err != nil || n != 1 {
		t.Fatalf("capture: %d %v", n, err)
	}
	evt := model.SyncEvent{EventID: "remote-conflict", TableName: "biz_review", PKColumn: "id", PKValue: "1", OriginNodeID: "east", Op: model.OpDelete, ConfigVersion: 1,
		BeforeData: map[string]any{"id": "1", "title": "remote"}, HLC: hlc.Timestamp{PhysicalMS: time.Now().UnixMilli(), NodeID: "east"}}
	done := make(chan error, 2)
	for range 2 {
		go func() { _, err := engine.ApplyBatch(ctx, "east", []model.SyncEvent{evt}); done <- err }()
	}
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	pending, err := db.CountPendingConflicts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if pending != 1 {
		t.Errorf("one event delivered concurrently created %d pending conflicts", pending)
	}
}

func TestHardeningConflictAndLedgerRollbackTogether(t *testing.T) {
	ctx := context.Background()
	e, db, _ := newIntegrityTestEngine(t, topology.CaptureTriggerOutbox, nil)
	if err := db.ExecDDL(ctx, `CREATE TRIGGER fail_pending_conflict BEFORE INSERT ON _sync_conflicts
		BEGIN SELECT RAISE(ABORT, 'test pending conflict failure'); END`); err != nil {
		t.Fatal(err)
	}
	evt := model.SyncEvent{EventID: "rollback-conflict", TableName: "biz_review", PKColumn: "id", PKValue: "1", OriginNodeID: "east"}
	record := model.ConflictRecord{ConflictID: "conflict-rollback", EventID: evt.EventID, TableName: evt.TableName,
		PKColumn: evt.PKColumn, PKValue: evt.PKValue, Strategy: rules.ConflictManualReview, Status: "PENDING", CreatedAt: time.Now()}
	if queued, err := db.QueueManualConflict(ctx, evt, record); queued || !errors.Is(err, storage.ErrSyncStateCommit) {
		t.Fatalf("faulted enqueue: queued=%v err=%v", queued, err)
	}
	if applied, err := db.IsEventApplied(ctx, evt.EventID); applied || err != nil {
		t.Fatalf("ledger survived rolled-back conflict: applied=%v err=%v", applied, err)
	}
	if err := db.ExecDDL(ctx, "DROP TRIGGER fail_pending_conflict"); err != nil {
		t.Fatal(err)
	}
	if queued, err := db.QueueManualConflict(ctx, evt, record); !queued || err != nil {
		t.Fatalf("retry: queued=%v err=%v", queued, err)
	}

	// A pre-upgrade duplicate of the same event is closed with the chosen record.
	duplicate := record
	duplicate.ConflictID = "legacy-duplicate"
	independent := record
	independent.ConflictID = "legacy-independent"
	independent.EventID = "different-event"
	for _, conflict := range []model.ConflictRecord{duplicate, independent} {
		if err := db.SaveConflict(ctx, conflict); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.ResolveManualConflict(ctx, record.ConflictID, "CUSTOM_MERGE", map[string]any{"id": "1", "title": "resolved"}); err != nil {
		t.Fatal(err)
	}
	if pending, err := db.ListConflicts(ctx, "PENDING", 10); err != nil || len(pending) != 1 || pending[0].ConflictID != independent.ConflictID {
		t.Fatalf("pending after resolution: %+v err=%v", pending, err)
	}
}
