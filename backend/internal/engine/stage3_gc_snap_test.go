package engine

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func buildStage3TestConfig(t *testing.T, version int64, schemaPolicy rules.SchemaMismatchPolicy) *model.ClusterConfig {
	t.Helper()
	topo, err := topology.NewTopology(version, []*topology.Node{
		{ID: "group-hq", Name: "HQ", Role: "group", Level: 0, Online: true},
		{ID: "branch-a", Name: "Branch A", Role: "branch", ParentID: "group-hq", Level: 1, Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	return &model.ClusterConfig{
		Version:  version,
		Topology: topo,
		Rules: []*rules.SyncRule{
			{
				ID:                   "r-orders",
				Name:                 "Orders",
				TableName:            "orders",
				Enabled:              true,
				PrimaryKey:           "id",
				ScopeType:            rules.ScopeBroadcast,
				Direction:            rules.DirectionBidirectional,
				ConflictStrategy:     rules.ConflictHLCLWW,
				SchemaMismatchPolicy: schemaPolicy,
			},
		},
	}
}

func TestStage3_BinlogDeterministicEventIDCrashIdempotency(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "binlog-idemp.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.ExecDDL(ctx, `CREATE TABLE orders (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatal(err)
	}

	cfg := buildStage3TestConfig(t, 1, rules.SchemaIgnoreExtraCols)
	eng, err := NewNodeEngine(ctx, "group-hq", db, topology.CaptureMySQLBinlog, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// Replace capture plugin with a binlog feeder mock to simulate crash replay
	// between outbox commit and binlog_checkpoint persistence.
	feed := &mockBinlogFeeder{
		changes: []model.RawChange{
			{
				RawID:          1,
				SourceEventKey: "mysql-bin.000010:888:0:0",
				TableName:      "orders",
				Op:             model.OpInsert,
				PKValue:        "ORD-1",
				AfterData:      map[string]any{"id": "ORD-1", "val": "v1"},
				CapturedAt:     time.Now(),
			},
		},
	}
	eng.capture = feed

	// First capture commits outbox + marks deterministic EventID in _sync_applied_events
	n1, err := eng.CaptureLocalChanges(ctx, 10)
	if err != nil || n1 != 1 {
		t.Fatalf("first capture returned (%d, %v), want (1, nil)", n1, err)
	}

	// Simulate crash before binlog_checkpoint save -> exact same binlog coordinate replayed!
	feed.changes = []model.RawChange{
		{
			RawID:          2,
			SourceEventKey: "mysql-bin.000010:888:0:0",
			TableName:      "orders",
			Op:             model.OpInsert,
			PKValue:        "ORD-1",
			AfterData:      map[string]any{"id": "ORD-1", "val": "v1"},
			CapturedAt:     time.Now(),
		},
	}
	n2, err := eng.CaptureLocalChanges(ctx, 10)
	if err != nil {
		t.Fatalf("second capture failed: %v", err)
	}
	if n2 != 0 {
		t.Fatalf("expected 0 duplicate events on binlog crash replay, got %d", n2)
	}
	maxSeq, _ := db.MaxOutboxSeq(ctx)
	if maxSeq != 1 {
		t.Fatalf("expected strictly 1 outbox event, got maxSeq=%d", maxSeq)
	}
}

type mockBinlogFeeder struct {
	changes []model.RawChange
}

func (m *mockBinlogFeeder) Mode() topology.CaptureMode { return topology.CaptureMySQLBinlog }
func (m *mockBinlogFeeder) Configure(context.Context, storage.DBAdapter, []*rules.SyncRule) error {
	return nil
}
func (m *mockBinlogFeeder) Poll(context.Context, storage.DBAdapter, int) ([]model.RawChange, error) {
	out := m.changes
	m.changes = nil
	return out, nil
}
func (m *mockBinlogFeeder) Ack(context.Context, storage.DBAdapter, int64) error { return nil }

func TestStage3_GC30DayZombieResurrectionGuard(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "gc-zombie.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.ExecDDL(ctx, `CREATE TABLE orders (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatal(err)
	}

	cfg := buildStage3TestConfig(t, 1, rules.SchemaIgnoreExtraCols)
	eng, err := NewNodeEngine(ctx, "group-hq", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// Insert an outbox event created 45 days ago (unconfirmed by offline neighbor branch-a: push checkpoint=0)
	day45 := time.Now().UTC().Add(-45 * 24 * time.Hour)
	day35 := time.Now().UTC().Add(-35 * 24 * time.Hour)
	oldEvt := model.SyncEvent{
		EventID:      "evt-old-unconfirmed",
		TableName:    "orders",
		Op:           model.OpDelete,
		PKColumn:     "id",
		PKValue:      "ORD-DEL",
		OriginNodeID: "group-hq",
		HLC:          hlc.Timestamp{PhysicalMS: day45.UnixMilli(), NodeID: "group-hq"},
		CreatedAt:    day45,
	}
	seq, err := db.AppendOutbox(ctx, &oldEvt)
	if err != nil || seq <= 0 {
		t.Fatalf("AppendOutbox failed: seq=%d err=%v", seq, err)
	}
	// Backdate _sync_outbox.created_at to 45 days ago (DB DEFAULT CURRENT_TIMESTAMP sets NOW on insert)
	if err := db.ExecDDL(ctx, `UPDATE _sync_outbox SET created_at = '`+day45.Format("2006-01-02 15:04:05")+`' WHERE event_id = 'evt-old-unconfirmed'`); err != nil {
		t.Fatalf("backdate outbox created_at failed: %v", err)
	}
	// Mark an applied event and a deleted row_meta tombstone, both backdated to 35 days ago
	// (older than 30d retention, yet NEWER than the 45-day-old unconfirmed outbox event!)
	if err := db.MarkEventApplied(ctx, oldEvt, "APPLIED"); err != nil {
		t.Fatalf("MarkEventApplied failed: %v", err)
	}
	if err := db.ExecDDL(ctx, `UPDATE _sync_applied_events SET applied_at = '`+day35.Format("2006-01-02 15:04:05")+`' WHERE event_id = 'evt-old-unconfirmed'`); err != nil {
		t.Fatalf("backdate applied_at failed: %v", err)
	}
	if err := db.ExecDDL(ctx, `INSERT INTO _sync_row_meta(table_name, pk_value, last_hlc, last_origin_node, last_origin_level, last_event_id, col_stamps_json, owner_node_id, is_deleted, updated_at) VALUES ('orders', 'ORD-DEL', '0000000000000001:000000:group-hq', 'group-hq', 0, 'evt-old-unconfirmed', '{}', 'group-hq', 1, '`+day35.Format("2006-01-02 15:04:05")+`')`); err != nil {
		t.Fatalf("insert tombstone failed: %v", err)
	}

	// 1. With branch-a offline (push checkpoint = 0) and strict zero-loss (OutboxMaxRetention=0):
	// PruneSidecarSafe MUST cap AppliedBefore & TombstoneBefore to day45 so neither 35-day-old record is pruned!
	rep1, err := eng.PruneSidecarSafe(ctx, SidecarRetentionConfig{
		OutboxRetention:    7 * 24 * time.Hour,
		AppliedRetention:   30 * 24 * time.Hour,
		TombstoneRetention: 30 * 24 * time.Hour,
		ChunkSize:          1000,
	})
	if err != nil {
		t.Fatalf("PruneSidecarSafe #1 failed: %v", err)
	}
	if rep1.AppliedDeleted != 0 || rep1.TombstonesDeleted != 0 {
		t.Fatalf("30-day zombie guard violated: pruned applied=%d tombstones=%d while 45d unconfirmed outbox event remained!", rep1.AppliedDeleted, rep1.TombstonesDeleted)
	}

	// 2. Once branch-a reconnects and confirms seq, normal 30-day GC MUST prune both 35-day-old records cleanly!
	if err := db.SetCheckpoint(ctx, "branch-a", "push", seq); err != nil {
		t.Fatal(err)
	}
	rep2, err := eng.PruneSidecarSafe(ctx, SidecarRetentionConfig{
		OutboxRetention:    7 * 24 * time.Hour,
		AppliedRetention:   30 * 24 * time.Hour,
		TombstoneRetention: 30 * 24 * time.Hour,
		ChunkSize:          1000,
	})
	if err != nil {
		t.Fatalf("PruneSidecarSafe #2 failed: %v", err)
	}
	if rep2.AppliedDeleted != 1 || rep2.TombstonesDeleted != 1 {
		t.Fatalf("expected 1 applied & 1 tombstone pruned after peer caught up, got applied=%d tombstones=%d", rep2.AppliedDeleted, rep2.TombstonesDeleted)
	}
}

func TestStage3_SnapshotStrictSchemaSendToDLQPropagatesError(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "snap-schema.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.ExecDDL(ctx, `CREATE TABLE orders (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatal(err)
	}

	cfg := buildStage3TestConfig(t, 1, rules.SchemaSendToDLQ)
	eng, err := NewNodeEngine(ctx, "branch-a", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	page := &model.SnapshotPage{
		TableName: "orders",
		PKColumn:  "id",
		Rows: []map[string]any{
			{"id": "O-1", "val": "ok", "missing_extra_col": "boom"},
		},
	}
	if _, err := eng.ApplySnapshotPage(ctx, page, "group-hq", 0); err == nil {
		t.Fatal("expected ApplySnapshotPage to return explicit schema mismatch error under SchemaSendToDLQ instead of silently skipping rows")
	}
}

func TestStage3_HAOnLeaderChangeReloadsNewerConfigAndResetsCaches(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "ha-promote.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.ExecDDL(ctx, `CREATE TABLE orders (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatal(err)
	}

	cfgV1 := buildStage3TestConfig(t, 1, rules.SchemaIgnoreExtraCols)
	eng, err := NewNodeEngineWithOptions(ctx, "group-hq", db, topology.CaptureMySQLBinlog, cfgV1, true)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// Seed a stale outboxRing entry, then persist newer v2 cluster_config in shared DB (as if previous leader updated it).
	eng.outboxRing.Push(model.SyncEvent{SeqID: 1, EventID: "stale-evt"})
	cfgV2 := buildStage3TestConfig(t, 2, rules.SchemaIgnoreExtraCols)
	rawV2, _ := json.Marshal(cfgV2)
	if err := db.SaveConfig(ctx, "cluster_config", 2, rawV2); err != nil {
		t.Fatal(err)
	}

	// Simulate warm standby promotion -> must reload v2 config and reset stale outboxRing!
	eng.OnHALeaderChange(ctx, true)
	if got := eng.Config().Version; got != 2 {
		t.Fatalf("expected promoted leader to reload config v2 from DB, got v%d", got)
	}
	if _, hit := eng.outboxRing.FetchContiguous(0, 10, 1); hit {
		t.Fatal("expected outboxRing to be reset on HA promotion")
	}
}

func TestStage3_SnapshotMissingTableErrorsAndAdvancesClock(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "snap-clock.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.ExecDDL(ctx, `CREATE TABLE orders (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatal(err)
	}

	cfg := buildStage3TestConfig(t, 1, rules.SchemaIgnoreExtraCols)
	cfg.Rules = append(cfg.Rules, &rules.SyncRule{
		ID:               "r-missing",
		TableName:        "missing_tbl",
		Enabled:          true,
		PrimaryKey:       "id",
		ScopeType:        rules.ScopeBroadcast,
		Direction:        rules.DirectionBidirectional,
		ConflictStrategy: rules.ConflictHLCLWW,
	})
	eng, err := NewNodeEngine(ctx, "branch-a", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// 1. Snapshot targeting a non-existent table MUST fail loudly instead of silently returning (0, nil).
	_, err = eng.ApplySnapshotPage(ctx, &model.SnapshotPage{
		TableName: "missing_tbl",
		PKColumn:  "id",
		Rows:      []map[string]any{{"id": "M-1"}},
	}, "group-hq", 0)
	if err == nil {
		t.Fatal("expected ApplySnapshotPage on non-existent table to return an error")
	}

	// 2. Snapshot with slightly ahead SnapshotHLC (+30s) MUST advance local engine HLC clock so subsequent local edits win!
	futureSnapHLC := hlc.Timestamp{
		PhysicalMS: time.Now().Add(30 * time.Second).UnixMilli(),
		Logical:    5,
		NodeID:     "group-hq",
	}
	n, err := eng.ApplySnapshotPage(ctx, &model.SnapshotPage{
		TableName:   "orders",
		PKColumn:    "id",
		SnapshotHLC: futureSnapHLC,
		Rows:        []map[string]any{{"id": "O-1", "val": "boot"}},
	}, "group-hq", 0)
	if err != nil || n != 1 {
		t.Fatalf("ApplySnapshotPage failed: n=%d err=%v", n, err)
	}
	nextLocal := eng.Clock().Now()
	if hlc.Compare(nextLocal, futureSnapHLC) <= 0 {
		t.Fatalf("expected local HLC (%s) to advance strictly past SnapshotHLC (%s)", nextLocal, futureSnapHLC)
	}
}

func TestStage3_LeanHLCToFieldMergePreservesBaselineHLC(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "lean-to-fm.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.ExecDDL(ctx, `CREATE TABLE orders (id TEXT PRIMARY KEY, status TEXT, note TEXT)`); err != nil {
		t.Fatal(err)
	}

	cfgV1 := buildStage3TestConfig(t, 1, rules.SchemaIgnoreExtraCols)
	cfgV1.Rules[0].ConflictStrategy = rules.ConflictHLCLWW
	eng, err := NewNodeEngine(ctx, "group-hq", db, topology.CaptureTriggerOutbox, cfgV1)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	ts1 := hlc.Timestamp{PhysicalMS: time.Now().UnixMilli(), Logical: 1, NodeID: "branch-a"}
	if _, err := eng.ApplyBatch(ctx, "branch-a", []model.SyncEvent{{
		EventID:      "evt-lean-1",
		TableName:    "orders",
		Op:           model.OpInsert,
		PKColumn:     "id",
		PKValue:      "O-1",
		OriginNodeID: "branch-a",
		OriginLevel:  1,
		HLC:          ts1,
		AfterData:    map[string]any{"id": "O-1", "status": "NEW", "note": "orig"},
	}}); err != nil {
		t.Fatal(err)
	}
	meta1, _ := db.GetRowMeta(ctx, "orders", "O-1")
	if meta1 == nil || len(meta1.ColStamps) != 0 {
		t.Fatalf("expected lean HLC_LWW metadata with empty ColStamps, got %+v", meta1)
	}

	// Switch rule from HLC_LWW -> FIELD_MERGE
	cfgV2 := buildStage3TestConfig(t, 2, rules.SchemaIgnoreExtraCols)
	cfgV2.Rules[0].ConflictStrategy = rules.ConflictFieldMerge
	if err := eng.HotReloadConfig(ctx, cfgV2); err != nil {
		t.Fatal(err)
	}

	ts2 := hlc.Timestamp{PhysicalMS: ts1.PhysicalMS + 5000, Logical: 1, NodeID: "branch-a"}
	if _, err := eng.ApplyBatch(ctx, "branch-a", []model.SyncEvent{{
		EventID:      "evt-fm-2",
		TableName:    "orders",
		Op:           model.OpUpdate,
		PKColumn:     "id",
		PKValue:      "O-1",
		OriginNodeID: "branch-a",
		OriginLevel:  1,
		HLC:          ts2,
		BaseHLC:      ts1,
		AfterData:    map[string]any{"id": "O-1", "status": "PAID", "note": "orig"},
		ChangedCols:  []string{"status"},
	}}); err != nil {
		t.Fatal(err)
	}
	meta2, _ := db.GetRowMeta(ctx, "orders", "O-1")
	if meta2 == nil {
		t.Fatal("missing meta2")
	}
	if meta2.ColStamps["status"].HLC.String() != ts2.String() {
		t.Fatalf("expected status stamp %s, got %+v", ts2, meta2.ColStamps["status"])
	}
	if meta2.ColStamps["note"].HLC.String() != ts1.String() {
		t.Fatalf("untouched column 'note' must retain baseline ts1 (%s) on lean->FIELD_MERGE migration, got %s", ts1, meta2.ColStamps["note"].HLC)
	}
}
