package cdc

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
)

type failingConfigSaveAdapter struct {
	storage.DBAdapter
	failKey   string
	remaining atomic.Int32
}

func (f *failingConfigSaveAdapter) SaveConfig(ctx context.Context, key string, version int64, payload []byte) error {
	if key == f.failKey && f.remaining.Add(-1) >= 0 {
		return errors.New("injected save_config failure")
	}
	return f.DBAdapter.SaveConfig(ctx, key, version, payload)
}

type failingTriggerAdapter struct {
	storage.DBAdapter
	failTable string
	remaining atomic.Int32
}

func (f *failingTriggerAdapter) EnsureTriggers(ctx context.Context, rule *rules.SyncRule) error {
	if rule != nil && rule.TableName == f.failTable && f.remaining.Add(-1) >= 0 {
		return errors.New("injected ensure_triggers failure")
	}
	return f.DBAdapter.EnsureTriggers(ctx, rule)
}

func TestDoc11_WatermarkPollAckAndRestartDurability(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "wm_durability.db"))
	if err != nil {
		t.Fatalf("NewSQLiteAdapter: %v", err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatalf("InitSystemTables: %v", err)
	}
	if err := db.ExecDDL(ctx, `CREATE TABLE biz_orders (
		order_id TEXT PRIMARY KEY,
		val TEXT NOT NULL,
		updated_at TEXT NOT NULL
	)`); err != nil {
		t.Fatalf("create biz_orders: %v", err)
	}
	if err := db.DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{
		"order_id": "O-1", "val": "v1", "updated_at": "2026-12-01T00:00:01Z",
	}); err != nil {
		t.Fatal(err)
	}

	activeRules := []*rules.SyncRule{
		{ID: "r-orders", TableName: "biz_orders", Enabled: true, PrimaryKey: "order_id"},
	}

	// Wrap DB so we can inject SaveConfig failures on watermark_poll_checkpoint.
	wrapped := &failingConfigSaveAdapter{DBAdapter: db, failKey: watermarkCheckpointKey}

	cap1 := NewWatermarkPollCapture("updated_at")
	if err := cap1.Configure(ctx, wrapped, activeRules); err != nil {
		t.Fatalf("Configure: %v", err)
	}

	// Poll #1 -> returns 1 unacked change with deterministic SourceEventKey.
	c1, err := cap1.Poll(ctx, wrapped, 10)
	if err != nil {
		t.Fatalf("Poll #1: %v", err)
	}
	if len(c1) != 1 || c1[0].PKValue != "O-1" || c1[0].Op != model.OpInsert || c1[0].SourceEventKey == "" {
		t.Fatalf("unexpected Poll #1 changes: %+v", c1)
	}

	// Poll #2 WITHOUT Ack -> MUST redeliver the exact same RawChange (zero silent loss!).
	c2, err := cap1.Poll(ctx, wrapped, 10)
	if err != nil {
		t.Fatalf("Poll #2: %v", err)
	}
	if len(c2) != 1 || c2[0].RawID != c1[0].RawID || c2[0].SourceEventKey != c1[0].SourceEventKey {
		t.Fatalf("unacked Poll #2 did not redeliver exact change: got %+v, want %+v", c2, c1)
	}

	// Failed Ack persistence MUST leave confirmed checkpoint unadvanced and keep change in-flight.
	wrapped.remaining.Store(1)
	if err := cap1.Ack(ctx, wrapped, c2[0].RawID); err == nil {
		t.Fatal("expected injected SaveConfig error from Ack")
	}
	c3, err := cap1.Poll(ctx, wrapped, 10)
	if err != nil {
		t.Fatalf("Poll #3: %v", err)
	}
	if len(c3) != 1 || c3[0].SourceEventKey != c1[0].SourceEventKey {
		t.Fatalf("expected change to remain unacked after Ack failure, got %+v", c3)
	}

	// Now Ack succeeds and persists checkpoint.
	if err := cap1.Ack(ctx, wrapped, c3[0].RawID); err != nil {
		t.Fatalf("Ack #1: %v", err)
	}
	c4, err := cap1.Poll(ctx, wrapped, 10)
	if err != nil {
		t.Fatalf("Poll #4: %v", err)
	}
	if len(c4) != 0 {
		t.Fatalf("expected 0 changes after Ack, got %+v", c4)
	}

	// Simulate process restart: brand-new WatermarkPollCapture instance on the exact same DB.
	cap2 := NewWatermarkPollCapture("updated_at")
	if err := cap2.Configure(ctx, db, activeRules); err != nil {
		t.Fatalf("cap2.Configure: %v", err)
	}
	c5, err := cap2.Poll(ctx, db, 10)
	if err != nil {
		t.Fatalf("cap2.Poll: %v", err)
	}
	if len(c5) != 0 {
		t.Fatalf("restarted WatermarkPollCapture re-emitted already-acked order: %+v", c5)
	}

	// Write 2 more changes and verify partial Ack only commits <= upToID.
	if err := db.DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{
		"order_id": "O-1", "val": "v2", "updated_at": "2026-12-01T00:00:02Z",
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{
		"order_id": "O-2", "val": "new", "updated_at": "2026-12-01T00:00:03Z",
	}); err != nil {
		t.Fatal(err)
	}
	c6, err := cap2.Poll(ctx, db, 10)
	if err != nil {
		t.Fatalf("Poll #6: %v", err)
	}
	if len(c6) != 2 {
		t.Fatalf("expected 2 changes (update O-1 + insert O-2), got %+v", c6)
	}
	// Ack only the first change.
	if err := cap2.Ack(ctx, db, c6[0].RawID); err != nil {
		t.Fatalf("partial Ack: %v", err)
	}
	c7, err := cap2.Poll(ctx, db, 10)
	if err != nil {
		t.Fatalf("Poll #7: %v", err)
	}
	if len(c7) != 1 || c7[0].RawID != c6[1].RawID || c7[0].PKValue != c6[1].PKValue {
		t.Fatalf("expected only second unacked change to remain, got %+v (want %+v)", c7, c6[1])
	}
	// A source update during the outage cannot replace the committed image awaiting ACK.
	if err := db.DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{
		"order_id": "O-2", "val": "after-restart", "updated_at": "2026-12-01T00:00:04Z",
	}); err != nil {
		t.Fatal(err)
	}
	cap2 = NewWatermarkPollCapture("updated_at")
	if err := cap2.Configure(ctx, db, activeRules); err != nil {
		t.Fatal(err)
	}
	replayed, err := cap2.Poll(ctx, db, 10)
	if err != nil || len(replayed) != 1 || replayed[0].RawID != c7[0].RawID ||
		replayed[0].SourceEventKey != c7[0].SourceEventKey || replayed[0].AfterData["val"] != "new" {
		t.Fatalf("restart must reload only the unacked original image: %+v err=%v", replayed, err)
	}

	if err := cap2.Ack(ctx, db, c7[0].RawID); err != nil {
		t.Fatalf("final Ack: %v", err)
	}
	c8, err := cap2.Poll(ctx, db, 10)
	if err != nil || len(c8) != 1 || c8[0].AfterData["val"] != "after-restart" || c8[0].RawID <= c7[0].RawID {
		t.Fatalf("the newer mutation should be captured separately after ACK: %+v err=%v", c8, err)
	}
}

func TestDoc11_TriggerOutboxEnsureIdempotentAndFailureRecovery(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "trg_recovery.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, `CREATE TABLE tbl_a (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, `CREATE TABLE tbl_b (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatal(err)
	}

	ruleList := []*rules.SyncRule{
		{ID: "ra", TableName: "tbl_a", Enabled: true, PrimaryKey: "id"},
		{ID: "rb", TableName: "tbl_b", Enabled: true, PrimaryKey: "id"},
	}

	wrapped := &failingTriggerAdapter{DBAdapter: db, failTable: "tbl_a"}
	wrapped.remaining.Store(1)

	capPlugin := NewTriggerOutboxCapture()
	// Mid-way failure on tbl_a MUST NOT prevent tbl_b from installing, AND must keep tbl_a pending for recovery.
	if err := capPlugin.Configure(ctx, wrapped, ruleList); err == nil {
		t.Fatal("expected Configure to return injected error for tbl_a")
	}
	if !capPlugin.HasPendingTables() {
		t.Fatal("expected HasPendingTables=true when tbl_a failed during Configure")
	}

	// tbl_b is already capturing changes!
	if err := db.DirectUpsertRow(ctx, "tbl_b", "id", map[string]any{"id": "B1", "val": "ok"}); err != nil {
		t.Fatal(err)
	}
	changes, err := capPlugin.Poll(ctx, db, 10)
	if err != nil || len(changes) != 1 || changes[0].TableName != "tbl_b" {
		t.Fatalf("expected tbl_b capture active despite tbl_a failure, got %+v err=%v", changes, err)
	}
	_ = capPlugin.Ack(ctx, db, changes[0].RawID)

	// Once fault clears, EnsurePendingTables heals tbl_a cleanly.
	healed, err := capPlugin.EnsurePendingTables(ctx, wrapped)
	if err != nil || len(healed) != 1 || healed[0] != "tbl_a" || capPlugin.HasPendingTables() {
		t.Fatalf("expected tbl_a healed, got healed=%v pending=%v err=%v", healed, capPlugin.HasPendingTables(), err)
	}

	// Schema evolution on tbl_a + EnsureTriggers atomically updates trigger definition to include new column.
	if err := db.ExecDDL(ctx, `ALTER TABLE tbl_a ADD COLUMN extra TEXT`); err != nil {
		t.Fatal(err)
	}
	if err := capPlugin.Configure(ctx, db, ruleList); err != nil {
		t.Fatalf("re-Configure after ALTER TABLE: %v", err)
	}
	if err := db.DirectUpsertRow(ctx, "tbl_a", "id", map[string]any{"id": "A1", "val": "v1", "extra": "newcol"}); err != nil {
		t.Fatal(err)
	}
	changes, err = capPlugin.Poll(ctx, db, 10)
	if err != nil || len(changes) != 1 || changes[0].AfterData["extra"] != "newcol" {
		t.Fatalf("expected updated trigger to capture new column 'extra', got %+v err=%v", changes, err)
	}
}
