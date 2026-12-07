package engine

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

type failSaveConfigAdapter struct {
	storage.DBAdapter
	failSave       atomic.Bool
	failActivation atomic.Bool
}

func (f *failSaveConfigAdapter) SaveConfig(ctx context.Context, key string, version int64, payload []byte) error {
	if f.failSave.Load() && key == "cluster_config" || f.failActivation.Load() && key == configActivationKey {
		return errors.New("injected disk full on SaveConfig")
	}
	return f.DBAdapter.SaveConfig(ctx, key, version, payload)
}

func TestDoc10PendingConfigRecoversBeforeConsumingCapturedRows(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "pending-config.db")
	db, err := storage.NewSQLiteAdapter(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.ExecDDL(ctx, "CREATE TABLE pending_items (id TEXT PRIMARY KEY, value TEXT)"); err != nil {
		t.Fatal(err)
	}
	wrapped := &failSaveConfigAdapter{DBAdapter: db}
	v1 := setupTestTwoNodeConfig(t, nil)
	v1.Version = 1
	v2 := setupTestTwoNodeConfig(t, []*rules.SyncRule{{ID: "items", TableName: "pending_items", PrimaryKey: "id", Enabled: true, ScopeType: rules.ScopeBroadcast}})
	v2.Version = 2
	first, err := NewNodeEngine(ctx, "group-hq", wrapped, topology.CaptureTriggerOutbox, v1)
	if err != nil {
		t.Fatal(err)
	}
	wrapped.failActivation.Store(true)
	if err := first.HotReloadConfig(ctx, v2); err == nil || first.Config().Version != 1 || first.PersistedConfigVersion() != 2 {
		t.Fatalf("expected durable v2 with activation still at v1: %v", err)
	}
	if err := db.DirectUpsertRow(ctx, "pending_items", "id", map[string]any{"id": "one", "value": "retained"}); err != nil {
		t.Fatal(err)
	}
	if _, err := first.CaptureLocalChanges(ctx, 100); err == nil {
		t.Fatal("capture must wait for activation before consuming new rule rows")
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := storage.NewSQLiteAdapter(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	restarted, err := NewNodeEngine(ctx, "group-hq", reopened, topology.CaptureTriggerOutbox, v1)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	if restarted.Config().Version != 2 {
		t.Fatalf("pending configuration did not activate: v%d", restarted.Config().Version)
	}
	if count, err := restarted.CaptureLocalChanges(ctx, 100); err != nil || count != 1 {
		t.Fatalf("expected to emit the retained row once, count=%d err=%v", count, err)
	}
	events, err := reopened.FetchOutboxAfter(ctx, 0, 10)
	if err != nil || len(events) != 1 || events[0].ConfigVersion != 2 || events[0].PKValue != "one" {
		t.Fatalf("invalid recovered outbox: %+v %v", events, err)
	}
	digest, activated := restarted.ConfigActivationMeta()
	again, err := NewNodeEngine(ctx, "group-hq", reopened, topology.CaptureTriggerOutbox, v1)
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close()
	digestAfter, activatedAfter := again.ConfigActivationMeta()
	if activated.IsZero() || activated != activatedAfter || digest != digestAfter {
		t.Fatalf("activation receipt changed after reopening: %v -> %v", activated, activatedAfter)
	}
}

// TestHotReloadConfigFailClosedOnPersistError verifies that when persisting cluster_config fails,
// HotReloadConfig returns an error and NEVER activates the unpersisted config in memory.
func TestHotReloadConfigFailClosedOnPersistError(t *testing.T) {
	ctx := context.Background()
	baseDB, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "cfg.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer baseDB.Close()
	if err := baseDB.ExecDDL(ctx, `CREATE TABLE orders (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatal(err)
	}
	if err := baseDB.ExecDDL(ctx, `CREATE TABLE items (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatal(err)
	}

	wrapped := &failSaveConfigAdapter{DBAdapter: baseDB}
	cfgV1 := setupTestTwoNodeConfig(t, []*rules.SyncRule{{
		ID: "r-orders", TableName: "orders", Enabled: true, PrimaryKey: "id",
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
	}})
	cfgV1.Version = 1

	eng, err := NewNodeEngine(ctx, "group-hq", wrapped, topology.CaptureTriggerOutbox, cfgV1)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// Inject persistence failure and attempt reload to v2 adding "items"
	wrapped.failSave.Store(true)
	cfgV2 := setupTestTwoNodeConfig(t, []*rules.SyncRule{
		cfgV1.Rules[0],
		{
			ID: "r-items", TableName: "items", Enabled: true, PrimaryKey: "id",
			ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
		},
	})
	cfgV2.Version = 2

	if err := eng.HotReloadConfig(ctx, cfgV2); err == nil {
		t.Fatal("expected HotReloadConfig to fail closed when SaveConfig fails")
	}
	if got := eng.Config().Version; got != 1 {
		t.Fatalf("expected active config version to remain v1 after persist failure, got v%d", got)
	}
	if _, ok := eng.GetRule("items"); ok {
		t.Fatal("expected unpersisted v2 rule 'items' NOT to be active in memory")
	}

	// Recover persistence -> retrying exact same v2 succeeds and activates cleanly
	wrapped.failSave.Store(false)
	if err := eng.HotReloadConfig(ctx, cfgV2); err != nil {
		t.Fatalf("expected v2 reload to succeed once DB recovers: %v", err)
	}
	if got := eng.Config().Version; got != 2 {
		t.Fatalf("expected active config v2, got v%d", got)
	}
	if got := eng.PersistedConfigVersion(); got != 2 {
		t.Fatalf("expected persisted config v2, got v%d", got)
	}
	if _, ok := eng.GetRule("items"); !ok {
		t.Fatal("expected v2 rule 'items' to be active")
	}
}

// TestApplyBatchConfigStaleNeverMarksRuleDisabled verifies that events arriving with a newer
// ConfigVersion than the receiver's active config are rejected with ConfigStaleError without
// writing terminal RULE_DISABLED idempotency records, and apply cleanly once config catches up.
func TestApplyBatchConfigStaleNeverMarksRuleDisabled(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "stale.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.ExecDDL(ctx, `CREATE TABLE orders (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, `CREATE TABLE new_orders (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatal(err)
	}

	cfgV1 := setupTestTwoNodeConfig(t, []*rules.SyncRule{{
		ID: "r-orders", TableName: "orders", Enabled: true, PrimaryKey: "id",
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
	}})
	cfgV1.Version = 11

	eng, err := NewNodeEngine(ctx, "branch-a", db, topology.CaptureTriggerOutbox, cfgV1)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	evtV12 := model.SyncEvent{
		EventID:       "evt-v12-new-table-1",
		OriginNodeID:  "group-hq",
		OriginLevel:   0,
		TableName:     "new_orders",
		Op:            model.OpInsert,
		PKColumn:      "id",
		PKValue:       "N1",
		HLC:           hlc.Timestamp{PhysicalMS: time.Now().UnixMilli(), Logical: 1, NodeID: "group-hq"},
		AfterData:     map[string]any{"id": "N1", "val": "must-not-be-dropped"},
		ConfigVersion: 12,
		CreatedAt:     time.Now(),
	}

	// 1. Receiver at v11 receives v12 event -> must return ConfigStaleError and NOT mark applied!
	_, applyErr := eng.ApplyBatch(ctx, "group-hq", []model.SyncEvent{evtV12})
	var staleErr *model.ConfigStaleError
	if !errors.As(applyErr, &staleErr) {
		t.Fatalf("expected *model.ConfigStaleError, got %v", applyErr)
	}
	if staleErr.LocalVersion != 11 || staleErr.RequiredVersion != 12 {
		t.Fatalf("unexpected stale versions: %+v", staleErr)
	}
	applied, err := db.IsEventApplied(ctx, evtV12.EventID)
	if err != nil {
		t.Fatal(err)
	}
	if applied {
		t.Fatal("CRITICAL: v12 event was prematurely recorded in _sync_applied_events as RULE_DISABLED!")
	}

	// 2. Upgrade receiver to v12 enabling new_orders -> replaying exact same event applies cleanly once!
	cfgV12 := setupTestTwoNodeConfig(t, []*rules.SyncRule{
		cfgV1.Rules[0],
		{
			ID: "r-new-orders", TableName: "new_orders", Enabled: true, PrimaryKey: "id",
			ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
		},
	})
	cfgV12.Version = 12
	if err := eng.HotReloadConfig(ctx, cfgV12); err != nil {
		t.Fatal(err)
	}

	resp, err := eng.ApplyBatch(ctx, "group-hq", []model.SyncEvent{evtV12})
	if err != nil {
		t.Fatalf("expected v12 event to apply cleanly after config upgrade: %v", err)
	}
	if resp.Applied != 1 {
		t.Fatalf("expected Applied=1, got %+v", resp)
	}
	row, err := db.GetRowByPK(ctx, "new_orders", "id", "N1")
	if err != nil || row == nil || row["val"] != "must-not-be-dropped" {
		t.Fatalf("expected business row N1 after v12 replay, got %+v (err=%v)", row, err)
	}
}
