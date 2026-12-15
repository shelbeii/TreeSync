package engine

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

// TestTriggerOutboxNoRulesPreservesRawCaptureUntilConfigArrives verifies REL-02:
// when a trigger_outbox node boots with rules:[] (e.g. sidecar config reset or empty-rules YAML)
// while business-table triggers are already installed, CaptureLocalChanges must NOT drain & delete
// _sync_raw_capture until real rules arrive via HotReloadConfig.
func TestTriggerOutboxNoRulesPreservesRawCaptureUntilConfigArrives(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "no-rules.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.ExecDDL(ctx, `CREATE TABLE biz_orders (id TEXT PRIMARY KEY, title TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true},
		{ID: "branch", Role: "branch", ParentID: "hq", Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	rule := &rules.SyncRule{
		ID:               "rule-orders",
		TableName:        "biz_orders",
		PrimaryKey:       "id",
		Enabled:          true,
		ScopeType:        rules.ScopeBroadcast,
		Direction:        rules.DirectionBidirectional,
		ConflictStrategy: rules.ConflictHLCLWW,
	}

	// 1. Initial run installs triggers on biz_orders.
	eng1, err := NewNodeEngine(ctx, "branch", db, topology.CaptureTriggerOutbox, &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules:    []*rules.SyncRule{rule},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = eng1.Close()

	// 2. Simulate restart with sidecar config cleared and YAML rules:[] (triggers still active in DB).
	if err := db.ExecDDL(ctx, `DELETE FROM _sync_config_store WHERE config_key = 'cluster_config'`); err != nil {
		t.Fatal(err)
	}
	eng2, err := NewNodeEngine(ctx, "branch", db, topology.CaptureTriggerOutbox, &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules:    nil,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng2.Close()

	if !eng2.RawCapturePausedNoRules() {
		t.Fatalf("expected RawCapturePausedNoRules=true on empty-rules startup")
	}

	// 3. Business writes happen while awaiting cluster rules push from Group HQ.
	for _, row := range []map[string]any{
		{"id": "ord-1", "title": "first-before-rules"},
		{"id": "ord-2", "title": "second-before-rules"},
	} {
		if err := db.DirectUpsertRow(ctx, "biz_orders", "id", row); err != nil {
			t.Fatal(err)
		}
	}

	// Repeated capture/drain ticks MUST preserve _sync_raw_capture untouched.
	for i := 0; i < 3; i++ {
		emitted, err := eng2.CaptureLocalChanges(ctx, 500)
		if err != nil || emitted != 0 {
			t.Fatalf("capture %d while paused: emitted=%d err=%v", i, emitted, err)
		}
	}
	if drained, err := eng2.DrainLocalChanges(ctx, 500, 10); err != nil || drained != 0 {
		t.Fatalf("drain while paused: drained=%d err=%v", drained, err)
	}
	rawPending, err := db.FetchRawChanges(ctx, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(rawPending) != 2 {
		t.Fatalf("expected 2 trigger-captured raw rows preserved while rules=[], got %d", len(rawPending))
	}

	// 4. Group HQ pushes v2 cluster config with the real rule -> pending raw rows must capture with zero loss!
	if err := eng2.HotReloadConfig(ctx, &model.ClusterConfig{
		Version:  2,
		Topology: topo,
		Rules:    []*rules.SyncRule{rule},
	}); err != nil {
		t.Fatal(err)
	}
	if eng2.RawCapturePausedNoRules() {
		t.Fatal("expected RawCapturePausedNoRules=false after rules arrived")
	}

	emitted, err := eng2.CaptureLocalChanges(ctx, 500)
	if err != nil {
		t.Fatalf("capture after rules arrived: %v", err)
	}
	if emitted != 2 {
		t.Fatalf("expected both preserved raw writes to emit into outbox, got %d", emitted)
	}
	outbox, err := db.FetchOutboxAfter(ctx, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(outbox) != 2 || outbox[0].PKValue != "ord-1" || outbox[1].PKValue != "ord-2" {
		t.Fatalf("unexpected outbox events after recovery: %+v", outbox)
	}
	if remaining, err := db.FetchRawChanges(ctx, 0, 10); err != nil || len(remaining) != 0 {
		t.Fatalf("expected _sync_raw_capture fully drained after emit, got len=%d err=%v", len(remaining), err)
	}
}

// TestTriggerOutboxDisabledVsOrphanRawCapture verifies that explicitly disabled rules drain cleanly
// without inflating orphan discard metrics, whereas truly unmatched orphan-trigger tables drain without
// starving active tables and increment RawCaptureUnmatchedDiscardedTotal for alerting.
func TestTriggerOutboxDisabledVsOrphanRawCapture(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "orphan.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	for _, ddl := range []string{
		`CREATE TABLE tbl_active (id TEXT PRIMARY KEY, val TEXT)`,
		`CREATE TABLE tbl_disabled (id TEXT PRIMARY KEY, val TEXT)`,
		`CREATE TABLE tbl_orphan (id TEXT PRIMARY KEY, val TEXT)`,
	} {
		if err := db.ExecDDL(ctx, ddl); err != nil {
			t.Fatal(err)
		}
	}

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	activeRule := &rules.SyncRule{
		ID: "r-active", TableName: "tbl_active", PrimaryKey: "id", Enabled: true,
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
	}
	disabledRule := &rules.SyncRule{
		ID: "r-disabled", TableName: "tbl_disabled", PrimaryKey: "id", Enabled: false,
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
	}
	orphanRule := &rules.SyncRule{
		ID: "r-orphan", TableName: "tbl_orphan", PrimaryKey: "id", Enabled: true,
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
	}

	eng, err := NewNodeEngine(ctx, "hq", db, topology.CaptureTriggerOutbox, &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules:    []*rules.SyncRule{activeRule, disabledRule},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// Manually install residual triggers on tbl_disabled and tbl_orphan to simulate pre-existing DB triggers.
	if err := db.EnsureTriggers(ctx, &rules.SyncRule{TableName: "tbl_disabled", PrimaryKey: "id", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := db.EnsureTriggers(ctx, orphanRule); err != nil {
		t.Fatal(err)
	}

	// Write 1 row to disabled, 2 rows to orphan, 1 row to active.
	if err := db.DirectUpsertRow(ctx, "tbl_disabled", "id", map[string]any{"id": "d1", "val": "skip"}); err != nil {
		t.Fatal(err)
	}
	if err := db.DirectUpsertRow(ctx, "tbl_orphan", "id", map[string]any{"id": "o1", "val": "orphan1"}); err != nil {
		t.Fatal(err)
	}
	if err := db.DirectUpsertRow(ctx, "tbl_orphan", "id", map[string]any{"id": "o2", "val": "orphan2"}); err != nil {
		t.Fatal(err)
	}
	if err := db.DirectUpsertRow(ctx, "tbl_active", "id", map[string]any{"id": "a1", "val": "ok"}); err != nil {
		t.Fatal(err)
	}

	emitted, err := eng.CaptureLocalChanges(ctx, 500)
	if err != nil {
		t.Fatalf("CaptureLocalChanges error: %v", err)
	}
	if emitted != 1 {
		t.Fatalf("expected 1 active row emitted, got %d", emitted)
	}
	if got := eng.RawCaptureUnmatchedDiscardedTotal(); got != 2 {
		t.Fatalf("expected exactly 2 orphan unmatched rows counted (disabled excluded), got %d", got)
	}
	if stats := eng.RuntimeStats(ctx); stats.RawCaptureUnmatchedDiscarded != 2 || stats.RawCapturePausedNoRules {
		t.Fatalf("unexpected RuntimeStats raw capture diagnostics: %+v", stats)
	}
	if remaining, err := db.FetchRawChanges(ctx, 0, 10); err != nil || len(remaining) != 0 {
		t.Fatalf("expected raw capture drained without starving active table, got len=%d err=%v", len(remaining), err)
	}
}

// TestIgnoreExtraColsMetricsAndFastRecoveryAfterTargetDDL verifies REL-03:
// 1. Under IGNORE_EXTRA_COLS, stripped missing target columns are counted in SchemaExtraColsDroppedTotal & RuntimeStats.
// 2. Once the target executes ALTER TABLE ADD COLUMN, the shorter missingColRecheckTTL refreshes schema
//    well before the 30s schemaCacheTTL expires so new columns are no longer dropped.
func TestIgnoreExtraColsMetricsAndFastRecoveryAfterTargetDDL(t *testing.T) {
	ctx := context.Background()
	rule := &rules.SyncRule{
		ID:                   "review",
		TableName:            "biz_review",
		PrimaryKey:           "id",
		Enabled:              true,
		ScopeType:            rules.ScopeBroadcast,
		Direction:            rules.DirectionBidirectional,
		ConflictStrategy:     rules.ConflictFieldMerge,
		SchemaMismatchPolicy: rules.SchemaIgnoreExtraCols,
	}
	eng, db, _ := newIntegrityTestEngine(t, topology.CaptureTriggerOutbox, rule)
	eng.missingColRecheckTTL = 40 * time.Millisecond

	now := time.Now().UnixMilli()
	// Event 1 arrives while target table still lacks col_v2.
	evt1 := model.SyncEvent{
		EventID:       "evt-v2-1",
		TableName:     "biz_review",
		Op:            model.OpInsert,
		PKColumn:      "id",
		PKValue:       "r1",
		OriginNodeID:  "east",
		OriginLevel:   1,
		HLC:           hlc.Timestamp{PhysicalMS: now, Logical: 1, NodeID: "east"},
		AfterData:     map[string]any{"id": "r1", "dept": "D1", "title": "before-ddl", "col_v2": "lost-during-lag"},
		ChangedCols:   []string{"id", "dept", "title", "col_v2"},
		ConfigVersion: 1,
	}
	resp1, err := eng.ApplyBatch(ctx, "east", []model.SyncEvent{evt1})
	if err != nil || resp1.Applied != 1 {
		t.Fatalf("apply evt1 failed: resp=%+v err=%v", resp1, err)
	}
	if got := eng.SchemaExtraColsDroppedTotal(); got != 1 {
		t.Fatalf("expected SchemaExtraColsDroppedTotal=1 after evt1, got %d", got)
	}
	if stats := eng.RuntimeStats(ctx); stats.SchemaExtraColsDroppedTotal != 1 {
		t.Fatalf("expected RuntimeStats.SchemaExtraColsDroppedTotal=1, got %d", stats.SchemaExtraColsDroppedTotal)
	}

	// Target DBA adds col_v2 within the 30s schemaCacheTTL window!
	if err := db.ExecDDL(ctx, `ALTER TABLE biz_review ADD COLUMN col_v2 TEXT`); err != nil {
		t.Fatal(err)
	}

	// Wait just past the short missingColRecheckTTL (40ms << 30s schemaCacheTTL).
	time.Sleep(60 * time.Millisecond)

	evt2 := model.SyncEvent{
		EventID:       "evt-v2-2",
		TableName:     "biz_review",
		Op:            model.OpInsert,
		PKColumn:      "id",
		PKValue:       "r2",
		OriginNodeID:  "east",
		OriginLevel:   1,
		HLC:           hlc.Timestamp{PhysicalMS: now + 10, Logical: 1, NodeID: "east"},
		AfterData:     map[string]any{"id": "r2", "dept": "D1", "title": "after-ddl", "col_v2": "captured-immediately"},
		ChangedCols:   []string{"id", "dept", "title", "col_v2"},
		ConfigVersion: 1,
	}
	resp2, err := eng.ApplyBatch(ctx, "east", []model.SyncEvent{evt2})
	if err != nil || resp2.Applied != 1 {
		t.Fatalf("apply evt2 failed: resp=%+v err=%v", resp2, err)
	}

	// Metric must NOT increment for evt2, and col_v2 must be persisted in target row r2.
	if got := eng.SchemaExtraColsDroppedTotal(); got != 1 {
		t.Fatalf("expected SchemaExtraColsDroppedTotal to stay 1 after target DDL, got %d", got)
	}
	row2, err := db.GetRowByPK(ctx, "biz_review", "id", "r2")
	if err != nil || row2 == nil {
		t.Fatalf("read r2 failed: row=%+v err=%v", row2, err)
	}
	if row2["col_v2"] != "captured-immediately" {
		t.Fatalf("expected col_v2='captured-immediately' recovered via short recheck TTL, got %v", row2["col_v2"])
	}
}

// TestResolveStartupConfigSameVersionDigestDrift verifies REL-04:
// 1. Same-version YAML drift keeps persisted DB config while preserving local DSN.
// 2. Higher-version YAML with rules:[] supersedes DB config safely (and pairs with no-rules capture pause).
func TestResolveStartupConfigSameVersionDigestDrift(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "startup-cfg.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true, DB: topology.DBConfig{Driver: "sqlite", DSN: "local-dsn-v1"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	ruleA := &rules.SyncRule{
		ID: "r1", TableName: "tbl_a", PrimaryKey: "id", Enabled: true,
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
	}
	ruleB := &rules.SyncRule{
		ID: "r2", TableName: "tbl_b", PrimaryKey: "id", Enabled: true,
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
	}

	eng, err := NewNodeEngine(ctx, "hq", db, topology.CaptureTriggerOutbox, &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules:    []*rules.SyncRule{ruleA},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = eng.Close()

	// Case 1: Same version (v1) in YAML with an added rule -> DB persisted v1 wins (with local DSN preserved).
	yamlV1Edited := &model.ClusterConfig{
		Version:  1,
		Topology: topo.Clone(),
		Rules:    []*rules.SyncRule{ruleA, ruleB},
	}
	if me, ok := yamlV1Edited.Topology.Get("hq"); ok {
		me.DB.DSN = "updated-local-dsn"
	}
	resolved, restored := ResolveStartupConfig(ctx, "hq", db, yamlV1Edited)
	if !restored {
		t.Fatal("expected persisted DB v1 to supersede same-version YAML v1")
	}
	if len(resolved.Rules) != 1 || resolved.Rules[0].TableName != "tbl_a" {
		t.Fatalf("expected persisted DB rules [tbl_a], got %+v", resolved.Rules)
	}
	if me, ok := resolved.Topology.Get("hq"); !ok || me.DB.DSN != "updated-local-dsn" {
		t.Fatalf("expected local DSN preserved from YAML, got %+v", me)
	}

	// Case 2: Higher version (v2) YAML with rules:[] -> YAML wins without error.
	yamlV2Empty := &model.ClusterConfig{
		Version:  2,
		Topology: topo.Clone(),
		Rules:    nil,
	}
	resolved2, restored2 := ResolveStartupConfig(ctx, "hq", db, yamlV2Empty)
	if restored2 {
		t.Fatal("expected higher-version YAML v2 to supersede DB v1")
	}
	if resolved2.Version != 2 || len(resolved2.Rules) != 0 {
		t.Fatalf("expected v2 with 0 rules, got v%d rules=%d", resolved2.Version, len(resolved2.Rules))
	}
}
