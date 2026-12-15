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

func newIntegrityTestEngine(t *testing.T, mode topology.CaptureMode, rule *rules.SyncRule, options ...bool) (*NodeEngine, *storage.SQLiteAdapter, *model.ClusterConfig) {
	t.Helper()
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "review.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range []string{
		"CREATE TABLE biz_review (id TEXT PRIMARY KEY, dept TEXT, title TEXT, updated_at TEXT)",
		"CREATE TABLE biz_lookup (id TEXT PRIMARY KEY, dept TEXT)",
	} {
		if err := db.ExecDDL(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true},
		{ID: "east", Role: "branch", ParentID: "hq", Online: true},
		{ID: "west", Role: "branch", ParentID: "hq", Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	if rule == nil {
		rule = &rules.SyncRule{ID: "review", TableName: "biz_review", PrimaryKey: "id", Enabled: true, ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW}
	}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: []*rules.SyncRule{rule}}
	var adapter storage.DBAdapter = db
	if len(options) > 0 && options[0] {
		adapter = nonBatchAdapter{DBAdapter: db}
	}
	e, err := NewNodeEngine(ctx, "hq", adapter, mode, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Close() })
	return e, db, cfg
}

func TestIntegrityDLQRetainsFutureEventInQuarantine(t *testing.T) {
	ctx := context.Background()
	e, db, _ := newIntegrityTestEngine(t, topology.CaptureTriggerOutbox, nil)
	e.Clock().SetMaxDrift(time.Minute)
	sample := model.SyncEvent{EventID: "east-clock-incident", TableName: "biz_review", PKColumn: "id", PKValue: "1", OriginNodeID: "east", Op: model.OpInsert, ConfigVersion: 1,
		AfterData: map[string]any{"id": "1", "title": "queued"}, HLC: hlc.Timestamp{PhysicalMS: time.Now().Add(2 * time.Hour).UnixMilli(), NodeID: "east"}}
	resp, err := e.ApplyBatch(ctx, "east", []model.SyncEvent{sample})
	if err != nil || resp.DLQCount != 1 {
		t.Fatalf("fixture missed quarantine: resp=%+v err=%v", resp, err)
	}
	pending, err := db.ListDLQ(ctx, "PENDING", 10)
	if err != nil || len(pending) != 1 {
		t.Fatalf("fixture expected pending item: %v %+v", err, pending)
	}
	retryErr := e.RetryDLQ(ctx, pending[0].DLQID)
	row, err := db.GetRowByPK(ctx, "biz_review", "id", "1")
	if err != nil {
		t.Fatal(err)
	}
	meta, err := db.GetRowMeta(ctx, "biz_review", "1")
	if err != nil {
		t.Fatal(err)
	}
	if retryErr == nil || row != nil || meta != nil {
		t.Errorf("retry before clock drift cleared: err=%v row=%v meta=%+v", retryErr, row, meta)
	}
}

func TestIntegrityLookupKeepsFallbackOwnerDuringConfigChange(t *testing.T) {
	ctx := context.Background()
	r := &rules.SyncRule{ID: "review", TableName: "biz_review", PrimaryKey: "id", Enabled: true, ScopeType: rules.ScopeSubtreeRouted, OwnerMode: rules.OwnerModeColumn, OwnerColumn: "dept", OwnerMapping: map[string]string{"D": "east"}, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW}
	e, db, cfg := newIntegrityTestEngine(t, topology.CaptureTriggerOutbox, r)
	row := map[string]any{"id": "1", "dept": "D", "title": "already replicated"}
	if err := db.DirectUpsertRow(ctx, "biz_review", "id", row); err != nil {
		t.Fatal(err)
	}
	if n, err := e.CaptureLocalChanges(ctx, 50); err != nil || n != 1 {
		t.Fatalf("fixture capture: n=%d err=%v", n, err)
	}
	meta, err := db.GetRowMeta(ctx, "biz_review", "1")
	if err != nil || meta == nil || meta.OwnerNodeID != "east" {
		t.Fatalf("fixture owner: %+v err=%v", meta, err)
	}
	last, err := db.MaxOutboxSeq(ctx)
	if err != nil {
		t.Fatal(err)
	}
	nextRule := r.DeepCopy()
	nextRule.OwnerMode = rules.OwnerModeLookup
	nextRule.OwnerLookup = &rules.OwnerLookupConfig{Table: "biz_lookup", KeyColumn: "id", ValueColumn: "dept"}
	next := &model.ClusterConfig{Version: 2, Topology: cfg.Topology.Clone(), Rules: []*rules.SyncRule{nextRule}}
	next.Topology.Version = 2
	if err := e.HotReloadConfig(ctx, next); err != nil {
		t.Fatal(err)
	}
	effective, ok := e.GetRule("biz_review")
	if !ok || e.ResolveRowOwner(ctx, effective, row, meta, false) != "east" {
		t.Fatal("fixture does not have ordinary LOOKUP fallback to east")
	}
	sent, err := e.PullForPeer(ctx, "east", last, 50)
	if err != nil {
		t.Fatal(err)
	}
	for _, ev := range sent.Events {
		if ev.Op == model.OpRevokeDelete && ev.PKValue == "1" {
			t.Errorf("LOOKUP retained east owner but config transition emitted %s for %v", ev.Op, ev.TargetNodes)
		}
	}
}

func TestIntegrityManualKeepLocalPreservesCurrentRow(t *testing.T) {
	ctx := context.Background()
	e, db, _ := newIntegrityTestEngine(t, topology.CaptureTriggerOutbox, nil)
	old := map[string]any{"id": "1", "title": "at conflict time"}
	if err := db.SaveConflict(ctx, model.ConflictRecord{ConflictID: "review-pending", TableName: "biz_review", PKColumn: "id", PKValue: "1", Status: "PENDING", LocalData: old, RemoteData: map[string]any{"id": "1", "title": "remote value"}, CreatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	current := map[string]any{"id": "1", "title": "newer local edit"}
	if err := db.DirectUpsertRow(ctx, "biz_review", "id", current); err != nil {
		t.Fatal(err)
	}
	if _, err := e.CaptureLocalChanges(ctx, 50); err != nil {
		t.Fatal(err)
	}
	_, resolveErr := e.ResolveManualConflict(ctx, "review-pending", "KEEP_LOCAL", nil)
	live, err := db.GetRowByPK(ctx, "biz_review", "id", "1")
	if err != nil {
		t.Fatal(err)
	}
	if resolveErr != nil || live["title"] != current["title"] {
		t.Errorf("KEEP_LOCAL overwrote current row: title=%v response=%v", live["title"], resolveErr)
	}
}

func TestIntegrityWatermarkSurfacesMissingColumn(t *testing.T) {
	ctx := context.Background()
	e, db, _ := newIntegrityTestEngine(t, topology.CaptureWatermarkPoll, nil)
	if err := db.ExecDDL(ctx, "ALTER TABLE biz_review DROP COLUMN updated_at"); err != nil {
		t.Fatal(err)
	}
	row := map[string]any{"id": "1", "title": "initial"}
	if err := db.DirectUpsertRow(ctx, "biz_review", "id", row); err != nil {
		t.Fatal(err)
	}
	first, firstErr := e.CaptureLocalChanges(ctx, 50)
	row["title"] = "changed"
	if err := db.DirectUpsertRow(ctx, "biz_review", "id", row); err != nil {
		t.Fatal(err)
	}
	second, secondErr := e.CaptureLocalChanges(ctx, 50)
	if firstErr == nil || secondErr == nil || first != 0 || second != 0 {
		t.Errorf("missing watermark column: emitted %d, %d with errors %v, %v", first, second, firstErr, secondErr)
	}
}

func TestIntegritySnapshotPreservesUncapturedRows(t *testing.T) {
	for _, test := range []struct {
		name     string
		rowByRow bool
	}{{"batch", false}, {"row-by-row", true}} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			e, db, _ := newIntegrityTestEngine(t, topology.CaptureTriggerOutbox, nil, test.rowByRow)
			if err := db.DirectUpsertRow(ctx, "biz_review", "id", map[string]any{"id": "local", "title": "uncaptured"}); err != nil {
				t.Fatal(err)
			}
			page := &model.SnapshotPage{
				TableName: "biz_review", PKColumn: "id", SnapshotHLC: e.Clock().Now(),
				Rows: []map[string]any{{"id": "local", "title": "snapshot"}, {"id": "new", "title": "snapshot"}},
			}
			applied, err := e.ApplySnapshotPage(ctx, page, "east", 1)
			if err != nil || applied != 1 {
				t.Fatalf("snapshot should insert only the missing row: applied=%d err=%v", applied, err)
			}
			row, err := db.GetRowByPK(ctx, "biz_review", "id", "local")
			if err != nil || row["title"] != "uncaptured" {
				t.Fatalf("snapshot overwrote the local row: row=%v err=%v", row, err)
			}
			if meta, err := db.GetRowMeta(ctx, "biz_review", "local"); err != nil || meta != nil {
				t.Fatalf("snapshot stamped the uncaptured local row: meta=%v err=%v", meta, err)
			}
		})
	}
}
