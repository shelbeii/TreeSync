package engine

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func TestRound8_PruneSidecarSafeSkipOutboxStillPrunesAppliedAndTombstones(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "r8_skip_outbox_gc.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, `CREATE TABLE orders (id TEXT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatal(err)
	}

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true},
		{ID: "br", Role: "branch", ParentID: "hq", Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules: []*rules.SyncRule{
			{ID: "r-ord", TableName: "orders", PrimaryKey: "id", ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW, Enabled: true},
		},
	}
	eng, err := NewNodeEngine(ctx, "hq", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// Seed an aged outbox event (seq 1) confirmed by neighbor "br", plus an aged applied event and aged tombstone.
	ts := hlc.NewClock("hq").Now()
	seq, err := db.AppendOutbox(ctx, &model.SyncEvent{
		EventID: "out-1", TableName: "orders", Op: model.OpInsert, PKColumn: "id", PKValue: "O-1",
		OriginNodeID: "hq", HLC: ts,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetCheckpoint(ctx, "br", "push", seq); err != nil {
		t.Fatal(err)
	}
	if err := db.MarkEventApplied(ctx, model.SyncEvent{
		EventID: "app-old-1", TableName: "orders", PKValue: "O-2", OriginNodeID: "br", HLC: ts,
	}, "APPLY_REMOTE"); err != nil {
		t.Fatal(err)
	}
	if err := db.UpsertRowMeta(ctx, &conflict.RowMeta{
		TableName: "orders", PKValue: "O-3", LastHLC: ts, LastOriginNode: "br", LastEventID: "del-old-1",
		ColStamps: map[string]conflict.ColStamp{
			conflict.DeletedMetaSentinel: {HLC: ts, OriginNode: "br"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	// Backdate all three records to 2020.
	if err := db.ExecDDL(ctx, `
		UPDATE _sync_outbox SET created_at = '2020-01-01 00:00:00';
		UPDATE _sync_applied_events SET applied_at = '2020-01-01 00:00:00';
		UPDATE _sync_row_meta SET updated_at = '2020-01-01 00:00:00';
	`); err != nil {
		t.Fatal(err)
	}

	// Run Pass-2 style GC with SkipOutbox=true (used by NodeAgent Pass 2 when outbox GC is deferred).
	// Outbox must NOT be deleted (OutboxDeleted==0), while zombieGuardSeq MUST still allow aged applied & tombstones to prune!
	rep, err := eng.PruneSidecarSafe(ctx, SidecarRetentionConfig{
		OutboxRetention:    24 * time.Hour,
		AppliedRetention:   24 * time.Hour,
		TombstoneRetention: 24 * time.Hour,
		ChunkSize:          100,
		SkipOutbox:         true,
	})
	if err != nil {
		t.Fatalf("PruneSidecarSafe(SkipOutbox=true): %v", err)
	}
	if rep.OutboxDeleted != 0 {
		t.Fatalf("expected OutboxDeleted=0 when SkipOutbox=true, got %d", rep.OutboxDeleted)
	}
	if rep.AppliedDeleted != 1 {
		t.Fatalf("expected aged _sync_applied_events row to be pruned even with SkipOutbox=true, got AppliedDeleted=%d", rep.AppliedDeleted)
	}
	if rep.TombstonesDeleted != 1 {
		t.Fatalf("expected aged tombstone to be pruned even with SkipOutbox=true, got TombstonesDeleted=%d", rep.TombstonesDeleted)
	}
}
