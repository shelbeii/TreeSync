package engine

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

// nonBatchAdapter wraps a DBAdapter while intentionally hiding BatchCapableAdapter
// so tests can exercise the row-by-row ApplySnapshotPage code path as well as the batch path.
type nonBatchAdapter struct {
	storage.DBAdapter
}

// TS-DOC-14 P1-2:
// ApplySnapshotPage MUST reject future-skewed SnapshotHLC BEFORE writing any business row,
// writing _sync_row_meta, or advancing the local HLC clock — on BOTH batch and row-by-row adapters.
// After rejecting the poisoned snapshot, a valid snapshot and subsequent normal incremental UPDATE
// must converge cleanly instead of being silently suppressed as KEEP_LOCAL.
func TestDoc14_P1_2_SnapshotApplyRejectsFutureHLC(t *testing.T) {
	runCase := func(t *testing.T, useBatch bool) {
		ctx := context.Background()
		rawDB, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "snap.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer rawDB.Close()

		if err := rawDB.ExecDDL(ctx, `CREATE TABLE biz_items (id TEXT PRIMARY KEY, name TEXT, qty INTEGER)`); err != nil {
			t.Fatal(err)
		}

		var adapter storage.DBAdapter = rawDB
		if !useBatch {
			adapter = nonBatchAdapter{DBAdapter: rawDB}
		}

		topo, err := topology.NewTopology(1, []*topology.Node{
			{ID: "group-hq", Name: "HQ", Role: "group", Online: true},
			{ID: "branch-east", Name: "East", Role: "branch", ParentID: "group-hq", Online: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		cfg := &model.ClusterConfig{
			Version:  1,
			Topology: topo,
			Rules: []*rules.SyncRule{
				{
					ID:               "r-items",
					TableName:        "biz_items",
					PrimaryKey:       "id",
					Enabled:          true,
					ScopeType:        rules.ScopeBroadcast,
					Direction:        rules.DirectionBidirectional,
					ConflictStrategy: rules.ConflictHLCLWW,
				},
			},
		}

		eng, err := NewNodeEngine(ctx, "branch-east", adapter, topology.CaptureTriggerOutbox, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer eng.Close()

		hlcBefore := eng.Clock().Now()
		futureTS := hlc.Timestamp{
			PhysicalMS: time.Now().Add(48 * time.Hour).UnixMilli(),
			Logical:    0,
			NodeID:     "group-hq",
		}

		poisonedPage := &model.SnapshotPage{
			TableName:   "biz_items",
			PKColumn:    "id",
			SnapshotHLC: futureTS,
			Rows: []map[string]any{
				{"id": "ITEM-1", "name": "poisoned-future", "qty": 999},
			},
		}

		applied, err := eng.ApplySnapshotPage(ctx, poisonedPage, "group-hq", 0)
		if err == nil {
			t.Fatalf("expected SnapshotClockDriftError for +48h SnapshotHLC, got nil (applied=%d)", applied)
		}
		var driftErr *SnapshotClockDriftError
		if !errors.As(err, &driftErr) {
			t.Fatalf("expected *SnapshotClockDriftError, got %T: %v", err, err)
		}
		if driftErr.SourceNodeID != "group-hq" || driftErr.TableName != "biz_items" || driftErr.Drift <= driftErr.MaxDrift {
			t.Fatalf("unexpected drift error metadata: %+v", driftErr)
		}
		if applied != 0 {
			t.Fatalf("expected 0 applied rows on rejected future snapshot, got %d", applied)
		}

		// Verify business table is completely untouched.
		row, err := rawDB.GetRowByPK(ctx, "biz_items", "id", "ITEM-1")
		if err != nil {
			t.Fatal(err)
		}
		if row != nil {
			t.Fatalf("SECURITY/CONSISTENCY FAILURE: rejected future snapshot wrote business row: %+v", row)
		}

		// Verify _sync_row_meta was NOT polluted with a future HLC.
		meta, err := rawDB.GetRowMeta(ctx, "biz_items", "ITEM-1")
		if err != nil {
			t.Fatal(err)
		}
		if meta != nil {
			t.Fatalf("SECURITY/CONSISTENCY FAILURE: rejected future snapshot wrote _sync_row_meta: %+v", meta)
		}

		// Verify local HLC clock was NOT pulled into the future.
		hlcAfterReject := eng.Clock().Now()
		if hlcAfterReject.PhysicalMS-hlcBefore.PhysicalMS > 60_000 {
			t.Fatalf("SECURITY FAILURE: local HLC jumped forward by %dms after rejected snapshot",
				hlcAfterReject.PhysicalMS-hlcBefore.PhysicalMS)
		}

		// Now apply a valid snapshot with current HLC -> succeeds.
		normalTS := hlc.Timestamp{
			PhysicalMS: time.Now().UnixMilli(),
			Logical:    1,
			NodeID:     "group-hq",
		}
		validPage := &model.SnapshotPage{
			TableName:   "biz_items",
			PKColumn:    "id",
			SnapshotHLC: normalTS,
			Rows: []map[string]any{
				{"id": "ITEM-1", "name": "initial-valid", "qty": 10},
			},
		}
		applied, err = eng.ApplySnapshotPage(ctx, validPage, "group-hq", 0)
		if err != nil || applied != 1 {
			t.Fatalf("valid snapshot failed: applied=%d err=%v", applied, err)
		}

		// Subsequent normal incremental UPDATE (+1s HLC) MUST apply cleanly (not suppressed as KEEP_LOCAL!).
		nextTS := hlc.Timestamp{
			PhysicalMS: normalTS.PhysicalMS + 1000,
			Logical:    0,
			NodeID:     "group-hq",
		}
		pushResp, err := eng.ApplyBatch(ctx, "group-hq", []model.SyncEvent{
			{
				EventID:      "evt-valid-update-1",
				OriginNodeID: "group-hq",
				OriginLevel:  0,
				HLC:          nextTS,
				TableName:    "biz_items",
				PKColumn:     "id",
				PKValue:      "ITEM-1",
				Op:           model.OpUpdate,
				AfterData:    map[string]any{"id": "ITEM-1", "name": "updated-after-valid-snap", "qty": 42},
			},
		})
		if err != nil {
			t.Fatalf("incremental ApplyBatch failed: %v", err)
		}
		if pushResp.Applied != 1 {
			t.Fatalf("expected incremental update to apply (Applied=1), got %+v", pushResp)
		}
		row, err = rawDB.GetRowByPK(ctx, "biz_items", "id", "ITEM-1")
		if err != nil {
			t.Fatal(err)
		}
		if row == nil || row["name"] != "updated-after-valid-snap" {
			t.Fatalf("expected updated row after valid snapshot, got %+v", row)
		}
	}

	t.Run("batch_adapter", func(t *testing.T) { runCase(t, true) })
	t.Run("row_by_row_adapter", func(t *testing.T) { runCase(t, false) })
}
