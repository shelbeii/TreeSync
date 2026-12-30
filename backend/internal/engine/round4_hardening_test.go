package engine

import (
	"context"
	"testing"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/topology"
)

func TestRound4_DiffColumnsDistinguishesNullAndLiteralString(t *testing.T) {
	// 1. NULL <-> "<NULL>" MUST be detected as a real column change!
	beforeNull := map[string]any{"id": "1", "note": nil}
	afterLiteral := map[string]any{"id": "1", "note": "<NULL>"}
	changed := diffColumns(beforeNull, afterLiteral)
	if len(changed) != 1 || changed[0] != "note" {
		t.Fatalf("expected NULL -> '<NULL>' to be detected as changed, got %v", changed)
	}
	changedRev := diffColumns(afterLiteral, beforeNull)
	if len(changedRev) != 1 || changedRev[0] != "note" {
		t.Fatalf("expected '<NULL>' -> NULL to be detected as changed, got %v", changedRev)
	}

	// 2. Exact string formatting change ("1.0" -> "1.00") MUST be detected as a real text update!
	beforeText := map[string]any{"id": "1", "version_label": "1.0"}
	afterText := map[string]any{"id": "1", "version_label": "1.00"}
	changedText := diffColumns(beforeText, afterText)
	if len(changedText) != 1 || changedText[0] != "version_label" {
		t.Fatalf("expected '1.0' -> '1.00' text update to be detected as changed, got %v", changedText)
	}

	// 3. Identical strings and identical nil remain unchanged
	if got := diffColumns(map[string]any{"a": nil, "b": "x"}, map[string]any{"a": nil, "b": "x"}); len(got) != 0 {
		t.Fatalf("expected identical maps to have 0 diff columns, got %v", got)
	}
}

func TestRound4_ManualReviewQuarantineFlushDoesNotClobberSubsequentSamePKEvent(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Name: "HQ", Level: 0, Online: true},
		{ID: "b1", Name: "B1", ParentID: "hq", Level: 1, Online: true},
	})
	if err != nil {
		t.Fatalf("NewTopology: %v", err)
	}
	cfg := &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules: []*rules.SyncRule{
			{
				ID:               "r1",
				TableName:        "docs",
				PrimaryKey:       "id",
				ScopeType:        rules.ScopeBroadcast,
				Direction:        rules.DirectionBidirectional,
				ConflictStrategy: rules.ConflictManualReview,
				Enabled:          true,
			},
		},
	}
	eng := openTestSQLiteEngine(t, dir, "hq", []string{`CREATE TABLE docs (id TEXT PRIMARY KEY, val TEXT);`}, cfg)

	// Seed local live row with an existing local HLC so any concurrent remote edit is a true conflict.
	localTS := eng.Clock().Now()
	if err := eng.db.DirectUpsertRow(ctx, "docs", "id", map[string]any{"id": "k1", "val": "local-live"}); err != nil {
		t.Fatalf("DirectUpsertRow: %v", err)
	}
	if err := eng.db.UpsertRowMeta(ctx, &conflict.RowMeta{
		TableName:      "docs",
		PKValue:        "k1",
		LastHLC:        localTS,
		LastOriginNode: "hq",
		OwnerNodeID:    "hq",
	}); err != nil {
		t.Fatalf("UpsertRowMeta: %v", err)
	}

	// Craft a single batch containing TWO events for the SAME PK "k1":
	// Event 1 triggers MANUAL_REVIEW (quarantinedKeys["docs\x00k1"] = true -> flush).
	// Event 2 for the same PK "k1" MUST re-evaluate against live DB row meta (NOT nil!)
	// and MUST NOT clobber "local-live"!
	ev1 := model.SyncEvent{
		EventID:       "ev-conflict-1",
		TableName:     "docs",
		Op:            model.OpUpdate,
		PKColumn:      "id",
		PKValue:       "k1",
		OriginNodeID:  "b1",
		HLC:           hlc.Timestamp{PhysicalMS: localTS.PhysicalMS + 5, Logical: 1, NodeID: "b1"},
		BeforeData:    map[string]any{"id": "k1", "val": "old"},
		AfterData:     map[string]any{"id": "k1", "val": "remote-1"},
		ConfigVersion: 1,
	}
	ev2 := model.SyncEvent{
		EventID:       "ev-conflict-2",
		TableName:     "docs",
		Op:            model.OpUpdate,
		PKColumn:      "id",
		PKValue:       "k1",
		OriginNodeID:  "b1",
		HLC:           hlc.Timestamp{PhysicalMS: localTS.PhysicalMS + 6, Logical: 1, NodeID: "b1"},
		BeforeData:    map[string]any{"id": "k1", "val": "remote-1"},
		AfterData:     map[string]any{"id": "k1", "val": "remote-2-must-not-clobber"},
		ConfigVersion: 1,
	}

	resp, err := eng.ApplyBatch(ctx, "b1", []model.SyncEvent{ev1, ev2})
	if err != nil {
		t.Fatalf("ApplyBatch: %v", err)
	}
	if resp.ConflictsQueued < 2 {
		t.Fatalf("expected BOTH conflicting events queued for MANUAL_REVIEW (conflicts_queued>=2), got %+v", resp)
	}
	row, err := eng.db.GetRowByPK(ctx, "docs", "id", "k1")
	if err != nil {
		t.Fatalf("GetRowByPK: %v", err)
	}
	if row == nil || row["val"] != "local-live" {
		t.Fatalf("live row was clobbered after MANUAL_REVIEW quarantine flush! got row=%v", row)
	}
}
