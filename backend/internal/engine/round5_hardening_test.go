package engine

import (
	"context"
	"testing"

	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/topology"
)

func TestRound5_SourceWinsStaleSameOriginRevokeDeleteIgnored(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Name: "HQ", Level: 0, Online: true},
		{ID: "b1", Name: "B1", ParentID: "hq", Level: 1, Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules: []*rules.SyncRule{
			{
				ID:               "r1",
				TableName:        "orders",
				PrimaryKey:       "id",
				ScopeType:        rules.ScopeBroadcast,
				Direction:        rules.DirectionBidirectional,
				ConflictStrategy: rules.ConflictSourceWins,
				Enabled:          true,
			},
		},
	}
	eng := openTestSQLiteEngine(t, dir, "b1", []string{`CREATE TABLE orders (id TEXT PRIMARY KEY, status TEXT);`}, cfg)

	newerTS := eng.Clock().Now()
	newerTS.NodeID = "hq"
	olderTS := hlc.Timestamp{PhysicalMS: newerTS.PhysicalMS - 5000, Logical: 1, NodeID: "hq"}

	// Seed row via remote OpInsert from "hq" at newerTS (so localMeta.LastOriginNode == "hq" and no local trigger fires)
	insResp, err := eng.ApplyBatch(ctx, "hq", []model.SyncEvent{{
		EventID:       "ev-newer-insert-1",
		TableName:     "orders",
		Op:            model.OpInsert,
		PKColumn:      "id",
		PKValue:       "k1",
		OriginNodeID:  "hq",
		HLC:           newerTS,
		AfterData:     map[string]any{"id": "k1", "status": "ACTIVE"},
		ConfigVersion: 1,
	}})
	if err != nil || insResp.Applied != 1 {
		t.Fatalf("seed remote insert: resp=%+v err=%v", insResp, err)
	}

	// Out-of-order stale same-origin REVOKE_DELETE (10@hq) arrives late -> MUST NOT delete live row or regress HLC!
	staleRevoke := model.SyncEvent{
		EventID:       "ev-stale-revoke-1",
		TableName:     "orders",
		Op:            model.OpRevokeDelete,
		PKColumn:      "id",
		PKValue:       "k1",
		OriginNodeID:  "hq",
		HLC:           olderTS,
		ConfigVersion: 1,
	}
	resp, err := eng.ApplyBatch(ctx, "hq", []model.SyncEvent{staleRevoke})
	if err != nil {
		t.Fatalf("ApplyBatch: %v", err)
	}
	if resp.KeptLocal != 1 {
		t.Fatalf("expected stale same-origin REVOKE_DELETE kept_local=1, got %+v", resp)
	}
	row, err := eng.db.GetRowByPK(ctx, "orders", "id", "k1")
	if err != nil || row == nil || row["status"] != "ACTIVE" {
		t.Fatalf("stale same-origin REVOKE_DELETE wrongly deleted newer row! row=%v err=%v", row, err)
	}
	meta, err := eng.db.GetRowMeta(ctx, "orders", "k1")
	if err != nil || meta == nil || hlc.Compare(meta.LastHLC, newerTS) != 0 {
		t.Fatalf("row meta HLC regressed: got %+v want %v", meta, newerTS)
	}
}

func TestRound5_TargetDropColumnSelfHealsWithoutDLQ(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Name: "HQ", Level: 0, Online: true},
		{ID: "b1", Name: "B1", ParentID: "hq", Level: 1, Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules: []*rules.SyncRule{
			{
				ID:                   "r1",
				TableName:            "notes",
				PrimaryKey:           "id",
				ScopeType:            rules.ScopeBroadcast,
				Direction:            rules.DirectionBidirectional,
				SchemaMismatchPolicy: rules.SchemaIgnoreExtraCols,
				Enabled:              true,
			},
		},
	}
	eng := openTestSQLiteEngine(t, dir, "b1", []string{`CREATE TABLE notes (id TEXT PRIMARY KEY, body TEXT, legacy_col TEXT);`}, cfg)

	// Warm colCache with legacy_col present
	if _, err := eng.getTableColumnsCached(ctx, "notes", false); err != nil {
		t.Fatal(err)
	}
	// Drop triggers first (SQLite requirement for DROP COLUMN) then drop legacy_col while 30s colCache is still warm!
	if err := eng.db.DropTriggers(ctx, "notes"); err != nil {
		t.Fatalf("DropTriggers: %v", err)
	}
	if err := eng.db.ExecDDL(ctx, `ALTER TABLE notes DROP COLUMN legacy_col`); err != nil {
		t.Fatalf("ALTER TABLE DROP COLUMN: %v", err)
	}

	// Incoming batch still carries legacy_col -> MUST self-heal by invalidating colCache & retrying (0 DLQ)!
	ev := model.SyncEvent{
		EventID:       "ev-after-drop-1",
		TableName:     "notes",
		Op:            model.OpInsert,
		PKColumn:      "id",
		PKValue:       "n1",
		OriginNodeID:  "hq",
		HLC:           eng.Clock().Now(),
		AfterData:     map[string]any{"id": "n1", "body": "hello", "legacy_col": "old"},
		ConfigVersion: 1,
	}
	resp, err := eng.ApplyBatch(ctx, "hq", []model.SyncEvent{ev})
	if err != nil {
		t.Fatalf("ApplyBatch: %v", err)
	}
	if resp.DLQCount != 0 || resp.Applied != 1 {
		t.Fatalf("expected self-heal apply without DLQ, got %+v", resp)
	}
	row, err := eng.db.GetRowByPK(ctx, "notes", "id", "n1")
	if err != nil || row == nil || row["body"] != "hello" {
		t.Fatalf("expected row n1 applied after DROP COLUMN self-heal, got row=%v err=%v", row, err)
	}
}
