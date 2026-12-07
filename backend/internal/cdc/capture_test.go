package cdc

import (
	"context"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
)

func TestTriggerOutboxCapture_PendingTablesAutoHeal(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "pending_trigger.db"))
	if err != nil {
		t.Fatalf("NewSQLiteAdapter: %v", err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatalf("InitSystemTables: %v", err)
	}
	if err := db.ExecDDL(ctx, `CREATE TABLE existing_tbl (id TEXT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("create existing_tbl: %v", err)
	}

	activeRules := []*rules.SyncRule{
		{ID: "r1", TableName: "existing_tbl", Enabled: true, PrimaryKey: "id"},
		{ID: "r2", TableName: "treesync_pilot_test", Enabled: true, PrimaryKey: "id"},
	}

	capPlugin := NewTriggerOutboxCapture()
	if err := capPlugin.Configure(ctx, db, activeRules); err != nil {
		t.Fatalf("Configure: %v", err)
	}
	if !capPlugin.HasPendingTables() {
		t.Fatal("expected HasPendingTables=true when treesync_pilot_test does not exist yet")
	}

	// Before the table is created, EnsurePendingTables is a no-op and keeps pending=true.
	healed, err := capPlugin.EnsurePendingTables(ctx, db)
	if err != nil || len(healed) != 0 || !capPlugin.HasPendingTables() {
		t.Fatalf("unexpected early heal: healed=%v pending=%v err=%v", healed, capPlugin.HasPendingTables(), err)
	}

	// Simulate manual CREATE TABLE on the node database.
	if err := db.ExecDDL(ctx, `CREATE TABLE treesync_pilot_test (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatalf("create treesync_pilot_test: %v", err)
	}

	healed, err = capPlugin.EnsurePendingTables(ctx, db)
	if err != nil {
		t.Fatalf("EnsurePendingTables: %v", err)
	}
	if !reflect.DeepEqual(healed, []string{"treesync_pilot_test"}) {
		t.Fatalf("healed=%v, want [treesync_pilot_test]", healed)
	}
	if capPlugin.HasPendingTables() {
		t.Fatal("expected HasPendingTables=false once all pending tables are healed")
	}

	// Subsequent INSERT / UPDATE / DELETE on the manually created table must all be captured!
	if err := db.DirectUpsertRow(ctx, "treesync_pilot_test", "id", map[string]any{"id": "P1", "val": "v1"}); err != nil {
		t.Fatal(err)
	}
	if err := db.DirectUpsertRow(ctx, "treesync_pilot_test", "id", map[string]any{"id": "P1", "val": "v2"}); err != nil {
		t.Fatal(err)
	}
	if err := db.DirectDeleteRow(ctx, "treesync_pilot_test", "id", "P1"); err != nil {
		t.Fatal(err)
	}

	changes, err := capPlugin.Poll(ctx, db, 20)
	if err != nil {
		t.Fatalf("Poll: %v", err)
	}
	if len(changes) != 3 {
		t.Fatalf("expected 3 captured raw changes (INSERT/UPDATE/DELETE), got %d: %+v", len(changes), changes)
	}
	gotOps := []string{changes[0].Op, changes[1].Op, changes[2].Op}
	wantOps := []string{model.OpInsert, model.OpUpdate, model.OpDelete}
	if !reflect.DeepEqual(gotOps, wantOps) {
		t.Fatalf("captured ops=%v, want %v", gotOps, wantOps)
	}
}
