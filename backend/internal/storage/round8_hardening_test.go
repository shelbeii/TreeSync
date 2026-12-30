package storage

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
)

func TestRound8_SelfReferencingFKPreservedInDeps(t *testing.T) {
	ctx := context.Background()
	db, err := NewSQLiteAdapter(filepath.Join(t.TempDir(), "self_fk.db"))
	if err != nil {
		t.Fatalf("NewSQLiteAdapter: %v", err)
	}
	defer db.Close()

	if err := db.ExecDDL(ctx, `
		CREATE TABLE categories (
			id INTEGER PRIMARY KEY,
			parent_id INTEGER REFERENCES categories(id),
			name TEXT
		);
		CREATE TABLE products (
			id INTEGER PRIMARY KEY,
			category_id INTEGER REFERENCES categories(id),
			name TEXT
		);
	`); err != nil {
		t.Fatalf("ExecDDL: %v", err)
	}

	deps, err := db.GetForeignKeyDeps(ctx)
	if err != nil {
		t.Fatalf("GetForeignKeyDeps: %v", err)
	}
	foundSelf := false
	for _, p := range deps["categories"] {
		if p == "categories" {
			foundSelf = true
		}
	}
	if !foundSelf {
		t.Fatalf("expected self-referencing FK categories->categories to be preserved in GetForeignKeyDeps, got %+v", deps)
	}

	sorted, hasCycle := SortTablesByFKDeps([]string{"products", "categories"}, deps)
	if hasCycle {
		t.Fatalf("self-referencing FK must not trigger multi-table cycle flag in SortTablesByFKDeps")
	}
	if len(sorted) != 2 || sorted[0] != "categories" || sorted[1] != "products" {
		t.Fatalf("expected [categories products], got %v", sorted)
	}
}

func TestRound8_OutboxGCPostDeleteMinSeqSeek(t *testing.T) {
	ctx := context.Background()
	db, err := NewSQLiteAdapter(filepath.Join(t.TempDir(), "outbox_gc_seek.db"))
	if err != nil {
		t.Fatalf("NewSQLiteAdapter: %v", err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatalf("InitSystemTables: %v", err)
	}

	ts := hlc.NewClock("node-a").Now()
	for i := 1; i <= 5; i++ {
		if _, err := db.AppendOutbox(ctx, &model.SyncEvent{
			EventID: fmt.Sprintf("e-%d", i), TableName: "t", Op: model.OpInsert,
			PKColumn: "id", PKValue: fmt.Sprintf("%d", i), OriginNodeID: "node-a", HLC: ts,
		}); err != nil {
			t.Fatalf("AppendOutbox %d: %v", i, err)
		}
	}
	// Make seq 1, 2, 4 old (eligible for prune) and seq 3, 5 fresh (surviving!).
	if _, err := db.db.ExecContext(ctx, `UPDATE _sync_outbox SET created_at = '2020-01-01 00:00:00' WHERE seq_id IN (1, 2, 4)`); err != nil {
		t.Fatalf("backdate outbox: %v", err)
	}

	res, err := db.PruneSidecar(ctx, SidecarPrunePolicy{
		OutboxBefore: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
		MaxOutboxSeq: 4,
		ChunkSize:    100,
	})
	if err != nil {
		t.Fatalf("PruneSidecar: %v", err)
	}
	if res.OutboxDeleted != 3 {
		t.Fatalf("expected 3 deleted outbox rows (1,2,4), got %d", res.OutboxDeleted)
	}
	// Because seq 3 survived, outbox_pruned_through MUST be capped at 2 (strictly below surviving seq 3)!
	prunedThrough, _, found, err := db.LoadConfig(ctx, OutboxPrunedThroughKey)
	if err != nil || !found {
		t.Fatalf("LoadConfig outbox_pruned_through: found=%v err=%v", found, err)
	}
	if prunedThrough != 2 {
		t.Fatalf("expected outbox_pruned_through=2 (capped before surviving seq 3), got %d", prunedThrough)
	}
}
