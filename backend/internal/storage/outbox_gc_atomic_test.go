package storage

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/model"
)

func TestExpiredOutboxPreservedWhenEvidenceCannotCommit(t *testing.T) {
	ctx := context.Background()
	db, err := NewSQLiteAdapter(filepath.Join(t.TempDir(), "rollback.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db.AppendOutbox(ctx, &model.SyncEvent{
		EventID: "unconfirmed", TableName: "orders", Op: model.OpInsert, PKColumn: "id", PKValue: "one",
	}); err != nil {
		t.Fatal(err)
	}
	for _, ddl := range []string{
		"UPDATE _sync_outbox SET created_at='2020-01-01 00:00:00'",
		`CREATE TRIGGER fail_gap BEFORE INSERT ON _sync_config_store WHEN NEW.config_key='history_gaps'
		BEGIN SELECT RAISE(ABORT, 'injected persistence error'); END`,
	} {
		if err := db.ExecDDL(ctx, ddl); err != nil {
			t.Fatal(err)
		}
	}
	policy := SidecarPrunePolicy{
		ForceOutboxBefore: time.Now().Add(-time.Hour),
		BuildOutboxGaps: func(events []model.SyncEvent) []model.HistoryGapRecord {
			return []model.HistoryGapRecord{{Kind: model.GapKindOutboxForcePruned, RemovedThroughSeq: events[0].SeqID}}
		},
	}
	if report, err := db.PruneSidecar(ctx, policy); err == nil || report.OutboxDeleted != 0 {
		t.Fatalf("delete committed without evidence: %+v, err=%v", report, err)
	}
	if rows, err := db.FetchOutboxAfter(ctx, 0, 10); err != nil || len(rows) != 1 {
		t.Fatalf("outbox event not retained: %+v, err=%v", rows, err)
	}
	if err := db.ExecDDL(ctx, "DROP TRIGGER fail_gap"); err != nil {
		t.Fatal(err)
	}
	if report, err := db.PruneSidecar(ctx, policy); err != nil || report.OutboxDeleted != 1 {
		t.Fatalf("retry should commit evidence and deletion: %+v, err=%v", report, err)
	}
	if gaps, err := LoadHistoryGaps(ctx, db); err != nil || len(gaps) != 1 {
		t.Fatalf("missing committed evidence: %+v, err=%v", gaps, err)
	}
}

func TestConfirmedOutboxPruningCommitsBoundaryWithExactRows(t *testing.T) {
	ctx := context.Background()
	db, err := NewSQLiteAdapter(filepath.Join(t.TempDir(), "outbox-boundary.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"expired", "recent"} {
		if _, err := db.AppendOutbox(ctx, &model.SyncEvent{
			EventID: id, TableName: "orders", Op: model.OpInsert, PKColumn: "id", PKValue: id,
		}); err != nil {
			t.Fatal(err)
		}
	}
	for _, ddl := range []string{
		"UPDATE _sync_outbox SET created_at='2000-01-01 00:00:00' WHERE seq_id=1",
		`CREATE TRIGGER fail_boundary BEFORE INSERT ON _sync_config_store WHEN NEW.config_key='outbox_pruned_through'
		BEGIN SELECT RAISE(ABORT, 'injected boundary write failure'); END`,
	} {
		if err := db.ExecDDL(ctx, ddl); err != nil {
			t.Fatal(err)
		}
	}
	policy := SidecarPrunePolicy{MaxOutboxSeq: 2, OutboxBefore: time.Now().Add(-time.Hour)}
	if rep, err := db.PruneSidecar(ctx, policy); err == nil || rep.OutboxDeleted != 0 {
		t.Fatalf("prune committed without its boundary: %+v %v", rep, err)
	}
	if rows, err := db.FetchOutboxAfter(ctx, 0, 10); err != nil || len(rows) != 2 {
		t.Fatalf("outbox rows were lost on rollback: %+v %v", rows, err)
	}
	if err := db.ExecDDL(ctx, "DROP TRIGGER fail_boundary"); err != nil {
		t.Fatal(err)
	}
	if rep, err := db.PruneSidecar(ctx, policy); err != nil || rep.OutboxDeleted != 1 {
		t.Fatalf("could not prune confirmed expired row: %+v %v", rep, err)
	}
	if seq, _, found, err := db.LoadConfig(ctx, OutboxPrunedThroughKey); err != nil || !found || seq != 1 {
		t.Fatalf("boundary should include only actually removed rows: %d %t %v", seq, found, err)
	}
}
