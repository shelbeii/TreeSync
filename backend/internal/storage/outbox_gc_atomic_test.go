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
