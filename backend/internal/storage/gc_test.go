package storage

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
)

func TestPruneSidecar_ChunkedBoundedGrowthAndZombieCap(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "gc_bounded.db")
	db, err := NewSQLiteAdapter(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteAdapter: %v", err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatalf("InitSystemTables: %v", err)
	}

	// Verify incremental auto_vacuum was enabled on new SQLite DB (2 = INCREMENTAL)
	var autoVac int
	if err := db.db.QueryRowContext(ctx, `PRAGMA auto_vacuum`).Scan(&autoVac); err != nil {
		t.Fatalf("PRAGMA auto_vacuum: %v", err)
	}
	if autoVac != 2 {
		t.Fatalf("expected SQLite auto_vacuum=2 (INCREMENTAL), got %d", autoVac)
	}

	oldTS := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	freshTS := time.Now().UTC()
	ts := hlc.NewClock("node-a").Now()

	// 1. Seed 10 outbox events: seq 1..8 aged to 2020, seq 9..10 fresh
	for i := 1; i <= 10; i++ {
		_, err := db.AppendOutbox(ctx, &model.SyncEvent{
			EventID:      fmt.Sprintf("out-%02d", i),
			TableName:    "biz_orders",
			Op:           model.OpInsert,
			PKColumn:     "order_id",
			PKValue:      fmt.Sprintf("O-%02d", i),
			OriginNodeID: "node-a",
			HLC:          ts,
		})
		if err != nil {
			t.Fatalf("AppendOutbox %d: %v", i, err)
		}
	}
	if _, err := db.db.ExecContext(ctx, `UPDATE _sync_outbox SET created_at = '2020-01-01 00:00:00' WHERE seq_id <= 8`); err != nil {
		t.Fatalf("backdate outbox: %v", err)
	}

	// 2. Seed 8 applied events: 6 aged to 2020, 2 fresh
	for i := 1; i <= 8; i++ {
		if err := db.MarkEventApplied(ctx, model.SyncEvent{
			EventID:      fmt.Sprintf("app-%02d", i),
			TableName:    "biz_orders",
			PKValue:      fmt.Sprintf("O-%02d", i),
			OriginNodeID: "node-b",
			HLC:          ts,
		}, "APPLY_REMOTE"); err != nil {
			t.Fatalf("MarkEventApplied %d: %v", i, err)
		}
	}
	if _, err := db.db.ExecContext(ctx, `UPDATE _sync_applied_events SET applied_at = '2020-01-01 00:00:00' WHERE event_id <= 'app-06'`); err != nil {
		t.Fatalf("backdate applied: %v", err)
	}

	// 3. Seed 7 conflicts: 2 old PENDING (MUST keep), 2 old AUTO_RESOLVED (prune), 2 old RESOLVED (prune), 1 fresh RESOLVED (keep)
	conflicts := []model.ConflictRecord{
		{ConflictID: "c-pend-1", EventID: "e1", TableName: "biz_orders", PKColumn: "id", PKValue: "1", Status: "PENDING", CreatedAt: oldTS},
		{ConflictID: "c-pend-2", EventID: "e2", TableName: "biz_orders", PKColumn: "id", PKValue: "2", Status: "PENDING", CreatedAt: oldTS},
		{ConflictID: "c-auto-1", EventID: "e3", TableName: "biz_orders", PKColumn: "id", PKValue: "3", Status: "AUTO_RESOLVED", CreatedAt: oldTS, ResolvedAt: &oldTS},
		{ConflictID: "c-auto-2", EventID: "e4", TableName: "biz_orders", PKColumn: "id", PKValue: "4", Status: "AUTO_RESOLVED", CreatedAt: oldTS, ResolvedAt: &oldTS},
		{ConflictID: "c-res-1", EventID: "e5", TableName: "biz_orders", PKColumn: "id", PKValue: "5", Status: "RESOLVED", CreatedAt: oldTS, ResolvedAt: &oldTS},
		{ConflictID: "c-res-2", EventID: "e6", TableName: "biz_orders", PKColumn: "id", PKValue: "6", Status: "RESOLVED", CreatedAt: oldTS, ResolvedAt: &oldTS},
		{ConflictID: "c-res-fresh", EventID: "e7", TableName: "biz_orders", PKColumn: "id", PKValue: "7", Status: "RESOLVED", CreatedAt: freshTS, ResolvedAt: &freshTS},
	}
	for _, c := range conflicts {
		if err := db.SaveConflict(ctx, c); err != nil {
			t.Fatalf("SaveConflict %s: %v", c.ConflictID, err)
		}
	}

	// 4. Seed 7 DLQ rows: 2 old PENDING (MUST keep), 2 old RETRIED (prune), 2 old DISMISSED (prune), 1 fresh DISMISSED (keep)
	dlqs := []model.DLQRecord{
		{DLQID: "d-pend-1", EventID: "de1", TableName: "biz_orders", PKValue: "1", Status: "PENDING", CreatedAt: oldTS},
		{DLQID: "d-pend-2", EventID: "de2", TableName: "biz_orders", PKValue: "2", Status: "PENDING", CreatedAt: oldTS},
		{DLQID: "d-ret-1", EventID: "de3", TableName: "biz_orders", PKValue: "3", Status: "RETRIED", CreatedAt: oldTS},
		{DLQID: "d-ret-2", EventID: "de4", TableName: "biz_orders", PKValue: "4", Status: "RETRIED", CreatedAt: oldTS},
		{DLQID: "d-dis-1", EventID: "de5", TableName: "biz_orders", PKValue: "5", Status: "DISMISSED", CreatedAt: oldTS},
		{DLQID: "d-dis-2", EventID: "de6", TableName: "biz_orders", PKValue: "6", Status: "DISMISSED", CreatedAt: oldTS},
		{DLQID: "d-dis-fresh", EventID: "de7", TableName: "biz_orders", PKValue: "7", Status: "DISMISSED", CreatedAt: freshTS},
	}
	for _, d := range dlqs {
		if err := db.SaveDLQ(ctx, d); err != nil {
			t.Fatalf("SaveDLQ %s: %v", d.DLQID, err)
		}
	}

	// 5. Seed 8 _sync_row_meta rows: 3 old active rows (MUST keep!), 4 old deleted tombstones (prune!), 1 fresh tombstone (keep!)
	for i := 1; i <= 3; i++ {
		if err := db.UpsertRowMeta(ctx, &conflict.RowMeta{
			TableName: "biz_orders", PKValue: fmt.Sprintf("ACTIVE-%d", i), LastHLC: ts, LastOriginNode: "node-a",
			ColStamps: map[string]conflict.ColStamp{"status": {HLC: ts, OriginNode: "node-a"}},
		}); err != nil {
			t.Fatalf("UpsertRowMeta active %d: %v", i, err)
		}
	}
	for i := 1; i <= 5; i++ {
		if err := db.UpsertRowMeta(ctx, &conflict.RowMeta{
			TableName: "biz_orders", PKValue: fmt.Sprintf("TOMB-%d", i), LastHLC: ts, LastOriginNode: "node-a",
			ColStamps: map[string]conflict.ColStamp{
				"status":                     {HLC: ts, OriginNode: "node-a"},
				conflict.DeletedMetaSentinel: {HLC: ts, OriginNode: "node-a"},
			},
		}); err != nil {
			t.Fatalf("UpsertRowMeta tomb %d: %v", i, err)
		}
	}
	if _, err := db.db.ExecContext(ctx, `UPDATE _sync_row_meta SET updated_at = '2020-01-01 00:00:00' WHERE pk_value != 'TOMB-5'`); err != nil {
		t.Fatalf("backdate row_meta: %v", err)
	}

	// Pass 1: Strict zero-loss chunked GC (ChunkSize=3 forces multi-chunk delete loops on every table!)
	cutoff := time.Now().Add(-24 * time.Hour)
	rep1, err := db.PruneSidecar(ctx, SidecarPrunePolicy{
		MaxOutboxSeq:    5,
		OutboxBefore:    cutoff,
		AppliedBefore:   cutoff,
		ConflictBefore:  cutoff,
		DLQBefore:       cutoff,
		TombstoneBefore: cutoff,
		ChunkSize:       3,
		ReclaimSpace:    true,
	})
	if err != nil {
		t.Fatalf("PruneSidecar pass 1: %v", err)
	}

	if rep1.OutboxDeleted != 5 || rep1.OutboxBacklogRows != 5 {
		t.Fatalf("pass 1 outbox: want deleted=5 backlog=5 (seqs 6..8 protected above watermark!), got %+v", rep1)
	}
	if rep1.AppliedDeleted != 6 {
		t.Fatalf("pass 1 applied: want deleted=6, got %d", rep1.AppliedDeleted)
	}
	if rep1.ConflictsDeleted != 4 {
		t.Fatalf("pass 1 conflicts: want deleted=4, got %d", rep1.ConflictsDeleted)
	}
	if pendC, _ := db.CountPendingConflicts(ctx); pendC != 2 {
		t.Fatalf("pass 1 must NEVER delete PENDING conflicts: want 2, got %d", pendC)
	}
	if rep1.DLQDeleted != 4 {
		t.Fatalf("pass 1 dlq: want deleted=4, got %d", rep1.DLQDeleted)
	}
	if pendD, _ := db.CountPendingDLQ(ctx); pendD != 2 {
		t.Fatalf("pass 1 must NEVER delete PENDING DLQ: want 2, got %d", pendD)
	}
	if rep1.TombstonesDeleted != 4 {
		t.Fatalf("pass 1 tombstones: want deleted=4, got %d", rep1.TombstonesDeleted)
	}
	// Verify all 3 old active rows + fresh TOMB-5 are 100% preserved, while TOMB-1..4 are gone!
	for i := 1; i <= 3; i++ {
		if m, _ := db.GetRowMeta(ctx, "biz_orders", fmt.Sprintf("ACTIVE-%d", i)); m == nil {
			t.Fatalf("active row meta ACTIVE-%d was erroneously pruned!", i)
		}
	}
	for i := 1; i <= 4; i++ {
		if m, _ := db.GetRowMeta(ctx, "biz_orders", fmt.Sprintf("TOMB-%d", i)); m != nil {
			t.Fatalf("expired tombstone TOMB-%d should have been pruned, still exists: %+v", i, m)
		}
	}
	if m, _ := db.GetRowMeta(ctx, "biz_orders", "TOMB-5"); m == nil {
		t.Fatal("fresh tombstone TOMB-5 should have been retained")
	}

	// A capacity signal arriving before commit rolls back both the deletion and its gap evidence.
	checks := 0
	held, err := db.PruneSidecar(ctx, SidecarPrunePolicy{
		ForceOutboxBefore: cutoff,
		ChunkSize:         2,
		AllowForceOutboxPrune: func() bool {
			checks++
			return checks == 1
		},
		BuildOutboxGaps: func(events []model.SyncEvent) []model.HistoryGapRecord {
			return []model.HistoryGapRecord{{GapID: "capacity-race", NodeID: "node-a",
				RemovedFromSeq: events[0].SeqID, RemovedThroughSeq: events[len(events)-1].SeqID}}
		},
	})
	if err != nil || checks != 2 || held.OutboxDeleted != 0 || held.OutboxBacklogRows != 5 {
		t.Fatalf("pressure during forced cleanup: checks=%d report=%+v err=%v", checks, held, err)
	}
	if gaps, err := LoadHistoryGaps(ctx, db); err != nil || len(gaps) != 0 {
		t.Fatalf("pressure left committed gap evidence: %+v %v", gaps, err)
	}

	// Pass 2: The explicit age override works again after capacity recovers.
	rep2, err := db.PruneSidecar(ctx, SidecarPrunePolicy{
		MaxOutboxSeq:      5,
		ForceOutboxBefore: cutoff,
		ChunkSize:         2,
		ReclaimSpace:      true,
	})
	if err != nil {
		t.Fatalf("PruneSidecar pass 2 (zombie cap): %v", err)
	}
	if rep2.OutboxDeleted != 3 || rep2.OutboxBacklogRows != 2 {
		t.Fatalf("pass 2 zombie cap: want deleted=3 backlog=2, got %+v", rep2)
	}
}

func TestSidecarGCIndexes_MySQLAndPostgresDDL(t *testing.T) {
	requiredIndexes := []string{
		"idx_outbox_created",
		"idx_applied_at",
		"idx_row_meta_updated",
		"idx_conflicts_status_time",
		"idx_dlq_status_time",
	}

	for _, info := range []MySQLServerInfo{
		{Major: 5, Minor: 6, SupportsJSONObject: false, SupportsLargePrefix: false},
		{Major: 8, Minor: 4, SupportsJSONObject: true, SupportsLargePrefix: true},
	} {
		list, err := BuildMySQLSystemTableDDLsForInfo("treesync_meta", info)
		if err != nil {
			t.Fatalf("BuildMySQLSystemTableDDLsForInfo(%d.%d): %v", info.Major, info.Minor, err)
		}
		ddls := strings.Join(list, "\n")
		for _, idx := range requiredIndexes {
			if !strings.Contains(ddls, idx) {
				t.Errorf("MySQL %d.%d DDL missing GC index %q", info.Major, info.Minor, idx)
			}
		}
	}

	pgRequiredIndexes := []string{
		"idx_sync_outbox_created",
		"idx_sync_applied_at",
		"idx_sync_row_meta_updated",
		"idx_sync_conflicts_status_time",
		"idx_sync_dlq_status_time",
	}
	pgList, err := BuildPostgresSystemTableDDLs("treesync_meta")
	if err != nil {
		t.Fatalf("BuildPostgresSystemTableDDLs: %v", err)
	}
	pgDDLs := strings.Join(pgList, "\n")
	for _, idx := range pgRequiredIndexes {
		if !strings.Contains(pgDDLs, idx) {
			t.Errorf("PostgreSQL DDL missing GC index %q", idx)
		}
	}
}

// TestSQLiteLegacySidecarUpgradeToV140 verifies zero-downtime upgrade from a legacy SQLite DB
// created before v1.3.7 (lacking _sync_row_meta.is_deleted and _sync_row_meta.owner_node_id).
func TestSQLiteLegacySidecarUpgradeToV140(t *testing.T) {
	ctx := context.Background()
	db, err := NewSQLiteAdapter(filepath.Join(t.TempDir(), "legacy_v136.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Seed pre-v1.3.7 _sync_row_meta without is_deleted or owner_node_id
	if err := db.ExecDDL(ctx, `CREATE TABLE _sync_row_meta (
		table_name TEXT NOT NULL,
		pk_value TEXT NOT NULL,
		last_hlc TEXT NOT NULL,
		last_origin_node TEXT NOT NULL,
		last_origin_level INTEGER NOT NULL DEFAULT 0,
		last_event_id TEXT NOT NULL,
		col_stamps_json TEXT DEFAULT '{}',
		updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
		PRIMARY KEY (table_name, pk_value)
	)`); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, `INSERT INTO _sync_row_meta(table_name, pk_value, last_hlc, last_origin_node, last_origin_level, last_event_id, col_stamps_json)
		VALUES ('wt_plain', 'R1', '1000:0:branch-a', 'branch-a', 1, 'e1', '{}')`); err != nil {
		t.Fatal(err)
	}

	// Upgrading via InitSystemTables MUST succeed idempotently without "no such column: owner_node_id"!
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatalf("legacy SQLite InitSystemTables failed: %v", err)
	}
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatalf("second idempotent InitSystemTables failed: %v", err)
	}

	m, err := db.GetRowMeta(ctx, "wt_plain", "R1")
	if err != nil || m == nil || m.OwnerNodeID != "" {
		t.Fatalf("expected legacy row meta readable with empty owner_node_id, got %+v err=%v", m, err)
	}
	m.OwnerNodeID = "branch-a"
	if err := db.UpsertRowMeta(ctx, m); err != nil {
		t.Fatalf("UpsertRowMeta with owner_node_id failed after migration: %v", err)
	}
	m2, err := db.GetRowMeta(ctx, "wt_plain", "R1")
	if err != nil || m2 == nil || m2.OwnerNodeID != "branch-a" {
		t.Fatalf("expected persisted owner_node_id='branch-a', got %+v err=%v", m2, err)
	}
}
