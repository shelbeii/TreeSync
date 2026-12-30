package storage

import (
	"context"
	"time"

	"github.com/treesync/treesync/internal/model"
)

// DefaultGCChunkSize bounds each DELETE mini-transaction so large sidecar cleanup never locks tables
// or bloats InnoDB undo / PostgreSQL WAL.
const DefaultGCChunkSize = 5000

// SidecarPrunePolicy defines bounded-growth retention thresholds across all historical/tombstone sidecar tables.
// Zero time values skip pruning that specific table.
type SidecarPrunePolicy struct {
	MaxOutboxSeq          int64     // Safe watermark: prune _sync_outbox seq_id <= MaxOutboxSeq (protects offline peers!)
	OutboxBefore          time.Time // Prune confirmed _sync_outbox rows older than this
	BuildOutboxGaps       func([]model.SyncEvent) []model.HistoryGapRecord
	AllowForceOutboxPrune func() bool
	ForceOutboxBefore     time.Time // Optional hard safety cap for permanently dead zombie peers (zero = strict zero-loss, never force-delete)
	ForceMaxOutboxSeq     int64     // Optional upper seq_id bound for per-edge lag isolation (0 = unbounded global OutboxMaxRetention)
	AppliedBefore         time.Time // Prune _sync_applied_events older than this
	ConflictBefore        time.Time // Prune AUTO_RESOLVED/RESOLVED _sync_conflicts older than this (NEVER PENDING!)
	DLQBefore             time.Time // Prune RETRIED/DISMISSED _sync_dlq older than this (NEVER PENDING!)
	TombstoneBefore       time.Time // Prune deleted-row _sync_row_meta tombstones older than this (NEVER active rows!)
	ChunkSize             int       // Rows deleted per chunked mini-transaction (defaults to DefaultGCChunkSize)
	ReclaimSpace          bool      // On SQLite: run lightweight PRAGMA incremental_vacuum when rows were deleted
}

// SidecarPruneReport summarizes rows reclaimed across all sidecar tables in a single GC pass.
type SidecarPruneReport struct {
	OutboxDeleted     int64 `json:"outbox_deleted"`
	AppliedDeleted    int64 `json:"applied_deleted"`
	ConflictsDeleted  int64 `json:"conflicts_deleted"`
	DLQDeleted        int64 `json:"dlq_deleted"`
	TombstonesDeleted int64 `json:"tombstones_deleted"`
	OutboxBacklogRows int64 `json:"outbox_backlog_rows"`
}

// TotalDeleted returns the sum of all reclaimed sidecar rows.
func (r SidecarPruneReport) TotalDeleted() int64 {
	return r.OutboxDeleted + r.AppliedDeleted + r.ConflictsDeleted + r.DLQDeleted + r.TombstonesDeleted
}

// ExtendedPruneAdapter is implemented by MySQLAdapter, PostgresAdapter, and SQLiteAdapter
// to enforce strict bounded storage growth across all 9 _sync_* sidecar tables without table-locking deletes.
type ExtendedPruneAdapter interface {
	PruneSidecar(ctx context.Context, policy SidecarPrunePolicy) (SidecarPruneReport, error)
}

func normalizeGCChunkSize(n int) int {
	if n <= 0 {
		return DefaultGCChunkSize
	}
	if n > 50000 {
		return 50000
	}
	return n
}
