package storage

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	"modernc.org/sqlite"
)

// IsCapacityError identifies retryable storage exhaustion, including database quotas.
func IsCapacityError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) {
		return true
	}
	var mysqlErr *mysql.MySQLError
	var pgErr *pgconn.PgError
	var sqliteErr *sqlite.Error
	if (errors.As(err, &mysqlErr) && (mysqlErr.Number == 1021 || mysqlErr.Number == 1114)) ||
		(errors.As(err, &pgErr) && pgErr.Code == "53100") ||
		(errors.As(err, &sqliteErr) && sqliteErr.Code() == 13) {
		return true
	}
	msg := strings.ToLower(err.Error())
	for _, token := range []string{"error 1021", "error 1114", "sqlstate 53100", "sqlite_full", "database or disk is full",
		"no space left on device", "disk quota exceeded", "there is not enough space on the disk"} {
		if strings.Contains(msg, token) {
			return true
		}
	}
	return false
}

type OutboxStats struct {
	Rows   int64
	Oldest time.Time
}

type OutboxStatsAdapter interface {
	UnconfirmedOutboxStats(ctx context.Context, afterSeq int64) (OutboxStats, error)
}

func readOutboxStats(ctx context.Context, db *sql.DB, query string, afterSeq int64) (OutboxStats, error) {
	var stats OutboxStats
	var oldest sql.NullInt64
	err := db.QueryRowContext(ctx, query, afterSeq).Scan(&stats.Rows, &oldest)
	if oldest.Valid {
		stats.Oldest = time.Unix(oldest.Int64, 0)
	}
	return stats, err
}

func (a *SQLiteAdapter) UnconfirmedOutboxStats(ctx context.Context, afterSeq int64) (OutboxStats, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return readOutboxStats(ctx, a.db, "SELECT COUNT(*), unixepoch(MIN(created_at)) FROM _sync_outbox WHERE seq_id > ?", afterSeq)
}

func (a *MySQLAdapter) UnconfirmedOutboxStats(ctx context.Context, afterSeq int64) (OutboxStats, error) {
	return readOutboxStats(ctx, a.db, "SELECT COUNT(*), UNIX_TIMESTAMP(MIN(created_at)) FROM "+a.sysTable("_sync_outbox")+" WHERE seq_id > ?", afterSeq)
}

func (a *PostgresAdapter) UnconfirmedOutboxStats(ctx context.Context, afterSeq int64) (OutboxStats, error) {
	return readOutboxStats(ctx, a.db, "SELECT COUNT(*), CAST(EXTRACT(EPOCH FROM MIN(created_at)) AS BIGINT) FROM "+a.sysTable("_sync_outbox")+" WHERE seq_id > $1", afterSeq)
}

// OutboxReplayRangeAdapter proves a historical sequence interval is still
// intact. This is only used on a confirmed receiver cursor rollback.
type OutboxReplayRangeAdapter interface {
	CountOutboxRange(ctx context.Context, afterSeq, throughSeq int64) (int64, error)
}

func (a *SQLiteAdapter) CountOutboxRange(ctx context.Context, afterSeq, throughSeq int64) (int64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return countOutboxRange(ctx, a.db, "SELECT COUNT(*) FROM _sync_outbox WHERE seq_id > ? AND seq_id <= ?", afterSeq, throughSeq)
}

func (a *MySQLAdapter) CountOutboxRange(ctx context.Context, afterSeq, throughSeq int64) (int64, error) {
	return countOutboxRange(ctx, a.db, "SELECT COUNT(*) FROM "+a.sysTable("_sync_outbox")+" WHERE seq_id > ? AND seq_id <= ?", afterSeq, throughSeq)
}

func (a *PostgresAdapter) CountOutboxRange(ctx context.Context, afterSeq, throughSeq int64) (int64, error) {
	return countOutboxRange(ctx, a.db, "SELECT COUNT(*) FROM "+a.sysTable("_sync_outbox")+" WHERE seq_id > $1 AND seq_id <= $2", afterSeq, throughSeq)
}

func countOutboxRange(ctx context.Context, db *sql.DB, query string, afterSeq, throughSeq int64) (int64, error) {
	var rows int64
	err := db.QueryRowContext(ctx, query, afterSeq, throughSeq).Scan(&rows)
	return rows, err
}

// SidecarCapacity distinguishes a known database or filesystem limit from an unavailable measurement.
type SidecarCapacity struct {
	FreeBytes uint64
	FreeKnown bool
	QuotaFull bool
}

// ProbeSidecarCapacity uses SQLite's own page budget and the volume containing its main database.
// A configured path can also expose a co-located database volume to the agent.
func ProbeSidecarCapacity(ctx context.Context, db DBAdapter, path string) (SidecarCapacity, error) {
	var capacity SidecarCapacity
	if sqliteDB, ok := db.(*SQLiteAdapter); ok {
		filename, quotaFull, err := sqliteDB.capacity(ctx)
		if err != nil {
			return capacity, err
		}
		capacity.QuotaFull = quotaFull
		if path == "" && filename != "" {
			path = filepath.Dir(filename)
		}
	}
	if path != "" {
		free, err := volumeFreeBytes(path)
		if err != nil {
			return capacity, err
		}
		capacity.FreeBytes, capacity.FreeKnown = free, true
	}
	return capacity, nil
}

func (a *SQLiteAdapter) capacity(ctx context.Context) (string, bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	conn, err := a.db.Conn(ctx)
	if err != nil {
		return "", false, err
	}
	defer conn.Close()
	var filename string
	if err := conn.QueryRowContext(ctx, "SELECT file FROM pragma_database_list WHERE name='main'").Scan(&filename); err != nil {
		return "", false, err
	}
	var pages, maxPages, freePages int64
	for i, pragma := range []string{"page_count", "max_page_count", "freelist_count"} {
		value := []*int64{&pages, &maxPages, &freePages}[i]
		if err := conn.QueryRowContext(ctx, "PRAGMA main."+pragma).Scan(value); err != nil {
			return filename, false, err
		}
	}
	return filename, pages >= maxPages && freePages == 0, nil
}

func freeBlockBytes(blocks, blockSize uint64) uint64 {
	if blockSize > 0 && blocks > math.MaxUint64/blockSize {
		return math.MaxUint64
	}
	return blocks * blockSize
}
