package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/hlc"
)

const (
	clockFloorKey     = "hlc_commit_floor"
	clockFloorStripes = 32
)

var clockFloorStripeSeq atomic.Uint32

// ErrSyncStateCommit means a replication bookkeeping failure must be retried.
var ErrSyncStateCommit = errors.New("commit replication state")

// The floor participates in the same transaction as the row version and outbox.
// On MySQL and PostgreSQL, writes are striped across 32 slots to eliminate single-row
// hot lock contention across parallel apply shards while preserving exact monotonicity.
func persistClockFloor(ctx context.Context, tx *sql.Tx, table, dialect string, floor hlc.Timestamp) error {
	if floor.PhysicalMS <= 0 {
		return nil
	}
	// The node tie-breaker need not survive a restart. The next tick advances
	// the logical component and uses the local node ID.
	floor.NodeID = ""
	value := floor.String()
	key := clockFloorKey
	if dialect == "mysql" || dialect == "postgres" {
		slot := clockFloorStripeSeq.Add(1) % clockFloorStripes
		key = fmt.Sprintf("%s:%d", clockFloorKey, slot)
	}
	var query string
	args := []any{key, value}
	switch dialect {
	case "mysql":
		query = fmt.Sprintf(`INSERT INTO %s (config_key, version, payload_json) VALUES (?, 1, ?)
			ON DUPLICATE KEY UPDATE payload_json = GREATEST(payload_json, ?)`, table)
		args = append(args, value)
	case "postgres":
		query = fmt.Sprintf(`INSERT INTO %s AS current_floor (config_key, version, payload_json) VALUES ($1, 1, $2)
			ON CONFLICT (config_key) DO UPDATE SET payload_json = EXCLUDED.payload_json
			WHERE current_floor.payload_json < EXCLUDED.payload_json`, table)
	case "sqlite":
		query = `INSERT INTO _sync_config_store (config_key, version, payload_json) VALUES (?, 1, ?)
			ON CONFLICT (config_key) DO UPDATE SET payload_json = excluded.payload_json
			WHERE _sync_config_store.payload_json < excluded.payload_json`
	}
	if _, err := tx.ExecContext(ctx, query, args...); err != nil {
		return fmt.Errorf("%w: persist HLC floor: %w", ErrSyncStateCommit, err)
	}
	return nil
}

type clockFloorSession interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
	BeginTx(context.Context, *sql.TxOptions) (*sql.Tx, error)
}

func loadClockFloor(ctx context.Context, db clockFloorSession, rowMeta, outbox, config, dialect, lease string) (hlc.Timestamp, error) {
	// Read MAX(payload_json) across both legacy unstriped 'hlc_commit_floor' and striped 'hlc_commit_floor:0..31'.
	var persisted string
	var floorQuery string
	if dialect == "postgres" {
		floorQuery = "SELECT COALESCE(MAX(payload_json), '') FROM " + config + " WHERE config_key = $1 OR config_key LIKE $2 ESCAPE '!'"
	} else {
		floorQuery = "SELECT COALESCE(MAX(payload_json), '') FROM " + config + " WHERE config_key = ? OR config_key LIKE ? ESCAPE '!'"
	}
	if err := db.QueryRowContext(ctx, floorQuery, clockFloorKey, escapeLikeBang(clockFloorKey)+":%").Scan(&persisted); err != nil {
		return hlc.Timestamp{}, err
	}
	if persisted != "" {
		return hlc.Parse(persisted)
	}
	// Backfill from the versions an older binary could persist before the floor existed.
	var value string
	if err := db.QueryRowContext(ctx, "SELECT COALESCE(MAX(last_hlc), '') FROM "+rowMeta).Scan(&value); err != nil {
		return hlc.Timestamp{}, err
	}
	floor, err := hlc.Parse(value)
	if err != nil {
		return hlc.Timestamp{}, err
	}
	var emitted hlc.Timestamp
	err = db.QueryRowContext(ctx, "SELECT hlc_ts, hlc_logical, hlc_node FROM "+outbox+
		" ORDER BY hlc_ts DESC, hlc_logical DESC LIMIT 1").Scan(&emitted.PhysicalMS, &emitted.Logical, &emitted.NodeID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return hlc.Timestamp{}, err
	}
	floor = latestClock(floor, emitted)
	if floor.PhysicalMS <= 0 {
		return floor, nil
	}
	// The seed is a monotonic metadata write, including when opening a warm
	// standby. It preserves pre-upgrade evidence before history can be pruned.
	seed, err := db.BeginTx(ctx, nil)
	if err != nil {
		return hlc.Timestamp{}, err
	}
	defer seed.Rollback()
	if err := persistClockFloor(ctx, seed, config, dialect, floor); err != nil {
		return hlc.Timestamp{}, err
	}
	if lease != "" {
		if err := commitLeaderWrite(ctx, seed, lease, dialect); err != nil {
			return hlc.Timestamp{}, err
		}
	} else if err := seed.Commit(); err != nil {
		return hlc.Timestamp{}, err
	}
	return floor, nil
}

func (a *MySQLAdapter) LoadClockFloor(ctx context.Context) (hlc.Timestamp, error) {
	var session clockFloorSession = a.db
	if mysqlBinlogSource(ctx) != "" {
		conn, err := a.db.Conn(ctx)
		if err != nil {
			return hlc.Timestamp{}, err
		}
		defer conn.Close()
		if err := checkMySQLBinlogSource(ctx, conn); err != nil {
			return hlc.Timestamp{}, err
		}
		session = conn
	}
	return loadClockFloor(ctx, session, a.sysTable("_sync_row_meta"), a.sysTable("_sync_outbox"), a.sysTable("_sync_config_store"), "mysql", a.sysTable("_sync_leader_lease"))
}

func (a *PostgresAdapter) LoadClockFloor(ctx context.Context) (hlc.Timestamp, error) {
	return loadClockFloor(ctx, a.db, a.sysTable("_sync_row_meta"), a.sysTable("_sync_outbox"), a.sysTable("_sync_config_store"), "postgres", "")
}

func (a *SQLiteAdapter) LoadClockFloor(ctx context.Context) (hlc.Timestamp, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return loadClockFloor(ctx, a.db, "_sync_row_meta", "_sync_outbox", "_sync_config_store", "sqlite", "")
}

func latestClock(a, b hlc.Timestamp) hlc.Timestamp {
	if hlc.Compare(b, a) > 0 {
		return b
	}
	return a
}

func rowMetaClock(floor hlc.Timestamp, meta *conflict.RowMeta) hlc.Timestamp {
	if meta != nil {
		return latestClock(floor, meta.LastHLC)
	}
	return floor
}
