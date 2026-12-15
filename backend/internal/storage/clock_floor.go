package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/hlc"
)

const clockFloorKey = "hlc_commit_floor"

// ErrSyncStateCommit means a replication bookkeeping failure must be retried.
var ErrSyncStateCommit = errors.New("commit replication state")

// The floor participates in the same transaction as the row version and outbox.
// SQL takes the maximum so an older shard that commits last cannot lower it.
func persistClockFloor(ctx context.Context, tx *sql.Tx, table, dialect string, floor hlc.Timestamp) error {
	if floor.PhysicalMS <= 0 {
		return nil
	}
	// The node tie-breaker need not survive a restart. The next tick advances
	// the logical component and uses the local node ID.
	floor.NodeID = ""
	value := floor.String()
	var query string
	args := []any{clockFloorKey, value}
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

type loadClockConfig func(context.Context, string) (int64, []byte, bool, error)

func loadClockFloor(ctx context.Context, load loadClockConfig, db clockFloorSession, rowMeta, outbox, config, dialect, lease string) (hlc.Timestamp, error) {
	_, raw, found, err := load(ctx, clockFloorKey)
	if err != nil {
		return hlc.Timestamp{}, err
	}
	if found {
		return hlc.Parse(string(raw))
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
	load := func(ctx context.Context, key string) (int64, []byte, bool, error) {
		return a.loadConfig(ctx, session, key)
	}
	return loadClockFloor(ctx, load, session, a.sysTable("_sync_row_meta"), a.sysTable("_sync_outbox"), a.sysTable("_sync_config_store"), "mysql", a.sysTable("_sync_leader_lease"))
}

func (a *PostgresAdapter) LoadClockFloor(ctx context.Context) (hlc.Timestamp, error) {
	return loadClockFloor(ctx, a.LoadConfig, a.db, a.sysTable("_sync_row_meta"), a.sysTable("_sync_outbox"), a.sysTable("_sync_config_store"), "postgres", "")
}

func (a *SQLiteAdapter) LoadClockFloor(ctx context.Context) (hlc.Timestamp, error) {
	return loadClockFloor(ctx, a.LoadConfig, a.db, "_sync_row_meta", "_sync_outbox", "_sync_config_store", "sqlite", "")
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
