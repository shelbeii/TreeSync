package storage

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"time"
)

const AdminRequestKeyPrefix = "admin_request:"

// AdminRequestStore implements durable admission and receipts across all holders
// of a node's lease. Storage adapters can expose it through AdminRequests.
type AdminRequestStore interface {
	Claim(ctx context.Context, key string, pending []byte, ttl time.Duration) (bool, []byte, error)
	Finish(ctx context.Context, key string, pending, receipt []byte, ttl time.Duration) error
	PruneExpired(ctx context.Context) error
}

// sqlAdminRequestStore uses the existing sidecar configuration table. For its
// namespace only, version is an expiry time in database-clock milliseconds.
type sqlAdminRequestStore struct {
	db      *sql.DB
	table   string
	lease   string
	dialect string
	clock   string
	mu      *sync.Mutex
}

func (s *sqlAdminRequestStore) lock() func() {
	if s.mu == nil {
		return func() {}
	}
	s.mu.Lock()
	return s.mu.Unlock
}

func NewAdminRequestStore(db DBAdapter) AdminRequestStore {
	if provider, ok := db.(interface{ AdminRequests() AdminRequestStore }); ok {
		return provider.AdminRequests()
	}
	switch a := db.(type) {
	case *MySQLAdapter:
		return &sqlAdminRequestStore{a.db, a.sysTable("_sync_config_store"), a.sysTable("_sync_leader_lease"), "mysql",
			mysqlLeaseClockMillis, nil}
	case *PostgresAdapter:
		return &sqlAdminRequestStore{a.db, a.sysTable("_sync_config_store"), a.sysTable("_sync_leader_lease"), "postgres",
			"CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT)", nil}
	case *SQLiteAdapter:
		return &sqlAdminRequestStore{a.db, "_sync_config_store", "_sync_leader_lease", "sqlite",
			"CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)", &a.mu}
	default:
		return nil
	}
}

func (s *sqlAdminRequestStore) bind(position int) string {
	if s.dialect == "postgres" {
		return fmt.Sprintf("$%d", position)
	}
	return "?"
}

// Claim persists a unique pending payload before its operation may start. A competing
// instance sharing this sidecar sees the existing payload under the same SQL row lock.
func (s *sqlAdminRequestStore) Claim(ctx context.Context, key string, pending []byte, ttl time.Duration) (bool, []byte, error) {
	unlock := s.lock()
	defer unlock()

	var (
		claimed  bool
		existing []byte
	)
	err := RetryTransient(ctx, 3, func() error {
		claimed = false
		existing = nil
		tx, err := beginFencedWrite(ctx, s.db, s.dialect, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()

		conflict := " ON CONFLICT(config_key) DO NOTHING"
		lock := " FOR UPDATE"
		switch s.dialect {
		case "mysql":
			conflict = " ON DUPLICATE KEY UPDATE config_key = config_key"
		case "sqlite":
			lock = ""
		}
		insert := "INSERT INTO " + s.table + " (config_key, version, payload_json) VALUES (" +
			s.bind(1) + ", " + s.clock + " + " + s.bind(2) + ", " + s.bind(3) + ")" + conflict
		if _, err := tx.ExecContext(ctx, insert, key, ttl.Milliseconds(), string(pending)); err != nil {
			return err
		}
		var expiresAt, now int64
		selectRow := "SELECT version, payload_json, " + s.clock + " FROM " + s.table + " WHERE config_key = " + s.bind(1) + lock
		if err := tx.QueryRowContext(ctx, selectRow, key).Scan(&expiresAt, &existing, &now); err != nil {
			return err
		}
		claimed = bytes.Equal(existing, pending)
		if !claimed && expiresAt <= now {
			update := "UPDATE " + s.table + " SET version = " + s.bind(1) + ", payload_json = " + s.bind(2) +
				" WHERE config_key = " + s.bind(3)
			if _, err := tx.ExecContext(ctx, update, now+ttl.Milliseconds(), string(pending), key); err != nil {
				return err
			}
			claimed = true
		}
		return commitLeaderWrite(ctx, tx, s.lease, s.dialect)
	})
	if err != nil {
		return false, nil, err
	}
	if claimed {
		return true, nil, nil
	}
	return false, existing, nil
}

// Finish replaces only this instance's reservation. A lease change or an expired
// reservation that was replaced leaves the current receipt intact.
func (s *sqlAdminRequestStore) Finish(ctx context.Context, key string, pending, receipt []byte, ttl time.Duration) error {
	unlock := s.lock()
	defer unlock()
	query := "UPDATE " + s.table + " SET version = " + s.clock + " + " + s.bind(1) + ", payload_json = " + s.bind(2) +
		" WHERE config_key = " + s.bind(3) + " AND payload_json = " + s.bind(4)
	res, err := execLeaderWrite(ctx, s.db, s.lease, s.dialect, query, ttl.Milliseconds(), string(receipt), key, string(pending))
	if err != nil {
		return err
	}
	updated, err := res.RowsAffected()
	if err == nil && updated != 1 {
		return fmt.Errorf("management request reservation no longer belongs to this operation")
	}
	return err
}

// PruneExpired removes expired receipts in bounded chunks (up to 64 chunks = 16,384 rows per GC pass),
// releasing the lock between chunks so SQLite writers are never starved, and rechecks expiry at deletion
// in case another instance claimed or finished one of the selected keys.
func (s *sqlAdminRequestStore) PruneExpired(ctx context.Context) error {
	const (
		chunkSize = 256
		maxChunks = 64
	)
	pattern := strings.ReplaceAll(AdminRequestKeyPrefix, "_", "!_") + "%"
	selectQuery := "SELECT config_key FROM " + s.table + " WHERE config_key LIKE " + s.bind(1) +
		" ESCAPE '!' AND version <= " + s.clock + " LIMIT " + s.bind(2)

	for chunk := 0; chunk < maxChunks; chunk++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		deleted, err := func() (int, error) {
			unlock := s.lock()
			defer unlock()
			rows, err := s.db.QueryContext(ctx, selectQuery, pattern, chunkSize)
			if err != nil {
				return 0, err
			}
			defer rows.Close()

			var args []any
			var binds []string
			for rows.Next() {
				var key string
				if err := rows.Scan(&key); err != nil {
					return 0, err
				}
				args = append(args, key)
				binds = append(binds, s.bind(len(args)))
			}
			if err := rows.Err(); err != nil {
				return 0, err
			}
			if err := rows.Close(); err != nil {
				return 0, err
			}
			if len(args) == 0 {
				return 0, nil
			}
			delQuery := "DELETE FROM " + s.table + " WHERE config_key IN (" + strings.Join(binds, ",") + ") AND version <= " + s.clock
			if _, err := execLeaderWrite(ctx, s.db, s.lease, s.dialect, delQuery, args...); err != nil {
				return 0, err
			}
			return len(args), nil
		}()
		if err != nil {
			return err
		}
		if deleted < chunkSize {
			return nil
		}
	}
	return nil
}
