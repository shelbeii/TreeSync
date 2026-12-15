package storage

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"strings"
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
}

func NewAdminRequestStore(db DBAdapter) AdminRequestStore {
	if provider, ok := db.(interface{ AdminRequests() AdminRequestStore }); ok {
		return provider.AdminRequests()
	}
	switch a := db.(type) {
	case *MySQLAdapter:
		return &sqlAdminRequestStore{a.db, a.sysTable("_sync_config_store"), a.sysTable("_sync_leader_lease"), "mysql",
			"CAST(UNIX_TIMESTAMP(NOW(3)) * 1000 AS SIGNED)"}
	case *PostgresAdapter:
		return &sqlAdminRequestStore{a.db, a.sysTable("_sync_config_store"), a.sysTable("_sync_leader_lease"), "postgres",
			"CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT)"}
	case *SQLiteAdapter:
		return &sqlAdminRequestStore{a.db, "_sync_config_store", "_sync_leader_lease", "sqlite",
			"CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)"}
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
	tx, err := beginFencedWrite(ctx, s.db, s.dialect, nil)
	if err != nil {
		return false, nil, err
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
		return false, nil, err
	}
	var expiresAt, now int64
	var existing []byte
	selectRow := "SELECT version, payload_json, " + s.clock + " FROM " + s.table + " WHERE config_key = " + s.bind(1) + lock
	if err := tx.QueryRowContext(ctx, selectRow, key).Scan(&expiresAt, &existing, &now); err != nil {
		return false, nil, err
	}
	claimed := bytes.Equal(existing, pending)
	if !claimed && expiresAt <= now {
		update := "UPDATE " + s.table + " SET version = " + s.bind(1) + ", payload_json = " + s.bind(2) +
			" WHERE config_key = " + s.bind(3)
		if _, err := tx.ExecContext(ctx, update, now+ttl.Milliseconds(), string(pending), key); err != nil {
			return false, nil, err
		}
		claimed = true
	}
	if err := commitLeaderWrite(ctx, tx, s.lease, s.dialect); err != nil {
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

// PruneExpired removes only expired receipts, in one bounded chunk, and rechecks expiry
// at deletion in case another instance claimed or finished one of the selected keys.
func (s *sqlAdminRequestStore) PruneExpired(ctx context.Context) error {
	const chunkSize = 256
	query := "SELECT config_key FROM " + s.table + " WHERE config_key LIKE " + s.bind(1) +
		" ESCAPE '!' AND version <= " + s.clock + " LIMIT " + s.bind(2)
	pattern := strings.ReplaceAll(AdminRequestKeyPrefix, "_", "!_") + "%"
	rows, err := s.db.QueryContext(ctx, query, pattern, chunkSize)
	if err != nil {
		return err
	}
	defer rows.Close()

	var args []any
	var binds []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return err
		}
		args = append(args, key)
		binds = append(binds, s.bind(len(args)))
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if len(args) == 0 {
		return nil
	}
	query = "DELETE FROM " + s.table + " WHERE config_key IN (" + strings.Join(binds, ",") + ") AND version <= " + s.clock
	_, err = execLeaderWrite(ctx, s.db, s.lease, s.dialect, query, args...)
	return err
}
