package storage

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"strings"

	"github.com/google/uuid"
)

const MySQLBinlogSourceVariables = `SHOW GLOBAL VARIABLES WHERE Variable_name IN ('server_uuid', 'server_uid', 'hostname', 'port', 'server_id', 'version')`

// BinlogSourceMismatch identifies an instance change before a file coordinate
// can be used on the observed instance.
type BinlogSourceMismatch struct {
	Expected string
	Actual   string
}

func (e *BinlogSourceMismatch) Error() string {
	return fmt.Sprintf("binlog source identity changed: expected %s, connected to %s", e.Expected, e.Actual)
}

func MySQLBinlogSourceIdentity(vars map[string]string) (string, error) {
	if id := strings.TrimSpace(vars["server_uuid"]); id != "" {
		u, err := uuid.Parse(id)
		if err != nil || u == uuid.Nil {
			return "", fmt.Errorf("invalid MySQL server_uuid")
		}
		return "mysql:" + u.String(), nil
	}
	if strings.Contains(strings.ToLower(vars["version"]), "mariadb") {
		if id := strings.TrimSpace(vars["server_uid"]); id != "" {
			return "mariadb:" + id, nil
		}
		// Older MariaDB versions have no server_uid. The hostname, port and
		// configured replication server ID must remain stable and distinct.
		if vars["hostname"] != "" && vars["port"] != "" && vars["server_id"] != "" && vars["server_id"] != "0" {
			return "mariadb-legacy:" + vars["hostname"] + ":" + vars["port"] + "/" + vars["server_id"], nil
		}
	}
	return "", fmt.Errorf("database did not expose a usable binlog source identity")
}

func ReadMySQLBinlogSource(ctx context.Context, conn interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}) (string, error) {
	rows, err := conn.QueryContext(ctx, MySQLBinlogSourceVariables)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	vars := make(map[string]string, 6)
	for rows.Next() {
		var name, value string
		if err := rows.Scan(&name, &value); err != nil {
			return "", err
		}
		vars[strings.ToLower(name)] = value
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	actual, err := MySQLBinlogSourceIdentity(vars)
	if err != nil {
		return "", err
	}
	if expected := mysqlBinlogSource(ctx); expected != "" && expected != actual {
		return "", &BinlogSourceMismatch{Expected: expected, Actual: actual}
	}
	return actual, nil
}

type mysqlBinlogSourceKey struct{}

// WithMySQLBinlogSource binds capture writes and checkpoint I/O to the
// instance that produced the records, independently of the pool's DSN.
func WithMySQLBinlogSource(ctx context.Context, source string) context.Context {
	if source == "" || mysqlBinlogSource(ctx) != "" {
		return ctx
	}
	return context.WithValue(ctx, mysqlBinlogSourceKey{}, source)
}

func mysqlBinlogSource(ctx context.Context) string {
	source, _ := ctx.Value(mysqlBinlogSourceKey{}).(string)
	return source
}

func checkMySQLBinlogSource(ctx context.Context, conn interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}) error {
	expected := mysqlBinlogSource(ctx)
	if expected == "" {
		return nil
	}
	_, err := ReadMySQLBinlogSource(ctx, conn)
	if err != nil {
		return fmt.Errorf("verify MySQL capture write instance: %w", err)
	}
	return nil
}

func (a *MySQLAdapter) CheckBinlogSource(ctx context.Context, expected string) error {
	return checkMySQLBinlogSource(context.WithValue(ctx, mysqlBinlogSourceKey{}, expected), a.db)
}

// CompareAndSetConfig updates a checkpoint only from the durable version and
// bytes observed before the advance. The source check runs on the write connection.
func (a *MySQLAdapter) CompareAndSetConfig(ctx context.Context, key string, previousVersion int64, previousHash string, version int64, payload []byte) (bool, error) {
	table := a.sysTable("_sync_config_store")
	lease := a.sysTable("_sync_leader_lease")
	if previousVersion == 0 {
		_, err := execLeaderWrite(ctx, a.db, lease, "mysql", fmt.Sprintf(`INSERT INTO %s(config_key, version, payload_json) VALUES (?, ?, ?)`, table), key, version, string(payload))
		return err == nil, err
	}
	result, err := execLeaderWrite(ctx, a.db, lease, "mysql", fmt.Sprintf(`UPDATE %s SET version=?, payload_json=? WHERE config_key=? AND version=? AND SHA2(payload_json, 256)=?`, table),
		version, string(payload), key, previousVersion, previousHash)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n == 1, err
}

// InstallHandoffCheckpoint installs the local checkpoint and, when present,
// retires the copied lease and stages its replacement authority atomically.
func (a *MySQLAdapter) InstallHandoffCheckpoint(ctx context.Context, conn *sql.Conn, source string, previousVersion int64, previousHash string, version int64, payload []byte, ha *MySQLHATransfer) error {
	if source == "" || previousVersion <= 0 || version != previousVersion+1 {
		return fmt.Errorf("invalid replacement checkpoint write")
	}
	if ha != nil && (!ha.Valid() || ha.To != source || ha.CheckpointVersion != version || ha.CheckpointSHA256 != mysqlAuthorityHash(payload)) {
		return fmt.Errorf("HA transfer disagrees with the replacement checkpoint")
	}
	return a.withHandoffWrite(ctx, conn, source, func(tx *sql.Tx) error {
		schema := a.mysqlLeaseSchema()
		schemaCond := "TABLE_SCHEMA=?"
		args := []any{version, string(payload), previousVersion, previousHash}
		if schema != "" {
			args = append(args, schema)
		} else {
			schemaCond = "TABLE_SCHEMA=DATABASE()"
		}
		result, err := tx.ExecContext(ctx, fmt.Sprintf(`UPDATE %s SET version=?, payload_json=?
			WHERE config_key='binlog_checkpoint' AND version=? AND SHA2(payload_json, 256)=?
			  AND @@GLOBAL.read_only=1 AND @@GLOBAL.super_read_only=0 AND @@GLOBAL.innodb_flush_log_at_trx_commit=1
			  AND EXISTS (SELECT 1 FROM information_schema.TABLES
			              WHERE %s AND TABLE_NAME='_sync_config_store' AND ENGINE='InnoDB')`, a.sysTable("_sync_config_store"), schemaCond),
			args...)
		if err := requireOneHandoffRow(result, err, "replacement checkpoint, transactional storage or its write window changed"); err != nil {
			return fmt.Errorf("write replacement checkpoint: %w", err)
		}
		if ha != nil {
			return a.stageHandoffAuthority(ctx, tx, *ha)
		}
		return nil
	})
}

// Handoff metadata is local to the target and is outside the frozen GTID set.
// Discard its connection even when setting session logging fails.
func (a *MySQLAdapter) withHandoffWrite(ctx context.Context, conn *sql.Conn, source string, write func(*sql.Tx) error) error {
	if err := checkMySQLBinlogSource(WithMySQLBinlogSource(ctx, source), conn); err != nil {
		return err
	}
	defer conn.Raw(func(any) error { return driver.ErrBadConn })
	if _, err := conn.ExecContext(ctx, "SET SESSION sql_log_bin=OFF"); err != nil {
		return fmt.Errorf("open local checkpoint write session: %w", err)
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := write(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func requireOneHandoffRow(result sql.Result, err error, mismatch string) error {
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("%w: %s", ErrMySQLHASourceUnverified, mismatch)
	}
	return nil
}

type mysqlSourceReader interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func (a *MySQLAdapter) binlogSourceReader(ctx context.Context) (mysqlSourceReader, func(), error) {
	if mysqlBinlogSource(ctx) == "" {
		return a.db, func() {}, nil
	}
	conn, err := a.db.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	if err := checkMySQLBinlogSource(ctx, conn); err != nil {
		_ = conn.Close()
		return nil, nil, err
	}
	return conn, func() { _ = conn.Close() }, nil
}
