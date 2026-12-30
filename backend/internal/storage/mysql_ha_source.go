package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	mysqldriver "github.com/go-sql-driver/mysql"
)

const mysqlHASourceConfig = "mysql_ha_source"

var ErrMySQLHASourceUnverified = errors.New("MySQL HA source could not be verified")

func (a *MySQLAdapter) mysqlLeaseSchema() string {
	if a.metaDB != "" {
		return a.metaDB
	}
	dsn, err := mysqldriver.ParseDSN(a.dsn)
	if err != nil {
		return ""
	}
	return dsn.DBName
}

// CheckHALeasePool verifies that both pools address the same lease namespace.
// The instance itself is checked on the connection that mutates the lease.
func (a *MySQLAdapter) CheckHALeasePool(pool DBAdapter) error {
	lease, ok := pool.(*MySQLAdapter)
	schema := a.mysqlLeaseSchema()
	if !ok || schema == "" || schema != lease.mysqlLeaseSchema() {
		return fmt.Errorf("%w: business and lease pools must use the same metadata schema", ErrMySQLHASourceUnverified)
	}
	return nil
}

// ResolveHASource resolves the expected instance on the business connection,
// using an existing authority marker or the checkpoint from earlier releases.
func (a *MySQLAdapter) ResolveHASource(ctx context.Context) (string, error) {
	conn, err := a.db.Conn(ctx)
	if err != nil {
		return "", err
	}
	defer conn.Close()
	actual, err := readMySQLHASource(ctx, conn)
	if err != nil {
		return "", err
	}
	_, raw, found, err := a.loadConfig(ctx, conn, mysqlHASourceConfig)
	if err != nil {
		var dbErr *mysqldriver.MySQLError
		if errors.As(err, &dbErr) && (dbErr.Number == 1146 || dbErr.Number == 1049) {
			// The schema has not been initialized on a new installation.
			return actual, nil
		}
		return "", fmt.Errorf("%w: read authority marker: %w", ErrMySQLHASourceUnverified, err)
	}
	if found {
		return actual, matchMySQLHABinding(raw, actual)
	}
	return actual, a.checkLegacyHASource(ctx, conn, actual)
}

func (a *MySQLAdapter) checkLegacyHASource(ctx context.Context, conn interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, actual string) error {
	_, payload, found, err := a.loadConfig(ctx, conn, "binlog_checkpoint")
	if err != nil {
		return fmt.Errorf("%w: read Binlog checkpoint: %w", ErrMySQLHASourceUnverified, err)
	}
	if found {
		var checkpoint struct {
			Source string `json:"source"`
		}
		if err := json.Unmarshal(payload, &checkpoint); err != nil {
			return fmt.Errorf("%w: decode Binlog checkpoint: %w", ErrMySQLHASourceUnverified, err)
		}
		if checkpoint.Source != "" && checkpoint.Source != actual {
			return &BinlogSourceMismatch{Expected: checkpoint.Source, Actual: actual}
		}
	}
	return nil
}

func readMySQLHASource(ctx context.Context, conn interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}) (string, error) {
	actual, err := ReadMySQLBinlogSource(ctx, conn)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrMySQLHASourceUnverified, err)
	}
	return actual, nil
}

func matchMySQLHABinding(raw []byte, actual string) error {
	var expected string
	if err := json.Unmarshal(raw, &expected); err != nil {
		var binding mysqlHATransferBinding
		if json.Unmarshal(raw, &binding) != nil || !binding.Transfer.Valid() {
			return fmt.Errorf("%w: invalid persistent authority marker", ErrMySQLHASourceUnverified)
		}
		if !binding.Active {
			return fmt.Errorf("%w: %w", ErrMySQLHASourceUnverified, ErrMySQLHATransferPending)
		}
		expected = binding.Transfer.To
	}
	if expected == "" {
		return fmt.Errorf("%w: empty persistent authority marker", ErrMySQLHASourceUnverified)
	}
	if expected != actual {
		return &BinlogSourceMismatch{Expected: expected, Actual: actual}
	}
	return nil
}

func (a *MySQLAdapter) loadConfigForShare(ctx context.Context, tx *sql.Tx, key string) (int64, []byte, bool, error) {
	var ver int64
	var payload string
	err := tx.QueryRowContext(ctx, fmt.Sprintf(`SELECT version, payload_json FROM %s WHERE config_key = ? LOCK IN SHARE MODE`, a.sysTable("_sync_config_store")), key).Scan(&ver, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil, false, nil
	}
	if err != nil {
		return 0, nil, false, err
	}
	return ver, []byte(payload), true, nil
}

// checkMySQLHAAuthority checks the physical instance and durable authority in
// the same transaction as acquire, renewal or release.
func (a *MySQLAdapter) checkMySQLHAAuthority(ctx context.Context, tx *sql.Tx, leaseKey string, initialize bool) (int64, error) {
	actual, err := readMySQLHASource(ctx, tx)
	if err != nil {
		return 0, err
	}
	version, raw, found, err := a.loadConfigForShare(ctx, tx, mysqlHASourceConfig)
	if err != nil {
		return 0, fmt.Errorf("%w: read authority marker: %w", ErrMySQLHASourceUnverified, err)
	}
	if found {
		if err := matchMySQLHABinding(raw, actual); err != nil {
			return 0, err
		}
		var binding mysqlHATransferBinding
		if json.Unmarshal(raw, &binding) == nil {
			if version != binding.Transfer.Previous.Version+2 || leaseKey != binding.Transfer.LeaseKey {
				return 0, fmt.Errorf("%w: lease does not match the published HA transfer", ErrMySQLHASourceUnverified)
			}
			return binding.Transfer.Previous.Term + 1, nil
		}
		return 0, nil
	}
	if !initialize {
		return 0, fmt.Errorf("%w: missing authority marker", ErrMySQLHASourceUnverified)
	}
	if err := a.checkLegacyHASource(ctx, tx, actual); err != nil {
		return 0, err
	}
	value, err := json.Marshal(actual)
	if err != nil {
		return 0, err
	}
	// On concurrent first acquisition, the locking read sees the marker
	// that won INSERT IGNORE even under MySQL REPEATABLE READ.
	config := a.sysTable("_sync_config_store")
	if _, err := tx.ExecContext(ctx, fmt.Sprintf(`INSERT IGNORE INTO %s (config_key, version, payload_json) VALUES (?,1,?)`, config),
		mysqlHASourceConfig, string(value)); err != nil {
		return 0, err
	}
	if err := tx.QueryRowContext(ctx, fmt.Sprintf(`SELECT payload_json FROM %s WHERE config_key=? LOCK IN SHARE MODE`, config),
		mysqlHASourceConfig).Scan(&raw); err != nil {
		return 0, fmt.Errorf("%w: confirm authority marker: %w", ErrMySQLHASourceUnverified, err)
	}
	if string(raw) != string(value) {
		return 0, fmt.Errorf("%w: authority changed during enrollment", ErrMySQLHASourceUnverified)
	}
	return 0, nil
}
