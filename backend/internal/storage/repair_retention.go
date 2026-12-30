package storage

import (
	"context"
	"database/sql"
	"errors"
	"strings"
)

func (s repairConfigDB) secondsNow() string {
	switch s.dialect {
	case "postgres":
		return "CAST(FLOOR(EXTRACT(EPOCH FROM clock_timestamp())) AS BIGINT)"
	case "mysql":
		return "(" + mysqlLeaseClockMillis + " DIV 1000)"
	default:
		return "unixepoch('now')"
	}
}

func escapeLikeBang(s string) string {
	s = strings.ReplaceAll(s, "!", "!!")
	s = strings.ReplaceAll(s, "%", "!%")
	s = strings.ReplaceAll(s, "_", "!_")
	return s
}

func (s repairConfigDB) bind() string {
	if s.dialect == "postgres" {
		return "$1"
	}
	return "?"
}

func repairExpiryKey(jobKey string) string {
	if strings.HasPrefix(jobKey, RepairJobKeyPrefix) {
		return repairExpiryPrefix + strings.TrimPrefix(jobKey, RepairJobKeyPrefix)
	}
	return repairExpiryPrefix + jobKey
}

// RetainRepairReceipt starts a database-clock retention window once. Retries
// sharing the same ID cannot extend it indefinitely.
func RetainRepairReceipt(ctx context.Context, adapter DBAdapter, jobKey string, keepSeconds int) error {
	store, unlock, err := repairConfigStore(adapter)
	if err != nil {
		return err
	}
	defer unlock()
	tx, err := beginFencedWrite(ctx, store.pool, store.dialect, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := store.lockBudget(ctx, tx); err != nil {
		return err
	}
	key := repairExpiryKey(jobKey)
	var exists int
	err = tx.QueryRowContext(ctx, "SELECT 1 FROM "+store.table+" WHERE config_key="+store.bind(), key).Scan(&exists)
	if err == nil {
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	var expires int64
	if err := tx.QueryRowContext(ctx, "SELECT "+store.secondsNow()).Scan(&expires); err != nil {
		return err
	}
	if err := store.save(ctx, tx, RepairConfigRecord{
		Key: key, Version: expires + int64(keepSeconds), Payload: []byte("{}"), InsertOnly: true,
	}); err != nil {
		return err
	}
	return commitLeaderWrite(ctx, tx, store.lease, store.dialect)
}

func ExpiredRepairReceipts(ctx context.Context, adapter DBAdapter) ([]string, error) {
	jobs, _, err := ExpiredRepairReceiptsAfter(ctx, adapter, "")
	return jobs, err
}

// ExpiredRepairReceiptsAfter returns up to 16 expired repair job keys with config_key > afterExpiryKey,
// together with the last raw expiry config_key seen so callers can paginate past locked/failing entries
// without head-of-line starvation.
func ExpiredRepairReceiptsAfter(ctx context.Context, adapter DBAdapter, afterExpiryKey string) ([]string, string, error) {
	store, unlock, err := repairConfigStore(adapter)
	if errors.Is(err, errRepairStoreUnsupported) {
		return nil, "", nil
	}
	if err != nil {
		return nil, "", err
	}
	defer unlock()
	var (
		rows *sql.Rows
	)
	if afterExpiryKey != "" {
		rows, err = store.pool.QueryContext(ctx, "SELECT config_key FROM "+store.table+
			" WHERE config_key LIKE 'repair!_expiry:%' ESCAPE '!' AND config_key > "+store.bind()+
			" AND version <= "+store.secondsNow()+" ORDER BY config_key LIMIT 16", afterExpiryKey)
	} else {
		rows, err = store.pool.QueryContext(ctx, "SELECT config_key FROM "+store.table+
			" WHERE config_key LIKE 'repair!_expiry:%' ESCAPE '!' AND version <= "+store.secondsNow()+" ORDER BY config_key LIMIT 16")
	}
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	var jobs []string
	var lastRawKey string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, "", err
		}
		lastRawKey = key
		suffix := strings.TrimPrefix(key, repairExpiryPrefix)
		if strings.HasPrefix(suffix, "repair_whole:") || strings.HasPrefix(suffix, "whole_db_noop:") {
			jobs = append(jobs, suffix)
		} else {
			jobs = append(jobs, RepairJobKeyPrefix+suffix)
		}
	}
	return jobs, lastRawKey, rows.Err()
}

// DeleteExpiredRepairMarker removes an orphaned or already-compacted repair_expiry:* marker and its charge row.
func DeleteExpiredRepairMarker(ctx context.Context, adapter DBAdapter, jobKey string) error {
	store, unlock, err := repairConfigStore(adapter)
	if err != nil {
		return err
	}
	defer unlock()
	tx, err := beginFencedWrite(ctx, store.pool, store.dialect, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := store.lockBudget(ctx, tx); err != nil {
		return err
	}
	expiryKey := repairExpiryKey(jobKey)
	chargeSuffix := strings.TrimPrefix(jobKey, RepairJobKeyPrefix)
	for _, delKey := range []string{expiryKey, repairChargePrefix + chargeSuffix} {
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+store.table+" WHERE config_key="+store.bind(), delKey); err != nil {
			return err
		}
	}
	return commitLeaderWrite(ctx, tx, store.lease, store.dialect)
}

// CompactWholeRepairReceipt releases the charge reservation and optional large NOOP report payload
// for an expired whole-DB repair record (`repair_whole:<hash>` or `whole_db_noop:repair_job:<hash>`).
func CompactWholeRepairReceipt(ctx context.Context, adapter DBAdapter, key string, terminal *RepairConfigRecord) error {
	store, unlock, err := repairConfigStore(adapter)
	if err != nil {
		return err
	}
	defer unlock()
	tx, err := beginFencedWrite(ctx, store.pool, store.dialect, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := store.lockBudget(ctx, tx); err != nil {
		return err
	}
	expiryKey := repairExpiryKey(key)
	var exists int
	err = tx.QueryRowContext(ctx, "SELECT 1 FROM "+store.table+" WHERE config_key="+store.bind()+
		" AND version <= "+store.secondsNow(), expiryKey).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if terminal != nil {
		if err := store.save(ctx, tx, *terminal); err != nil {
			return err
		}
	}
	for _, delKey := range []string{expiryKey, repairChargePrefix + key} {
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+store.table+" WHERE config_key="+store.bind(), delKey); err != nil {
			return err
		}
	}
	return commitLeaderWrite(ctx, tx, store.lease, store.dialect)
}

// CompactRepairReceipt removes details and frees the full-plan reservation.
// The terminal marker stays at the original key and is charged as fallback
// payload, so expiration cannot recreate an old repair ID or bypass the quota.
func CompactRepairReceipt(ctx context.Context, adapter DBAdapter, terminal RepairConfigRecord) error {
	store, unlock, err := repairConfigStore(adapter)
	if err != nil {
		return err
	}
	defer unlock()
	tx, err := beginFencedWrite(ctx, store.pool, store.dialect, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := store.lockBudget(ctx, tx); err != nil {
		return err
	}
	expiryKey := repairExpiryKey(terminal.Key)
	var exists int
	err = tx.QueryRowContext(ctx, "SELECT 1 FROM "+store.table+" WHERE config_key="+store.bind()+
		" AND version <= "+store.secondsNow(), expiryKey).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	pages := "repair!_job:" + escapeLikeBang(strings.TrimPrefix(terminal.Key, RepairJobKeyPrefix)) + ":%"
	if _, err := tx.ExecContext(ctx, "DELETE FROM "+store.table+" WHERE config_key LIKE "+store.bind()+" ESCAPE '!'", pages); err != nil {
		return err
	}
	if err := store.save(ctx, tx, terminal); err != nil {
		return err
	}
	for _, key := range []string{expiryKey, repairChargePrefix + strings.TrimPrefix(terminal.Key, RepairJobKeyPrefix)} {
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+store.table+" WHERE config_key="+store.bind(), key); err != nil {
			return err
		}
	}
	return commitLeaderWrite(ctx, tx, store.lease, store.dialect)
}
