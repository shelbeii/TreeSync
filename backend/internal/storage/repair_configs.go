package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"iter"
	"strconv"
	"strings"
)

var ErrRepairQuota = errors.New("repair disk quota exceeded")
var errRepairStoreUnsupported = errors.New("adapter does not support atomic repair plans")

const (
	RepairJobKeyPrefix = "repair_job:"
	repairChargePrefix = "repair_charge:"
	repairExpiryPrefix = "repair_expiry:"
	repairBudgetLock   = "repair_budget_lock"
)

type RepairPlanBudget struct {
	Key            string
	Group          string
	ReservedBytes  int64
	JobLimitBytes  int64
	NodeLimitBytes int64
	Existing       bool
}

// RepairConfigRecord is one manifest, plan page, or compact receipt. The
// producer reads staged records from disk and does not query the sidecar pool.
type RepairConfigRecord struct {
	Key        string
	Version    int64
	Payload    []byte
	InsertOnly bool
}

type repairConfigDB struct {
	pool                                    *sql.DB
	table, lease, dialect, values, conflict string
}

func repairConfigStore(adapter DBAdapter) (store repairConfigDB, unlock func(), err error) {
	unlock = func() {}
	switch db := adapter.(type) {
	case *SQLiteAdapter:
		db.mu.Lock()
		unlock = db.mu.Unlock
		store.pool, store.table, store.lease, store.dialect = db.db, "_sync_config_store", "_sync_leader_lease", "sqlite"
		store.values = "VALUES (?, ?, ?, CURRENT_TIMESTAMP)"
		store.conflict = "ON CONFLICT (config_key) DO UPDATE SET version=excluded.version, payload_json=excluded.payload_json, updated_at=CURRENT_TIMESTAMP"
	case *PostgresAdapter:
		store.pool, store.table, store.lease, store.dialect = db.db, db.sysTable("_sync_config_store"), db.sysTable("_sync_leader_lease"), "postgres"
		store.values = "VALUES ($1, $2, $3, NOW())"
		store.conflict = "ON CONFLICT (config_key) DO UPDATE SET version=excluded.version, payload_json=excluded.payload_json, updated_at=NOW()"
	case *MySQLAdapter:
		store.pool, store.table, store.lease, store.dialect = db.db, db.sysTable("_sync_config_store"), db.sysTable("_sync_leader_lease"), "mysql"
		store.values = "VALUES (?, ?, ?, CURRENT_TIMESTAMP)"
		store.conflict = mysqlUpsertClause([]string{"version", "payload_json"}, db.serverInfo.SupportsUpsertRowAlias)
	default:
		return store, unlock, fmt.Errorf("%w: %s", errRepairStoreUnsupported, adapter.DriverName())
	}
	return store, unlock, nil
}

// SaveRepairConfigBatch publishes the plan or advances a receipt and its
// manifest together. It uses the same sidecar and lease fence as SaveConfig.
func SaveRepairConfigBatch(ctx context.Context, adapter DBAdapter, records iter.Seq2[RepairConfigRecord, error], budgets ...RepairPlanBudget) error {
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
	if len(budgets) > 0 {
		if err := store.reservePlan(ctx, tx, budgets[0]); err != nil {
			return err
		}
	}
	for record, err := range records {
		if err != nil {
			return err
		}
		if err := store.save(ctx, tx, record); err != nil {
			return err
		}
	}
	return commitLeaderWrite(ctx, tx, store.lease, store.dialect)
}

func (s repairConfigDB) save(ctx context.Context, tx *sql.Tx, record RepairConfigRecord) error {
	query := "INSERT INTO " + s.table + "(config_key, version, payload_json, updated_at) " + s.values
	if !record.InsertOnly {
		query += " " + s.conflict
	}
	_, err := tx.ExecContext(ctx, query, record.Key, record.Version, string(record.Payload))
	return err
}

// The shared row serializes admissions and compaction on the actual sidecar,
// including coordinators in separate processes. Publication owns its charge
// in the same fenced transaction as all plan pages.
func (s repairConfigDB) lockBudget(ctx context.Context, tx *sql.Tx) error {
	return s.save(ctx, tx, RepairConfigRecord{Key: repairBudgetLock, Payload: []byte("{}")})
}

func (s repairConfigDB) reservePlan(ctx context.Context, tx *sql.Tx, budget RepairPlanBudget) error {
	if !budget.Existing && budget.ReservedBytes > budget.JobLimitBytes {
		return fmt.Errorf("%w: job needs %d bytes, limit %d", ErrRepairQuota, budget.ReservedBytes, budget.JobLimitBytes)
	}
	if err := s.lockBudget(ctx, tx); err != nil {
		return err
	}
	chargePayload := "{}"
	if budget.Group != "" {
		chargePayload = strconv.Quote(budget.Group)
	}
	if !budget.Existing {
		if budget.Group != "" {
			var groupBytes int64
			query := "SELECT COALESCE(SUM(version), 0) FROM " + s.table +
				" WHERE config_key LIKE 'repair!_charge:%' ESCAPE '!' AND payload_json=" + s.bind()
			if err := tx.QueryRowContext(ctx, query, chargePayload).Scan(&groupBytes); err != nil {
				return err
			}
			if budget.ReservedBytes > budget.JobLimitBytes-groupBytes {
				return fmt.Errorf("%w: whole repair holds %d bytes, next plan needs %d bytes, job limit %d",
					ErrRepairQuota, groupBytes, budget.ReservedBytes, budget.JobLimitBytes)
			}
		}
		// Uncharged legacy plans and permanent terminal markers participate
		// in admission without requiring a rewrite on upgrade.
		// Exclude paged detail records (`repair_job:<id>:<page>`) whose parent `<id>` is already charged
		// under `repair_charge:<id>` so active paged plans are NEVER double-counted!
		suffix := "CASE WHEN r.config_key LIKE 'repair!_job:%' ESCAPE '!' THEN SUBSTR(r.config_key, 12, 64) ELSE r.config_key END"
		concat := "CONCAT('repair_charge:', " + suffix + ")"
		bytes := "OCTET_LENGTH(r.payload_json)"
		if s.dialect == "sqlite" {
			concat = "('repair_charge:' || " + suffix + ")"
			bytes = "LENGTH(CAST(r.payload_json AS BLOB))"
		}
		query := "SELECT COALESCE((SELECT SUM(version) FROM " + s.table +
			" WHERE config_key LIKE 'repair!_charge:%' ESCAPE '!'), 0) + " +
			"COALESCE((SELECT SUM(" + bytes + ") FROM " + s.table + " r WHERE (" +
			"(r.config_key LIKE 'repair!_job:%' ESCAPE '!' AND r.config_key NOT LIKE 'repair!_job:%:%' ESCAPE '!')" +
			" OR r.config_key LIKE 'whole!_db!_noop:%' ESCAPE '!')" +
			" AND NOT EXISTS (SELECT 1 FROM " + s.table +
			" c WHERE c.config_key=" + concat + ")), 0)"
		var used int64
		if err := tx.QueryRowContext(ctx, query).Scan(&used); err != nil {
			return err
		}
		if budget.ReservedBytes > budget.NodeLimitBytes-used {
			return fmt.Errorf("%w: node holds %d bytes, job needs %d bytes, limit %d",
				ErrRepairQuota, used, budget.ReservedBytes, budget.NodeLimitBytes)
		}
	}
	chargeKey := repairChargePrefix + strings.TrimPrefix(budget.Key, RepairJobKeyPrefix)
	return s.save(ctx, tx, RepairConfigRecord{Key: chargeKey, Version: budget.ReservedBytes, Payload: []byte(chargePayload), InsertOnly: true})
}
