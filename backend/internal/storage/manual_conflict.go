package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/treesync/treesync/internal/model"
)

func insertConflictRowOnce(ctx context.Context, tx *sql.Tx, dialect, table, columns, key string, args ...any) (bool, error) {
	binds := make([]string, len(args))
	for i := range binds {
		binds[i] = "?"
		if dialect == "postgres" {
			binds[i] = fmt.Sprintf("$%d", i+1)
		}
	}
	query := "INSERT INTO " + table + " (" + columns + ") VALUES (" + strings.Join(binds, ", ") + ")"
	if dialect != "mysql" {
		query += " ON CONFLICT (" + key + ") DO NOTHING"
	}
	result, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		var duplicate *mysqldriver.MySQLError
		if errors.As(err, &duplicate) && duplicate.Number == 1062 {
			return false, nil
		}
		return false, err
	}
	n, err := result.RowsAffected()
	return n == 1, err
}

// queueManualConflictTx claims the event before recording the conflict. Both
// writes and any relay commit together in the caller's fenced transaction.
func queueManualConflictTx(ctx context.Context, tx *sql.Tx, dialect, appliedTable, conflictTable string, item BatchApplyItem) (claimed, queued bool, err error) {
	evt, rec := item.Event, item.PendingConflict
	claimed, err = insertConflictRowOnce(ctx, tx, dialect, appliedTable,
		"event_id, table_name, pk_value, origin_node_id, hlc, status", "event_id",
		evt.EventID, evt.TableName, evt.PKValue, evt.OriginNodeID, evt.HLC.String(), "CONFLICT_PENDING")
	if err != nil {
		return false, false, fmt.Errorf("%w: claim pending conflict event: %w", ErrSyncStateCommit, err)
	}
	if !claimed {
		return false, false, nil
	}
	var createdAt any = rec.CreatedAt
	if dialect == "sqlite" {
		createdAt = formatSQLiteUTC(rec.CreatedAt)
	}
	queued, err = insertConflictRowOnce(ctx, tx, dialect, conflictTable,
		"conflict_id, event_id, table_name, pk_column, pk_value, owner_node_id, strategy, status, "+
			"local_json, remote_json, local_hlc, remote_hlc, local_node, remote_node, remote_level, summary, created_at", "conflict_id",
		rec.ConflictID, rec.EventID, rec.TableName, rec.PKColumn, rec.PKValue, rec.OwnerNodeID, string(rec.Strategy), rec.Status,
		marshalJSON(rec.LocalData), marshalJSON(rec.RemoteData), rec.LocalHLC, rec.RemoteHLC, rec.LocalNode, rec.RemoteNode, rec.RemoteLevel, rec.Summary, createdAt)
	if err != nil {
		return true, false, fmt.Errorf("%w: write pending conflict: %w", ErrSyncStateCommit, err)
	}
	return true, queued, nil
}

func resolveManualConflictTx(ctx context.Context, tx *sql.Tx, dialect, table string, item BatchApplyItem) error {
	now := time.Now()
	var resolvedAt any = now
	args := []any{item.ResolutionChoice, marshalJSON(item.FinalData), resolvedAt,
		item.Event.TableName, item.Event.PKValue, item.ResolveConflictID, item.ResolveConflictEventID}
	query := "UPDATE " + table + " SET status = 'RESOLVED', resolution = ?, merged_json = ?, resolved_at = ?" +
		" WHERE status = 'PENDING' AND table_name = ? AND pk_value = ? AND (conflict_id = ? OR (event_id = ? AND event_id <> ''))"
	switch dialect {
	case "sqlite":
		args[2] = formatSQLiteUTC(now)
	case "postgres":
		query = "UPDATE " + table + " SET status = 'RESOLVED', resolution = $1, merged_json = $2, resolved_at = $3" +
			" WHERE status = 'PENDING' AND table_name = $4 AND pk_value = $5 AND (conflict_id = $6 OR (event_id = $7 AND event_id <> ''))"
	}
	res, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err == nil && n == 0 {
		return fmt.Errorf("conflict %q is no longer pending", item.ResolveConflictID)
	}
	return err
}

func queueManualConflict(ctx context.Context, a BatchCapableAdapter, evt model.SyncEvent, rec model.ConflictRecord) (bool, error) {
	result, err := a.ApplyRemoteBatchTx(ctx, []BatchApplyItem{{Event: evt, PendingConflict: &rec}})
	return result.ConflictsQueued != 0, err
}

func (a *MySQLAdapter) QueueManualConflict(ctx context.Context, evt model.SyncEvent, rec model.ConflictRecord) (bool, error) {
	return queueManualConflict(ctx, a, evt, rec)
}

func (a *PostgresAdapter) QueueManualConflict(ctx context.Context, evt model.SyncEvent, rec model.ConflictRecord) (bool, error) {
	return queueManualConflict(ctx, a, evt, rec)
}

func (a *SQLiteAdapter) QueueManualConflict(ctx context.Context, evt model.SyncEvent, rec model.ConflictRecord) (bool, error) {
	return queueManualConflict(ctx, a, evt, rec)
}
