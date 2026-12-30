package storage

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
)

// RepairStatusAdapter reads the outcome written in the same transaction as the business mutation.
type RepairStatusAdapter interface {
	RepairEventStatuses(context.Context, string, []string) (map[string]string, error)
}

func (a *SQLiteAdapter) RepairEventStatuses(ctx context.Context, table string, ids []string) (map[string]string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return readRepairStatuses(ctx, a.db, "_sync_applied_events", table, ids, false)
}

func (a *MySQLAdapter) RepairEventStatuses(ctx context.Context, table string, ids []string) (map[string]string, error) {
	return readRepairStatuses(ctx, a.db, a.sysTable("_sync_applied_events"), table, ids, false)
}

func (a *PostgresAdapter) RepairEventStatuses(ctx context.Context, table string, ids []string) (map[string]string, error) {
	return readRepairStatuses(ctx, a.db, a.sysTable("_sync_applied_events"), table, ids, true)
}

func readRepairStatuses(ctx context.Context, db *sql.DB, ledger, table string, ids []string, postgres bool) (map[string]string, error) {
	result := make(map[string]string, len(ids))
	if len(ids) == 0 {
		return result, nil
	}
	predicate := "?"
	if postgres {
		predicate = "$1"
	}
	const chunkSize = 400
	for start := 0; start < len(ids); start += chunkSize {
		end := start + chunkSize
		if end > len(ids) {
			end = len(ids)
		}
		chunk := ids[start:end]
		args := make([]any, 1, len(chunk)+1)
		args[0] = table
		binds := make([]string, len(chunk))
		for i, id := range chunk {
			binds[i] = "?"
			if postgres {
				binds[i] = "$" + strconv.Itoa(i+2)
			}
			args = append(args, id)
		}
		query := fmt.Sprintf("SELECT event_id,status FROM %s WHERE table_name=%s AND event_id IN (%s)", ledger, predicate, strings.Join(binds, ","))
		rows, err := db.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id, status string
			if err := rows.Scan(&id, &status); err != nil {
				rows.Close()
				return nil, err
			}
			result[id] = status
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
	}
	return result, nil
}
