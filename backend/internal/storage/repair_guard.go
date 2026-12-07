package storage

import (
	"context"
	"database/sql"
)

func checkTargetInTx(ctx context.Context, tx *sql.Tx, item BatchApplyItem, query string, args []any) (bool, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	current, err := scanDynamicRows(rows)
	if err != nil {
		return false, err
	}
	if len(current) == 0 {
		return item.CheckTarget(nil), nil
	}
	return item.CheckTarget(current[0]), nil
}
