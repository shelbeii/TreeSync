package storage

import (
	"context"
	"database/sql"
)

// RowAbsent is the target condition for an insert-only snapshot or repair.
func RowAbsent(row map[string]any) bool { return row == nil }

func applyAbsentRow(ctx context.Context, db BatchCapableAdapter, item BatchApplyItem) (bool, error) {
	item.CheckTarget = RowAbsent
	res, err := db.ApplyRemoteBatchTx(ctx, []BatchApplyItem{item})
	return res.SkippedIdemp+res.ConcurrentSkipped > 0, err
}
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
