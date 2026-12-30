package storage

import (
	"context"
	"fmt"
	"strings"

	"github.com/treesync/treesync/internal/model"
)

var (
	_ AuditQueryAdapter = (*SQLiteAdapter)(nil)
	_ AuditQueryAdapter = (*MySQLAdapter)(nil)
	_ AuditQueryAdapter = (*PostgresAdapter)(nil)
)

// ==================== SQLiteAdapter ====================

func (a *SQLiteAdapter) QueryConflictsPaged(ctx context.Context, q ConflictQuery) (*ConflictPage, error) {
	qCtx, cancel := withAuditSearchTimeout(ctx, q.Search)
	defer cancel()

	status := strings.ToUpper(strings.TrimSpace(q.Status))
	whereSQL, args, _ := buildAuditWhereClause("sqlite", "status", status, conflictSearchCols, q.Search)

	a.mu.Lock()
	defer a.mu.Unlock()

	var total, pending int64
	if err := a.db.QueryRowContext(qCtx, `SELECT COUNT(*) FROM _sync_conflicts`+whereSQL, args...).Scan(&total); err != nil {
		return nil, err
	}
	if status == "PENDING" && strings.TrimSpace(q.Search) == "" {
		pending = total
	} else if err := a.db.QueryRowContext(qCtx, `SELECT COUNT(*) FROM _sync_conflicts WHERE status = 'PENDING'`).Scan(&pending); err != nil {
		return nil, err
	}

	pageArgs := append(append([]any(nil), args...), q.Limit, q.Offset)
	rows, err := a.db.QueryContext(qCtx, `
		SELECT conflict_id, event_id, table_name, pk_column, pk_value, COALESCE(remote_op,''), owner_node_id, strategy, status,
		       COALESCE(local_json,''), COALESCE(remote_json,''), COALESCE(merged_json,''),
		       local_hlc, remote_hlc, local_node, remote_node, remote_level,
		       resolution, COALESCE(summary,''), created_at, resolved_at
		FROM _sync_conflicts`+whereSQL+` ORDER BY created_at DESC, conflict_id DESC LIMIT ? OFFSET ?`, pageArgs...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items, err := scanConflictRows(rows)
	if err != nil {
		return nil, err
	}
	if items == nil {
		items = []model.ConflictRecord{}
	}
	return &ConflictPage{
		Items:        items,
		Total:        total,
		PendingTotal: pending,
		HasMore:      int64(q.Offset+len(items)) < total,
	}, nil
}

func (a *SQLiteAdapter) QueryDLQPaged(ctx context.Context, q DLQQuery) (*DLQPage, error) {
	qCtx, cancel := withAuditSearchTimeout(ctx, q.Search)
	defer cancel()

	status := strings.ToUpper(strings.TrimSpace(q.Status))
	whereSQL, args, _ := buildAuditWhereClause("sqlite", "status", status, dlqSearchCols, q.Search)

	payloadExpr := "''"
	if q.IncludePayload {
		payloadExpr = "COALESCE(payload_json,'')"
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	var total, pending int64
	if err := a.db.QueryRowContext(qCtx, `SELECT COUNT(*) FROM _sync_dlq`+whereSQL, args...).Scan(&total); err != nil {
		return nil, err
	}
	if status == "PENDING" && strings.TrimSpace(q.Search) == "" {
		pending = total
	} else if err := a.db.QueryRowContext(qCtx, `SELECT COUNT(*) FROM _sync_dlq WHERE status = 'PENDING'`).Scan(&pending); err != nil {
		return nil, err
	}

	pageArgs := append(append([]any(nil), args...), q.Limit, q.Offset)
	rows, err := a.db.QueryContext(qCtx, fmt.Sprintf(`
		SELECT dlq_id, event_id, table_name, pk_value, %s, COALESCE(error_msg,''), retry_count, status, created_at
		FROM _sync_dlq%s ORDER BY created_at DESC, dlq_id DESC LIMIT ? OFFSET ?`, payloadExpr, whereSQL), pageArgs...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items, err := scanDLQRows(rows)
	if err != nil {
		return nil, err
	}
	if items == nil {
		items = []model.DLQRecord{}
	}
	return &DLQPage{
		Items:        items,
		Total:        total,
		PendingTotal: pending,
		HasMore:      int64(q.Offset+len(items)) < total,
	}, nil
}

func (a *SQLiteAdapter) QueryEventsPaged(ctx context.Context, q EventQuery) (*EventPage, error) {
	qCtx, cancel := withAuditSearchTimeout(ctx, q.Search)
	defer cancel()

	op := strings.ToUpper(strings.TrimSpace(q.Op))
	whereSQL, args, _ := buildAuditWhereClause("sqlite", "op", op, eventSearchCols, q.Search)

	beforeExpr, afterExpr := "''", "''"
	if q.IncludePayload {
		beforeExpr, afterExpr = "COALESCE(before_json,'')", "COALESCE(after_json,'')"
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	var total int64
	if err := a.db.QueryRowContext(qCtx, `SELECT COUNT(*) FROM _sync_outbox`+whereSQL, args...).Scan(&total); err != nil {
		return nil, err
	}

	pageArgs := append(append([]any(nil), args...), q.Limit, q.Offset)
	rows, err := a.db.QueryContext(qCtx, fmt.Sprintf(`
		SELECT seq_id, event_id, table_name, op, pk_column, pk_value,
		       owner_node_id, old_owner_node_id, COALESCE(target_nodes_json,''),
		       origin_node_id, origin_level, COALESCE(origin_priority,0), received_from, COALESCE(source_edge_id,''), COALESCE(hops_json,'[]'),
		       hlc_ts, hlc_logical, hlc_node, COALESCE(base_hlc,''),
		       %s, %s, COALESCE(changed_cols_json,'[]'), config_version, created_at
		FROM _sync_outbox%s ORDER BY seq_id DESC LIMIT ? OFFSET ?`, beforeExpr, afterExpr, whereSQL), pageArgs...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	evts, err := scanOutboxRows(rows)
	if err != nil {
		return nil, err
	}
	if evts == nil {
		evts = []model.SyncEvent{}
	}
	return &EventPage{
		Events:  evts,
		Total:   total,
		HasMore: int64(q.Offset+len(evts)) < total,
	}, nil
}

func (a *SQLiteAdapter) GetEventByID(ctx context.Context, eventID string) (*model.SyncEvent, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	rows, err := a.db.QueryContext(ctx, `
		SELECT seq_id, event_id, table_name, op, pk_column, pk_value,
		       owner_node_id, old_owner_node_id, COALESCE(target_nodes_json,''),
		       origin_node_id, origin_level, COALESCE(origin_priority,0), received_from, COALESCE(source_edge_id,''), COALESCE(hops_json,'[]'),
		       hlc_ts, hlc_logical, hlc_node, COALESCE(base_hlc,''),
		       COALESCE(before_json,''), COALESCE(after_json,''), COALESCE(changed_cols_json,'[]'), config_version, created_at
		FROM _sync_outbox WHERE event_id = ? LIMIT 1`, eventID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	list, err := scanOutboxRows(rows)
	if err != nil || len(list) == 0 {
		return nil, err
	}
	return &list[0], nil
}

// ==================== MySQLAdapter ====================

func (a *MySQLAdapter) QueryConflictsPaged(ctx context.Context, q ConflictQuery) (*ConflictPage, error) {
	qCtx, cancel := withAuditSearchTimeout(ctx, q.Search)
	defer cancel()

	tbl := a.sysTable("_sync_conflicts")
	status := strings.ToUpper(strings.TrimSpace(q.Status))
	whereSQL, args, _ := buildAuditWhereClause("mysql", "status", status, conflictSearchCols, q.Search)

	var total, pending int64
	if err := a.db.QueryRowContext(qCtx, fmt.Sprintf(`SELECT COUNT(*) FROM %s%s`, tbl, whereSQL), args...).Scan(&total); err != nil {
		return nil, err
	}
	if status == "PENDING" && strings.TrimSpace(q.Search) == "" {
		pending = total
	} else if err := a.db.QueryRowContext(qCtx, fmt.Sprintf(`SELECT COUNT(*) FROM %s WHERE status = 'PENDING'`, tbl)).Scan(&pending); err != nil {
		return nil, err
	}

	pageArgs := append(append([]any(nil), args...), q.Limit, q.Offset)
	rows, err := a.db.QueryContext(qCtx, fmt.Sprintf(`
		SELECT conflict_id, event_id, table_name, pk_column, pk_value, COALESCE(remote_op,''), owner_node_id, strategy, status,
		       COALESCE(local_json,''), COALESCE(remote_json,''), COALESCE(merged_json,''),
		       local_hlc, remote_hlc, local_node, remote_node, remote_level,
		       resolution, COALESCE(summary,''), created_at, resolved_at
		FROM %s%s ORDER BY created_at DESC, conflict_id DESC LIMIT ? OFFSET ?`, tbl, whereSQL), pageArgs...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items, err := scanConflictRows(rows)
	if err != nil {
		return nil, err
	}
	if items == nil {
		items = []model.ConflictRecord{}
	}
	return &ConflictPage{
		Items:        items,
		Total:        total,
		PendingTotal: pending,
		HasMore:      int64(q.Offset+len(items)) < total,
	}, nil
}

func (a *MySQLAdapter) QueryDLQPaged(ctx context.Context, q DLQQuery) (*DLQPage, error) {
	qCtx, cancel := withAuditSearchTimeout(ctx, q.Search)
	defer cancel()

	tbl := a.sysTable("_sync_dlq")
	status := strings.ToUpper(strings.TrimSpace(q.Status))
	whereSQL, args, _ := buildAuditWhereClause("mysql", "status", status, dlqSearchCols, q.Search)

	payloadExpr := "''"
	if q.IncludePayload {
		payloadExpr = "COALESCE(payload_json,'')"
	}

	var total, pending int64
	if err := a.db.QueryRowContext(qCtx, fmt.Sprintf(`SELECT COUNT(*) FROM %s%s`, tbl, whereSQL), args...).Scan(&total); err != nil {
		return nil, err
	}
	if status == "PENDING" && strings.TrimSpace(q.Search) == "" {
		pending = total
	} else if err := a.db.QueryRowContext(qCtx, fmt.Sprintf(`SELECT COUNT(*) FROM %s WHERE status = 'PENDING'`, tbl)).Scan(&pending); err != nil {
		return nil, err
	}

	pageArgs := append(append([]any(nil), args...), q.Limit, q.Offset)
	rows, err := a.db.QueryContext(qCtx, fmt.Sprintf(`
		SELECT dlq_id, event_id, table_name, pk_value, %s, COALESCE(error_msg,''), retry_count, status, created_at
		FROM %s%s ORDER BY created_at DESC, dlq_id DESC LIMIT ? OFFSET ?`, payloadExpr, tbl, whereSQL), pageArgs...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items, err := scanDLQRows(rows)
	if err != nil {
		return nil, err
	}
	if items == nil {
		items = []model.DLQRecord{}
	}
	return &DLQPage{
		Items:        items,
		Total:        total,
		PendingTotal: pending,
		HasMore:      int64(q.Offset+len(items)) < total,
	}, nil
}

func (a *MySQLAdapter) QueryEventsPaged(ctx context.Context, q EventQuery) (*EventPage, error) {
	qCtx, cancel := withAuditSearchTimeout(ctx, q.Search)
	defer cancel()

	tbl := a.sysTable("_sync_outbox")
	op := strings.ToUpper(strings.TrimSpace(q.Op))
	whereSQL, args, _ := buildAuditWhereClause("mysql", "op", op, eventSearchCols, q.Search)

	beforeExpr, afterExpr := "''", "''"
	if q.IncludePayload {
		beforeExpr, afterExpr = "COALESCE(before_json,'')", "COALESCE(after_json,'')"
	}

	var total int64
	if err := a.db.QueryRowContext(qCtx, fmt.Sprintf(`SELECT COUNT(*) FROM %s%s`, tbl, whereSQL), args...).Scan(&total); err != nil {
		return nil, err
	}

	pageArgs := append(append([]any(nil), args...), q.Limit, q.Offset)
	rows, err := a.db.QueryContext(qCtx, fmt.Sprintf(`
		SELECT seq_id, event_id, table_name, op, pk_column, pk_value,
		       owner_node_id, old_owner_node_id, COALESCE(target_nodes_json,''),
		       origin_node_id, origin_level, COALESCE(origin_priority,0), received_from, COALESCE(source_edge_id,''), COALESCE(hops_json,'[]'),
		       hlc_ts, hlc_logical, hlc_node, COALESCE(base_hlc,''),
		       %s, %s, COALESCE(changed_cols_json,'[]'), config_version, created_at
		FROM %s%s ORDER BY seq_id DESC LIMIT ? OFFSET ?`, beforeExpr, afterExpr, tbl, whereSQL), pageArgs...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	evts, err := scanOutboxRows(rows)
	if err != nil {
		return nil, err
	}
	if evts == nil {
		evts = []model.SyncEvent{}
	}
	return &EventPage{
		Events:  evts,
		Total:   total,
		HasMore: int64(q.Offset+len(evts)) < total,
	}, nil
}

func (a *MySQLAdapter) GetEventByID(ctx context.Context, eventID string) (*model.SyncEvent, error) {
	rows, err := a.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT seq_id, event_id, table_name, op, pk_column, pk_value,
		       owner_node_id, old_owner_node_id, COALESCE(target_nodes_json,''),
		       origin_node_id, origin_level, COALESCE(origin_priority,0), received_from, COALESCE(source_edge_id,''), COALESCE(hops_json,'[]'),
		       hlc_ts, hlc_logical, hlc_node, COALESCE(base_hlc,''),
		       COALESCE(before_json,''), COALESCE(after_json,''), COALESCE(changed_cols_json,'[]'), config_version, created_at
		FROM %s WHERE event_id = ? LIMIT 1`, a.sysTable("_sync_outbox")), eventID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	list, err := scanOutboxRows(rows)
	if err != nil || len(list) == 0 {
		return nil, err
	}
	return &list[0], nil
}

// ==================== PostgresAdapter ====================

func (a *PostgresAdapter) QueryConflictsPaged(ctx context.Context, q ConflictQuery) (*ConflictPage, error) {
	qCtx, cancel := withAuditSearchTimeout(ctx, q.Search)
	defer cancel()

	tbl := a.sysTable("_sync_conflicts")
	status := strings.ToUpper(strings.TrimSpace(q.Status))
	whereSQL, args, nextIdx := buildAuditWhereClause("postgres", "status", status, conflictSearchCols, q.Search)

	var total, pending int64
	if err := a.db.QueryRowContext(qCtx, fmt.Sprintf(`SELECT COUNT(*) FROM %s%s`, tbl, whereSQL), args...).Scan(&total); err != nil {
		return nil, err
	}
	if status == "PENDING" && strings.TrimSpace(q.Search) == "" {
		pending = total
	} else if err := a.db.QueryRowContext(qCtx, fmt.Sprintf(`SELECT COUNT(*) FROM %s WHERE status = 'PENDING'`, tbl)).Scan(&pending); err != nil {
		return nil, err
	}

	pageArgs := append(append([]any(nil), args...), q.Limit, q.Offset)
	rows, err := a.db.QueryContext(qCtx, fmt.Sprintf(`
		SELECT conflict_id, event_id, table_name, pk_column, pk_value, COALESCE(remote_op,''), owner_node_id, strategy, status,
		       COALESCE(local_json,''), COALESCE(remote_json,''), COALESCE(merged_json,''),
		       local_hlc, remote_hlc, local_node, remote_node, remote_level,
		       resolution, COALESCE(summary,''), created_at, resolved_at
		FROM %s%s ORDER BY created_at DESC, conflict_id DESC LIMIT $%d OFFSET $%d`, tbl, whereSQL, nextIdx, nextIdx+1), pageArgs...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items, err := scanConflictRows(rows)
	if err != nil {
		return nil, err
	}
	if items == nil {
		items = []model.ConflictRecord{}
	}
	return &ConflictPage{
		Items:        items,
		Total:        total,
		PendingTotal: pending,
		HasMore:      int64(q.Offset+len(items)) < total,
	}, nil
}

func (a *PostgresAdapter) QueryDLQPaged(ctx context.Context, q DLQQuery) (*DLQPage, error) {
	qCtx, cancel := withAuditSearchTimeout(ctx, q.Search)
	defer cancel()

	tbl := a.sysTable("_sync_dlq")
	status := strings.ToUpper(strings.TrimSpace(q.Status))
	whereSQL, args, nextIdx := buildAuditWhereClause("postgres", "status", status, dlqSearchCols, q.Search)

	payloadExpr := "''"
	if q.IncludePayload {
		payloadExpr = "COALESCE(payload_json,'')"
	}

	var total, pending int64
	if err := a.db.QueryRowContext(qCtx, fmt.Sprintf(`SELECT COUNT(*) FROM %s%s`, tbl, whereSQL), args...).Scan(&total); err != nil {
		return nil, err
	}
	if status == "PENDING" && strings.TrimSpace(q.Search) == "" {
		pending = total
	} else if err := a.db.QueryRowContext(qCtx, fmt.Sprintf(`SELECT COUNT(*) FROM %s WHERE status = 'PENDING'`, tbl)).Scan(&pending); err != nil {
		return nil, err
	}

	pageArgs := append(append([]any(nil), args...), q.Limit, q.Offset)
	rows, err := a.db.QueryContext(qCtx, fmt.Sprintf(`
		SELECT dlq_id, event_id, table_name, pk_value, %s, COALESCE(error_msg,''), retry_count, status, created_at
		FROM %s%s ORDER BY created_at DESC, dlq_id DESC LIMIT $%d OFFSET $%d`, payloadExpr, tbl, whereSQL, nextIdx, nextIdx+1), pageArgs...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items, err := scanDLQRows(rows)
	if err != nil {
		return nil, err
	}
	if items == nil {
		items = []model.DLQRecord{}
	}
	return &DLQPage{
		Items:        items,
		Total:        total,
		PendingTotal: pending,
		HasMore:      int64(q.Offset+len(items)) < total,
	}, nil
}

func (a *PostgresAdapter) QueryEventsPaged(ctx context.Context, q EventQuery) (*EventPage, error) {
	qCtx, cancel := withAuditSearchTimeout(ctx, q.Search)
	defer cancel()

	tbl := a.sysTable("_sync_outbox")
	op := strings.ToUpper(strings.TrimSpace(q.Op))
	whereSQL, args, nextIdx := buildAuditWhereClause("postgres", "op", op, eventSearchCols, q.Search)

	beforeExpr, afterExpr := "''", "''"
	if q.IncludePayload {
		beforeExpr, afterExpr = "COALESCE(before_json,'')", "COALESCE(after_json,'')"
	}

	var total int64
	if err := a.db.QueryRowContext(qCtx, fmt.Sprintf(`SELECT COUNT(*) FROM %s%s`, tbl, whereSQL), args...).Scan(&total); err != nil {
		return nil, err
	}

	pageArgs := append(append([]any(nil), args...), q.Limit, q.Offset)
	rows, err := a.db.QueryContext(qCtx, fmt.Sprintf(`
		SELECT seq_id, event_id, table_name, op, pk_column, pk_value,
		       owner_node_id, old_owner_node_id, COALESCE(target_nodes_json,''),
		       origin_node_id, origin_level, COALESCE(origin_priority,0), received_from, COALESCE(source_edge_id,''), COALESCE(hops_json,'[]'),
		       hlc_ts, hlc_logical, hlc_node, COALESCE(base_hlc,''),
		       %s, %s, COALESCE(changed_cols_json,'[]'), config_version, created_at
		FROM %s%s ORDER BY seq_id DESC LIMIT $%d OFFSET $%d`, beforeExpr, afterExpr, tbl, whereSQL, nextIdx, nextIdx+1), pageArgs...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	evts, err := scanOutboxRows(rows)
	if err != nil {
		return nil, err
	}
	if evts == nil {
		evts = []model.SyncEvent{}
	}
	return &EventPage{
		Events:  evts,
		Total:   total,
		HasMore: int64(q.Offset+len(evts)) < total,
	}, nil
}

func (a *PostgresAdapter) GetEventByID(ctx context.Context, eventID string) (*model.SyncEvent, error) {
	rows, err := a.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT seq_id, event_id, table_name, op, pk_column, pk_value,
		       owner_node_id, old_owner_node_id, COALESCE(target_nodes_json,''),
		       origin_node_id, origin_level, COALESCE(origin_priority,0), received_from, COALESCE(source_edge_id,''), COALESCE(hops_json,'[]'),
		       hlc_ts, hlc_logical, hlc_node, COALESCE(base_hlc,''),
		       COALESCE(before_json,''), COALESCE(after_json,''), COALESCE(changed_cols_json,'[]'), config_version, created_at
		FROM %s WHERE event_id = $1 LIMIT 1`, a.sysTable("_sync_outbox")), eventID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	list, err := scanOutboxRows(rows)
	if err != nil || len(list) == 0 {
		return nil, err
	}
	return &list[0], nil
}
