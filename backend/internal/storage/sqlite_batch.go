package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
)

var (
	_ BatchCapableAdapter   = (*SQLiteAdapter)(nil)
	_ BatchRowLookupAdapter = (*SQLiteAdapter)(nil)
)

func (a *SQLiteAdapter) BatchGetRowsByPK(ctx context.Context, tableName, pkCol string, pkVals []string) (map[string]map[string]any, error) {
	result := make(map[string]map[string]any, len(pkVals))
	if len(pkVals) == 0 {
		return result, nil
	}
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	pkCols, err := ParsePrimaryKeys(pkCol)
	if err != nil {
		return nil, err
	}
	if len(pkCols) != 1 {
		for _, pk := range pkVals {
			if _, seen := result[pk]; seen {
				continue
			}
			row, gErr := a.GetRowByPK(ctx, tableName, pkCol, pk)
			if gErr != nil {
				return nil, gErr
			}
			if row != nil {
				result[pk] = row
			}
		}
		return result, nil
	}
	a.mu.Lock()
	var colTypes map[string]LogicalType
	now := time.Now()
	if a.pkTypeCache != nil && a.pkTypeCacheAt != nil && now.Before(a.pkTypeCacheAt[tableName]) {
		colTypes = a.pkTypeCache[tableName]
	}
	a.mu.Unlock()
	if colTypes == nil {
		colTypes = resolvePKColumnTypes(ctx, a, tableName)
		if len(colTypes) > 0 {
			a.mu.Lock()
			if a.pkTypeCache == nil {
				a.pkTypeCache = make(map[string]map[string]LogicalType)
				a.pkTypeCacheAt = make(map[string]time.Time)
			}
			a.pkTypeCache[tableName] = colTypes
			a.pkTypeCacheAt[tableName] = now.Add(30 * time.Second)
			a.mu.Unlock()
		}
	}
	col := pkCols[0]

	var uncoerced []string
	a.mu.Lock()
	const chunkSize = 200
	for start := 0; start < len(pkVals); start += chunkSize {
		end := start + chunkSize
		if end > len(pkVals) {
			end = len(pkVals)
		}
		chunk := pkVals[start:end]
		ph := make([]string, 0, len(chunk))
		args := make([]any, 0, len(chunk))
		for _, pk := range chunk {
			coerced, ok := CoercePKValues(pkCols, []string{pk}, colTypes)
			if !ok {
				uncoerced = append(uncoerced, pk)
				continue
			}
			ph = append(ph, "?")
			args = append(args, coerced[0])
		}
		if len(args) == 0 {
			continue
		}
		rows, qErr := a.db.QueryContext(ctx,
			fmt.Sprintf(`SELECT * FROM "%s" WHERE "%s" IN (%s)`, tableName, col, strings.Join(ph, ",")),
			args...)
		if qErr != nil {
			a.mu.Unlock()
			return nil, qErr
		}
		list, sErr := scanDynamicRows(rows)
		rows.Close()
		if sErr != nil {
			a.mu.Unlock()
			return nil, sErr
		}
		mapBatchFetchedRows(chunk, col, list, result)
	}
	a.mu.Unlock()

	for _, pk := range uncoerced {
		row, gErr := a.GetRowByPK(ctx, tableName, pkCol, pk)
		if gErr != nil {
			return nil, gErr
		}
		if row != nil {
			result[pk] = row
		}
	}
	return result, nil
}

func (a *SQLiteAdapter) BatchCheckApplied(ctx context.Context, eventIDs []string) (map[string]bool, error) {
	result := make(map[string]bool, len(eventIDs))
	if len(eventIDs) == 0 {
		return result, nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	const chunkSize = 400
	for start := 0; start < len(eventIDs); start += chunkSize {
		end := start + chunkSize
		if end > len(eventIDs) {
			end = len(eventIDs)
		}
		chunk := eventIDs[start:end]
		ph := make([]string, len(chunk))
		args := make([]any, len(chunk))
		for i, id := range chunk {
			ph[i] = "?"
			args[i] = id
		}
		rows, err := a.db.QueryContext(ctx,
			fmt.Sprintf(`SELECT event_id FROM _sync_applied_events WHERE event_id IN (%s)`, strings.Join(ph, ",")),
			args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return nil, err
			}
			result[id] = true
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
	}
	return result, nil
}

func (a *SQLiteAdapter) BatchGetRowMeta(ctx context.Context, tableName string, pkVals []string) (map[string]*conflict.RowMeta, error) {
	result := make(map[string]*conflict.RowMeta, len(pkVals))
	if len(pkVals) == 0 {
		return result, nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	const chunkSize = 400
	for start := 0; start < len(pkVals); start += chunkSize {
		end := start + chunkSize
		if end > len(pkVals) {
			end = len(pkVals)
		}
		chunk := pkVals[start:end]
		ph := make([]string, len(chunk))
		args := make([]any, 0, len(chunk)+1)
		args = append(args, tableName)
		for i, pk := range chunk {
			ph[i] = "?"
			args = append(args, pk)
		}
		rows, err := a.db.QueryContext(ctx, fmt.Sprintf(`
			SELECT pk_value, last_hlc, last_origin_node, last_origin_level, COALESCE(last_origin_priority,0), last_event_id, COALESCE(owner_node_id,''), COALESCE(col_stamps_json,'{}')
			FROM _sync_row_meta WHERE table_name = ? AND pk_value IN (%s)`, strings.Join(ph, ",")), args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var pk, lastHLC, originNode, eventID, ownerNode, colJSON string
			var originLevel, originPriority int
			if err := rows.Scan(&pk, &lastHLC, &originNode, &originLevel, &originPriority, &eventID, &ownerNode, &colJSON); err != nil {
				rows.Close()
				return nil, err
			}
			ts, _ := hlc.Parse(lastHLC)
			stamps := map[string]conflict.ColStamp{}
			_ = json.Unmarshal([]byte(colJSON), &stamps)
			result[pk] = &conflict.RowMeta{
				TableName:          tableName,
				PKValue:            pk,
				LastHLC:            ts,
				LastOriginNode:     originNode,
				LastOriginLevel:    originLevel,
				LastOriginPriority: originPriority,
				LastEventID:        eventID,
				OwnerNodeID:        ownerNode,
				ColStamps:          stamps,
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
	}
	return result, nil
}

func (a *SQLiteAdapter) CommitLocalCaptureBatchTx(ctx context.Context, items []BatchCaptureItem, deleteRawUpTo int64) (int, error) {
	return a.commitLocalCaptureBatchInternal(ctx, items, deleteRawUpTo, nil)
}

func (a *SQLiteAdapter) CommitLocalCaptureBatchExactTx(ctx context.Context, items []BatchCaptureItem, deleteRawIDs []int64) (int, error) {
	return a.commitLocalCaptureBatchInternal(ctx, items, 0, deleteRawIDs)
}

func (a *SQLiteAdapter) commitLocalCaptureBatchInternal(ctx context.Context, items []BatchCaptureItem, deleteRawUpTo int64, deleteRawIDs []int64) (int, error) {
	if len(items) == 0 && deleteRawUpTo <= 0 && len(deleteRawIDs) == 0 {
		return 0, nil
	}
	var emitted int
	err := RetryTransient(ctx, 4, func() error {
		n, txErr := a.commitLocalCaptureBatchOnce(ctx, items, deleteRawUpTo, deleteRawIDs)
		if txErr != nil {
			return txErr
		}
		emitted = n
		return nil
	})
	return emitted, err
}

func (a *SQLiteAdapter) commitLocalCaptureBatchOnce(ctx context.Context, items []BatchCaptureItem, deleteRawUpTo int64, deleteRawIDs []int64) (int, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()

	emitted := 0
	var clockFloor hlc.Timestamp
	assignedSeqs := make(map[*model.SyncEvent]int64, len(items))
	for _, it := range items {
		clockFloor = rowMetaClock(clockFloor, it.RowMeta)
		if it.RowMeta != nil {
			isDel := 0
			if conflict.IsDeletedRowMeta(it.RowMeta) {
				isDel = 1
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO _sync_row_meta(table_name, pk_value, last_hlc, last_origin_node, last_origin_level, last_origin_priority, last_event_id, owner_node_id, col_stamps_json, is_deleted, updated_at)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
				ON CONFLICT(table_name, pk_value) DO UPDATE SET
					last_hlc = excluded.last_hlc,
					last_origin_node = excluded.last_origin_node,
					last_origin_level = excluded.last_origin_level,
					last_origin_priority = excluded.last_origin_priority,
					last_event_id = excluded.last_event_id,
					owner_node_id = CASE WHEN excluded.owner_node_id != '' THEN excluded.owner_node_id ELSE _sync_row_meta.owner_node_id END,
					col_stamps_json = excluded.col_stamps_json,
					is_deleted = excluded.is_deleted,
					updated_at = CURRENT_TIMESTAMP`,
				it.RowMeta.TableName, it.RowMeta.PKValue, it.RowMeta.LastHLC.String(),
				it.RowMeta.LastOriginNode, it.RowMeta.LastOriginLevel, it.RowMeta.LastOriginPriority, it.RowMeta.LastEventID,
				it.RowMeta.OwnerNodeID, marshalJSON(it.RowMeta.ColStamps), isDel); err != nil {
				return 0, err
			}
		}
		if it.Event != nil {
			evt := it.Event
			clockFloor = latestClock(clockFloor, evt.HLC)
			evt.SeqID = 0
			res, err := tx.ExecContext(ctx, `
				INSERT OR IGNORE INTO _sync_outbox(
					event_id, table_name, op, pk_column, pk_value, owner_node_id, old_owner_node_id,
					target_nodes_json, origin_node_id, origin_level, origin_priority, received_from, source_edge_id, hops_json,
					hlc_ts, hlc_logical, hlc_node, base_hlc, before_json, after_json, changed_cols_json, config_version
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
				evt.EventID, evt.TableName, evt.Op, evt.PKColumn, evt.PKValue,
				evt.OwnerNodeID, evt.OldOwnerNodeID, marshalJSON(evt.TargetNodes),
				evt.OriginNodeID, evt.OriginLevel, evt.OriginPriority, evt.ReceivedFrom, evt.SourceEdgeID, marshalJSON(evt.Hops),
				evt.HLC.PhysicalMS, evt.HLC.Logical, evt.HLC.NodeID, evt.BaseHLC.String(),
				marshalJSON(evt.BeforeData), marshalJSON(evt.AfterData), marshalJSON(evt.ChangedCols), evt.ConfigVersion)
			if err != nil {
				return 0, err
			}
			if ra, _ := res.RowsAffected(); ra > 0 {
				if id, idErr := res.LastInsertId(); idErr == nil && id > 0 {
					assignedSeqs[evt] = id
				}
			}
			emitted++
			if it.MarkOrigin {
				if _, err := tx.ExecContext(ctx, `
					INSERT OR IGNORE INTO _sync_applied_events(event_id, table_name, pk_value, origin_node_id, hlc, status)
					VALUES (?, ?, ?, ?, ?, 'ORIGIN')`,
					evt.EventID, evt.TableName, evt.PKValue, evt.OriginNodeID, evt.HLC.String()); err != nil {
					return 0, err
				}
			}
		}
	}

	if len(deleteRawIDs) > 0 {
		const chunkSize = 400
		for start := 0; start < len(deleteRawIDs); start += chunkSize {
			end := start + chunkSize
			if end > len(deleteRawIDs) {
				end = len(deleteRawIDs)
			}
			chunk := deleteRawIDs[start:end]
			ph := make([]string, len(chunk))
			args := make([]any, len(chunk))
			for i, id := range chunk {
				ph[i] = "?"
				args[i] = id
			}
			if _, err := tx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM _sync_raw_capture WHERE raw_id IN (%s)`, strings.Join(ph, ",")), args...); err != nil {
				return 0, err
			}
		}
	} else if deleteRawUpTo > 0 {
		if _, err := tx.ExecContext(ctx, `DELETE FROM _sync_raw_capture WHERE raw_id <= ?`, deleteRawUpTo); err != nil {
			return 0, err
		}
	}

	if err := persistClockFloor(ctx, tx, "_sync_config_store", "sqlite", clockFloor); err != nil {
		return 0, err
	}
	if err := commitLeaderWrite(ctx, tx, "_sync_leader_lease", "sqlite"); err != nil {
		return 0, err
	}
	tx = nil
	applyCommittedSeqIDs(assignedSeqs)
	return emitted, nil
}

func (a *SQLiteAdapter) ApplyRemoteBatchTx(ctx context.Context, items []BatchApplyItem) (BatchApplyResult, error) {
	if len(items) == 0 {
		return BatchApplyResult{}, nil
	}
	for _, it := range items {
		if err := ValidateIdentifier(it.Event.TableName); err != nil {
			return BatchApplyResult{}, err
		}
		if it.Event.Op != model.OpDDL {
			if _, err := ParsePrimaryKeys(it.Event.PKColumn); err != nil {
				return BatchApplyResult{}, err
			}
		}
	}

	var res BatchApplyResult
	err := RetryTransient(ctx, 4, func() error {
		r, txErr := a.applyRemoteBatchTxOnce(ctx, items)
		if txErr != nil {
			return txErr
		}
		res = r
		return nil
	})
	return res, err
}

func (a *SQLiteAdapter) applyRemoteBatchTxOnce(ctx context.Context, items []BatchApplyItem) (BatchApplyResult, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		return BatchApplyResult{}, err
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()

	// 1. Single in-tx idempotency check
	allIDs := make([]string, len(items))
	for i, it := range items {
		allIDs[i] = it.Event.EventID
	}
	appliedSet, err := a.sqliteTxCheckApplied(ctx, tx, allIDs)
	if err != nil {
		return BatchApplyResult{}, err
	}

	var res BatchApplyResult
	pending := make([]BatchApplyItem, 0, len(items))
	seen := make(map[string]bool, len(items))
	for _, it := range items {
		if appliedSet[it.Event.EventID] || seen[it.Event.EventID] {
			res.SkippedIdemp++
			continue
		}
		seen[it.Event.EventID] = true
		pending = append(pending, it)
	}
	if len(pending) == 0 {
		_ = tx.Rollback()
		tx = nil
		return res, nil
	}

	// 2. Activate session guard ONCE for the entire batch transaction
	if _, err := tx.ExecContext(ctx, `UPDATE _sync_session_guard SET applying = 1 WHERE id = 1`); err != nil {
		return BatchApplyResult{}, err
	}

	var clockFloor hlc.Timestamp
	assignedRelaySeqs := make(map[*model.SyncEvent]int64, len(pending))
	for _, it := range pending {
		if it.CheckTarget != nil {
			pkCols, _ := ParsePrimaryKeys(it.Event.PKColumn)
			colTypes := a.cachedSQLiteColTypesLocked(ctx, tx, it.Event.TableName)
			where, args, err := sqlitePKWhereWithTypes(pkCols, it.Event.PKValue, colTypes)
			if err != nil {
				return BatchApplyResult{}, err
			}
			matches, err := checkTargetInTx(ctx, tx, it, "SELECT * FROM "+fmt.Sprintf("%q", it.Event.TableName)+" WHERE "+where+"", args)
			if err != nil {
				return BatchApplyResult{}, err
			}
			if !matches {
				res.ConcurrentSkipped++
				continue
			}
		}
		if it.PendingConflict != nil {
			claimed, queued, err := queueManualConflictTx(ctx, tx, "sqlite", "_sync_applied_events", "_sync_conflicts", it)
			if err != nil {
				return BatchApplyResult{}, err
			}
			if !claimed {
				res.SkippedIdemp++
				continue
			}
			if queued {
				res.ConflictsQueued++
			}
		}
		clockFloor = rowMetaClock(latestClock(clockFloor, it.Event.HLC), it.NewMeta)
		if it.Action == string(conflict.ActionApplyRemote) || it.Action == string(conflict.ActionApplyMerged) {
			switch it.Event.Op {
			case model.OpDelete, model.OpRevokeDelete:
				pkCols, _ := ParsePrimaryKeys(it.Event.PKColumn)
				colTypes := a.cachedSQLiteColTypesLocked(ctx, tx, it.Event.TableName)
				where, args, wErr := sqlitePKWhereWithTypes(pkCols, it.Event.PKValue, colTypes)
				if wErr != nil {
					return BatchApplyResult{}, wErr
				}
				if _, err := tx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM "%s" WHERE %s`, it.Event.TableName, where), args...); err != nil {
					return BatchApplyResult{}, err
				}
			default:
				if len(it.FinalData) > 0 {
					if err := a.upsertRowExec(ctx, tx, it.Event.TableName, it.Event.PKColumn, it.FinalData); err != nil {
						return BatchApplyResult{}, err
					}
				}
			}
		}

		status := it.ApplyStatus
		if status == "" {
			status = it.Action
		}
		if it.PendingConflict == nil {
			if _, err := tx.ExecContext(ctx, `
				INSERT OR IGNORE INTO _sync_applied_events(event_id, table_name, pk_value, origin_node_id, hlc, status)
				VALUES (?, ?, ?, ?, ?, ?)`,
				it.Event.EventID, it.Event.TableName, it.Event.PKValue, it.Event.OriginNodeID, it.Event.HLC.String(), status); err != nil {
				return BatchApplyResult{}, err
			}
		}
		if it.ResolveConflictID != "" {
			if err := resolveManualConflictTx(ctx, tx, "sqlite", "_sync_conflicts", it); err != nil {
				return BatchApplyResult{}, err
			}
		}
		if it.Action == string(conflict.ActionApplyRemote) || it.Action == string(conflict.ActionApplyMerged) || it.Action == string(conflict.ActionKeepLocal) {
			res.Applied++
		}

		if it.NewMeta != nil {
			isDel := 0
			if conflict.IsDeletedRowMeta(it.NewMeta) {
				isDel = 1
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO _sync_row_meta(table_name, pk_value, last_hlc, last_origin_node, last_origin_level, last_origin_priority, last_event_id, owner_node_id, col_stamps_json, is_deleted, updated_at)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
				ON CONFLICT(table_name, pk_value) DO UPDATE SET
					last_hlc = excluded.last_hlc,
					last_origin_node = excluded.last_origin_node,
					last_origin_level = excluded.last_origin_level,
					last_origin_priority = excluded.last_origin_priority,
					last_event_id = excluded.last_event_id,
					owner_node_id = CASE WHEN excluded.owner_node_id != '' THEN excluded.owner_node_id ELSE _sync_row_meta.owner_node_id END,
					col_stamps_json = excluded.col_stamps_json,
					is_deleted = excluded.is_deleted,
					updated_at = CURRENT_TIMESTAMP`,
				it.NewMeta.TableName, it.NewMeta.PKValue, it.NewMeta.LastHLC.String(),
				it.NewMeta.LastOriginNode, it.NewMeta.LastOriginLevel, it.NewMeta.LastOriginPriority, it.NewMeta.LastEventID,
				it.NewMeta.OwnerNodeID, marshalJSON(it.NewMeta.ColStamps), isDel); err != nil {
				return BatchApplyResult{}, err
			}
		}

		if it.RelayEvent != nil {
			re := it.RelayEvent
			rRes, err := tx.ExecContext(ctx, `
				INSERT OR IGNORE INTO _sync_outbox(
					event_id, table_name, op, pk_column, pk_value, owner_node_id, old_owner_node_id,
					target_nodes_json, origin_node_id, origin_level, origin_priority, received_from, source_edge_id, hops_json,
					hlc_ts, hlc_logical, hlc_node, base_hlc, before_json, after_json, changed_cols_json, config_version
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
				re.EventID, re.TableName, re.Op, re.PKColumn, re.PKValue,
				re.OwnerNodeID, re.OldOwnerNodeID, marshalJSON(re.TargetNodes),
				re.OriginNodeID, re.OriginLevel, re.OriginPriority, re.ReceivedFrom, re.SourceEdgeID, marshalJSON(re.Hops),
				re.HLC.PhysicalMS, re.HLC.Logical, re.HLC.NodeID, re.BaseHLC.String(),
				marshalJSON(re.BeforeData), marshalJSON(re.AfterData), marshalJSON(re.ChangedCols), re.ConfigVersion)
			if err != nil {
				return BatchApplyResult{}, err
			}
			if ra, _ := rRes.RowsAffected(); ra > 0 {
				if id, idErr := rRes.LastInsertId(); idErr == nil && id > 0 {
					assignedRelaySeqs[re] = id
				}
			}
			res.Relayed++
		}
	}

	// 3. Deactivate session guard BEFORE commit
	if _, err := tx.ExecContext(ctx, `UPDATE _sync_session_guard SET applying = 0 WHERE id = 1`); err != nil {
		return BatchApplyResult{}, err
	}

	if err := persistClockFloor(ctx, tx, "_sync_config_store", "sqlite", clockFloor); err != nil {
		return BatchApplyResult{}, err
	}
	if err := commitLeaderWrite(ctx, tx, "_sync_leader_lease", "sqlite"); err != nil {
		return BatchApplyResult{}, err
	}
	tx = nil
	applyCommittedSeqIDs(assignedRelaySeqs)
	return res, nil
}

func (a *SQLiteAdapter) sqliteTxCheckApplied(ctx context.Context, tx *sql.Tx, eventIDs []string) (map[string]bool, error) {
	result := make(map[string]bool, len(eventIDs))
	const chunkSize = 400
	for start := 0; start < len(eventIDs); start += chunkSize {
		end := start + chunkSize
		if end > len(eventIDs) {
			end = len(eventIDs)
		}
		chunk := eventIDs[start:end]
		ph := make([]string, len(chunk))
		args := make([]any, len(chunk))
		for i, id := range chunk {
			ph[i] = "?"
			args[i] = id
		}
		rows, err := tx.QueryContext(ctx,
			fmt.Sprintf(`SELECT event_id FROM _sync_applied_events WHERE event_id IN (%s)`, strings.Join(ph, ",")),
			args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return nil, err
			}
			result[id] = true
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
	}
	return result, nil
}
