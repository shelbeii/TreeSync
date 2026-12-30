package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
)

const (
	// Keep multi-row placeholder count comfortably below PostgreSQL's 65535 protocol limit.
	pgMaxMultiRowParams = 3000
	pgMaxMultiRowItems  = 128
)

var (
	_ BatchCapableAdapter   = (*PostgresAdapter)(nil)
	_ BatchRowLookupAdapter = (*PostgresAdapter)(nil)
	_ SnapshotBatchAdapter  = (*PostgresAdapter)(nil)
)

func (a *PostgresAdapter) BatchGetRowsByPK(ctx context.Context, tableName, pkCol string, pkVals []string) (map[string]map[string]any, error) {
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
	col := pkCols[0]
	pkTypes := a.cachedPKColTypes(ctx, tableName)
	tbl := a.bizTable(tableName)

	var uncoerced []string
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
			coerced, ok := CoercePKValues(pkCols, []string{pk}, pkTypes)
			if !ok {
				uncoerced = append(uncoerced, pk)
				continue
			}
			ph = append(ph, fmt.Sprintf("$%d", len(args)+1))
			args = append(args, coerced[0])
		}
		if len(args) == 0 {
			continue
		}
		rows, qErr := a.db.QueryContext(ctx,
			fmt.Sprintf(`SELECT * FROM %s WHERE "%s" IN (%s)`, tbl, col, strings.Join(ph, ",")),
			args...)
		if qErr != nil {
			return nil, qErr
		}
		list, sErr := scanDynamicRows(rows)
		rows.Close()
		if sErr != nil {
			return nil, sErr
		}
		mapBatchFetchedRows(chunk, col, list, result)
	}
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

func (a *PostgresAdapter) BatchCheckApplied(ctx context.Context, eventIDs []string) (map[string]bool, error) {
	result := make(map[string]bool, len(eventIDs))
	if len(eventIDs) == 0 {
		return result, nil
	}
	const chunkSize = 500
	for start := 0; start < len(eventIDs); start += chunkSize {
		end := start + chunkSize
		if end > len(eventIDs) {
			end = len(eventIDs)
		}
		chunk := eventIDs[start:end]
		ph := make([]string, len(chunk))
		args := make([]any, len(chunk))
		for i, id := range chunk {
			ph[i] = fmt.Sprintf("$%d", i+1)
			args[i] = id
		}
		q := fmt.Sprintf(`SELECT event_id FROM %s WHERE event_id IN (%s)`, a.sysTable("_sync_applied_events"), strings.Join(ph, ","))
		rows, err := a.db.QueryContext(ctx, q, args...)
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

func (a *PostgresAdapter) BatchGetRowMeta(ctx context.Context, tableName string, pkVals []string) (map[string]*conflict.RowMeta, error) {
	result := make(map[string]*conflict.RowMeta, len(pkVals))
	if len(pkVals) == 0 {
		return result, nil
	}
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
			ph[i] = fmt.Sprintf("$%d", i+2)
			args = append(args, pk)
		}
		q := fmt.Sprintf(`
			SELECT pk_value, last_hlc, last_origin_node, last_origin_level, COALESCE(last_origin_priority,0), last_event_id, COALESCE(owner_node_id,''), COALESCE(col_stamps_json,'{}')
			FROM %s WHERE table_name = $1 AND pk_value IN (%s)`, a.sysTable("_sync_row_meta"), strings.Join(ph, ","))
		rows, err := a.db.QueryContext(ctx, q, args...)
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

func (a *PostgresAdapter) CommitLocalCaptureBatchTx(ctx context.Context, items []BatchCaptureItem, deleteRawUpTo int64) (int, error) {
	return a.commitLocalCaptureBatchInternal(ctx, items, deleteRawUpTo, nil)
}

func (a *PostgresAdapter) CommitLocalCaptureBatchExactTx(ctx context.Context, items []BatchCaptureItem, deleteRawIDs []int64) (int, error) {
	return a.commitLocalCaptureBatchInternal(ctx, items, 0, deleteRawIDs)
}

func (a *PostgresAdapter) commitLocalCaptureBatchInternal(ctx context.Context, items []BatchCaptureItem, deleteRawUpTo int64, deleteRawIDs []int64) (int, error) {
	if len(items) == 0 && deleteRawUpTo <= 0 && len(deleteRawIDs) == 0 {
		return 0, nil
	}
	var emitted int
	err := RetryTransient(ctx, 4, func() error {
		var txErr error
		emitted, txErr = a.commitLocalCaptureBatchTxOnce(ctx, items, deleteRawUpTo, deleteRawIDs)
		return txErr
	})
	return emitted, err
}

func (a *PostgresAdapter) commitLocalCaptureBatchTxOnce(ctx context.Context, items []BatchCaptureItem, deleteRawUpTo int64, deleteRawIDs []int64) (int, error) {
	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()

	metas := make([]*conflict.RowMeta, 0, len(items))
	outboxEvts := make([]*model.SyncEvent, 0, len(items))
	originApplied := make([]model.SyncEvent, 0, len(items))
	var clockFloor hlc.Timestamp
	for _, it := range items {
		clockFloor = rowMetaClock(clockFloor, it.RowMeta)
		if it.RowMeta != nil {
			metas = append(metas, it.RowMeta)
		}
		if it.Event != nil {
			clockFloor = latestClock(clockFloor, it.Event.HLC)
			it.Event.SeqID = 0
			outboxEvts = append(outboxEvts, it.Event)
			if it.MarkOrigin {
				originApplied = append(originApplied, *it.Event)
			}
		}
	}

	// Standardized sidecar lock order matching ApplyRemoteBatchTx:
	// _sync_applied_events -> _sync_row_meta (sorted by PK) -> _sync_outbox.
	if err := a.pgExecBatchInsertApplied(ctx, tx, originApplied, nil, "ORIGIN"); err != nil {
		return 0, err
	}
	if err := a.pgExecBatchUpsertRowMeta(ctx, tx, metas); err != nil {
		return 0, err
	}
	assignedSeqs, err := a.pgExecBatchAppendOutbox(ctx, tx, outboxEvts)
	if err != nil {
		return 0, err
	}
	if len(deleteRawIDs) > 0 {
		const chunkSize = 500
		for start := 0; start < len(deleteRawIDs); start += chunkSize {
			end := start + chunkSize
			if end > len(deleteRawIDs) {
				end = len(deleteRawIDs)
			}
			chunk := deleteRawIDs[start:end]
			ph := make([]string, len(chunk))
			args := make([]any, len(chunk))
			for i, id := range chunk {
				ph[i] = fmt.Sprintf("$%d", i+1)
				args[i] = id
			}
			if _, err := tx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM %s WHERE raw_id IN (%s)`, a.sysTable("_sync_raw_capture"), strings.Join(ph, ",")), args...); err != nil {
				return 0, err
			}
		}
	} else if deleteRawUpTo > 0 {
		if _, err := tx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM %s WHERE raw_id <= $1`, a.sysTable("_sync_raw_capture")), deleteRawUpTo); err != nil {
			return 0, err
		}
	}
	if err := persistClockFloor(ctx, tx, a.sysTable("_sync_config_store"), "postgres", clockFloor); err != nil {
		return 0, err
	}
	if err := commitLeaderWrite(ctx, tx, a.sysTable("_sync_leader_lease"), "postgres"); err != nil {
		return 0, err
	}
	tx = nil
	applyCommittedSeqIDs(assignedSeqs)
	return len(outboxEvts), nil
}

func (a *PostgresAdapter) ApplyRemoteBatchTx(ctx context.Context, items []BatchApplyItem) (BatchApplyResult, error) {
	return a.applyRemoteBatchTx(ctx, items, pgSnapshotNone)
}

func (a *PostgresAdapter) ApplyInsertOnlySnapshotTx(ctx context.Context, items []BatchApplyItem) (BatchApplyResult, error) {
	for _, it := range items {
		if it.Event.TableName != items[0].Event.TableName || it.Event.PKColumn != items[0].Event.PKColumn ||
			it.Event.Op != model.OpRepairUpsert || !it.Event.ExpectedAbsent || it.Action != string(conflict.ActionApplyRemote) {
			return BatchApplyResult{}, fmt.Errorf("insert-only snapshot batch requires one table and one primary key definition")
		}
	}
	if len(items) != 0 && a.serverInfo.Major >= 12 {
		res, err := a.applyRemoteBatchTx(ctx, items, pgSnapshotPrimaryKey)
		if !pgSnapshotNeedsGuardedWrite(err) {
			return res, err
		}
	}
	return a.applyRemoteBatchTx(ctx, items, pgSnapshotGuarded)
}

func (a *PostgresAdapter) applyRemoteBatchTx(ctx context.Context, items []BatchApplyItem, mode pgSnapshotMode) (BatchApplyResult, error) {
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
		var txErr error
		res, txErr = a.applyRemoteBatchTxOnce(ctx, items, mode)
		return txErr
	})
	return res, err
}

func (a *PostgresAdapter) applyRemoteBatchTxOnce(ctx context.Context, items []BatchApplyItem, mode pgSnapshotMode) (BatchApplyResult, error) {
	snapshot := mode != pgSnapshotNone
	// Pre-fetch ALL column data types and PK types BEFORE BeginTx so open transactions NEVER request a 2nd pool connection
	// (eliminates 100% hard connection-pool self-deadlock when the 30s colTypeCache expires under saturation!).
	colSetByTable := make(map[string]map[string]struct{})
	pkTypesByTable := make(map[string]map[string]LogicalType)
	for _, it := range items {
		if it.Action != string(conflict.ActionApplyRemote) && it.Action != string(conflict.ActionApplyMerged) {
			continue
		}
		if snapshot || it.CheckTarget != nil {
			if _, ok := pkTypesByTable[it.Event.TableName]; !ok {
				pkTypesByTable[it.Event.TableName] = a.cachedPKColTypes(ctx, it.Event.TableName)
			}
		}
		switch it.Event.Op {
		case model.OpDelete, model.OpRevokeDelete:
			if _, ok := pkTypesByTable[it.Event.TableName]; !ok {
				pkTypesByTable[it.Event.TableName] = a.cachedPKColTypes(ctx, it.Event.TableName)
			}
		default:
			if len(it.FinalData) > 0 {
				cs, ok := colSetByTable[it.Event.TableName]
				if !ok {
					cs = make(map[string]struct{}, len(it.FinalData))
					colSetByTable[it.Event.TableName] = cs
				}
				for c := range it.FinalData {
					cs[c] = struct{}{}
				}
			}
		}
	}
	colTypesByTable := make(map[string]map[string]string, len(colSetByTable))
	for tbl, cs := range colSetByTable {
		cols := make([]string, 0, len(cs))
		for c := range cs {
			cols = append(cols, c)
		}
		colTypesByTable[tbl] = a.getColumnTypeMapCached(ctx, tbl, cols)
	}

	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		return BatchApplyResult{}, err
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()

	var primaryKey pgSnapshotKey
	if mode == pgSnapshotPrimaryKey {
		primaryKey, err = a.pgSnapshotInsertKey(ctx, tx, items[0].Event)
		if err != nil {
			return BatchApplyResult{}, err
		}
	} else {
		// PostgreSQL row locks do not cover a missing key. Guard the absence check and insert together.
		var absenceTables []string
		for _, it := range items {
			if snapshot || (it.CheckTarget != nil && it.Event.ExpectedAbsent) {
				absenceTables = append(absenceTables, a.bizTable(it.Event.TableName))
			}
		}
		sort.Strings(absenceTables)
		for i, table := range absenceTables {
			if i == 0 || table != absenceTables[i-1] {
				if _, err := tx.ExecContext(ctx, "LOCK TABLE "+table+" IN SHARE ROW EXCLUSIVE MODE"); err != nil {
					return BatchApplyResult{}, err
				}
			}
		}
	}
	// 1. Single in-transaction idempotency lookup for the entire batch
	allIDs := make([]string, len(items))
	for i, it := range items {
		allIDs[i] = it.Event.EventID
	}
	appliedSet, err := a.pgTxCheckApplied(ctx, tx, allIDs)
	if err != nil {
		return BatchApplyResult{}, err
	}
	var existingSnapshotRows map[string]bool
	if snapshot {
		event := items[0].Event
		pkCols, _ := ParsePrimaryKeys(event.PKColumn)
		existingSnapshotRows, err = a.pgTxCheckSnapshotRows(ctx, tx, items, appliedSet, pkCols, pkTypesByTable[event.TableName])
		if err != nil {
			return BatchApplyResult{}, err
		}
	}

	var res BatchApplyResult
	pending := make([]BatchApplyItem, 0, len(items))
	seenInBatch := make(map[string]bool, len(items))
	for _, it := range items {
		if appliedSet[it.Event.EventID] || seenInBatch[it.Event.EventID] {
			res.SkippedIdemp++
			continue
		}
		seenInBatch[it.Event.EventID] = true
		if snapshot {
			if existingSnapshotRows[it.Event.EventID] {
				res.ConcurrentSkipped++
				continue
			}
		} else if it.CheckTarget != nil {
			pkCols, _ := ParsePrimaryKeys(it.Event.PKColumn)
			where, args, err := pgPKWhereWithTypes(pkCols, it.Event.PKValue, pkTypesByTable[it.Event.TableName])
			if err != nil {
				return BatchApplyResult{}, err
			}
			// SELECT * changes its result type after live DDL. Describe the
			// current row without reusing a prepared result shape from an older schema.
			args = append([]any{pgx.QueryExecModeDescribeExec}, args...)
			matches, err := checkTargetInTx(ctx, tx, it, "SELECT * FROM "+a.bizTable(it.Event.TableName)+" WHERE "+where+" FOR UPDATE", args)
			if err != nil {
				return BatchApplyResult{}, err
			}
			if !matches {
				res.ConcurrentSkipped++
				continue
			}
		}
		if it.PendingConflict != nil {
			claimed, queued, err := queueManualConflictTx(ctx, tx, "postgres", a.sysTable("_sync_applied_events"), a.sysTable("_sync_conflicts"), it)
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
		pending = append(pending, it)
	}
	if len(pending) == 0 {
		_ = tx.Rollback()
		tx = nil
		return res, nil
	}

	// 2. Claim non-snapshot, non-PendingConflict event_ids in _sync_applied_events BEFORE business DML!
	// Taking the PK/speculative lock on _sync_applied_events first prevents concurrent duplicate delivery
	// across shards or HA handoffs from overwriting newer causal writes in business tables.
	preClaimed := make(map[string]bool, len(pending))
	if mode != pgSnapshotPrimaryKey {
		claimEvts := make([]model.SyncEvent, 0, len(pending))
		claimStatuses := make([]string, 0, len(pending))
		for _, it := range pending {
			if it.PendingConflict != nil {
				continue
			}
			st := it.ApplyStatus
			if st == "" {
				st = it.Action
			}
			claimEvts = append(claimEvts, it.Event)
			claimStatuses = append(claimStatuses, st)
		}
		if len(claimEvts) > 0 {
			claimed, err := a.pgExecBatchClaimApplied(ctx, tx, claimEvts, claimStatuses)
			if err != nil {
				return BatchApplyResult{}, err
			}
			filtered := make([]BatchApplyItem, 0, len(pending))
			for _, it := range pending {
				if it.PendingConflict != nil {
					filtered = append(filtered, it)
					continue
				}
				if !claimed[it.Event.EventID] {
					res.SkippedIdemp++
					continue
				}
				preClaimed[it.Event.EventID] = true
				filtered = append(filtered, it)
			}
			pending = filtered
			if len(pending) == 0 {
				_ = tx.Rollback()
				tx = nil
				return res, nil
			}
		}
	}

	// 3. Transaction-local GUC loop suppression (auto-clears on COMMIT/ROLLBACK; no _sync_tx_marker needed for PG triggers)
	if _, err := tx.ExecContext(ctx, `SELECT set_config('treesync.applying', '1', true)`); err != nil {
		return BatchApplyResult{}, err
	}

	// 4. Coalesced Multi-Row business DML (splitting chunks on duplicate PK to avoid PG SQLSTATE 21000!)
	if mode == pgSnapshotPrimaryKey {
		var inserted []BatchApplyItem
		inserted, err = a.pgInsertSnapshotRows(ctx, tx, pending, primaryKey, colTypesByTable[items[0].Event.TableName])
		if err != nil {
			return BatchApplyResult{}, err
		}
		res.ConcurrentSkipped += len(pending) - len(inserted)
		pending = inserted
	} else if err := a.pgExecCoalescedBusinessDML(ctx, tx, pending, colTypesByTable, pkTypesByTable); err != nil {
		return BatchApplyResult{}, err
	}

	// 5. Claim any remaining snapshot event_ids, then bulk upsert _sync_row_meta and relay _sync_outbox in the SAME atomic tx!
	appliedEvts := make([]model.SyncEvent, 0, len(pending))
	appliedStatuses := make([]string, 0, len(pending))
	metas := make([]*conflict.RowMeta, 0, len(pending))
	relayEvts := make([]*model.SyncEvent, 0, len(pending))

	var clockFloor hlc.Timestamp
	for _, it := range pending {
		if it.PendingConflict == nil && !preClaimed[it.Event.EventID] {
			st := it.ApplyStatus
			if st == "" {
				st = it.Action
			}
			appliedEvts = append(appliedEvts, it.Event)
			appliedStatuses = append(appliedStatuses, st)
		}
	}
	if len(appliedEvts) > 0 {
		claimed, err := a.pgExecBatchClaimApplied(ctx, tx, appliedEvts, appliedStatuses)
		if err != nil {
			return BatchApplyResult{}, err
		}
		if len(claimed) < len(appliedEvts) {
			// In pgSnapshotPrimaryKey mode, business rows were already inserted in Step 4 BEFORE
			// claiming _sync_applied_events! If a concurrent transaction raced and claimed an event_id,
			// we MUST roll back and retry via pgSnapshotGuarded so already-inserted business rows
			// cannot commit without _sync_row_meta or resurrect deleted rows!
			if mode == pgSnapshotPrimaryKey {
				return BatchApplyResult{}, errPgSnapshotGuardRequired
			}
			filtered := make([]BatchApplyItem, 0, len(pending))
			for _, it := range pending {
				if it.PendingConflict == nil && !preClaimed[it.Event.EventID] && !claimed[it.Event.EventID] {
					res.SkippedIdemp++
					continue
				}
				filtered = append(filtered, it)
			}
			pending = filtered
		}
	}

	for _, it := range pending {
		clockFloor = rowMetaClock(latestClock(clockFloor, it.Event.HLC), it.NewMeta)
		if it.ResolveConflictID != "" {
			if err := resolveManualConflictTx(ctx, tx, "postgres", a.sysTable("_sync_conflicts"), it); err != nil {
				return BatchApplyResult{}, err
			}
		}
		if it.NewMeta != nil {
			metas = append(metas, it.NewMeta)
		}
		if it.RelayEvent != nil {
			it.RelayEvent.SeqID = 0
			relayEvts = append(relayEvts, it.RelayEvent)
		}
		if it.Action == string(conflict.ActionApplyRemote) || it.Action == string(conflict.ActionApplyMerged) || it.Action == string(conflict.ActionKeepLocal) {
			res.Applied++
		}
	}

	if err := a.pgExecBatchUpsertRowMeta(ctx, tx, metas); err != nil {
		return BatchApplyResult{}, err
	}
	assignedSeqs, err := a.pgExecBatchAppendOutbox(ctx, tx, relayEvts)
	if err != nil {
		return BatchApplyResult{}, err
	}
	res.Relayed = len(relayEvts)

	if err := persistClockFloor(ctx, tx, a.sysTable("_sync_config_store"), "postgres", clockFloor); err != nil {
		return BatchApplyResult{}, err
	}
	if err := commitLeaderWrite(ctx, tx, a.sysTable("_sync_leader_lease"), "postgres"); err != nil {
		return BatchApplyResult{}, err
	}
	tx = nil
	applyCommittedSeqIDs(assignedSeqs)
	return res, nil
}

// pgTxCheckSnapshotRows skips rows visible before the insert under the current transaction.
// Each predicate uses the same native key coercion and SQL equality as a single-row check.
func (a *PostgresAdapter) pgTxCheckSnapshotRows(ctx context.Context, tx *sql.Tx, items []BatchApplyItem, applied map[string]bool, pkCols []string, pkTypes map[string]LogicalType) (map[string]bool, error) {
	existing := make(map[string]bool, len(items))
	var events []model.SyncEvent
	for _, item := range items {
		event := item.Event
		if _, seen := existing[event.EventID]; !seen && !applied[event.EventID] {
			existing[event.EventID] = false
			events = append(events, event)
		}
	}
	table := a.bizTable(items[0].Event.TableName)
	chunkSize := max(1, min(100, pgMaxMultiRowParams/len(pkCols)))
	for start := 0; start < len(events); start += chunkSize {
		chunk := events[start:min(start+chunkSize, len(events))]
		checks := make([]string, len(chunk))
		// Resolve parameter types again after DDL, as in the single-row condition check.
		args := make([]any, 1, 1+len(chunk)*len(pkCols))
		args[0] = pgx.QueryExecModeDescribeExec
		present := make([]bool, len(chunk))
		dest := make([]any, len(chunk))
		for i, event := range chunk {
			predicate, values, err := pgPKWhereWithTypesFrom(pkCols, event.PKValue, pkTypes, len(args))
			if err != nil {
				return nil, err
			}
			checks[i] = "EXISTS (SELECT 1 FROM " + table + " WHERE " + predicate + ")"
			args = append(args, values...)
			dest[i] = &present[i]
		}
		if err := tx.QueryRowContext(ctx, "SELECT "+strings.Join(checks, ", "), args...).Scan(dest...); err != nil {
			return nil, err
		}
		for i, event := range chunk {
			existing[event.EventID] = present[i]
		}
	}
	return existing, nil
}

func (a *PostgresAdapter) pgTxCheckApplied(ctx context.Context, tx *sql.Tx, eventIDs []string) (map[string]bool, error) {
	result := make(map[string]bool, len(eventIDs))
	const chunkSize = 500
	for start := 0; start < len(eventIDs); start += chunkSize {
		end := start + chunkSize
		if end > len(eventIDs) {
			end = len(eventIDs)
		}
		chunk := eventIDs[start:end]
		ph := make([]string, len(chunk))
		args := make([]any, len(chunk))
		for i, id := range chunk {
			ph[i] = fmt.Sprintf("$%d", i+1)
			args[i] = id
		}
		rows, err := tx.QueryContext(ctx,
			fmt.Sprintf(`SELECT event_id FROM %s WHERE event_id IN (%s)`, a.sysTable("_sync_applied_events"), strings.Join(ph, ",")),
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

func (a *PostgresAdapter) pgExecCoalescedBusinessDML(ctx context.Context, tx *sql.Tx, items []BatchApplyItem, colTypesByTable map[string]map[string]string, pkTypesByTable map[string]map[string]LogicalType) error {
	var (
		groupTable  string
		groupPK     string
		groupCols   []string
		groupKey    string
		groupRows   []map[string]any
		groupBytes  int
		groupSeenPK = map[string]bool{}

		delTable string
		delPKCol string
		delPKs   []string
	)

	flushGroup := func() error {
		if len(groupRows) == 0 {
			return nil
		}
		err := a.pgExecMultiRowUpsert(ctx, tx, groupTable, groupPK, groupCols, groupRows, colTypesByTable[groupTable])
		groupRows = groupRows[:0]
		groupTable = ""
		groupKey = ""
		groupBytes = 0
		groupSeenPK = map[string]bool{}
		return err
	}

	flushDeletes := func() error {
		if len(delPKs) == 0 {
			return nil
		}
		tbl, col := delTable, delPKCol
		pks := delPKs
		delPKs = nil
		delTable = ""
		delPKCol = ""
		return a.pgExecBatchDeleteSinglePK(ctx, tx, tbl, col, pks, pkTypesByTable[tbl])
	}

	for _, it := range items {
		if it.Action != string(conflict.ActionApplyRemote) && it.Action != string(conflict.ActionApplyMerged) {
			continue
		}
		switch it.Event.Op {
		case model.OpDelete, model.OpRevokeDelete:
			if err := flushGroup(); err != nil {
				return err
			}
			pkCols, err := ParsePrimaryKeys(it.Event.PKColumn)
			if err != nil {
				return err
			}
			if len(pkCols) == 1 && !it.PreserveOrder {
				if len(delPKs) > 0 && (delTable != it.Event.TableName || delPKCol != pkCols[0] || len(delPKs) >= 200) {
					if err := flushDeletes(); err != nil {
						return err
					}
				}
				delTable = it.Event.TableName
				delPKCol = pkCols[0]
				delPKs = append(delPKs, it.Event.PKValue)
				continue
			}
			if err := flushDeletes(); err != nil {
				return err
			}
			where, args, err := pgPKWhereWithTypes(pkCols, it.Event.PKValue, pkTypesByTable[it.Event.TableName])
			if err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM %s WHERE %s`, a.bizTable(it.Event.TableName), where), args...); err != nil {
				return err
			}
		default:
			if err := flushDeletes(); err != nil {
				return err
			}
			if len(it.FinalData) == 0 {
				continue
			}
			cols := make([]string, 0, len(it.FinalData))
			for c := range it.FinalData {
				if err := ValidateIdentifier(c); err != nil {
					return err
				}
				cols = append(cols, c)
			}
			sort.Strings(cols)
			if it.PreserveOrder {
				if err := flushGroup(); err != nil {
					return err
				}
				if err := a.pgExecMultiRowUpsert(ctx, tx, it.Event.TableName, it.Event.PKColumn, cols, []map[string]any{it.FinalData}, colTypesByTable[it.Event.TableName]); err != nil {
					return err
				}
				continue
			}
			sig := it.Event.TableName + "|" + it.Event.PKColumn + "|" + strings.Join(cols, ",")
			maxPerChunk := pgMaxMultiRowItems
			if len(cols) > 0 && pgMaxMultiRowParams/len(cols) < maxPerChunk {
				maxPerChunk = pgMaxMultiRowParams / len(cols)
				if maxPerChunk < 1 {
					maxPerChunk = 1
				}
			}
			rowBytes := approxRowBytes(it.FinalData)
			normPK := normalizeBatchPKLookupKey(it.Event.PKValue)
			// CRITICAL PG GUARD: PostgreSQL rejects modifying the same conflict key twice in one
			// INSERT ... ON CONFLICT DO UPDATE statement (SQLSTATE 21000), including non-canonical equivalent
			// UUID/NUMERIC spellings (e.g. upper vs lower UUID or "1.0" vs "1.00"). Flush chunk on duplicate PK!
			if len(groupRows) > 0 && (sig != groupKey || len(groupRows) >= maxPerChunk || groupSeenPK[normPK] || groupBytes+rowBytes > maxBatchSQLBytes) {
				if err := flushGroup(); err != nil {
					return err
				}
			}
			if len(groupRows) == 0 {
				groupTable = it.Event.TableName
				groupPK = it.Event.PKColumn
				groupCols = cols
				groupKey = sig
			}
			groupSeenPK[normPK] = true
			groupRows = append(groupRows, it.FinalData)
			groupBytes += rowBytes
		}
	}
	if err := flushDeletes(); err != nil {
		return err
	}
	return flushGroup()
}

func (a *PostgresAdapter) pgExecBatchDeleteSinglePK(ctx context.Context, tx *sql.Tx, tableName, pkCol string, pkVals []string, pkTypes map[string]LogicalType) error {
	if len(pkVals) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(pkVals))
	uniq := make([]string, 0, len(pkVals))
	for _, pk := range pkVals {
		if _, dup := seen[pk]; !dup {
			seen[pk] = struct{}{}
			uniq = append(uniq, pk)
		}
	}
	sort.Slice(uniq, func(i, j int) bool { return comparePKAny(uniq[i], uniq[j]) < 0 })

	pkCols := []string{pkCol}
	tbl := a.bizTable(tableName)
	ph := make([]string, 0, len(uniq))
	args := make([]any, 0, len(uniq))
	var fallback []string
	for _, pk := range uniq {
		if coerced, ok := CoercePKValues(pkCols, []string{pk}, pkTypes); ok {
			ph = append(ph, fmt.Sprintf("$%d", len(args)+1))
			args = append(args, coerced[0])
		} else {
			fallback = append(fallback, pk)
		}
	}
	if len(args) > 0 {
		if _, err := tx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM %s WHERE "%s" IN (%s)`, tbl, pkCol, strings.Join(ph, ",")), args...); err != nil {
			return err
		}
	}
	for _, pk := range fallback {
		where, wArgs, wErr := pgPKWhereWithTypes(pkCols, pk, pkTypes)
		if wErr != nil {
			return wErr
		}
		if _, err := tx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM %s WHERE %s`, tbl, where), wArgs...); err != nil {
			return err
		}
	}
	return nil
}

func (a *PostgresAdapter) pgExecMultiRowUpsert(ctx context.Context, exec sqlExecer, tableName, pkCol string, cols []string, rows []map[string]any, typeMap map[string]string) error {
	if len(rows) == 0 {
		return nil
	}
	pkCols, err := ParsePrimaryKeys(pkCol)
	if err != nil {
		return err
	}
	// Sort chunk rows in ascending PK order to eliminate PostgreSQL concurrent multi-row ON CONFLICT lock-order deadlocks.
	rows = sortRowsByPK(rows, pkCols)
	pkSet := make(map[string]bool, len(pkCols))
	quotedPKs := make([]string, len(pkCols))
	for i, p := range pkCols {
		pkSet[p] = true
		quotedPKs[i] = fmt.Sprintf(`"%s"`, p)
	}
	conflictTarget := strings.Join(quotedPKs, ", ")

	updates := make([]string, 0, len(cols))
	for _, c := range cols {
		if !pkSet[c] {
			updates = append(updates, fmt.Sprintf(`"%s" = EXCLUDED."%s"`, c, c))
		}
	}

	prefix, args := pgBuildMultiRowInsert(a.bizTable(tableName), cols, rows, typeMap)
	if len(updates) > 0 {
		prefix += " ON CONFLICT (" + conflictTarget + ") DO UPDATE SET " + strings.Join(updates, ", ")
	} else {
		prefix += " ON CONFLICT (" + conflictTarget + ") DO NOTHING"
	}
	_, err = exec.ExecContext(ctx, prefix, args...)
	return err
}

func pgBuildMultiRowInsert(table string, cols []string, rows []map[string]any, typeMap map[string]string) (string, []any) {
	quotedCols := make([]string, len(cols))
	for i, col := range cols {
		quotedCols[i] = `"` + col + `"`
	}
	tuples := make([]string, len(rows))
	args := make([]any, 0, len(rows)*len(cols))
	paramIdx := 1
	for i, row := range rows {
		ph := make([]string, len(cols))
		for j, c := range cols {
			ph[j] = fmt.Sprintf("$%d", paramIdx)
			paramIdx++
			args = append(args, coercePGValue(row[c], typeMap[c]))
		}
		tuples[i] = "(" + strings.Join(ph, ", ") + ")"
	}

	overrideClause := ""
	if pgNeedsOverridingSystemValue(cols, typeMap) {
		overrideClause = " OVERRIDING SYSTEM VALUE"
	}
	return fmt.Sprintf(`INSERT INTO %s (%s)%s VALUES %s`, table, strings.Join(quotedCols, ", "), overrideClause, strings.Join(tuples, ", ")), args
}

func (a *PostgresAdapter) pgExecBatchClaimApplied(ctx context.Context, tx *sql.Tx, evts []model.SyncEvent, statuses []string) (map[string]bool, error) {
	claimed := make(map[string]bool, len(evts))
	if len(evts) == 0 {
		return claimed, nil
	}
	// Sort by event_id so concurrent batches claiming overlapping event sets acquire PK locks in identical order.
	type claimRow struct {
		evt    model.SyncEvent
		status string
	}
	ordered := make([]claimRow, len(evts))
	for i, evt := range evts {
		st := ""
		if len(statuses) > i {
			st = statuses[i]
		}
		ordered[i] = claimRow{evt: evt, status: st}
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].evt.EventID < ordered[j].evt.EventID })

	const chunkSize = 200
	for start := 0; start < len(ordered); start += chunkSize {
		end := start + chunkSize
		if end > len(ordered) {
			end = len(ordered)
		}
		chunk := ordered[start:end]
		tuples := make([]string, len(chunk))
		args := make([]any, 0, len(chunk)*6)
		p := 1
		for i, row := range chunk {
			tuples[i] = fmt.Sprintf("($%d, $%d, $%d, $%d, $%d, $%d)", p, p+1, p+2, p+3, p+4, p+5)
			p += 6
			args = append(args, row.evt.EventID, row.evt.TableName, row.evt.PKValue, row.evt.OriginNodeID, row.evt.HLC.String(), row.status)
		}
		q := fmt.Sprintf(`INSERT INTO %s(event_id, table_name, pk_value, origin_node_id, hlc, status) VALUES %s ON CONFLICT (event_id) DO NOTHING RETURNING event_id`,
			a.sysTable("_sync_applied_events"), strings.Join(tuples, ", "))
		rows, err := tx.QueryContext(ctx, q, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return nil, err
			}
			claimed[id] = true
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
	}
	return claimed, nil
}

func (a *PostgresAdapter) pgExecBatchInsertApplied(ctx context.Context, tx *sql.Tx, evts []model.SyncEvent, statuses []string, fixedStatus string) error {
	if len(evts) == 0 {
		return nil
	}
	const chunkSize = 200
	for start := 0; start < len(evts); start += chunkSize {
		end := start + chunkSize
		if end > len(evts) {
			end = len(evts)
		}
		chunk := evts[start:end]
		tuples := make([]string, len(chunk))
		args := make([]any, 0, len(chunk)*6)
		p := 1
		for i, evt := range chunk {
			tuples[i] = fmt.Sprintf("($%d, $%d, $%d, $%d, $%d, $%d)", p, p+1, p+2, p+3, p+4, p+5)
			p += 6
			st := fixedStatus
			if len(statuses) > start+i {
				st = statuses[start+i]
			}
			args = append(args, evt.EventID, evt.TableName, evt.PKValue, evt.OriginNodeID, evt.HLC.String(), st)
		}
		q := fmt.Sprintf(`INSERT INTO %s(event_id, table_name, pk_value, origin_node_id, hlc, status) VALUES %s ON CONFLICT (event_id) DO NOTHING`,
			a.sysTable("_sync_applied_events"), strings.Join(tuples, ", "))
		if _, err := tx.ExecContext(ctx, q, args...); err != nil {
			return err
		}
	}
	return nil
}

func (a *PostgresAdapter) pgExecBatchUpsertRowMeta(ctx context.Context, tx *sql.Tx, metas []*conflict.RowMeta) error {
	if len(metas) == 0 {
		return nil
	}
	// Deduplicate by (table, pk) keeping latest -> also strictly prevents PG SQLSTATE 21000!
	order := make([]string, 0, len(metas))
	latest := make(map[string]*conflict.RowMeta, len(metas))
	for _, m := range metas {
		if m == nil {
			continue
		}
		k := m.TableName + "\x00" + m.PKValue
		if _, exists := latest[k]; !exists {
			order = append(order, k)
		}
		latest[k] = m
	}
	// Sort (table, pk) keys strictly ascending so concurrent batch upserts acquire PG row locks in identical order.
	sort.Strings(order)
	dedup := make([]*conflict.RowMeta, 0, len(order))
	for _, k := range order {
		dedup = append(dedup, latest[k])
	}

	tbl := a.sysTable("_sync_row_meta")
	const chunkSize = 150
	for start := 0; start < len(dedup); start += chunkSize {
		end := start + chunkSize
		if end > len(dedup) {
			end = len(dedup)
		}
		chunk := dedup[start:end]
		tuples := make([]string, len(chunk))
		args := make([]any, 0, len(chunk)*10)
		p := 1
		for i, m := range chunk {
			isDel := 0
			if conflict.IsDeletedRowMeta(m) {
				isDel = 1
			}
			tuples[i] = fmt.Sprintf("($%d, $%d, $%d, $%d, $%d, $%d, $%d, $%d, $%d, $%d, NOW())", p, p+1, p+2, p+3, p+4, p+5, p+6, p+7, p+8, p+9)
			p += 10
			args = append(args, m.TableName, m.PKValue, m.LastHLC.String(),
				m.LastOriginNode, m.LastOriginLevel, m.LastOriginPriority, m.LastEventID, m.OwnerNodeID, marshalJSON(m.ColStamps), isDel)
		}
		q := fmt.Sprintf(`INSERT INTO %s AS _ts_rm(table_name, pk_value, last_hlc, last_origin_node, last_origin_level, last_origin_priority, last_event_id, owner_node_id, col_stamps_json, is_deleted, updated_at)
			VALUES %s
			ON CONFLICT (table_name, pk_value) DO UPDATE SET
				last_hlc = EXCLUDED.last_hlc,
				last_origin_node = EXCLUDED.last_origin_node,
				last_origin_level = EXCLUDED.last_origin_level,
				last_origin_priority = EXCLUDED.last_origin_priority,
				last_event_id = EXCLUDED.last_event_id,
				owner_node_id = CASE WHEN EXCLUDED.owner_node_id != '' THEN EXCLUDED.owner_node_id ELSE _ts_rm.owner_node_id END,
				col_stamps_json = EXCLUDED.col_stamps_json,
				is_deleted = EXCLUDED.is_deleted,
				updated_at = NOW()`,
			tbl, strings.Join(tuples, ", "))
		if _, err := tx.ExecContext(ctx, q, args...); err != nil {
			return err
		}
	}
	return nil
}

func (a *PostgresAdapter) pgExecBatchAppendOutbox(ctx context.Context, tx *sql.Tx, evts []*model.SyncEvent) (map[*model.SyncEvent]int64, error) {
	if len(evts) == 0 {
		return nil, nil
	}
	assigned := make(map[*model.SyncEvent]int64, len(evts))
	const maxChunkItems = 100
	for start := 0; start < len(evts); {
		end := start
		chunkBytes := 0
		for end < len(evts) && (end-start) < maxChunkItems {
			eb := approxEventBytes(evts[end])
			if end > start && chunkBytes+eb > maxBatchSQLBytes {
				break
			}
			chunkBytes += eb
			end++
		}
		chunk := evts[start:end]
		start = end
		tuples := make([]string, len(chunk))
		args := make([]any, 0, len(chunk)*22)
		p := 1
		for i, evt := range chunk {
			ph := make([]string, 22)
			for j := 0; j < 22; j++ {
				ph[j] = fmt.Sprintf("$%d", p+j)
			}
			p += 22
			tuples[i] = "(" + strings.Join(ph, ", ") + ")"
			args = append(args,
				evt.EventID, evt.TableName, evt.Op, evt.PKColumn, evt.PKValue,
				evt.OwnerNodeID, evt.OldOwnerNodeID, marshalJSON(evt.TargetNodes),
				evt.OriginNodeID, evt.OriginLevel, evt.OriginPriority, evt.ReceivedFrom, evt.SourceEdgeID, marshalJSON(evt.Hops),
				evt.HLC.PhysicalMS, evt.HLC.Logical, evt.HLC.NodeID, evt.BaseHLC.String(),
				marshalJSON(evt.BeforeData), marshalJSON(evt.AfterData), marshalJSON(evt.ChangedCols), evt.ConfigVersion,
			)
		}
		q := fmt.Sprintf(`INSERT INTO %s(
			event_id, table_name, op, pk_column, pk_value, owner_node_id, old_owner_node_id,
			target_nodes_json, origin_node_id, origin_level, origin_priority, received_from, source_edge_id, hops_json,
			hlc_ts, hlc_logical, hlc_node, base_hlc, before_json, after_json, changed_cols_json, config_version
		) VALUES %s ON CONFLICT (event_id) DO NOTHING RETURNING event_id, seq_id`, a.sysTable("_sync_outbox"), strings.Join(tuples, ", "))
		rows, err := tx.QueryContext(ctx, q, args...)
		if err != nil {
			return nil, err
		}
		byID := make(map[string]*model.SyncEvent, len(chunk))
		for _, evt := range chunk {
			byID[evt.EventID] = evt
		}
		for rows.Next() {
			var eid string
			var seq int64
			if sErr := rows.Scan(&eid, &seq); sErr != nil {
				rows.Close()
				return nil, sErr
			}
			if evt, ok := byID[eid]; ok && seq > 0 {
				assigned[evt] = seq
			}
		}
		if rErr := rows.Err(); rErr != nil {
			rows.Close()
			return nil, rErr
		}
		rows.Close()
	}
	return assigned, nil
}
