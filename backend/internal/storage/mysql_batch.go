package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
)

const (
	// Cap placeholders per multi-row SQL statement well below MySQL's 65535 limit and max_allowed_packet.
	mysqlMaxMultiRowParams = 3000
	mysqlMaxMultiRowItems  = 128
)

var (
	_ BatchCapableAdapter   = (*MySQLAdapter)(nil)
	_ BatchRowLookupAdapter = (*MySQLAdapter)(nil)
)

func (a *MySQLAdapter) BatchGetRowsByPK(ctx context.Context, tableName, pkCol string, pkVals []string) (map[string]map[string]any, error) {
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
			ph = append(ph, "?")
			args = append(args, coerced[0])
		}
		if len(args) == 0 {
			continue
		}
		rows, qErr := a.db.QueryContext(ctx,
			fmt.Sprintf("SELECT * FROM `%s` WHERE `%s` IN (%s)", tableName, col, strings.Join(ph, ",")),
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

func (a *MySQLAdapter) BatchCheckApplied(ctx context.Context, eventIDs []string) (map[string]bool, error) {
	result := make(map[string]bool, len(eventIDs))
	if len(eventIDs) == 0 {
		return result, nil
	}
	reader, release, err := a.binlogSourceReader(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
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
			ph[i] = "?"
			args[i] = id
		}
		q := fmt.Sprintf(`SELECT event_id FROM %s WHERE event_id IN (%s)`, a.sysTable("_sync_applied_events"), strings.Join(ph, ","))
		rows, err := reader.QueryContext(ctx, q, args...)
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

func (a *MySQLAdapter) BatchGetRowMeta(ctx context.Context, tableName string, pkVals []string) (map[string]*conflict.RowMeta, error) {
	result := make(map[string]*conflict.RowMeta, len(pkVals))
	if len(pkVals) == 0 {
		return result, nil
	}
	reader, release, err := a.binlogSourceReader(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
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
		q := fmt.Sprintf(`
			SELECT pk_value, last_hlc, last_origin_node, last_origin_level, COALESCE(last_origin_priority,0), last_event_id, COALESCE(owner_node_id,''), COALESCE(col_stamps_json,'{}')
			FROM %s WHERE table_name = ? AND pk_value IN (%s)`, a.sysTable("_sync_row_meta"), strings.Join(ph, ","))
		rows, err := reader.QueryContext(ctx, q, args...)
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

func (a *MySQLAdapter) CommitLocalCaptureBatchTx(ctx context.Context, items []BatchCaptureItem, deleteRawUpTo int64) (int, error) {
	return a.commitLocalCaptureBatchInternal(ctx, items, deleteRawUpTo, nil)
}

func (a *MySQLAdapter) CommitLocalCaptureBatchExactTx(ctx context.Context, items []BatchCaptureItem, deleteRawIDs []int64) (int, error) {
	return a.commitLocalCaptureBatchInternal(ctx, items, 0, deleteRawIDs)
}

func (a *MySQLAdapter) commitLocalCaptureBatchInternal(ctx context.Context, items []BatchCaptureItem, deleteRawUpTo int64, deleteRawIDs []int64) (int, error) {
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

func (a *MySQLAdapter) commitLocalCaptureBatchTxOnce(ctx context.Context, items []BatchCaptureItem, deleteRawUpTo int64, deleteRawIDs []int64) (int, error) {
	tx, err := beginFencedWrite(ctx, a.db, "mysql", nil)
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
	if err := a.execBatchInsertApplied(ctx, tx, originApplied, nil, "ORIGIN"); err != nil {
		return 0, err
	}
	if err := a.execBatchUpsertRowMeta(ctx, tx, metas); err != nil {
		return 0, err
	}
	assignedSeqs, err := a.execBatchAppendOutbox(ctx, tx, outboxEvts)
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
				ph[i] = "?"
				args[i] = id
			}
			if _, err := tx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM %s WHERE raw_id IN (%s)`, a.sysTable("_sync_raw_capture"), strings.Join(ph, ",")), args...); err != nil {
				return 0, err
			}
		}
	} else if deleteRawUpTo > 0 {
		if _, err := tx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM %s WHERE raw_id <= ?`, a.sysTable("_sync_raw_capture")), deleteRawUpTo); err != nil {
			return 0, err
		}
	}
	if err := persistClockFloor(ctx, tx, a.sysTable("_sync_config_store"), "mysql", clockFloor); err != nil {
		return 0, err
	}
	if err := commitLeaderWrite(ctx, tx, a.sysTable("_sync_leader_lease"), "mysql"); err != nil {
		return 0, err
	}
	tx = nil
	applyCommittedSeqIDs(assignedSeqs)
	return len(outboxEvts), nil
}

func (a *MySQLAdapter) ApplyRemoteBatchTx(ctx context.Context, items []BatchApplyItem) (BatchApplyResult, error) {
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
		res, txErr = a.applyRemoteBatchTxOnce(ctx, items)
		return txErr
	})
	return res, err
}

func (a *MySQLAdapter) applyRemoteBatchTxOnce(ctx context.Context, items []BatchApplyItem) (BatchApplyResult, error) {
	// Pre-fetch table write metadata (column types, PK types, secondary unique constraints) BEFORE
	// acquiring a pooled connection to prevent pool self-deadlocks!
	pkTypesByTable := make(map[string]map[string]LogicalType)
	writeMetaByTable := make(map[string]mysqlTableWriteMeta)
	neededColsByTable := make(map[string]map[string]struct{})
	var txOptions *sql.TxOptions
	for _, it := range items {
		if it.CheckTarget != nil || it.Event.Op == model.OpRepairUpsert {
			txOptions = &sql.TxOptions{Isolation: sql.LevelRepeatableRead}
			if _, ok := pkTypesByTable[it.Event.TableName]; !ok {
				pkTypesByTable[it.Event.TableName] = a.cachedPKColTypes(ctx, it.Event.TableName)
			}
		}
		if it.Action == string(conflict.ActionApplyRemote) || it.Action == string(conflict.ActionApplyMerged) {
			if it.Event.Op == model.OpDelete || it.Event.Op == model.OpRevokeDelete {
				if _, ok := pkTypesByTable[it.Event.TableName]; !ok {
					pkTypesByTable[it.Event.TableName] = a.cachedPKColTypes(ctx, it.Event.TableName)
				}
			} else if len(it.FinalData) > 0 {
				colSet := neededColsByTable[it.Event.TableName]
				if colSet == nil {
					colSet = make(map[string]struct{}, len(it.FinalData))
					neededColsByTable[it.Event.TableName] = colSet
				}
				for c := range it.FinalData {
					colSet[c] = struct{}{}
				}
			}
		}
	}
	for tbl, colSet := range neededColsByTable {
		cols := make([]string, 0, len(colSet))
		for c := range colSet {
			cols = append(cols, c)
		}
		meta, mErr := a.getTableWriteMeta(ctx, tbl, cols)
		if mErr != nil {
			return BatchApplyResult{}, mErr
		}
		writeMetaByTable[tbl] = meta
		pkTypesByTable[tbl] = meta.pkTypes
	}

	conn, err := a.db.Conn(ctx)
	if err != nil {
		return BatchApplyResult{}, err
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `SET @treesync_applying = 1`); err != nil {
		return BatchApplyResult{}, err
	}
	defer resetMySQLApplyingSession(conn)

	tx, err := beginFencedWrite(ctx, conn, "mysql", txOptions)
	if err != nil {
		return BatchApplyResult{}, err
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()

	// 1. Single in-transaction idempotency lookup for the entire batch
	allIDs := make([]string, len(items))
	for i, it := range items {
		allIDs[i] = it.Event.EventID
	}
	appliedSet, err := a.txCheckApplied(ctx, tx, allIDs)
	if err != nil {
		return BatchApplyResult{}, err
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
		if it.CheckTarget != nil {
			pkCols, _ := ParsePrimaryKeys(it.Event.PKColumn)
			where, args, err := mysqlPKWhereWithTypes(pkCols, it.Event.PKValue, pkTypesByTable[it.Event.TableName])
			if err != nil {
				return BatchApplyResult{}, err
			}
			matches, err := checkTargetInTx(ctx, tx, it, "SELECT * FROM "+quoteMySQLIdent(it.Event.TableName)+" WHERE "+where+" FOR UPDATE", args)
			if err != nil {
				return BatchApplyResult{}, err
			}
			if !matches {
				res.ConcurrentSkipped++
				continue
			}
		}
		if it.PendingConflict != nil {
			claimed, queued, err := queueManualConflictTx(ctx, tx, "mysql", a.sysTable("_sync_applied_events"), a.sysTable("_sync_conflicts"), it)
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

	// 2. Claim non-PendingConflict event_ids in _sync_applied_events BEFORE business DML!
	// Taking InnoDB PK locks on _sync_applied_events first prevents concurrent duplicate delivery
	// across shards or HA handoffs from overwriting newer causal writes in business tables.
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
		claimed, err := a.execBatchClaimApplied(ctx, tx, claimEvts, claimStatuses)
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
			filtered = append(filtered, it)
		}
		pending = filtered
		if len(pending) == 0 {
			_ = tx.Rollback()
			tx = nil
			return res, nil
		}
	}

	// 3. Apply business DML in causal order, coalescing consecutive compatible UPSERTs into Multi-Row INSERTs
	// when the target table has no secondary unique constraints (otherwise using PK-bound upserts)!
	if err := a.execCoalescedBusinessDML(ctx, tx, pending, pkTypesByTable, writeMetaByTable); err != nil {
		return BatchApplyResult{}, err
	}

	// 4. Bulk upsert _sync_row_meta (sorted by PK) and relay _sync_outbox in the SAME atomic tx!
	metas := make([]*conflict.RowMeta, 0, len(pending))
	relayEvts := make([]*model.SyncEvent, 0, len(pending))

	didBusinessDML := false
	var clockFloor hlc.Timestamp
	for _, it := range pending {
		clockFloor = rowMetaClock(latestClock(clockFloor, it.Event.HLC), it.NewMeta)
		if it.ResolveConflictID != "" {
			if err := resolveManualConflictTx(ctx, tx, "mysql", a.sysTable("_sync_conflicts"), it); err != nil {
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
		if it.Action == string(conflict.ActionApplyRemote) || it.Action == string(conflict.ActionApplyMerged) {
			if it.Event.Op == model.OpDelete || it.Event.Op == model.OpRevokeDelete || len(it.FinalData) > 0 {
				didBusinessDML = true
			}
		}
		if it.Action == string(conflict.ActionApplyRemote) || it.Action == string(conflict.ActionApplyMerged) || it.Action == string(conflict.ActionKeepLocal) {
			res.Applied++
		}
	}

	if err := a.execBatchUpsertRowMeta(ctx, tx, metas); err != nil {
		return BatchApplyResult{}, err
	}
	assignedSeqs, err := a.execBatchAppendOutbox(ctx, tx, relayEvts)
	if err != nil {
		return BatchApplyResult{}, err
	}
	res.Relayed = len(relayEvts)

	// 4. Write striped _sync_tx_marker ONLY when MySQL Binlog CDC is active AND business DML ran,
	// immediately before COMMIT so InnoDB holds the marker row lock only for the commit microsecond.
	if didBusinessDML && a.binlogMarkerEnabled.Load() {
		lastEventID := pending[len(pending)-1].Event.EventID
		if err := a.execWriteTxMarker(ctx, tx, lastEventID); err != nil {
			return BatchApplyResult{}, err
		}
	}

	if err := persistClockFloor(ctx, tx, a.sysTable("_sync_config_store"), "mysql", clockFloor); err != nil {
		return BatchApplyResult{}, err
	}
	if err := commitLeaderWrite(ctx, tx, a.sysTable("_sync_leader_lease"), "mysql"); err != nil {
		return BatchApplyResult{}, err
	}
	tx = nil
	applyCommittedSeqIDs(assignedSeqs)
	return res, nil
}

func (a *MySQLAdapter) txCheckApplied(ctx context.Context, tx *sql.Tx, eventIDs []string) (map[string]bool, error) {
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
			ph[i] = "?"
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

func (a *MySQLAdapter) execCoalescedBusinessDML(ctx context.Context, tx *sql.Tx, items []BatchApplyItem, pkTypesByTable map[string]map[string]LogicalType, writeMetaByTable map[string]mysqlTableWriteMeta) error {
	var (
		groupTable string
		groupPK    string
		groupCols  []string
		groupKey   string
		groupRows  []map[string]any
		groupBytes int

		delTable string
		delPKCol string
		delPKs   []string
	)

	flushGroup := func() error {
		if len(groupRows) == 0 {
			return nil
		}
		err := a.execMultiRowUpsert(ctx, tx, groupTable, groupPK, groupCols, groupRows, writeMetaByTable[groupTable])
		groupRows = groupRows[:0]
		groupTable = ""
		groupKey = ""
		groupBytes = 0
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
		return a.execBatchDeleteSinglePK(ctx, tx, tbl, col, pks, pkTypesByTable[tbl])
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
			where, args, err := mysqlPKWhereWithTypes(pkCols, it.Event.PKValue, pkTypesByTable[it.Event.TableName])
			if err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, fmt.Sprintf("DELETE FROM `%s` WHERE %s", it.Event.TableName, where), args...); err != nil {
				return err
			}
		default:
			if err := flushDeletes(); err != nil {
				return err
			}
			if len(it.FinalData) == 0 {
				continue
			}
			if it.Event.Op == model.OpRepairUpsert {
				if err := flushGroup(); err != nil {
					return err
				}
				wMeta := writeMetaByTable[it.Event.TableName]
				if err := execMySQLRepairUpsert(ctx, tx, it.Event, it.FinalData, pkTypesByTable[it.Event.TableName], wMeta.colTypes, a.effectiveTimeLoc(), a.supportsOffsetTimestamp(), it.CheckTarget != nil); err != nil {
					return err
				}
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
				if err := a.execMultiRowUpsert(ctx, tx, it.Event.TableName, it.Event.PKColumn, cols, []map[string]any{it.FinalData}, writeMetaByTable[it.Event.TableName]); err != nil {
					return err
				}
				continue
			}
			sig := it.Event.TableName + "|" + it.Event.PKColumn + "|" + strings.Join(cols, ",")
			maxPerChunk := mysqlMaxMultiRowItems
			if len(cols) > 0 && mysqlMaxMultiRowParams/len(cols) < maxPerChunk {
				maxPerChunk = mysqlMaxMultiRowParams / len(cols)
				if maxPerChunk < 1 {
					maxPerChunk = 1
				}
			}
			rowBytes := approxRowBytes(it.FinalData)
			if len(groupRows) > 0 && (sig != groupKey || len(groupRows) >= maxPerChunk || groupBytes+rowBytes > maxBatchSQLBytes) {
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
			groupRows = append(groupRows, it.FinalData)
			groupBytes += rowBytes
		}
	}
	if err := flushDeletes(); err != nil {
		return err
	}
	return flushGroup()
}

func execMySQLRepairUpsert(ctx context.Context, tx *sql.Tx, event model.SyncEvent, row map[string]any, pkTypes map[string]LogicalType, colTypes map[string]string, loc *time.Location, offsetTimestamp, guarded bool) error {
	pkCols, err := ParsePrimaryKeys(event.PKColumn)
	if err != nil {
		return err
	}
	where, pkArgs, err := mysqlPKWhereWithTypes(pkCols, event.PKValue, pkTypes)
	if err != nil {
		return err
	}
	table := quoteMySQLIdent(event.TableName)
	insert := event.ExpectedAbsent
	if !guarded {
		// Relayed repairs may have no CAS condition, so determine existence under the same PK lock.
		var one int
		err := tx.QueryRowContext(ctx, "SELECT 1 FROM "+table+" WHERE "+where+" FOR UPDATE", pkArgs...).Scan(&one)
		if err != nil && err != sql.ErrNoRows {
			return err
		}
		insert = err == sql.ErrNoRows
	}

	// A conflict on another unique index must fail instead of redirecting the
	// repair to a different row via ON DUPLICATE KEY UPDATE.
	cols := make([]string, 0, len(row))
	for col := range row {
		if slices.ContainsFunc(pkCols, func(p string) bool { return strings.EqualFold(p, col) }) {
			continue
		}
		if err := ValidateIdentifier(col); err != nil {
			return err
		}
		cols = append(cols, col)
	}
	sort.Strings(cols)
	names := make([]string, 0, len(cols)+len(pkCols))
	args := make([]any, 0, len(cols)+len(pkCols))
	binds := make([]string, 0, cap(args))
	for _, col := range cols {
		name := quoteMySQLIdent(col)
		bind, arg, err := mysqlWriteParameter(ctx, tx, row[col], colTypes[strings.ToLower(col)], loc, offsetTimestamp)
		if err != nil {
			return err
		}
		if !insert {
			name += " = " + bind
		}
		names = append(names, name)
		binds = append(binds, bind)
		args = append(args, arg)
	}
	if insert {
		for _, col := range pkCols {
			names = append(names, quoteMySQLIdent(col))
			binds = append(binds, "?")
		}
		_, err = tx.ExecContext(ctx, "INSERT INTO "+table+" ("+strings.Join(names, ", ")+") VALUES ("+strings.Join(binds, ", ")+")", append(args, pkArgs...)...)
	} else if len(names) > 0 {
		_, err = tx.ExecContext(ctx, "UPDATE "+table+" SET "+strings.Join(names, ", ")+" WHERE "+where, append(args, pkArgs...)...)
	}
	return err
}

func (a *MySQLAdapter) execBatchDeleteSinglePK(ctx context.Context, tx *sql.Tx, tableName, pkCol string, pkVals []string, pkTypes map[string]LogicalType) error {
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
	ph := make([]string, 0, len(uniq))
	args := make([]any, 0, len(uniq))
	var fallback []string
	for _, pk := range uniq {
		if coerced, ok := CoercePKValues(pkCols, []string{pk}, pkTypes); ok {
			ph = append(ph, "?")
			args = append(args, coerced[0])
		} else {
			fallback = append(fallback, pk)
		}
	}
	if len(args) > 0 {
		if _, err := tx.ExecContext(ctx, fmt.Sprintf("DELETE FROM `%s` WHERE `%s` IN (%s)", tableName, pkCol, strings.Join(ph, ",")), args...); err != nil {
			return err
		}
	}
	for _, pk := range fallback {
		where, wArgs, wErr := mysqlPKWhereWithTypes(pkCols, pk, pkTypes)
		if wErr != nil {
			return wErr
		}
		if _, err := tx.ExecContext(ctx, fmt.Sprintf("DELETE FROM `%s` WHERE %s", tableName, where), wArgs...); err != nil {
			return err
		}
	}
	return nil
}

func (a *MySQLAdapter) execMultiRowUpsert(ctx context.Context, tx *sql.Tx, tableName, pkCol string, cols []string, rows []map[string]any, meta mysqlTableWriteMeta) error {
	pkCols, err := ParsePrimaryKeys(pkCol)
	if err != nil {
		return err
	}
	rows = dedupAndSortRowsByPK(rows, pkCols)
	names := make([]string, len(cols))
	for i, col := range cols {
		names[i] = quoteMySQLIdent(col)
	}
	loc := a.effectiveTimeLoc()
	offsetTimestamp := a.supportsOffsetTimestamp()

	// Fast partition for multi-row single-PK batches: 1 non-locking SELECT pk IN (...) splits
	// missing rows (1 multi-row strict INSERT) from existing rows (direct PK-bound UPDATE),
	// eliminating doomed 128-row INSERT + Error 1062 rollbacks on UPDATE/mixed batches!
	insertRows := rows
	var updateRows []map[string]any
	if len(rows) > 1 && len(pkCols) == 1 {
		pkName := pkCols[0]
		pkType := meta.pkTypes[strings.ToLower(pkName)]
		if pkType != LogicalBytes {
			pkStrs := make([]string, len(rows))
			pkArgs := make([]any, 0, len(rows))
			binds := make([]string, 0, len(rows))
			canPartition := true
			for i, row := range rows {
				pk, pErr := extractPKValueFromRow(row, pkCols)
				if pErr != nil {
					canPartition = false
					break
				}
				pkStrs[i] = pk
				coerced, ok := CoercePKValues(pkCols, []string{pk}, meta.pkTypes)
				if !ok || len(coerced) != 1 {
					canPartition = false
					break
				}
				pkArgs = append(pkArgs, coerced[0])
				binds = append(binds, "?")
			}
			if canPartition && len(pkArgs) == len(rows) {
				q := "SELECT " + quoteMySQLIdent(pkName) + " FROM " + quoteMySQLIdent(tableName) + " WHERE " + quoteMySQLIdent(pkName) + " IN (" + strings.Join(binds, ",") + ")"
				qRows, qErr := tx.QueryContext(ctx, q, pkArgs...)
				if qErr == nil {
					existing := make(map[string]bool, len(rows))
					for qRows.Next() {
						var raw any
						if sErr := qRows.Scan(&raw); sErr == nil {
							k := formatMySQLPKComponent(raw)
							existing[k] = true
						}
					}
					rowsErr := qRows.Err()
					_ = qRows.Close()
					if rowsErr == nil && len(existing) > 0 {
						insCap := max(0, len(rows)-len(existing))
						insertRows = make([]map[string]any, 0, insCap)
						updateRows = make([]map[string]any, 0, min(len(rows), len(existing)))
						for i, row := range rows {
							if existing[pkStrs[i]] {
								updateRows = append(updateRows, row)
							} else {
								insertRows = append(insertRows, row)
							}
						}
					}
				}
			}
		}
	}

	if len(insertRows) > 0 {
		tuples := make([]string, len(insertRows))
		binds := make([]string, len(cols))
		args := make([]any, 0, len(insertRows)*len(cols))
		for i, row := range insertRows {
			for j, col := range cols {
				bind, arg, err := mysqlWriteParameter(ctx, tx, row[col], meta.colTypes[strings.ToLower(col)], loc, offsetTimestamp)
				if err != nil {
					return err
				}
				binds[j] = bind
				args = append(args, arg)
			}
			tuples[i] = "(" + strings.Join(binds, ", ") + ")"
		}
		// The strict insert is atomic on InnoDB. A duplicate may be on any index,
		// including one created outside this adapter after loading column metadata.
		query := "INSERT INTO " + quoteMySQLIdent(tableName) + " (" + strings.Join(names, ", ") + ") VALUES " + strings.Join(tuples, ", ")
		if _, err := tx.ExecContext(ctx, query, args...); err != nil {
			if !isMySQLDuplicateKeyErr(err) {
				return err
			}
			for _, row := range insertRows {
				pk, err := extractPKValueFromRow(row, pkCols)
				if err != nil {
					return err
				}
				if err := execMySQLPKBoundUpsert(ctx, tx, tableName, pkCols, pk, row, meta.pkTypes, meta.colTypes, loc, offsetTimestamp, true); err != nil {
					return err
				}
			}
		}
	}
	for _, row := range updateRows {
		pk, err := extractPKValueFromRow(row, pkCols)
		if err != nil {
			return err
		}
		if err := execMySQLPKBoundUpsert(ctx, tx, tableName, pkCols, pk, row, meta.pkTypes, meta.colTypes, loc, offsetTimestamp, true); err != nil {
			return err
		}
	}
	return nil
}

func (a *MySQLAdapter) execBatchClaimApplied(ctx context.Context, tx *sql.Tx, evts []model.SyncEvent, statuses []string) (map[string]bool, error) {
	claimed := make(map[string]bool, len(evts))
	if len(evts) == 0 {
		return claimed, nil
	}
	// Sort by event_id so concurrent batches claiming overlapping event sets acquire InnoDB PK locks in identical order.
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

	tbl := a.sysTable("_sync_applied_events")
	const chunkSize = 200
	for start := 0; start < len(ordered); start += chunkSize {
		end := start + chunkSize
		if end > len(ordered) {
			end = len(ordered)
		}
		chunk := ordered[start:end]
		if len(chunk) == 1 {
			row := chunk[0]
			res, err := tx.ExecContext(ctx, fmt.Sprintf(`INSERT IGNORE INTO %s(event_id, table_name, pk_value, origin_node_id, hlc, status) VALUES (?, ?, ?, ?, ?, ?)`, tbl),
				row.evt.EventID, row.evt.TableName, row.evt.PKValue, row.evt.OriginNodeID, row.evt.HLC.String(), row.status)
			if err != nil {
				return nil, err
			}
			if n, _ := res.RowsAffected(); n == 1 {
				claimed[row.evt.EventID] = true
			}
			continue
		}
		if _, err := tx.ExecContext(ctx, `SAVEPOINT _ts_claim_sp`); err != nil {
			return nil, err
		}
		tuples := make([]string, len(chunk))
		args := make([]any, 0, len(chunk)*6)
		for i, row := range chunk {
			tuples[i] = "(?, ?, ?, ?, ?, ?)"
			args = append(args, row.evt.EventID, row.evt.TableName, row.evt.PKValue, row.evt.OriginNodeID, row.evt.HLC.String(), row.status)
		}
		q := fmt.Sprintf(`INSERT IGNORE INTO %s(event_id, table_name, pk_value, origin_node_id, hlc, status) VALUES %s`, tbl, strings.Join(tuples, ", "))
		res, err := tx.ExecContext(ctx, q, args...)
		if err != nil {
			return nil, err
		}
		affected, _ := res.RowsAffected()
		if affected == int64(len(chunk)) {
			_, _ = tx.ExecContext(ctx, `RELEASE SAVEPOINT _ts_claim_sp`)
			for _, row := range chunk {
				claimed[row.evt.EventID] = true
			}
			continue
		}
		if affected == 0 {
			_, _ = tx.ExecContext(ctx, `RELEASE SAVEPOINT _ts_claim_sp`)
			continue
		}
		// Partial concurrent duplicate race: roll back only this chunk's savepoint and claim per-row deterministically.
		if _, err := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT _ts_claim_sp`); err != nil {
			return nil, err
		}
		_, _ = tx.ExecContext(ctx, `RELEASE SAVEPOINT _ts_claim_sp`)
		singleQ := fmt.Sprintf(`INSERT IGNORE INTO %s(event_id, table_name, pk_value, origin_node_id, hlc, status) VALUES (?, ?, ?, ?, ?, ?)`, tbl)
		for _, row := range chunk {
			sRes, sErr := tx.ExecContext(ctx, singleQ, row.evt.EventID, row.evt.TableName, row.evt.PKValue, row.evt.OriginNodeID, row.evt.HLC.String(), row.status)
			if sErr != nil {
				return nil, sErr
			}
			if n, _ := sRes.RowsAffected(); n == 1 {
				claimed[row.evt.EventID] = true
			}
		}
	}
	return claimed, nil
}

func (a *MySQLAdapter) execBatchInsertApplied(ctx context.Context, tx *sql.Tx, evts []model.SyncEvent, statuses []string, fixedStatus string) error {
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
		for i, evt := range chunk {
			tuples[i] = "(?, ?, ?, ?, ?, ?)"
			st := fixedStatus
			if len(statuses) > start+i {
				st = statuses[start+i]
			}
			args = append(args, evt.EventID, evt.TableName, evt.PKValue, evt.OriginNodeID, evt.HLC.String(), st)
		}
		q := fmt.Sprintf(`INSERT IGNORE INTO %s(event_id, table_name, pk_value, origin_node_id, hlc, status) VALUES %s`,
			a.sysTable("_sync_applied_events"), strings.Join(tuples, ", "))
		if _, err := tx.ExecContext(ctx, q, args...); err != nil {
			return err
		}
	}
	return nil
}

func (a *MySQLAdapter) execBatchUpsertRowMeta(ctx context.Context, tx *sql.Tx, metas []*conflict.RowMeta) error {
	if len(metas) == 0 {
		return nil
	}
	// Deduplicate by (table, pk) keeping the latest meta in order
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
	// Sort (table, pk) keys strictly ascending so concurrent batch upserts lock InnoDB _sync_row_meta B-Tree in identical order.
	sort.Strings(order)
	dedup := make([]*conflict.RowMeta, 0, len(order))
	for _, k := range order {
		dedup = append(dedup, latest[k])
	}

	rowMetaTbl := a.sysTable("_sync_row_meta")
	upsertClause := mysqlRowMetaUpsertClause(rowMetaTbl, a.serverInfo.SupportsUpsertRowAlias)

	const chunkSize = 150
	for start := 0; start < len(dedup); start += chunkSize {
		end := start + chunkSize
		if end > len(dedup) {
			end = len(dedup)
		}
		chunk := dedup[start:end]
		tuples := make([]string, len(chunk))
		args := make([]any, 0, len(chunk)*10)
		for i, m := range chunk {
			isDel := 0
			if conflict.IsDeletedRowMeta(m) {
				isDel = 1
			}
			tuples[i] = "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
			args = append(args, m.TableName, m.PKValue, m.LastHLC.String(),
				m.LastOriginNode, m.LastOriginLevel, m.LastOriginPriority, m.LastEventID, m.OwnerNodeID, marshalJSON(m.ColStamps), isDel)
		}
		q := fmt.Sprintf(`INSERT INTO %s(table_name, pk_value, last_hlc, last_origin_node, last_origin_level, last_origin_priority, last_event_id, owner_node_id, col_stamps_json, is_deleted) VALUES %s %s`,
			rowMetaTbl, strings.Join(tuples, ", "), upsertClause)
		if _, err := tx.ExecContext(ctx, q, args...); err != nil {
			return err
		}
	}
	return nil
}

func (a *MySQLAdapter) execBatchAppendOutbox(ctx context.Context, tx *sql.Tx, evts []*model.SyncEvent) (map[*model.SyncEvent]int64, error) {
	if len(evts) == 0 {
		return nil, nil
	}
	assigned := make(map[*model.SyncEvent]int64, len(evts))
	const maxChunkItems = 100 // 100 * 20 = 2000 params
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
		for i, evt := range chunk {
			tuples[i] = "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
			args = append(args,
				evt.EventID, evt.TableName, evt.Op, evt.PKColumn, evt.PKValue,
				evt.OwnerNodeID, evt.OldOwnerNodeID, marshalJSON(evt.TargetNodes),
				evt.OriginNodeID, evt.OriginLevel, evt.OriginPriority, evt.ReceivedFrom, evt.SourceEdgeID, marshalJSON(evt.Hops),
				evt.HLC.PhysicalMS, evt.HLC.Logical, evt.HLC.NodeID, evt.BaseHLC.String(),
				marshalJSON(evt.BeforeData), marshalJSON(evt.AfterData), marshalJSON(evt.ChangedCols), evt.ConfigVersion,
			)
		}
		q := fmt.Sprintf(`INSERT IGNORE INTO %s(
			event_id, table_name, op, pk_column, pk_value, owner_node_id, old_owner_node_id,
			target_nodes_json, origin_node_id, origin_level, origin_priority, received_from, source_edge_id, hops_json,
			hlc_ts, hlc_logical, hlc_node, base_hlc, before_json, after_json, changed_cols_json, config_version
		) VALUES %s`, a.sysTable("_sync_outbox"), strings.Join(tuples, ", "))
		res, err := tx.ExecContext(ctx, q, args...)
		if err != nil {
			return nil, err
		}
		// Stage assigned seq_id ONLY when every row in the multi-row INSERT was newly inserted,
		// and verify actual stride via O(1) unique-index lookup on the tail event when len(chunk) > 1
		// so dynamic Galera/PXC auto_increment_increment changes can NEVER fabricate wrong SeqIDs!
		if ra, raErr := res.RowsAffected(); raErr == nil && ra == int64(len(chunk)) {
			if firstID, idErr := res.LastInsertId(); idErr == nil && firstID > 0 {
				if len(chunk) == 1 {
					assigned[chunk[0]] = firstID
				} else {
					var tailSeq int64
					tailErr := tx.QueryRowContext(ctx,
						fmt.Sprintf(`SELECT seq_id FROM %s WHERE event_id = ?`, a.sysTable("_sync_outbox")),
						chunk[len(chunk)-1].EventID).Scan(&tailSeq)
					nIntervals := int64(len(chunk) - 1)
					if tailErr == nil && tailSeq > firstID && (tailSeq-firstID)%nIntervals == 0 {
						step := (tailSeq - firstID) / nIntervals
						for i, evt := range chunk {
							assigned[evt] = firstID + int64(i)*step
						}
					}
				}
			}
		}
	}
	return assigned, nil
}
