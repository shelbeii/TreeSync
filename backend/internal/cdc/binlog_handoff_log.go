package cdc

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/treesync/treesync/internal/storage"
)

type handoffLogReader struct {
	stream *binlogStream
	pos    mysql.Position
	end    mysql.Position
}

// next checks physical coverage separately from logical transaction contents.
// Heartbeats before the sampled end are an error, not end-of-stream evidence.
func (r *handoffLogReader) next(ctx context.Context) (*replication.BinlogEvent, error) {
	if r.pos.Compare(r.end) > 0 {
		return nil, fmt.Errorf("%w: log stream passed frozen end %s", errBinlogHandoff, r.end)
	}
	for r.pos != r.end {
		event, err := r.stream.streamer.GetEvent(ctx)
		if err != nil {
			return nil, fmt.Errorf("%w: read log after %s: %w", errBinlogHandoff, r.pos, err)
		}
		if rotate, ok := event.Event.(*replication.RotateEvent); ok {
			next := mysql.Position{Name: string(rotate.NextLogName), Pos: uint32(rotate.Position)}
			if next != r.pos && (rotate.Position != 4 || !consecutiveHandoffFiles(r.pos.Name, next.Name) || next.Compare(r.end) > 0) {
				return nil, fmt.Errorf("%w: unexpected rotation from %s to %s", errBinlogHandoff, r.pos, next)
			}
			r.pos = next
			return event, nil
		}
		if event.Header.EventType == replication.FORMAT_DESCRIPTION_EVENT && wireBinlogEndPos(event) == 0 {
			continue
		}
		start, end, valid := binlogEventRange(event)
		if !valid || start != r.pos.Pos {
			return nil, fmt.Errorf("%w: discontinuous log event at %s", errBinlogHandoff, r.pos)
		}
		r.pos.Pos = end
		if r.pos.Compare(r.end) > 0 {
			return nil, fmt.Errorf("%w: log event passed frozen end %s", errBinlogHandoff, r.end)
		}
		return event, nil
	}
	return nil, nil
}

func consecutiveHandoffFiles(current, next string) bool {
	currentEnd := strings.LastIndexByte(current, '.')
	nextEnd := strings.LastIndexByte(next, '.')
	if currentEnd <= 0 || nextEnd <= 0 || current[:currentEnd] != next[:nextEnd] {
		return false
	}
	currentIndex, currentErr := strconv.ParseUint(current[currentEnd+1:], 10, 64)
	nextIndex, nextErr := strconv.ParseUint(next[nextEnd+1:], 10, 64)
	return currentErr == nil && nextErr == nil && nextIndex > currentIndex && nextIndex-currentIndex == 1
}

// findHandoffPosition matches the complete acknowledged prefix at a physical
// commit in the nominated file. A file header alone cannot anchor a restart.
func findHandoffPosition(ctx context.Context, db *storage.MySQLAdapter, source, schema, file string, fence handoffFence, checkpoint binlogCheckpoint) (binlogCheckpoint, error) {
	var result binlogCheckpoint
	fileStart := &binlogGTIDKeyBoundary{File: file, Pos: 4}
	if err := fileStart.validate(fence.End); err != nil {
		return result, err
	}
	wanted, err := parseCheckpointGTIDs(*checkpoint.MySQLGTIDs)
	if err != nil {
		return result, err
	}
	start := mysql.Position{Name: file, Pos: 4}
	stream, err := openHandoffLog(ctx, db, source, schema, fence, start, nil)
	if err != nil {
		return result, err
	}
	defer stream.close()
	reader := handoffLogReader{stream: stream, pos: start, end: fence.End}
	var progress mysqlBinlogGTIDs
	progress.reset(true, start, nil)
	var builder binlogAnchorBuilder
	var inTx bool
	for {
		ev, err := reader.next(ctx)
		if err != nil {
			return result, err
		}
		if ev == nil || reader.pos.Name != file {
			return result, fmt.Errorf("%w: no matching acknowledged transaction in replacement file %q", errBinlogHandoff, file)
		}
		wasInTx := inTx
		if query, ok := ev.Event.(*replication.QueryEvent); ok && strings.EqualFold(strings.TrimSpace(string(query.Query)), "BEGIN") {
			inTx = true
		}
		if mysqlBinlogCommit(ev) {
			inTx = false
		}
		builder.observe(ev, wasInTx, inTx)
		progress.observe(ev)
		if _, ok := ev.Event.(*replication.PreviousGTIDsEvent); ok && (progress.complete == nil || !wanted.Contain(progress.complete) || wanted.Equal(progress.complete)) {
			return result, fmt.Errorf("%w: replacement file %q starts at or after the acknowledged prefix, or its header is unverified", errBinlogHandoff, file)
		}
		switch ev.Event.(type) {
		case *replication.GTIDEvent, *replication.GtidTaggedLogEvent:
			gtid := progress.pending
			if progress.complete == nil || gtid.seq == 0 ||
				!(*wanted)[gtid.sid][gtid.tag].Contain(mysql.IntervalSlice{{Start: gtid.seq, Stop: gtid.seq + 1}}) {
				return result, fmt.Errorf("%w: replacement log transaction order differs before the acknowledged position", errBinlogHandoff)
			}
		}
		if mysqlBinlogCommit(ev) {
			anchor := builder.anchor(reader.pos)
			if gtids := progress.snapshot(ev, anchor); gtids != nil && *gtids == *checkpoint.MySQLGTIDs {
				return binlogCheckpoint{
					File: reader.pos.Name, Pos: reader.pos.Pos, Source: source, Anchor: anchor,
					Columns: checkpoint.Columns, MySQLGTIDs: gtids,
					GTIDKeysAfter: &binlogGTIDKeyBoundary{File: reader.pos.Name, Pos: reader.pos.Pos},
				}, nil
			}
			if progress.complete == nil {
				return result, fmt.Errorf("%w: unverifiable replacement transaction boundary at %s", errBinlogHandoff, reader.pos)
			}
		}
	}
}

// fingerprintHandoffTail compares normalized, ordered row transactions.
// Pending statement events other than transaction delimiters require a
// separate schema proof and are excluded from this planned handoff.
func fingerprintHandoffTail(ctx context.Context, db *storage.MySQLAdapter, schema string, checkpoint binlogCheckpoint, fence handoffFence) (string, error) {
	pos := mysql.Position{Name: checkpoint.File, Pos: checkpoint.Pos}
	stream, err := openHandoffLog(ctx, db, checkpoint.Source, schema, fence, pos, checkpoint.Anchor)
	if err != nil {
		return "", err
	}
	defer stream.close()
	reader := handoffLogReader{stream: stream, pos: pos, end: fence.End}
	progress := mysqlBinlogGTIDs{}
	progress.reset(true, pos, checkpoint.MySQLGTIDs)
	digest := sha256.New()
	encoder := json.NewEncoder(digest)
	var inTx bool
	var prefix string
	for {
		previousFile := reader.pos.Name
		ev, err := reader.next(ctx)
		if err != nil {
			return "", err
		}
		if ev == nil {
			break
		}
		switch ev.Event.(type) {
		case *replication.RotateEvent:
			if reader.pos.Name == previousFile {
				continue
			}
			if inTx || progress.pending.seq != 0 || progress.complete == nil {
				return "", fmt.Errorf("%w: incomplete GTID transaction at rotation", errBinlogHandoff)
			}
			prefix = progress.complete.String()
			progress.observe(ev)
		case *replication.PreviousGTIDsEvent:
			progress.observe(ev)
			if progress.complete == nil || progress.complete.String() != prefix {
				return "", fmt.Errorf("%w: log file prefix changed after rotation", errBinlogHandoff)
			}
			prefix = ""
		case *replication.FormatDescriptionEvent:
			progress.observe(ev)
		case *replication.GTIDEvent, *replication.GtidTaggedLogEvent:
			if inTx || progress.pending.seq != 0 || prefix != "" {
				return "", fmt.Errorf("%w: incomplete GTID transaction before its successor", errBinlogHandoff)
			}
			progress.observe(ev)
			gtid := progress.pending
			if gtid.seq == 0 {
				return "", fmt.Errorf("%w: missing or repeated GTID in pending log", errBinlogHandoff)
			}
			if err := encoder.Encode([]any{"gtid", gtid.sid, gtid.tag.String(), gtid.seq}); err != nil {
				return "", err
			}
		default:
			if progress.pending.seq == 0 || progress.complete == nil {
				return "", fmt.Errorf("%w: pending event lacks a verified GTID", errBinlogHandoff)
			}
			if err := fingerprintHandoffEvent(encoder, ev, &inTx); err != nil {
				return "", err
			}
			if mysqlBinlogCommit(ev) {
				progress.finish()
			}
		}
	}
	if inTx || prefix != "" || progress.pending.seq != 0 || progress.complete == nil || progress.complete.String() != fence.Executed {
		return "", fmt.Errorf("%w: pending log did not reach the complete frozen GTID set", errBinlogHandoff)
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func fingerprintHandoffEvent(encoder *json.Encoder, ev *replication.BinlogEvent, inTx *bool) error {
	switch body := ev.Event.(type) {
	case *replication.QueryEvent:
		switch stmt := strings.ToUpper(strings.TrimSpace(string(body.Query))); stmt {
		case "BEGIN":
			if !*inTx {
				*inTx = true
				return encoder.Encode(stmt)
			}
		case "COMMIT":
			if *inTx {
				*inTx = false
				return encoder.Encode(stmt)
			}
		}
		return fmt.Errorf("%w: pending log contains a statement outside the supported row transaction format", errBinlogHandoff)
	case *replication.XIDEvent:
		if *inTx {
			*inTx = false
			return encoder.Encode("COMMIT")
		}
	case *replication.TableMapEvent:
		if *inTx {
			table := *body
			table.TableID = 0
			return encoder.Encode(table)
		}
	case *replication.RowsEvent:
		if *inTx && body.Table != nil && ev.Header.EventType != replication.PARTIAL_UPDATE_ROWS_EVENT &&
			!slices.ContainsFunc(body.SkippedColumns, func(columns []int) bool { return len(columns) != 0 }) {
			rows := *body
			rows.TableID, rows.Table = 0, nil
			rows.Rows = make([][]any, len(body.Rows))
			for i, row := range body.Rows {
				rows.Rows[i] = slices.Clone(row)
				for j, value := range row {
					if str, ok := value.(string); ok {
						// JSON replaces invalid UTF-8 in strings. Preserve SQL text
						// byte-for-byte, including non-UTF-8 source charsets.
						rows.Rows[i][j] = struct{ Text []byte }{[]byte(str)}
					}
				}
			}
			return encoder.Encode([]any{ev.Header.EventType, body.Table.Schema, body.Table.Table, rows})
		}
	case *replication.TransactionPayloadEvent:
		if !*inTx && mysqlBinlogCommit(ev) {
			for _, inner := range body.Events {
				if _, nested := inner.Event.(*replication.TransactionPayloadEvent); nested {
					return fmt.Errorf("%w: nested transaction payload", errBinlogHandoff)
				}
				if err := fingerprintHandoffEvent(encoder, inner, inTx); err != nil {
					return err
				}
			}
			return nil
		}
	case *replication.RowsQueryEvent:
		// This optional annotation does not change rows or their order.
		return nil
	}
	return fmt.Errorf("%w: unsupported pending log event %s", errBinlogHandoff, ev.Header.EventType)
}

func verifyHandoffHistory(ctx context.Context, original, target BinlogHandoffPools, schema string, old, next binlogCheckpoint, oldFence, newFence handoffFence) (string, error) {
	// If there is no pending DDL, the frozen schema must still describe the
	// same named columns as the historical catalog at the confirmed checkpoint.
	if err := verifyHandoffColumns(ctx, original.Business, old.Source, schema, old.Columns); err != nil {
		return "", err
	}
	if err := verifyHandoffColumns(ctx, target.Business, next.Source, schema, old.Columns); err != nil {
		return "", err
	}
	before, err := fingerprintHandoffTail(ctx, original.Business, schema, old, oldFence)
	if err != nil {
		return "", fmt.Errorf("original pending log: %w", err)
	}
	after, err := fingerprintHandoffTail(ctx, target.Business, schema, next, newFence)
	if err != nil {
		return "", fmt.Errorf("replacement pending log: %w", err)
	}
	if before != after {
		return "", fmt.Errorf("%w: pending row transactions differ between the original and replacement", errBinlogHandoff)
	}
	return before, nil
}

func verifyHandoffColumns(ctx context.Context, db *storage.MySQLAdapter, source, schema string, columns map[string][]string) error {
	conn, err := db.DB().Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	actual, err := storage.ReadMySQLBinlogSource(ctx, conn)
	if err != nil {
		return err
	}
	if actual != source {
		return &storage.BinlogSourceMismatch{Expected: source, Actual: actual}
	}
	for table, expected := range columns {
		names, err := loadHandoffColumnNames(ctx, conn, schema, table)
		if err != nil {
			return err
		}
		if !slices.Equal(expected, names) {
			return fmt.Errorf("%w: historical columns differ for table %q on %s", errBinlogHandoff, table, source)
		}
	}
	return nil
}

func loadHandoffColumnNames(ctx context.Context, conn *sql.Conn, schema, table string) ([]string, error) {
	rows, err := conn.QueryContext(ctx, `SELECT COLUMN_NAME FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION`, schema, table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		names = append(names, name)
	}
	return names, rows.Err()
}
