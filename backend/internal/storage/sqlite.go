package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"

	_ "modernc.org/sqlite"
)

// SQLiteAdapter implements DBAdapter using pure-Go modernc.org/sqlite (zero CGO).
type SQLiteAdapter struct {
	db *sql.DB
	mu sync.Mutex // Serializes writes and session-guarded transactions cleanly for SQLite
}

// NewSQLiteAdapter opens a SQLite database configured for concurrent WAL access.
func NewSQLiteAdapter(dsn string) (*SQLiteAdapter, error) {
	if !strings.Contains(dsn, "?") {
		dsn += "?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)"
	}
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	db.SetMaxOpenConns(1) // Single connection guarantees strict session-guard isolation & zero SQLITE_BUSY
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping sqlite: %w", err)
	}
	return &SQLiteAdapter{db: db}, nil
}

func (a *SQLiteAdapter) DriverName() string { return "sqlite" }
func (a *SQLiteAdapter) Close() error       { return a.db.Close() }

func (a *SQLiteAdapter) InitSystemTables(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	stmts := []string{
		`CREATE TABLE IF NOT EXISTS _sync_session_guard (
			id INTEGER PRIMARY KEY CHECK (id = 1),
			applying INTEGER NOT NULL DEFAULT 0
		);`,
		`INSERT OR IGNORE INTO _sync_session_guard (id, applying) VALUES (1, 0);`,
		`CREATE TABLE IF NOT EXISTS _sync_raw_capture (
			raw_id INTEGER PRIMARY KEY AUTOINCREMENT,
			table_name TEXT NOT NULL,
			op TEXT NOT NULL,
			pk_value TEXT NOT NULL,
			before_json TEXT,
			after_json TEXT,
			captured_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);`,
		`CREATE TABLE IF NOT EXISTS _sync_outbox (
			seq_id INTEGER PRIMARY KEY AUTOINCREMENT,
			event_id TEXT NOT NULL UNIQUE,
			table_name TEXT NOT NULL,
			op TEXT NOT NULL,
			pk_column TEXT NOT NULL,
			pk_value TEXT NOT NULL,
			owner_node_id TEXT DEFAULT '',
			old_owner_node_id TEXT DEFAULT '',
			target_nodes_json TEXT DEFAULT '',
			origin_node_id TEXT NOT NULL,
			origin_level INTEGER NOT NULL DEFAULT 0,
			received_from TEXT DEFAULT '',
			hops_json TEXT DEFAULT '[]',
			hlc_ts INTEGER NOT NULL,
			hlc_logical INTEGER NOT NULL,
			hlc_node TEXT NOT NULL,
			base_hlc TEXT DEFAULT '',
			before_json TEXT DEFAULT '',
			after_json TEXT DEFAULT '',
			changed_cols_json TEXT DEFAULT '[]',
			config_version INTEGER NOT NULL DEFAULT 0,
			created_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);`,
		`CREATE INDEX IF NOT EXISTS idx_sync_outbox_table ON _sync_outbox(table_name);`,
		`CREATE TABLE IF NOT EXISTS _sync_applied_events (
			event_id TEXT PRIMARY KEY,
			table_name TEXT NOT NULL,
			pk_value TEXT NOT NULL,
			origin_node_id TEXT NOT NULL,
			hlc TEXT NOT NULL,
			status TEXT NOT NULL DEFAULT 'APPLIED',
			applied_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);`,
		`CREATE TABLE IF NOT EXISTS _sync_row_meta (
			table_name TEXT NOT NULL,
			pk_value TEXT NOT NULL,
			last_hlc TEXT NOT NULL,
			last_origin_node TEXT NOT NULL,
			last_origin_level INTEGER NOT NULL DEFAULT 0,
			last_event_id TEXT NOT NULL,
			col_stamps_json TEXT DEFAULT '{}',
			updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (table_name, pk_value)
		);`,
		`CREATE TABLE IF NOT EXISTS _sync_checkpoints (
			peer_node_id TEXT NOT NULL,
			direction TEXT NOT NULL,
			last_seq_id INTEGER NOT NULL DEFAULT 0,
			updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (peer_node_id, direction)
		);`,
		`CREATE TABLE IF NOT EXISTS _sync_conflicts (
			conflict_id TEXT PRIMARY KEY,
			event_id TEXT NOT NULL,
			table_name TEXT NOT NULL,
			pk_column TEXT NOT NULL,
			pk_value TEXT NOT NULL,
			owner_node_id TEXT DEFAULT '',
			strategy TEXT NOT NULL,
			status TEXT NOT NULL,
			local_json TEXT DEFAULT '',
			remote_json TEXT DEFAULT '',
			merged_json TEXT DEFAULT '',
			local_hlc TEXT DEFAULT '',
			remote_hlc TEXT DEFAULT '',
			local_node TEXT DEFAULT '',
			remote_node TEXT DEFAULT '',
			remote_level INTEGER NOT NULL DEFAULT 0,
			resolution TEXT DEFAULT '',
			summary TEXT DEFAULT '',
			created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			resolved_at DATETIME
		);`,
		`CREATE TABLE IF NOT EXISTS _sync_dlq (
			dlq_id TEXT PRIMARY KEY,
			event_id TEXT NOT NULL,
			table_name TEXT NOT NULL,
			pk_value TEXT NOT NULL,
			payload_json TEXT NOT NULL,
			error_msg TEXT NOT NULL,
			retry_count INTEGER NOT NULL DEFAULT 0,
			status TEXT NOT NULL DEFAULT 'PENDING',
			created_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);`,
		`CREATE TABLE IF NOT EXISTS _sync_config_store (
			config_key TEXT PRIMARY KEY,
			version INTEGER NOT NULL DEFAULT 0,
			payload_json TEXT NOT NULL,
			updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);`,
	}

	for _, stmt := range stmts {
		if _, err := a.db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("init sqlite system table: %w", err)
		}
	}
	return nil
}

func (a *SQLiteAdapter) ExecDDL(ctx context.Context, ddl string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, err := a.db.ExecContext(ctx, ddl)
	return err
}

func (a *SQLiteAdapter) ListTables(ctx context.Context) ([]string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	rows, err := a.db.QueryContext(ctx, `SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE '_sync_%' AND name NOT LIKE 'sqlite_%' ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		tables = append(tables, name)
	}
	return tables, rows.Err()
}

func (a *SQLiteAdapter) GetTableColumns(ctx context.Context, tableName string) ([]string, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.getTableColumnsLocked(ctx, tableName)
}

func (a *SQLiteAdapter) getTableColumnsLocked(ctx context.Context, tableName string) ([]string, error) {
	rows, err := a.db.QueryContext(ctx, fmt.Sprintf(`PRAGMA table_info("%s")`, tableName))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var cols []string
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			return nil, err
		}
		cols = append(cols, name)
	}
	return cols, rows.Err()
}

func (a *SQLiteAdapter) EnsureTriggers(ctx context.Context, rule *rules.SyncRule) error {
	if err := ValidateIdentifier(rule.TableName); err != nil {
		return err
	}
	if err := ValidateIdentifier(rule.PrimaryKey); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()

	cols, err := a.getTableColumnsLocked(ctx, rule.TableName)
	if err != nil {
		return err
	}
	if len(cols) == 0 {
		return fmt.Errorf("table %q does not exist", rule.TableName)
	}

	buildJSONExpr := func(prefix string) string {
		parts := make([]string, 0, len(cols)*2)
		for _, c := range cols {
			parts = append(parts, fmt.Sprintf("'%s', %s.\"%s\"", c, prefix, c))
		}
		return fmt.Sprintf("json_object(%s)", strings.Join(parts, ", "))
	}

	newExpr := buildJSONExpr("NEW")
	oldExpr := buildJSONExpr("OLD")
	tbl := rule.TableName
	pk := rule.PrimaryKey

	ddls := []string{
		fmt.Sprintf(`DROP TRIGGER IF EXISTS _sync_trg_%s_ai`, tbl),
		fmt.Sprintf(`DROP TRIGGER IF EXISTS _sync_trg_%s_au`, tbl),
		fmt.Sprintf(`DROP TRIGGER IF EXISTS _sync_trg_%s_ad`, tbl),
		fmt.Sprintf(`CREATE TRIGGER _sync_trg_%s_ai AFTER INSERT ON "%s"
			WHEN (SELECT applying FROM _sync_session_guard WHERE id = 1) = 0
			BEGIN
				INSERT INTO _sync_raw_capture(table_name, op, pk_value, before_json, after_json)
				VALUES ('%s', 'INSERT', CAST(NEW."%s" AS TEXT), '', %s);
			END;`, tbl, tbl, tbl, pk, newExpr),
		fmt.Sprintf(`CREATE TRIGGER _sync_trg_%s_au AFTER UPDATE ON "%s"
			WHEN (SELECT applying FROM _sync_session_guard WHERE id = 1) = 0
			BEGIN
				INSERT INTO _sync_raw_capture(table_name, op, pk_value, before_json, after_json)
				VALUES ('%s', 'UPDATE', CAST(NEW."%s" AS TEXT), %s, %s);
			END;`, tbl, tbl, tbl, pk, oldExpr, newExpr),
		fmt.Sprintf(`CREATE TRIGGER _sync_trg_%s_ad AFTER DELETE ON "%s"
			WHEN (SELECT applying FROM _sync_session_guard WHERE id = 1) = 0
			BEGIN
				INSERT INTO _sync_raw_capture(table_name, op, pk_value, before_json, after_json)
				VALUES ('%s', 'DELETE', CAST(OLD."%s" AS TEXT), %s, '');
			END;`, tbl, tbl, tbl, pk, oldExpr),
	}

	for _, ddl := range ddls {
		if _, err := a.db.ExecContext(ctx, ddl); err != nil {
			return fmt.Errorf("ensure trigger on %s: %w", tbl, err)
		}
	}
	return nil
}

func (a *SQLiteAdapter) DropTriggers(ctx context.Context, tableName string) error {
	if err := ValidateIdentifier(tableName); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, suffix := range []string{"ai", "au", "ad"} {
		if _, err := a.db.ExecContext(ctx, fmt.Sprintf(`DROP TRIGGER IF EXISTS _sync_trg_%s_%s`, tableName, suffix)); err != nil {
			return err
		}
	}
	return nil
}

func (a *SQLiteAdapter) FetchRawChanges(ctx context.Context, afterID int64, limit int) ([]model.RawChange, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if limit <= 0 {
		limit = 200
	}
	rows, err := a.db.QueryContext(ctx, `
		SELECT raw_id, table_name, op, pk_value, COALESCE(before_json,''), COALESCE(after_json,''), captured_at
		FROM _sync_raw_capture WHERE raw_id > ? ORDER BY raw_id ASC LIMIT ?`, afterID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []model.RawChange
	for rows.Next() {
		var rc model.RawChange
		var beforeStr, afterStr string
		var ts sql.NullTime
		if err := rows.Scan(&rc.RawID, &rc.TableName, &rc.Op, &rc.PKValue, &beforeStr, &afterStr, &ts); err != nil {
			return nil, err
		}
		rc.BeforeData = unmarshalMap(beforeStr)
		rc.AfterData = unmarshalMap(afterStr)
		if ts.Valid {
			rc.CapturedAt = ts.Time
		} else {
			rc.CapturedAt = time.Now()
		}
		out = append(out, rc)
	}
	return out, rows.Err()
}

func (a *SQLiteAdapter) DeleteRawChangesUpTo(ctx context.Context, maxID int64) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, err := a.db.ExecContext(ctx, `DELETE FROM _sync_raw_capture WHERE raw_id <= ?`, maxID)
	return err
}

func scanDynamicRows(rows *sql.Rows) ([]map[string]any, error) {
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var result []map[string]any
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		m := make(map[string]any, len(cols))
		for i, c := range cols {
			v := vals[i]
			switch x := v.(type) {
			case []byte:
				m[c] = string(x)
			case time.Time:
				m[c] = x.Format("2006-01-02 15:04:05")
			default:
				m[c] = v
			}
		}
		result = append(result, m)
	}
	return result, rows.Err()
}

func (a *SQLiteAdapter) QueryRows(ctx context.Context, tableName string, pkCol string, afterPK string, limit int) ([]map[string]any, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	if err := ValidateIdentifier(pkCol); err != nil {
		return nil, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if limit <= 0 {
		limit = 500
	}
	var (
		rows *sql.Rows
		err  error
	)
	if afterPK != "" {
		rows, err = a.db.QueryContext(ctx,
			fmt.Sprintf(`SELECT * FROM "%s" WHERE CAST("%s" AS TEXT) > ? ORDER BY CAST("%s" AS TEXT) ASC LIMIT ?`, tableName, pkCol, pkCol),
			afterPK, limit)
	} else {
		rows, err = a.db.QueryContext(ctx,
			fmt.Sprintf(`SELECT * FROM "%s" ORDER BY CAST("%s" AS TEXT) ASC LIMIT ?`, tableName, pkCol),
			limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanDynamicRows(rows)
}

func (a *SQLiteAdapter) GetRowByPK(ctx context.Context, tableName string, pkCol string, pkVal string) (map[string]any, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	if err := ValidateIdentifier(pkCol); err != nil {
		return nil, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	rows, err := a.db.QueryContext(ctx, fmt.Sprintf(`SELECT * FROM "%s" WHERE CAST("%s" AS TEXT) = ? LIMIT 1`, tableName, pkCol), pkVal)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	list, err := scanDynamicRows(rows)
	if err != nil || len(list) == 0 {
		return nil, err
	}
	return list[0], nil
}

func (a *SQLiteAdapter) DirectUpsertRow(ctx context.Context, tableName string, pkCol string, row map[string]any) error {
	if err := ValidateIdentifier(tableName); err != nil {
		return err
	}
	if err := ValidateIdentifier(pkCol); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.upsertRowExec(ctx, a.db, tableName, pkCol, row)
}

func (a *SQLiteAdapter) DirectDeleteRow(ctx context.Context, tableName string, pkCol string, pkVal string) error {
	if err := ValidateIdentifier(tableName); err != nil {
		return err
	}
	if err := ValidateIdentifier(pkCol); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	_, err := a.db.ExecContext(ctx, fmt.Sprintf(`DELETE FROM "%s" WHERE CAST("%s" AS TEXT) = ?`, tableName, pkCol), pkVal)
	return err
}

type sqlExecer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func (a *SQLiteAdapter) upsertRowExec(ctx context.Context, exec sqlExecer, tableName, pkCol string, row map[string]any) error {
	if len(row) == 0 {
		return errors.New("cannot upsert empty row")
	}
	cols := make([]string, 0, len(row))
	for c := range row {
		if err := ValidateIdentifier(c); err != nil {
			return err
		}
		cols = append(cols, c)
	}
	sort.Strings(cols)

	quotedCols := make([]string, len(cols))
	placeholders := make([]string, len(cols))
	updates := make([]string, 0, len(cols))
	args := make([]any, len(cols))
	for i, c := range cols {
		quotedCols[i] = fmt.Sprintf(`"%s"`, c)
		placeholders[i] = "?"
		args[i] = row[c]
		if c != pkCol {
			updates = append(updates, fmt.Sprintf(`"%s" = excluded."%s"`, c, c))
		}
	}

	var q string
	if len(updates) > 0 {
		q = fmt.Sprintf(`INSERT INTO "%s" (%s) VALUES (%s) ON CONFLICT("%s") DO UPDATE SET %s`,
			tableName, strings.Join(quotedCols, ", "), strings.Join(placeholders, ", "), pkCol, strings.Join(updates, ", "))
	} else {
		q = fmt.Sprintf(`INSERT OR IGNORE INTO "%s" (%s) VALUES (%s)`,
			tableName, strings.Join(quotedCols, ", "), strings.Join(placeholders, ", "))
	}
	_, err := exec.ExecContext(ctx, q, args...)
	return err
}

func (a *SQLiteAdapter) IsEventApplied(ctx context.Context, eventID string) (bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var dummy int
	err := a.db.QueryRowContext(ctx, `SELECT 1 FROM _sync_applied_events WHERE event_id = ?`, eventID).Scan(&dummy)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func (a *SQLiteAdapter) ApplyRemoteEventTx(ctx context.Context, evt model.SyncEvent, action string, finalData map[string]any, newMeta *conflict.RowMeta) (bool, error) {
	if err := ValidateIdentifier(evt.TableName); err != nil {
		return false, err
	}
	if err := ValidateIdentifier(evt.PKColumn); err != nil {
		return false, err
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()

	// Layer-2 Loop Prevention & Exactly-Once Idempotency Check inside the SAME transaction
	var exists int
	err = tx.QueryRowContext(ctx, `SELECT 1 FROM _sync_applied_events WHERE event_id = ?`, evt.EventID).Scan(&exists)
	if err == nil {
		_ = tx.Rollback()
		tx = nil
		return true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}

	// Layer-1 Loop Prevention: activate session guard so triggers ignore this remote apply
	if _, err := tx.ExecContext(ctx, `UPDATE _sync_session_guard SET applying = 1 WHERE id = 1`); err != nil {
		return false, err
	}

	if action == string(conflict.ActionApplyRemote) || action == string(conflict.ActionApplyMerged) {
		switch evt.Op {
		case model.OpDelete, model.OpRevokeDelete:
			if _, err := tx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM "%s" WHERE CAST("%s" AS TEXT) = ?`, evt.TableName, evt.PKColumn), evt.PKValue); err != nil {
				return false, err
			}
		default:
			if len(finalData) > 0 {
				if err := a.upsertRowExec(ctx, tx, evt.TableName, evt.PKColumn, finalData); err != nil {
					return false, err
				}
			}
		}
	}

	// Deactivate session guard before commit
	if _, err := tx.ExecContext(ctx, `UPDATE _sync_session_guard SET applying = 0 WHERE id = 1`); err != nil {
		return false, err
	}

	// Record idempotency entry
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO _sync_applied_events(event_id, table_name, pk_value, origin_node_id, hlc, status)
		VALUES (?, ?, ?, ?, ?, ?)`,
		evt.EventID, evt.TableName, evt.PKValue, evt.OriginNodeID, evt.HLC.String(), action); err != nil {
		return false, err
	}

	// Update sidecar row metadata (if provided)
	if newMeta != nil {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO _sync_row_meta(table_name, pk_value, last_hlc, last_origin_node, last_origin_level, last_event_id, col_stamps_json, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
			ON CONFLICT(table_name, pk_value) DO UPDATE SET
				last_hlc = excluded.last_hlc,
				last_origin_node = excluded.last_origin_node,
				last_origin_level = excluded.last_origin_level,
				last_event_id = excluded.last_event_id,
				col_stamps_json = excluded.col_stamps_json,
				updated_at = CURRENT_TIMESTAMP`,
			newMeta.TableName, newMeta.PKValue, newMeta.LastHLC.String(),
			newMeta.LastOriginNode, newMeta.LastOriginLevel, newMeta.LastEventID,
			marshalJSON(newMeta.ColStamps)); err != nil {
			return false, err
		}
	}

	if err := tx.Commit(); err != nil {
		return false, err
	}
	tx = nil
	return false, nil
}

func (a *SQLiteAdapter) MarkEventApplied(ctx context.Context, evt model.SyncEvent, status string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, err := a.db.ExecContext(ctx, `
		INSERT OR IGNORE INTO _sync_applied_events(event_id, table_name, pk_value, origin_node_id, hlc, status)
		VALUES (?, ?, ?, ?, ?, ?)`,
		evt.EventID, evt.TableName, evt.PKValue, evt.OriginNodeID, evt.HLC.String(), status)
	return err
}

func (a *SQLiteAdapter) GetRowMeta(ctx context.Context, tableName, pkVal string) (*conflict.RowMeta, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var lastHLC, originNode, eventID, colJSON string
	var originLevel int
	err := a.db.QueryRowContext(ctx, `
		SELECT last_hlc, last_origin_node, last_origin_level, last_event_id, COALESCE(col_stamps_json,'{}')
		FROM _sync_row_meta WHERE table_name = ? AND pk_value = ?`, tableName, pkVal).
		Scan(&lastHLC, &originNode, &originLevel, &eventID, &colJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	ts, _ := hlc.Parse(lastHLC)
	stamps := map[string]conflict.ColStamp{}
	_ = json.Unmarshal([]byte(colJSON), &stamps)
	return &conflict.RowMeta{
		TableName:       tableName,
		PKValue:         pkVal,
		LastHLC:         ts,
		LastOriginNode:  originNode,
		LastOriginLevel: originLevel,
		LastEventID:     eventID,
		ColStamps:       stamps,
	}, nil
}

func (a *SQLiteAdapter) UpsertRowMeta(ctx context.Context, meta *conflict.RowMeta) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, err := a.db.ExecContext(ctx, `
		INSERT INTO _sync_row_meta(table_name, pk_value, last_hlc, last_origin_node, last_origin_level, last_event_id, col_stamps_json, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
		ON CONFLICT(table_name, pk_value) DO UPDATE SET
			last_hlc = excluded.last_hlc,
			last_origin_node = excluded.last_origin_node,
			last_origin_level = excluded.last_origin_level,
			last_event_id = excluded.last_event_id,
			col_stamps_json = excluded.col_stamps_json,
			updated_at = CURRENT_TIMESTAMP`,
		meta.TableName, meta.PKValue, meta.LastHLC.String(),
		meta.LastOriginNode, meta.LastOriginLevel, meta.LastEventID,
		marshalJSON(meta.ColStamps))
	return err
}

func (a *SQLiteAdapter) AppendOutbox(ctx context.Context, evt *model.SyncEvent) (int64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	res, err := a.db.ExecContext(ctx, `
		INSERT OR IGNORE INTO _sync_outbox(
			event_id, table_name, op, pk_column, pk_value, owner_node_id, old_owner_node_id,
			target_nodes_json, origin_node_id, origin_level, received_from, hops_json,
			hlc_ts, hlc_logical, hlc_node, base_hlc, before_json, after_json, changed_cols_json, config_version
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		evt.EventID, evt.TableName, evt.Op, evt.PKColumn, evt.PKValue,
		evt.OwnerNodeID, evt.OldOwnerNodeID, marshalJSON(evt.TargetNodes),
		evt.OriginNodeID, evt.OriginLevel, evt.ReceivedFrom, marshalJSON(evt.Hops),
		evt.HLC.PhysicalMS, evt.HLC.Logical, evt.HLC.NodeID, evt.BaseHLC.String(),
		marshalJSON(evt.BeforeData), marshalJSON(evt.AfterData), marshalJSON(evt.ChangedCols), evt.ConfigVersion)
	if err != nil {
		return 0, err
	}
	id, _ := res.LastInsertId()
	evt.SeqID = id
	return id, nil
}

func scanOutboxRows(rows *sql.Rows) ([]model.SyncEvent, error) {
	var out []model.SyncEvent
	for rows.Next() {
		var e model.SyncEvent
		var targetJSON, hopsJSON, baseHLCStr, beforeJSON, afterJSON, changedJSON string
		var createdAt sql.NullTime
		if err := rows.Scan(
			&e.SeqID, &e.EventID, &e.TableName, &e.Op, &e.PKColumn, &e.PKValue,
			&e.OwnerNodeID, &e.OldOwnerNodeID, &targetJSON,
			&e.OriginNodeID, &e.OriginLevel, &e.ReceivedFrom, &hopsJSON,
			&e.HLC.PhysicalMS, &e.HLC.Logical, &e.HLC.NodeID, &baseHLCStr,
			&beforeJSON, &afterJSON, &changedJSON, &e.ConfigVersion, &createdAt,
		); err != nil {
			return nil, err
		}
		e.TargetNodes = unmarshalStrings(targetJSON)
		e.Hops = unmarshalStrings(hopsJSON)
		e.BaseHLC, _ = hlc.Parse(baseHLCStr)
		e.BeforeData = unmarshalMap(beforeJSON)
		e.AfterData = unmarshalMap(afterJSON)
		e.ChangedCols = unmarshalStrings(changedJSON)
		if createdAt.Valid {
			e.CreatedAt = createdAt.Time
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (a *SQLiteAdapter) FetchOutboxAfter(ctx context.Context, afterSeq int64, limit int) ([]model.SyncEvent, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if limit <= 0 {
		limit = 200
	}
	rows, err := a.db.QueryContext(ctx, `
		SELECT seq_id, event_id, table_name, op, pk_column, pk_value,
		       owner_node_id, old_owner_node_id, target_nodes_json,
		       origin_node_id, origin_level, received_from, hops_json,
		       hlc_ts, hlc_logical, hlc_node, base_hlc,
		       before_json, after_json, changed_cols_json, config_version, created_at
		FROM _sync_outbox WHERE seq_id > ? ORDER BY seq_id ASC LIMIT ?`, afterSeq, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanOutboxRows(rows)
}

func (a *SQLiteAdapter) FetchRecentOutbox(ctx context.Context, limit int) ([]model.SyncEvent, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if limit <= 0 {
		limit = 100
	}
	rows, err := a.db.QueryContext(ctx, `
		SELECT seq_id, event_id, table_name, op, pk_column, pk_value,
		       owner_node_id, old_owner_node_id, target_nodes_json,
		       origin_node_id, origin_level, received_from, hops_json,
		       hlc_ts, hlc_logical, hlc_node, base_hlc,
		       before_json, after_json, changed_cols_json, config_version, created_at
		FROM _sync_outbox ORDER BY seq_id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanOutboxRows(rows)
}

func (a *SQLiteAdapter) MaxOutboxSeq(ctx context.Context) (int64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var seq sql.NullInt64
	if err := a.db.QueryRowContext(ctx, `SELECT MAX(seq_id) FROM _sync_outbox`).Scan(&seq); err != nil {
		return 0, err
	}
	return seq.Int64, nil
}

func (a *SQLiteAdapter) CountAppliedEvents(ctx context.Context) (int64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var cnt int64
	err := a.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM _sync_applied_events`).Scan(&cnt)
	return cnt, err
}

func (a *SQLiteAdapter) GetCheckpoint(ctx context.Context, peerID, direction string) (int64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var seq int64
	err := a.db.QueryRowContext(ctx, `SELECT last_seq_id FROM _sync_checkpoints WHERE peer_node_id = ? AND direction = ?`, peerID, direction).Scan(&seq)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return seq, err
}

func (a *SQLiteAdapter) SetCheckpoint(ctx context.Context, peerID, direction string, seq int64) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, err := a.db.ExecContext(ctx, `
		INSERT INTO _sync_checkpoints(peer_node_id, direction, last_seq_id, updated_at)
		VALUES (?, ?, ?, CURRENT_TIMESTAMP)
		ON CONFLICT(peer_node_id, direction) DO UPDATE SET last_seq_id = excluded.last_seq_id, updated_at = CURRENT_TIMESTAMP`,
		peerID, direction, seq)
	return err
}

func (a *SQLiteAdapter) SaveConflict(ctx context.Context, rec model.ConflictRecord) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, err := a.db.ExecContext(ctx, `
		INSERT OR REPLACE INTO _sync_conflicts(
			conflict_id, event_id, table_name, pk_column, pk_value, owner_node_id, strategy, status,
			local_json, remote_json, merged_json, local_hlc, remote_hlc, local_node, remote_node, remote_level,
			resolution, summary, created_at, resolved_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		rec.ConflictID, rec.EventID, rec.TableName, rec.PKColumn, rec.PKValue, rec.OwnerNodeID,
		string(rec.Strategy), rec.Status,
		marshalJSON(rec.LocalData), marshalJSON(rec.RemoteData), marshalJSON(rec.MergedData),
		rec.LocalHLC, rec.RemoteHLC, rec.LocalNode, rec.RemoteNode, rec.RemoteLevel,
		rec.Resolution, rec.Summary, rec.CreatedAt, rec.ResolvedAt)
	return err
}

func scanConflictRows(rows *sql.Rows) ([]model.ConflictRecord, error) {
	var out []model.ConflictRecord
	for rows.Next() {
		var rec model.ConflictRecord
		var strat, localJSON, remoteJSON, mergedJSON string
		var createdAt sql.NullTime
		var resolvedAt sql.NullTime
		if err := rows.Scan(
			&rec.ConflictID, &rec.EventID, &rec.TableName, &rec.PKColumn, &rec.PKValue, &rec.OwnerNodeID,
			&strat, &rec.Status, &localJSON, &remoteJSON, &mergedJSON,
			&rec.LocalHLC, &rec.RemoteHLC, &rec.LocalNode, &rec.RemoteNode, &rec.RemoteLevel,
			&rec.Resolution, &rec.Summary, &createdAt, &resolvedAt,
		); err != nil {
			return nil, err
		}
		rec.Strategy = rules.ConflictStrategy(strat)
		rec.LocalData = unmarshalMap(localJSON)
		rec.RemoteData = unmarshalMap(remoteJSON)
		rec.MergedData = unmarshalMap(mergedJSON)
		if createdAt.Valid {
			rec.CreatedAt = createdAt.Time
		}
		if resolvedAt.Valid {
			t := resolvedAt.Time
			rec.ResolvedAt = &t
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

func (a *SQLiteAdapter) ListConflicts(ctx context.Context, status string, limit int) ([]model.ConflictRecord, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if limit <= 0 {
		limit = 100
	}
	var (
		rows *sql.Rows
		err  error
	)
	if status != "" && status != "ALL" {
		rows, err = a.db.QueryContext(ctx, `
			SELECT conflict_id, event_id, table_name, pk_column, pk_value, owner_node_id, strategy, status,
			       local_json, remote_json, merged_json, local_hlc, remote_hlc, local_node, remote_node, remote_level,
			       resolution, summary, created_at, resolved_at
			FROM _sync_conflicts WHERE status = ? ORDER BY created_at DESC LIMIT ?`, status, limit)
	} else {
		rows, err = a.db.QueryContext(ctx, `
			SELECT conflict_id, event_id, table_name, pk_column, pk_value, owner_node_id, strategy, status,
			       local_json, remote_json, merged_json, local_hlc, remote_hlc, local_node, remote_node, remote_level,
			       resolution, summary, created_at, resolved_at
			FROM _sync_conflicts ORDER BY created_at DESC LIMIT ?`, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanConflictRows(rows)
}

func (a *SQLiteAdapter) GetConflict(ctx context.Context, conflictID string) (*model.ConflictRecord, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	rows, err := a.db.QueryContext(ctx, `
		SELECT conflict_id, event_id, table_name, pk_column, pk_value, owner_node_id, strategy, status,
		       local_json, remote_json, merged_json, local_hlc, remote_hlc, local_node, remote_node, remote_level,
		       resolution, summary, created_at, resolved_at
		FROM _sync_conflicts WHERE conflict_id = ? LIMIT 1`, conflictID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	list, err := scanConflictRows(rows)
	if err != nil || len(list) == 0 {
		return nil, err
	}
	return &list[0], nil
}

func (a *SQLiteAdapter) UpdateConflictResolution(ctx context.Context, conflictID, status, resolution string, mergedData map[string]any) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, err := a.db.ExecContext(ctx, `
		UPDATE _sync_conflicts SET status = ?, resolution = ?, merged_json = ?, resolved_at = CURRENT_TIMESTAMP
		WHERE conflict_id = ?`, status, resolution, marshalJSON(mergedData), conflictID)
	return err
}

func (a *SQLiteAdapter) CountPendingConflicts(ctx context.Context) (int64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var cnt int64
	err := a.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM _sync_conflicts WHERE status = 'PENDING'`).Scan(&cnt)
	return cnt, err
}

func (a *SQLiteAdapter) SaveDLQ(ctx context.Context, rec model.DLQRecord) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, err := a.db.ExecContext(ctx, `
		INSERT OR REPLACE INTO _sync_dlq(dlq_id, event_id, table_name, pk_value, payload_json, error_msg, retry_count, status, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		rec.DLQID, rec.EventID, rec.TableName, rec.PKValue, marshalJSON(rec.Payload), rec.ErrorMsg, rec.RetryCount, rec.Status, rec.CreatedAt)
	return err
}

func scanDLQRows(rows *sql.Rows) ([]model.DLQRecord, error) {
	var out []model.DLQRecord
	for rows.Next() {
		var rec model.DLQRecord
		var payloadJSON string
		var createdAt sql.NullTime
		if err := rows.Scan(&rec.DLQID, &rec.EventID, &rec.TableName, &rec.PKValue, &payloadJSON, &rec.ErrorMsg, &rec.RetryCount, &rec.Status, &createdAt); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(payloadJSON), &rec.Payload)
		if createdAt.Valid {
			rec.CreatedAt = createdAt.Time
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

func (a *SQLiteAdapter) ListDLQ(ctx context.Context, status string, limit int) ([]model.DLQRecord, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if limit <= 0 {
		limit = 100
	}
	var (
		rows *sql.Rows
		err  error
	)
	if status != "" && status != "ALL" {
		rows, err = a.db.QueryContext(ctx, `SELECT dlq_id, event_id, table_name, pk_value, payload_json, error_msg, retry_count, status, created_at FROM _sync_dlq WHERE status = ? ORDER BY created_at DESC LIMIT ?`, status, limit)
	} else {
		rows, err = a.db.QueryContext(ctx, `SELECT dlq_id, event_id, table_name, pk_value, payload_json, error_msg, retry_count, status, created_at FROM _sync_dlq ORDER BY created_at DESC LIMIT ?`, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanDLQRows(rows)
}

func (a *SQLiteAdapter) GetDLQ(ctx context.Context, dlqID string) (*model.DLQRecord, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	rows, err := a.db.QueryContext(ctx, `SELECT dlq_id, event_id, table_name, pk_value, payload_json, error_msg, retry_count, status, created_at FROM _sync_dlq WHERE dlq_id = ? LIMIT 1`, dlqID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	list, err := scanDLQRows(rows)
	if err != nil || len(list) == 0 {
		return nil, err
	}
	return &list[0], nil
}

func (a *SQLiteAdapter) UpdateDLQStatus(ctx context.Context, dlqID, status string, retryCount int, errMsg string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, err := a.db.ExecContext(ctx, `UPDATE _sync_dlq SET status = ?, retry_count = ?, error_msg = ? WHERE dlq_id = ?`, status, retryCount, errMsg, dlqID)
	return err
}

func (a *SQLiteAdapter) CountPendingDLQ(ctx context.Context) (int64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var cnt int64
	err := a.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM _sync_dlq WHERE status = 'PENDING'`).Scan(&cnt)
	return cnt, err
}

func (a *SQLiteAdapter) SaveConfig(ctx context.Context, key string, version int64, payload []byte) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, err := a.db.ExecContext(ctx, `
		INSERT INTO _sync_config_store(config_key, version, payload_json, updated_at)
		VALUES (?, ?, ?, CURRENT_TIMESTAMP)
		ON CONFLICT(config_key) DO UPDATE SET version = excluded.version, payload_json = excluded.payload_json, updated_at = CURRENT_TIMESTAMP`,
		key, version, string(payload))
	return err
}

func (a *SQLiteAdapter) LoadConfig(ctx context.Context, key string) (int64, []byte, bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var version int64
	var payload string
	err := a.db.QueryRowContext(ctx, `SELECT version, payload_json FROM _sync_config_store WHERE config_key = ?`, key).Scan(&version, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil, false, nil
	}
	if err != nil {
		return 0, nil, false, err
	}
	return version, []byte(payload), true, nil
}
