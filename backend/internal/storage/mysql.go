package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"

	_ "github.com/go-sql-driver/mysql"
)

// MySQLAdapter implements DBAdapter for production MySQL 5.7.8+ / 8.0+ databases.
// Loop suppression uses connection-scoped session variables (@treesync_applying = 1)
// AND writes a marker row into _sync_tx_marker for MySQL Binlog CDC compatibility.
type MySQLAdapter struct {
	db *sql.DB
}

// NewMySQLAdapter opens a MySQL connection pool.
func NewMySQLAdapter(dsn string) (*MySQLAdapter, error) {
	if !strings.Contains(dsn, "parseTime=") {
		if strings.Contains(dsn, "?") {
			dsn += "&parseTime=true&charset=utf8mb4"
		} else {
			dsn += "?parseTime=true&charset=utf8mb4"
		}
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("open mysql: %w", err)
	}
	db.SetMaxOpenConns(20)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(5 * time.Minute)
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping mysql: %w", err)
	}
	return &MySQLAdapter{db: db}, nil
}

func (a *MySQLAdapter) DriverName() string { return "mysql" }
func (a *MySQLAdapter) Close() error       { return a.db.Close() }

// DB exposes the underlying *sql.DB for advanced adapters (e.g., MySQL Binlog metadata queries).
func (a *MySQLAdapter) DB() *sql.DB { return a.db }

func (a *MySQLAdapter) InitSystemTables(ctx context.Context) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS _sync_tx_marker (
			id TINYINT PRIMARY KEY,
			last_event_id VARCHAR(128) NOT NULL DEFAULT '',
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;`,
		`INSERT IGNORE INTO _sync_tx_marker (id, last_event_id) VALUES (1, '');`,
		`CREATE TABLE IF NOT EXISTS _sync_raw_capture (
			raw_id BIGINT AUTO_INCREMENT PRIMARY KEY,
			table_name VARCHAR(128) NOT NULL,
			op VARCHAR(16) NOT NULL,
			pk_value VARCHAR(255) NOT NULL,
			before_json LONGTEXT,
			after_json LONGTEXT,
			captured_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			INDEX idx_raw_table (table_name)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;`,
		`CREATE TABLE IF NOT EXISTS _sync_outbox (
			seq_id BIGINT AUTO_INCREMENT PRIMARY KEY,
			event_id VARCHAR(128) NOT NULL UNIQUE,
			table_name VARCHAR(128) NOT NULL,
			op VARCHAR(32) NOT NULL,
			pk_column VARCHAR(128) NOT NULL,
			pk_value VARCHAR(255) NOT NULL,
			owner_node_id VARCHAR(128) DEFAULT '',
			old_owner_node_id VARCHAR(128) DEFAULT '',
			target_nodes_json TEXT,
			origin_node_id VARCHAR(128) NOT NULL,
			origin_level INT NOT NULL DEFAULT 0,
			received_from VARCHAR(128) DEFAULT '',
			hops_json TEXT,
			hlc_ts BIGINT NOT NULL,
			hlc_logical INT UNSIGNED NOT NULL,
			hlc_node VARCHAR(128) NOT NULL,
			base_hlc VARCHAR(191) DEFAULT '',
			before_json LONGTEXT,
			after_json LONGTEXT,
			changed_cols_json TEXT,
			config_version BIGINT NOT NULL DEFAULT 0,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			INDEX idx_outbox_table (table_name)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;`,
		`CREATE TABLE IF NOT EXISTS _sync_applied_events (
			event_id VARCHAR(128) PRIMARY KEY,
			table_name VARCHAR(128) NOT NULL,
			pk_value VARCHAR(255) NOT NULL,
			origin_node_id VARCHAR(128) NOT NULL,
			hlc VARCHAR(191) NOT NULL,
			status VARCHAR(32) NOT NULL DEFAULT 'APPLIED',
			applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;`,
		`CREATE TABLE IF NOT EXISTS _sync_row_meta (
			table_name VARCHAR(128) NOT NULL,
			pk_value VARCHAR(255) NOT NULL,
			last_hlc VARCHAR(191) NOT NULL,
			last_origin_node VARCHAR(128) NOT NULL,
			last_origin_level INT NOT NULL DEFAULT 0,
			last_event_id VARCHAR(128) NOT NULL,
			col_stamps_json LONGTEXT,
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
			PRIMARY KEY (table_name, pk_value)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;`,
		`CREATE TABLE IF NOT EXISTS _sync_checkpoints (
			peer_node_id VARCHAR(128) NOT NULL,
			direction VARCHAR(32) NOT NULL,
			last_seq_id BIGINT NOT NULL DEFAULT 0,
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
			PRIMARY KEY (peer_node_id, direction)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;`,
		`CREATE TABLE IF NOT EXISTS _sync_conflicts (
			conflict_id VARCHAR(128) PRIMARY KEY,
			event_id VARCHAR(128) NOT NULL,
			table_name VARCHAR(128) NOT NULL,
			pk_column VARCHAR(128) NOT NULL,
			pk_value VARCHAR(255) NOT NULL,
			owner_node_id VARCHAR(128) DEFAULT '',
			strategy VARCHAR(64) NOT NULL,
			status VARCHAR(32) NOT NULL,
			local_json LONGTEXT,
			remote_json LONGTEXT,
			merged_json LONGTEXT,
			local_hlc VARCHAR(191) DEFAULT '',
			remote_hlc VARCHAR(191) DEFAULT '',
			local_node VARCHAR(128) DEFAULT '',
			remote_node VARCHAR(128) DEFAULT '',
			remote_level INT NOT NULL DEFAULT 0,
			resolution VARCHAR(64) DEFAULT '',
			summary TEXT,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			resolved_at TIMESTAMP NULL
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;`,
		`CREATE TABLE IF NOT EXISTS _sync_dlq (
			dlq_id VARCHAR(128) PRIMARY KEY,
			event_id VARCHAR(128) NOT NULL,
			table_name VARCHAR(128) NOT NULL,
			pk_value VARCHAR(255) NOT NULL,
			payload_json LONGTEXT NOT NULL,
			error_msg TEXT NOT NULL,
			retry_count INT NOT NULL DEFAULT 0,
			status VARCHAR(32) NOT NULL DEFAULT 'PENDING',
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;`,
		`CREATE TABLE IF NOT EXISTS _sync_config_store (
			config_key VARCHAR(128) PRIMARY KEY,
			version BIGINT NOT NULL DEFAULT 0,
			payload_json LONGTEXT NOT NULL,
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;`,
	}

	for _, stmt := range stmts {
		if _, err := a.db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("init mysql system table: %w", err)
		}
	}
	return nil
}

func (a *MySQLAdapter) ExecDDL(ctx context.Context, ddl string) error {
	_, err := a.db.ExecContext(ctx, ddl)
	return err
}

func (a *MySQLAdapter) ListTables(ctx context.Context) ([]string, error) {
	rows, err := a.db.QueryContext(ctx, `
		SELECT TABLE_NAME FROM information_schema.TABLES
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_TYPE = 'BASE TABLE' AND TABLE_NAME NOT LIKE '\_sync\_%'
		ORDER BY TABLE_NAME`)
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

func (a *MySQLAdapter) GetTableColumns(ctx context.Context, tableName string) ([]string, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	rows, err := a.db.QueryContext(ctx, `
		SELECT COLUMN_NAME FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?
		ORDER BY ORDINAL_POSITION`, tableName)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var cols []string
	for rows.Next() {
		var c string
		if err := rows.Scan(&c); err != nil {
			return nil, err
		}
		cols = append(cols, c)
	}
	return cols, rows.Err()
}

// BuildMySQLTriggerDDLs generates MySQL 5.7/8.0 loop-guarded AFTER INSERT/UPDATE/DELETE triggers.
// Exported for unit verification and DBA preview in the console.
func BuildMySQLTriggerDDLs(tableName, pkCol string, cols []string) []string {
	buildJSON := func(prefix string) string {
		parts := make([]string, 0, len(cols)*2)
		for _, c := range cols {
			parts = append(parts, fmt.Sprintf("'%s', %s.`%s`", c, prefix, c))
		}
		return fmt.Sprintf("JSON_OBJECT(%s)", strings.Join(parts, ", "))
	}
	newExpr := buildJSON("NEW")
	oldExpr := buildJSON("OLD")

	return []string{
		fmt.Sprintf("DROP TRIGGER IF EXISTS `_sync_trg_%s_ai`", tableName),
		fmt.Sprintf("DROP TRIGGER IF EXISTS `_sync_trg_%s_au`", tableName),
		fmt.Sprintf("DROP TRIGGER IF EXISTS `_sync_trg_%s_ad`", tableName),
		fmt.Sprintf(`CREATE TRIGGER `+"`_sync_trg_%s_ai`"+` AFTER INSERT ON `+"`%s`"+` FOR EACH ROW
BEGIN
	IF @treesync_applying IS NULL THEN
		INSERT INTO _sync_raw_capture(table_name, op, pk_value, before_json, after_json)
		VALUES ('%s', 'INSERT', CAST(NEW.`+"`%s`"+` AS CHAR), '', %s);
	END IF;
END`, tableName, tableName, tableName, pkCol, newExpr),
		fmt.Sprintf(`CREATE TRIGGER `+"`_sync_trg_%s_au`"+` AFTER UPDATE ON `+"`%s`"+` FOR EACH ROW
BEGIN
	IF @treesync_applying IS NULL THEN
		INSERT INTO _sync_raw_capture(table_name, op, pk_value, before_json, after_json)
		VALUES ('%s', 'UPDATE', CAST(NEW.`+"`%s`"+` AS CHAR), %s, %s);
	END IF;
END`, tableName, tableName, tableName, pkCol, oldExpr, newExpr),
		fmt.Sprintf(`CREATE TRIGGER `+"`_sync_trg_%s_ad`"+` AFTER DELETE ON `+"`%s`"+` FOR EACH ROW
BEGIN
	IF @treesync_applying IS NULL THEN
		INSERT INTO _sync_raw_capture(table_name, op, pk_value, before_json, after_json)
		VALUES ('%s', 'DELETE', CAST(OLD.`+"`%s`"+` AS CHAR), %s, '');
	END IF;
END`, tableName, tableName, tableName, pkCol, oldExpr),
	}
}

func (a *MySQLAdapter) EnsureTriggers(ctx context.Context, rule *rules.SyncRule) error {
	if err := ValidateIdentifier(rule.TableName); err != nil {
		return err
	}
	if err := ValidateIdentifier(rule.PrimaryKey); err != nil {
		return err
	}
	cols, err := a.GetTableColumns(ctx, rule.TableName)
	if err != nil {
		return err
	}
	if len(cols) == 0 {
		return fmt.Errorf("mysql table %q not found", rule.TableName)
	}
	for _, ddl := range BuildMySQLTriggerDDLs(rule.TableName, rule.PrimaryKey, cols) {
		if _, err := a.db.ExecContext(ctx, ddl); err != nil {
			return fmt.Errorf("ensure mysql trigger on %s: %w", rule.TableName, err)
		}
	}
	return nil
}

func (a *MySQLAdapter) DropTriggers(ctx context.Context, tableName string) error {
	if err := ValidateIdentifier(tableName); err != nil {
		return err
	}
	for _, suffix := range []string{"ai", "au", "ad"} {
		if _, err := a.db.ExecContext(ctx, fmt.Sprintf("DROP TRIGGER IF EXISTS `_sync_trg_%s_%s`", tableName, suffix)); err != nil {
			return err
		}
	}
	return nil
}

func (a *MySQLAdapter) FetchRawChanges(ctx context.Context, afterID int64, limit int) ([]model.RawChange, error) {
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

func (a *MySQLAdapter) DeleteRawChangesUpTo(ctx context.Context, maxID int64) error {
	_, err := a.db.ExecContext(ctx, `DELETE FROM _sync_raw_capture WHERE raw_id <= ?`, maxID)
	return err
}

func (a *MySQLAdapter) QueryRows(ctx context.Context, tableName string, pkCol string, afterPK string, limit int) ([]map[string]any, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	if err := ValidateIdentifier(pkCol); err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 500
	}
	var (
		rows *sql.Rows
		err  error
	)
	if afterPK != "" {
		rows, err = a.db.QueryContext(ctx,
			fmt.Sprintf("SELECT * FROM `%s` WHERE CAST(`%s` AS CHAR) > ? ORDER BY CAST(`%s` AS CHAR) ASC LIMIT ?", tableName, pkCol, pkCol),
			afterPK, limit)
	} else {
		rows, err = a.db.QueryContext(ctx,
			fmt.Sprintf("SELECT * FROM `%s` ORDER BY CAST(`%s` AS CHAR) ASC LIMIT ?", tableName, pkCol),
			limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanDynamicRows(rows)
}

func (a *MySQLAdapter) GetRowByPK(ctx context.Context, tableName string, pkCol string, pkVal string) (map[string]any, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	if err := ValidateIdentifier(pkCol); err != nil {
		return nil, err
	}
	rows, err := a.db.QueryContext(ctx, fmt.Sprintf("SELECT * FROM `%s` WHERE CAST(`%s` AS CHAR) = ? LIMIT 1", tableName, pkCol), pkVal)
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

func (a *MySQLAdapter) upsertRowExec(ctx context.Context, exec sqlExecer, tableName, pkCol string, row map[string]any) error {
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
		quotedCols[i] = fmt.Sprintf("`%s`", c)
		placeholders[i] = "?"
		args[i] = row[c]
		if c != pkCol {
			updates = append(updates, fmt.Sprintf("`%s` = VALUES(`%s`)", c, c))
		}
	}

	var q string
	if len(updates) > 0 {
		q = fmt.Sprintf("INSERT INTO `%s` (%s) VALUES (%s) ON DUPLICATE KEY UPDATE %s",
			tableName, strings.Join(quotedCols, ", "), strings.Join(placeholders, ", "), strings.Join(updates, ", "))
	} else {
		q = fmt.Sprintf("INSERT IGNORE INTO `%s` (%s) VALUES (%s)",
			tableName, strings.Join(quotedCols, ", "), strings.Join(placeholders, ", "))
	}
	_, err := exec.ExecContext(ctx, q, args...)
	return err
}

func (a *MySQLAdapter) DirectUpsertRow(ctx context.Context, tableName string, pkCol string, row map[string]any) error {
	if err := ValidateIdentifier(tableName); err != nil {
		return err
	}
	if err := ValidateIdentifier(pkCol); err != nil {
		return err
	}
	return a.upsertRowExec(ctx, a.db, tableName, pkCol, row)
}

func (a *MySQLAdapter) DirectDeleteRow(ctx context.Context, tableName string, pkCol string, pkVal string) error {
	if err := ValidateIdentifier(tableName); err != nil {
		return err
	}
	if err := ValidateIdentifier(pkCol); err != nil {
		return err
	}
	_, err := a.db.ExecContext(ctx, fmt.Sprintf("DELETE FROM `%s` WHERE CAST(`%s` AS CHAR) = ?", tableName, pkCol), pkVal)
	return err
}

func (a *MySQLAdapter) IsEventApplied(ctx context.Context, eventID string) (bool, error) {
	var dummy int
	err := a.db.QueryRowContext(ctx, `SELECT 1 FROM _sync_applied_events WHERE event_id = ?`, eventID).Scan(&dummy)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func (a *MySQLAdapter) ApplyRemoteEventTx(ctx context.Context, evt model.SyncEvent, action string, finalData map[string]any, newMeta *conflict.RowMeta) (bool, error) {
	if err := ValidateIdentifier(evt.TableName); err != nil {
		return false, err
	}
	if err := ValidateIdentifier(evt.PKColumn); err != nil {
		return false, err
	}

	// Acquire dedicated connection so @treesync_applying session variable is strictly scoped to this tx.
	conn, err := a.db.Conn(ctx)
	if err != nil {
		return false, err
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `SET @treesync_applying = 1`); err != nil {
		return false, err
	}
	defer func() {
		_, _ = conn.ExecContext(context.Background(), `SET @treesync_applying = NULL`)
	}()

	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()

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

	// Also mark transaction in _sync_tx_marker so MySQL Binlog CDC skips replaying this synced tx
	if _, err := tx.ExecContext(ctx, `UPDATE _sync_tx_marker SET last_event_id = ? WHERE id = 1`, evt.EventID); err != nil {
		return false, err
	}

	if action == string(conflict.ActionApplyRemote) || action == string(conflict.ActionApplyMerged) {
		switch evt.Op {
		case model.OpDelete, model.OpRevokeDelete:
			if _, err := tx.ExecContext(ctx, fmt.Sprintf("DELETE FROM `%s` WHERE CAST(`%s` AS CHAR) = ?", evt.TableName, evt.PKColumn), evt.PKValue); err != nil {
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

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO _sync_applied_events(event_id, table_name, pk_value, origin_node_id, hlc, status)
		VALUES (?, ?, ?, ?, ?, ?)`,
		evt.EventID, evt.TableName, evt.PKValue, evt.OriginNodeID, evt.HLC.String(), action); err != nil {
		return false, err
	}

	if newMeta != nil {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO _sync_row_meta(table_name, pk_value, last_hlc, last_origin_node, last_origin_level, last_event_id, col_stamps_json)
			VALUES (?, ?, ?, ?, ?, ?, ?)
			ON DUPLICATE KEY UPDATE
				last_hlc = VALUES(last_hlc),
				last_origin_node = VALUES(last_origin_node),
				last_origin_level = VALUES(last_origin_level),
				last_event_id = VALUES(last_event_id),
				col_stamps_json = VALUES(col_stamps_json)`,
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

func (a *MySQLAdapter) MarkEventApplied(ctx context.Context, evt model.SyncEvent, status string) error {
	_, err := a.db.ExecContext(ctx, `
		INSERT IGNORE INTO _sync_applied_events(event_id, table_name, pk_value, origin_node_id, hlc, status)
		VALUES (?, ?, ?, ?, ?, ?)`,
		evt.EventID, evt.TableName, evt.PKValue, evt.OriginNodeID, evt.HLC.String(), status)
	return err
}

func (a *MySQLAdapter) GetRowMeta(ctx context.Context, tableName, pkVal string) (*conflict.RowMeta, error) {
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

func (a *MySQLAdapter) UpsertRowMeta(ctx context.Context, meta *conflict.RowMeta) error {
	_, err := a.db.ExecContext(ctx, `
		INSERT INTO _sync_row_meta(table_name, pk_value, last_hlc, last_origin_node, last_origin_level, last_event_id, col_stamps_json)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON DUPLICATE KEY UPDATE
			last_hlc = VALUES(last_hlc),
			last_origin_node = VALUES(last_origin_node),
			last_origin_level = VALUES(last_origin_level),
			last_event_id = VALUES(last_event_id),
			col_stamps_json = VALUES(col_stamps_json)`,
		meta.TableName, meta.PKValue, meta.LastHLC.String(),
		meta.LastOriginNode, meta.LastOriginLevel, meta.LastEventID,
		marshalJSON(meta.ColStamps))
	return err
}

func (a *MySQLAdapter) AppendOutbox(ctx context.Context, evt *model.SyncEvent) (int64, error) {
	res, err := a.db.ExecContext(ctx, `
		INSERT IGNORE INTO _sync_outbox(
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

func (a *MySQLAdapter) FetchOutboxAfter(ctx context.Context, afterSeq int64, limit int) ([]model.SyncEvent, error) {
	if limit <= 0 {
		limit = 200
	}
	rows, err := a.db.QueryContext(ctx, `
		SELECT seq_id, event_id, table_name, op, pk_column, pk_value,
		       owner_node_id, old_owner_node_id, COALESCE(target_nodes_json,''),
		       origin_node_id, origin_level, received_from, COALESCE(hops_json,'[]'),
		       hlc_ts, hlc_logical, hlc_node, COALESCE(base_hlc,''),
		       COALESCE(before_json,''), COALESCE(after_json,''), COALESCE(changed_cols_json,'[]'), config_version, created_at
		FROM _sync_outbox WHERE seq_id > ? ORDER BY seq_id ASC LIMIT ?`, afterSeq, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanOutboxRows(rows)
}

func (a *MySQLAdapter) FetchRecentOutbox(ctx context.Context, limit int) ([]model.SyncEvent, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := a.db.QueryContext(ctx, `
		SELECT seq_id, event_id, table_name, op, pk_column, pk_value,
		       owner_node_id, old_owner_node_id, COALESCE(target_nodes_json,''),
		       origin_node_id, origin_level, received_from, COALESCE(hops_json,'[]'),
		       hlc_ts, hlc_logical, hlc_node, COALESCE(base_hlc,''),
		       COALESCE(before_json,''), COALESCE(after_json,''), COALESCE(changed_cols_json,'[]'), config_version, created_at
		FROM _sync_outbox ORDER BY seq_id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanOutboxRows(rows)
}

func (a *MySQLAdapter) MaxOutboxSeq(ctx context.Context) (int64, error) {
	var seq sql.NullInt64
	if err := a.db.QueryRowContext(ctx, `SELECT MAX(seq_id) FROM _sync_outbox`).Scan(&seq); err != nil {
		return 0, err
	}
	return seq.Int64, nil
}

func (a *MySQLAdapter) CountAppliedEvents(ctx context.Context) (int64, error) {
	var cnt int64
	err := a.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM _sync_applied_events`).Scan(&cnt)
	return cnt, err
}

func (a *MySQLAdapter) GetCheckpoint(ctx context.Context, peerID, direction string) (int64, error) {
	var seq int64
	err := a.db.QueryRowContext(ctx, `SELECT last_seq_id FROM _sync_checkpoints WHERE peer_node_id = ? AND direction = ?`, peerID, direction).Scan(&seq)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return seq, err
}

func (a *MySQLAdapter) SetCheckpoint(ctx context.Context, peerID, direction string, seq int64) error {
	_, err := a.db.ExecContext(ctx, `
		INSERT INTO _sync_checkpoints(peer_node_id, direction, last_seq_id)
		VALUES (?, ?, ?)
		ON DUPLICATE KEY UPDATE last_seq_id = VALUES(last_seq_id)`,
		peerID, direction, seq)
	return err
}

func (a *MySQLAdapter) SaveConflict(ctx context.Context, rec model.ConflictRecord) error {
	if rec.CreatedAt.IsZero() {
		rec.CreatedAt = time.Now()
	}
	_, err := a.db.ExecContext(ctx, `
		REPLACE INTO _sync_conflicts(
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

func (a *MySQLAdapter) ListConflicts(ctx context.Context, status string, limit int) ([]model.ConflictRecord, error) {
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
			       COALESCE(local_json,''), COALESCE(remote_json,''), COALESCE(merged_json,''),
			       local_hlc, remote_hlc, local_node, remote_node, remote_level,
			       resolution, COALESCE(summary,''), created_at, resolved_at
			FROM _sync_conflicts WHERE status = ? ORDER BY created_at DESC LIMIT ?`, status, limit)
	} else {
		rows, err = a.db.QueryContext(ctx, `
			SELECT conflict_id, event_id, table_name, pk_column, pk_value, owner_node_id, strategy, status,
			       COALESCE(local_json,''), COALESCE(remote_json,''), COALESCE(merged_json,''),
			       local_hlc, remote_hlc, local_node, remote_node, remote_level,
			       resolution, COALESCE(summary,''), created_at, resolved_at
			FROM _sync_conflicts ORDER BY created_at DESC LIMIT ?`, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanConflictRows(rows)
}

func (a *MySQLAdapter) GetConflict(ctx context.Context, conflictID string) (*model.ConflictRecord, error) {
	rows, err := a.db.QueryContext(ctx, `
		SELECT conflict_id, event_id, table_name, pk_column, pk_value, owner_node_id, strategy, status,
		       COALESCE(local_json,''), COALESCE(remote_json,''), COALESCE(merged_json,''),
		       local_hlc, remote_hlc, local_node, remote_node, remote_level,
		       resolution, COALESCE(summary,''), created_at, resolved_at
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

func (a *MySQLAdapter) UpdateConflictResolution(ctx context.Context, conflictID, status, resolution string, mergedData map[string]any) error {
	_, err := a.db.ExecContext(ctx, `
		UPDATE _sync_conflicts SET status = ?, resolution = ?, merged_json = ?, resolved_at = CURRENT_TIMESTAMP
		WHERE conflict_id = ?`, status, resolution, marshalJSON(mergedData), conflictID)
	return err
}

func (a *MySQLAdapter) CountPendingConflicts(ctx context.Context) (int64, error) {
	var cnt int64
	err := a.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM _sync_conflicts WHERE status = 'PENDING'`).Scan(&cnt)
	return cnt, err
}

func (a *MySQLAdapter) SaveDLQ(ctx context.Context, rec model.DLQRecord) error {
	if rec.CreatedAt.IsZero() {
		rec.CreatedAt = time.Now()
	}
	_, err := a.db.ExecContext(ctx, `
		REPLACE INTO _sync_dlq(dlq_id, event_id, table_name, pk_value, payload_json, error_msg, retry_count, status, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		rec.DLQID, rec.EventID, rec.TableName, rec.PKValue, marshalJSON(rec.Payload), rec.ErrorMsg, rec.RetryCount, rec.Status, rec.CreatedAt)
	return err
}

func (a *MySQLAdapter) ListDLQ(ctx context.Context, status string, limit int) ([]model.DLQRecord, error) {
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

func (a *MySQLAdapter) GetDLQ(ctx context.Context, dlqID string) (*model.DLQRecord, error) {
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

func (a *MySQLAdapter) UpdateDLQStatus(ctx context.Context, dlqID, status string, retryCount int, errMsg string) error {
	_, err := a.db.ExecContext(ctx, `UPDATE _sync_dlq SET status = ?, retry_count = ?, error_msg = ? WHERE dlq_id = ?`, status, retryCount, errMsg, dlqID)
	return err
}

func (a *MySQLAdapter) CountPendingDLQ(ctx context.Context) (int64, error) {
	var cnt int64
	err := a.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM _sync_dlq WHERE status = 'PENDING'`).Scan(&cnt)
	return cnt, err
}

func (a *MySQLAdapter) SaveConfig(ctx context.Context, key string, version int64, payload []byte) error {
	_, err := a.db.ExecContext(ctx, `
		INSERT INTO _sync_config_store(config_key, version, payload_json)
		VALUES (?, ?, ?)
		ON DUPLICATE KEY UPDATE version = VALUES(version), payload_json = VALUES(payload_json)`,
		key, version, string(payload))
	return err
}

func (a *MySQLAdapter) LoadConfig(ctx context.Context, key string) (int64, []byte, bool, error) {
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
