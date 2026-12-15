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

func init() {
	factory := func(opts AdapterOptions) (DBAdapter, error) {
		return NewSQLiteAdapter(opts.DSN)
	}
	RegisterDriver("sqlite", factory)
	RegisterDriver("sqlite3", factory)
}

// SQLiteAdapter implements DBAdapter using pure-Go modernc.org/sqlite (zero CGO).
type SQLiteAdapter struct {
	db          *sql.DB
	dsn         string
	mu          sync.Mutex // Serializes writes and session-guarded transactions cleanly for SQLite
	pkTypeCache map[string]map[string]LogicalType
}

// NewSQLiteAdapter opens a SQLite database configured for concurrent WAL access and incremental space reclamation.
func NewSQLiteAdapter(dsn string) (*SQLiteAdapter, error) {
	if !strings.Contains(dsn, "?") {
		// auto_vacuum(INCREMENTAL) MUST precede journal_mode(WAL) so freshly created DBs initialize page 1 in incremental mode.
		dsn += "?_pragma=auto_vacuum(INCREMENTAL)&_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)"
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
	return &SQLiteAdapter{db: db, dsn: dsn}, nil
}

func (a *SQLiteAdapter) DriverName() string { return "sqlite" }
func (a *SQLiteAdapter) Close() error       { return a.db.Close() }

// DBStats exposes live Go database/sql connection pool telemetry for Prometheus observability.
func (a *SQLiteAdapter) DBStats() sql.DBStats { return a.db.Stats() }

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
		`CREATE INDEX IF NOT EXISTS idx_sync_outbox_created ON _sync_outbox(created_at);`,
		`CREATE TABLE IF NOT EXISTS _sync_applied_events (
			event_id TEXT PRIMARY KEY,
			table_name TEXT NOT NULL,
			pk_value TEXT NOT NULL,
			origin_node_id TEXT NOT NULL,
			hlc TEXT NOT NULL,
			status TEXT NOT NULL DEFAULT 'APPLIED',
			applied_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);`,
		`CREATE INDEX IF NOT EXISTS idx_sync_applied_at ON _sync_applied_events(applied_at);`,
		`CREATE TABLE IF NOT EXISTS _sync_row_meta (
			table_name TEXT NOT NULL,
			pk_value TEXT NOT NULL,
			last_hlc TEXT NOT NULL,
			last_origin_node TEXT NOT NULL,
			last_origin_level INTEGER NOT NULL DEFAULT 0,
			last_event_id TEXT NOT NULL,
			col_stamps_json TEXT DEFAULT '{}',
			owner_node_id TEXT NOT NULL DEFAULT '',
			updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (table_name, pk_value)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_sync_row_meta_updated ON _sync_row_meta(updated_at);`,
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
		`CREATE INDEX IF NOT EXISTS idx_sync_conflicts_status_time ON _sync_conflicts(status, resolved_at, created_at);`,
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
		`CREATE INDEX IF NOT EXISTS idx_sync_dlq_status_time ON _sync_dlq(status, created_at);`,
		`CREATE TABLE IF NOT EXISTS _sync_config_store (
			config_key TEXT PRIMARY KEY,
			version INTEGER NOT NULL DEFAULT 0,
			payload_json TEXT NOT NULL,
			updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);`,
		`CREATE TABLE IF NOT EXISTS _sync_schema_migrations (
			version INTEGER PRIMARY KEY,
			name TEXT NOT NULL,
			applied_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);`,
		`CREATE TABLE IF NOT EXISTS _sync_leader_lease (
			lease_key TEXT PRIMARY KEY,
			holder_id TEXT NOT NULL DEFAULT '',
			fencing_term INTEGER NOT NULL DEFAULT 0,
			expires_at_ms INTEGER NOT NULL DEFAULT 0,
			updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
		);`,
		`CREATE TABLE IF NOT EXISTS _sync_users (
			user_id TEXT PRIMARY KEY,
			username TEXT NOT NULL UNIQUE,
			display_name TEXT NOT NULL DEFAULT '',
			password_hash TEXT NOT NULL,
			role TEXT NOT NULL DEFAULT 'viewer',
			enabled INTEGER NOT NULL DEFAULT 1,
			must_change_password INTEGER NOT NULL DEFAULT 0,
			failed_login_attempts INTEGER NOT NULL DEFAULT 0,
			locked_until_ms INTEGER NOT NULL DEFAULT 0,
			last_login_at_ms INTEGER NOT NULL DEFAULT 0,
			created_at_ms INTEGER NOT NULL DEFAULT 0,
			updated_at_ms INTEGER NOT NULL DEFAULT 0,
			created_by TEXT NOT NULL DEFAULT ''
		);`,
		`CREATE TABLE IF NOT EXISTS _sync_sessions (
			token_hash TEXT PRIMARY KEY,
			user_id TEXT NOT NULL,
			created_at_ms INTEGER NOT NULL DEFAULT 0,
			expires_at_ms INTEGER NOT NULL DEFAULT 0,
			last_seen_at_ms INTEGER NOT NULL DEFAULT 0,
			client_ip TEXT NOT NULL DEFAULT '',
			user_agent TEXT NOT NULL DEFAULT ''
		);`,
		`CREATE INDEX IF NOT EXISTS idx_sync_sessions_user ON _sync_sessions(user_id);`,
		`CREATE INDEX IF NOT EXISTS idx_sync_sessions_expires ON _sync_sessions(expires_at_ms);`,
	}

	for _, stmt := range stmts {
		if _, err := a.db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("init sqlite system table: %w", err)
		}
	}
	if err := a.runSQLiteMigrationsLocked(ctx); err != nil {
		return fmt.Errorf("run sqlite sidecar migrations: %w", err)
	}
	return nil
}

func (a *SQLiteAdapter) runSQLiteMigrationsLocked(ctx context.Context) error {
	var applied int
	// Migration 1: Add indexed is_deleted column on _sync_row_meta to replace full-table LIKE tombstone GC!
	if err := a.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM _sync_schema_migrations WHERE version = 1`).Scan(&applied); err == nil && applied == 0 {
		// Check if is_deleted column already exists
		rows, err := a.db.QueryContext(ctx, `PRAGMA table_info("_sync_row_meta")`)
		if err != nil {
			return err
		}
		hasCol := false
		for rows.Next() {
			var cid, notnull, pk int
			var name, ctype string
			var dflt sql.NullString
			if scanErr := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); scanErr == nil && name == "is_deleted" {
				hasCol = true
			}
		}
		rows.Close()
		if !hasCol {
			if _, err := a.db.ExecContext(ctx, `ALTER TABLE _sync_row_meta ADD COLUMN is_deleted INTEGER NOT NULL DEFAULT 0`); err != nil {
				return err
			}
		}
		if _, err := a.db.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_sync_row_meta_deleted_updated ON _sync_row_meta(is_deleted, updated_at)`); err != nil {
			return err
		}
		tombPattern := `%"` + conflict.DeletedMetaSentinel + `"%`
		_, _ = a.db.ExecContext(ctx, `UPDATE _sync_row_meta SET is_deleted = 1 WHERE col_stamps_json LIKE ?`, tombPattern)
		if _, err := a.db.ExecContext(ctx, `INSERT OR IGNORE INTO _sync_schema_migrations(version, name) VALUES (1, 'row_meta_is_deleted_index')`); err != nil {
			return err
		}
	}
	// Migration 2: Add indexed owner_node_id column on _sync_row_meta for zero-intrusion TreeSync-managed row ownership.
	applied = 0
	if err := a.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM _sync_schema_migrations WHERE version = 2`).Scan(&applied); err == nil && applied == 0 {
		rows, err := a.db.QueryContext(ctx, `PRAGMA table_info("_sync_row_meta")`)
		if err != nil {
			return err
		}
		hasOwner := false
		for rows.Next() {
			var cid, notnull, pk int
			var name, ctype string
			var dflt sql.NullString
			if scanErr := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); scanErr == nil && name == "owner_node_id" {
				hasOwner = true
			}
		}
		rows.Close()
		if !hasOwner {
			if _, err := a.db.ExecContext(ctx, `ALTER TABLE _sync_row_meta ADD COLUMN owner_node_id TEXT NOT NULL DEFAULT ''`); err != nil {
				return err
			}
		}
		if _, err := a.db.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_sync_row_meta_owner ON _sync_row_meta(table_name, owner_node_id)`); err != nil {
			return err
		}
		if _, err := a.db.ExecContext(ctx, `INSERT OR IGNORE INTO _sync_schema_migrations(version, name) VALUES (2, 'row_meta_owner_node_id')`); err != nil {
			return err
		}
	}
	// Migration 3: Ensure _sync_users and _sync_sessions tables exist on upgraded SQLite nodes.
	applied = 0
	if err := a.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM _sync_schema_migrations WHERE version = 3`).Scan(&applied); err == nil && applied == 0 {
		for _, ddl := range []string{
			`CREATE TABLE IF NOT EXISTS _sync_users (
				user_id TEXT PRIMARY KEY,
				username TEXT NOT NULL UNIQUE,
				display_name TEXT NOT NULL DEFAULT '',
				password_hash TEXT NOT NULL,
				role TEXT NOT NULL DEFAULT 'viewer',
				enabled INTEGER NOT NULL DEFAULT 1,
				must_change_password INTEGER NOT NULL DEFAULT 0,
				failed_login_attempts INTEGER NOT NULL DEFAULT 0,
				locked_until_ms INTEGER NOT NULL DEFAULT 0,
				last_login_at_ms INTEGER NOT NULL DEFAULT 0,
				created_at_ms INTEGER NOT NULL DEFAULT 0,
				updated_at_ms INTEGER NOT NULL DEFAULT 0,
				created_by TEXT NOT NULL DEFAULT ''
			)`,
			`CREATE TABLE IF NOT EXISTS _sync_sessions (
				token_hash TEXT PRIMARY KEY,
				user_id TEXT NOT NULL,
				created_at_ms INTEGER NOT NULL DEFAULT 0,
				expires_at_ms INTEGER NOT NULL DEFAULT 0,
				last_seen_at_ms INTEGER NOT NULL DEFAULT 0,
				client_ip TEXT NOT NULL DEFAULT '',
				user_agent TEXT NOT NULL DEFAULT ''
			)`,
			`CREATE INDEX IF NOT EXISTS idx_sync_sessions_user ON _sync_sessions(user_id)`,
			`CREATE INDEX IF NOT EXISTS idx_sync_sessions_expires ON _sync_sessions(expires_at_ms)`,
		} {
			if _, err := a.db.ExecContext(ctx, ddl); err != nil {
				return err
			}
		}
		if _, err := a.db.ExecContext(ctx, `INSERT OR IGNORE INTO _sync_schema_migrations(version, name) VALUES (3, 'console_users_and_sessions')`); err != nil {
			return err
		}
	}
	return nil
}

func (a *SQLiteAdapter) ExecDDL(ctx context.Context, ddl string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, err := execLeaderWrite(ctx, a.db, "_sync_leader_lease", "sqlite", ddl)
	a.pkTypeCache = nil
	return err
}

func (a *SQLiteAdapter) ListTables(ctx context.Context) ([]string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	rows, err := a.db.QueryContext(ctx, `SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE '\_sync\_%' ESCAPE '\' AND name NOT LIKE 'sqlite\_%' ESCAPE '\' ORDER BY name`)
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

func sqlitePKExpr(prefix string, pkCols []string) string {
	ref := func(c string) string {
		if prefix != "" {
			return fmt.Sprintf(`CAST(%s."%s" AS TEXT)`, prefix, c)
		}
		return fmt.Sprintf(`CAST("%s" AS TEXT)`, c)
	}
	if len(pkCols) == 1 {
		return ref(pkCols[0])
	}
	parts := make([]string, len(pkCols))
	for i, c := range pkCols {
		parts[i] = ref(c)
	}
	return strings.Join(parts, fmt.Sprintf(" || '%s' || ", CompositePKSep))
}

func sqlitePKWhere(pkCols []string, pkVal string) (string, []any, error) {
	vals, err := SplitPKValue(pkVal, pkCols)
	if err != nil {
		return "", nil, err
	}
	conds := make([]string, len(pkCols))
	args := make([]any, len(pkCols))
	for i, c := range pkCols {
		conds[i] = fmt.Sprintf(`CAST("%s" AS TEXT) = ?`, c)
		args[i] = vals[i]
	}
	return strings.Join(conds, " AND "), args, nil
}

func (a *SQLiteAdapter) EnsureTriggers(ctx context.Context, rule *rules.SyncRule) error {
	if err := ValidateIdentifier(rule.TableName); err != nil {
		return err
	}
	pkCols, err := ParsePrimaryKeys(rule.PrimaryKey)
	if err != nil {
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
	newPKExpr := sqlitePKExpr("NEW", pkCols)
	oldPKExpr := sqlitePKExpr("OLD", pkCols)
	tbl := rule.TableName

	type sqliteTriggerSpec struct {
		name string
		sql  string
	}
	specs := []sqliteTriggerSpec{
		{
			name: fmt.Sprintf(`_sync_trg_%s_ai`, tbl),
			sql: fmt.Sprintf(`CREATE TRIGGER _sync_trg_%s_ai AFTER INSERT ON "%s"
			WHEN (SELECT applying FROM _sync_session_guard WHERE id = 1) = 0
			BEGIN
				INSERT INTO _sync_raw_capture(table_name, op, pk_value, before_json, after_json)
				VALUES ('%s', 'INSERT', %s, '', %s);
			END`, tbl, tbl, tbl, newPKExpr, newExpr),
		},
		{
			name: fmt.Sprintf(`_sync_trg_%s_au`, tbl),
			sql: fmt.Sprintf(`CREATE TRIGGER _sync_trg_%s_au AFTER UPDATE ON "%s"
			WHEN (SELECT applying FROM _sync_session_guard WHERE id = 1) = 0
			BEGIN
				INSERT INTO _sync_raw_capture(table_name, op, pk_value, before_json, after_json)
				VALUES ('%s', 'UPDATE', %s, %s, %s);
			END`, tbl, tbl, tbl, newPKExpr, oldExpr, newExpr),
		},
		{
			name: fmt.Sprintf(`_sync_trg_%s_ad`, tbl),
			sql: fmt.Sprintf(`CREATE TRIGGER _sync_trg_%s_ad AFTER DELETE ON "%s"
			WHEN (SELECT applying FROM _sync_session_guard WHERE id = 1) = 0
			BEGIN
				INSERT INTO _sync_raw_capture(table_name, op, pk_value, before_json, after_json)
				VALUES ('%s', 'DELETE', %s, %s, '');
			END`, tbl, tbl, tbl, oldPKExpr, oldExpr),
		},
	}

	// Inspect live sqlite_master trigger definitions: skip recreating triggers whose definition is unchanged.
	installed := make(map[string]string, 3)
	rows, qErr := a.db.QueryContext(ctx, `
		SELECT name, COALESCE(sql, '')
		FROM sqlite_master
		WHERE type = 'trigger' AND tbl_name = ? AND name IN (?, ?, ?)`,
		tbl, specs[0].name, specs[1].name, specs[2].name)
	if qErr != nil {
		return fmt.Errorf("inspect sqlite triggers on %s: %w", tbl, qErr)
	}
	for rows.Next() {
		var name, sqlText string
		if sErr := rows.Scan(&name, &sqlText); sErr != nil {
			rows.Close()
			return fmt.Errorf("scan sqlite triggers on %s: %w", tbl, sErr)
		}
		installed[name] = sqlText
	}
	if rErr := rows.Err(); rErr != nil {
		rows.Close()
		return fmt.Errorf("iterate sqlite triggers on %s: %w", tbl, rErr)
	}
	rows.Close()

	var toReplace []sqliteTriggerSpec
	for _, sp := range specs {
		existingSQL, ok := installed[sp.name]
		if ok && normalizeTriggerSQL(strings.TrimSuffix(strings.TrimSpace(existingSQL), ";")) == normalizeTriggerSQL(sp.sql) {
			continue
		}
		toReplace = append(toReplace, sp)
	}
	if len(toReplace) == 0 {
		return nil
	}

	// Replace changed triggers atomically inside a single SQLite transaction so any failure rolls back cleanly.
	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin sqlite trigger tx on %s: %w", tbl, err)
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()
	for _, sp := range toReplace {
		if _, err := tx.ExecContext(ctx, fmt.Sprintf(`DROP TRIGGER IF EXISTS "%s"`, sp.name)); err != nil {
			return fmt.Errorf("drop sqlite trigger %s on %s: %w", sp.name, tbl, err)
		}
		if _, err := tx.ExecContext(ctx, sp.sql+";"); err != nil {
			return fmt.Errorf("ensure trigger on %s: %w", tbl, err)
		}
	}
	if err := commitLeaderWrite(ctx, tx, "_sync_leader_lease", "sqlite"); err != nil {
		return fmt.Errorf("commit sqlite trigger tx on %s: %w", tbl, err)
	}
	tx = nil
	return nil
}

func (a *SQLiteAdapter) DropTriggers(ctx context.Context, tableName string) error {
	if err := ValidateIdentifier(tableName); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, suffix := range []string{"ai", "au", "ad"} {
		if _, err := execLeaderWrite(ctx, a.db, "_sync_leader_lease", "sqlite", fmt.Sprintf(`DROP TRIGGER IF EXISTS _sync_trg_%s_%s`, tableName, suffix)); err != nil {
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
	_, err := execLeaderWrite(ctx, a.db, "_sync_leader_lease", "sqlite", `DELETE FROM _sync_raw_capture WHERE raw_id <= ?`, maxID)
	return err
}

func scanDynamicRows(rows *sql.Rows) ([]map[string]any, error) {
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	// Reuse scan buffers across all rows in the result set (eliminates 2 slice allocations per row).
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	var result []map[string]any
	for rows.Next() {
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
				if x.Nanosecond() != 0 {
					m[c] = strings.TrimRight(x.Format("2006-01-02 15:04:05.000000"), "0")
				} else {
					m[c] = x.Format("2006-01-02 15:04:05")
				}
			default:
				m[c] = v
			}
		}
		result = append(result, m)
	}
	return result, rows.Err()
}

var _ TablePageQueryAdapter = (*SQLiteAdapter)(nil)

func quoteSQLiteIdent(c string) string { return `"` + c + `"` }
func sqlitePlaceholder(_ int) string   { return "?" }

func (a *SQLiteAdapter) QueryRows(ctx context.Context, tableName string, pkCol string, afterPK string, limit int) ([]map[string]any, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	pkCols, err := ParsePrimaryKeys(pkCol)
	if err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 500
	}
	var colTypes map[string]LogicalType
	if afterPK != "" {
		// Resolve schema BEFORE acquiring a.mu to avoid re-entrant lock on SQLiteAdapter.
		colTypes = resolvePKColumnTypes(ctx, a, tableName)
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	orderBy := BuildNativePKOrderClause(quoteSQLiteIdent, pkCols)
	var rows *sql.Rows
	if afterPK != "" {
		if vals, splitErr := SplitPKValue(afterPK, pkCols); splitErr == nil {
			if coerced, ok := CoercePKValues(pkCols, vals, colTypes); ok {
				where := BuildNativePKCursorWhere(quoteSQLiteIdent, sqlitePlaceholder, pkCols, 1)
				args := append(coerced, limit)
				rows, err = a.db.QueryContext(ctx,
					fmt.Sprintf(`SELECT * FROM "%s" WHERE %s ORDER BY %s LIMIT ?`, tableName, where, orderBy),
					args...)
			}
		}
		if rows == nil && err == nil {
			pkExpr := sqlitePKExpr("", pkCols)
			rows, err = a.db.QueryContext(ctx,
				fmt.Sprintf(`SELECT * FROM "%s" WHERE %s > ? ORDER BY %s ASC LIMIT ?`, tableName, pkExpr, pkExpr),
				afterPK, limit)
		}
	} else {
		rows, err = a.db.QueryContext(ctx,
			fmt.Sprintf(`SELECT * FROM "%s" ORDER BY %s LIMIT ?`, tableName, orderBy),
			limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanDynamicRows(rows)
}

func (a *SQLiteAdapter) QueryTablePage(ctx context.Context, q TablePageQuery) (*TablePageResult, error) {
	if err := ValidateIdentifier(q.TableName); err != nil {
		return nil, err
	}
	pkCols, err := ParsePrimaryKeys(q.PKCol)
	if err != nil {
		return nil, err
	}
	limit := NormalizePageLimit(q.Limit)

	// Resolve schema/columns before taking a.mu to avoid re-entrant locking.
	var colTypes map[string]LogicalType
	if q.PKExact != "" || q.AfterPK != "" {
		colTypes = resolvePKColumnTypes(ctx, a, q.TableName)
	}
	cols := q.Columns
	if q.Search != "" && len(cols) == 0 {
		cols, _ = a.GetTableColumns(ctx, q.TableName)
	}

	// 1. Exact primary-key lookup: O(log N) native PK index seek!
	if q.PKExact != "" {
		vals, splitErr := SplitPKValue(q.PKExact, pkCols)
		if splitErr != nil {
			return &TablePageResult{Rows: []map[string]any{}, Limit: limit}, nil
		}
		coerced, ok := CoercePKValues(pkCols, vals, colTypes)
		if !ok {
			return &TablePageResult{Rows: []map[string]any{}, Limit: limit}, nil
		}
		a.mu.Lock()
		defer a.mu.Unlock()
		where := BuildNativePKEqualWhere(quoteSQLiteIdent, sqlitePlaceholder, pkCols, 1)
		rows, qErr := a.db.QueryContext(ctx,
			fmt.Sprintf(`SELECT * FROM "%s" WHERE %s LIMIT 1`, q.TableName, where),
			coerced...)
		if qErr != nil {
			return nil, qErr
		}
		defer rows.Close()
		list, scanErr := scanDynamicRows(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		if list == nil {
			list = []map[string]any{}
		}
		return &TablePageResult{Rows: list, HasMore: false, Limit: limit}, nil
	}

	// 2. Server-side keyword search with strict query timeout and PK-ordered pagination.
	if q.Search != "" {
		searchCtx := ctx
		var cancel context.CancelFunc
		if dl, hasDL := ctx.Deadline(); !hasDL || time.Until(dl) > WorkbenchSearchTimeout {
			searchCtx, cancel = context.WithTimeout(ctx, WorkbenchSearchTimeout)
			defer cancel()
		}
		searchSQL, searchArgs := BuildSearchWhereClause("sqlite", cols, 1, q.Search)
		if searchSQL == "" {
			return &TablePageResult{Rows: []map[string]any{}, Limit: limit}, nil
		}
		var whereParts []string
		var args []any
		if q.AfterPK != "" {
			if vals, splitErr := SplitPKValue(q.AfterPK, pkCols); splitErr == nil {
				if coerced, ok := CoercePKValues(pkCols, vals, colTypes); ok {
					whereParts = append(whereParts, BuildNativePKCursorWhere(quoteSQLiteIdent, sqlitePlaceholder, pkCols, 1))
					args = append(args, coerced...)
				}
			}
		}
		whereParts = append(whereParts, searchSQL)
		args = append(args, searchArgs...)
		args = append(args, limit+1)
		orderBy := BuildNativePKOrderClause(quoteSQLiteIdent, pkCols)

		a.mu.Lock()
		defer a.mu.Unlock()
		rows, qErr := a.db.QueryContext(searchCtx,
			fmt.Sprintf(`SELECT * FROM "%s" WHERE %s ORDER BY %s LIMIT ?`, q.TableName, strings.Join(whereParts, " AND "), orderBy),
			args...)
		if qErr != nil {
			return nil, qErr
		}
		defer rows.Close()
		list, scanErr := scanDynamicRows(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		pageRows, hasMore, nextCursor := slicePageRows(list, pkCols, limit)
		return &TablePageResult{
			Rows:        pageRows,
			HasMore:     hasMore,
			NextAfterPK: nextCursor,
			Limit:       limit,
		}, nil
	}

	// 3. Normal keyset-paginated browse using native PK index order.
	list, err := a.QueryRows(ctx, q.TableName, q.PKCol, q.AfterPK, limit+1)
	if err != nil {
		return nil, err
	}
	pageRows, hasMore, nextCursor := slicePageRows(list, pkCols, limit)
	return &TablePageResult{
		Rows:        pageRows,
		HasMore:     hasMore,
		NextAfterPK: nextCursor,
		Limit:       limit,
	}, nil
}

func (a *SQLiteAdapter) GetRowByPK(ctx context.Context, tableName string, pkCol string, pkVal string) (map[string]any, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	pkCols, err := ParsePrimaryKeys(pkCol)
	if err != nil {
		return nil, err
	}
	where, args, err := sqlitePKWhere(pkCols, pkVal)
	if err != nil {
		return nil, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	rows, err := a.db.QueryContext(ctx, fmt.Sprintf(`SELECT * FROM "%s" WHERE %s LIMIT 1`, tableName, where), args...)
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
	if _, err := ParsePrimaryKeys(pkCol); err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return withLeaderWrite(ctx, a.db, "_sync_leader_lease", "sqlite", func(exec sqlExecer) error {
		return a.upsertRowExec(ctx, exec, tableName, pkCol, row)
	})
}

func (a *SQLiteAdapter) DirectDeleteRow(ctx context.Context, tableName string, pkCol string, pkVal string) error {
	if err := ValidateIdentifier(tableName); err != nil {
		return err
	}
	pkCols, err := ParsePrimaryKeys(pkCol)
	if err != nil {
		return err
	}
	where, args, err := sqlitePKWhere(pkCols, pkVal)
	if err != nil {
		return err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	_, err = execLeaderWrite(ctx, a.db, "_sync_leader_lease", "sqlite", fmt.Sprintf(`DELETE FROM "%s" WHERE %s`, tableName, where), args...)
	return err
}

type sqlExecer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func (a *SQLiteAdapter) upsertRowExec(ctx context.Context, exec sqlExecer, tableName, pkCol string, row map[string]any) error {
	if len(row) == 0 {
		return errors.New("cannot upsert empty row")
	}
	pkCols, err := ParsePrimaryKeys(pkCol)
	if err != nil {
		return err
	}
	pkSet := make(map[string]bool, len(pkCols))
	quotedPKs := make([]string, len(pkCols))
	for i, p := range pkCols {
		pkSet[p] = true
		quotedPKs[i] = fmt.Sprintf(`"%s"`, p)
	}
	conflictTarget := strings.Join(quotedPKs, ", ")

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
		args[i] = CoerceSQLiteValue(row[c])
		if !pkSet[c] {
			updates = append(updates, fmt.Sprintf(`"%s" = excluded."%s"`, c, c))
		}
	}

	var q string
	if len(updates) > 0 {
		q = fmt.Sprintf(`INSERT INTO "%s" (%s) VALUES (%s) ON CONFLICT(%s) DO UPDATE SET %s`,
			tableName, strings.Join(quotedCols, ", "), strings.Join(placeholders, ", "), conflictTarget, strings.Join(updates, ", "))
	} else {
		q = fmt.Sprintf(`INSERT OR IGNORE INTO "%s" (%s) VALUES (%s)`,
			tableName, strings.Join(quotedCols, ", "), strings.Join(placeholders, ", "))
	}
	_, err = exec.ExecContext(ctx, q, args...)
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
	if evt.Op == model.OpRepairUpsert && evt.ExpectedAbsent {
		return applyAbsentRow(ctx, a, BatchApplyItem{Event: evt, Action: action, FinalData: finalData, NewMeta: newMeta})
	}
	if err := ValidateIdentifier(evt.TableName); err != nil {
		return false, err
	}
	pkCols, err := ParsePrimaryKeys(evt.PKColumn)
	if err != nil {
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
			where, args, wErr := sqlitePKWhere(pkCols, evt.PKValue)
			if wErr != nil {
				return false, wErr
			}
			if _, err := tx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM "%s" WHERE %s`, evt.TableName, where), args...); err != nil {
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
		isDel := 0
		if conflict.IsDeletedRowMeta(newMeta) {
			isDel = 1
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO _sync_row_meta(table_name, pk_value, last_hlc, last_origin_node, last_origin_level, last_event_id, owner_node_id, col_stamps_json, is_deleted, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
			ON CONFLICT(table_name, pk_value) DO UPDATE SET
				last_hlc = excluded.last_hlc,
				last_origin_node = excluded.last_origin_node,
				last_origin_level = excluded.last_origin_level,
				last_event_id = excluded.last_event_id,
				owner_node_id = CASE WHEN excluded.owner_node_id != '' THEN excluded.owner_node_id ELSE _sync_row_meta.owner_node_id END,
				col_stamps_json = excluded.col_stamps_json,
				is_deleted = excluded.is_deleted,
				updated_at = CURRENT_TIMESTAMP`,
			newMeta.TableName, newMeta.PKValue, newMeta.LastHLC.String(),
			newMeta.LastOriginNode, newMeta.LastOriginLevel, newMeta.LastEventID,
			newMeta.OwnerNodeID, marshalJSON(newMeta.ColStamps), isDel); err != nil {
			return false, err
		}
	}

	if err := persistClockFloor(ctx, tx, "_sync_config_store", "sqlite", rowMetaClock(evt.HLC, newMeta)); err != nil {
		return false, err
	}
	if err := commitLeaderWrite(ctx, tx, "_sync_leader_lease", "sqlite"); err != nil {
		return false, err
	}
	tx = nil
	return false, nil
}

func (a *SQLiteAdapter) MarkEventApplied(ctx context.Context, evt model.SyncEvent, status string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, err := execLeaderWrite(ctx, a.db, "_sync_leader_lease", "sqlite", `
		INSERT OR IGNORE INTO _sync_applied_events(event_id, table_name, pk_value, origin_node_id, hlc, status)
		VALUES (?, ?, ?, ?, ?, ?)`,
		evt.EventID, evt.TableName, evt.PKValue, evt.OriginNodeID, evt.HLC.String(), status)
	return err
}

func (a *SQLiteAdapter) GetRowMeta(ctx context.Context, tableName, pkVal string) (*conflict.RowMeta, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var lastHLC, originNode, eventID, ownerNode, colJSON string
	var originLevel int
	err := a.db.QueryRowContext(ctx, `
		SELECT last_hlc, last_origin_node, last_origin_level, last_event_id, COALESCE(owner_node_id,''), COALESCE(col_stamps_json,'{}')
		FROM _sync_row_meta WHERE table_name = ? AND pk_value = ?`, tableName, pkVal).
		Scan(&lastHLC, &originNode, &originLevel, &eventID, &ownerNode, &colJSON)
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
		OwnerNodeID:     ownerNode,
		ColStamps:       stamps,
	}, nil
}

func (a *SQLiteAdapter) UpsertRowMeta(ctx context.Context, meta *conflict.RowMeta) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	isDel := 0
	if conflict.IsDeletedRowMeta(meta) {
		isDel = 1
	}
	_, err := a.db.ExecContext(ctx, `
		INSERT INTO _sync_row_meta(table_name, pk_value, last_hlc, last_origin_node, last_origin_level, last_event_id, owner_node_id, col_stamps_json, is_deleted, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
		ON CONFLICT(table_name, pk_value) DO UPDATE SET
			last_hlc = excluded.last_hlc,
			last_origin_node = excluded.last_origin_node,
			last_origin_level = excluded.last_origin_level,
			last_event_id = excluded.last_event_id,
			owner_node_id = CASE WHEN excluded.owner_node_id != '' THEN excluded.owner_node_id ELSE _sync_row_meta.owner_node_id END,
			col_stamps_json = excluded.col_stamps_json,
			is_deleted = excluded.is_deleted,
			updated_at = CURRENT_TIMESTAMP`,
		meta.TableName, meta.PKValue, meta.LastHLC.String(),
		meta.LastOriginNode, meta.LastOriginLevel, meta.LastEventID,
		meta.OwnerNodeID, marshalJSON(meta.ColStamps), isDel)
	return err
}

func (a *SQLiteAdapter) AppendOutbox(ctx context.Context, evt *model.SyncEvent) (int64, error) {
	if _, err := a.CommitLocalCaptureBatchTx(ctx, []BatchCaptureItem{{Event: evt}}, 0); err != nil {
		return 0, err
	}
	return evt.SeqID, nil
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

func (a *SQLiteAdapter) FetchOutboxRange(ctx context.Context, afterSeq, maxSeq int64) ([]model.SyncEvent, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	rows, err := a.db.QueryContext(ctx, `
		SELECT seq_id, event_id, table_name, op, pk_column, pk_value,
		       owner_node_id, old_owner_node_id, target_nodes_json,
		       origin_node_id, origin_level, received_from, hops_json,
		       hlc_ts, hlc_logical, hlc_node, base_hlc,
		       before_json, after_json, changed_cols_json, config_version, created_at
		FROM _sync_outbox WHERE seq_id > ? AND seq_id <= ? ORDER BY seq_id ASC`, afterSeq, maxSeq)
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
	_, err := execLeaderWrite(ctx, a.db, "_sync_leader_lease", "sqlite", `
		INSERT INTO _sync_checkpoints(peer_node_id, direction, last_seq_id, updated_at)
		VALUES (?, ?, ?, CURRENT_TIMESTAMP)
		ON CONFLICT(peer_node_id, direction) DO UPDATE SET last_seq_id = excluded.last_seq_id, updated_at = CURRENT_TIMESTAMP`,
		peerID, direction, seq)
	return err
}

func formatSQLiteUTC(t time.Time) string {
	if t.IsZero() {
		t = time.Now()
	}
	return t.UTC().Format("2006-01-02 15:04:05")
}

func (a *SQLiteAdapter) SaveConflict(ctx context.Context, rec model.ConflictRecord) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	var resolvedVal any
	if rec.ResolvedAt != nil && !rec.ResolvedAt.IsZero() {
		resolvedVal = formatSQLiteUTC(*rec.ResolvedAt)
	}
	_, err := execLeaderWrite(ctx, a.db, "_sync_leader_lease", "sqlite", `
		INSERT OR REPLACE INTO _sync_conflicts(
			conflict_id, event_id, table_name, pk_column, pk_value, owner_node_id, strategy, status,
			local_json, remote_json, merged_json, local_hlc, remote_hlc, local_node, remote_node, remote_level,
			resolution, summary, created_at, resolved_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		rec.ConflictID, rec.EventID, rec.TableName, rec.PKColumn, rec.PKValue, rec.OwnerNodeID,
		string(rec.Strategy), rec.Status,
		marshalJSON(rec.LocalData), marshalJSON(rec.RemoteData), marshalJSON(rec.MergedData),
		rec.LocalHLC, rec.RemoteHLC, rec.LocalNode, rec.RemoteNode, rec.RemoteLevel,
		rec.Resolution, rec.Summary, formatSQLiteUTC(rec.CreatedAt), resolvedVal)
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
	_, err := execLeaderWrite(ctx, a.db, "_sync_leader_lease", "sqlite", `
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
	_, err := execLeaderWrite(ctx, a.db, "_sync_leader_lease", "sqlite", `
		INSERT OR REPLACE INTO _sync_dlq(dlq_id, event_id, table_name, pk_value, payload_json, error_msg, retry_count, status, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		rec.DLQID, rec.EventID, rec.TableName, rec.PKValue, marshalJSON(rec.Payload), rec.ErrorMsg, rec.RetryCount, rec.Status, formatSQLiteUTC(rec.CreatedAt))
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
	_, err := execLeaderWrite(ctx, a.db, "_sync_leader_lease", "sqlite", `UPDATE _sync_dlq SET status = ?, retry_count = ?, error_msg = ? WHERE dlq_id = ?`, status, retryCount, errMsg, dlqID)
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
	_, err := execLeaderWrite(ctx, a.db, "_sync_leader_lease", "sqlite", `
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

var _ ExtendedPruneAdapter = (*SQLiteAdapter)(nil)

func (a *SQLiteAdapter) sqliteExecChunkedDelete(ctx context.Context, chunkSize int, query string, args ...any) (int64, error) {
	var total int64
	fullArgs := append(append([]any(nil), args...), chunkSize)
	for {
		if ctx.Err() != nil {
			return total, ctx.Err()
		}
		a.mu.Lock()
		res, err := execLeaderWrite(ctx, a.db, "_sync_leader_lease", "sqlite", query, fullArgs...)
		a.mu.Unlock()
		if err != nil {
			return total, err
		}
		n, _ := res.RowsAffected()
		total += n
		if n < int64(chunkSize) {
			break
		}
	}
	return total, nil
}

// PruneSidecar performs rowid-chunked cleanup across all bounded sidecar history & tombstone tables,
// comparing UTC ISO timestamps directly on indexed columns (no datetime() wrapper that defeats B-Tree indexes!)
// and using the indexed is_deleted column on _sync_row_meta (zero LIKE scans on active rows!).
func (a *SQLiteAdapter) PruneSidecar(ctx context.Context, policy SidecarPrunePolicy) (SidecarPruneReport, error) {
	var rep SidecarPruneReport
	chunk := normalizeGCChunkSize(policy.ChunkSize)

	if policy.MaxOutboxSeq > 0 && !policy.OutboxBefore.IsZero() {
		n, err := pruneOutbox(ctx, a.db, "sqlite", "_sync_leader_lease", "_sync_outbox", "_sync_config_store",
			formatSQLiteUTC(policy.OutboxBefore), min(chunk, DefaultGCChunkSize), false, policy)
		rep.OutboxDeleted += n
		if err != nil {
			return rep, err
		}
	}
	if !policy.ForceOutboxBefore.IsZero() {
		n, err := pruneOutbox(ctx, a.db, "sqlite", "_sync_leader_lease", "_sync_outbox", "_sync_config_store",
			formatSQLiteUTC(policy.ForceOutboxBefore), min(chunk, 500), true, policy)
		rep.OutboxDeleted += n
		if err != nil {
			return rep, err
		}
	}
	if !policy.AppliedBefore.IsZero() {
		n, err := a.sqliteExecChunkedDelete(ctx, chunk,
			`DELETE FROM _sync_applied_events WHERE rowid IN (SELECT rowid FROM _sync_applied_events WHERE applied_at < ? LIMIT ?)`,
			formatSQLiteUTC(policy.AppliedBefore))
		if err != nil {
			return rep, err
		}
		rep.AppliedDeleted = n
	}
	if !policy.ConflictBefore.IsZero() {
		cutoff := formatSQLiteUTC(policy.ConflictBefore)
		n, err := a.sqliteExecChunkedDelete(ctx, chunk,
			`DELETE FROM _sync_conflicts WHERE rowid IN (SELECT rowid FROM _sync_conflicts WHERE status IN ('AUTO_RESOLVED', 'RESOLVED') AND ((resolved_at IS NOT NULL AND resolved_at < ?) OR (resolved_at IS NULL AND created_at < ?)) LIMIT ?)`,
			cutoff, cutoff)
		if err != nil {
			return rep, err
		}
		rep.ConflictsDeleted = n
	}
	if !policy.DLQBefore.IsZero() {
		n, err := a.sqliteExecChunkedDelete(ctx, chunk,
			`DELETE FROM _sync_dlq WHERE rowid IN (SELECT rowid FROM _sync_dlq WHERE status IN ('RETRIED', 'DISMISSED') AND created_at < ? LIMIT ?)`,
			formatSQLiteUTC(policy.DLQBefore))
		if err != nil {
			return rep, err
		}
		rep.DLQDeleted = n
	}
	if !policy.TombstoneBefore.IsZero() {
		n, err := a.sqliteExecChunkedDelete(ctx, chunk,
			`DELETE FROM _sync_row_meta WHERE rowid IN (SELECT rowid FROM _sync_row_meta WHERE is_deleted = 1 AND updated_at < ? LIMIT ?)`,
			formatSQLiteUTC(policy.TombstoneBefore))
		if err != nil {
			return rep, err
		}
		rep.TombstonesDeleted = n
	}

	a.mu.Lock()
	_ = a.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM _sync_outbox`).Scan(&rep.OutboxBacklogRows)
	if policy.ReclaimSpace && rep.TotalDeleted() > 0 {
		_, _ = a.db.ExecContext(ctx, `PRAGMA incremental_vacuum(256)`)
	}
	a.mu.Unlock()
	return rep, nil
}

var _ LeaseStoreAdapter = (*SQLiteAdapter)(nil)

func (a *SQLiteAdapter) PingDB(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.db.PingContext(ctx)
}

func (a *SQLiteAdapter) TryAcquireOrRenewLeaseAt(ctx context.Context, leaseKey, holderID string, nowMs, ttlMs int64) (bool, int64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if nowMs <= 0 {
		if err := a.db.QueryRowContext(ctx, `SELECT CAST(strftime('%s','now') AS INTEGER) * 1000`).Scan(&nowMs); err != nil {
			nowMs = time.Now().UnixMilli()
		}
	}
	expiresAt := nowMs + ttlMs

	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		return false, 0, err
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()

	res, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO _sync_leader_lease(lease_key, holder_id, fencing_term, expires_at_ms, updated_at)
		VALUES (?, ?, 1, ?, CURRENT_TIMESTAMP)`, leaseKey, holderID, expiresAt)
	if err != nil {
		return false, 0, err
	}
	if n, _ := res.RowsAffected(); n == 1 {
		if err := tx.Commit(); err != nil {
			return false, 0, err
		}
		tx = nil
		return true, 1, nil
	}

	res, err = tx.ExecContext(ctx, `
		UPDATE _sync_leader_lease
		SET fencing_term = CASE WHEN holder_id = ? THEN fencing_term ELSE fencing_term + 1 END,
		    holder_id = ?,
		    expires_at_ms = ?,
		    updated_at = CURRENT_TIMESTAMP
		WHERE lease_key = ?
		  AND (holder_id = ? OR holder_id = '' OR expires_at_ms <= ?)`,
		holderID, holderID, expiresAt, leaseKey, holderID, nowMs)
	if err != nil {
		return false, 0, err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		_ = tx.Rollback()
		tx = nil
		return false, 0, nil
	}
	var term int64
	if err := tx.QueryRowContext(ctx, `SELECT fencing_term FROM _sync_leader_lease WHERE lease_key = ? AND holder_id = ?`, leaseKey, holderID).Scan(&term); err != nil {
		return false, 0, err
	}
	if err := tx.Commit(); err != nil {
		return false, 0, err
	}
	tx = nil
	return true, term, nil
}

func (a *SQLiteAdapter) ReleaseLease(ctx context.Context, leaseKey, holderID string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, err := a.db.ExecContext(ctx, `
		UPDATE _sync_leader_lease
		SET holder_id = '', expires_at_ms = 0, updated_at = CURRENT_TIMESTAMP
		WHERE lease_key = ? AND holder_id = ?`, leaseKey, holderID)
	return err
}

func (a *SQLiteAdapter) PruneHistory(ctx context.Context, maxOutboxSeq int64, outboxBefore, appliedBefore time.Time) (int64, int64, error) {
	rep, err := a.PruneSidecar(ctx, SidecarPrunePolicy{
		MaxOutboxSeq:  maxOutboxSeq,
		OutboxBefore:  outboxBefore,
		AppliedBefore: appliedBefore,
	})
	return rep.OutboxDeleted, rep.AppliedDeleted, err
}
