package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/topology"
)

type AuditSnapshot struct {
	tx          *sql.Tx
	bizTable    func(string) string
	metaTable   string
	outboxTable string
	quote       func(string) string
	placeholder func(int) string
	pkCols      []string
	pkTypes     map[string]LogicalType
	lookupType  LogicalType
	unlock      func()
}

var ErrAuditSnapshotUnsupported = fmt.Errorf("adapter does not support a consistent audit snapshot")

// OpenAuditSnapshot keeps business pages and ownership reads in a single database snapshot.
func OpenAuditSnapshot(ctx context.Context, db DBAdapter, rule *rules.SyncRule) (*AuditSnapshot, error) {
	return openReadSnapshot(ctx, db, rule, false)
}

// OpenOnlineSnapshot keeps the read view alive across requests. File-backed
// SQLite uses a separate connection so the write adapter can continue in WAL mode.
func OpenOnlineSnapshot(ctx context.Context, db DBAdapter, rule *rules.SyncRule) (*AuditSnapshot, error) {
	return openReadSnapshot(ctx, db, rule, true)
}

func openReadSnapshot(ctx context.Context, db DBAdapter, rule *rules.SyncRule, online bool) (*AuditSnapshot, error) {
	if rule == nil {
		return nil, fmt.Errorf("open read snapshot: rule is nil")
	}
	cols, err := ParsePrimaryKeys(rule.PrimaryKey)
	if err != nil {
		return nil, err
	}
	var pool *sql.DB
	var release func()
	view := &AuditSnapshot{pkCols: cols}
	if rule.OwnerLookup != nil {
		if inspector, ok := db.(SchemaIntrospectAdapter); ok {
			view.lookupType = resolvePKColumnTypes(ctx, inspector, rule.OwnerLookup.Table)[strings.ToLower(rule.OwnerLookup.KeyColumn)]
		}
	}
	options := &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead}
	switch a := db.(type) {
	case *MySQLAdapter:
		pool, view.bizTable = a.db, quoteMySQLIdent
		view.quote, view.placeholder = quoteMySQLIdent, mysqlPlaceholder
		view.metaTable, view.pkTypes = a.sysTable("_sync_row_meta"), a.cachedPKColTypes(ctx, rule.TableName)
		view.outboxTable = a.sysTable("_sync_outbox")
	case *PostgresAdapter:
		pool, view.bizTable = a.db, a.bizTable
		view.quote, view.placeholder = quotePGIdent, pgPlaceholder
		view.metaTable, view.pkTypes = a.sysTable("_sync_row_meta"), a.cachedPKColTypes(ctx, rule.TableName)
		view.outboxTable = a.sysTable("_sync_outbox")
	case *SQLiteAdapter:
		pool, view.bizTable = a.db, quoteSQLiteIdent
		view.quote, view.placeholder = quoteSQLiteIdent, sqlitePlaceholder
		view.metaTable, view.pkTypes = "_sync_row_meta", a.cachedPKColTypes(ctx, rule.TableName)
		view.outboxTable = "_sync_outbox"
		options.Isolation = sql.LevelDefault
		// Open an isolated read-only WAL connection for ANY file-backed SQLite DB (not just online=true)
		// so full-table Merkle/audit scans never hold a.mu.Lock() and stall concurrent sync writers!
		if !strings.Contains(a.dsn, ":memory:") && !strings.Contains(a.dsn, "mode=memory") {
			pool, err = sql.Open("sqlite", a.dsn)
			if err != nil {
				return nil, err
			}
			pool.SetMaxOpenConns(1)
			release = func() { _ = pool.Close() }
		} else {
			a.mu.Lock()
			release = a.mu.Unlock
		}
	default:
		return nil, fmt.Errorf("%w: %s", ErrAuditSnapshotUnsupported, db.DriverName())
	}
	if release != nil {
		// Return the connection before releasing its pool or adapter lock.
		view.unlock = release
	}
	if view.tx, err = pool.BeginTx(ctx, options); err != nil {
		if release != nil {
			release()
		}
		return nil, err
	}
	if _, isMySQL := db.(*MySQLAdapter); isMySQL {
		if err := checkMySQLBinlogSource(ctx, view.tx); err != nil {
			view.Close()
			return nil, err
		}
	}
	return view, nil
}

func (v *AuditSnapshot) OutboxPosition(ctx context.Context) (int64, error) {
	var seq int64
	err := v.tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(seq_id),0) FROM "+v.outboxTable).Scan(&seq)
	return seq, err
}

func (v *AuditSnapshot) ReadRowVersions(ctx context.Context, table string, keys []string) (map[string]model.SnapshotRowVersion, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	versions := make(map[string]model.SnapshotRowVersion, len(keys))
	const chunkSize = 400
	for start := 0; start < len(keys); start += chunkSize {
		end := start + chunkSize
		if end > len(keys) {
			end = len(keys)
		}
		chunk := keys[start:end]
		args := make([]any, 1, len(chunk)+1)
		args[0] = table
		binds := make([]string, len(chunk))
		for i, key := range chunk {
			args = append(args, key)
			binds[i] = v.placeholder(i + 2)
		}
		query := "SELECT pk_value, last_hlc, last_origin_node, last_origin_level, COALESCE(last_origin_priority,0), COALESCE(col_stamps_json,'{}') FROM " +
			v.metaTable + " WHERE table_name=" + v.placeholder(1) + " AND pk_value IN (" + strings.Join(binds, ",") + ")"
		rows, err := v.tx.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var key, timestamp, encoded string
			var version model.SnapshotRowVersion
			if err := rows.Scan(&key, &timestamp, &version.OriginNode, &version.OriginLevel, &version.OriginPriority, &encoded); err != nil {
				rows.Close()
				return nil, err
			}
			version.HLC, err = hlc.Parse(timestamp)
			if err != nil {
				rows.Close()
				return nil, fmt.Errorf("snapshot version for %s/%s: %w", table, key, err)
			}
			if version.HLC.IsZero() {
				continue
			}
			if err := json.Unmarshal([]byte(encoded), &version.ColStamps); err != nil {
				rows.Close()
				return nil, fmt.Errorf("snapshot column versions for %s/%s: %w", table, key, err)
			}
			if _, deleted := version.ColStamps[conflict.DeletedMetaSentinel]; !deleted {
				versions[key] = version
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
	}
	return versions, nil
}

func (v *AuditSnapshot) Close() {
	_ = v.tx.Rollback()
	if v.unlock != nil {
		v.unlock()
	}
}

func (v *AuditSnapshot) ReadPage(ctx context.Context, table, after string, limit int) ([]map[string]any, error) {
	if err := ValidateIdentifier(table); err != nil {
		return nil, err
	}
	var args []any
	query := "SELECT * FROM " + v.bizTable(table)
	if after != "" {
		parts, err := SplitPKValue(after, v.pkCols)
		if err != nil {
			return nil, err
		}
		var ok bool
		args, ok = CoercePKValues(v.pkCols, parts, v.pkTypes)
		if !ok {
			return nil, fmt.Errorf("invalid primary key cursor for %s", table)
		}
		query += " WHERE " + BuildNativePKCursorWhere(v.quote, v.placeholder, v.pkCols, 1)
	}
	query += " ORDER BY " + BuildNativePKOrderClause(v.quote, v.pkCols) + " LIMIT " + v.placeholder(len(args)+1)
	rows, err := v.tx.QueryContext(ctx, query, append(args, limit)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanDynamicRows(rows)
}

func (v *AuditSnapshot) ResolveOwners(ctx context.Context, rule *rules.SyncRule, topo *topology.Topology, nodeID string, rows []map[string]any, keys []string) (map[string]string, error) {
	owners := make(map[string]string, len(rows))
	mode := rule.EffectiveOwnerMode()
	if mode == rules.OwnerModeColumn {
		for i, row := range rows {
			owners[keys[i]] = rule.ResolveOwnerNodeWithTopo(row, topo)
		}
		return owners, nil
	}
	if lookup := rule.OwnerLookup; mode == rules.OwnerModeLookup && lookup != nil && len(rows) > 0 {
		for _, name := range []string{lookup.Table, lookup.KeyColumn, lookup.ValueColumn} {
			if err := ValidateIdentifier(name); err != nil {
				return nil, err
			}
		}
		ownerKeys := make([]string, len(rows))
		for i, row := range rows {
			ownerKeys[i] = rule.ExtractOwnerKey(row)
		}
		valCast := "CAST(" + v.quote(lookup.ValueColumn) + " AS TEXT)"
		if v.quote("a") == "`a`" {
			valCast = "CAST(" + v.quote(lookup.ValueColumn) + " AS CHAR)"
		}
		prefix := "SELECT " + valCast + " FROM " + v.bizTable(lookup.Table) +
			" WHERE " + v.quote(lookup.KeyColumn) + "="
		values, err := v.readOwnerColumns(ctx, ownerKeys, func(key string, param int) (string, []any) {
			arg, ok := coerceLookupKey(key, v.lookupType)
			if key == "" || !ok {
				return "", nil
			}
			return prefix + v.placeholder(param) + " LIMIT 1", []any{arg}
		})
		if err != nil {
			return nil, err
		}
		for i, key := range ownerKeys {
			if owner := rule.ResolveOwnerCode(strings.TrimSpace(values[key]), topo); owner != "" {
				owners[keys[i]] = owner
			}
		}
	}
	missing := make([]string, 0, len(keys)-len(owners))
	for _, key := range keys {
		if _, ok := owners[key]; !ok {
			missing = append(missing, key)
		}
	}
	values, err := v.readOwnerColumns(ctx, missing, func(key string, param int) (string, []any) {
		return "SELECT owner_node_id FROM " + v.metaTable + " WHERE table_name=" + v.placeholder(param) +
			" AND pk_value=" + v.placeholder(param+1), []any{rule.TableName, key}
	})
	if err != nil {
		return nil, err
	}
	defaultOwner := ""
	if mode == rules.OwnerModeAutoOrigin || !rule.CascadeToDescendants || len(topo.ChildrenOf(nodeID)) == 0 {
		defaultOwner = nodeID
	}
	for _, key := range missing {
		owner := values[key]
		if owner == "" {
			owner = defaultOwner
		}
		owners[key] = owner
	}
	return owners, nil
}

// Batch scalar lookups without changing the database's key comparison or losing
// the input spelling when a collation or numeric conversion matches another value.
func (v *AuditSnapshot) readOwnerColumns(ctx context.Context, keys []string, lookup func(string, int) (string, []any)) (map[string]string, error) {
	const chunkSize = 100
	out := make(map[string]string, len(keys))
	for start := 0; start < len(keys); start += chunkSize {
		chunk := keys[start:min(start+chunkSize, len(keys))]
		queries := make([]string, 0, len(chunk))
		args := make([]any, 0, len(chunk))
		matched := make([]string, 0, len(chunk))
		for _, key := range chunk {
			if _, seen := out[key]; seen {
				continue
			}
			out[key] = ""
			query, binds := lookup(key, len(args)+1)
			if query != "" {
				queries = append(queries, "("+query+")")
				args = append(args, binds...)
				matched = append(matched, key)
			}
		}
		if len(matched) == 0 {
			continue
		}
		values := make([]sql.NullString, len(matched))
		dest := make([]any, len(values))
		for i := range values {
			dest[i] = &values[i]
		}
		if err := v.tx.QueryRowContext(ctx, "SELECT "+strings.Join(queries, ","), args...).Scan(dest...); err != nil {
			return nil, err
		}
		for i, key := range matched {
			out[key] = values[i].String
		}
	}
	return out, nil
}
