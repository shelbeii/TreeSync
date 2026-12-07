package storage

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/topology"
)

type AuditSnapshot struct {
	tx          *sql.Tx
	bizTable    func(string) string
	metaTable   string
	quote       func(string) string
	placeholder func(int) string
	pkCols      []string
	pkTypes     map[string]LogicalType
	lookupType  LogicalType
	unlock      func()
}

// OpenAuditSnapshot keeps business pages and ownership reads in a single database snapshot.
func OpenAuditSnapshot(ctx context.Context, db DBAdapter, rule *rules.SyncRule) (*AuditSnapshot, error) {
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
	case *PostgresAdapter:
		pool, view.bizTable = a.db, a.bizTable
		view.quote, view.placeholder = quotePGIdent, pgPlaceholder
		view.metaTable, view.pkTypes = a.sysTable("_sync_row_meta"), a.cachedPKColTypes(ctx, rule.TableName)
	case *SQLiteAdapter:
		pool, view.bizTable = a.db, quoteSQLiteIdent
		view.quote, view.placeholder = quoteSQLiteIdent, sqlitePlaceholder
		view.metaTable, view.pkTypes = "_sync_row_meta", resolvePKColumnTypes(ctx, a, rule.TableName)
		options.Isolation = sql.LevelDefault
		a.mu.Lock()
		release = a.mu.Unlock
	default:
		return nil, fmt.Errorf("adapter %s does not support a consistent audit snapshot", db.DriverName())
	}
	if release != nil {
		// Release the adapter lock only after the snapshot returns the sole SQLite connection.
		view.unlock = release
	}
	if view.tx, err = pool.BeginTx(ctx, options); err != nil {
		if release != nil {
			release()
		}
		return nil, err
	}
	return view, nil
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
	for i, row := range rows {
		if mode == rules.OwnerModeColumn {
			owners[keys[i]] = rule.ResolveOwnerNodeWithTopo(row, topo)
			continue
		}
		var owner sql.NullString
		if mode == rules.OwnerModeLookup && rule.OwnerLookup != nil {
			lookup := rule.OwnerLookup
			for _, name := range []string{lookup.Table, lookup.KeyColumn, lookup.ValueColumn} {
				if err := ValidateIdentifier(name); err != nil {
					return nil, err
				}
			}
			key := rule.ExtractOwnerKey(row)
			if arg, ok := coerceLookupKey(key, v.lookupType); key != "" && ok {
				query := "SELECT " + v.quote(lookup.ValueColumn) + " FROM " + v.bizTable(lookup.Table) +
					" WHERE " + v.quote(lookup.KeyColumn) + "=" + v.placeholder(1) + " LIMIT 1"
				if err := v.tx.QueryRowContext(ctx, query, arg).Scan(&owner); err != nil && err != sql.ErrNoRows {
					return nil, err
				}
				if resolved := rule.ResolveOwnerCode(strings.TrimSpace(owner.String), topo); resolved != "" {
					owners[keys[i]] = resolved
					continue
				}
			}
		}
		owner = sql.NullString{}
		query := "SELECT owner_node_id FROM " + v.metaTable +
			" WHERE table_name=" + v.placeholder(1) + " AND pk_value=" + v.placeholder(2)
		if err := v.tx.QueryRowContext(ctx, query, rule.TableName, keys[i]).Scan(&owner); err != nil && err != sql.ErrNoRows {
			return nil, err
		}
		if owner.String == "" && (mode == rules.OwnerModeAutoOrigin || !rule.CascadeToDescendants || len(topo.ChildrenOf(nodeID)) == 0) {
			owner.String = nodeID
		}
		owners[keys[i]] = owner.String
	}
	return owners, nil
}
