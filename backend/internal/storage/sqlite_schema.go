package storage

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strings"
)

var (
	_ SchemaIntrospectAdapter  = (*SQLiteAdapter)(nil)
	_ TriggerCoverageInspector = (*SQLiteAdapter)(nil)
)

func (a *SQLiteAdapter) GetTablePrimaryKeys(ctx context.Context, tableName string) ([]string, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.getTablePrimaryKeysLocked(ctx, tableName)
}

func (a *SQLiteAdapter) getTablePrimaryKeysLocked(ctx context.Context, tableName string) ([]string, error) {
	rows, err := a.db.QueryContext(ctx, fmt.Sprintf(`PRAGMA table_info("%s")`, tableName))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	type pkEntry struct {
		ord  int
		name string
	}
	var entries []pkEntry
	for rows.Next() {
		var cid, notnull, pk int
		var name, ctype string
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			return nil, err
		}
		if pk > 0 {
			entries = append(entries, pkEntry{ord: pk, name: name})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].ord < entries[j].ord })
	pks := make([]string, len(entries))
	for i, e := range entries {
		pks[i] = e.name
	}
	return pks, nil
}

func (a *SQLiteAdapter) GetTableSchema(ctx context.Context, tableName string) (*TableSchema, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()

	rows, err := a.db.QueryContext(ctx, fmt.Sprintf(`PRAGMA table_info("%s")`, tableName))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	type pkEntry struct {
		ord  int
		name string
	}
	var (
		cols      []ColumnSchema
		pkEntries []pkEntry
	)
	for rows.Next() {
		var cid, notnull, pk int
		var name, ctype string
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			return nil, err
		}
		lt, maxLen, prec, scale := ClassifyRawSQLType(ctype)
		normDef := ""
		if dflt.Valid {
			normDef = NormalizeSafeDefault(dflt.String, lt)
		}
		cols = append(cols, ColumnSchema{
			Name:        name,
			LogicalType: lt,
			RawType:     ctype,
			MaxLen:      maxLen,
			Precision:   prec,
			Scale:       scale,
			Nullable:    notnull == 0 && pk == 0,
			DefaultVal:  normDef,
			OrdinalPos:  cid + 1,
		})
		if pk > 0 {
			pkEntries = append(pkEntries, pkEntry{ord: pk, name: name})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(cols) == 0 {
		return nil, nil
	}

	sort.Slice(pkEntries, func(i, j int) bool { return pkEntries[i].ord < pkEntries[j].ord })
	pks := make([]string, len(pkEntries))
	for i, e := range pkEntries {
		pks[i] = e.name
	}

	// Detect AUTOINCREMENT from sqlite_master table DDL
	hasAutoIncPK := false
	var createSQL sql.NullString
	_ = a.db.QueryRowContext(ctx, `SELECT sql FROM sqlite_master WHERE type='table' AND name=?`, tableName).Scan(&createSQL)
	if len(pks) == 1 && createSQL.Valid && strings.Contains(strings.ToUpper(createSQL.String), "AUTOINCREMENT") {
		hasAutoIncPK = true
		for i := range cols {
			if strings.EqualFold(cols[i].Name, pks[0]) {
				cols[i].AutoInc = true
				break
			}
		}
	}

	// Foreign keys: drain and CLOSE fkRows BEFORE issuing any secondary getTablePrimaryKeysLocked queries,
	// because SQLite uses SetMaxOpenConns(1) and nested QueryContext on an open Rows self-deadlocks!
	var fks []ForeignKeyRef
	type rawFKRow struct {
		id, seq             int
		refTbl, fromCol     string
		targetCol           string
	}
	var rawFKs []rawFKRow
	fkRows, err := a.db.QueryContext(ctx, fmt.Sprintf(`PRAGMA foreign_key_list("%s")`, tableName))
	if err != nil {
		return nil, fmt.Errorf("inspect sqlite foreign keys on %s: %w", tableName, err)
	}
	for fkRows.Next() {
		var id, seq int
		var refTbl, fromCol, onUpd, onDel, match string
		var toCol sql.NullString
		if sErr := fkRows.Scan(&id, &seq, &refTbl, &fromCol, &toCol, &onUpd, &onDel, &match); sErr != nil {
			_ = fkRows.Close()
			return nil, fmt.Errorf("scan sqlite foreign key on %s: %w", tableName, sErr)
		}
		rawFKs = append(rawFKs, rawFKRow{
			id:        id,
			seq:       seq,
			refTbl:    refTbl,
			fromCol:   fromCol,
			targetCol: toCol.String,
		})
	}
	if rErr := fkRows.Err(); rErr != nil {
		_ = fkRows.Close()
		return nil, fmt.Errorf("iterate sqlite foreign keys on %s: %w", tableName, rErr)
	}
	_ = fkRows.Close()
	if len(rawFKs) > 0 {
		fkMap := make(map[int]*ForeignKeyRef)
		var fkIDs []int
		refPKCache := make(map[string][]string)
		for _, r := range rawFKs {
			targetCol := r.targetCol
			if targetCol == "" {
				refPKs, cached := refPKCache[r.refTbl]
				if !cached {
					if pks, pkErr := a.getTablePrimaryKeysLocked(ctx, r.refTbl); pkErr == nil {
						refPKs = pks
					}
					refPKCache[r.refTbl] = refPKs
				}
				if r.seq < len(refPKs) {
					targetCol = refPKs[r.seq]
				}
			}
			if targetCol == "" {
				continue
			}
			ref, ok := fkMap[r.id]
			if !ok {
				ref = &ForeignKeyRef{ConstraintName: fmt.Sprintf("fk_%s_%d", tableName, r.id), RefTable: r.refTbl}
				fkMap[r.id] = ref
				fkIDs = append(fkIDs, r.id)
			}
			ref.Columns = append(ref.Columns, r.fromCol)
			ref.RefColumns = append(ref.RefColumns, targetCol)
		}
		sort.Ints(fkIDs)
		for _, id := range fkIDs {
			fks = append(fks, *fkMap[id])
		}
	}

	// Non-primary indexes
	var idxs []IndexSchema
	type rawIdx struct {
		name   string
		unique bool
	}
	var rawIdxs []rawIdx
	idxRows, err := a.db.QueryContext(ctx, fmt.Sprintf(`PRAGMA index_list("%s")`, tableName))
	if err != nil {
		return nil, fmt.Errorf("inspect sqlite indexes on %s: %w", tableName, err)
	}
	for idxRows.Next() {
		var seq, uniq, partial int
		var name, origin string
		if sErr := idxRows.Scan(&seq, &name, &uniq, &origin, &partial); sErr != nil {
			_ = idxRows.Close()
			return nil, fmt.Errorf("scan sqlite index on %s: %w", tableName, sErr)
		}
		if origin == "pk" || strings.HasPrefix(name, "sqlite_autoindex_") || partial != 0 {
			continue
		}
		rawIdxs = append(rawIdxs, rawIdx{name: name, unique: uniq == 1})
	}
	if rErr := idxRows.Err(); rErr != nil {
		_ = idxRows.Close()
		return nil, fmt.Errorf("iterate sqlite indexes on %s: %w", tableName, rErr)
	}
	_ = idxRows.Close()
	for _, ri := range rawIdxs {
		if ValidateIdentifier(ri.name) != nil {
			continue
		}
		infoRows, err := a.db.QueryContext(ctx, fmt.Sprintf(`PRAGMA index_info("%s")`, ri.name))
		if err != nil {
			return nil, fmt.Errorf("inspect sqlite index_info %s on %s: %w", ri.name, tableName, err)
		}
		var idxCols []string
		hasExprCol := false
		for infoRows.Next() {
			var seqno, cid int
			var cname sql.NullString
			if sErr := infoRows.Scan(&seqno, &cid, &cname); sErr != nil {
				_ = infoRows.Close()
				return nil, fmt.Errorf("scan sqlite index_info %s on %s: %w", ri.name, tableName, sErr)
			}
			if cid < 0 || !cname.Valid || cname.String == "" {
				hasExprCol = true
				continue
			}
			idxCols = append(idxCols, cname.String)
		}
		if rErr := infoRows.Err(); rErr != nil {
			_ = infoRows.Close()
			return nil, fmt.Errorf("iterate sqlite index_info %s on %s: %w", ri.name, tableName, rErr)
		}
		_ = infoRows.Close()
		if !hasExprCol && len(idxCols) > 0 {
			idxs = append(idxs, IndexSchema{Name: ri.name, Columns: idxCols, Unique: ri.unique})
		}
	}

	return &TableSchema{
		TableName:    tableName,
		SourceDriver: a.DriverName(),
		Columns:      cols,
		PrimaryKeys:  pks,
		ForeignKeys:  fks,
		Indexes:      idxs,
		HasAutoIncPK: hasAutoIncPK,
	}, nil
}

func (a *SQLiteAdapter) GetForeignKeyDeps(ctx context.Context) (map[string][]string, error) {
	tables, err := a.ListTables(ctx)
	if err != nil {
		return nil, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	deps := make(map[string][]string)
	for _, tbl := range tables {
		if ValidateIdentifier(tbl) != nil {
			continue
		}
		rows, err := a.db.QueryContext(ctx, fmt.Sprintf(`PRAGMA foreign_key_list("%s")`, tbl))
		if err != nil {
			return nil, fmt.Errorf("inspect sqlite foreign keys on %s: %w", tbl, err)
		}
		seen := make(map[string]bool)
		for rows.Next() {
			var id, seq int
			var refTbl, fromCol, onUpd, onDel, match string
			var toCol sql.NullString
			if err := rows.Scan(&id, &seq, &refTbl, &fromCol, &toCol, &onUpd, &onDel, &match); err != nil {
				rows.Close()
				return nil, fmt.Errorf("scan sqlite foreign keys on %s: %w", tbl, err)
			}
			if refTbl != "" && !seen[refTbl] {
				seen[refTbl] = true
				// Keep self-referencing FKs (refTbl == tbl) so batch_engine forces single-shard arrival order.
				deps[tbl] = append(deps[tbl], refTbl)
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, fmt.Errorf("iterate sqlite foreign keys on %s: %w", tbl, err)
		}
		rows.Close()
	}
	return deps, nil
}

func (a *SQLiteAdapter) BuildCreateTableDDL(schema *TableSchema) ([]string, error) {
	return BuildSQLiteCreateTableDDL(schema)
}

func (a *SQLiteAdapter) BuildAddColumnDDL(tableName string, col ColumnSchema) (string, error) {
	return BuildSQLiteAddColumnDDL(tableName, col)
}

// ListManagedTriggerTables returns all business tables that currently have all 3 managed TreeSync triggers
// (_sync_trg_<table>_ai / _au / _ad) installed in O(1) sqlite_master query.
func (a *SQLiteAdapter) ListManagedTriggerTables(ctx context.Context) (map[string]bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	rows, err := a.db.QueryContext(ctx, `
		SELECT tbl_name, COUNT(*)
		FROM sqlite_master
		WHERE type = 'trigger' AND name LIKE '\_sync\_trg\_%' ESCAPE '\'
		GROUP BY tbl_name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]bool)
	for rows.Next() {
		var tbl string
		var cnt int
		if err := rows.Scan(&tbl, &cnt); err != nil {
			return nil, err
		}
		if cnt >= 3 {
			out[tbl] = true
		}
	}
	return out, rows.Err()
}
