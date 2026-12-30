package storage

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

var (
	_ SchemaIntrospectAdapter     = (*MySQLAdapter)(nil)
	_ SchemaModifyAdapter         = (*MySQLAdapter)(nil)
	_ SourceAwareSchemaDDLAdapter = (*MySQLAdapter)(nil)
	_ TriggerCoverageInspector    = (*MySQLAdapter)(nil)
	_ BatchTableSummaryAdapter    = (*MySQLAdapter)(nil)
)

func (a *MySQLAdapter) GetTablePrimaryKeys(ctx context.Context, tableName string) ([]string, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	rows, err := a.db.QueryContext(ctx, `
		SELECT COLUMN_NAME
		FROM information_schema.KEY_COLUMN_USAGE
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND CONSTRAINT_NAME = 'PRIMARY'
		ORDER BY ORDINAL_POSITION`, tableName)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var pks []string
	for rows.Next() {
		var col string
		if err := rows.Scan(&col); err != nil {
			return nil, err
		}
		pks = append(pks, col)
	}
	return pks, rows.Err()
}

func (a *MySQLAdapter) GetTableSchema(ctx context.Context, tableName string) (*TableSchema, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	rows, err := a.db.QueryContext(ctx, `
		SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_DEFAULT, EXTRA, COLUMN_COMMENT, ORDINAL_POSITION
		FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?
		ORDER BY ORDINAL_POSITION`, tableName)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var cols []ColumnSchema
	for rows.Next() {
		var (
			name, colType, isNull, extra, comment string
			defVal                                sql.NullString
			ord                                   int
		)
		if err := rows.Scan(&name, &colType, &isNull, &defVal, &extra, &comment, &ord); err != nil {
			return nil, err
		}
		lt, maxLen, prec, scale := ClassifyRawSQLType(colType)
		extraLower := strings.ToLower(extra)
		autoInc := strings.Contains(extraLower, "auto_increment")
		generated := strings.Contains(extraLower, "generated") && (strings.Contains(extraLower, "virtual") || strings.Contains(extraLower, "stored") || strings.Contains(extraLower, "persistent"))
		onUpdate := NormalizeSafeMySQLOnUpdate(extra)
		normDef := ""
		if defVal.Valid && !autoInc && !generated {
			normDef = NormalizeSafeDefault(defVal.String, lt)
		}
		cols = append(cols, ColumnSchema{
			Name:        name,
			LogicalType: lt,
			RawType:     colType,
			MaxLen:      maxLen,
			Precision:   prec,
			Scale:       scale,
			Nullable:    strings.EqualFold(isNull, "YES"),
			DefaultVal:  normDef,
			AutoInc:     autoInc,
			Generated:   generated,
			OnUpdate:    onUpdate,
			Comment:     comment,
			OrdinalPos:  ord,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(cols) == 0 {
		return nil, nil
	}

	pks, err := a.GetTablePrimaryKeys(ctx, tableName)
	if err != nil {
		return nil, err
	}

	hasAutoIncPK := false
	for _, c := range cols {
		if c.AutoInc && isPKCol(pks, c.Name) {
			hasAutoIncPK = true
			break
		}
	}

	// Foreign keys
	var fks []ForeignKeyRef
	fkRows, err := a.db.QueryContext(ctx, `
		SELECT CONSTRAINT_NAME, COLUMN_NAME, REFERENCED_TABLE_NAME, REFERENCED_COLUMN_NAME
		FROM information_schema.KEY_COLUMN_USAGE
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?
		  AND REFERENCED_TABLE_SCHEMA = DATABASE()
		  AND REFERENCED_TABLE_NAME IS NOT NULL
		ORDER BY CONSTRAINT_NAME, ORDINAL_POSITION`, tableName)
	if err != nil {
		return nil, fmt.Errorf("inspect mysql foreign keys on %s: %w", tableName, err)
	}
	defer fkRows.Close()
	fkMap := make(map[string]*ForeignKeyRef)
	var fkOrder []string
	for fkRows.Next() {
		var cname, col, refTbl, refCol string
		if sErr := fkRows.Scan(&cname, &col, &refTbl, &refCol); sErr != nil {
			return nil, fmt.Errorf("scan mysql foreign key on %s: %w", tableName, sErr)
		}
		ref, ok := fkMap[cname]
		if !ok {
			ref = &ForeignKeyRef{ConstraintName: cname, RefTable: refTbl}
			fkMap[cname] = ref
			fkOrder = append(fkOrder, cname)
		}
		ref.Columns = append(ref.Columns, col)
		ref.RefColumns = append(ref.RefColumns, refCol)
	}
	if rErr := fkRows.Err(); rErr != nil {
		return nil, fmt.Errorf("iterate mysql foreign keys on %s: %w", tableName, rErr)
	}
	for _, cname := range fkOrder {
		fks = append(fks, *fkMap[cname])
	}

	// Non-primary indexes (preserve SUB_PART prefix lengths and INDEX_TYPE; skip functional indexes with NULL COLUMN_NAME)
	var idxs []IndexSchema
	idxRows, err := a.db.QueryContext(ctx, `
		SELECT INDEX_NAME, NON_UNIQUE, COLUMN_NAME, SUB_PART, INDEX_TYPE
		FROM information_schema.STATISTICS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND INDEX_NAME != 'PRIMARY'
		ORDER BY INDEX_NAME, SEQ_IN_INDEX`, tableName)
	if err != nil {
		return nil, fmt.Errorf("inspect mysql indexes on %s: %w", tableName, err)
	}
	defer idxRows.Close()
	idxMap := make(map[string]*IndexSchema)
	invalidIdx := make(map[string]bool)
	var idxOrder []string
	for idxRows.Next() {
		var (
			idxName, idxType string
			colName          sql.NullString
			subPart          sql.NullInt64
			nonUnique        int
		)
		if sErr := idxRows.Scan(&idxName, &nonUnique, &colName, &subPart, &idxType); sErr != nil {
			return nil, fmt.Errorf("scan mysql index on %s: %w", tableName, sErr)
		}
		if !colName.Valid || strings.TrimSpace(colName.String) == "" {
			// MySQL 8 functional index expression: skip this index cleanly without aborting remaining indexes.
			invalidIdx[idxName] = true
			continue
		}
		idx, ok := idxMap[idxName]
		if !ok {
			idx = &IndexSchema{
				Name:      idxName,
				Unique:    nonUnique == 0,
				IndexType: strings.ToUpper(strings.TrimSpace(idxType)),
			}
			idxMap[idxName] = idx
			idxOrder = append(idxOrder, idxName)
		}
		idx.Columns = append(idx.Columns, colName.String)
		sp := 0
		if subPart.Valid && subPart.Int64 > 0 {
			sp = int(subPart.Int64)
		}
		idx.SubParts = append(idx.SubParts, sp)
	}
	if rErr := idxRows.Err(); rErr != nil {
		return nil, fmt.Errorf("iterate mysql indexes on %s: %w", tableName, rErr)
	}
	for _, name := range idxOrder {
		if invalidIdx[name] {
			continue
		}
		idx := idxMap[name]
		hasSubPart := false
		for _, sp := range idx.SubParts {
			if sp > 0 {
				hasSubPart = true
				break
			}
		}
		if !hasSubPart {
			idx.SubParts = nil
		}
		idxs = append(idxs, *idx)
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

func (a *MySQLAdapter) GetForeignKeyDeps(ctx context.Context) (map[string][]string, error) {
	rows, err := a.db.QueryContext(ctx, `
		SELECT DISTINCT TABLE_NAME, REFERENCED_TABLE_NAME
		FROM information_schema.KEY_COLUMN_USAGE
		WHERE TABLE_SCHEMA = DATABASE()
		  AND REFERENCED_TABLE_SCHEMA = DATABASE()
		  AND REFERENCED_TABLE_NAME IS NOT NULL
		  AND TABLE_NAME NOT LIKE '!_sync!_%' ESCAPE '!'`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	deps := make(map[string][]string)
	for rows.Next() {
		var child, parent string
		if err := rows.Scan(&child, &parent); err != nil {
			return nil, err
		}
		// Keep self-referencing FKs (child == parent) so batch_engine forces single-shard arrival order;
		// SortTablesByFKDeps / ComputeFKLevelsChecked skip self-edges during cross-table topological sort.
		deps[child] = append(deps[child], parent)
	}
	return deps, rows.Err()
}

func (a *MySQLAdapter) BuildCreateTableDDL(schema *TableSchema) ([]string, error) {
	return BuildMySQLCreateTableDDL(a.serverInfo, schema)
}

func (a *MySQLAdapter) BuildAddColumnDDL(tableName string, col ColumnSchema) (string, error) {
	return BuildMySQLAddColumnDDL(a.serverInfo, tableName, col)
}

func (a *MySQLAdapter) BuildAddColumnDDLWithSource(sourceDriver, tableName string, col ColumnSchema) (string, error) {
	return BuildMySQLAddColumnDDLWithSource(a.serverInfo, sourceDriver, tableName, col)
}

func (a *MySQLAdapter) BuildModifyColumnDDL(tableName string, targetCol, desiredCol ColumnSchema) ([]string, error) {
	return BuildMySQLModifyColumnDDL(a.serverInfo, "", tableName, targetCol, desiredCol)
}

func (a *MySQLAdapter) BuildModifyColumnDDLWithSource(sourceDriver, tableName string, targetCol, desiredCol ColumnSchema) ([]string, error) {
	return BuildMySQLModifyColumnDDL(a.serverInfo, sourceDriver, tableName, targetCol, desiredCol)
}

// ListManagedTriggerTables returns all business tables that currently have all 3 managed TreeSync triggers
// (INSERT, UPDATE, DELETE) installed in O(1) catalog query.
func (a *MySQLAdapter) ListManagedTriggerTables(ctx context.Context) (map[string]bool, error) {
	rows, err := a.db.QueryContext(ctx, `
		SELECT EVENT_OBJECT_TABLE, COUNT(DISTINCT EVENT_MANIPULATION)
		FROM information_schema.TRIGGERS
		WHERE TRIGGER_SCHEMA = DATABASE()
		  AND ACTION_TIMING = 'AFTER'
		  AND (TRIGGER_NAME LIKE '!_sync!_trg!_%' ESCAPE '!' OR TRIGGER_NAME LIKE '!_sync!_gen!_%' ESCAPE '!')
		GROUP BY EVENT_OBJECT_TABLE`)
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

// ListTableSummaries loads every non-_sync_* base table's columns, primary keys, and auto_increment PK flag
// in exactly 2 catalog queries (replacing 1 + 5*N N+1 queries on 100~1000+ table MySQL/MariaDB databases).
func (a *MySQLAdapter) ListTableSummaries(ctx context.Context) ([]TableSummary, error) {
	colRows, err := a.db.QueryContext(ctx, `
		SELECT c.TABLE_NAME, c.COLUMN_NAME, COALESCE(c.EXTRA, '')
		FROM information_schema.TABLES t
		JOIN information_schema.COLUMNS c
		  ON c.TABLE_SCHEMA = t.TABLE_SCHEMA AND c.TABLE_NAME = t.TABLE_NAME
		WHERE t.TABLE_SCHEMA = DATABASE()
		  AND t.TABLE_TYPE = 'BASE TABLE'
		  AND t.TABLE_NAME NOT LIKE '!_sync!_%' ESCAPE '!'
		  AND COALESCE(c.EXTRA, '') NOT LIKE '%GENERATED%'
		ORDER BY c.TABLE_NAME, c.ORDINAL_POSITION`)
	if err != nil {
		return nil, err
	}
	defer colRows.Close()

	var order []string
	byTable := make(map[string]*TableSummary)
	autoIncCols := make(map[string]map[string]bool)
	for colRows.Next() {
		var tbl, col, extra string
		if err := colRows.Scan(&tbl, &col, &extra); err != nil {
			return nil, err
		}
		ts, ok := byTable[tbl]
		if !ok {
			ts = &TableSummary{Name: tbl}
			byTable[tbl] = ts
			order = append(order, tbl)
		}
		ts.Columns = append(ts.Columns, col)
		if strings.Contains(strings.ToLower(extra), "auto_increment") {
			m := autoIncCols[tbl]
			if m == nil {
				m = make(map[string]bool, 1)
				autoIncCols[tbl] = m
			}
			m[strings.ToLower(col)] = true
		}
	}
	if err := colRows.Err(); err != nil {
		return nil, err
	}
	if len(order) == 0 {
		return nil, nil
	}

	pkRows, err := a.db.QueryContext(ctx, `
		SELECT TABLE_NAME, COLUMN_NAME
		FROM information_schema.KEY_COLUMN_USAGE
		WHERE TABLE_SCHEMA = DATABASE()
		  AND CONSTRAINT_NAME = 'PRIMARY'
		  AND TABLE_NAME NOT LIKE '!_sync!_%' ESCAPE '!'
		ORDER BY TABLE_NAME, ORDINAL_POSITION`)
	if err != nil {
		return nil, err
	}
	defer pkRows.Close()
	for pkRows.Next() {
		var tbl, col string
		if err := pkRows.Scan(&tbl, &col); err != nil {
			return nil, err
		}
		if ts, ok := byTable[tbl]; ok {
			ts.PrimaryKeys = append(ts.PrimaryKeys, col)
			if autoIncCols[tbl][strings.ToLower(col)] {
				ts.HasAutoIncPK = true
			}
		}
	}
	if err := pkRows.Err(); err != nil {
		return nil, err
	}

	out := make([]TableSummary, 0, len(order))
	for _, tbl := range order {
		out = append(out, *byTable[tbl])
	}
	return out, nil
}
