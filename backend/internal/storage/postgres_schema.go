package storage

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

var (
	_ SchemaIntrospectAdapter  = (*PostgresAdapter)(nil)
	_ SchemaModifyAdapter      = (*PostgresAdapter)(nil)
	_ TriggerCoverageInspector = (*PostgresAdapter)(nil)
	_ BatchTableSummaryAdapter = (*PostgresAdapter)(nil)
)

func (a *PostgresAdapter) GetTablePrimaryKeys(ctx context.Context, tableName string) ([]string, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	rows, err := a.db.QueryContext(ctx, `
		SELECT a.attname
		FROM pg_index i
		JOIN pg_class c ON c.oid = i.indrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		JOIN unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) ON true
		JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum
		WHERE n.nspname = $1 AND c.relname = $2 AND i.indisprimary
		ORDER BY k.ord`, a.bizSchema, tableName)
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

func (a *PostgresAdapter) GetTableSchema(ctx context.Context, tableName string) (*TableSchema, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	genExpr := `'NEVER'`
	if a.supportsGeneratedColumns() {
		genExpr = `COALESCE(c.is_generated, 'NEVER')`
	}
	rows, err := a.db.QueryContext(ctx, `
		SELECT c.column_name,
		       c.data_type,
		       c.udt_name,
		       c.character_maximum_length,
		       c.numeric_precision,
		       c.numeric_scale,
		       c.datetime_precision,
		       c.is_nullable,
		       c.column_default,
		       c.is_identity,
		       `+genExpr+`,
		       c.ordinal_position,
		       COALESCE(pgd.description, '')
		FROM information_schema.columns c
		LEFT JOIN pg_catalog.pg_namespace ns ON ns.nspname = c.table_schema
		LEFT JOIN pg_catalog.pg_class cls ON cls.relnamespace = ns.oid AND cls.relname = c.table_name
		LEFT JOIN pg_catalog.pg_description pgd ON pgd.objoid = cls.oid AND pgd.objsubid = c.ordinal_position
		WHERE c.table_schema = $1 AND c.table_name = $2
		ORDER BY c.ordinal_position`, a.bizSchema, tableName)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var cols []ColumnSchema
	for rows.Next() {
		var (
			name, dataType, udtName, isNull, isIdent, isGen, comment string
			charLen, numPrec, numScale, dtPrec                       sql.NullInt64
			colDef                                                   sql.NullString
			ord                                                      int
		)
		if err := rows.Scan(&name, &dataType, &udtName, &charLen, &numPrec, &numScale, &dtPrec, &isNull, &colDef, &isIdent, &isGen, &ord, &comment); err != nil {
			return nil, err
		}
		rawType := dataType
		if strings.EqualFold(dataType, "USER-DEFINED") && udtName != "" {
			rawType = udtName
		}
		if dtPrec.Valid && dtPrec.Int64 >= 0 && dtPrec.Int64 <= 6 && !strings.Contains(rawType, "(") {
			lowDT := strings.ToLower(rawType)
			if lowDT == "timestamp with time zone" {
				rawType = fmt.Sprintf("timestamp(%d) with time zone", dtPrec.Int64)
			} else if lowDT == "timestamp without time zone" {
				rawType = fmt.Sprintf("timestamp(%d) without time zone", dtPrec.Int64)
			}
		}
		lt, maxLen, prec, scale := ClassifyRawSQLType(rawType)
		if charLen.Valid && charLen.Int64 > 0 {
			maxLen = int(charLen.Int64)
		}
		if lt == LogicalDecimal {
			if numPrec.Valid && numPrec.Int64 > 0 {
				prec = int(numPrec.Int64)
				if numScale.Valid && numScale.Int64 >= 0 {
					scale = int(numScale.Int64)
				}
			} else {
				// Unconstrained PostgreSQL NUMERIC (arbitrary precision).
				prec = 0
				scale = 0
			}
		}
		autoInc := strings.EqualFold(isIdent, "YES") || (colDef.Valid && strings.Contains(strings.ToLower(colDef.String), "nextval("))
		normDef := ""
		if colDef.Valid && !autoInc {
			normDef = NormalizeSafeDefault(colDef.String, lt)
		}
		cols = append(cols, ColumnSchema{
			Name:        name,
			LogicalType: lt,
			RawType:     rawType,
			MaxLen:      maxLen,
			Precision:   prec,
			Scale:       scale,
			Nullable:    strings.EqualFold(isNull, "YES"),
			DefaultVal:  normDef,
			AutoInc:     autoInc,
			Generated:   !strings.EqualFold(strings.TrimSpace(isGen), "NEVER") && strings.TrimSpace(isGen) != "",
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
		SELECT con.conname,
		       att.attname,
		       refc.relname,
		       refatt.attname
		FROM pg_constraint con
		JOIN pg_class c ON c.oid = con.conrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		JOIN pg_class refc ON refc.oid = con.confrelid
		JOIN pg_namespace refn ON refn.oid = refc.relnamespace
		JOIN unnest(con.conkey, con.confkey) WITH ORDINALITY AS k(attnum, refattnum, ord) ON true
		JOIN pg_attribute att ON att.attrelid = con.conrelid AND att.attnum = k.attnum
		JOIN pg_attribute refatt ON refatt.attrelid = con.confrelid AND refatt.attnum = k.refattnum
		WHERE con.contype = 'f' AND n.nspname = $1 AND refn.nspname = $1 AND c.relname = $2
		ORDER BY con.conname, k.ord`, a.bizSchema, tableName)
	if err != nil {
		return nil, err
	}
	defer fkRows.Close()
	fkMap := make(map[string]*ForeignKeyRef)
	var fkOrder []string
	for fkRows.Next() {
		var cname, col, refTbl, refCol string
		if err := fkRows.Scan(&cname, &col, &refTbl, &refCol); err != nil {
			return nil, err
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
	if err := fkRows.Err(); err != nil {
		return nil, err
	}
	for _, cname := range fkOrder {
		fks = append(fks, *fkMap[cname])
	}

	// Non-primary, valid, non-partial, non-expression indexes (excluding PG 11+ INCLUDE non-key columns)
	var idxs []IndexSchema
	keyColGuard := ""
	if a.serverInfo.Major >= 11 {
		keyColGuard = " AND (i.indnkeyatts = 0 OR k.ord <= i.indnkeyatts)"
	}
	idxRows, err := a.db.QueryContext(ctx, `
		SELECT ic.relname, i.indisunique, a.attname
		FROM pg_index i
		JOIN pg_class tc ON tc.oid = i.indrelid
		JOIN pg_namespace n ON n.oid = tc.relnamespace
		JOIN pg_class ic ON ic.oid = i.indexrelid
		JOIN unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) ON true
		JOIN pg_attribute a ON a.attrelid = tc.oid AND a.attnum = k.attnum
		WHERE n.nspname = $1 AND tc.relname = $2
		  AND NOT i.indisprimary
		  AND i.indisvalid
		  AND i.indpred IS NULL
		  AND NOT (0 = ANY(i.indkey::int2[]))`+keyColGuard+`
		ORDER BY ic.relname, k.ord`, a.bizSchema, tableName)
	if err != nil {
		return nil, err
	}
	defer idxRows.Close()
	idxMap := make(map[string]*IndexSchema)
	var idxOrder []string
	for idxRows.Next() {
		var idxName, colName string
		var uniq bool
		if err := idxRows.Scan(&idxName, &uniq, &colName); err != nil {
			return nil, err
		}
		idx, ok := idxMap[idxName]
		if !ok {
			idx = &IndexSchema{Name: idxName, Unique: uniq}
			idxMap[idxName] = idx
			idxOrder = append(idxOrder, idxName)
		}
		idx.Columns = append(idx.Columns, colName)
	}
	if err := idxRows.Err(); err != nil {
		return nil, err
	}
	for _, name := range idxOrder {
		idxs = append(idxs, *idxMap[name])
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

func (a *PostgresAdapter) GetForeignKeyDeps(ctx context.Context) (map[string][]string, error) {
	rows, err := a.db.QueryContext(ctx, `
		SELECT DISTINCT c.relname, refc.relname
		FROM pg_constraint con
		JOIN pg_class c ON c.oid = con.conrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		JOIN pg_class refc ON refc.oid = con.confrelid
		JOIN pg_namespace refn ON refn.oid = refc.relnamespace
		WHERE con.contype = 'f'
		  AND n.nspname = $1
		  AND refn.nspname = $1
		  AND c.relname NOT LIKE '!_sync!_%' ESCAPE '!'`, a.bizSchema)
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

func (a *PostgresAdapter) BuildCreateTableDDL(schema *TableSchema) ([]string, error) {
	return BuildPostgresCreateTableDDL(a.bizSchema, schema)
}

func (a *PostgresAdapter) BuildAddColumnDDL(tableName string, col ColumnSchema) (string, error) {
	return BuildPostgresAddColumnDDL(a.bizSchema, tableName, col)
}

func (a *PostgresAdapter) BuildModifyColumnDDL(tableName string, targetCol, desiredCol ColumnSchema) ([]string, error) {
	return BuildPostgresModifyColumnDDL(a.bizSchema, tableName, targetCol, desiredCol)
}

// ListManagedTriggerTables returns all business tables in bizSchema that currently have an enabled
// managed TreeSync trigger installed in O(1) catalog query.
func (a *PostgresAdapter) ListManagedTriggerTables(ctx context.Context) (map[string]bool, error) {
	rows, err := a.db.QueryContext(ctx, `
		SELECT DISTINCT c.relname
		FROM pg_catalog.pg_trigger t
		JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
		JOIN pg_catalog.pg_namespace cn ON cn.oid = c.relnamespace
		WHERE cn.nspname = $1
		  AND t.tgname LIKE '!_sync!_trg!_%' ESCAPE '!'
		  AND NOT t.tgisinternal
		  AND t.tgenabled::text <> 'D'`, a.bizSchema)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]bool)
	for rows.Next() {
		var tbl string
		if err := rows.Scan(&tbl); err != nil {
			return nil, err
		}
		out[tbl] = true
	}
	return out, rows.Err()
}

// ListTableSummaries loads every non-_sync_* base table's columns, primary keys, and serial/identity PK flag
// in exactly 2 catalog queries (replacing 1 + 5*N N+1 queries on large PostgreSQL schemas).
func (a *PostgresAdapter) ListTableSummaries(ctx context.Context) ([]TableSummary, error) {
	genFilter := ""
	if a.supportsGeneratedColumns() {
		genFilter = " AND COALESCE(c.is_generated, 'NEVER') = 'NEVER'"
	}
	colRows, err := a.db.QueryContext(ctx, `
		SELECT c.table_name, c.column_name, COALESCE(c.is_identity, 'NO'), c.column_default
		FROM information_schema.tables t
		JOIN information_schema.columns c
		  ON c.table_schema = t.table_schema AND c.table_name = t.table_name
		WHERE t.table_schema = $1
		  AND t.table_type = 'BASE TABLE'
		  AND t.table_name NOT LIKE '!_sync!_%' ESCAPE '!'`+genFilter+`
		ORDER BY c.table_name, c.ordinal_position`, a.bizSchema)
	if err != nil {
		return nil, err
	}
	defer colRows.Close()

	var order []string
	byTable := make(map[string]*TableSummary)
	autoIncCols := make(map[string]map[string]bool)
	for colRows.Next() {
		var tbl, col, isIdent string
		var colDef sql.NullString
		if err := colRows.Scan(&tbl, &col, &isIdent, &colDef); err != nil {
			return nil, err
		}
		ts, ok := byTable[tbl]
		if !ok {
			ts = &TableSummary{Name: tbl}
			byTable[tbl] = ts
			order = append(order, tbl)
		}
		ts.Columns = append(ts.Columns, col)
		if strings.EqualFold(isIdent, "YES") || (colDef.Valid && strings.Contains(strings.ToLower(colDef.String), "nextval(")) {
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
		SELECT c.relname, a.attname
		FROM pg_index i
		JOIN pg_class c ON c.oid = i.indrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		JOIN unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) ON true
		JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum
		WHERE n.nspname = $1
		  AND i.indisprimary
		  AND c.relname NOT LIKE '!_sync!_%' ESCAPE '!'
		ORDER BY c.relname, k.ord`, a.bizSchema)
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
