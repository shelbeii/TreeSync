package cdc

import (
	"maps"
	"slices"
	"strings"

	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	_ "github.com/pingcap/tidb/pkg/parser/test_driver"
)

// Keep the schema in binlog order. The current database catalog can already
// reflect later DDL when the stream is resuming from an older position.
func (p *binlogTxProcessor) applyColumnDDL(query, defaultSchema string) bool {
	stmt, err := parser.New().ParseOneStmt(query, "", "")
	if err != nil {
		command := strings.ToUpper(strings.Join(strings.Fields(query), " "))
		for _, prefix := range []string{"ALTER ", "CREATE ", "DROP ", "RENAME "} {
			if strings.HasPrefix(command, prefix) {
				p.invalidateColumnProof(command, defaultSchema)
				return true
			}
		}
		// MySQL can emit SQL with leading comments. If the statement still looks
		// like column-changing DDL, discard the referenced proof conservatively.
		if strings.Contains(command, "ALTER TABLE ") || strings.Contains(command, "DROP TABLE ") || strings.Contains(command, "RENAME TABLE ") || strings.Contains(command, "CREATE TABLE ") {
			p.invalidateColumnProof(command, defaultSchema)
			return true
		}
		return false
	}
	key := func(table *ast.TableName) string {
		schema := table.Schema.O
		if schema == "" {
			schema = defaultSchema
		}
		if schema != "" && !strings.EqualFold(schema, p.bizDB) {
			return ""
		}
		return strings.ToLower(table.Name.O)
	}
	switch ddl := stmt.(type) {
	case *ast.AlterTableStmt:
		table := key(ddl.Table)
		cols := p.columns[table]
		if len(cols) > 0 {
			p.setColumnProof(table, alterBinlogColumns(cols, ddl.Specs))
		}
		for _, spec := range ddl.Specs {
			if spec.Tp == ast.AlterTableRenameTable {
				p.setColumnProof(key(spec.NewTable), nil)
			}
		}
	case *ast.CreateTableStmt:
		table := key(ddl.Table)
		if ddl.TemporaryKeyword == ast.TemporaryNone && !ddl.IfNotExists {
			var cols []string
			if ddl.Select == nil && ddl.ReferTable == nil {
				for _, col := range ddl.Cols {
					cols = append(cols, col.Name.Name.O)
				}
			}
			p.setColumnProof(table, cols)
		}
	case *ast.DropTableStmt:
		if ddl.TemporaryKeyword == ast.TemporaryNone {
			for _, table := range ddl.Tables {
				p.setColumnProof(key(table), nil)
			}
		}
	case *ast.RenameTableStmt:
		for _, pair := range ddl.TableToTables {
			p.setColumnProof(key(pair.OldTable), nil)
			p.setColumnProof(key(pair.NewTable), nil)
		}
	case *ast.DropDatabaseStmt:
		if strings.EqualFold(ddl.Name.O, p.bizDB) && p.columns != nil {
			p.columns = make(map[string][]string)
		}
	default:
		return false
	}
	return true
}

func (p *binlogTxProcessor) setColumnProof(table string, columns []string) {
	if p.columns == nil || table == "" || slices.Equal(p.columns[table], columns) {
		return
	}
	p.columns = maps.Clone(p.columns)
	if len(columns) == 0 {
		delete(p.columns, table)
	} else {
		p.columns[table] = columns
	}
}

func alterBinlogColumns(original []string, specs []*ast.AlterTableSpec) []string {
	cols := slices.Clone(original)
	indexOf := func(name string) int {
		return slices.IndexFunc(cols, func(col string) bool { return strings.EqualFold(col, name) })
	}
	for _, spec := range specs {
		switch spec.Tp {
		case ast.AlterTableRenameColumn:
			idx := indexOf(spec.OldColumnName.Name.O)
			if idx < 0 || indexOf(spec.NewColumnName.Name.O) >= 0 {
				return nil
			}
			cols[idx] = spec.NewColumnName.Name.O
		case ast.AlterTableDropColumn:
			idx := indexOf(spec.OldColumnName.Name.O)
			if idx >= 0 {
				cols = slices.Delete(cols, idx, idx+1)
			} else if !spec.IfExists {
				return nil
			}
		case ast.AlterTableAddColumns, ast.AlterTableModifyColumn, ast.AlterTableChangeColumn:
			insertAt := len(cols)
			if spec.Tp != ast.AlterTableAddColumns {
				oldName := spec.NewColumns[0].Name.Name.O
				if spec.Tp == ast.AlterTableChangeColumn {
					oldName = spec.OldColumnName.Name.O
				}
				insertAt = indexOf(oldName)
				if insertAt < 0 {
					return nil
				}
				cols = slices.Delete(cols, insertAt, insertAt+1)
			}
			if spec.Position != nil {
				switch spec.Position.Tp {
				case ast.ColumnPositionFirst:
					insertAt = 0
				case ast.ColumnPositionAfter:
					idx := indexOf(spec.Position.RelativeColumn.Name.O)
					if idx < 0 {
						return nil
					}
					insertAt = idx + 1
				}
			}
			for _, col := range spec.NewColumns {
				if indexOf(col.Name.Name.O) >= 0 {
					if spec.IfNotExists {
						continue
					}
					return nil
				}
				cols = slices.Insert(cols, insertAt, col.Name.Name.O)
				insertAt++
			}
		case ast.AlterTableAddConstraint, ast.AlterTableDropIndex, ast.AlterTableDropForeignKey, ast.AlterTableLock, ast.AlterTableAlgorithm:
			// These operations preserve the column layout.
		default:
			return nil
		}
	}
	return cols
}
