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
		vCols := p.virtualCols[table]
		cMeta := p.colMeta[table]
		// Hot-added tables reside in hotColumns/hotVirtualCols/hotColMeta before their first row event;
		// seed from hot caches so ALTER TABLE never leaves stale hot column order or triggers BINLOG_DECODE_BLOCKED!
		if len(cols) == 0 && table != "" {
			cols = p.lookupHotColumns(table)
			vCols = p.lookupHotVirtualCols(table)
			cMeta = p.lookupHotColMeta(table)
		}
		var renamedTo string
		for _, spec := range ddl.Specs {
			if spec.Tp == ast.AlterTableRenameTable {
				renamedTo = key(spec.NewTable)
			}
		}
		var nextCols []string
		var nextVirtuals []int
		var nextMeta map[int]binlogColMeta
		if len(cols) > 0 {
			nextCols, nextVirtuals, nextMeta = alterBinlogColumnsWithMeta(cols, vCols, cMeta, ddl.Specs)
		}
		if renamedTo != "" && renamedTo != table {
			p.setColumnProof(table, nil)
			p.setVirtualCols(table, nil)
			p.setColMeta(table, nil)
			p.setColumnProof(renamedTo, nextCols)
			p.setVirtualCols(renamedTo, nextVirtuals)
			p.setColMeta(renamedTo, nextMeta)
		} else if len(cols) > 0 {
			p.setColumnProof(table, nextCols)
			p.setVirtualCols(table, nextVirtuals)
			p.setColMeta(table, nextMeta)
		} else if table != "" {
			// Clear any orphaned hot metadata entries even when base columns were unknown.
			p.setColumnProof(table, nil)
		}
	case *ast.CreateTableStmt:
		table := key(ddl.Table)
		if ddl.TemporaryKeyword == ast.TemporaryNone && (!ddl.IfNotExists || len(p.columns[table]) == 0) {
			var cols []string
			var vCols []int
			var cMeta map[int]binlogColMeta
			if ddl.Select == nil && ddl.ReferTable == nil {
				for idx, col := range ddl.Cols {
					cols = append(cols, col.Name.Name.O)
					if isASTVirtualGeneratedCol(col) {
						vCols = append(vCols, idx)
					}
					if col.Tp != nil {
						if cm, ok := parseMySQLColumnTypeMeta(col.Tp.String()); ok {
							if cMeta == nil {
								cMeta = make(map[int]binlogColMeta)
							}
							cMeta[idx] = cm
						}
					}
				}
			}
			p.setColumnProof(table, cols)
			p.setVirtualCols(table, vCols)
			p.setColMeta(table, cMeta)
		}
	case *ast.DropTableStmt:
		if ddl.TemporaryKeyword == ast.TemporaryNone {
			for _, table := range ddl.Tables {
				tk := key(table)
				p.setColumnProof(tk, nil)
				p.setVirtualCols(tk, nil)
				p.setColMeta(tk, nil)
			}
		}
	case *ast.RenameTableStmt:
		// Execute pairwise renames sequentially so table swaps (RENAME TABLE a TO tmp, b TO a, tmp TO b) preserve column proofs!
		for _, pair := range ddl.TableToTables {
			oldKey := key(pair.OldTable)
			newKey := key(pair.NewTable)
			var moved []string
			var movedV []int
			var movedM map[int]binlogColMeta
			if oldKey != "" {
				moved = p.columns[oldKey]
				movedV = p.virtualCols[oldKey]
				movedM = p.colMeta[oldKey]
				if len(moved) == 0 {
					moved = p.lookupHotColumns(oldKey)
					movedV = p.lookupHotVirtualCols(oldKey)
					movedM = p.lookupHotColMeta(oldKey)
				}
			}
			p.setColumnProof(oldKey, nil)
			p.setVirtualCols(oldKey, nil)
			p.setColMeta(oldKey, nil)
			p.setColumnProof(newKey, moved)
			p.setVirtualCols(newKey, movedV)
			p.setColMeta(newKey, movedM)
		}
	case *ast.DropDatabaseStmt:
		if strings.EqualFold(ddl.Name.O, p.bizDB) {
			if p.columns != nil {
				p.columns = make(map[string][]string)
			}
			if p.virtualCols != nil {
				p.virtualCols = make(map[string][]int)
			}
			if p.colMeta != nil {
				p.colMeta = make(map[string]map[int]binlogColMeta)
			}
			p.rulesMu.Lock()
			p.hotColumns = nil
			p.hotVirtualCols = nil
			p.hotColMeta = nil
			p.rulesMu.Unlock()
		}
	default:
		return false
	}
	return true
}

func (p *binlogTxProcessor) setColumnProof(table string, columns []string) {
	if table == "" {
		return
	}
	// Always clear stale hotColumns/hotVirtualCols/hotColMeta on any DDL touching table so invalidated schemas cannot resurrect.
	p.rulesMu.Lock()
	if p.hotColumns != nil {
		delete(p.hotColumns, table)
	}
	if p.hotVirtualCols != nil {
		delete(p.hotVirtualCols, table)
	}
	if p.hotColMeta != nil {
		delete(p.hotColMeta, table)
	}
	p.rulesMu.Unlock()
	if p.columns == nil || slices.Equal(p.columns[table], columns) {
		return
	}
	p.columns = maps.Clone(p.columns)
	if len(columns) == 0 {
		delete(p.columns, table)
	} else {
		p.columns[table] = columns
	}
}

func isASTVirtualGeneratedCol(col *ast.ColumnDef) bool {
	if col == nil {
		return false
	}
	for _, opt := range col.Options {
		if opt != nil && opt.Tp == ast.ColumnOptionGenerated && !opt.Stored {
			return true
		}
	}
	return false
}

func (p *binlogTxProcessor) setVirtualCols(table string, virtuals []int) {
	if table == "" {
		return
	}
	p.rulesMu.Lock()
	if p.hotVirtualCols != nil {
		delete(p.hotVirtualCols, table)
	}
	p.rulesMu.Unlock()
	if len(virtuals) == 0 {
		if p.virtualCols != nil {
			if _, ok := p.virtualCols[table]; ok {
				p.virtualCols = maps.Clone(p.virtualCols)
				delete(p.virtualCols, table)
			}
		}
		return
	}
	if p.virtualCols == nil {
		p.virtualCols = make(map[string][]int)
	} else {
		p.virtualCols = maps.Clone(p.virtualCols)
	}
	p.virtualCols[table] = slices.Clone(virtuals)
}

func (p *binlogTxProcessor) setColMeta(table string, meta map[int]binlogColMeta) {
	if table == "" {
		return
	}
	p.rulesMu.Lock()
	if p.hotColMeta != nil {
		delete(p.hotColMeta, table)
	}
	p.rulesMu.Unlock()
	if len(meta) == 0 {
		if p.colMeta != nil {
			if _, ok := p.colMeta[table]; ok {
				p.colMeta = maps.Clone(p.colMeta)
				delete(p.colMeta, table)
			}
		}
		return
	}
	if p.colMeta == nil {
		p.colMeta = make(map[string]map[int]binlogColMeta)
	} else {
		p.colMeta = maps.Clone(p.colMeta)
	}
	p.colMeta[table] = cloneBinlogTableColMeta(meta)
}

func alterBinlogColumns(original []string, specs []*ast.AlterTableSpec) []string {
	cols, _ := alterBinlogColumnsWithVirtuals(original, nil, specs)
	return cols
}

func alterBinlogColumnsWithVirtuals(original []string, originalVirtuals []int, specs []*ast.AlterTableSpec) ([]string, []int) {
	cols, virt, _ := alterBinlogColumnsWithMeta(original, originalVirtuals, nil, specs)
	return cols, virt
}

func alterBinlogColumnsWithMeta(original []string, originalVirtuals []int, originalMeta map[int]binlogColMeta, specs []*ast.AlterTableSpec) ([]string, []int, map[int]binlogColMeta) {
	cols := slices.Clone(original)
	virt := make([]bool, len(cols))
	for _, idx := range originalVirtuals {
		if idx >= 0 && idx < len(virt) {
			virt[idx] = true
		}
	}
	metas := make([]*binlogColMeta, len(cols))
	for idx, cm := range originalMeta {
		if idx >= 0 && idx < len(metas) {
			cp := cloneBinlogColMeta(cm)
			metas[idx] = &cp
		}
	}
	indexOf := func(name string) int {
		return slices.IndexFunc(cols, func(col string) bool { return strings.EqualFold(col, name) })
	}
	for _, spec := range specs {
		switch spec.Tp {
		case ast.AlterTableRenameColumn:
			idx := indexOf(spec.OldColumnName.Name.O)
			newIdx := indexOf(spec.NewColumnName.Name.O)
			if idx < 0 || (newIdx >= 0 && newIdx != idx) {
				return nil, nil, nil
			}
			cols[idx] = spec.NewColumnName.Name.O
		case ast.AlterTableDropColumn:
			idx := indexOf(spec.OldColumnName.Name.O)
			if idx >= 0 {
				cols = slices.Delete(cols, idx, idx+1)
				virt = slices.Delete(virt, idx, idx+1)
				metas = slices.Delete(metas, idx, idx+1)
			} else if !spec.IfExists {
				return nil, nil, nil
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
					return nil, nil, nil
				}
				cols = slices.Delete(cols, insertAt, insertAt+1)
				virt = slices.Delete(virt, insertAt, insertAt+1)
				metas = slices.Delete(metas, insertAt, insertAt+1)
			}
			if spec.Position != nil {
				switch spec.Position.Tp {
				case ast.ColumnPositionFirst:
					insertAt = 0
				case ast.ColumnPositionAfter:
					idx := indexOf(spec.Position.RelativeColumn.Name.O)
					if idx < 0 {
						return nil, nil, nil
					}
					insertAt = idx + 1
				}
			}
			for _, col := range spec.NewColumns {
				if indexOf(col.Name.Name.O) >= 0 {
					if spec.IfNotExists {
						continue
					}
					return nil, nil, nil
				}
				cols = slices.Insert(cols, insertAt, col.Name.Name.O)
				virt = slices.Insert(virt, insertAt, isASTVirtualGeneratedCol(col))
				var cmPtr *binlogColMeta
				if col.Tp != nil {
					if cm, ok := parseMySQLColumnTypeMeta(col.Tp.String()); ok {
						cmCopy := cm
						cmPtr = &cmCopy
					}
				}
				metas = slices.Insert(metas, insertAt, cmPtr)
				insertAt++
			}
		case ast.AlterTableAddConstraint,
			ast.AlterTableDropIndex,
			ast.AlterTableDropForeignKey,
			ast.AlterTableDropPrimaryKey,
			ast.AlterTableDropCheck,
			ast.AlterTableAlterCheck,
			ast.AlterTableLock,
			ast.AlterTableAlgorithm,
			ast.AlterTableOption,
			ast.AlterTableAlterColumn,
			ast.AlterTableRenameIndex,
			ast.AlterTableRenameTable,
			ast.AlterTableEnableKeys,
			ast.AlterTableDisableKeys,
			ast.AlterTableIndexInvisible,
			ast.AlterTableForce,
			ast.AlterTableOrderByColumns,
			ast.AlterTablePartition,
			ast.AlterTableAddPartitions,
			ast.AlterTableCoalescePartitions,
			ast.AlterTableDropPartition,
			ast.AlterTableTruncatePartition,
			ast.AlterTableReorganizePartition,
			ast.AlterTableRemovePartitioning,
			ast.AlterTableOptimizePartition,
			ast.AlterTableRebuildPartition,
			ast.AlterTableRepairPartition:
			// These operations preserve the column layout.
		default:
			return nil, nil, nil
		}
	}
	var outVirtuals []int
	for i, isV := range virt {
		if isV {
			outVirtuals = append(outVirtuals, i)
		}
	}
	var outMeta map[int]binlogColMeta
	for i, mp := range metas {
		if mp != nil {
			if outMeta == nil {
				outMeta = make(map[int]binlogColMeta)
			}
			outMeta[i] = *mp
		}
	}
	return cols, outVirtuals, outMeta
}
