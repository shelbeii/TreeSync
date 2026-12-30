package storage

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/treesync/treesync/internal/model"
)

type pgSnapshotMode uint8

const (
	pgSnapshotNone pgSnapshotMode = iota
	pgSnapshotGuarded
	pgSnapshotPrimaryKey
)

var errPgSnapshotGuardRequired = errors.New("snapshot requires a guarded absence check")

type pgSnapshotKey struct {
	cols       []string
	types      []string
	typMods    []int
	constraint string // SQL-quoted by PostgreSQL
}

func pgSnapshotNeedsGuardedWrite(err error) bool {
	if errors.Is(err, errPgSnapshotGuardRequired) {
		return true
	}
	var pgErr *pgconn.PgError
	// Input and constraint errors may precede conflict arbitration. After rollback, recheck under the absence lock.
	return errors.As(err, &pgErr) && (strings.HasPrefix(pgErr.Code, "22") || strings.HasPrefix(pgErr.Code, "23") || pgErr.Code == "42501")
}

// pgSnapshotInsertKey pins the relation against schema changes while allowing ordinary writers.
func (a *PostgresAdapter) pgSnapshotInsertKey(ctx context.Context, tx *sql.Tx, event model.SyncEvent) (pgSnapshotKey, error) {
	var key pgSnapshotKey
	table := a.bizTable(event.TableName)
	if _, err := tx.ExecContext(ctx, "LOCK TABLE ONLY "+table+" IN ROW EXCLUSIVE MODE"); err != nil {
		return key, err
	}
	// Use plain rows with an immediate physical primary key and no INSERT hooks that
	// could modify a candidate before conflict arbitration or fire for skipped rows.
	rows, err := tx.QueryContext(ctx, `
		SELECT pg_catalog.quote_ident(con.conname), attr.attname, typ.typname, attr.atttypmod, cardinality(con.conkey)
		FROM pg_catalog.pg_class rel
		JOIN pg_catalog.pg_constraint con ON con.conrelid=rel.oid AND con.contype='p' AND NOT con.condeferrable
		JOIN pg_catalog.pg_index idx ON idx.indexrelid=con.conindid AND idx.indisvalid AND idx.indimmediate
		JOIN unnest(con.conkey) WITH ORDINALITY AS k(attnum, ord) ON true
		JOIN pg_catalog.pg_attribute attr ON attr.attrelid=rel.oid AND attr.attnum=k.attnum
		JOIN pg_catalog.pg_type typ ON typ.oid=attr.atttypid
		JOIN pg_catalog.pg_opclass op ON op.oid=idx.indclass[k.ord::int-1]
		LEFT JOIN pg_catalog.pg_collation coll ON coll.oid=attr.attcollation
		WHERE rel.oid=pg_catalog.to_regclass($1) AND rel.relkind='r' AND NOT rel.relispartition
		  AND NOT rel.relrowsecurity AND NOT rel.relhasrules
		  AND idx.indcollation[k.ord::int-1]=attr.attcollation AND COALESCE(coll.collisdeterministic, true)
		  AND op.opcdefault AND op.opcnamespace='pg_catalog'::regnamespace
		  AND typ.typnamespace='pg_catalog'::regnamespace AND typ.typname IN ('int2','int4','int8','text','varchar')
		  AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits inh WHERE inh.inhrelid=rel.oid OR inh.inhparent=rel.oid)
		  AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint c WHERE c.conrelid=rel.oid AND c.contype IN ('c','x'))
		  AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_type t ON t.oid=a.atttypid
		    WHERE a.attrelid=rel.oid AND a.attnum>0 AND NOT a.attisdropped
		      AND (a.atthasdef OR a.attidentity<>'' OR t.typnamespace<>'pg_catalog'::regnamespace))
		  AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_trigger tr JOIN pg_catalog.pg_proc fn ON fn.oid=tr.tgfoid
		    JOIN pg_catalog.pg_namespace ns ON ns.oid=fn.pronamespace
		    WHERE tr.tgrelid=rel.oid AND NOT tr.tgisinternal AND tr.tgenabled<>'D' AND (tr.tgtype & 4)<>0
		      AND NOT (tr.tgtype=29 AND tr.tgname=$2 AND ns.nspname=$3 AND fn.proname=$4
		        AND btrim(fn.prosrc, E' \r\n\t')=$5))
		ORDER BY k.ord`, table, pgTriggerName(event.TableName), a.effectiveMetaSchema(), pgTriggerFuncName(event.TableName),
		strings.TrimSpace(buildPostgresTriggerFuncBody(event.TableName, event.PKColumn, a.effectiveMetaSchema())))
	if err != nil {
		return key, err
	}
	defer rows.Close()
	var keyColumns int
	for rows.Next() {
		var col, typ string
		var typMod int
		if err := rows.Scan(&key.constraint, &col, &typ, &typMod, &keyColumns); err != nil {
			return key, err
		}
		key.cols = append(key.cols, col)
		key.types = append(key.types, typ)
		key.typMods = append(key.typMods, typMod)
	}
	if err := rows.Err(); err != nil {
		return key, err
	}
	pk, _ := ParsePrimaryKeys(event.PKColumn)
	if keyColumns != len(pk) || !slices.Equal(key.cols, pk) {
		return key, errPgSnapshotGuardRequired
	}
	return key, nil
}

func (a *PostgresAdapter) pgInsertSnapshotRows(ctx context.Context, tx *sql.Tx, items []BatchApplyItem, key pgSnapshotKey, typeMap map[string]string) ([]BatchApplyItem, error) {
	if len(items) == 0 {
		return nil, nil
	}
	cols := make([]string, 0, len(items[0].FinalData))
	for col := range items[0].FinalData {
		if err := ValidateIdentifier(col); err != nil {
			return nil, err
		}
		cols = append(cols, col)
	}
	if len(cols) == 0 {
		return nil, errPgSnapshotGuardRequired
	}
	sort.Strings(cols)
	// Bind the inserted key with the same physical types used to validate its identity.
	effectiveTypes := maps.Clone(typeMap)
	if effectiveTypes == nil {
		effectiveTypes = make(map[string]string, len(key.cols))
	}
	for i, col := range key.cols {
		effectiveTypes[col] = key.types[i]
	}
	input := make([]map[string]any, 0, len(items))
	inserted := make(map[string]bool, len(items))
	for _, it := range items {
		if len(it.FinalData) != len(cols) || !key.matches(it) {
			return nil, errPgSnapshotGuardRequired
		}
		for _, col := range cols {
			if _, present := it.FinalData[col]; !present {
				return nil, errPgSnapshotGuardRequired
			}
		}
		if _, duplicate := inserted[it.Event.PKValue]; duplicate {
			return nil, errPgSnapshotGuardRequired
		}
		inserted[it.Event.PKValue] = false
		input = append(input, it.FinalData)
	}

	sortRowsByPKInPlace(input, key.cols)
	table := a.bizTable(items[0].Event.TableName)
	returning := make([]string, len(key.cols))
	for i, col := range key.cols {
		returning[i] = `"` + col + `"::pg_catalog.text`
	}
	suffix := " ON CONFLICT ON CONSTRAINT " + key.constraint + " DO NOTHING RETURNING " + strings.Join(returning, ", ")
	maxRows := max(1, min(pgMaxMultiRowItems, pgMaxMultiRowParams/len(cols)))
	for start := 0; start < len(input); {
		end, batchBytes := start, 0
		for end < min(start+maxRows, len(input)) {
			batchBytes += approxRowBytes(input[end])
			if end > start && batchBytes > maxBatchSQLBytes {
				break
			}
			end++
		}
		query, args := pgBuildMultiRowInsert(table, cols, input[start:end], effectiveTypes)
		rows, err := tx.QueryContext(ctx, query+suffix, append([]any{pgx.QueryExecModeDescribeExec}, args...)...)
		if err != nil {
			return nil, err
		}
		err = pgSnapshotReadInsertedKeys(rows, len(key.cols), inserted)
		rows.Close()
		if err != nil {
			return nil, err
		}
		start = end
	}
	applied := make([]BatchApplyItem, 0, len(items))
	for _, it := range items {
		if inserted[it.Event.PKValue] {
			applied = append(applied, it)
		}
	}
	return applied, nil
}

func (key pgSnapshotKey) matches(it BatchApplyItem) bool {
	parts := make([]string, len(key.cols))
	for i, col := range key.cols {
		val := it.FinalData[col]
		if val == nil {
			return false
		}
		typ := key.types[i]
		part := formatPKSegment(coercePGValue(val, typ))
		switch typ {
		case "int2", "int4", "int8":
			bits := map[string]int{"int2": 16, "int4": 32, "int8": 64}[typ]
			n, err := strconv.ParseInt(part, 10, bits)
			if err != nil || strconv.FormatInt(n, 10) != part {
				return false
			}
		case "text", "varchar":
			if !utf8.ValidString(part) || strings.ContainsRune(part, 0) || (typ == "varchar" && key.typMods[i] >= 4 && utf8.RuneCountInString(part) > key.typMods[i]-4) {
				return false
			}
		}
		parts[i] = part
	}
	return EncodePKValues(parts) == it.Event.PKValue
}

func pgSnapshotReadInsertedKeys(rows *sql.Rows, columns int, inserted map[string]bool) error {
	parts := make([]string, columns)
	dest := make([]any, columns)
	for i := range dest {
		dest[i] = &parts[i]
	}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return err
		}
		pk := EncodePKValues(parts)
		if got, known := inserted[pk]; !known || got {
			return errPgSnapshotGuardRequired
		}
		inserted[pk] = true
	}
	return rows.Err()
}
