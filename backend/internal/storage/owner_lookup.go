package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const OwnerLookupTimeout = 3 * time.Second

// OwnerLookupAdapter is an optional dialect interface implemented by SQLite, MySQL, and PostgreSQL
// adapters to batch-resolve high-cardinality business keys (e.g., wt_plan.site_id) against a local
// dimension table (e.g., tnl_site.id -> dept_id / section_id) without modifying business schemas.
type OwnerLookupAdapter interface {
	LookupColumnValues(ctx context.Context, tableName, keyCol, valCol string, keys []string) (map[string]string, error)
}

var (
	_ OwnerLookupAdapter = (*SQLiteAdapter)(nil)
	_ OwnerLookupAdapter = (*MySQLAdapter)(nil)
	_ OwnerLookupAdapter = (*PostgresAdapter)(nil)
)

// LookupColumnValues resolves a batch of key -> value mappings from a dimension table against any DBAdapter.
func LookupColumnValues(ctx context.Context, db DBAdapter, tableName, keyCol, valCol string, keys []string) (map[string]string, error) {
	if db == nil || len(keys) == 0 {
		return map[string]string{}, nil
	}
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	if err := ValidateIdentifier(keyCol); err != nil {
		return nil, err
	}
	if err := ValidateIdentifier(valCol); err != nil {
		return nil, err
	}
	dedup := dedupNonEmptyStrings(keys)
	if len(dedup) == 0 {
		return map[string]string{}, nil
	}
	if lookupDB, ok := db.(OwnerLookupAdapter); ok {
		qCtx := ctx
		var cancel context.CancelFunc
		if dl, hasDL := ctx.Deadline(); !hasDL || time.Until(dl) > OwnerLookupTimeout {
			qCtx, cancel = context.WithTimeout(ctx, OwnerLookupTimeout)
			defer cancel()
		}
		return lookupDB.LookupColumnValues(qCtx, tableName, keyCol, valCol, dedup)
	}
	return map[string]string{}, nil
}

func dedupNonEmptyStrings(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		trimmed := strings.TrimSpace(s)
		if trimmed == "" {
			continue
		}
		if _, ok := seen[trimmed]; !ok {
			seen[trimmed] = struct{}{}
			out = append(out, trimmed)
		}
	}
	return out
}

func scanLookupPair(rows *sql.Rows, out map[string]string) error {
	for rows.Next() {
		var rawKey, rawVal sql.NullString
		if err := rows.Scan(&rawKey, &rawVal); err != nil {
			return err
		}
		k := strings.TrimSpace(rawKey.String)
		v := strings.TrimSpace(rawVal.String)
		if rawKey.Valid && k != "" && rawVal.Valid && v != "" {
			out[k] = v
		}
	}
	return rows.Err()
}

func (a *SQLiteAdapter) LookupColumnValues(ctx context.Context, tableName, keyCol, valCol string, keys []string) (map[string]string, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	if err := ValidateIdentifier(keyCol); err != nil {
		return nil, err
	}
	if err := ValidateIdentifier(valCol); err != nil {
		return nil, err
	}
	out := make(map[string]string, len(keys))
	if len(keys) == 0 {
		return out, nil
	}

	colTypes := a.cachedPKColTypes(ctx, tableName)
	keyType := colTypes[strings.ToLower(keyCol)]

	a.mu.Lock()
	defer a.mu.Unlock()

	const chunkSize = 400
	for start := 0; start < len(keys); start += chunkSize {
		end := start + chunkSize
		if end > len(keys) {
			end = len(keys)
		}
		chunk := keys[start:end]
		ph := make([]string, 0, len(chunk))
		args := make([]any, 0, len(chunk))
		for _, k := range chunk {
			arg, ok := coerceLookupKey(k, keyType)
			if !ok {
				continue
			}
			ph = append(ph, "?")
			args = append(args, arg)
		}
		if len(args) == 0 {
			continue
		}
		q := fmt.Sprintf(`SELECT CAST("%s" AS TEXT), CAST("%s" AS TEXT) FROM "%s" WHERE "%s" IN (%s)`,
			keyCol, valCol, tableName, keyCol, strings.Join(ph, ","))
		rows, err := a.db.QueryContext(ctx, q, args...)
		if err != nil {
			return nil, err
		}
		scanErr := scanLookupPair(rows, out)
		rows.Close()
		if scanErr != nil {
			return nil, scanErr
		}
	}
	return out, nil
}

func (a *MySQLAdapter) LookupColumnValues(ctx context.Context, tableName, keyCol, valCol string, keys []string) (map[string]string, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	if err := ValidateIdentifier(keyCol); err != nil {
		return nil, err
	}
	if err := ValidateIdentifier(valCol); err != nil {
		return nil, err
	}
	out := make(map[string]string, len(keys))
	if len(keys) == 0 {
		return out, nil
	}

	colTypes := a.cachedPKColTypes(ctx, tableName)
	keyType := colTypes[strings.ToLower(keyCol)]
	reader, release, err := a.binlogSourceReader(ctx)
	if err != nil {
		return nil, err
	}
	defer release()

	const chunkSize = 400
	for start := 0; start < len(keys); start += chunkSize {
		end := start + chunkSize
		if end > len(keys) {
			end = len(keys)
		}
		chunk := keys[start:end]
		ph := make([]string, 0, len(chunk))
		args := make([]any, 0, len(chunk))
		for _, k := range chunk {
			arg, ok := coerceLookupKey(k, keyType)
			if !ok {
				continue
			}
			ph = append(ph, "?")
			args = append(args, arg)
		}
		if len(args) == 0 {
			continue
		}
		q := fmt.Sprintf("SELECT CAST(`%s` AS CHAR), CAST(`%s` AS CHAR) FROM `%s` WHERE `%s` IN (%s)",
			keyCol, valCol, tableName, keyCol, strings.Join(ph, ","))
		rows, err := reader.QueryContext(ctx, q, args...)
		if err != nil {
			return nil, err
		}
		scanErr := scanLookupPair(rows, out)
		rows.Close()
		if scanErr != nil {
			return nil, scanErr
		}
	}
	return out, nil
}

func (a *PostgresAdapter) LookupColumnValues(ctx context.Context, tableName, keyCol, valCol string, keys []string) (map[string]string, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	if err := ValidateIdentifier(keyCol); err != nil {
		return nil, err
	}
	if err := ValidateIdentifier(valCol); err != nil {
		return nil, err
	}
	out := make(map[string]string, len(keys))
	if len(keys) == 0 {
		return out, nil
	}

	colTypes := a.cachedPKColTypes(ctx, tableName)
	keyType := colTypes[strings.ToLower(keyCol)]
	tbl := a.bizTable(tableName)

	const chunkSize = 400
	for start := 0; start < len(keys); start += chunkSize {
		end := start + chunkSize
		if end > len(keys) {
			end = len(keys)
		}
		chunk := keys[start:end]
		ph := make([]string, 0, len(chunk))
		args := make([]any, 0, len(chunk))
		for _, k := range chunk {
			arg, ok := coerceLookupKey(k, keyType)
			if !ok {
				continue
			}
			args = append(args, arg)
			ph = append(ph, fmt.Sprintf("$%d", len(args)))
		}
		if len(args) == 0 {
			continue
		}
		q := fmt.Sprintf(`SELECT CAST("%s" AS TEXT), CAST("%s" AS TEXT) FROM %s WHERE "%s" IN (%s)`,
			keyCol, valCol, tbl, keyCol, strings.Join(ph, ","))
		rows, err := a.db.QueryContext(ctx, q, args...)
		if err != nil {
			return nil, err
		}
		scanErr := scanLookupPair(rows, out)
		rows.Close()
		if scanErr != nil {
			return nil, scanErr
		}
	}
	return out, nil
}

func coerceLookupKey(raw string, lt LogicalType) (any, bool) {
	switch lt {
	case LogicalInt, LogicalBigInt:
		trimmed := strings.TrimSpace(raw)
		n, err := strconv.ParseInt(trimmed, 10, 64)
		if err == nil {
			return n, true
		}
		if lt == LogicalBigInt && errors.Is(err, strconv.ErrRange) && !strings.HasPrefix(trimmed, "-") {
			if u, uErr := strconv.ParseUint(trimmed, 10, 64); uErr == nil {
				return u, true
			}
		}
		return nil, false
	case LogicalFloat:
		f, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
		if err != nil {
			return nil, false
		}
		return f, true
	default:
		return raw, true
	}
}
