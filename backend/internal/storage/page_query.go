package storage

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	DefaultWorkbenchPageSize   = 50
	MaxWorkbenchPageSize       = 200
	DefaultWorkbenchMaxCellLen = 512
	WorkbenchSearchTimeout     = 5 * time.Second
)

// TablePageQuery configures index-friendly keyset pagination, O(log N) exact PK lookup,
// bounded server-side keyword search, and optional large-cell preview truncation.
type TablePageQuery struct {
	TableName  string
	PKCol      string
	AfterPK    string
	Limit      int
	PKExact    string
	Search     string
	Columns    []string
	MaxCellLen int // 0 = no truncation; > 0 = rune cap for non-PK string/byte cell previews
}

// TablePageResult holds one page of rows plus keyset pagination and preview metadata.
type TablePageResult struct {
	Rows          []map[string]any `json:"rows"`
	HasMore       bool             `json:"has_more"`
	NextAfterPK   string           `json:"next_after_pk,omitempty"`
	Limit         int              `json:"limit"`
	TruncatedCols bool             `json:"truncated_cols,omitempty"`
	TotalApprox   int64            `json:"total_approx,omitempty"`
}

// TablePageQueryAdapter is an optional dialect interface implemented by MySQL, PostgreSQL,
// and SQLite adapters to serve index-friendly paginated browsing and server-side filtering.
type TablePageQueryAdapter interface {
	QueryTablePage(ctx context.Context, q TablePageQuery) (*TablePageResult, error)
}

// NormalizePageLimit clamps a workbench page size into [1, MaxWorkbenchPageSize] with DefaultWorkbenchPageSize fallback.
func NormalizePageLimit(limit int) int {
	if limit <= 0 {
		return DefaultWorkbenchPageSize
	}
	if limit > MaxWorkbenchPageSize {
		return MaxWorkbenchPageSize
	}
	return limit
}

// QueryTablePage executes a paginated table query against any DBAdapter, preferring native
// indexed TablePageQueryAdapter implementations and falling back gracefully for custom drivers.
func QueryTablePage(ctx context.Context, db DBAdapter, q TablePageQuery) (*TablePageResult, error) {
	q.Limit = NormalizePageLimit(q.Limit)
	q.PKExact = strings.TrimSpace(q.PKExact)
	q.Search = strings.TrimSpace(q.Search)

	var res *TablePageResult
	var err error
	if pager, ok := db.(TablePageQueryAdapter); ok {
		res, err = pager.QueryTablePage(ctx, q)
	} else {
		res, err = fallbackQueryTablePage(ctx, db, q)
	}
	if err != nil {
		return nil, err
	}
	if res.Rows == nil {
		res.Rows = []map[string]any{}
	}
	res.Limit = q.Limit

	if q.MaxCellLen > 0 && len(res.Rows) > 0 {
		pkCols, _ := ParsePrimaryKeys(q.PKCol)
		if TruncateRowCells(res.Rows, pkCols, q.MaxCellLen) {
			res.TruncatedCols = true
		}
	}
	return res, nil
}

func fallbackQueryTablePage(ctx context.Context, db DBAdapter, q TablePageQuery) (*TablePageResult, error) {
	if q.PKExact != "" {
		row, err := db.GetRowByPK(ctx, q.TableName, q.PKCol, q.PKExact)
		if err != nil {
			return nil, err
		}
		rows := []map[string]any{}
		if row != nil {
			rows = append(rows, row)
		}
		return &TablePageResult{Rows: rows, HasMore: false, Limit: q.Limit}, nil
	}
	rows, err := db.QueryRows(ctx, q.TableName, q.PKCol, q.AfterPK, q.Limit+1)
	if err != nil {
		return nil, err
	}
	hasMore := false
	if len(rows) > q.Limit {
		hasMore = true
		rows = rows[:q.Limit]
	}
	nextCursor := ""
	if hasMore && len(rows) > 0 {
		pkCols, _ := ParsePrimaryKeys(q.PKCol)
		nextCursor = FormatRowPK(rows[len(rows)-1], pkCols)
	}
	if q.Search != "" {
		needle := strings.ToLower(q.Search)
		filtered := make([]map[string]any, 0, len(rows))
		for _, r := range rows {
			for _, v := range r {
				if strings.Contains(strings.ToLower(fmt.Sprint(v)), needle) {
					filtered = append(filtered, r)
					break
				}
			}
		}
		rows = filtered
	}
	return &TablePageResult{
		Rows:        rows,
		HasMore:     hasMore,
		NextAfterPK: nextCursor,
		Limit:       q.Limit,
	}, nil
}

// BuildNativePKOrderClause builds an index-friendly ORDER BY clause over native PK columns
// (never wrapping PK columns in CAST, avoiding full-table filesorts on large tables).
func BuildNativePKOrderClause(quoteFn func(string) string, pkCols []string) string {
	parts := make([]string, len(pkCols))
	for i, c := range pkCols {
		parts[i] = quoteFn(c) + " ASC"
	}
	return strings.Join(parts, ", ")
}

// BuildNativePKCursorWhere builds an index-friendly keyset pagination predicate (`pk > ?` or `(c1, c2) > (?, ?)`).
func BuildNativePKCursorWhere(quoteFn func(string) string, placeholderFn func(int) string, pkCols []string, startIdx int) string {
	if len(pkCols) == 1 {
		return fmt.Sprintf("%s > %s", quoteFn(pkCols[0]), placeholderFn(startIdx))
	}
	cols := make([]string, len(pkCols))
	phs := make([]string, len(pkCols))
	for i, c := range pkCols {
		cols[i] = quoteFn(c)
		phs[i] = placeholderFn(startIdx + i)
	}
	return fmt.Sprintf("(%s) > (%s)", strings.Join(cols, ", "), strings.Join(phs, ", "))
}

// BuildNativePKEqualWhere builds an index-friendly exact PK equality predicate (`c1 = ? AND c2 = ?`).
func BuildNativePKEqualWhere(quoteFn func(string) string, placeholderFn func(int) string, pkCols []string, startIdx int) string {
	conds := make([]string, len(pkCols))
	for i, c := range pkCols {
		conds[i] = fmt.Sprintf("%s = %s", quoteFn(c), placeholderFn(startIdx+i))
	}
	return strings.Join(conds, " AND ")
}

// EscapeLikePattern escapes LIKE wildcards (%, _, \) so user search input is matched literally.
func EscapeLikePattern(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return "%" + r.Replace(s) + "%"
}

// EscapeLikePatternBang escapes LIKE wildcards using '!' (safe on MySQL even under NO_BACKSLASH_ESCAPES).
func EscapeLikePatternBang(s string) string {
	r := strings.NewReplacer(`!`, `!!`, `%`, `!%`, `_`, `!_`)
	return "%" + r.Replace(s) + "%"
}

// BuildSearchWhereClause constructs a parameterized cross-column case-insensitive LIKE/ILIKE filter.
func BuildSearchWhereClause(dialect string, cols []string, startIdx int, search string) (string, []any) {
	validCols := make([]string, 0, len(cols))
	for _, c := range cols {
		if ValidateIdentifier(c) == nil {
			validCols = append(validCols, c)
		}
	}
	if len(validCols) == 0 || strings.TrimSpace(search) == "" {
		return "", nil
	}

	conds := make([]string, 0, len(validCols))
	args := make([]any, 0, len(validCols))

	switch dialect {
	case "mysql":
		pattern := EscapeLikePatternBang(strings.ToLower(strings.TrimSpace(search)))
		for _, c := range validCols {
			conds = append(conds, fmt.Sprintf("LOWER(CAST(`%s` AS CHAR)) LIKE ? ESCAPE '!'", c))
			args = append(args, pattern)
		}
	case "postgres":
		pgPattern := EscapeLikePattern(strings.TrimSpace(search))
		for i, c := range validCols {
			conds = append(conds, fmt.Sprintf(`CAST("%s" AS TEXT) ILIKE $%d ESCAPE '\'`, c, startIdx+i))
			args = append(args, pgPattern)
		}
	default: // sqlite
		pattern := EscapeLikePattern(strings.ToLower(strings.TrimSpace(search)))
		for _, c := range validCols {
			conds = append(conds, fmt.Sprintf(`LOWER(CAST("%s" AS TEXT)) LIKE ? ESCAPE '\'`, c))
			args = append(args, pattern)
		}
	}
	return "(" + strings.Join(conds, " OR ") + ")", args
}

// CoercePKValues converts raw string PK segments into typed SQL arguments according to column LogicalTypes.
// Returns ok=false if a numeric/boolean PK column receives a non-parseable value (e.g. searching "abc" on BIGINT PK).
func CoercePKValues(pkCols []string, rawVals []string, colTypes map[string]LogicalType) ([]any, bool) {
	args := make([]any, len(pkCols))
	for i, col := range pkCols {
		v := rawVals[i]
		lt, known := colTypes[strings.ToLower(col)]
		if !known {
			args[i] = v
			continue
		}
		switch lt {
		case LogicalInt, LogicalBigInt:
			trimmed := strings.TrimSpace(v)
			n, err := strconv.ParseInt(trimmed, 10, 64)
			if err == nil {
				args[i] = n
				break
			}
			// Support BIGINT UNSIGNED primary keys (> MaxInt64) cleanly.
			if lt == LogicalBigInt && errors.Is(err, strconv.ErrRange) && !strings.HasPrefix(trimmed, "-") {
				if u, uErr := strconv.ParseUint(trimmed, 10, 64); uErr == nil {
					args[i] = u
					break
				}
			}
			return nil, false
		case LogicalFloat:
			f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
			if err != nil {
				return nil, false
			}
			args[i] = f
		case LogicalBool:
			b, err := strconv.ParseBool(strings.TrimSpace(v))
			if err != nil {
				switch strings.TrimSpace(v) {
				case "1":
					b = true
				case "0":
					b = false
				default:
					return nil, false
				}
			}
			args[i] = b
		case LogicalBytes:
			if decoded, ok := decodeBinaryWireValue(v); ok {
				args[i] = decoded
			} else {
				args[i] = []byte(v)
			}
		default:
			args[i] = v
		}
	}
	return args, true
}

func resolvePKColumnTypes(ctx context.Context, introspector SchemaIntrospectAdapter, tableName string) map[string]LogicalType {
	out := make(map[string]LogicalType)
	if introspector == nil {
		return out
	}
	sc, err := introspector.GetTableSchema(ctx, tableName)
	if err != nil || sc == nil {
		return out
	}
	for _, c := range sc.Columns {
		out[strings.ToLower(c.Name)] = c.LogicalType
	}
	return out
}

// FormatRowPK serializes a row's single or composite primary key into the canonical cursor string.
func FormatRowPK(row map[string]any, pkCols []string) string {
	if len(pkCols) == 0 || row == nil {
		return ""
	}
	parts := make([]string, len(pkCols))
	for i, c := range pkCols {
		v, _ := LookupRowField(row, c)
		parts[i] = formatPKSegment(v)
	}
	return EncodePKValues(parts)
}

func formatPKSegment(v any) string {
	if v == nil {
		return ""
	}
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	case int:
		return strconv.Itoa(x)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case int64:
		return strconv.FormatInt(x, 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case float64:
		if math.Trunc(x) == x && !math.IsInf(x, 0) && !math.IsNaN(x) && x >= -9007199254740992 && x <= 9007199254740992 {
			return strconv.FormatInt(int64(x), 10)
		}
		return strconv.FormatFloat(x, 'f', -1, 64)
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano)
	default:
		return fmt.Sprint(x)
	}
}

// TruncateRowCells truncates oversized non-PK string/byte cell values in place using UTF-8 rune boundaries.
// Returns true if at least one cell value was truncated.
func TruncateRowCells(rows []map[string]any, pkCols []string, maxRunes int) bool {
	if maxRunes <= 0 || len(rows) == 0 {
		return false
	}
	pkSet := make(map[string]bool, len(pkCols))
	for _, c := range pkCols {
		pkSet[c] = true
	}
	truncated := false
	for _, row := range rows {
		for col, val := range row {
			if pkSet[col] || val == nil {
				continue
			}
			switch s := val.(type) {
			case string:
				if utf8.RuneCountInString(s) > maxRunes {
					row[col] = truncateRunes(s, maxRunes) + "…"
					truncated = true
				}
			case []byte:
				str := string(s)
				if utf8.RuneCountInString(str) > maxRunes {
					row[col] = truncateRunes(str, maxRunes) + "…"
					truncated = true
				}
			}
		}
	}
	return truncated
}

func truncateRunes(s string, maxRunes int) string {
	count := 0
	for idx := range s {
		if count == maxRunes {
			return s[:idx]
		}
		count++
	}
	return s
}

func slicePageRows(rows []map[string]any, pkCols []string, limit int) ([]map[string]any, bool, string) {
	if rows == nil {
		rows = []map[string]any{}
	}
	hasMore := false
	if len(rows) > limit {
		hasMore = true
		rows = rows[:limit]
	}
	nextCursor := ""
	if hasMore && len(rows) > 0 {
		nextCursor = FormatRowPK(rows[len(rows)-1], pkCols)
	}
	return rows, hasMore, nextCursor
}
