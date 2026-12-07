package storage

import (
	"context"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/treesync/treesync/internal/model"
)

// LogicalType is a database-neutral column type used for safe cross-DB schema diffing and DDL translation
// across MySQL 5.6~9.x, MariaDB, PostgreSQL 10~17+, and SQLite 3.x.
type LogicalType string

const (
	LogicalString   LogicalType = "string"
	LogicalText     LogicalType = "text"
	LogicalInt      LogicalType = "int"
	LogicalBigInt   LogicalType = "bigint"
	LogicalFloat    LogicalType = "float"
	LogicalDecimal  LogicalType = "decimal"
	LogicalBool     LogicalType = "bool"
	LogicalDateTime LogicalType = "datetime"
	LogicalDate     LogicalType = "date"
	LogicalJSON     LogicalType = "json"
	LogicalBytes    LogicalType = "bytes"
)

// ColumnSchema describes a single column in a database-neutral way.
type ColumnSchema struct {
	Name        string      `json:"name"`
	LogicalType LogicalType `json:"logical_type"`
	RawType     string      `json:"raw_type,omitempty"`
	MaxLen      int         `json:"max_len,omitempty"`
	Precision   int         `json:"precision,omitempty"`
	Scale       int         `json:"scale,omitempty"`
	Nullable    bool        `json:"nullable"`
	DefaultVal  string      `json:"default_val,omitempty"` // Portable scalar default only (empty if none or dialect-specific)
	AutoInc     bool        `json:"auto_inc,omitempty"`
	Comment     string      `json:"comment,omitempty"`
	OrdinalPos  int         `json:"ordinal_pos,omitempty"`
}

// ForeignKeyRef describes a table-level foreign key dependency.
type ForeignKeyRef struct {
	ConstraintName string   `json:"constraint_name,omitempty"`
	Columns        []string `json:"columns"`
	RefTable       string   `json:"ref_table"`
	RefColumns     []string `json:"ref_columns"`
}

// IndexSchema describes a non-primary index on a table.
type IndexSchema struct {
	Name    string   `json:"name"`
	Columns []string `json:"columns"`
	Unique  bool     `json:"unique,omitempty"`
}

// TableSummary holds lightweight table metadata (columns, primary keys, auto-increment PK flag)
// fetched in bulk for Console UI table selectors without O(5*N) per-table information_schema N+1 queries.
type TableSummary struct {
	Name         string   `json:"name"`
	Columns      []string `json:"columns"`
	PrimaryKeys  []string `json:"primary_keys,omitempty"`
	HasAutoIncPK bool     `json:"has_auto_inc_pk,omitempty"`
}

// BatchTableSummaryAdapter accelerates listing all business tables with their columns and primary keys
// in O(1) constant catalog queries (2 SQL statements) instead of O(5*N) per-table introspection.
type BatchTableSummaryAdapter interface {
	ListTableSummaries(ctx context.Context) ([]TableSummary, error)
}

// TableSchema is the canonical, database-neutral representation of a business table.
type TableSchema struct {
	TableName    string          `json:"table_name"`
	Columns      []ColumnSchema  `json:"columns"`
	PrimaryKeys  []string        `json:"primary_keys"`
	ForeignKeys  []ForeignKeyRef `json:"foreign_keys,omitempty"`
	Indexes      []IndexSchema   `json:"indexes,omitempty"`
	HasAutoIncPK bool            `json:"has_auto_inc_pk,omitempty"`
}

// ColumnMap returns columns indexed by lowercase column name for fast diffing.
func (s *TableSchema) ColumnMap() map[string]ColumnSchema {
	m := make(map[string]ColumnSchema, len(s.Columns))
	for _, c := range s.Columns {
		m[strings.ToLower(c.Name)] = c
	}
	return m
}

// ColumnCompatibilityIssue is aliased from model.ColumnCompatibilityIssue so storage, transport,
// server, and console packages share a single canonical struct without circular imports.
type ColumnCompatibilityIssue = model.ColumnCompatibilityIssue

// SchemaDiff captures safe additive schema changes vs. unsafe destructive changes and column compatibility risks.
type SchemaDiff struct {
	TableName     string                     `json:"table_name"`
	MissingTable  bool                       `json:"missing_table"`
	AddedColumns  []ColumnSchema             `json:"added_columns,omitempty"`
	UnsafeChanges []string                   `json:"unsafe_changes,omitempty"`
	ColumnIssues  []ColumnCompatibilityIssue `json:"column_issues,omitempty"`
}

// HasSafeChanges reports whether there is a safe additive DDL action (CREATE TABLE or ADD COLUMN).
func (d SchemaDiff) HasSafeChanges() bool {
	return d.MissingTable || len(d.AddedColumns) > 0
}

// HasNarrowingRisks reports whether any overlapping column has a precision, length, width, or type narrowing risk.
func (d SchemaDiff) HasNarrowingRisks() bool {
	for _, iss := range d.ColumnIssues {
		if iss.Kind != "nullability_narrowing" {
			return true
		}
	}
	return false
}

// SchemaIntrospectAdapter is an optional interface implemented by MySQLAdapter, PostgresAdapter,
// and SQLiteAdapter to power whole-database discovery, automatic PK detection, FK topological ordering,
// and safe homogeneous/heterogeneous DDL synchronization.
type SchemaIntrospectAdapter interface {
	GetTableSchema(ctx context.Context, tableName string) (*TableSchema, error)
	GetTablePrimaryKeys(ctx context.Context, tableName string) ([]string, error)
	GetForeignKeyDeps(ctx context.Context) (map[string][]string, error)
	BuildCreateTableDDL(schema *TableSchema) ([]string, error)
	BuildAddColumnDDL(tableName string, col ColumnSchema) (string, error)
}

var (
	reTypeDims = regexp.MustCompile(`\(\s*(\d+)(?:\s*,\s*(\d+))?\s*\)`)
	rePlainNum = regexp.MustCompile(`^-?\d+(?:\.\d+)?$`)
)

// ClassifyRawSQLType maps MySQL, MariaDB, PostgreSQL, and SQLite column types to a neutral LogicalType.
func ClassifyRawSQLType(rawType string) (lt LogicalType, maxLen, precision, scale int) {
	norm := strings.ToLower(strings.TrimSpace(rawType))
	if m := reTypeDims.FindStringSubmatch(norm); len(m) >= 2 {
		v1, _ := strconv.Atoi(m[1])
		v2 := 0
		if len(m) >= 3 && m[2] != "" {
			v2, _ = strconv.Atoi(m[2])
		}
		maxLen = v1
		precision = v1
		scale = v2
	}
	base := norm
	if idx := strings.IndexByte(base, '('); idx >= 0 {
		base = strings.TrimSpace(base[:idx])
	}
	base = strings.TrimSpace(strings.ReplaceAll(base, "unsigned", ""))
	base = strings.TrimSpace(strings.ReplaceAll(base, "zerofill", ""))

	switch {
	case base == "bool" || base == "boolean" || (strings.HasPrefix(norm, "tinyint") && maxLen == 1):
		return LogicalBool, 0, 0, 0
	case base == "bigint" || base == "int8" || base == "bigserial":
		return LogicalBigInt, 0, 0, 0
	case base == "int" || base == "integer" || base == "int4" || base == "int2" ||
		base == "smallint" || base == "mediumint" || base == "tinyint" || base == "serial" || base == "smallserial":
		return LogicalInt, 0, 0, 0
	case base == "decimal" || base == "dec" || base == "numeric" || base == "fixed" || base == "money":
		if precision <= 0 {
			precision = 18
			scale = 4
		}
		return LogicalDecimal, 0, precision, scale
	case base == "double" || base == "double precision" || base == "float" || base == "float4" || base == "float8" || base == "real":
		return LogicalFloat, 0, 0, 0
	case base == "json" || base == "jsonb":
		return LogicalJSON, 0, 0, 0
	case base == "date":
		return LogicalDate, 0, 0, 0
	case strings.HasPrefix(base, "datetime") || strings.HasPrefix(base, "timestamp"):
		return LogicalDateTime, 0, 0, 0
	case strings.Contains(base, "blob") || base == "bytea" || base == "binary" || base == "varbinary":
		return LogicalBytes, maxLen, 0, 0
	case base == "uuid":
		return LogicalString, 36, 0, 0
	case base == "text" || base == "tinytext" || base == "mediumtext" || base == "longtext" || base == "clob":
		return LogicalText, 0, 0, 0
	case strings.Contains(base, "char") || base == "enum" || base == "set":
		if maxLen <= 0 {
			maxLen = 255
		}
		return LogicalString, maxLen, 0, 0
	default:
		if maxLen > 0 {
			return LogicalString, maxLen, 0, 0
		}
		return LogicalText, 0, 0, 0
	}
}

// NormalizeSafeDefault extracts only cross-database portable scalar defaults (numbers, booleans,
// simple quoted strings, CURRENT_TIMESTAMP). Dialect-specific expressions (nextval, uuid(), etc.) return "".
func NormalizeSafeDefault(raw string, lt LogicalType) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	upper := strings.ToUpper(s)
	if upper == "NULL" {
		return ""
	}
	// Strip PostgreSQL type cast suffix such as `'OPEN'::character varying` or `0::numeric`
	if idx := strings.Index(s, "::"); idx > 0 {
		s = strings.TrimSpace(s[:idx])
		upper = strings.ToUpper(s)
	}
	// Reject function calls / sequences except standard CURRENT_TIMESTAMP / NOW()
	if upper == "CURRENT_TIMESTAMP" || upper == "CURRENT_TIMESTAMP()" || upper == "NOW()" {
		if lt == LogicalDateTime {
			return "CURRENT_TIMESTAMP"
		}
		return ""
	}
	if strings.Contains(s, "(") || strings.Contains(s, ")") {
		return ""
	}
	// Boolean literals
	switch upper {
	case "TRUE":
		return "true"
	case "FALSE":
		return "false"
	}
	// Simple numeric literal
	if rePlainNum.MatchString(s) {
		return s
	}
	// Single-quoted string literal: strictly validate inner quotes & reject malformed/unclosed quotes & SQL injection tokens!
	if strings.HasPrefix(s, "'") || strings.HasSuffix(s, "'") {
		if len(s) < 2 || s[0] != '\'' || s[len(s)-1] != '\'' {
			return ""
		}
		inner := s[1 : len(s)-1]
		if strings.ContainsAny(inner, ";\r\n\x00") || strings.Contains(inner, "--") || strings.Contains(inner, "/*") {
			return ""
		}
		// Walk inner string ensuring every single quote is properly doubled ('') and no trailing unescaped backslash exists.
		for i := 0; i < len(inner); i++ {
			if inner[i] == '\'' {
				if i+1 < len(inner) && inner[i+1] == '\'' {
					i++
					continue
				}
				return ""
			}
			if inner[i] == '\\' {
				return ""
			}
		}
		return s
	}
	// Bare unquoted string from MySQL information_schema.COLUMN_DEFAULT (which omits surrounding quotes!)
	if lt == LogicalString || lt == LogicalText || lt == LogicalDate || lt == LogicalDateTime || lt == LogicalJSON {
		if !strings.ContainsAny(s, ";\r\n\x00") && !strings.Contains(s, "--") && !strings.Contains(s, "/*") {
			escaped := strings.ReplaceAll(s, "\\", "\\\\")
			escaped = strings.ReplaceAll(escaped, "'", "''")
			return "'" + escaped + "'"
		}
	}
	return ""
}

// DiffTableSchema compares source and target schemas and separates safe additive DDL
// (missing table, added columns) from unsafe destructive changes (dropped columns, PK changes)
// and per-column precision / scale / length / width / type narrowing risks.
func DiffTableSchema(source, target *TableSchema) SchemaDiff {
	diff := SchemaDiff{TableName: source.TableName}
	if target == nil {
		diff.MissingTable = true
		return diff
	}
	tgtCols := target.ColumnMap()
	srcCols := source.ColumnMap()

	for _, col := range source.Columns {
		tgtCol, exists := tgtCols[strings.ToLower(col.Name)]
		if !exists {
			diff.AddedColumns = append(diff.AddedColumns, col)
			continue
		}
		issues := compareColumnCompatibility(col, tgtCol)
		for _, iss := range issues {
			diff.ColumnIssues = append(diff.ColumnIssues, iss)
			diff.UnsafeChanges = append(diff.UnsafeChanges, iss.Message)
		}
	}
	for _, col := range target.Columns {
		if _, exists := srcCols[strings.ToLower(col.Name)]; !exists {
			diff.UnsafeChanges = append(diff.UnsafeChanges, fmt.Sprintf("column %q exists on target but not on source (DROP COLUMN skipped for safety)", col.Name))
		}
	}
	srcPK := strings.ToLower(strings.Join(source.PrimaryKeys, ","))
	tgtPK := strings.ToLower(strings.Join(target.PrimaryKeys, ","))
	if srcPK != "" && tgtPK != "" && srcPK != tgtPK {
		diff.UnsafeChanges = append(diff.UnsafeChanges, fmt.Sprintf("primary key mismatch: source=(%s) target=(%s) (PK alteration skipped for safety)", srcPK, tgtPK))
	}
	return diff
}

func formatColumnTypeLabel(c ColumnSchema) string {
	if raw := strings.TrimSpace(c.RawType); raw != "" {
		if c.LogicalType == LogicalDecimal && c.Precision > 0 && !strings.Contains(raw, "(") {
			return fmt.Sprintf("%s(%d,%d)", raw, c.Precision, c.Scale)
		}
		if c.LogicalType == LogicalString && c.MaxLen > 0 && !strings.Contains(raw, "(") && !strings.EqualFold(raw, "uuid") {
			return fmt.Sprintf("%s(%d)", raw, c.MaxLen)
		}
		return raw
	}
	switch c.LogicalType {
	case LogicalDecimal:
		if c.Precision > 0 {
			return fmt.Sprintf("DECIMAL(%d,%d)", c.Precision, c.Scale)
		}
		return "DECIMAL"
	case LogicalString:
		if c.MaxLen > 0 {
			return fmt.Sprintf("VARCHAR(%d)", c.MaxLen)
		}
		return "VARCHAR"
	default:
		return string(c.LogicalType)
	}
}

func intWidthBits(c ColumnSchema) (bits int, unsigned bool) {
	raw := strings.ToLower(strings.TrimSpace(c.RawType))
	unsigned = strings.Contains(raw, "unsigned")
	base := raw
	if idx := strings.IndexByte(base, '('); idx >= 0 {
		base = strings.TrimSpace(base[:idx])
	}
	base = strings.TrimSpace(strings.ReplaceAll(base, "unsigned", ""))
	base = strings.TrimSpace(strings.ReplaceAll(base, "zerofill", ""))
	switch base {
	case "tinyint":
		return 8, unsigned
	case "smallint", "int2", "smallserial":
		return 16, unsigned
	case "mediumint":
		return 24, unsigned
	case "int", "integer", "int4", "serial":
		return 32, unsigned
	case "bigint", "int8", "bigserial":
		return 64, unsigned
	}
	if c.LogicalType == LogicalBigInt {
		return 64, unsigned
	}
	if c.LogicalType == LogicalInt {
		return 32, unsigned
	}
	return 0, false
}

func compareColumnCompatibility(src, tgt ColumnSchema) []ColumnCompatibilityIssue {
	var issues []ColumnCompatibilityIssue
	srcLabel := formatColumnTypeLabel(src)
	tgtLabel := formatColumnTypeLabel(tgt)

	add := func(kind, severity, msg string) {
		issues = append(issues, ColumnCompatibilityIssue{
			ColumnName: src.Name,
			Kind:       kind,
			SourceType: srcLabel,
			TargetType: tgtLabel,
			Severity:   severity,
			Message:    msg,
		})
	}

	switch {
	case src.LogicalType == LogicalDecimal && tgt.LogicalType == LogicalDecimal:
		if src.Precision > 0 && tgt.Precision > 0 {
			srcIntDigits := src.Precision - src.Scale
			tgtIntDigits := tgt.Precision - tgt.Scale
			reported := false
			if tgtIntDigits < srcIntDigits {
				add("decimal_integer_digits_narrowing", "error",
					fmt.Sprintf("column %q integer digits narrowed: source %s (%d integer digits) -> target %s (%d integer digits, overflow risk)",
						src.Name, srcLabel, srcIntDigits, tgtLabel, tgtIntDigits))
				reported = true
			}
			if tgt.Scale < src.Scale {
				add("decimal_scale_narrowing", "error",
					fmt.Sprintf("column %q fractional scale narrowed: source %s (scale %d) -> target %s (scale %d, rounding/truncation risk)",
						src.Name, srcLabel, src.Scale, tgtLabel, tgt.Scale))
				reported = true
			}
			if !reported && tgt.Precision < src.Precision {
				add("decimal_precision_narrowing", "error",
					fmt.Sprintf("column %q decimal precision narrowed: source %s -> target %s",
						src.Name, srcLabel, tgtLabel))
			}
		} else if src.Precision == 0 && tgt.Precision > 0 {
			// Unconstrained NUMERIC on source (e.g. PostgreSQL NUMERIC without precision) into fixed target DECIMAL(p,s)
			add("decimal_precision_narrowing", "warning",
				fmt.Sprintf("column %q unconstrained source decimal %s into bounded target %s (overflow/rounding risk)",
					src.Name, srcLabel, tgtLabel))
		}

	case src.LogicalType == LogicalDecimal && (tgt.LogicalType == LogicalFloat || tgt.LogicalType == LogicalInt || tgt.LogicalType == LogicalBigInt):
		add("decimal_precision_narrowing", "error",
			fmt.Sprintf("column %q precision loss: source %s -> target %s", src.Name, srcLabel, tgtLabel))

	case (src.LogicalType == LogicalInt || src.LogicalType == LogicalBigInt) && (tgt.LogicalType == LogicalInt || tgt.LogicalType == LogicalBigInt):
		srcBits, srcUnsigned := intWidthBits(src)
		tgtBits, tgtUnsigned := intWidthBits(tgt)
		if srcBits > 0 && tgtBits > 0 && (tgtBits < srcBits || (tgtBits == srcBits && srcUnsigned && !tgtUnsigned)) {
			add("integer_width_narrowing", "error",
				fmt.Sprintf("column %q integer range narrowed: source %s -> target %s (overflow risk)", src.Name, srcLabel, tgtLabel))
		}

	case src.LogicalType == LogicalFloat && (tgt.LogicalType == LogicalInt || tgt.LogicalType == LogicalBigInt):
		add("type_mismatch", "error",
			fmt.Sprintf("column %q fractional truncation: source %s -> target %s", src.Name, srcLabel, tgtLabel))

	case src.LogicalType == LogicalText && tgt.LogicalType == LogicalString:
		add("string_length_narrowing", "error",
			fmt.Sprintf("column %q character length narrowed: unbounded source %s -> bounded target %s (truncation risk)", src.Name, srcLabel, tgtLabel))

	case src.LogicalType == LogicalString && tgt.LogicalType == LogicalString:
		if src.MaxLen > 0 && tgt.MaxLen > 0 && tgt.MaxLen < src.MaxLen {
			add("string_length_narrowing", "error",
				fmt.Sprintf("column %q character length narrowed: source %s (max %d) -> target %s (max %d, truncation risk)",
					src.Name, srcLabel, src.MaxLen, tgtLabel, tgt.MaxLen))
		}

	case src.LogicalType == LogicalBytes && tgt.LogicalType == LogicalBytes:
		if src.MaxLen > 0 && tgt.MaxLen > 0 && tgt.MaxLen < src.MaxLen {
			add("bytes_length_narrowing", "error",
				fmt.Sprintf("column %q binary length narrowed: source %s (max %d) -> target %s (max %d, truncation risk)",
					src.Name, srcLabel, src.MaxLen, tgtLabel, tgt.MaxLen))
		}

	case src.LogicalType == LogicalDateTime && tgt.LogicalType == LogicalDate:
		add("type_mismatch", "error",
			fmt.Sprintf("column %q temporal precision narrowed: source %s -> target %s (time-of-day truncation)", src.Name, srcLabel, tgtLabel))

	case src.LogicalType == LogicalJSON && tgt.LogicalType == LogicalString:
		add("string_length_narrowing", "error",
			fmt.Sprintf("column %q JSON mapped to bounded string: source %s -> target %s (truncation risk)", src.Name, srcLabel, tgtLabel))

	case src.LogicalType != tgt.LogicalType:
		// Safe widenings that do not lose data:
		// - LogicalString -> LogicalText
		// - LogicalBool -> LogicalInt / LogicalBigInt (MySQL TINYINT(1) <-> INT)
		// - LogicalInt / LogicalBigInt -> LogicalDecimal (if integer digits >= 10/19) / LogicalFloat / LogicalText
		// - LogicalDate -> LogicalDateTime
		// - LogicalJSON -> LogicalText
		safeWiden := (src.LogicalType == LogicalString && tgt.LogicalType == LogicalText) ||
			(src.LogicalType == LogicalBool && (tgt.LogicalType == LogicalInt || tgt.LogicalType == LogicalBigInt)) ||
			(src.LogicalType == LogicalDate && tgt.LogicalType == LogicalDateTime) ||
			(src.LogicalType == LogicalJSON && tgt.LogicalType == LogicalText) ||
			(src.LogicalType == LogicalInt && (tgt.LogicalType == LogicalFloat || tgt.LogicalType == LogicalDecimal && (tgt.Precision == 0 || tgt.Precision-tgt.Scale >= 10))) ||
			(src.LogicalType == LogicalBigInt && tgt.LogicalType == LogicalDecimal && (tgt.Precision == 0 || tgt.Precision-tgt.Scale >= 19))
		if !safeWiden {
			add("type_mismatch", "error",
				fmt.Sprintf("column %q type mismatch: source %s (%s) -> target %s (%s)",
					src.Name, srcLabel, src.LogicalType, tgtLabel, tgt.LogicalType))
		}
	}

	if src.Nullable && !tgt.Nullable && tgt.DefaultVal == "" {
		add("nullability_narrowing", "warning",
			fmt.Sprintf("column %q nullability narrowed: source is NULLABLE -> target is NOT NULL without default", src.Name))
	}
	return issues
}

// SortTablesByFKDeps orders tables so parent/referenced tables always precede child/referencing tables.
// deps maps childTable -> []parentTables. Self-references are ignored. Cyclic FKs are broken deterministically
// in alphabetical order with hasCycle=true so sync/bootstrap never deadlocks.
func SortTablesByFKDeps(tables []string, deps map[string][]string) ([]string, bool) {
	set := make(map[string]bool, len(tables))
	unique := make([]string, 0, len(tables))
	for _, t := range tables {
		if !set[t] {
			set[t] = true
			unique = append(unique, t)
		}
	}
	sort.Strings(unique)

	inDegree := make(map[string]int, len(unique))
	children := make(map[string][]string, len(unique))
	for _, child := range unique {
		inDegree[child] = 0
		seenParent := make(map[string]bool)
		for _, parent := range deps[child] {
			if parent == child || !set[parent] || seenParent[parent] {
				continue
			}
			seenParent[parent] = true
			inDegree[child]++
			children[parent] = append(children[parent], child)
		}
	}
	for p := range children {
		sort.Strings(children[p])
	}

	var queue []string
	for _, t := range unique {
		if inDegree[t] == 0 {
			queue = append(queue, t)
		}
	}

	ordered := make([]string, 0, len(unique))
	visited := make(map[string]bool, len(unique))
	for len(queue) > 0 {
		sort.Strings(queue)
		cur := queue[0]
		queue = queue[1:]
		if visited[cur] {
			continue
		}
		visited[cur] = true
		ordered = append(ordered, cur)
		for _, ch := range children[cur] {
			inDegree[ch]--
			if inDegree[ch] == 0 {
				queue = append(queue, ch)
			}
		}
	}

	hasCycle := false
	if len(ordered) < len(unique) {
		hasCycle = true
		for _, t := range unique {
			if !visited[t] {
				ordered = append(ordered, t)
			}
		}
	}
	return ordered, hasCycle
}

// ComputeFKLevels assigns each table a topological depth level (0 = no parents, 1 = depends on level 0, etc.).
// Used by FK-safe batch replay: UPSERTs execute level 0 -> maxLevel, DELETEs execute maxLevel -> 0.
func ComputeFKLevels(tables []string, deps map[string][]string) map[string]int {
	ordered, _ := SortTablesByFKDeps(tables, deps)
	set := make(map[string]bool, len(ordered))
	for _, t := range ordered {
		set[t] = true
	}
	levels := make(map[string]int, len(ordered))
	for _, tbl := range ordered {
		lvl := 0
		for _, parent := range deps[tbl] {
			if parent == tbl || !set[parent] {
				continue
			}
			if pl := levels[parent] + 1; pl > lvl {
				lvl = pl
			}
		}
		levels[tbl] = lvl
	}
	return levels
}

func safeZeroDefaultSQL(lt LogicalType, dialect string) string {
	switch lt {
	case LogicalInt, LogicalBigInt, LogicalFloat, LogicalDecimal:
		return "0"
	case LogicalBool:
		if dialect == "postgres" {
			return "FALSE"
		}
		return "0"
	case LogicalDate:
		return "'1970-01-01'"
	case LogicalDateTime:
		if dialect == "sqlite" {
			return "'1970-01-01 00:00:00'"
		}
		return "CURRENT_TIMESTAMP"
	case LogicalJSON:
		if dialect == "postgres" {
			return "'{}'::jsonb"
		}
		if dialect == "sqlite" {
			return "'{}'"
		}
		return "" // MySQL <8.0.13 forbids DEFAULT on JSON/TEXT
	case LogicalBytes:
		return ""
	case LogicalText:
		if dialect == "mysql" {
			return "" // MySQL forbids DEFAULT on TEXT
		}
		return "''"
	default:
		return "''"
	}
}

func formatDefaultForDialect(def string, lt LogicalType, dialect string) string {
	s := NormalizeSafeDefault(def, lt)
	if s == "" {
		return ""
	}
	if s == "CURRENT_TIMESTAMP" {
		if dialect == "postgres" {
			return "NOW()"
		}
		return "CURRENT_TIMESTAMP"
	}
	if lt == LogicalBool {
		lower := strings.ToLower(s)
		if dialect == "postgres" {
			if lower == "1" || lower == "true" {
				return "TRUE"
			}
			return "FALSE"
		}
		if lower == "1" || lower == "true" {
			return "1"
		}
		return "0"
	}
	if dialect == "mysql" && (lt == LogicalText || lt == LogicalJSON || lt == LogicalBytes) {
		return ""
	}
	return s
}

func isPKCol(pks []string, col string) bool {
	for _, pk := range pks {
		if strings.EqualFold(pk, col) {
			return true
		}
	}
	return false
}

func validateSchemaIdentifiers(schema *TableSchema) error {
	if schema == nil {
		return fmt.Errorf("nil table schema")
	}
	if err := ValidateIdentifier(schema.TableName); err != nil {
		return err
	}
	if len(schema.Columns) == 0 {
		return fmt.Errorf("table %q has no columns", schema.TableName)
	}
	for _, c := range schema.Columns {
		if err := ValidateIdentifier(c.Name); err != nil {
			return err
		}
	}
	for _, pk := range schema.PrimaryKeys {
		if err := ValidateIdentifier(pk); err != nil {
			return err
		}
	}
	return nil
}

// BuildMySQLCreateTableDDL translates a neutral TableSchema into version-adaptive MySQL/MariaDB DDL
// (honoring MySQL 5.6 767B index limits and JSON fallback automatically).
func BuildMySQLCreateTableDDL(info MySQLServerInfo, schema *TableSchema) ([]string, error) {
	if err := validateSchemaIdentifiers(schema); err != nil {
		return nil, err
	}
	fkColSet := make(map[string]bool)
	for _, fk := range schema.ForeignKeys {
		for _, fc := range fk.Columns {
			fkColSet[strings.ToLower(fc)] = true
		}
	}
	var colDefs []string
	for _, col := range schema.Columns {
		isPK := isPKCol(schema.PrimaryKeys, col.Name)
		isIndexedKey := isPK || fkColSet[strings.ToLower(col.Name)]
		def, err := buildMySQLColDef(info, col, isPK, isIndexedKey, len(schema.PrimaryKeys), false)
		if err != nil {
			return nil, err
		}
		colDefs = append(colDefs, def)
	}
	if len(schema.PrimaryKeys) > 0 {
		quotedPKs := make([]string, len(schema.PrimaryKeys))
		for i, pk := range schema.PrimaryKeys {
			quotedPKs[i] = fmt.Sprintf("`%s`", pk)
		}
		colDefs = append(colDefs, fmt.Sprintf("PRIMARY KEY (%s)", strings.Join(quotedPKs, ", ")))
	}
	for _, idx := range schema.Indexes {
		if idx.Name == "" || len(idx.Columns) == 0 || ValidateIdentifier(idx.Name) != nil {
			continue
		}
		valid := true
		qCols := make([]string, len(idx.Columns))
		for i, c := range idx.Columns {
			if ValidateIdentifier(c) != nil {
				valid = false
				break
			}
			qCols[i] = fmt.Sprintf("`%s`", c)
		}
		if !valid {
			continue
		}
		if idx.Unique {
			colDefs = append(colDefs, fmt.Sprintf("UNIQUE KEY `%s` (%s)", idx.Name, strings.Join(qCols, ", ")))
		} else {
			colDefs = append(colDefs, fmt.Sprintf("KEY `%s` (%s)", idx.Name, strings.Join(qCols, ", ")))
		}
	}
	// Preserve foreign key constraints when all columns & ref table are valid identifiers
	for _, fk := range schema.ForeignKeys {
		if fk.RefTable == "" || len(fk.Columns) == 0 || len(fk.Columns) != len(fk.RefColumns) {
			continue
		}
		if ValidateIdentifier(fk.RefTable) != nil {
			continue
		}
		valid := true
		qCols := make([]string, len(fk.Columns))
		qRefs := make([]string, len(fk.RefColumns))
		for i := range fk.Columns {
			if ValidateIdentifier(fk.Columns[i]) != nil || ValidateIdentifier(fk.RefColumns[i]) != nil {
				valid = false
				break
			}
			qCols[i] = fmt.Sprintf("`%s`", fk.Columns[i])
			qRefs[i] = fmt.Sprintf("`%s`", fk.RefColumns[i])
		}
		if !valid {
			continue
		}
		colDefs = append(colDefs, fmt.Sprintf("FOREIGN KEY (%s) REFERENCES `%s` (%s)",
			strings.Join(qCols, ", "), fk.RefTable, strings.Join(qRefs, ", ")))
	}

	stmt := fmt.Sprintf("CREATE TABLE IF NOT EXISTS `%s` (\n\t%s\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
		schema.TableName, strings.Join(colDefs, ",\n\t"))
	return []string{stmt}, nil
}

// BuildMySQLAddColumnDDL generates a safe ALTER TABLE ADD COLUMN statement for MySQL/MariaDB.
func BuildMySQLAddColumnDDL(info MySQLServerInfo, tableName string, col ColumnSchema) (string, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return "", err
	}
	if err := ValidateIdentifier(col.Name); err != nil {
		return "", err
	}
	def, err := buildMySQLColDef(info, col, false, false, 1, true)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("ALTER TABLE `%s` ADD COLUMN %s", tableName, def), nil
}

func buildMySQLColDef(info MySQLServerInfo, col ColumnSchema, isPK, isIndexedKey bool, pkCount int, forAlter bool) (string, error) {
	sqlType := mysqlTypeForLogical(info, col, isPK, isIndexedKey, pkCount)
	var b strings.Builder
	b.WriteString(fmt.Sprintf("`%s` %s", col.Name, sqlType))

	defVal := formatDefaultForDialect(col.DefaultVal, col.LogicalType, "mysql")
	nullable := col.Nullable
	if isPK {
		nullable = false
	}
	if forAlter && !nullable && defVal == "" {
		if zeroDef := safeZeroDefaultSQL(col.LogicalType, "mysql"); zeroDef != "" {
			defVal = zeroDef
		} else {
			// MySQL forbids DEFAULT on TEXT/JSON/BLOB -> allow NULL when altering existing non-empty table
			nullable = true
		}
	}
	if !nullable {
		b.WriteString(" NOT NULL")
	} else {
		b.WriteString(" NULL")
	}
	if col.AutoInc && isPK && pkCount == 1 && (col.LogicalType == LogicalInt || col.LogicalType == LogicalBigInt) {
		b.WriteString(" AUTO_INCREMENT")
	} else if defVal != "" {
		b.WriteString(" DEFAULT " + defVal)
	}
	if col.Comment != "" {
		safeComment := strings.ReplaceAll(col.Comment, "\\", "\\\\")
		safeComment = strings.ReplaceAll(safeComment, "'", "''")
		b.WriteString(" COMMENT '" + safeComment + "'")
	}
	return b.String(), nil
}

func mysqlTypeForLogical(info MySQLServerInfo, col ColumnSchema, isPK, isIndexedKey bool, pkCount int) string {
	switch col.LogicalType {
	case LogicalInt:
		return "INT"
	case LogicalBigInt:
		return "BIGINT"
	case LogicalFloat:
		return "DOUBLE"
	case LogicalDecimal:
		p, s := col.Precision, col.Scale
		if p <= 0 || p > 65 {
			p, s = 18, 4
		}
		if s < 0 || s > p {
			s = 0
		}
		return fmt.Sprintf("DECIMAL(%d,%d)", p, s)
	case LogicalBool:
		return "TINYINT(1)"
	case LogicalDate:
		return "DATE"
	case LogicalDateTime:
		return "DATETIME"
	case LogicalJSON:
		if info.SupportsJSONObject {
			return "JSON"
		}
		return "LONGTEXT"
	case LogicalBytes:
		return "LONGBLOB"
	case LogicalText:
		if isIndexedKey {
			// MySQL cannot index unbounded TEXT as PRIMARY KEY or FOREIGN KEY
			if !info.SupportsLargePrefix {
				if isPK && pkCount > 1 {
					return "VARCHAR(64)"
				}
				return "VARCHAR(191)"
			}
			return "VARCHAR(255)"
		}
		return "TEXT"
	default: // LogicalString
		n := col.MaxLen
		if n <= 0 {
			n = 255
		}
		if isIndexedKey && !info.SupportsLargePrefix {
			limit := 191
			if isPK && pkCount > 1 {
				limit = 191 / pkCount
				if limit < 32 {
					limit = 32
				}
			}
			if n > limit {
				n = limit
			}
		} else if n > 4096 {
			return "TEXT"
		}
		return fmt.Sprintf("VARCHAR(%d)", n)
	}
}

// BuildPostgresCreateTableDDL translates a neutral TableSchema into PostgreSQL 10+ DDL statements
// (CREATE TABLE IF NOT EXISTS + non-PK indexes + COMMENT ON COLUMN statements).
func BuildPostgresCreateTableDDL(bizSchema string, schema *TableSchema) ([]string, error) {
	if err := validateSchemaIdentifiers(schema); err != nil {
		return nil, err
	}
	if bizSchema != "" {
		if err := ValidateIdentifier(bizSchema); err != nil {
			return nil, err
		}
	}
	tbl := qualifyPGIdent(bizSchema, schema.TableName)

	var colDefs []string
	var comments []string
	for _, col := range schema.Columns {
		def := buildPostgresColDef(col, isPKCol(schema.PrimaryKeys, col.Name), len(schema.PrimaryKeys), false)
		colDefs = append(colDefs, def)
		if col.Comment != "" {
			comments = append(comments, fmt.Sprintf(`COMMENT ON COLUMN %s."%s" IS '%s'`,
				tbl, col.Name, strings.ReplaceAll(col.Comment, "'", "''")))
		}
	}
	if len(schema.PrimaryKeys) > 0 {
		qPKs := make([]string, len(schema.PrimaryKeys))
		for i, pk := range schema.PrimaryKeys {
			qPKs[i] = fmt.Sprintf(`"%s"`, pk)
		}
		colDefs = append(colDefs, fmt.Sprintf("PRIMARY KEY (%s)", strings.Join(qPKs, ", ")))
	}
	for _, fk := range schema.ForeignKeys {
		if fk.RefTable == "" || len(fk.Columns) == 0 || len(fk.Columns) != len(fk.RefColumns) {
			continue
		}
		if ValidateIdentifier(fk.RefTable) != nil {
			continue
		}
		valid := true
		qCols := make([]string, len(fk.Columns))
		qRefs := make([]string, len(fk.RefColumns))
		for i := range fk.Columns {
			if ValidateIdentifier(fk.Columns[i]) != nil || ValidateIdentifier(fk.RefColumns[i]) != nil {
				valid = false
				break
			}
			qCols[i] = fmt.Sprintf(`"%s"`, fk.Columns[i])
			qRefs[i] = fmt.Sprintf(`"%s"`, fk.RefColumns[i])
		}
		if !valid {
			continue
		}
		colDefs = append(colDefs, fmt.Sprintf("FOREIGN KEY (%s) REFERENCES %s (%s)",
			strings.Join(qCols, ", "), qualifyPGIdent(bizSchema, fk.RefTable), strings.Join(qRefs, ", ")))
	}

	stmts := []string{
		fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (\n\t%s\n)", tbl, strings.Join(colDefs, ",\n\t")),
	}
	for _, idx := range schema.Indexes {
		if idx.Name == "" || len(idx.Columns) == 0 || ValidateIdentifier(idx.Name) != nil {
			continue
		}
		valid := true
		qCols := make([]string, len(idx.Columns))
		for i, c := range idx.Columns {
			if ValidateIdentifier(c) != nil {
				valid = false
				break
			}
			qCols[i] = fmt.Sprintf(`"%s"`, c)
		}
		if !valid {
			continue
		}
		uniq := ""
		if idx.Unique {
			uniq = "UNIQUE "
		}
		idxName := fmt.Sprintf("idx_%s_%s", schema.TableName, idx.Name)
		if len(idxName) > 60 {
			idxName = idxName[:60]
		}
		stmts = append(stmts, fmt.Sprintf(`CREATE %sINDEX IF NOT EXISTS "%s" ON %s (%s)`, uniq, idxName, tbl, strings.Join(qCols, ", ")))
	}
	stmts = append(stmts, comments...)
	return stmts, nil
}

// BuildPostgresAddColumnDDL generates an idempotent ALTER TABLE ADD COLUMN IF NOT EXISTS statement for PostgreSQL.
func BuildPostgresAddColumnDDL(bizSchema, tableName string, col ColumnSchema) (string, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return "", err
	}
	if err := ValidateIdentifier(col.Name); err != nil {
		return "", err
	}
	def := buildPostgresColDef(col, false, 1, true)
	return fmt.Sprintf("ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s", qualifyPGIdent(bizSchema, tableName), def), nil
}

func buildPostgresColDef(col ColumnSchema, isPK bool, pkCount int, forAlter bool) string {
	sqlType := postgresTypeForLogical(col)
	var b strings.Builder
	b.WriteString(fmt.Sprintf(`"%s" %s`, col.Name, sqlType))

	defVal := formatDefaultForDialect(col.DefaultVal, col.LogicalType, "postgres")
	nullable := col.Nullable
	if isPK {
		nullable = false
	}
	if forAlter && !nullable && defVal == "" {
		if zeroDef := safeZeroDefaultSQL(col.LogicalType, "postgres"); zeroDef != "" {
			defVal = zeroDef
		} else {
			nullable = true
		}
	}
	if col.AutoInc && isPK && pkCount == 1 && (col.LogicalType == LogicalInt || col.LogicalType == LogicalBigInt) {
		b.WriteString(" GENERATED BY DEFAULT AS IDENTITY")
	} else {
		if !nullable {
			b.WriteString(" NOT NULL")
		}
		if defVal != "" {
			b.WriteString(" DEFAULT " + defVal)
		}
	}
	return b.String()
}

func postgresTypeForLogical(col ColumnSchema) string {
	switch col.LogicalType {
	case LogicalInt:
		return "INTEGER"
	case LogicalBigInt:
		return "BIGINT"
	case LogicalFloat:
		return "DOUBLE PRECISION"
	case LogicalDecimal:
		p, s := col.Precision, col.Scale
		if p <= 0 || p > 1000 {
			p, s = 18, 4
		}
		if s < 0 || s > p {
			s = 0
		}
		return fmt.Sprintf("NUMERIC(%d,%d)", p, s)
	case LogicalBool:
		return "BOOLEAN"
	case LogicalDate:
		return "DATE"
	case LogicalDateTime:
		return "TIMESTAMPTZ"
	case LogicalJSON:
		return "JSONB"
	case LogicalBytes:
		return "BYTEA"
	case LogicalText:
		return "TEXT"
	default:
		if col.MaxLen > 0 && col.MaxLen <= 10485760 {
			return fmt.Sprintf("VARCHAR(%d)", col.MaxLen)
		}
		return "TEXT"
	}
}

// BuildSQLiteCreateTableDDL translates a neutral TableSchema into SQLite 3.x DDL statements.
func BuildSQLiteCreateTableDDL(schema *TableSchema) ([]string, error) {
	if err := validateSchemaIdentifiers(schema); err != nil {
		return nil, err
	}
	var colDefs []string
	inlineSingleAutoPK := false
	for _, col := range schema.Columns {
		isPK := isPKCol(schema.PrimaryKeys, col.Name)
		if isPK && len(schema.PrimaryKeys) == 1 && col.AutoInc && (col.LogicalType == LogicalInt || col.LogicalType == LogicalBigInt) {
			inlineSingleAutoPK = true
		}
		def := buildSQLiteColDef(col, isPK, len(schema.PrimaryKeys), false)
		colDefs = append(colDefs, def)
	}
	if len(schema.PrimaryKeys) > 0 && !inlineSingleAutoPK {
		qPKs := make([]string, len(schema.PrimaryKeys))
		for i, pk := range schema.PrimaryKeys {
			qPKs[i] = fmt.Sprintf(`"%s"`, pk)
		}
		colDefs = append(colDefs, fmt.Sprintf("PRIMARY KEY (%s)", strings.Join(qPKs, ", ")))
	}
	for _, fk := range schema.ForeignKeys {
		if fk.RefTable == "" || len(fk.Columns) == 0 || len(fk.Columns) != len(fk.RefColumns) {
			continue
		}
		if ValidateIdentifier(fk.RefTable) != nil {
			continue
		}
		valid := true
		qCols := make([]string, len(fk.Columns))
		qRefs := make([]string, len(fk.RefColumns))
		for i := range fk.Columns {
			if ValidateIdentifier(fk.Columns[i]) != nil || ValidateIdentifier(fk.RefColumns[i]) != nil {
				valid = false
				break
			}
			qCols[i] = fmt.Sprintf(`"%s"`, fk.Columns[i])
			qRefs[i] = fmt.Sprintf(`"%s"`, fk.RefColumns[i])
		}
		if !valid {
			continue
		}
		colDefs = append(colDefs, fmt.Sprintf(`FOREIGN KEY (%s) REFERENCES "%s" (%s)`,
			strings.Join(qCols, ", "), fk.RefTable, strings.Join(qRefs, ", ")))
	}

	stmts := []string{
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS "%s" (%s)`, schema.TableName, strings.Join(colDefs, ", ")),
	}
	for _, idx := range schema.Indexes {
		if idx.Name == "" || len(idx.Columns) == 0 || ValidateIdentifier(idx.Name) != nil {
			continue
		}
		valid := true
		qCols := make([]string, len(idx.Columns))
		for i, c := range idx.Columns {
			if ValidateIdentifier(c) != nil {
				valid = false
				break
			}
			qCols[i] = fmt.Sprintf(`"%s"`, c)
		}
		if !valid {
			continue
		}
		uniq := ""
		if idx.Unique {
			uniq = "UNIQUE "
		}
		idxName := fmt.Sprintf("idx_%s_%s", schema.TableName, idx.Name)
		stmts = append(stmts, fmt.Sprintf(`CREATE %sINDEX IF NOT EXISTS "%s" ON "%s" (%s)`, uniq, idxName, schema.TableName, strings.Join(qCols, ", ")))
	}
	return stmts, nil
}

// BuildSQLiteAddColumnDDL generates an ALTER TABLE ADD COLUMN statement for SQLite 3.x.
func BuildSQLiteAddColumnDDL(tableName string, col ColumnSchema) (string, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return "", err
	}
	if err := ValidateIdentifier(col.Name); err != nil {
		return "", err
	}
	def := buildSQLiteColDef(col, false, 1, true)
	return fmt.Sprintf(`ALTER TABLE "%s" ADD COLUMN %s`, tableName, def), nil
}

func buildSQLiteColDef(col ColumnSchema, isPK bool, pkCount int, forAlter bool) string {
	sqlType := sqliteTypeForLogical(col.LogicalType)
	var b strings.Builder
	b.WriteString(fmt.Sprintf(`"%s" %s`, col.Name, sqlType))

	if isPK && pkCount == 1 && col.AutoInc && (col.LogicalType == LogicalInt || col.LogicalType == LogicalBigInt) {
		b.WriteString(" PRIMARY KEY AUTOINCREMENT")
		return b.String()
	}

	defVal := formatDefaultForDialect(col.DefaultVal, col.LogicalType, "sqlite")
	nullable := col.Nullable
	if isPK {
		nullable = false
	}
	if forAlter && !nullable && defVal == "" {
		if zeroDef := safeZeroDefaultSQL(col.LogicalType, "sqlite"); zeroDef != "" {
			defVal = zeroDef
		} else {
			nullable = true
		}
	}
	if !nullable {
		b.WriteString(" NOT NULL")
	}
	if defVal != "" {
		b.WriteString(" DEFAULT " + defVal)
	}
	return b.String()
}

func sqliteTypeForLogical(lt LogicalType) string {
	switch lt {
	case LogicalInt, LogicalBigInt, LogicalBool:
		return "INTEGER"
	case LogicalFloat, LogicalDecimal:
		return "REAL"
	case LogicalBytes:
		return "BLOB"
	default:
		return "TEXT"
	}
}
