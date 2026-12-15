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
	Generated   bool        `json:"generated,omitempty"` // True for VIRTUAL/STORED generated columns (excluded from DDL write & DML upsert)
	OnUpdate    string      `json:"on_update,omitempty"` // Safe MySQL ON UPDATE clause (e.g. "CURRENT_TIMESTAMP" or "CURRENT_TIMESTAMP(3)")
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
	Name      string   `json:"name"`
	Columns   []string `json:"columns"`
	SubParts  []int    `json:"sub_parts,omitempty"`  // Optional per-column prefix length (MySQL SUB_PART; 0 = full column)
	IndexType string   `json:"index_type,omitempty"` // Optional index type (e.g. BTREE, FULLTEXT, SPATIAL)
	Unique    bool     `json:"unique,omitempty"`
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
	SourceDriver string          `json:"source_driver,omitempty"` // Originating DB driver ("mysql", "mariadb", "postgres", "sqlite") for homogeneous type fidelity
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

// SchemaDiff captures safe additive/widening schema changes vs. unsafe destructive changes and column compatibility risks.
type SchemaDiff struct {
	TableName       string                     `json:"table_name"`
	MissingTable    bool                       `json:"missing_table"`
	AddedColumns    []ColumnSchema             `json:"added_columns,omitempty"`
	WidenedColumns  []ColumnSchema             `json:"widened_columns,omitempty"`  // Strictly lossless online widenings (e.g. VARCHAR(32)->255, INT->BIGINT, NOT NULL->NULL)
	DroppedColumns  []string                   `json:"dropped_columns,omitempty"`  // Present on target but missing on source (never auto-dropped remotely)
	ModifiedColumns []string                   `json:"modified_columns,omitempty"` // Non-widening column attribute/type changes requiring local trigger/cache refresh
	UnsafeChanges   []string                   `json:"unsafe_changes,omitempty"`
	ColumnIssues    []ColumnCompatibilityIssue `json:"column_issues,omitempty"`
}

// HasSafeChanges reports whether there is a safe additive or lossless widening DDL action.
func (d SchemaDiff) HasSafeChanges() bool {
	return d.MissingTable || len(d.AddedColumns) > 0 || len(d.WidenedColumns) > 0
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

// SchemaModifyAdapter is optionally implemented by adapters that support safe online widening
// ALTER TABLE MODIFY/ALTER COLUMN statements (MySQL/MariaDB, PostgreSQL).
type SchemaModifyAdapter interface {
	BuildModifyColumnDDL(tableName string, targetCol, desiredCol ColumnSchema) ([]string, error)
}

// SourceAwareSchemaDDLAdapter is optionally implemented by adapters (such as MySQLAdapter) that can
// preserve lossless native column types when source and target share the same DB dialect family.
type SourceAwareSchemaDDLAdapter interface {
	BuildAddColumnDDLWithSource(sourceDriver, tableName string, col ColumnSchema) (string, error)
	BuildModifyColumnDDLWithSource(sourceDriver, tableName string, targetCol, desiredCol ColumnSchema) ([]string, error)
}

// TriggerCoverageInspector is optionally implemented by trigger-capable DB adapters to list all
// business tables that currently have active managed TreeSync triggers in O(1) catalog query.
// Used by SchemaWatch to self-heal triggers lost after DROP TABLE + recreate or manual trigger drops.
type TriggerCoverageInspector interface {
	ListManagedTriggerTables(ctx context.Context) (map[string]bool, error)
}

var (
	reTypeDims             = regexp.MustCompile(`\(\s*(\d+)(?:\s*,\s*(\d+))?\s*\)`)
	rePlainNum             = regexp.MustCompile(`^-?\d+(?:\.\d+)?$`)
	reCurrentTimestampFSP  = regexp.MustCompile(`^CURRENT_TIMESTAMP\([0-6]\)$`)
	reMySQLOnUpdateTS      = regexp.MustCompile(`(?i)\bon\s+update\s+(current_timestamp(?:\([0-6]\))?)`)
	reMySQLIntType         = regexp.MustCompile(`^(tinyint|smallint|mediumint|int|bigint)(?:\(\d{1,3}\))?(?:\s+unsigned)?$`)
	reMySQLDecimalType     = regexp.MustCompile(`^decimal\((\d{1,2})(?:,(\d{1,2}))?\)(?:\s+unsigned)?$`)
	reMySQLFloatType       = regexp.MustCompile(`^(float|double)(?:\(\d{1,2},\d{1,2}\))?(?:\s+unsigned)?$`)
	reMySQLCharType        = regexp.MustCompile(`^(char|varchar)\((\d{1,5})\)$`)
	reMySQLBinaryType      = regexp.MustCompile(`^(binary|varbinary)\((\d{1,5})\)$`)
	reMySQLTemporalType    = regexp.MustCompile(`^(datetime|timestamp|time)(?:\(([0-6])\))?$`)
	reMySQLYearType        = regexp.MustCompile(`^year(?:\(4\))?$`)
	reMySQLBitType         = regexp.MustCompile(`^bit\((\d{1,2})\)$`)
	reMySQLSpatialType     = regexp.MustCompile(`^(geometry|point|linestring|polygon|multipoint|multilinestring|multipolygon|geometrycollection)$`)
)

// NormalizeSafeMySQLOnUpdate extracts a safe MySQL ON UPDATE CURRENT_TIMESTAMP[(fsp)] clause from EXTRA.
func NormalizeSafeMySQLOnUpdate(extra string) string {
	m := reMySQLOnUpdateTS.FindStringSubmatch(strings.TrimSpace(extra))
	if len(m) < 2 {
		return ""
	}
	return strings.ToUpper(strings.TrimSpace(m[1]))
}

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
	// Reject function calls / sequences except standard CURRENT_TIMESTAMP[(0-6)] / NOW()
	if upper == "CURRENT_TIMESTAMP" || upper == "CURRENT_TIMESTAMP()" || upper == "NOW()" {
		if lt == LogicalDateTime {
			return "CURRENT_TIMESTAMP"
		}
		return ""
	}
	if reCurrentTimestampFSP.MatchString(upper) {
		if lt == LogicalDateTime {
			return upper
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

// DiffTableSchema compares source and target schemas and separates safe additive/widening DDL
// (missing table, added columns, strictly lossless widened columns) from unsafe destructive changes
// (dropped columns, PK changes) and per-column precision / scale / length / width / type narrowing risks.
func DiffTableSchema(source, target *TableSchema) SchemaDiff {
	diff := SchemaDiff{TableName: source.TableName}
	if target == nil {
		diff.MissingTable = true
		return diff
	}
	tgtCols := target.ColumnMap()
	srcCols := source.ColumnMap()

	for _, col := range source.Columns {
		if col.Generated {
			continue
		}
		tgtCol, exists := tgtCols[strings.ToLower(col.Name)]
		if !exists {
			diff.AddedColumns = append(diff.AddedColumns, col)
			continue
		}
		isPK := isPKCol(source.PrimaryKeys, col.Name) || isPKCol(target.PrimaryKeys, tgtCol.Name)
		widened := IsSafeColumnWidening(col, tgtCol, isPK)
		if widened {
			diff.WidenedColumns = append(diff.WidenedColumns, col)
		} else if !ColumnsStructurallyEqual(col, tgtCol) {
			diff.ModifiedColumns = append(diff.ModifiedColumns, col.Name)
		}
		issues := compareColumnCompatibility(col, tgtCol)
		for _, iss := range issues {
			diff.ColumnIssues = append(diff.ColumnIssues, iss)
			diff.UnsafeChanges = append(diff.UnsafeChanges, iss.Message)
		}
	}
	for _, col := range target.Columns {
		if col.Generated {
			continue
		}
		if _, exists := srcCols[strings.ToLower(col.Name)]; !exists {
			diff.DroppedColumns = append(diff.DroppedColumns, col.Name)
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

func normalizedRawTypeBase(raw string) (base string, unsigned bool) {
	norm := strings.ToLower(strings.TrimSpace(raw))
	unsigned = strings.Contains(norm, "unsigned")
	base = norm
	if idx := strings.IndexByte(base, '('); idx >= 0 {
		base = strings.TrimSpace(base[:idx])
	}
	base = strings.TrimSpace(strings.ReplaceAll(base, "unsigned", ""))
	base = strings.TrimSpace(strings.ReplaceAll(base, "zerofill", ""))
	return base, unsigned
}

func textTierRank(raw string) int {
	base, _ := normalizedRawTypeBase(raw)
	switch base {
	case "tinytext":
		return 1
	case "text":
		return 2
	case "mediumtext":
		return 3
	case "longtext", "clob":
		return 4
	default:
		return 2
	}
}

func blobTierRank(raw string) int {
	base, _ := normalizedRawTypeBase(raw)
	switch base {
	case "tinyblob":
		return 1
	case "blob":
		return 2
	case "mediumblob":
		return 3
	case "longblob", "bytea":
		return 4
	default:
		return 0
	}
}

func floatWidthBits(raw string) int {
	base, _ := normalizedRawTypeBase(raw)
	switch base {
	case "float", "float4", "real":
		return 32
	case "double", "double precision", "float8":
		return 64
	default:
		return 64
	}
}

func temporalKindAndFSP(col ColumnSchema) (kind string, fsp int) {
	norm := strings.ToLower(strings.TrimSpace(col.RawType))
	if m := reTypeDims.FindStringSubmatch(norm); len(m) >= 2 {
		fsp, _ = strconv.Atoi(m[1])
		if fsp < 0 {
			fsp = 0
		}
		if fsp > 6 {
			fsp = 6
		}
	}
	base, _ := normalizedRawTypeBase(norm)
	switch {
	case strings.HasPrefix(base, "timestamp"):
		return "timestamp", fsp
	case strings.HasPrefix(base, "datetime"):
		return "datetime", fsp
	default:
		return "", fsp
	}
}

func stringBaseKind(raw string) string {
	base, _ := normalizedRawTypeBase(raw)
	switch {
	case base == "enum":
		return "enum"
	case base == "set":
		return "set"
	case base == "char" || base == "character" || base == "bpchar":
		return "char"
	case strings.Contains(base, "varchar") || base == "character varying" || base == "nvarchar" || base == "":
		return "varchar"
	default:
		return base
	}
}

// IsSafeColumnWidening reports whether evolving an existing target column (tgt) into desired source column (src)
// is strictly lossless online widening:
//   - Never alters primary keys, generated columns, or auto_increment flags
//   - Never narrows nullability (NULL -> NOT NULL)
//   - Never converts signed -> unsigned or performs cross-family conversions (e.g. VARCHAR <-> INT)
//   - Permits strictly wider lengths/tiers/integer widths/decimal precision/scale/temporal fsp and NOT NULL -> NULL
func IsSafeColumnWidening(src, tgt ColumnSchema, isPK bool) bool {
	if isPK || src.Generated || tgt.Generated || src.AutoInc != tgt.AutoInc {
		return false
	}
	// Tightening NULL -> NOT NULL is never safe online.
	if tgt.Nullable && !src.Nullable {
		return false
	}
	nullRelaxed := !tgt.Nullable && src.Nullable

	typeWidened := false
	typeEquivalent := false

	switch {
	case src.LogicalType == LogicalString && tgt.LogicalType == LogicalString:
		srcKind := stringBaseKind(src.RawType)
		tgtKind := stringBaseKind(tgt.RawType)
		if srcKind == "enum" || srcKind == "set" || tgtKind == "enum" || tgtKind == "set" {
			if strings.EqualFold(strings.TrimSpace(src.RawType), strings.TrimSpace(tgt.RawType)) {
				typeEquivalent = true
			} else {
				return false
			}
		} else if tgtKind == "varchar" && srcKind == "char" {
			// VARCHAR -> CHAR changes trailing-space semantics and can truncate.
			return false
		} else if tgtKind == "char" && srcKind == "varchar" {
			if src.MaxLen > 0 && tgt.MaxLen > 0 && src.MaxLen >= tgt.MaxLen {
				typeWidened = true
			} else {
				return false
			}
		} else if srcKind == tgtKind {
			if src.MaxLen > 0 && tgt.MaxLen > 0 {
				if src.MaxLen > tgt.MaxLen {
					typeWidened = true
				} else if src.MaxLen == tgt.MaxLen {
					typeEquivalent = true
				} else {
					return false
				}
			} else if src.MaxLen == tgt.MaxLen {
				typeEquivalent = true
			} else {
				return false
			}
		} else {
			return false
		}

	case tgt.LogicalType == LogicalString && src.LogicalType == LogicalText:
		tgtKind := stringBaseKind(tgt.RawType)
		if tgtKind == "enum" || tgtKind == "set" {
			return false
		}
		typeWidened = true

	case src.LogicalType == LogicalText && tgt.LogicalType == LogicalText:
		srcRank := textTierRank(src.RawType)
		tgtRank := textTierRank(tgt.RawType)
		if srcRank > tgtRank {
			typeWidened = true
		} else if srcRank == tgtRank {
			typeEquivalent = true
		} else {
			return false
		}

	case (src.LogicalType == LogicalInt || src.LogicalType == LogicalBigInt) && (tgt.LogicalType == LogicalInt || tgt.LogicalType == LogicalBigInt):
		srcBits, srcUnsigned := intWidthBits(src)
		tgtBits, tgtUnsigned := intWidthBits(tgt)
		if srcBits <= 0 || tgtBits <= 0 {
			return false
		}
		// Signed -> unsigned rejects negative values; never safe.
		if !tgtUnsigned && srcUnsigned {
			return false
		}
		if srcBits == tgtBits && srcUnsigned == tgtUnsigned {
			typeEquivalent = true
		} else if srcBits > tgtBits && (srcUnsigned == tgtUnsigned || (tgtUnsigned && !srcUnsigned)) {
			// Same signedness with strictly wider bits, OR narrower unsigned -> wider signed (e.g. INT UNSIGNED -> BIGINT).
			typeWidened = true
		} else {
			return false
		}

	case src.LogicalType == LogicalFloat && tgt.LogicalType == LogicalFloat:
		srcBits := floatWidthBits(src.RawType)
		tgtBits := floatWidthBits(tgt.RawType)
		_, srcUnsigned := normalizedRawTypeBase(src.RawType)
		_, tgtUnsigned := normalizedRawTypeBase(tgt.RawType)
		if !tgtUnsigned && srcUnsigned {
			return false
		}
		if srcBits > tgtBits {
			typeWidened = true
		} else if srcBits == tgtBits && srcUnsigned == tgtUnsigned {
			typeEquivalent = true
		} else {
			return false
		}

	case src.LogicalType == LogicalDecimal && tgt.LogicalType == LogicalDecimal:
		_, srcUnsigned := normalizedRawTypeBase(src.RawType)
		_, tgtUnsigned := normalizedRawTypeBase(tgt.RawType)
		if !tgtUnsigned && srcUnsigned {
			return false
		}
		if src.Precision > 0 && tgt.Precision > 0 {
			srcInt := src.Precision - src.Scale
			tgtInt := tgt.Precision - tgt.Scale
			if srcInt < tgtInt || src.Scale < tgt.Scale {
				return false
			}
			if srcInt > tgtInt || src.Scale > tgt.Scale || (tgtUnsigned && !srcUnsigned) {
				typeWidened = true
			} else {
				typeEquivalent = true
			}
		} else if src.Precision == 0 && tgt.Precision > 0 {
			typeWidened = true
		} else if src.Precision == 0 && tgt.Precision == 0 {
			typeEquivalent = true
		} else {
			return false
		}

	case tgt.LogicalType == LogicalDate && src.LogicalType == LogicalDateTime:
		typeWidened = true

	case src.LogicalType == LogicalDateTime && tgt.LogicalType == LogicalDateTime:
		srcKind, srcFSP := temporalKindAndFSP(src)
		tgtKind, tgtFSP := temporalKindAndFSP(tgt)
		// Avoid silent TIMESTAMP <-> DATETIME conversion on homogeneous MySQL (timezone semantics differ).
		if srcKind != "" && tgtKind != "" && srcKind != tgtKind {
			return false
		}
		if srcFSP > tgtFSP {
			typeWidened = true
		} else if srcFSP == tgtFSP {
			typeEquivalent = true
		} else {
			return false
		}

	case src.LogicalType == LogicalBytes && tgt.LogicalType == LogicalBytes:
		srcBlob := blobTierRank(src.RawType)
		tgtBlob := blobTierRank(tgt.RawType)
		if srcBlob > 0 && tgtBlob > 0 {
			if srcBlob > tgtBlob {
				typeWidened = true
			} else if srcBlob == tgtBlob {
				typeEquivalent = true
			} else {
				return false
			}
		} else if srcBlob > 0 && tgtBlob == 0 {
			// BINARY/VARBINARY -> *BLOB
			typeWidened = true
		} else if srcBlob == 0 && tgtBlob == 0 {
			srcBase, _ := normalizedRawTypeBase(src.RawType)
			tgtBase, _ := normalizedRawTypeBase(tgt.RawType)
			if tgtBase == "varbinary" && srcBase == "binary" {
				return false
			}
			if src.MaxLen > 0 && tgt.MaxLen > 0 {
				if src.MaxLen > tgt.MaxLen || (tgtBase == "binary" && srcBase == "varbinary" && src.MaxLen >= tgt.MaxLen) {
					typeWidened = true
				} else if src.MaxLen == tgt.MaxLen && srcBase == tgtBase {
					typeEquivalent = true
				} else {
					return false
				}
			} else if src.MaxLen == tgt.MaxLen && srcBase == tgtBase {
				typeEquivalent = true
			} else {
				return false
			}
		} else {
			return false
		}

	case src.LogicalType == tgt.LogicalType:
		if strings.EqualFold(strings.TrimSpace(src.RawType), strings.TrimSpace(tgt.RawType)) {
			typeEquivalent = true
		} else {
			return false
		}

	default:
		return false
	}

	return typeWidened || (typeEquivalent && nullRelaxed)
}

// ColumnsStructurallyEqual reports whether two ColumnSchemas have identical name, type, dimensions,
// nullability, default, auto_increment, generated, and on_update properties.
func ColumnsStructurallyEqual(a, b ColumnSchema) bool {
	return strings.EqualFold(a.Name, b.Name) &&
		a.LogicalType == b.LogicalType &&
		strings.EqualFold(strings.TrimSpace(a.RawType), strings.TrimSpace(b.RawType)) &&
		a.MaxLen == b.MaxLen &&
		a.Precision == b.Precision &&
		a.Scale == b.Scale &&
		a.Nullable == b.Nullable &&
		a.DefaultVal == b.DefaultVal &&
		a.AutoInc == b.AutoInc &&
		a.Generated == b.Generated &&
		strings.EqualFold(strings.TrimSpace(a.OnUpdate), strings.TrimSpace(b.OnUpdate))
}

// SchemaNeedsLocalTriggerOrCacheRefresh reports whether live differs from prev in any way that
// could stale local CDC triggers (column added/dropped/renamed/type-changed/PK changed) or schema caches.
func SchemaNeedsLocalTriggerOrCacheRefresh(live, prev *TableSchema) bool {
	if live == nil || prev == nil {
		return live != prev
	}
	if len(live.PrimaryKeys) != len(prev.PrimaryKeys) {
		return true
	}
	for i := range live.PrimaryKeys {
		if !strings.EqualFold(live.PrimaryKeys[i], prev.PrimaryKeys[i]) {
			return true
		}
	}
	if len(live.Columns) != len(prev.Columns) {
		return true
	}
	for i := range live.Columns {
		if !ColumnsStructurallyEqual(live.Columns[i], prev.Columns[i]) {
			return true
		}
	}
	return false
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

	case src.LogicalType == LogicalText && tgt.LogicalType == LogicalText:
		if textTierRank(src.RawType) > textTierRank(tgt.RawType) {
			add("string_length_narrowing", "error",
				fmt.Sprintf("column %q text storage tier narrowed: source %s -> target %s (truncation risk)", src.Name, srcLabel, tgtLabel))
		}

	case src.LogicalType == LogicalString && tgt.LogicalType == LogicalString:
		if src.MaxLen > 0 && tgt.MaxLen > 0 && tgt.MaxLen < src.MaxLen {
			add("string_length_narrowing", "error",
				fmt.Sprintf("column %q character length narrowed: source %s (max %d) -> target %s (max %d, truncation risk)",
					src.Name, srcLabel, src.MaxLen, tgtLabel, tgt.MaxLen))
		}

	case src.LogicalType == LogicalBytes && tgt.LogicalType == LogicalBytes:
		srcBlob := blobTierRank(src.RawType)
		tgtBlob := blobTierRank(tgt.RawType)
		if srcBlob > 0 && tgtBlob > 0 && tgtBlob < srcBlob {
			add("bytes_length_narrowing", "error",
				fmt.Sprintf("column %q blob storage tier narrowed: source %s -> target %s (truncation risk)", src.Name, srcLabel, tgtLabel))
		} else if src.MaxLen > 0 && tgt.MaxLen > 0 && tgt.MaxLen < src.MaxLen {
			add("bytes_length_narrowing", "error",
				fmt.Sprintf("column %q binary length narrowed: source %s (max %d) -> target %s (max %d, truncation risk)",
					src.Name, srcLabel, src.MaxLen, tgtLabel, tgt.MaxLen))
		}

	case src.LogicalType == LogicalDateTime && tgt.LogicalType == LogicalDateTime:
		_, srcFSP := temporalKindAndFSP(src)
		_, tgtFSP := temporalKindAndFSP(tgt)
		if srcFSP > tgtFSP {
			add("temporal_precision_narrowing", "warning",
				fmt.Sprintf("column %q fractional seconds narrowed: source %s -> target %s (sub-second truncation)", src.Name, srcLabel, tgtLabel))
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
	if strings.HasPrefix(s, "CURRENT_TIMESTAMP") {
		if dialect == "postgres" {
			return "NOW()"
		}
		if dialect == "sqlite" {
			return "CURRENT_TIMESTAMP"
		}
		return s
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
// (preserving exact homogeneous MySQL types, prefix/fulltext/spatial indexes, and honoring MySQL 5.6 767B limits & JSON fallback).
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
	colSQLTypes := make(map[string]string, len(schema.Columns))
	activeCols := make(map[string]bool, len(schema.Columns))
	var colDefs []string
	for _, col := range schema.Columns {
		if col.Generated {
			continue
		}
		isPK := isPKCol(schema.PrimaryKeys, col.Name)
		isIndexedKey := isPK || fkColSet[strings.ToLower(col.Name)]
		def, sqlType, err := buildMySQLColDefWithType(info, schema.SourceDriver, col, isPK, isIndexedKey, len(schema.PrimaryKeys), false)
		if err != nil {
			return nil, err
		}
		colSQLTypes[strings.ToLower(col.Name)] = sqlType
		activeCols[strings.ToLower(col.Name)] = true
		colDefs = append(colDefs, def)
	}
	if len(colDefs) == 0 {
		return nil, fmt.Errorf("table %q has no non-generated columns", schema.TableName)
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
		idxType := strings.ToUpper(strings.TrimSpace(idx.IndexType))
		valid := true
		qCols := make([]string, len(idx.Columns))
		for i, c := range idx.Columns {
			if ValidateIdentifier(c) != nil || !activeCols[strings.ToLower(c)] {
				valid = false
				break
			}
			colTypeUpper := strings.ToUpper(colSQLTypes[strings.ToLower(c)])
			// MySQL cannot create direct B-Tree indexes on JSON columns.
			if colTypeUpper == "JSON" && idxType != "FULLTEXT" {
				valid = false
				break
			}
			subPart := 0
			if i < len(idx.SubParts) && idx.SubParts[i] > 0 {
				subPart = idx.SubParts[i]
			}
			if idxType != "FULLTEXT" && idxType != "SPATIAL" && mysqlTypeRequiresIndexPrefix(colTypeUpper) {
				maxPrefix := 255
				if !info.SupportsLargePrefix {
					maxPrefix = 191 / max(1, len(idx.Columns))
					if maxPrefix < 32 {
						maxPrefix = 32
					}
				}
				if subPart <= 0 || (!info.SupportsLargePrefix && subPart > maxPrefix) {
					subPart = maxPrefix
				}
			}
			if subPart > 0 && idxType != "FULLTEXT" && idxType != "SPATIAL" {
				qCols[i] = fmt.Sprintf("`%s`(%d)", c, subPart)
			} else {
				qCols[i] = fmt.Sprintf("`%s`", c)
			}
		}
		if !valid {
			continue
		}
		switch {
		case idxType == "FULLTEXT":
			colDefs = append(colDefs, fmt.Sprintf("FULLTEXT KEY `%s` (%s)", idx.Name, strings.Join(qCols, ", ")))
		case idxType == "SPATIAL":
			colDefs = append(colDefs, fmt.Sprintf("SPATIAL KEY `%s` (%s)", idx.Name, strings.Join(qCols, ", ")))
		case idx.Unique:
			colDefs = append(colDefs, fmt.Sprintf("UNIQUE KEY `%s` (%s)", idx.Name, strings.Join(qCols, ", ")))
		default:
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
			if ValidateIdentifier(fk.Columns[i]) != nil || ValidateIdentifier(fk.RefColumns[i]) != nil || !activeCols[strings.ToLower(fk.Columns[i])] {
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
	return BuildMySQLAddColumnDDLWithSource(info, "", tableName, col)
}

// BuildMySQLAddColumnDDLWithSource generates a safe ALTER TABLE ADD COLUMN statement preserving
// native MySQL types when originating from MySQL/MariaDB.
func BuildMySQLAddColumnDDLWithSource(info MySQLServerInfo, sourceDriver, tableName string, col ColumnSchema) (string, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return "", err
	}
	if err := ValidateIdentifier(col.Name); err != nil {
		return "", err
	}
	if col.Generated {
		return "", fmt.Errorf("skipping generated column %s.%s", tableName, col.Name)
	}
	def, _, err := buildMySQLColDefWithType(info, sourceDriver, col, false, false, 1, true)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("ALTER TABLE `%s` ADD COLUMN %s", tableName, def), nil
}

// BuildMySQLModifyColumnDDL generates a strictly lossless widening ALTER TABLE MODIFY COLUMN statement
// for MySQL/MariaDB after re-validating IsSafeColumnWidening(desiredCol, targetCol, false).
func BuildMySQLModifyColumnDDL(info MySQLServerInfo, sourceDriver, tableName string, targetCol, desiredCol ColumnSchema) ([]string, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	if err := ValidateIdentifier(desiredCol.Name); err != nil {
		return nil, err
	}
	if !IsSafeColumnWidening(desiredCol, targetCol, false) {
		return nil, nil
	}
	merged := desiredCol
	if merged.Comment == "" {
		merged.Comment = targetCol.Comment
	}
	if merged.OnUpdate == "" {
		merged.OnUpdate = targetCol.OnUpdate
	}
	def, _, err := buildMySQLColDefWithType(info, sourceDriver, merged, false, false, 1, false)
	if err != nil {
		return nil, err
	}
	return []string{fmt.Sprintf("ALTER TABLE `%s` MODIFY COLUMN %s", tableName, def)}, nil
}

func mysqlTypeRequiresIndexPrefix(upperSQLType string) bool {
	return strings.Contains(upperSQLType, "TEXT") || strings.Contains(upperSQLType, "BLOB")
}

func isHomogeneousMySQLSource(sourceDriver string) bool {
	d := strings.ToLower(strings.TrimSpace(sourceDriver))
	return d == "mysql" || d == "mariadb"
}

func isExplicitForeignDriver(sourceDriver string) bool {
	d := strings.ToLower(strings.TrimSpace(sourceDriver))
	return d != "" && d != "mysql" && d != "mariadb"
}

func validateMySQLEnumOrSet(raw string) (string, bool) {
	norm := strings.TrimSpace(raw)
	lower := strings.ToLower(norm)
	var kw string
	var rest string
	switch {
	case strings.HasPrefix(lower, "enum(") && strings.HasSuffix(norm, ")"):
		kw = "ENUM"
		rest = norm[5 : len(norm)-1]
	case strings.HasPrefix(lower, "set(") && strings.HasSuffix(norm, ")"):
		kw = "SET"
		rest = norm[4 : len(norm)-1]
	default:
		return "", false
	}
	if rest == "" || strings.ContainsAny(rest, ";\r\n\x00") || strings.Contains(rest, "--") || strings.Contains(rest, "/*") {
		return "", false
	}
	// Strictly parse comma-separated single-quoted literals.
	i := 0
	count := 0
	for i < len(rest) {
		for i < len(rest) && rest[i] == ' ' {
			i++
		}
		if i >= len(rest) || rest[i] != '\'' {
			return "", false
		}
		i++
		closed := false
		for i < len(rest) {
			if rest[i] == '\\' {
				if i+1 >= len(rest) {
					return "", false
				}
				i += 2
				continue
			}
			if rest[i] == '\'' {
				if i+1 < len(rest) && rest[i+1] == '\'' {
					i += 2
					continue
				}
				i++
				closed = true
				break
			}
			i++
		}
		if !closed {
			return "", false
		}
		count++
		for i < len(rest) && rest[i] == ' ' {
			i++
		}
		if i == len(rest) {
			break
		}
		if rest[i] != ',' {
			return "", false
		}
		i++
	}
	if count == 0 {
		return "", false
	}
	return kw + "(" + rest + ")", true
}

func sanitizeMySQLNativeType(info MySQLServerInfo, sourceDriver string, col ColumnSchema, isPK, isIndexedKey bool, pkCount int) (string, bool) {
	if isExplicitForeignDriver(sourceDriver) {
		return "", false
	}
	raw := strings.TrimSpace(col.RawType)
	if raw == "" || strings.ContainsAny(raw, ";\r\n\x00`") || strings.Contains(raw, "--") || strings.Contains(raw, "/*") {
		return "", false
	}
	collapsed := strings.Join(strings.Fields(raw), " ")
	lower := strings.ToLower(collapsed)

	// Enum / Set preserve literal list verbatim after strict lexical validation.
	if strings.HasPrefix(lower, "enum(") || strings.HasPrefix(lower, "set(") {
		return validateMySQLEnumOrSet(collapsed)
	}

	switch lower {
	case "tinytext", "text", "mediumtext", "longtext":
		if isIndexedKey {
			return "", false // Let mysqlTypeForLogical cap PK/FK text safely
		}
		// Preserve exact text tier (e.g. MEDIUMTEXT / LONGTEXT) instead of downgrading to 64KB TEXT.
		if lower == "text" && !isHomogeneousMySQLSource(sourceDriver) {
			return "TEXT", true
		}
		return strings.ToUpper(lower), true
	case "tinyblob", "blob", "mediumblob", "longblob":
		// When sourceDriver is unknown (legacy single-col DDL), keep SQLite "BLOB" as LONGBLOB
		// unless explicitly known to be MySQL/MariaDB or a MySQL-specific tier (tiny/medium/long).
		if lower == "blob" && !isHomogeneousMySQLSource(sourceDriver) {
			return "", false
		}
		return strings.ToUpper(lower), true
	case "json":
		if info.SupportsJSONObject {
			return "JSON", true
		}
		return "LONGTEXT", true
	case "date":
		return "DATE", true
	}

	if reMySQLIntType.MatchString(lower) {
		return strings.ToUpper(lower), true
	}
	if m := reMySQLDecimalType.FindStringSubmatch(lower); len(m) >= 2 {
		p, _ := strconv.Atoi(m[1])
		s := 0
		if len(m) >= 3 && m[2] != "" {
			s, _ = strconv.Atoi(m[2])
		}
		if p >= 1 && p <= 65 && s >= 0 && s <= p && s <= 30 {
			return strings.ToUpper(lower), true
		}
	}
	if reMySQLFloatType.MatchString(lower) {
		return strings.ToUpper(lower), true
	}
	if m := reMySQLCharType.FindStringSubmatch(lower); len(m) == 3 {
		kw := strings.ToUpper(m[1])
		n, _ := strconv.Atoi(m[2])
		maxAllowed := 16383
		if kw == "CHAR" {
			maxAllowed = 255
		}
		if n >= 1 && n <= maxAllowed {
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
			}
			return fmt.Sprintf("%s(%d)", kw, n), true
		}
	}
	if m := reMySQLBinaryType.FindStringSubmatch(lower); len(m) == 3 {
		kw := strings.ToUpper(m[1])
		n, _ := strconv.Atoi(m[2])
		maxAllowed := 65535
		if kw == "BINARY" {
			maxAllowed = 255
		}
		if n >= 1 && n <= maxAllowed {
			return fmt.Sprintf("%s(%d)", kw, n), true
		}
	}
	if reMySQLTemporalType.MatchString(lower) {
		return strings.ToUpper(lower), true
	}
	if reMySQLYearType.MatchString(lower) {
		return "YEAR", true
	}
	if m := reMySQLBitType.FindStringSubmatch(lower); len(m) == 2 {
		n, _ := strconv.Atoi(m[1])
		if n >= 1 && n <= 64 {
			return fmt.Sprintf("BIT(%d)", n), true
		}
	}
	if reMySQLSpatialType.MatchString(lower) && isHomogeneousMySQLSource(sourceDriver) {
		return strings.ToUpper(lower), true
	}
	return "", false
}

func buildMySQLColDef(info MySQLServerInfo, col ColumnSchema, isPK, isIndexedKey bool, pkCount int, forAlter bool) (string, error) {
	def, _, err := buildMySQLColDefWithType(info, "", col, isPK, isIndexedKey, pkCount, forAlter)
	return def, err
}

func buildMySQLColDefWithType(info MySQLServerInfo, sourceDriver string, col ColumnSchema, isPK, isIndexedKey bool, pkCount int, forAlter bool) (string, string, error) {
	sqlType, ok := sanitizeMySQLNativeType(info, sourceDriver, col, isPK, isIndexedKey, pkCount)
	if !ok {
		sqlType = mysqlTypeForLogical(info, col, isPK, isIndexedKey, pkCount)
	}
	var b strings.Builder
	b.WriteString(fmt.Sprintf("`%s` %s", col.Name, sqlType))

	defVal := formatDefaultForDialect(col.DefaultVal, col.LogicalType, "mysql")
	// MySQL forbids DEFAULT on TEXT/BLOB/JSON/GEOMETRY columns.
	upperType := strings.ToUpper(sqlType)
	forbidsDefault := mysqlTypeRequiresIndexPrefix(upperType) || upperType == "JSON" || reMySQLSpatialType.MatchString(strings.ToLower(upperType))
	if forbidsDefault {
		defVal = ""
	}
	nullable := col.Nullable
	if isPK {
		nullable = false
	}
	if forAlter && !nullable && defVal == "" {
		if !forbidsDefault {
			if zeroDef := safeZeroDefaultSQL(col.LogicalType, "mysql"); zeroDef != "" {
				defVal = zeroDef
			} else {
				nullable = true
			}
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
	if col.OnUpdate != "" && col.LogicalType == LogicalDateTime {
		if onUpd := NormalizeSafeMySQLOnUpdate("ON UPDATE " + col.OnUpdate); onUpd != "" {
			b.WriteString(" ON UPDATE " + onUpd)
		}
	}
	if col.Comment != "" {
		safeComment := strings.ReplaceAll(col.Comment, "\\", "\\\\")
		safeComment = strings.ReplaceAll(safeComment, "'", "''")
		b.WriteString(" COMMENT '" + safeComment + "'")
	}
	return b.String(), sqlType, nil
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

	activeCols := make(map[string]bool, len(schema.Columns))
	var colDefs []string
	var comments []string
	for _, col := range schema.Columns {
		if col.Generated {
			continue
		}
		activeCols[strings.ToLower(col.Name)] = true
		def := buildPostgresColDef(col, isPKCol(schema.PrimaryKeys, col.Name), len(schema.PrimaryKeys), false)
		colDefs = append(colDefs, def)
		if col.Comment != "" {
			comments = append(comments, fmt.Sprintf(`COMMENT ON COLUMN %s."%s" IS '%s'`,
				tbl, col.Name, strings.ReplaceAll(col.Comment, "'", "''")))
		}
	}
	if len(colDefs) == 0 {
		return nil, fmt.Errorf("table %q has no non-generated columns", schema.TableName)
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
			if ValidateIdentifier(c) != nil || !activeCols[strings.ToLower(c)] {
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
	if col.Generated {
		return "", fmt.Errorf("skipping generated column %s.%s", tableName, col.Name)
	}
	def := buildPostgresColDef(col, false, 1, true)
	return fmt.Sprintf("ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s", qualifyPGIdent(bizSchema, tableName), def), nil
}

// BuildPostgresModifyColumnDDL generates strictly lossless widening ALTER TABLE ALTER COLUMN statements
// for PostgreSQL after re-validating IsSafeColumnWidening(desiredCol, targetCol, false).
func BuildPostgresModifyColumnDDL(bizSchema, tableName string, targetCol, desiredCol ColumnSchema) ([]string, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	if err := ValidateIdentifier(desiredCol.Name); err != nil {
		return nil, err
	}
	if bizSchema != "" {
		if err := ValidateIdentifier(bizSchema); err != nil {
			return nil, err
		}
	}
	if !IsSafeColumnWidening(desiredCol, targetCol, false) {
		return nil, nil
	}
	tbl := qualifyPGIdent(bizSchema, tableName)
	var stmts []string
	wantType := postgresTypeForLogical(desiredCol)
	curType := postgresTypeForLogical(targetCol)
	if !strings.EqualFold(wantType, curType) {
		stmts = append(stmts, fmt.Sprintf(`ALTER TABLE %s ALTER COLUMN "%s" TYPE %s`, tbl, desiredCol.Name, wantType))
	}
	if !targetCol.Nullable && desiredCol.Nullable {
		stmts = append(stmts, fmt.Sprintf(`ALTER TABLE %s ALTER COLUMN "%s" DROP NOT NULL`, tbl, desiredCol.Name))
	}
	return stmts, nil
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
	activeCols := make(map[string]bool, len(schema.Columns))
	var colDefs []string
	inlineSingleAutoPK := false
	for _, col := range schema.Columns {
		if col.Generated {
			continue
		}
		activeCols[strings.ToLower(col.Name)] = true
		isPK := isPKCol(schema.PrimaryKeys, col.Name)
		if isPK && len(schema.PrimaryKeys) == 1 && col.AutoInc && (col.LogicalType == LogicalInt || col.LogicalType == LogicalBigInt) {
			inlineSingleAutoPK = true
		}
		def := buildSQLiteColDef(col, isPK, len(schema.PrimaryKeys), false)
		colDefs = append(colDefs, def)
	}
	if len(colDefs) == 0 {
		return nil, fmt.Errorf("table %q has no non-generated columns", schema.TableName)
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
			if ValidateIdentifier(c) != nil || !activeCols[strings.ToLower(c)] {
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
	if col.Generated {
		return "", fmt.Errorf("skipping generated column %s.%s", tableName, col.Name)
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
