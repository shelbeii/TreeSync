package rules

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/treesync/treesync/internal/topology"
)

// ScopeType defines how rows in a table map to target nodes in the topology tree.
type ScopeType string

const (
	// ScopeBroadcast replicates matching rows to EVERY node in the topology tree (e.g., sys_dict).
	ScopeBroadcast ScopeType = "BROADCAST"
	// ScopeSubtreeRouted routes each row to its owner node + all ancestors (+ optional descendants).
	ScopeSubtreeRouted ScopeType = "SUBTREE_ROUTED"
)

// OwnerMode defines how TreeSync determines the owning topology node for a SUBTREE_ROUTED row.
type OwnerMode string

const (
	// OwnerModeAutoOrigin tracks row ownership automatically in TreeSync's sidecar _sync_row_meta.owner_node_id
	// with ZERO columns or changes required on business tables.
	OwnerModeAutoOrigin OwnerMode = "AUTO_ORIGIN"
	// OwnerModeColumn reads an existing column on the business table (OwnerColumn) and maps it via
	// OwnerMapping -> Node.BizCodes -> direct Node ID.
	OwnerModeColumn OwnerMode = "COLUMN"
	// OwnerModeLookup dynamically looks up a high-cardinality business key (OwnerColumn, e.g. wt_plan.site_id)
	// in a local dimension table (OwnerLookup.Table, e.g. tnl_site.id -> dept_id) and maps the result via
	// OwnerMapping -> Node.BizCodes -> direct Node ID, with safe sidecar fallback when unmapped.
	OwnerModeLookup OwnerMode = "LOOKUP"
)

// OwnerLookupConfig configures dynamic dimension-table ownership resolution for OwnerModeLookup.
type OwnerLookupConfig struct {
	Table       string `json:"table" yaml:"table"`                                     // Dimension/mapping table (e.g., "tnl_site" or "tnl_dept_site")
	KeyColumn   string `json:"key_column" yaml:"key_column"`                           // Lookup key column on dimension table (e.g., "id" or "site_id")
	ValueColumn string `json:"value_column" yaml:"value_column"`                       // Target org/dept/node code column (e.g., "dept_id" or "section_id")
	CacheTTLSec int    `json:"cache_ttl_sec,omitempty" yaml:"cache_ttl_sec,omitempty"` // Optional cache TTL in seconds (default 60)
}

// Direction restricts allowed replication flow relative to the hierarchy.
type Direction string

const (
	DirectionBidirectional Direction = "BIDIRECTIONAL"
	DirectionUpOnly        Direction = "UP_ONLY"
	DirectionDownOnly      Direction = "DOWN_ONLY"
)

// ConflictStrategy determines how concurrent edits to the same row are resolved.
type ConflictStrategy string

const (
	ConflictHLCLWW           ConflictStrategy = "HLC_LWW"
	ConflictHigherLevelWins  ConflictStrategy = "HIGHER_LEVEL_WINS"
	ConflictLowerLevelWins   ConflictStrategy = "LOWER_LEVEL_WINS"
	ConflictFieldMerge       ConflictStrategy = "FIELD_MERGE"
	ConflictManualReview     ConflictStrategy = "MANUAL_REVIEW"
	ConflictNodePriorityWins ConflictStrategy = "NODE_PRIORITY_WINS"
	ConflictSourceWins       ConflictStrategy = "SOURCE_WINS"
	ConflictTargetWins       ConflictStrategy = "TARGET_WINS"
)

// SchemaMismatchPolicy defines behavior when an incoming event has columns absent on the target table.
type SchemaMismatchPolicy string

const (
	SchemaIgnoreExtraCols SchemaMismatchPolicy = "IGNORE_EXTRA_COLS"
	SchemaSendToDLQ       SchemaMismatchPolicy = "SEND_TO_DLQ"
)

// FilterCondition is a safe, declarative row-level filter predicate.
type FilterCondition struct {
	Column string `json:"column" yaml:"column"`
	Op     string `json:"op" yaml:"op"` // "=", "!=", "in", "not_in", ">", ">=", "<", "<=", "contains", "is_null", "is_not_null"
	Value  any    `json:"value" yaml:"value"`
}

// UnmarshalJSON preserves exact 64-bit integers and high-precision decimals in FilterCondition.Value
// so Snowflake IDs and numeric filters never lose precision to IEEE-754 float64 across JSON round-trips.
func (f *FilterCondition) UnmarshalJSON(data []byte) error {
	type alias FilterCondition
	var aux alias
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(&aux); err != nil {
		return err
	}
	aux.Value = normalizeRuleJSONValue(aux.Value)
	*f = FilterCondition(aux)
	return nil
}

func normalizeRuleJSONValue(v any) any {
	switch x := v.(type) {
	case json.Number:
		raw := x.String()
		if !strings.ContainsAny(raw, ".eE") {
			if i, err := x.Int64(); err == nil {
				return i
			}
			return raw
		}
		sigDigits := 0
		seenNonZero := false
		for i := 0; i < len(raw); i++ {
			ch := raw[i]
			if ch == 'e' || ch == 'E' {
				break
			}
			if ch >= '0' && ch <= '9' {
				if ch != '0' {
					seenNonZero = true
				}
				if seenNonZero {
					sigDigits++
				}
			}
		}
		if sigDigits > 15 {
			return raw
		}
		if f, err := x.Float64(); err == nil {
			return f
		}
		return raw
	case []any:
		for i, item := range x {
			x[i] = normalizeRuleJSONValue(item)
		}
		return x
	case map[string]any:
		for k, item := range x {
			x[k] = normalizeRuleJSONValue(item)
		}
		return x
	default:
		return v
	}
}

func cloneAnyValue(v any) any {
	switch x := v.(type) {
	case []any:
		cp := make([]any, len(x))
		for i, item := range x {
			cp[i] = cloneAnyValue(item)
		}
		return cp
	case []string:
		return append([]string(nil), x...)
	case []int:
		return append([]int(nil), x...)
	case []int64:
		return append([]int64(nil), x...)
	case []float64:
		return append([]float64(nil), x...)
	case map[string]any:
		cp := make(map[string]any, len(x))
		for k, item := range x {
			cp[k] = cloneAnyValue(item)
		}
		return cp
	default:
		return v
	}
}

// SyncRule configures selective or whole-database synchronization for a business table or glob pattern (e.g. "*", "biz_*").
type SyncRule struct {
	DeclaredRuleID       string               `json:"-" yaml:"-"` // Source declaration of a concrete wildcard expansion.
	ID                   string               `json:"id" yaml:"id"`
	Name                 string               `json:"name" yaml:"name"`
	TableName            string               `json:"table_name" yaml:"table_name"`                             // Concrete table name or glob pattern ("*", "biz_*")
	ExcludeTables        []string             `json:"exclude_tables,omitempty" yaml:"exclude_tables,omitempty"` // Glob blacklist when TableName is a wildcard
	Enabled              bool                 `json:"enabled" yaml:"enabled"`
	PrimaryKey           string               `json:"primary_key" yaml:"primary_key"` // Single/composite PK, or empty on wildcard rules for auto-detection
	ScopeType            ScopeType            `json:"scope_type" yaml:"scope_type"`
	OwnerMode            OwnerMode            `json:"owner_mode,omitempty" yaml:"owner_mode,omitempty"`
	OwnerColumn          string               `json:"owner_column,omitempty" yaml:"owner_column,omitempty"`
	OwnerLookup          *OwnerLookupConfig   `json:"owner_lookup,omitempty" yaml:"owner_lookup,omitempty"`
	OwnerMapping         map[string]string    `json:"owner_mapping,omitempty" yaml:"owner_mapping,omitempty"`
	CascadeToDescendants bool                 `json:"cascade_to_descendants" yaml:"cascade_to_descendants"`
	Direction            Direction            `json:"direction" yaml:"direction"`
	IncludeColumns       []string             `json:"include_columns,omitempty" yaml:"include_columns,omitempty"`
	ExcludeColumns       []string             `json:"exclude_columns,omitempty" yaml:"exclude_columns,omitempty"`
	RowFilters           []FilterCondition    `json:"row_filters,omitempty" yaml:"row_filters,omitempty"`
	ConflictStrategy     ConflictStrategy     `json:"conflict_strategy" yaml:"conflict_strategy"`
	SchemaMismatchPolicy SchemaMismatchPolicy `json:"schema_mismatch_policy" yaml:"schema_mismatch_policy"`
	SyncDDL              bool                 `json:"sync_ddl,omitempty" yaml:"sync_ddl,omitempty"`           // Propagate safe additive DDL (CREATE TABLE / ADD COLUMN) across DBs
	AutoDiscover         bool                 `json:"auto_discover,omitempty" yaml:"auto_discover,omitempty"` // Automatically discover newly created tables & added columns at runtime
	Description          string               `json:"description,omitempty" yaml:"description,omitempty"`
}

// IsWildcard reports whether TableName contains glob wildcards (e.g. "*", "biz_*").
func (r *SyncRule) IsWildcard() bool {
	return strings.ContainsAny(r.TableName, "*?[")
}

// MatchesTable reports whether tableName matches this rule (always rejecting _sync_* and sqlite_* internal tables
// and honoring ExcludeTables glob patterns).
func (r *SyncRule) MatchesTable(tableName string) bool {
	if r == nil || !r.Enabled || tableName == "" {
		return false
	}
	lower := strings.ToLower(tableName)
	if strings.HasPrefix(lower, "_sync_") || strings.HasPrefix(lower, "sqlite_") {
		return false
	}
	for _, ex := range r.ExcludeTables {
		ex = strings.TrimSpace(ex)
		if ex == "" {
			continue
		}
		if ex == tableName {
			return false
		}
		if matched, err := path.Match(ex, tableName); err == nil && matched {
			return false
		}
	}
	if !r.IsWildcard() {
		return r.TableName == tableName
	}
	matched, err := path.Match(r.TableName, tableName)
	return err == nil && matched
}

// DeepCopy returns an isolated copy of SyncRule with cloned slices and maps so hot reloads
// never share mutable references across goroutines.
func (r *SyncRule) DeepCopy() *SyncRule {
	if r == nil {
		return nil
	}
	cp := *r
	if len(r.ExcludeTables) > 0 {
		cp.ExcludeTables = append([]string(nil), r.ExcludeTables...)
	}
	if r.OwnerLookup != nil {
		lcp := *r.OwnerLookup
		cp.OwnerLookup = &lcp
	}
	if len(r.OwnerMapping) > 0 {
		cp.OwnerMapping = make(map[string]string, len(r.OwnerMapping))
		for k, v := range r.OwnerMapping {
			cp.OwnerMapping[k] = v
		}
	}
	if len(r.IncludeColumns) > 0 {
		cp.IncludeColumns = append([]string(nil), r.IncludeColumns...)
	}
	if len(r.ExcludeColumns) > 0 {
		cp.ExcludeColumns = append([]string(nil), r.ExcludeColumns...)
	}
	if len(r.RowFilters) > 0 {
		cp.RowFilters = make([]FilterCondition, len(r.RowFilters))
		for i, f := range r.RowFilters {
			f.Value = cloneAnyValue(f.Value)
			cp.RowFilters[i] = f
		}
	}
	return &cp
}

// EffectiveOwnerMode resolves the active ownership mode for a SUBTREE_ROUTED rule,
// preserving 100% backward compatibility with legacy rules that omit owner_mode.
func (r *SyncRule) EffectiveOwnerMode() OwnerMode {
	if r == nil || r.ScopeType != ScopeSubtreeRouted {
		return ""
	}
	switch OwnerMode(strings.ToUpper(strings.TrimSpace(string(r.OwnerMode)))) {
	case OwnerModeAutoOrigin:
		return OwnerModeAutoOrigin
	case OwnerModeLookup:
		return OwnerModeLookup
	case OwnerModeColumn:
		return OwnerModeColumn
	default:
		if r.OwnerLookup != nil && strings.TrimSpace(r.OwnerLookup.Table) != "" {
			return OwnerModeLookup
		}
		if strings.TrimSpace(r.OwnerColumn) != "" {
			return OwnerModeColumn
		}
		return OwnerModeAutoOrigin
	}
}

func trimNonEmptyStrings(in []string) []string {
	if len(in) == 0 {
		return in
	}
	out := make([]string, 0, len(in))
	for _, s := range in {
		if trimmed := strings.TrimSpace(s); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// Normalize fills sensible defaults on a SyncRule.
// Wildcard rules intentionally keep PrimaryKey empty so each discovered table auto-detects its real PK.
func (r *SyncRule) Normalize() {
	r.TableName = strings.TrimSpace(r.TableName)
	r.PrimaryKey = strings.TrimSpace(r.PrimaryKey)
	if r.PrimaryKey == "" && !r.IsWildcard() {
		r.PrimaryKey = "id"
	}
	r.OwnerColumn = strings.TrimSpace(r.OwnerColumn)
	r.ExcludeTables = trimNonEmptyStrings(r.ExcludeTables)
	r.IncludeColumns = trimNonEmptyStrings(r.IncludeColumns)
	r.ExcludeColumns = trimNonEmptyStrings(r.ExcludeColumns)
	for i := range r.RowFilters {
		r.RowFilters[i].Column = strings.TrimSpace(r.RowFilters[i].Column)
	}
	if r.OwnerLookup != nil {
		r.OwnerLookup.Table = strings.TrimSpace(r.OwnerLookup.Table)
		r.OwnerLookup.KeyColumn = strings.TrimSpace(r.OwnerLookup.KeyColumn)
		r.OwnerLookup.ValueColumn = strings.TrimSpace(r.OwnerLookup.ValueColumn)
		if r.OwnerLookup.Table == "" && r.OwnerLookup.KeyColumn == "" && r.OwnerLookup.ValueColumn == "" {
			r.OwnerLookup = nil
		}
	}
	if r.ScopeType == "" {
		if r.IsWildcard() && r.OwnerColumn == "" && r.OwnerMode == "" && r.OwnerLookup == nil {
			r.ScopeType = ScopeBroadcast
		} else {
			r.ScopeType = ScopeSubtreeRouted
		}
	}
	if r.ScopeType == ScopeSubtreeRouted {
		r.OwnerMode = r.EffectiveOwnerMode()
	} else {
		r.OwnerMode = ""
	}
	if r.Direction == "" {
		r.Direction = DirectionBidirectional
	}
	if r.ConflictStrategy == "" {
		r.ConflictStrategy = ConflictHLCLWW
	}
	if r.SchemaMismatchPolicy == "" {
		r.SchemaMismatchPolicy = SchemaIgnoreExtraCols
	}
}

// MatchesRow evaluates all declarative RowFilters (logical AND).
func (r *SyncRule) MatchesRow(row map[string]any) bool {
	if len(r.RowFilters) == 0 {
		return true
	}
	for _, cond := range r.RowFilters {
		normOp := strings.ToLower(strings.TrimSpace(cond.Op))
		val, exists := row[cond.Column]
		if normOp == "is_null" {
			if !exists || val == nil {
				continue
			}
			return false
		}
		if normOp == "is_not_null" {
			if exists && val != nil {
				continue
			}
			return false
		}
		if !exists {
			return false
		}
		if !evalCondition(val, normOp, cond.Value) {
			return false
		}
	}
	return true
}

func canonicalFilterScalar(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case []byte:
		return string(x)
	case string:
		return x
	case json.Number:
		return x.String()
	case bool:
		if x {
			return "1"
		}
		return "0"
	case int:
		return strconv.Itoa(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case uint32:
		return strconv.FormatUint(uint64(x), 10)
	case float64:
		if !math.IsNaN(x) && !math.IsInf(x, 0) && math.Trunc(x) == x && x >= math.MinInt64 && x <= float64(math.MaxInt64-1024) {
			return strconv.FormatInt(int64(x), 10)
		}
		return strconv.FormatFloat(x, 'f', -1, 64)
	case float32:
		f := float64(x)
		if !math.IsNaN(f) && !math.IsInf(f, 0) && math.Trunc(f) == f && f >= -16777216 && f <= 16777216 {
			return strconv.FormatInt(int64(f), 10)
		}
		return strconv.FormatFloat(f, 'f', -1, 32)
	case time.Time:
		u := x.UTC()
		if u.Nanosecond() != 0 {
			return u.Format(time.RFC3339Nano)
		}
		return u.Format("2006-01-02 15:04:05")
	default:
		return fmt.Sprint(x)
	}
}

func parseFilterTime(v any) (time.Time, bool) {
	switch x := v.(type) {
	case time.Time:
		return x.UTC(), true
	case string:
		return parseFilterTimeString(x)
	case []byte:
		return parseFilterTimeString(string(x))
	default:
		return time.Time{}, false
	}
}

func parseFilterTimeString(s string) (time.Time, bool) {
	trimmed := strings.TrimSpace(s)
	if len(trimmed) < 10 {
		return time.Time{}, false
	}
	for _, layout := range []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999999-07:00",
		"2006-01-02 15:04:05-07:00",
		"2006-01-02 15:04:05.999999999-0700",
		"2006-01-02 15:04:05-0700",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
		"2006-01-02T15:04:05.999999999",
		"2006-01-02T15:04:05",
		"2006-01-02",
	} {
		if t, err := time.Parse(layout, trimmed); err == nil {
			return t.UTC(), true
		}
	}
	return time.Time{}, false
}

func isSpecialFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return x, true
		}
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return f, true
		}
	}
	return 0, false
}

func compareSpecialFloats(a, b float64, op string) bool {
	if math.IsNaN(a) || math.IsNaN(b) {
		return op == "!=" || op == "<>"
	}
	switch op {
	case "=", "==":
		return a == b
	case "!=", "<>":
		return a != b
	case ">":
		return a > b
	case ">=":
		return a >= b
	case "<":
		return a < b
	case "<=":
		return a <= b
	default:
		return false
	}
}

func evalCondition(actual any, op string, expected any) bool {
	normOp := strings.ToLower(strings.TrimSpace(op))

	// Unary NULL predicates must be evaluated before checking expected == nil.
	switch normOp {
	case "is_null":
		return actual == nil
	case "is_not_null":
		return actual != nil
	}

	// Explicit SQL NULL handling: NULL never satisfies ordering, contains, or equality with non-NULL values!
	if actual == nil {
		switch normOp {
		case "=", "==":
			return expected == nil
		case "!=", "<>":
			return expected != nil
		default:
			return false
		}
	}
	if expected == nil {
		switch normOp {
		case "=", "==":
			return false
		case "!=", "<>":
			return true
		default:
			return false
		}
	}

	// Handle NaN / ±Inf explicitly before string fallback so NaN never satisfies ordered comparisons
	// and +Inf > 0 is evaluated numerically rather than lexicographically ("+Inf" < "0").
	afSpec, aIsSpec := isSpecialFloat(actual)
	efSpec, eIsSpec := isSpecialFloat(expected)
	if aIsSpec || eIsSpec {
		if normOp == "=" || normOp == "==" || normOp == "!=" || normOp == "<>" ||
			normOp == ">" || normOp == ">=" || normOp == "<" || normOp == "<=" {
			if aIsSpec && eIsSpec {
				return compareSpecialFloats(afSpec, efSpec, normOp)
			}
			if aIsSpec {
				if ef, ok := toFloat64(expected); ok {
					return compareSpecialFloats(afSpec, ef, normOp)
				}
				return normOp == "!=" || normOp == "<>"
			}
			if af, ok := toFloat64(actual); ok {
				return compareSpecialFloats(af, efSpec, normOp)
			}
			return normOp == "!=" || normOp == "<>"
		}
	}

	// If either side is a Go time.Time, compare parsed instants directly so "2026-03-01 10:00:00 +0000 UTC"
	// matches "2026-03-01 10:00:00" and orders properly against RFC3339 "2026-03-01T00:00:00Z".
	_, aIsTime := actual.(time.Time)
	_, eIsTime := expected.(time.Time)
	if aIsTime || eIsTime {
		if at, aok := parseFilterTime(actual); aok {
			if et, eok := parseFilterTime(expected); eok {
				switch normOp {
				case "=", "==":
					return at.Equal(et)
				case "!=", "<>":
					return !at.Equal(et)
				case ">":
					return at.After(et)
				case ">=":
					return at.After(et) || at.Equal(et)
				case "<":
					return at.Before(et)
				case "<=":
					return at.Before(et) || at.Equal(et)
				}
			}
		}
	}

	aStr := canonicalFilterScalar(actual)
	eStr := canonicalFilterScalar(expected)

	switch normOp {
	case "=", "==":
		return scalarEqual(actual, expected, aStr, eStr)
	case "!=", "<>":
		return !scalarEqual(actual, expected, aStr, eStr)
	case "contains":
		return strings.Contains(aStr, eStr)
	case "in":
		return inList(actual, aStr, expected)
	case "not_in":
		return !inList(actual, aStr, expected)
	case ">", ">=", "<", "<=":
		if ai, aok := toInt64Exact(actual); aok {
			if ei, eok := toInt64Exact(expected); eok {
				return compareInt64Ordered(ai, ei, normOp)
			}
		}
		if ar, aok := toBigRatExact(actual); aok {
			if er, eok := toBigRatExact(expected); eok {
				return compareBigRatOrdered(ar, er, normOp)
			}
		}
		af, aOk := toFloat64(actual)
		ef, eOk := toFloat64(expected)
		if aOk && eOk {
			return compareOrdered(af, ef, normOp)
		}
		return compareStringOrdered(aStr, eStr, normOp)
	default:
		return false
	}
}

func isStringLike(v any) bool {
	switch v.(type) {
	case string, []byte:
		return true
	default:
		return false
	}
}

func parseBoolToken(v any) (bool, bool) {
	switch x := v.(type) {
	case bool:
		return x, true
	case string:
		switch strings.ToLower(strings.TrimSpace(x)) {
		case "true", "1":
			return true, true
		case "false", "0":
			return false, true
		}
	case []byte:
		switch strings.ToLower(strings.TrimSpace(string(x))) {
		case "true", "1":
			return true, true
		case "false", "0":
			return false, true
		}
	case int, int64, int32, int16, int8, uint, uint64, uint32, uint16, uint8, json.Number, float64, float32:
		if i, ok := toInt64Exact(x); ok && (i == 0 || i == 1) {
			return i == 1, true
		}
	}
	return false, false
}

func toBigRatExact(v any) (*big.Rat, bool) {
	var raw string
	switch x := v.(type) {
	case nil, bool:
		return nil, false
	case int:
		return new(big.Rat).SetInt64(int64(x)), true
	case int64:
		return new(big.Rat).SetInt64(x), true
	case int32:
		return new(big.Rat).SetInt64(int64(x)), true
	case int16:
		return new(big.Rat).SetInt64(int64(x)), true
	case int8:
		return new(big.Rat).SetInt64(int64(x)), true
	case uint:
		return new(big.Rat).SetInt(new(big.Int).SetUint64(uint64(x))), true
	case uint64:
		return new(big.Rat).SetInt(new(big.Int).SetUint64(x)), true
	case uint32:
		return new(big.Rat).SetInt(new(big.Int).SetUint64(uint64(x))), true
	case uint16:
		return new(big.Rat).SetInt(new(big.Int).SetUint64(uint64(x))), true
	case uint8:
		return new(big.Rat).SetInt(new(big.Int).SetUint64(uint64(x))), true
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil, false
		}
		raw = strconv.FormatFloat(x, 'g', -1, 64)
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, false
		}
		raw = strconv.FormatFloat(f, 'g', -1, 32)
	case json.Number:
		raw = strings.TrimSpace(x.String())
	case string:
		raw = strings.TrimSpace(x)
	case []byte:
		raw = strings.TrimSpace(string(x))
	default:
		return nil, false
	}
	if !isBoundedPlainDecimal(raw) {
		return nil, false
	}
	r, ok := new(big.Rat).SetString(raw)
	return r, ok
}

// isBoundedPlainDecimal validates strict base-10 decimal syntax [+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?
// with |exp| <= 308, blocking Go big.Rat.SetString's binary exponents ('p'/'P', e.g. "1p10000000" OOM DoS),
// radix prefixes (0x/0b/0o), fractions ("1/2"), and underscore separators ("1_000").
func isBoundedPlainDecimal(raw string) bool {
	if raw == "" || len(raw) > 128 {
		return false
	}
	i := 0
	if raw[i] == '+' || raw[i] == '-' {
		i++
	}
	digits := 0
	for i < len(raw) && raw[i] >= '0' && raw[i] <= '9' {
		digits++
		i++
	}
	if i < len(raw) && raw[i] == '.' {
		i++
		for i < len(raw) && raw[i] >= '0' && raw[i] <= '9' {
			digits++
			i++
		}
	}
	if digits == 0 {
		return false
	}
	if i == len(raw) {
		return true
	}
	if raw[i] != 'e' && raw[i] != 'E' {
		return false
	}
	i++
	if i >= len(raw) {
		return false
	}
	expStart := i
	if raw[i] == '+' || raw[i] == '-' {
		i++
	}
	expDigits := 0
	for i < len(raw) && raw[i] >= '0' && raw[i] <= '9' {
		expDigits++
		i++
	}
	if expDigits == 0 || i != len(raw) {
		return false
	}
	exp, err := strconv.ParseInt(raw[expStart:], 10, 64)
	return err == nil && exp >= -308 && exp <= 308
}

func compareBigRatOrdered(a, b *big.Rat, op string) bool {
	cmp := a.Cmp(b)
	switch op {
	case ">":
		return cmp > 0
	case ">=":
		return cmp >= 0
	case "<":
		return cmp < 0
	case "<=":
		return cmp <= 0
	default:
		return false
	}
}

func hasDecimalOrFloat(v any, s string) bool {
	switch v.(type) {
	case float64, float32:
		return true
	}
	return strings.ContainsAny(s, ".eE")
}

func scalarEqual(actual, expected any, aStr, eStr string) bool {
	// Boolean-aware equality: supports DB bool (true/false) compared against string ("true"/"false"/"1"/"0") or int (1/0).
	if _, aIsBool := actual.(bool); aIsBool {
		if eb, ok := parseBoolToken(expected); ok {
			return actual.(bool) == eb
		}
	}
	if _, eIsBool := expected.(bool); eIsBool {
		if ab, ok := parseBoolToken(actual); ok {
			return ab == expected.(bool)
		}
	}
	// When BOTH operands are strings/bytes (e.g. org codes "0123" vs "123", or codes "0e1" vs "0e2"),
	// NEVER coerce numerically so leading-zero tenant codes never collide across branches!
	if isStringLike(actual) && isStringLike(expected) {
		return aStr == eStr
	}
	if ai, aok := toInt64Exact(actual); aok {
		if ei, eok := toInt64Exact(expected); eok {
			return ai == ei
		}
	}
	if ar, aok := toBigRatExact(actual); aok {
		if er, eok := toBigRatExact(expected); eok {
			return ar.Cmp(er) == 0
		}
	}
	if hasDecimalOrFloat(actual, aStr) || hasDecimalOrFloat(expected, eStr) {
		if af, aok := toFloat64(actual); aok {
			if ef, eok := toFloat64(expected); eok {
				return af == ef
			}
		}
	}
	return aStr == eStr
}

func inList(actual any, val string, expected any) bool {
	switch list := expected.(type) {
	case []any:
		for _, item := range list {
			if item != nil && scalarEqual(actual, item, val, canonicalFilterScalar(item)) {
				return true
			}
		}
	case []string:
		for _, item := range list {
			if scalarEqual(actual, item, val, item) {
				return true
			}
		}
	case []int:
		for _, item := range list {
			if scalarEqual(actual, item, val, canonicalFilterScalar(item)) {
				return true
			}
		}
	case []int64:
		for _, item := range list {
			if scalarEqual(actual, item, val, canonicalFilterScalar(item)) {
				return true
			}
		}
	case []float64:
		for _, item := range list {
			if scalarEqual(actual, item, val, canonicalFilterScalar(item)) {
				return true
			}
		}
	case string:
		for _, part := range strings.Split(list, ",") {
			p := strings.TrimSpace(part)
			if p != "" && scalarEqual(actual, p, val, p) {
				return true
			}
		}
	}
	return false
}

func toInt64Exact(v any) (int64, bool) {
	switch x := v.(type) {
	case int:
		return int64(x), true
	case int64:
		return x, true
	case int32:
		return int64(x), true
	case int16:
		return int64(x), true
	case int8:
		return int64(x), true
	case uint:
		if uint64(x) <= math.MaxInt64 {
			return int64(x), true
		}
		return 0, false
	case uint64:
		if x <= math.MaxInt64 {
			return int64(x), true
		}
		return 0, false
	case uint32:
		return int64(x), true
	case uint16:
		return int64(x), true
	case uint8:
		return int64(x), true
	case json.Number:
		i, err := x.Int64()
		return i, err == nil
	case []byte:
		i, err := strconv.ParseInt(strings.TrimSpace(string(x)), 10, 64)
		return i, err == nil
	case string:
		i, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64)
		return i, err == nil
	case float64:
		if !math.IsNaN(x) && !math.IsInf(x, 0) && math.Trunc(x) == x && x >= -9007199254740992 && x <= 9007199254740992 {
			return int64(x), true
		}
		return 0, false
	default:
		return 0, false
	}
}

func toFloat64(v any) (float64, bool) {
	switch x := v.(type) {
	case nil:
		return 0, false
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case int32:
		return float64(x), true
	case int16:
		return float64(x), true
	case int8:
		return float64(x), true
	case uint:
		return float64(x), true
	case uint64:
		return float64(x), true
	case uint32:
		return float64(x), true
	case uint16:
		return float64(x), true
	case uint8:
		return float64(x), true
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return 0, false
		}
		return x, true
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, false
		}
		return f, true
	case json.Number:
		f, err := x.Float64()
		return f, err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
	case []byte:
		f, err := strconv.ParseFloat(strings.TrimSpace(string(x)), 64)
		return f, err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		return f, err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
	default:
		return 0, false
	}
}

func compareInt64Ordered(a, b int64, op string) bool {
	switch op {
	case ">":
		return a > b
	case ">=":
		return a >= b
	case "<":
		return a < b
	case "<=":
		return a <= b
	default:
		return false
	}
}

func compareOrdered(a, b float64, op string) bool {
	switch op {
	case ">":
		return a > b
	case ">=":
		return a >= b
	case "<":
		return a < b
	case "<=":
		return a <= b
	default:
		return false
	}
}

func compareStringOrdered(a, b string, op string) bool {
	switch op {
	case ">":
		return a > b
	case ">=":
		return a >= b
	case "<":
		return a < b
	case "<=":
		return a <= b
	default:
		return false
	}
}

// PrimaryKeyColumns returns the ordered list of primary key column names
// (supports both single PK "order_id" and composite PK "tenant_id,order_id").
func (r *SyncRule) PrimaryKeyColumns() []string {
	parts := strings.Split(r.PrimaryKey, ",")
	cols := make([]string, 0, len(parts))
	for _, p := range parts {
		if c := strings.TrimSpace(p); c != "" {
			cols = append(cols, c)
		}
	}
	if len(cols) == 0 {
		return []string{"id"}
	}
	return cols
}

// ProjectColumns filters row columns according to IncludeColumns / ExcludeColumns,
// always preserving PrimaryKey columns, OwnerColumn, and RowFilters columns so downstream
// routing, filtering, and Merkle reconciliation never false-drift.
func (r *SyncRule) ProjectColumns(row map[string]any) map[string]any {
	if row == nil {
		return nil
	}
	// Fast-path: 90%+ rules sync all columns (zero IncludeColumns & zero ExcludeColumns).
	if len(r.IncludeColumns) == 0 && len(r.ExcludeColumns) == 0 {
		out := make(map[string]any, len(row))
		for k, v := range row {
			out[k] = v
		}
		return out
	}
	out := make(map[string]any, len(row))
	mandatory := make(map[string]bool, 4+len(r.RowFilters))
	for _, c := range r.PrimaryKeyColumns() {
		mandatory[c] = true
	}
	if r.OwnerColumn != "" {
		mandatory[r.OwnerColumn] = true
	}
	for _, f := range r.RowFilters {
		if f.Column != "" {
			mandatory[f.Column] = true
		}
	}

	if len(r.IncludeColumns) > 0 {
		allow := make(map[string]bool, len(r.IncludeColumns)+len(mandatory))
		for _, c := range r.IncludeColumns {
			allow[c] = true
		}
		for c := range mandatory {
			allow[c] = true
		}
		for k, v := range row {
			if allow[k] {
				out[k] = v
			}
		}
		return out
	}

	exclude := make(map[string]bool, len(r.ExcludeColumns))
	for _, c := range r.ExcludeColumns {
		if !mandatory[c] {
			exclude[c] = true
		}
	}
	for k, v := range row {
		if !exclude[k] {
			out[k] = v
		}
	}
	return out
}

// ExtractOwnerKey returns the canonical trimmed string value of OwnerColumn from a business row.
func (r *SyncRule) ExtractOwnerKey(row map[string]any) string {
	if r == nil || r.OwnerColumn == "" || row == nil {
		return ""
	}
	raw, ok := row[r.OwnerColumn]
	if !ok || raw == nil {
		return ""
	}
	return strings.TrimSpace(canonicalFilterScalar(raw))
}

// ResolveOwnerCode maps a raw business code (from OwnerColumn or OwnerLookup ValueColumn)
// to a topology node ID using precedence: rule.OwnerMapping -> Topology Node.BizCodes -> raw code.
func (r *SyncRule) ResolveOwnerCode(code string, topo *topology.Topology) string {
	val := strings.TrimSpace(code)
	if val == "" {
		return ""
	}
	if r != nil && r.OwnerMapping != nil {
		if mapped, exists := r.OwnerMapping[val]; exists {
			return mapped
		}
	}
	if topo != nil {
		if nodeID, ok := topo.ResolveNodeByBizCode(val); ok {
			return nodeID
		}
	}
	return val
}

// ResolveOwnerNode resolves the topology node ID owning a row based on OwnerColumn & OwnerMapping.
// For full 3-mode resolution (including Node.BizCodes, LOOKUP dimension tables, and AUTO_ORIGIN sidecar),
// use NodeEngine.ResolveRowOwner.
func (r *SyncRule) ResolveOwnerNode(row map[string]any) string {
	return r.ResolveOwnerNodeWithTopo(row, nil)
}

// ResolveOwnerNodeWithTopo resolves column-based row ownership with rule OwnerMapping and Topology Node.BizCodes.
func (r *SyncRule) ResolveOwnerNodeWithTopo(row map[string]any, topo *topology.Topology) string {
	if r == nil || r.ScopeType == ScopeBroadcast || r.OwnerColumn == "" || row == nil {
		return ""
	}
	if r.EffectiveOwnerMode() == OwnerModeAutoOrigin {
		return ""
	}
	val := r.ExtractOwnerKey(row)
	if val == "" {
		return ""
	}
	return r.ResolveOwnerCode(val, topo)
}

// ComputeTargetScope returns the exact set of topology node IDs that MUST hold a copy of the row.
//   - BROADCAST: all nodes in topology
//   - SUBTREE_ROUTED: ownerNode + all ancestors of ownerNode (+ all descendants if CascadeToDescendants)
func (r *SyncRule) ComputeTargetScope(topo *topology.Topology, ownerNodeID string) map[string]bool {
	scope := make(map[string]bool)
	if topo == nil {
		return scope
	}
	if r.ScopeType == ScopeBroadcast {
		for id := range topo.Nodes {
			scope[id] = true
		}
		return scope
	}
	if ownerNodeID == "" {
		// Fallback: at minimum root node retains unowned rows if configured.
		if root := topo.Root(); root != nil {
			scope[root.ID] = true
		}
		return scope
	}
	if _, ok := topo.Get(ownerNodeID); !ok {
		// Unknown owner node ID -> retain at root for auditability rather than silently dropping.
		if root := topo.Root(); root != nil {
			scope[root.ID] = true
		}
		return scope
	}

	scope[ownerNodeID] = true
	for _, anc := range topo.AncestorsOf(ownerNodeID) {
		scope[anc.ID] = true
	}
	if r.CascadeToDescendants {
		for _, desc := range topo.DescendantsOf(ownerNodeID) {
			scope[desc.ID] = true
		}
	}
	return scope
}

// AllowDirection verifies whether a change originating at originNodeID is permitted to flow toward targetNodeID.
func (r *SyncRule) AllowDirection(topo *topology.Topology, originNodeID, targetNodeID string) bool {
	if originNodeID == "" || targetNodeID == "" || originNodeID == targetNodeID {
		return true
	}
	switch r.Direction {
	case DirectionBidirectional, "":
		return true
	case DirectionUpOnly:
		// Only allowed from descendant -> ancestor (higher level number -> lower level number).
		return topo.IsAncestor(targetNodeID, originNodeID)
	case DirectionDownOnly:
		// Only allowed from ancestor -> descendant.
		return topo.IsAncestor(originNodeID, targetNodeID)
	default:
		return true
	}
}

// IsNodeInRawScope tests in O(1) time with ZERO allocations whether nodeID belongs to ComputeTargetScope(topo, ownerNodeID).
func (r *SyncRule) IsNodeInRawScope(topo *topology.Topology, nodeID, ownerNodeID string) bool {
	if topo == nil || r == nil || nodeID == "" {
		return false
	}
	if _, ok := topo.Get(nodeID); !ok {
		return false
	}
	if r.ScopeType == ScopeBroadcast {
		return true
	}
	if ownerNodeID == "" {
		root := topo.Root()
		return root != nil && root.ID == nodeID
	}
	if _, ok := topo.Get(ownerNodeID); !ok {
		root := topo.Root()
		return root != nil && root.ID == nodeID
	}
	if nodeID == ownerNodeID || topo.IsAncestor(nodeID, ownerNodeID) {
		return true
	}
	return r.CascadeToDescendants && topo.IsAncestor(ownerNodeID, nodeID)
}

// IsNodeInEffectiveScope tests in O(1) time with ZERO allocations whether nodeID belongs to
// EffectiveTargetScope(topo, ownerNodeID, originNodeID).
func (r *SyncRule) IsNodeInEffectiveScope(topo *topology.Topology, nodeID, ownerNodeID, originNodeID string) bool {
	if !r.IsNodeInRawScope(topo, nodeID, ownerNodeID) {
		return false
	}
	return nodeID == originNodeID || r.AllowDirection(topo, originNodeID, nodeID)
}

// NodeInEventScope tests with ZERO allocations whether nodeID belongs to an event's effective target scope.
func NodeInEventScope(topo *topology.Topology, rule *SyncRule, nodeID, op, ownerNodeID, originNodeID string, targetNodes []string) bool {
	if topo == nil || nodeID == "" {
		return false
	}
	if len(targetNodes) > 0 {
		for _, id := range targetNodes {
			if id == nodeID {
				return true
			}
		}
		return false
	}
	if op == "DDL" {
		_, ok := topo.Get(nodeID)
		return ok
	}
	if rule == nil || !rule.Enabled {
		return false
	}
	return rule.IsNodeInEffectiveScope(topo, nodeID, ownerNodeID, originNodeID)
}

// ShouldRouteEventToNeighbor evaluates the N-level loop-free tree routing theorem + hop/TTL guards
// in O(1) time with ZERO heap allocations (100% mathematically equivalent to ComputeEventTargetScope + ShouldRouteToNeighborWithHops).
// Exploits materialized path prefix checks and the upward-closure invariant of rawScope in a tree.
func ShouldRouteEventToNeighbor(
	topo *topology.Topology,
	rule *SyncRule,
	currentNodeID, neighborID, op, ownerNodeID, originNodeID, receivedFrom string,
	targetNodes, hops []string,
) bool {
	if topo == nil || neighborID == "" || neighborID == currentNodeID || neighborID == originNodeID || neighborID == receivedFrom {
		return false
	}
	if len(hops) > 0 {
		maxHops := len(topo.Nodes) + 4
		if len(hops) >= maxHops {
			return false
		}
		for _, h := range hops {
			if h == neighborID {
				return false
			}
		}
	}

	goingDown := topo.IsAncestor(currentNodeID, neighborID)
	goingUp := !goingDown && topo.IsAncestor(neighborID, currentNodeID)
	if !goingDown && !goingUp {
		return false
	}

	// Explicit target list (e.g. REVOKE_DELETE / targeted repair)
	if len(targetNodes) > 0 {
		if goingDown {
			for _, t := range targetNodes {
				if topo.IsInSubtree(neighborID, t) {
					return true
				}
			}
			return false
		}
		for _, t := range targetNodes {
			if !topo.IsInSubtree(currentNodeID, t) {
				return true
			}
		}
		return false
	}

	// Schema DDL broadcasts to all topology nodes: neighborID is always a valid in-tree node
	// inside Subtree(neighborID) when goingDown, and outside Subtree(currentNodeID) when goingUp.
	if op == "DDL" {
		return true
	}

	if rule == nil || !rule.Enabled {
		return false
	}

	dir := rule.Direction
	if originNodeID == "" {
		dir = DirectionBidirectional
	}

	if rule.ScopeType == ScopeBroadcast {
		switch dir {
		case DirectionUpOnly:
			if _, ok := topo.Get(originNodeID); !ok {
				return false
			}
			if goingDown {
				return topo.IsInSubtree(neighborID, originNodeID)
			}
			return true // root is in AncestorsAndSelf(origin) and strictly outside Subtree(currentNodeID)
		case DirectionDownOnly:
			if _, ok := topo.Get(originNodeID); !ok {
				return false
			}
			if goingDown {
				return topo.IsInSubtree(originNodeID, neighborID) || topo.IsInSubtree(neighborID, originNodeID)
			}
			return !topo.IsInSubtree(currentNodeID, originNodeID)
		default: // BIDIRECTIONAL / ""
			return true
		}
	}

	// ScopeSubtreeRouted: rawScope is upward-closed (contains root whenever non-empty).
	root := topo.Root()
	if root == nil {
		return false
	}
	_, ownerExists := topo.Get(ownerNodeID)
	if ownerNodeID == "" || !ownerExists {
		// rawScope = {root.ID}
		if root.ID != originNodeID && !rule.AllowDirection(topo, originNodeID, root.ID) {
			return false
		}
		if goingDown {
			return topo.IsInSubtree(neighborID, root.ID)
		}
		return !topo.IsInSubtree(currentNodeID, root.ID)
	}

	switch dir {
	case DirectionUpOnly:
		if _, ok := topo.Get(originNodeID); !ok {
			return false
		}
		if goingDown {
			// Upward-closure theorem: Subtree(neighbor) ∩ AncestorsAndSelf(origin) ∩ rawScope != ∅
			// iff origin ∈ Subtree(neighbor) AND neighbor ∈ rawScope.
			return topo.IsInSubtree(neighborID, originNodeID) && rule.IsNodeInRawScope(topo, neighborID, ownerNodeID)
		}
		return true // root ∈ rawScope ∩ AncestorsAndSelf(origin) and root ∉ Subtree(currentNodeID)
	case DirectionDownOnly:
		if _, ok := topo.Get(originNodeID); !ok {
			return false
		}
		if goingDown {
			if topo.IsInSubtree(originNodeID, neighborID) {
				return rule.IsNodeInRawScope(topo, neighborID, ownerNodeID)
			}
			if topo.IsInSubtree(neighborID, originNodeID) {
				return rule.IsNodeInRawScope(topo, originNodeID, ownerNodeID)
			}
			return false
		}
		// Upward-closure theorem: (Subtree(origin) ∩ rawScope) \ Subtree(current) != ∅
		// iff origin ∉ Subtree(current) AND origin ∈ rawScope.
		return !topo.IsInSubtree(currentNodeID, originNodeID) && rule.IsNodeInRawScope(topo, originNodeID, ownerNodeID)
	default: // BIDIRECTIONAL / ""
		if goingDown {
			if topo.IsInSubtree(neighborID, ownerNodeID) {
				return true
			}
			return rule.CascadeToDescendants && topo.IsInSubtree(ownerNodeID, neighborID)
		}
		return true // root ∈ rawScope and root ∉ Subtree(currentNodeID)
	}
}

// EffectiveTargetScope applies Direction filtering on top of ComputeTargetScope.
func (r *SyncRule) EffectiveTargetScope(topo *topology.Topology, ownerNodeID, originNodeID string) map[string]bool {
	raw := r.ComputeTargetScope(topo, ownerNodeID)
	out := make(map[string]bool, len(raw))
	for nodeID := range raw {
		if nodeID == originNodeID || r.AllowDirection(topo, originNodeID, nodeID) {
			out[nodeID] = true
		}
	}
	return out
}

// ShouldRouteToNeighborWithHops enforces both the loop-free tree routing theorem and explicit
// hop-chain cycle / TTL protection (critical during triangle failover bypasses & topology reparenting).
func ShouldRouteToNeighborWithHops(topo *topology.Topology, currentNodeID, neighborID, originNodeID, receivedFrom string, hops []string, targetScope map[string]bool) bool {
	if topo != nil && len(hops) > 0 {
		maxHops := len(topo.Nodes) + 4
		if len(hops) >= maxHops {
			return false
		}
		for _, h := range hops {
			if h == neighborID {
				return false
			}
		}
	}
	return ShouldRouteToNeighbor(topo, currentNodeID, neighborID, originNodeID, receivedFrom, targetScope)
}

// ShouldRouteToNeighbor implements the loop-free N-level tree relay routing theorem:
//   - Never reflect back to receivedFrom or originNode.
//   - Route to child C iff targetScope intersects Subtree(C).
//   - Route to parent P iff targetScope contains any node outside Subtree(currentNode).
//   - Route to a direct failover descendant D (when intermediate child is offline) iff targetScope intersects Subtree(D).
func ShouldRouteToNeighbor(topo *topology.Topology, currentNodeID, neighborID, originNodeID, receivedFrom string, targetScope map[string]bool) bool {
	if neighborID == "" || neighborID == currentNodeID || neighborID == originNodeID || neighborID == receivedFrom {
		return false
	}
	if len(targetScope) == 0 {
		return false
	}

	// Case 1: neighbor is a descendant (direct child OR failover bypass descendant)
	if topo.IsAncestor(currentNodeID, neighborID) {
		for targetID := range targetScope {
			if topo.IsInSubtree(neighborID, targetID) {
				return true
			}
		}
		return false
	}

	// Case 2: neighbor is an ancestor (direct parent OR failover bypass ancestor)
	if topo.IsAncestor(neighborID, currentNodeID) {
		for targetID := range targetScope {
			if !topo.IsInSubtree(currentNodeID, targetID) {
				return true
			}
		}
		return false
	}

	return false
}

// OwnershipMigration describes the three disjoint node sets when a row changes its owner node.
type OwnershipMigration struct {
	UpdateNodes map[string]bool // in both old and new scope -> normal UPDATE
	UpsertNodes map[string]bool // in new scope only -> UPSERT full row
	RevokeNodes map[string]bool // in old scope only -> scoped DELETE
}

// ComputeOwnershipMigration calculates how an owner column change affects every node in the tree.
func (r *SyncRule) ComputeOwnershipMigration(topo *topology.Topology, oldOwner, newOwner string) OwnershipMigration {
	oldScope := r.ComputeTargetScope(topo, oldOwner)
	newScope := r.ComputeTargetScope(topo, newOwner)
	res := OwnershipMigration{
		UpdateNodes: make(map[string]bool),
		UpsertNodes: make(map[string]bool),
		RevokeNodes: make(map[string]bool),
	}
	for id := range newScope {
		if oldScope[id] {
			res.UpdateNodes[id] = true
		} else {
			res.UpsertNodes[id] = true
		}
	}
	for id := range oldScope {
		if !newScope[id] {
			res.RevokeNodes[id] = true
		}
	}
	return res
}
