package rules

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path"
	"sort"
	"strings"

	"github.com/treesync/treesync/internal/topology"
)

// ColumnTransformType defines deterministic, auditable column transformations executed on an outgoing edge.
type ColumnTransformType string

const (
	TransformMaskPhone     ColumnTransformType = "MASK_PHONE"      // e.g. 13812345678 -> 138****5678
	TransformMaskIDCard    ColumnTransformType = "MASK_IDCARD"     // Keep first 6 & last 4 chars
	TransformMaskEmail     ColumnTransformType = "MASK_EMAIL"      // e.g. alice@example.com -> al***@example.com
	TransformSHA256        ColumnTransformType = "SHA256"          // Deterministic SHA-256 hex digest
	TransformConstValue    ColumnTransformType = "CONST_VALUE"     // Set column to static literal Value
	TransformSourceNodeTag ColumnTransformType = "SOURCE_NODE_TAG" // Inject source node ID (solves Fan-In PK collisions)
)

// IsValidColumnTransformType reports whether t is a supported built-in ColumnTransformType.
func IsValidColumnTransformType(t ColumnTransformType) bool {
	switch t {
	case TransformMaskPhone, TransformMaskIDCard, TransformMaskEmail,
		TransformSHA256, TransformConstValue, TransformSourceNodeTag:
		return true
	default:
		return false
	}
}

// ColumnTransform configures a deterministic transformation for one column on an outgoing SyncEdge.
type ColumnTransform struct {
	Column string              `json:"column" yaml:"column"`
	Type   ColumnTransformType `json:"type" yaml:"type"`
	Value  any                 `json:"value,omitempty" yaml:"value,omitempty"` // Used by CONST_VALUE
}

// UnmarshalJSON preserves exact 64-bit integers and high-precision decimals in ColumnTransform.Value.
func (t *ColumnTransform) UnmarshalJSON(data []byte) error {
	type alias ColumnTransform
	var aux alias
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(&aux); err != nil {
		return err
	}
	aux.Value = normalizeRuleJSONValue(aux.Value)
	*t = ColumnTransform(aux)
	return nil
}

// EdgeTableRule configures table-level sync behavior scoped to a single SyncEdge or RuleTemplate.
type EdgeTableRule struct {
	ID                   string               `json:"id" yaml:"id"`
	Name                 string               `json:"name,omitempty" yaml:"name,omitempty"`
	Enabled              bool                 `json:"enabled" yaml:"enabled"`
	SourceTable          string               `json:"source_table" yaml:"source_table"` // Concrete table or glob ("*", "biz_*")
	ExcludeTables        []string             `json:"exclude_tables,omitempty" yaml:"exclude_tables,omitempty"`
	TargetTable          string               `json:"target_table,omitempty" yaml:"target_table,omitempty"` // Optional table rename (non-wildcard only)
	PrimaryKey           string               `json:"primary_key,omitempty" yaml:"primary_key,omitempty"`
	TargetPrimaryKey     string               `json:"target_primary_key,omitempty" yaml:"target_primary_key,omitempty"`
	IncludeColumns       []string             `json:"include_columns,omitempty" yaml:"include_columns,omitempty"`
	ExcludeColumns       []string             `json:"exclude_columns,omitempty" yaml:"exclude_columns,omitempty"`
	ColumnMapping        map[string]string    `json:"column_mapping,omitempty" yaml:"column_mapping,omitempty"` // sourceCol -> targetCol
	ColumnTransforms     []ColumnTransform    `json:"column_transforms,omitempty" yaml:"column_transforms,omitempty"`
	RowFilters           []FilterCondition    `json:"row_filters,omitempty" yaml:"row_filters,omitempty"`
	ConflictStrategy     ConflictStrategy     `json:"conflict_strategy" yaml:"conflict_strategy"`
	SchemaMismatchPolicy SchemaMismatchPolicy `json:"schema_mismatch_policy" yaml:"schema_mismatch_policy"`
	SyncDDL              bool                 `json:"sync_ddl,omitempty" yaml:"sync_ddl,omitempty"`
	AutoDiscover         bool                 `json:"auto_discover,omitempty" yaml:"auto_discover,omitempty"`
	Description          string               `json:"description,omitempty" yaml:"description,omitempty"`

	// Optional legacy TreeSync ownership semantics preserved when converting tree topologies to graph mode.
	ScopeType            ScopeType          `json:"scope_type,omitempty" yaml:"scope_type,omitempty"`
	OwnerMode            OwnerMode          `json:"owner_mode,omitempty" yaml:"owner_mode,omitempty"`
	OwnerColumn          string             `json:"owner_column,omitempty" yaml:"owner_column,omitempty"`
	OwnerLookup          *OwnerLookupConfig `json:"owner_lookup,omitempty" yaml:"owner_lookup,omitempty"`
	OwnerMapping         map[string]string  `json:"owner_mapping,omitempty" yaml:"owner_mapping,omitempty"`
	CascadeToDescendants bool               `json:"cascade_to_descendants,omitempty" yaml:"cascade_to_descendants,omitempty"`
	LegacyDirection      Direction          `json:"legacy_direction,omitempty" yaml:"legacy_direction,omitempty"`
}

// RuleTemplate is a reusable bundle of EdgeTableRules that can be attached to multiple SyncEdges.
type RuleTemplate struct {
	ID          string           `json:"id" yaml:"id"`
	Name        string           `json:"name" yaml:"name"`
	Description string           `json:"description,omitempty" yaml:"description,omitempty"`
	TableRules  []*EdgeTableRule `json:"table_rules" yaml:"table_rules"`
}

// EdgeRuleBinding associates a SyncEdge with an optional RuleTemplate and/or direct per-edge rule overrides.
type EdgeRuleBinding struct {
	EdgeID     string           `json:"edge_id" yaml:"edge_id"`
	TemplateID string           `json:"template_id,omitempty" yaml:"template_id,omitempty"`
	TableRules []*EdgeTableRule `json:"table_rules,omitempty" yaml:"table_rules,omitempty"`
}

// IsConvergentCycleStrategy reports whether a ConflictStrategy satisfies total-order convergence
// axioms (commutativity, associativity, idempotency) required inside bidirectional edges or multi-hop cycles.
func IsConvergentCycleStrategy(s ConflictStrategy) bool {
	switch s {
	case "", ConflictHLCLWW, ConflictNodePriorityWins, ConflictFieldMerge, ConflictManualReview,
		ConflictHigherLevelWins, ConflictLowerLevelWins:
		return true
	case ConflictSourceWins, ConflictTargetWins:
		return false
	default:
		return false
	}
}

// IsWildcard reports whether SourceTable contains glob wildcards ("*", "biz_*").
func (r *EdgeTableRule) IsWildcard() bool {
	if r == nil {
		return false
	}
	return strings.ContainsAny(r.SourceTable, "*?[")
}

// Normalize fills defaults on an EdgeTableRule.
func (r *EdgeTableRule) Normalize() {
	if r == nil {
		return
	}
	r.ID = strings.TrimSpace(r.ID)
	r.SourceTable = strings.TrimSpace(r.SourceTable)
	r.TargetTable = strings.TrimSpace(r.TargetTable)
	r.PrimaryKey = strings.TrimSpace(r.PrimaryKey)
	r.TargetPrimaryKey = strings.TrimSpace(r.TargetPrimaryKey)
	if r.PrimaryKey == "" && !r.IsWildcard() {
		r.PrimaryKey = "id"
	}
	if r.ConflictStrategy == "" {
		r.ConflictStrategy = ConflictHLCLWW
	}
	if r.SchemaMismatchPolicy == "" {
		r.SchemaMismatchPolicy = SchemaIgnoreExtraCols
	}
	r.OwnerColumn = strings.TrimSpace(r.OwnerColumn)
	r.ExcludeTables = trimNonEmptyStrings(r.ExcludeTables)
	r.IncludeColumns = trimNonEmptyStrings(r.IncludeColumns)
	r.ExcludeColumns = trimNonEmptyStrings(r.ExcludeColumns)
	for i := range r.RowFilters {
		r.RowFilters[i].Column = strings.TrimSpace(r.RowFilters[i].Column)
	}
	for i := range r.ColumnTransforms {
		r.ColumnTransforms[i].Column = strings.TrimSpace(r.ColumnTransforms[i].Column)
	}
	if len(r.ColumnMapping) > 0 {
		trimmed := make(map[string]string, len(r.ColumnMapping))
		for k, v := range r.ColumnMapping {
			tk := strings.TrimSpace(k)
			tv := strings.TrimSpace(v)
			if tk != "" {
				trimmed[tk] = tv
			}
		}
		r.ColumnMapping = trimmed
	}
	if r.OwnerLookup != nil {
		r.OwnerLookup.Table = strings.TrimSpace(r.OwnerLookup.Table)
		r.OwnerLookup.KeyColumn = strings.TrimSpace(r.OwnerLookup.KeyColumn)
		r.OwnerLookup.ValueColumn = strings.TrimSpace(r.OwnerLookup.ValueColumn)
		if r.OwnerLookup.Table == "" && r.OwnerLookup.KeyColumn == "" && r.OwnerLookup.ValueColumn == "" {
			r.OwnerLookup = nil
		}
	}
}

// DeepCopy returns an isolated clone of EdgeTableRule.
func (r *EdgeTableRule) DeepCopy() *EdgeTableRule {
	if r == nil {
		return nil
	}
	cp := *r
	if len(r.ExcludeTables) > 0 {
		cp.ExcludeTables = append([]string(nil), r.ExcludeTables...)
	}
	if len(r.IncludeColumns) > 0 {
		cp.IncludeColumns = append([]string(nil), r.IncludeColumns...)
	}
	if len(r.ExcludeColumns) > 0 {
		cp.ExcludeColumns = append([]string(nil), r.ExcludeColumns...)
	}
	if len(r.ColumnMapping) > 0 {
		cp.ColumnMapping = make(map[string]string, len(r.ColumnMapping))
		for k, v := range r.ColumnMapping {
			cp.ColumnMapping[k] = v
		}
	}
	if len(r.ColumnTransforms) > 0 {
		cp.ColumnTransforms = make([]ColumnTransform, len(r.ColumnTransforms))
		for i, tr := range r.ColumnTransforms {
			tr.Value = cloneAnyValue(tr.Value)
			cp.ColumnTransforms[i] = tr
		}
	}
	if len(r.RowFilters) > 0 {
		cp.RowFilters = make([]FilterCondition, len(r.RowFilters))
		for i, f := range r.RowFilters {
			f.Value = cloneAnyValue(f.Value)
			cp.RowFilters[i] = f
		}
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
	return &cp
}

// DeepCopy returns an isolated clone of RuleTemplate.
func (t *RuleTemplate) DeepCopy() *RuleTemplate {
	if t == nil {
		return nil
	}
	cp := *t
	if len(t.TableRules) > 0 {
		cp.TableRules = make([]*EdgeTableRule, len(t.TableRules))
		for i, r := range t.TableRules {
			cp.TableRules[i] = r.DeepCopy()
		}
	}
	return &cp
}

// DeepCopy returns an isolated clone of EdgeRuleBinding.
func (b *EdgeRuleBinding) DeepCopy() *EdgeRuleBinding {
	if b == nil {
		return nil
	}
	cp := *b
	if len(b.TableRules) > 0 {
		cp.TableRules = make([]*EdgeTableRule, len(b.TableRules))
		for i, r := range b.TableRules {
			cp.TableRules[i] = r.DeepCopy()
		}
	}
	return &cp
}

// EffectiveTargetTable returns the concrete target table name for a given concrete sourceTable.
func (r *EdgeTableRule) EffectiveTargetTable(sourceTable string) string {
	if r != nil && r.TargetTable != "" && !r.IsWildcard() {
		return r.TargetTable
	}
	return sourceTable
}

// EffectiveTargetPK returns the primary key column spec on the target table.
func (r *EdgeTableRule) EffectiveTargetPK() string {
	pk := r.EffectiveTargetPKFor("")
	if pk == "" {
		return "id"
	}
	return pk
}

// EffectiveTargetPKFor resolves the primary key column spec on the target table,
// falling back to concreteSourcePK (auto-detected from source schema) when r.PrimaryKey is unset (e.g. wildcard rules).
func (r *EdgeTableRule) EffectiveTargetPKFor(concreteSourcePK string) string {
	if r == nil {
		if strings.TrimSpace(concreteSourcePK) != "" {
			return strings.TrimSpace(concreteSourcePK)
		}
		return "id"
	}
	if r.TargetPrimaryKey != "" {
		return r.TargetPrimaryKey
	}
	srcSpec := strings.TrimSpace(r.PrimaryKey)
	if srcSpec == "" {
		srcSpec = strings.TrimSpace(concreteSourcePK)
	}
	if srcSpec == "" {
		if r.IsWildcard() {
			return ""
		}
		srcSpec = "id"
	}
	if len(r.ColumnMapping) == 0 {
		return srcSpec
	}
	parts := strings.Split(srcSpec, ",")
	mapped := make([]string, 0, len(parts))
	for _, raw := range parts {
		c := strings.TrimSpace(raw)
		if c == "" {
			continue
		}
		if dst, ok := r.ColumnMapping[c]; ok && strings.TrimSpace(dst) != "" {
			mapped = append(mapped, strings.TrimSpace(dst))
		} else {
			mapped = append(mapped, c)
		}
	}
	if len(mapped) == 0 {
		return srcSpec
	}
	return strings.Join(mapped, ",")
}

// PrimaryKeyColumns returns ordered source PK column names.
func (r *EdgeTableRule) PrimaryKeyColumns() []string {
	if r == nil || strings.TrimSpace(r.PrimaryKey) == "" {
		return []string{"id"}
	}
	parts := strings.Split(r.PrimaryKey, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if c := strings.TrimSpace(p); c != "" {
			out = append(out, c)
		}
	}
	if len(out) == 0 {
		return []string{"id"}
	}
	return out
}

func isReservedSystemTable(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	return strings.HasPrefix(lower, "_sync_") || strings.HasPrefix(lower, "sqlite_")
}

// HasSourceNodeTagTransform reports whether this rule injects a SOURCE_NODE_TAG column.
func (r *EdgeTableRule) HasSourceNodeTagTransform() bool {
	if r == nil {
		return false
	}
	for _, tr := range r.ColumnTransforms {
		if tr.Type == TransformSourceNodeTag {
			return true
		}
	}
	return false
}

// HasSourceNodeTagPKProtection reports whether this rule injects a SOURCE_NODE_TAG column
// AND includes that (post-ColumnMapping) target column inside the effective target primary key,
// which is required to actually prevent cross-source Fan-In PK collisions.
func (r *EdgeTableRule) HasSourceNodeTagPKProtection() bool {
	if r == nil || len(r.ColumnTransforms) == 0 {
		return false
	}
	pkSet := make(map[string]bool)
	for _, part := range strings.Split(r.EffectiveTargetPKFor(""), ",") {
		p := strings.ToLower(strings.TrimSpace(part))
		if p != "" {
			pkSet[p] = true
		}
	}
	for _, tr := range r.ColumnTransforms {
		if tr.Type != TransformSourceNodeTag {
			continue
		}
		col := strings.TrimSpace(tr.Column)
		if col == "" {
			continue
		}
		if dst, ok := r.ColumnMapping[col]; ok && strings.TrimSpace(dst) != "" {
			col = strings.TrimSpace(dst)
		}
		if pkSet[strings.ToLower(col)] {
			return true
		}
	}
	return false
}

// IsMutatingOrLossy reports whether this rule mutates table identity, column names, or column values
// (masking, hashing, constants, renames, PK rewrites). Such rules are forbidden inside bidirectional edges or cycles.
func (r *EdgeTableRule) IsMutatingOrLossy() bool {
	if r == nil {
		return false
	}
	if r.TargetTable != "" && r.TargetTable != r.SourceTable {
		return true
	}
	if r.TargetPrimaryKey != "" && r.TargetPrimaryKey != r.PrimaryKey {
		return true
	}
	if len(r.ColumnMapping) > 0 {
		for src, dst := range r.ColumnMapping {
			if strings.TrimSpace(dst) != "" && dst != src {
				return true
			}
		}
	}
	return len(r.ColumnTransforms) > 0
}

// MatchesSourceTable reports whether tableName matches this EdgeTableRule (excluding _sync_*/sqlite_*).
func (r *EdgeTableRule) MatchesSourceTable(tableName string) bool {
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
		return r.SourceTable == tableName
	}
	matched, err := path.Match(r.SourceTable, tableName)
	return err == nil && matched
}

// MatchesTargetTable reports whether targetTable matches this rule's target output table.
func (r *EdgeTableRule) MatchesTargetTable(targetTable string) bool {
	if r == nil || !r.Enabled || targetTable == "" || isReservedSystemTable(targetTable) {
		return false
	}
	if r.TargetTable != "" && !r.IsWildcard() {
		return r.TargetTable == targetTable
	}
	return r.MatchesSourceTable(targetTable)
}

// MatchesRow evaluates declarative RowFilters (logical AND) on a source row.
func (r *EdgeTableRule) MatchesRow(row map[string]any) bool {
	if r == nil || len(r.RowFilters) == 0 {
		return true
	}
	proxy := &SyncRule{RowFilters: r.RowFilters}
	return proxy.MatchesRow(row)
}

// ToSyncRule adapts an EdgeTableRule into a SyncRule view for reuse with existing apply/reconcile/capture helpers.
func (r *EdgeTableRule) ToSyncRule(concreteTable, resolvedPK string) *SyncRule {
	if r == nil {
		return nil
	}
	pk := resolvedPK
	if pk == "" {
		pk = r.EffectiveTargetPKFor("")
	}
	mapCol := func(c string) string {
		if len(r.ColumnMapping) == 0 {
			return c
		}
		if dst, ok := r.ColumnMapping[c]; ok && strings.TrimSpace(dst) != "" {
			return strings.TrimSpace(dst)
		}
		return c
	}
	transformTargets := make(map[string]bool, len(r.ColumnTransforms))
	for _, tr := range r.ColumnTransforms {
		if col := strings.TrimSpace(tr.Column); col != "" {
			transformTargets[mapCol(col)] = true
		}
	}
	var incCols, excCols []string
	if len(r.IncludeColumns) > 0 {
		seenInc := make(map[string]bool, len(r.IncludeColumns)+len(transformTargets))
		incCols = make([]string, 0, len(r.IncludeColumns)+len(transformTargets))
		for _, c := range r.IncludeColumns {
			mc := mapCol(c)
			if !seenInc[mc] {
				seenInc[mc] = true
				incCols = append(incCols, mc)
			}
		}
		for _, tr := range r.ColumnTransforms {
			if col := strings.TrimSpace(tr.Column); col != "" {
				mc := mapCol(col)
				if !seenInc[mc] {
					seenInc[mc] = true
					incCols = append(incCols, mc)
				}
			}
		}
	}
	if len(r.ExcludeColumns) > 0 {
		srcExcluded := make(map[string]bool, len(r.ExcludeColumns))
		for _, c := range r.ExcludeColumns {
			srcExcluded[c] = true
		}
		mappedTargets := make(map[string]bool, len(r.ColumnMapping))
		for src, dst := range r.ColumnMapping {
			if dst = strings.TrimSpace(dst); dst != "" && !srcExcluded[src] {
				mappedTargets[dst] = true
			}
		}
		excCols = make([]string, 0, len(r.ExcludeColumns))
		for _, c := range r.ExcludeColumns {
			mc := mapCol(c)
			if !transformTargets[mc] && !mappedTargets[mc] {
				excCols = append(excCols, mc)
			}
		}
	}
	var filters []FilterCondition
	if len(r.RowFilters) > 0 {
		filters = make([]FilterCondition, len(r.RowFilters))
		for i, f := range r.RowFilters {
			f.Column = mapCol(f.Column)
			f.Value = cloneAnyValue(f.Value)
			filters[i] = f
		}
	}
	sr := &SyncRule{
		ID:                   r.ID,
		Name:                 r.Name,
		TableName:            concreteTable,
		ExcludeTables:        append([]string(nil), r.ExcludeTables...),
		Enabled:              r.Enabled,
		PrimaryKey:           pk,
		ScopeType:            ScopeBroadcast,
		Direction:            DirectionBidirectional,
		IncludeColumns:       incCols,
		ExcludeColumns:       excCols,
		RowFilters:           filters,
		ConflictStrategy:     r.ConflictStrategy,
		SchemaMismatchPolicy: r.SchemaMismatchPolicy,
		SyncDDL:              r.SyncDDL,
		AutoDiscover:         r.AutoDiscover,
		Description:          r.Description,
	}
	if r.ScopeType != "" {
		sr.ScopeType = r.ScopeType
		sr.OwnerMode = r.OwnerMode
		sr.OwnerColumn = mapCol(r.OwnerColumn)
		if r.OwnerLookup != nil {
			lcp := *r.OwnerLookup
			sr.OwnerLookup = &lcp
		}
		if len(r.OwnerMapping) > 0 {
			sr.OwnerMapping = make(map[string]string, len(r.OwnerMapping))
			for k, v := range r.OwnerMapping {
				sr.OwnerMapping[k] = v
			}
		}
		sr.CascadeToDescendants = r.CascadeToDescendants
	}
	if r.LegacyDirection != "" {
		sr.Direction = r.LegacyDirection
	}
	sr.Normalize()
	return sr
}

// ProjectAndTransformRow applies edge-level column projection (include/exclude), deterministic transforms
// (masking, hashing, constant value, source node tag), and column renaming on a source row.
// Returns the projected/transformed row map and the effective target table name.
func ProjectAndTransformRow(rule *EdgeTableRule, row map[string]any, sourceTable, sourceNodeID string) (map[string]any, string) {
	return ProjectAndTransformRowWithPK(rule, row, sourceTable, sourceNodeID, "")
}

// ProjectAndTransformRowWithPK behaves like ProjectAndTransformRow while also protecting concreteSourcePK
// columns (for wildcard rules whose PrimaryKey is auto-detected per table).
func ProjectAndTransformRowWithPK(rule *EdgeTableRule, row map[string]any, sourceTable, sourceNodeID, concreteSourcePK string) (map[string]any, string) {
	if rule == nil {
		return row, sourceTable
	}
	targetTable := rule.EffectiveTargetTable(sourceTable)
	if row == nil {
		return nil, targetTable
	}

	// Step 1: Column projection (preserving source PKs, TargetPrimaryKey source inputs,
	// RowFilters columns, OwnerColumn, and in-place ColumnTransforms input columns)
	projected := make(map[string]any, len(row)+len(rule.ColumnTransforms))
	if len(rule.IncludeColumns) == 0 && len(rule.ExcludeColumns) == 0 {
		for k, v := range row {
			projected[k] = v
		}
	} else {
		mandatory := make(map[string]bool, 4+len(rule.RowFilters)+len(rule.ColumnTransforms))
		if rule.PrimaryKey != "" || !rule.IsWildcard() {
			for _, c := range rule.PrimaryKeyColumns() {
				mandatory[c] = true
			}
		}
		if strings.TrimSpace(concreteSourcePK) != "" {
			for _, p := range strings.Split(concreteSourcePK, ",") {
				if c := strings.TrimSpace(p); c != "" {
					mandatory[c] = true
				}
			}
		}
		if rule.TargetPrimaryKey != "" {
			// Reverse-map TargetPrimaryKey columns through ColumnMapping so source inputs are preserved.
			reverseMap := make(map[string]string, len(rule.ColumnMapping))
			for src, dst := range rule.ColumnMapping {
				if td := strings.TrimSpace(dst); td != "" {
					reverseMap[td] = strings.TrimSpace(src)
				}
			}
			for _, p := range strings.Split(rule.TargetPrimaryKey, ",") {
				if c := strings.TrimSpace(p); c != "" {
					mandatory[c] = true
					if srcCol, ok := reverseMap[c]; ok && srcCol != "" {
						mandatory[srcCol] = true
					}
				}
			}
		}
		if rule.OwnerColumn != "" {
			mandatory[rule.OwnerColumn] = true
		}
		for _, f := range rule.RowFilters {
			if f.Column != "" {
				mandatory[f.Column] = true
			}
		}
		for _, tr := range rule.ColumnTransforms {
			col := strings.TrimSpace(tr.Column)
			if col != "" && tr.Type != TransformConstValue && tr.Type != TransformSourceNodeTag {
				mandatory[col] = true
			}
		}
		if len(rule.IncludeColumns) > 0 {
			allow := make(map[string]bool, len(rule.IncludeColumns)+len(mandatory))
			for _, c := range rule.IncludeColumns {
				allow[c] = true
			}
			for c := range mandatory {
				allow[c] = true
			}
			for k, v := range row {
				if allow[k] {
					projected[k] = v
				}
			}
		} else {
			excl := make(map[string]bool, len(rule.ExcludeColumns))
			for _, c := range rule.ExcludeColumns {
				if !mandatory[c] {
					excl[c] = true
				}
			}
			for k, v := range row {
				if !excl[k] {
					projected[k] = v
				}
			}
		}
	}

	// Step 2: Deterministic column transforms (masking, hashing, constants, Fan-In source node tags)
	for _, tr := range rule.ColumnTransforms {
		col := strings.TrimSpace(tr.Column)
		if col == "" {
			continue
		}
		switch tr.Type {
		case TransformConstValue:
			projected[col] = cloneAnyValue(tr.Value)
		case TransformSourceNodeTag:
			projected[col] = sourceNodeID
		case TransformMaskPhone:
			if v, ok := projected[col]; ok && v != nil {
				projected[col] = maskPhone(canonicalFilterScalar(v))
			}
		case TransformMaskIDCard:
			if v, ok := projected[col]; ok && v != nil {
				projected[col] = maskIDCard(canonicalFilterScalar(v))
			}
		case TransformMaskEmail:
			if v, ok := projected[col]; ok && v != nil {
				projected[col] = maskEmail(canonicalFilterScalar(v))
			}
		case TransformSHA256:
			if v, ok := projected[col]; ok && v != nil {
				sum := sha256.Sum256([]byte(canonicalFilterScalar(v)))
				projected[col] = hex.EncodeToString(sum[:])
			}
		}
	}

	// Step 3: Deterministic column renaming (sourceCol -> targetCol)
	// Write unmapped keys first in sorted order, then mapped targets in sorted order so collisions are deterministic.
	if len(rule.ColumnMapping) > 0 {
		keys := make([]string, 0, len(projected))
		for k := range projected {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		remapped := make(map[string]any, len(projected))
		for _, k := range keys {
			if dst, ok := rule.ColumnMapping[k]; !ok || strings.TrimSpace(dst) == "" {
				remapped[k] = projected[k]
			}
		}
		for _, k := range keys {
			if dst, ok := rule.ColumnMapping[k]; ok && strings.TrimSpace(dst) != "" {
				remapped[strings.TrimSpace(dst)] = projected[k]
			}
		}
		projected = remapped
	}

	return projected, targetTable
}

func maskPhone(s string) string {
	r := []rune(strings.TrimSpace(s))
	n := len(r)
	if n == 0 {
		return ""
	}
	if n <= 4 {
		return strings.Repeat("*", n)
	}
	if n <= 7 {
		return string(r[:2]) + strings.Repeat("*", n-4) + string(r[n-2:])
	}
	return string(r[:3]) + strings.Repeat("*", n-7) + string(r[n-4:])
}

func maskIDCard(s string) string {
	r := []rune(strings.TrimSpace(s))
	n := len(r)
	if n == 0 {
		return ""
	}
	if n <= 6 {
		return strings.Repeat("*", n)
	}
	if n <= 10 {
		return string(r[:2]) + strings.Repeat("*", n-4) + string(r[n-2:])
	}
	return string(r[:6]) + strings.Repeat("*", n-10) + string(r[n-4:])
}

func maskEmail(s string) string {
	trimmed := strings.TrimSpace(s)
	at := strings.IndexByte(trimmed, '@')
	if at <= 0 {
		return maskPhone(trimmed)
	}
	local := []rune(trimmed[:at])
	domain := trimmed[at:]
	if len(local) <= 2 {
		return string(local[:1]) + "***" + domain
	}
	return string(local[:2]) + "***" + domain
}

// ResolveEffectiveEdgeRules resolves the ordered list of active EdgeTableRules for a SyncEdge,
// merging referenced RuleTemplate rules with per-edge overrides (edge rules override template rules on the same SourceTable).
func ResolveEffectiveEdgeRules(
	edge *topology.SyncEdge,
	templates []*RuleTemplate,
	bindings map[string]*EdgeRuleBinding,
) []*EdgeTableRule {
	if edge == nil {
		return nil
	}
	tplIndex := make(map[string]*RuleTemplate, len(templates))
	for _, t := range templates {
		if t != nil && t.ID != "" {
			tplIndex[t.ID] = t
		}
	}
	var binding *EdgeRuleBinding
	if bindings != nil {
		binding = bindings[edge.ID]
	}

	templateID := edge.TemplateID
	if binding != nil && binding.TemplateID != "" {
		templateID = binding.TemplateID
	}

	bySource := make(map[string]*EdgeTableRule)
	var order []string
	insert := func(r *EdgeTableRule) {
		if r == nil {
			return
		}
		cp := r.DeepCopy()
		cp.Normalize()
		key := cp.SourceTable
		if _, exists := bySource[key]; !exists {
			order = append(order, key)
		}
		bySource[key] = cp
	}

	if templateID != "" {
		if tpl, ok := tplIndex[templateID]; ok {
			for _, r := range tpl.TableRules {
				insert(r)
			}
		}
	}
	if binding != nil {
		for _, r := range binding.TableRules {
			insert(r)
		}
	}

	out := make([]*EdgeTableRule, 0, len(order))
	for _, key := range order {
		if r := bySource[key]; r != nil {
			out = append(out, r)
		}
	}
	// Deterministic order: exact rules first (sorted by SourceTable, ID),
	// then wildcards ordered by specificity descending (e.g. "biz_*" before "*").
	sort.SliceStable(out, func(i, j int) bool {
		wi, wj := out[i].IsWildcard(), out[j].IsWildcard()
		if wi != wj {
			return !wi
		}
		if wi && wj {
			si, sj := wildcardSpecificity(out[i].SourceTable), wildcardSpecificity(out[j].SourceTable)
			if si != sj {
				return si > sj
			}
		}
		if out[i].SourceTable != out[j].SourceTable {
			return out[i].SourceTable < out[j].SourceTable
		}
		return out[i].ID < out[j].ID
	})
	return out
}

func wildcardSpecificity(pat string) int {
	allStars := pat != ""
	for i := 0; i < len(pat); i++ {
		if pat[i] != '*' {
			allStars = false
			break
		}
	}
	if allStars || pat == "" {
		return 0
	}
	score := 0
	inBracket := false
	for i := 0; i < len(pat); i++ {
		ch := pat[i]
		if ch == '\\' && i+1 < len(pat) {
			i++
			if !inBracket {
				score++
			}
			continue
		}
		if inBracket {
			if ch == ']' {
				inBracket = false
			}
			continue
		}
		if ch == '[' {
			inBracket = true
			continue
		}
		if ch != '*' && ch != '?' {
			score++
		}
	}
	return score + 1
}

// MatchEdgeTableRule finds the highest-priority enabled EdgeTableRule matching concreteSourceTable.
// An explicit concrete rule (enabled OR disabled) takes precedence over wildcard rules so a disabled
// per-edge override cleanly suppresses a template wildcard for that table.
func MatchEdgeTableRule(edgeRules []*EdgeTableRule, concreteSourceTable string) (*EdgeTableRule, bool) {
	var wildcardMatch *EdgeTableRule
	for _, r := range edgeRules {
		if r == nil {
			continue
		}
		if !r.IsWildcard() {
			if r.SourceTable == concreteSourceTable {
				if !r.Enabled {
					return nil, false
				}
				if r.MatchesSourceTable(concreteSourceTable) {
					return r, true
				}
				return nil, false
			}
			continue
		}
		if !r.Enabled || !r.MatchesSourceTable(concreteSourceTable) {
			continue
		}
		if wildcardMatch == nil || wildcardBetter(r, wildcardMatch) {
			wildcardMatch = r
		}
	}
	if wildcardMatch != nil {
		return wildcardMatch, true
	}
	return nil, false
}

func wildcardBetter(cand, cur *EdgeTableRule) bool {
	sc, su := wildcardSpecificity(cand.SourceTable), wildcardSpecificity(cur.SourceTable)
	if sc != su {
		return sc > su
	}
	if cand.SourceTable != cur.SourceTable {
		return cand.SourceTable < cur.SourceTable
	}
	return cand.ID < cur.ID
}

// MatchEdgeTargetRule finds the highest-priority enabled EdgeTableRule producing concreteTargetTable on the receiver.
func MatchEdgeTargetRule(edgeRules []*EdgeTableRule, concreteTargetTable string) (*EdgeTableRule, bool) {
	return MatchEdgeTargetRuleForSource(edgeRules, concreteTargetTable, "")
}

// MatchEdgeTargetRuleForSource finds the highest-priority enabled EdgeTableRule producing concreteTargetTable,
// preferring a rule whose source pattern also matches concreteSourceTable when provided.
func MatchEdgeTargetRuleForSource(edgeRules []*EdgeTableRule, concreteTargetTable, concreteSourceTable string) (*EdgeTableRule, bool) {
	if concreteSourceTable != "" {
		// Pass 1: an explicit concrete rule for concreteSourceTable takes absolute precedence over wildcards
		// (matching MatchEdgeTableRule on the sender), preventing `*` from bypassing disabled or renamed overrides!
		for _, r := range edgeRules {
			if r == nil || r.IsWildcard() {
				continue
			}
			if r.SourceTable == concreteSourceTable {
				if !r.Enabled || r.EffectiveTargetTable(r.SourceTable) != concreteTargetTable {
					return nil, false
				}
				if r.MatchesTargetTable(concreteTargetTable) {
					return r, true
				}
				return nil, false
			}
		}
	}
	var wildcardMatch *EdgeTableRule
	var renameConcreteMatch *EdgeTableRule
	sawDisabledConcrete := false
	for _, r := range edgeRules {
		if r == nil {
			continue
		}
		if !r.IsWildcard() {
			// When concreteSourceTable is known, Pass 1 already checked exact (source, target) rules;
			// NEVER let an unrelated concrete rename rule (e.g. orders_legacy -> orders) hijack or drop wildcard events!
			if concreteSourceTable != "" {
				continue
			}
			if r.EffectiveTargetTable(r.SourceTable) == concreteTargetTable {
				isRenamed := r.SourceTable != concreteTargetTable
				if !r.Enabled {
					// A disabled rename rule (orders_legacy -> orders) MUST NOT block wildcard matching for same-named table `orders`.
					if !isRenamed {
						sawDisabledConcrete = true
					}
					continue
				}
				if r.MatchesTargetTable(concreteTargetTable) {
					if !isRenamed {
						return r, true
					}
					if renameConcreteMatch == nil {
						renameConcreteMatch = r
					}
				}
			}
			continue
		}
		if !r.Enabled || !r.MatchesTargetTable(concreteTargetTable) {
			continue
		}
		if concreteSourceTable != "" && !r.MatchesSourceTable(concreteSourceTable) {
			continue
		}
		if wildcardMatch == nil || wildcardBetter(r, wildcardMatch) {
			wildcardMatch = r
		}
	}
	if sawDisabledConcrete && concreteSourceTable == "" {
		return nil, false
	}
	if wildcardMatch != nil {
		return wildcardMatch, true
	}
	if renameConcreteMatch != nil {
		return renameConcreteMatch, true
	}
	return nil, false
}

// WildcardSpecificity scores glob patterns so more specific patterns (e.g. "biz_*") outrank broader ones ("*").
func WildcardSpecificity(pat string) int {
	return wildcardSpecificity(pat)
}

// ProjectionSignature returns a canonical fingerprint of an EdgeTableRule's projection, filters, and transforms
// so Diamond-Merge detection can detect divergent paths targeting the same table.
// Pure lossless pass-through rules return "" so asymmetric-hop lossless diamonds do not false-positive.
func ProjectionSignature(r *EdgeTableRule) string {
	if r == nil {
		return ""
	}
	if len(r.IncludeColumns) == 0 && len(r.ExcludeColumns) == 0 &&
		len(r.ColumnMapping) == 0 && len(r.ColumnTransforms) == 0 &&
		len(r.RowFilters) == 0 {
		return ""
	}
	inc := append([]string(nil), r.IncludeColumns...)
	exc := append([]string(nil), r.ExcludeColumns...)
	sort.Strings(inc)
	sort.Strings(exc)
	var b strings.Builder
	b.WriteString("inc=")
	b.WriteString(strings.Join(inc, ","))
	b.WriteString("|exc=")
	b.WriteString(strings.Join(exc, ","))
	if len(r.ColumnMapping) > 0 {
		ks := make([]string, 0, len(r.ColumnMapping))
		for k := range r.ColumnMapping {
			ks = append(ks, k)
		}
		sort.Strings(ks)
		b.WriteString("|map=")
		for _, k := range ks {
			b.WriteString(k + "->" + r.ColumnMapping[k] + ",")
		}
	}
	if len(r.ColumnTransforms) > 0 {
		trs := append([]ColumnTransform(nil), r.ColumnTransforms...)
		sort.SliceStable(trs, func(i, j int) bool {
			return trs[i].Column < trs[j].Column
		})
		b.WriteString("|tr=")
		for _, tr := range trs {
			b.WriteString(fmt.Sprintf("%s:%s:%v,", tr.Column, tr.Type, tr.Value))
		}
	}
	if len(r.RowFilters) > 0 {
		fs := append([]FilterCondition(nil), r.RowFilters...)
		sort.SliceStable(fs, func(i, j int) bool {
			if fs[i].Column != fs[j].Column {
				return fs[i].Column < fs[j].Column
			}
			if fs[i].Op != fs[j].Op {
				return fs[i].Op < fs[j].Op
			}
			return fmt.Sprint(fs[i].Value) < fmt.Sprint(fs[j].Value)
		})
		b.WriteString("|flt=")
		for _, f := range fs {
			b.WriteString(fmt.Sprintf("%s%s%v,", f.Column, f.Op, f.Value))
		}
	}
	return b.String()
}
