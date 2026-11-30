package rules

import (
	"fmt"
	"strconv"
	"strings"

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
	ConflictHLCLWW          ConflictStrategy = "HLC_LWW"
	ConflictHigherLevelWins ConflictStrategy = "HIGHER_LEVEL_WINS"
	ConflictLowerLevelWins  ConflictStrategy = "LOWER_LEVEL_WINS"
	ConflictFieldMerge      ConflictStrategy = "FIELD_MERGE"
	ConflictManualReview    ConflictStrategy = "MANUAL_REVIEW"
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
	Op     string `json:"op" yaml:"op"` // "=", "!=", "in", "not_in", ">", ">=", "<", "<=", "contains"
	Value  any    `json:"value" yaml:"value"`
}

// SyncRule configures selective synchronization for a single business table.
type SyncRule struct {
	ID                   string               `json:"id" yaml:"id"`
	Name                 string               `json:"name" yaml:"name"`
	TableName            string               `json:"table_name" yaml:"table_name"`
	Enabled              bool                 `json:"enabled" yaml:"enabled"`
	PrimaryKey           string               `json:"primary_key" yaml:"primary_key"` // single PK or logical sync key column
	ScopeType            ScopeType            `json:"scope_type" yaml:"scope_type"`
	OwnerColumn          string               `json:"owner_column,omitempty" yaml:"owner_column,omitempty"`
	OwnerMapping         map[string]string    `json:"owner_mapping,omitempty" yaml:"owner_mapping,omitempty"`
	CascadeToDescendants bool                 `json:"cascade_to_descendants" yaml:"cascade_to_descendants"`
	Direction            Direction            `json:"direction" yaml:"direction"`
	IncludeColumns       []string             `json:"include_columns,omitempty" yaml:"include_columns,omitempty"`
	ExcludeColumns       []string             `json:"exclude_columns,omitempty" yaml:"exclude_columns,omitempty"`
	RowFilters           []FilterCondition    `json:"row_filters,omitempty" yaml:"row_filters,omitempty"`
	ConflictStrategy     ConflictStrategy     `json:"conflict_strategy" yaml:"conflict_strategy"`
	SchemaMismatchPolicy SchemaMismatchPolicy `json:"schema_mismatch_policy" yaml:"schema_mismatch_policy"`
	Description          string               `json:"description,omitempty" yaml:"description,omitempty"`
}

// Normalize fills sensible defaults on a SyncRule.
func (r *SyncRule) Normalize() {
	if r.PrimaryKey == "" {
		r.PrimaryKey = "id"
	}
	if r.ScopeType == "" {
		r.ScopeType = ScopeSubtreeRouted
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
		val, exists := row[cond.Column]
		if !exists {
			return false
		}
		if !evalCondition(val, cond.Op, cond.Value) {
			return false
		}
	}
	return true
}

func evalCondition(actual any, op string, expected any) bool {
	aStr := fmt.Sprint(actual)
	eStr := fmt.Sprint(expected)

	switch strings.ToLower(strings.TrimSpace(op)) {
	case "=", "==":
		return aStr == eStr
	case "!=", "<>":
		return aStr != eStr
	case "contains":
		return strings.Contains(aStr, eStr)
	case "in":
		return inList(aStr, expected)
	case "not_in":
		return !inList(aStr, expected)
	case ">", ">=", "<", "<=":
		af, aOk := toFloat64(actual)
		ef, eOk := toFloat64(expected)
		if aOk && eOk {
			return compareOrdered(af, ef, op)
		}
		return compareStringOrdered(aStr, eStr, op)
	default:
		return false
	}
}

func inList(val string, expected any) bool {
	switch list := expected.(type) {
	case []any:
		for _, item := range list {
			if fmt.Sprint(item) == val {
				return true
			}
		}
	case []string:
		for _, item := range list {
			if item == val {
				return true
			}
		}
	case string:
		for _, part := range strings.Split(list, ",") {
			if strings.TrimSpace(part) == val {
				return true
			}
		}
	}
	return false
}

func toFloat64(v any) (float64, bool) {
	switch x := v.(type) {
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case int32:
		return float64(x), true
	case float64:
		return x, true
	case float32:
		return float64(x), true
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		return f, err == nil
	default:
		f, err := strconv.ParseFloat(strings.TrimSpace(fmt.Sprint(v)), 64)
		return f, err == nil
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

// ProjectColumns filters row columns according to IncludeColumns / ExcludeColumns,
// always preserving PrimaryKey and OwnerColumn so routing & apply remain valid.
func (r *SyncRule) ProjectColumns(row map[string]any) map[string]any {
	if row == nil {
		return nil
	}
	out := make(map[string]any, len(row))

	if len(r.IncludeColumns) > 0 {
		allow := make(map[string]bool, len(r.IncludeColumns)+2)
		for _, c := range r.IncludeColumns {
			allow[c] = true
		}
		allow[r.PrimaryKey] = true
		if r.OwnerColumn != "" {
			allow[r.OwnerColumn] = true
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
		if c != r.PrimaryKey && c != r.OwnerColumn {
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

// ResolveOwnerNode resolves the topology node ID owning a row based on OwnerColumn & OwnerMapping.
func (r *SyncRule) ResolveOwnerNode(row map[string]any) string {
	if r.ScopeType == ScopeBroadcast || r.OwnerColumn == "" || row == nil {
		return ""
	}
	raw, ok := row[r.OwnerColumn]
	if !ok || raw == nil {
		return ""
	}
	val := strings.TrimSpace(fmt.Sprint(raw))
	if val == "" {
		return ""
	}
	if r.OwnerMapping != nil {
		if mapped, exists := r.OwnerMapping[val]; exists {
			return mapped
		}
	}
	return val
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
