package rules

import (
	"slices"
	"testing"
)

func TestRound10_ToSyncRuleExcludeColumnsDoesNotDropColumnMappingTarget(t *testing.T) {
	er := &EdgeTableRule{
		ID:             "r1",
		Enabled:        true,
		SourceTable:    "orders",
		PrimaryKey:     "id",
		ExcludeColumns: []string{"col_b", "secret"},
		ColumnMapping:  map[string]string{"col_a": "col_b"},
	}
	sr := er.ToSyncRule("orders", "id")
	if slices.Contains(sr.ExcludeColumns, "col_b") {
		t.Fatalf("ToSyncRule must NOT exclude 'col_b' because non-excluded 'col_a' maps to 'col_b': got %v", sr.ExcludeColumns)
	}
	if !slices.Contains(sr.ExcludeColumns, "secret") {
		t.Fatalf("ToSyncRule should still exclude unmapped 'secret': got %v", sr.ExcludeColumns)
	}
}
