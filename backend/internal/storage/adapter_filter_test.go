package storage

import (
	"slices"
	"testing"

	"github.com/treesync/treesync/internal/rules"
)

func TestFilterColumnsForTargetWithDropped(t *testing.T) {
	row := map[string]any{
		"id":      "1",
		"title":   "ok",
		"extra_b": "b",
		"extra_a": "a",
	}
	targetCols := []string{"id", "title"}

	filtered, dropped, err := FilterColumnsForTargetWithDropped(row, targetCols, rules.SchemaIgnoreExtraCols)
	if err != nil {
		t.Fatalf("IGNORE_EXTRA_COLS unexpected error: %v", err)
	}
	if len(filtered) != 2 || filtered["id"] != "1" || filtered["title"] != "ok" {
		t.Fatalf("unexpected filtered row: %+v", filtered)
	}
	if !slices.Equal(dropped, []string{"extra_a", "extra_b"}) {
		t.Fatalf("expected sorted dropped columns [extra_a extra_b], got %v", dropped)
	}

	// Backward-compatible wrapper must match identical behavior.
	compat, err := FilterColumnsForTarget(row, targetCols, rules.SchemaIgnoreExtraCols)
	if err != nil || len(compat) != 2 {
		t.Fatalf("FilterColumnsForTarget compat failed: %+v err=%v", compat, err)
	}

	// SEND_TO_DLQ must reject and still report sorted missing columns.
	_, missing, err := FilterColumnsForTargetWithDropped(row, targetCols, rules.SchemaSendToDLQ)
	if err == nil {
		t.Fatal("expected SEND_TO_DLQ error on missing columns")
	}
	if !slices.Equal(missing, []string{"extra_a", "extra_b"}) {
		t.Fatalf("expected sorted missing columns [extra_a extra_b], got %v", missing)
	}

	// Exact match produces no dropped columns.
	exact, droppedExact, err := FilterColumnsForTargetWithDropped(map[string]any{"id": "1", "title": "ok"}, targetCols, rules.SchemaIgnoreExtraCols)
	if err != nil || len(droppedExact) != 0 || len(exact) != 2 {
		t.Fatalf("expected exact match with 0 dropped, got exact=%+v dropped=%v err=%v", exact, droppedExact, err)
	}

	// Nil row is handled cleanly.
	nilRow, nilDropped, err := FilterColumnsForTargetWithDropped(nil, targetCols, rules.SchemaIgnoreExtraCols)
	if err != nil || nilRow != nil || len(nilDropped) != 0 {
		t.Fatalf("expected nil result for nil row, got row=%+v dropped=%v err=%v", nilRow, nilDropped, err)
	}
}
