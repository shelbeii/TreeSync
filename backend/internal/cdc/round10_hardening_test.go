package cdc

import (
	"reflect"
	"testing"
)

func TestRound10_BinlogHotColumnsTrackedOnAlterRenameAndInvalidate(t *testing.T) {
	// 1. Hot-added table (present in hotColumns, absent from columns) receives ALTER TABLE ADD COLUMN
	//    and case-only RENAME COLUMN status TO Status.
	p := &binlogTxProcessor{
		bizDB:   "app",
		columns: make(map[string][]string),
		hotColumns: map[string][]string{
			"invoices": {"id", "status"},
		},
		hotColMeta: map[string]map[int]binlogColMeta{
			"invoices": {1: {EnumMembers: []string{"draft", "paid"}}},
		},
	}

	if !p.applyColumnDDL("ALTER TABLE invoices RENAME COLUMN status TO Status", "app") {
		t.Fatalf("expected case-only RENAME COLUMN to be handled")
	}
	if want := []string{"id", "Status"}; !reflect.DeepEqual(p.columns["invoices"], want) {
		t.Fatalf("expected columns=%v after case-only rename on hot table, got %v", want, p.columns["invoices"])
	}
	if _, stillHot := p.hotColumns["invoices"]; stillHot {
		t.Fatalf("expected stale hotColumns['invoices'] cleared after ALTER TABLE")
	}

	if !p.applyColumnDDL("ALTER TABLE invoices ADD COLUMN tax DECIMAL(10,2)", "app") {
		t.Fatalf("expected ADD COLUMN to be handled")
	}
	if want := []string{"id", "Status", "tax"}; !reflect.DeepEqual(p.columns["invoices"], want) {
		t.Fatalf("expected columns=%v after ADD COLUMN, got %v", want, p.columns["invoices"])
	}

	// 2. RenameTableStmt on a hot-only table moves hotColumns -> columns[newName].
	p2 := &binlogTxProcessor{
		bizDB:   "app",
		columns: make(map[string][]string),
		hotColumns: map[string][]string{
			"old_tbl": {"id", "val"},
		},
	}
	if !p2.applyColumnDDL("RENAME TABLE old_tbl TO new_tbl", "app") {
		t.Fatalf("expected RENAME TABLE to be handled")
	}
	if want := []string{"id", "val"}; !reflect.DeepEqual(p2.columns["new_tbl"], want) {
		t.Fatalf("expected moved columns %v on new_tbl, got %v", want, p2.columns["new_tbl"])
	}
	if _, stillHot := p2.hotColumns["old_tbl"]; stillHot {
		t.Fatalf("expected hotColumns['old_tbl'] cleared on RENAME TABLE")
	}

	// 3. invalidateColumnProof must clear hotColumns even when p.columns is completely empty.
	p3 := &binlogTxProcessor{
		bizDB: "app",
		hotColumns: map[string][]string{
			"hot_only": {"id", "a"},
		},
	}
	p3.invalidateColumnProof("ALTER TABLE hot_only UNPARSEABLE SYNTAX", "app")
	if _, stillHot := p3.hotColumns["hot_only"]; stillHot {
		t.Fatalf("expected invalidateColumnProof to clear hotColumns even when p.columns is empty")
	}
}
