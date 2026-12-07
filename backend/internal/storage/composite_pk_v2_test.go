package storage

import (
	"context"
	"path/filepath"
	"reflect"
	"testing"
)

func TestCompositePKV2CodecAndLegacyCompat(t *testing.T) {
	cols2 := []string{"tenant_id", "order_id"}
	cols3 := []string{"a", "b", "c"}

	// 1. Legacy normal composite keys stay byte-identical ("T1|ORD-1")
	legacy := EncodePKValues([]string{"T1", "ORD-1"})
	if legacy != "T1|ORD-1" {
		t.Fatalf("expected legacy encoding 'T1|ORD-1', got %q", legacy)
	}
	gotLegacy, err := SplitPKValue(legacy, cols2)
	if err != nil || !reflect.DeepEqual(gotLegacy, []string{"T1", "ORD-1"}) {
		t.Fatalf("SplitPKValue(legacy) = (%v, %v)", gotLegacy, err)
	}

	// 2. Keys containing literal '|' produce distinct unambiguous v2 encodings and round-trip cleanly
	k1 := EncodePKValues([]string{"a|b", "c"})
	k2 := EncodePKValues([]string{"a", "b|c"})
	if k1 == k2 {
		t.Fatalf("delimiter collision! k1 == k2 == %q", k1)
	}
	p1, err := SplitPKValue(k1, cols2)
	if err != nil || !reflect.DeepEqual(p1, []string{"a|b", "c"}) {
		t.Fatalf("SplitPKValue(%q) = (%v, %v)", k1, p1, err)
	}
	p2, err := SplitPKValue(k2, cols2)
	if err != nil || !reflect.DeepEqual(p2, []string{"a", "b|c"}) {
		t.Fatalf("SplitPKValue(%q) = (%v, %v)", k2, p2, err)
	}

	// 3. First component literally starting with "ts2:" round-trips losslessly
	kPref := EncodePKValues([]string{"ts2:1:x", "y"})
	pPref, err := SplitPKValue(kPref, cols2)
	if err != nil || !reflect.DeepEqual(pPref, []string{"ts2:1:x", "y"}) {
		t.Fatalf("SplitPKValue(%q) = (%v, %v)", kPref, pPref, err)
	}

	// 4. 3-column composite key with empty segment + colons + pipes
	k3 := EncodePKValues([]string{"x:1|2", "", "|z:"})
	p3, err := SplitPKValue(k3, cols3)
	if err != nil || !reflect.DeepEqual(p3, []string{"x:1|2", "", "|z:"}) {
		t.Fatalf("SplitPKValue(%q) = (%v, %v)", k3, p3, err)
	}

	// 5. Malformed v2 key returns explicit error
	if _, err := SplitPKValue("ts2:99:short", cols2); err == nil {
		t.Fatalf("expected error for truncated v2 composite PK")
	}

	// 6. Real SQLite CRUD isolation for ("a|b", "c") vs ("a", "b|c") in the same table
	ctx := context.Background()
	db, err := NewSQLiteAdapter(filepath.Join(t.TempDir(), "cpk.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.ExecDDL(ctx, `CREATE TABLE cpk_tbl (tenant_id TEXT NOT NULL, order_id TEXT NOT NULL, val TEXT, PRIMARY KEY (tenant_id, order_id))`); err != nil {
		t.Fatal(err)
	}
	if err := db.DirectUpsertRow(ctx, "cpk_tbl", "tenant_id,order_id", map[string]any{"tenant_id": "a|b", "order_id": "c", "val": "row-1"}); err != nil {
		t.Fatal(err)
	}
	if err := db.DirectUpsertRow(ctx, "cpk_tbl", "tenant_id,order_id", map[string]any{"tenant_id": "a", "order_id": "b|c", "val": "row-2"}); err != nil {
		t.Fatal(err)
	}

	r1, err := db.GetRowByPK(ctx, "cpk_tbl", "tenant_id,order_id", k1)
	if err != nil || r1 == nil || r1["val"] != "row-1" {
		t.Fatalf("GetRowByPK(k1) = (%v, %v)", r1, err)
	}
	r2, err := db.GetRowByPK(ctx, "cpk_tbl", "tenant_id,order_id", k2)
	if err != nil || r2 == nil || r2["val"] != "row-2" {
		t.Fatalf("GetRowByPK(k2) = (%v, %v)", r2, err)
	}

	// Delete ONLY k1; k2 MUST remain untouched!
	if err := db.DirectDeleteRow(ctx, "cpk_tbl", "tenant_id,order_id", k1); err != nil {
		t.Fatal(err)
	}
	if r1After, _ := db.GetRowByPK(ctx, "cpk_tbl", "tenant_id,order_id", k1); r1After != nil {
		t.Fatalf("expected k1 deleted, got %v", r1After)
	}
	if r2After, _ := db.GetRowByPK(ctx, "cpk_tbl", "tenant_id,order_id", k2); r2After == nil || r2After["val"] != "row-2" {
		t.Fatalf("expected k2 intact after deleting k1, got %v", r2After)
	}
}
