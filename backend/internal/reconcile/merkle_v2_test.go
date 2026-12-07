package reconcile

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
)

func TestMerkleKeepsNumericLookingTextPrimaryKeysDistinct(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "text-keys.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.ExecDDL(ctx, `CREATE TABLE text_keys(id TEXT PRIMARY KEY, payload TEXT)`); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"1.10", "1.1"} {
		if err := db.DirectUpsertRow(ctx, "text_keys", "id", map[string]any{"id": key, "payload": "test"}); err != nil {
			t.Fatal(err)
		}
	}
	rule := &rules.SyncRule{TableName: "text_keys", PrimaryKey: "id", ScopeType: rules.ScopeBroadcast}
	_, rows, err := ComputeScopedBucketsForNodeVersioned(ctx, db, nil, rule, "source", "source", true, nil, nil, HashVersion2, true)
	if err != nil || len(rows) != 2 || rows["1.10"]["id"] != "1.10" || rows["1.1"]["id"] != "1.1" {
		t.Fatalf("expected distinct text keys in snapshot audit, got %v, err=%v", rows, err)
	}
}

func TestHashProjectedRowV2_PreservesTextPrecisionAndNullIsolation(t *testing.T) {
	colTypes := map[string]storage.LogicalType{
		"id":      storage.LogicalString,
		"code":    storage.LogicalString,
		"note":    storage.LogicalText,
		"amount":  storage.LogicalDecimal,
		"qty":     storage.LogicalInt,
		"is_flag": storage.LogicalBool,
	}

	// 1. Text precision preservation: "1.10" != "1.1", "0012" != "12"
	r1 := map[string]any{"id": "1", "code": "1.10", "amount": "100.50"}
	r2 := map[string]any{"id": "1", "code": "1.1", "amount": "100.50"}
	if HashProjectedRowV2(r1, colTypes) == HashProjectedRowV2(r2, colTypes) {
		t.Fatalf("v2 hash must distinguish text '1.10' vs '1.1'")
	}
	if HashProjectedRow(r1) != HashProjectedRow(r2) {
		t.Fatalf("expected legacy v1 hash to normalize '1.10' == '1.1' for backward compat")
	}

	rLead1 := map[string]any{"id": "1", "code": "0012"}
	rLead2 := map[string]any{"id": "1", "code": "12"}
	if HashProjectedRowV2(rLead1, colTypes) == HashProjectedRowV2(rLead2, colTypes) {
		t.Fatalf("v2 hash must distinguish leading-zero text '0012' vs '12'")
	}

	// 2. Numeric columns still normalize semantically equal representations across MySQL/PG/SQLite
	rNumA := map[string]any{"id": "1", "code": "A1", "amount": "100.50", "qty": int64(7)}
	rNumB := map[string]any{"id": "1", "code": "A1", "amount": 100.5, "qty": "7"}
	if HashProjectedRowV2(rNumA, colTypes) != HashProjectedRowV2(rNumB, colTypes) {
		t.Fatalf("v2 hash should match semantically equal DECIMAL '100.50' == 100.5 and INT 7 == '7'")
	}
	rNegZero := map[string]any{"id": "1", "amount": "-0.00"}
	rZero := map[string]any{"id": "1", "amount": "0"}
	if HashProjectedRowV2(rNegZero, colTypes) != HashProjectedRowV2(rZero, colTypes) {
		t.Fatalf("v2 hash should normalize DECIMAL '-0.00' == '0'")
	}

	// 3. NULL vs literal "<NULL>" isolation
	rNull := map[string]any{"id": "1", "note": nil}
	rLiteralNull := map[string]any{"id": "1", "note": "<NULL>"}
	if HashProjectedRowV2(rNull, colTypes) == HashProjectedRowV2(rLiteralNull, colTypes) {
		t.Fatalf("v2 hash must distinguish SQL NULL from literal '<NULL>'")
	}

	// 4. Length-prefixed encoding prevents '|' / '=' delimiter collision across adjacent columns
	rColA := map[string]any{"id": "1", "code": "x|note=y", "note": "z"}
	rColB := map[string]any{"id": "1", "code": "x", "note": "y|note=z"}
	if HashProjectedRowV2(rColA, colTypes) == HashProjectedRowV2(rColB, colTypes) {
		t.Fatalf("v2 length-prefixed hash must prevent delimiter collision across columns")
	}

	// 5. Version dispatcher keeps v1 identical to legacy HashProjectedRow
	if HashProjectedRowVersioned(r1, HashVersion1, colTypes) != HashProjectedRow(r1) {
		t.Fatalf("HashVersion1 dispatcher diverged from legacy HashProjectedRow")
	}
	if HashProjectedRowVersioned(r1, HashVersion2, colTypes) != HashProjectedRowV2(r1, colTypes) {
		t.Fatalf("HashVersion2 dispatcher diverged from HashProjectedRowV2")
	}
}
