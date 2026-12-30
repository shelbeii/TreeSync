package reconcile

import (
	"testing"

	"github.com/treesync/treesync/internal/storage"
)

func TestRound5_CanonicalizeJSONNoHTMLEscapingParity(t *testing.T) {
	colTypes := map[string]storage.LogicalType{
		"id":   storage.LogicalString,
		"meta": storage.LogicalJSON,
	}
	rowFromDB := map[string]any{
		"id":   "1",
		"meta": `{"expr":"a < b & c > d","zero":0}`,
	}
	rowFromWire := map[string]any{
		"id": "1",
		"meta": map[string]any{
			"expr": "a < b & c > d",
			"zero": float64(-0.0),
		},
	}
	h1 := HashProjectedRowV2(rowFromDB, colTypes)
	h2 := HashProjectedRowV2(rowFromWire, colTypes)
	if h1 != h2 {
		t.Fatalf("JSON HTML-escaping/neg-zero mismatch between DB string and wire map: %s != %s", h1, h2)
	}
}

func BenchmarkRound5_HashProjectedRowV2(b *testing.B) {
	colTypes := map[string]storage.LogicalType{
		"id":         storage.LogicalBigInt,
		"order_no":   storage.LogicalString,
		"amount":     storage.LogicalDecimal,
		"status":     storage.LogicalString,
		"updated_at": storage.LogicalDateTime,
		"note":       storage.LogicalText,
	}
	row := map[string]any{
		"id":         int64(100042),
		"order_no":   "ORD-2026-00010042",
		"amount":     "12345.6700",
		"status":     "PAID",
		"updated_at": "2026-12-26 12:34:56",
		"note":       "fast benchmark row payload",
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = HashProjectedRowV2(row, colTypes)
	}
}

func BenchmarkRound5_BucketOf(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = BucketOf("ORD-2026-00010042", DefaultBucketCount)
	}
}

func BenchmarkRound5_MultisetAccAdd(b *testing.B) {
	var acc multisetBucketAcc
	hash := "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		acc.Add("ORD-2026-00010042", hash)
	}
}
