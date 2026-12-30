package reconcile

import (
	"encoding/base64"
	"encoding/hex"
	"testing"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/storage"
)

func TestRound8_CanonicalValueV2BytesDecimalsDatesAndJSON(t *testing.T) {
	raw := []byte{0xde, 0xad, 0xbe, 0xef}
	b64 := base64.StdEncoding.EncodeToString(raw)
	hx := hex.EncodeToString(raw)

	// 1. Cross-DB binary representations must canonicalize identically under LogicalBytes.
	wantTag, wantBytes := CanonicalValueV2(raw, storage.LogicalBytes)
	for name, val := range map[string]any{
		"mysql_blob_wire":   "base64:type252:" + b64,
		"mysql_binary_wire": "base64:type254:" + b64,
		"sqlite_hex_wire":   "hex:sqlite:" + hx,
		"pg_bytea_hex":      `\x` + hx,
		"raw_bytes":         raw,
	} {
		if tag, got := CanonicalValueV2(val, storage.LogicalBytes); tag != wantTag || got != wantBytes {
			t.Fatalf("[%s] CanonicalValueV2(%v) = (%q,%q), want (%q,%q)", name, val, tag, got, wantTag, wantBytes)
		}
	}

	// Single-byte wire BIT/TINYINT(1) bool representations.
	if _, got := CanonicalValueV2("base64:type16:AQ==", storage.LogicalBool); got != "1" {
		t.Fatalf("expected base64:type16:AQ== -> '1', got %q", got)
	}
	if _, got := CanonicalValueV2("base64:type16:AA==", storage.LogicalBool); got != "0" {
		t.Fatalf("expected base64:type16:AA== -> '0', got %q", got)
	}

	// 2. High-precision (>15-digit) decimals & scientific notation must NOT round via float64.
	_, decA := CanonicalValueV2("12345678901234567890e-2", storage.LogicalDecimal)
	_, decB := CanonicalValueV2("123456789012345678.90", storage.LogicalDecimal)
	if decA != decB {
		t.Fatalf("high-precision scientific decimal mismatch: %q != %q", decA, decB)
	}
	_, decC := CanonicalValueV2("12345678901234567891e-2", storage.LogicalDecimal)
	if decC == decA {
		t.Fatalf("distinct >15-digit decimals collided after canonicalization: %q", decC)
	}
	for _, pair := range [][2]string{
		{"+001.50", "1.5"},
		{".5", "0.5"},
		{"10.", "10"},
		{"-00.00", "0"},
		{"Infinity", "+Inf"},
		{"-Infinity", "-Inf"},
	} {
		if _, got := CanonicalValueV2(pair[0], storage.LogicalDecimal); got != pair[1] {
			t.Fatalf("CanonicalValueV2(%q, LogicalDecimal) = %q, want %q", pair[0], got, pair[1])
		}
	}

	// 3. Datetime formats with -0700 and -0700 MST match UTC RFC3339.
	_, wantTime := CanonicalValueV2("2026-06-01T04:00:00Z", storage.LogicalDateTime)
	for _, sample := range []string{
		"2026-06-01 12:00:00 +0800",
		"2026-06-01 12:00:00 +0800 CST",
	} {
		if _, got := CanonicalValueV2(sample, storage.LogicalDateTime); got != wantTime {
			t.Fatalf("datetime %q canonicalized to %q, want %q", sample, got, wantTime)
		}
	}

	// 4. LogicalJSON trailing-token rejection prevents false hash collisions.
	colTypes := map[string]storage.LogicalType{"id": storage.LogicalString, "doc": storage.LogicalJSON}
	hValid := HashProjectedRowV2(map[string]any{"id": "1", "doc": `{"a":1}`}, colTypes)
	hTrailing := HashProjectedRowV2(map[string]any{"id": "1", "doc": `{"a":1} trailing`}, colTypes)
	if hValid == hTrailing {
		t.Fatalf("LogicalJSON with trailing garbage must not hash identically to valid JSON")
	}
}

func TestRound8_CompareBucketsDetectsTargetOnlyBucket(t *testing.T) {
	src := []model.AuditBucket{
		{BucketID: 0, RowCount: 1, Hash: "aaa"},
	}
	dst := []model.AuditBucket{
		{BucketID: 0, RowCount: 1, Hash: "aaa"},
		{BucketID: 7, RowCount: 2, Hash: "bbb", RowHash: map[string]string{"pk-7": "h7"}},
	}
	rep := CompareBuckets("src", "dst", "orders", src, nil, dst, map[string]map[string]any{"pk-7": {"id": "pk-7"}})
	if rep.Consistent || rep.TargetRowCount != 3 || len(rep.ExtraOnTarget) != 1 || rep.ExtraOnTarget[0].PKValue != "pk-7" {
		t.Fatalf("expected target-only non-empty bucket 7 detected, got consistent=%v targetRows=%d extra=%+v", rep.Consistent, rep.TargetRowCount, rep.ExtraOnTarget)
	}
}
