package reconcile

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/storage"
)

func TestRound3_CanonicalValueV2_CrossDBJSONDateScientificAndBitBool(t *testing.T) {
	// 1. JSON: MySQL pretty-formatted JSON vs PostgreSQL JSONB key-reordered compact JSON must hash identically
	t1, v1 := CanonicalValueV2(`{ "b": 1, "a": [ true, 2.0, { "z": "x", "y": 9007199254740993 } ] }`, storage.LogicalJSON)
	t2, v2 := CanonicalValueV2(`{"a":[true,2.0,{"y":9007199254740993,"z":"x"}],"b":1}`, storage.LogicalJSON)
	if t1 != t2 || v1 != v2 {
		t.Fatalf("LogicalJSON canonicalization mismatch: (%c,%q) vs (%c,%q)", t1, v1, t2, v2)
	}

	// 2. Date: Non-UTC midnight time.Time and RFC3339 string must NOT shift backward to previous calendar day
	shanghai := time.FixedZone("CST", 8*3600)
	dateObj := time.Date(2026, 4, 15, 0, 0, 0, 0, shanghai)
	dtTag1, dtVal1 := CanonicalValueV2(dateObj, storage.LogicalDate)
	dtTag2, dtVal2 := CanonicalValueV2("2026-04-15T00:00:00+08:00", storage.LogicalDate)
	dtTag3, dtVal3 := CanonicalValueV2("2026-04-15", storage.LogicalDate)
	if dtVal1 != "2026-04-15" || dtVal2 != "2026-04-15" || dtVal3 != "2026-04-15" || dtTag1 != dtTag2 || dtTag2 != dtTag3 {
		t.Fatalf("LogicalDate shifted calendar day: (%c,%q) (%c,%q) (%c,%q)", dtTag1, dtVal1, dtTag2, dtVal2, dtTag3, dtVal3)
	}

	// 3. Numeric scientific notation: "1e-6" vs "0.000001" vs float64(1e-6) must match
	nt1, nv1 := CanonicalValueV2("1e-6", storage.LogicalFloat)
	nt2, nv2 := CanonicalValueV2("0.0000010", storage.LogicalFloat)
	nt3, nv3 := CanonicalValueV2(float64(0.000001), storage.LogicalFloat)
	if nt1 != nt2 || nt2 != nt3 || nv1 != nv2 || nv2 != nv3 {
		t.Fatalf("scientific float canonicalization mismatch: (%c,%q) (%c,%q) (%c,%q)", nt1, nv1, nt2, nv2, nt3, nv3)
	}

	// 4. Boolean: MySQL BIT(1) raw single byte, int8, uint64, json.Number, and PG bool must all match
	boolInputsTrue := []any{true, int8(1), int16(1), int32(1), int64(1), uint8(1), uint64(1), float64(1), json.Number("1"), []byte{1}, "t", "TRUE"}
	for i, in := range boolInputsTrue {
		bt, bv := CanonicalValueV2(in, storage.LogicalBool)
		if bt != 'B' || bv != "1" {
			t.Fatalf("bool true input[%d] (%T=%v) -> (%c,%q), want ('B','1')", i, in, in, bt, bv)
		}
	}
	boolInputsFalse := []any{false, int8(0), uint8(0), json.Number("0"), []byte{0}, "f", "false"}
	for i, in := range boolInputsFalse {
		bt, bv := CanonicalValueV2(in, storage.LogicalBool)
		if bt != 'B' || bv != "0" {
			t.Fatalf("bool false input[%d] (%T=%v) -> (%c,%q), want ('B','0')", i, in, in, bt, bv)
		}
	}
}
