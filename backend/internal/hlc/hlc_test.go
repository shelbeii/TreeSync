package hlc

import (
	"testing"
)

func TestClockMonotonicAndClockSkew(t *testing.T) {
	// Node A has wall clock +10 minutes ahead of Node B (simulating real NTP drift at edge stations)
	baseMS := int64(1700000000000)
	skewedA := baseMS + 600_000
	normalB := baseMS

	clockA := NewClockWithTimeFunc("station-skewed", func() int64 { return skewedA })
	clockB := NewClockWithTimeFunc("group-hq", func() int64 { return normalB })

	t1 := clockA.Now()
	t2 := clockA.Now()
	if Compare(t1, t2) >= 0 {
		t.Fatalf("expected strictly increasing HLC on same millisecond: %v vs %v", t1, t2)
	}

	// Backward wall clock jump must NEVER decrease HLC
	skewedA -= 300_000
	t3 := clockA.Now()
	if Compare(t2, t3) >= 0 {
		t.Fatalf("expected HLC monotonic after backward wall-clock jump: %v vs %v", t2, t3)
	}

	// Node B receives event from skewed Node A -> B's HLC must causally succeed t3!
	t4 := clockB.Update(t3)
	if Compare(t3, t4) >= 0 {
		t.Fatalf("expected causal ordering t3 < t4 even with -10min clock skew: %v vs %v", t3, t4)
	}

	// String round-trip and lexicographical order must match Compare()
	s3 := t3.String()
	s4 := t4.String()
	if !(s3 < s4) {
		t.Fatalf("expected lexicographical order %q < %q", s3, s4)
	}
	parsed, err := Parse(s4)
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}
	if Compare(parsed, t4) != 0 {
		t.Fatalf("round-trip mismatch: got %+v want %+v", parsed, t4)
	}
}
