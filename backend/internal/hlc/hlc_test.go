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

func TestClockFutureDriftClampAndLogicalCarryOver(t *testing.T) {
	baseMS := int64(1700000000000)
	c := NewClockWithTimeFunc("node-a", func() int64 { return baseMS })

	// 1. Year-2099 poisoned remote timestamp must be clamped within DefaultMaxDriftMS
	poisoned := Timestamp{PhysicalMS: baseMS + 10*365*24*3600*1000, Logical: 0, NodeID: "bad-node"}
	updated := c.Update(poisoned)
	if updated.PhysicalMS > baseMS+DefaultMaxDriftMS+1 {
		t.Fatalf("HLC failed to clamp future-clock poisoning: got PhysicalMS=%d, max allowed=%d", updated.PhysicalMS, baseMS+DefaultMaxDriftMS)
	}

	// 2. Logical carry-over at MaxLogical preserves strict %06d lexicographical monotonicity!
	c2 := NewClockWithTimeFunc("node-b", func() int64 { return baseMS })
	c2.last = Timestamp{PhysicalMS: baseMS, Logical: MaxLogical, NodeID: "node-b"}
	prev := c2.last
	next := c2.Now()
	if next.PhysicalMS != baseMS+1 || next.Logical != 0 {
		t.Fatalf("expected carry-over to (PhysicalMS=%d, Logical=0), got %+v", baseMS+1, next)
	}
	if !(prev.String() < next.String()) {
		t.Fatalf("lexicographical monotonicity broken on carry-over: %q vs %q", prev.String(), next.String())
	}
}
