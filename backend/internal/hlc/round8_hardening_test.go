package hlc

import (
	"math"
	"strings"
	"testing"
)

func TestRound8_MaxPhysicalMSClampingAndNoWraparound(t *testing.T) {
	// Parse must reject physical timestamps exceeding 16-digit MaxPhysicalMS.
	if _, err := Parse("10000000000000000:000000:node-a"); err == nil {
		t.Fatalf("expected Parse to reject 17-digit physical timestamp")
	}

	// String must clamp PhysicalMS > MaxPhysicalMS to 16 digits.
	huge := Timestamp{PhysicalMS: math.MaxInt64, Logical: MaxLogical, NodeID: "node-a"}
	s := huge.String()
	parts := strings.SplitN(s, ":", 3)
	if len(parts) != 3 || len(parts[0]) != 16 {
		t.Fatalf("expected 16-digit physical component, got %q", s)
	}

	// Clock restored at MaxPhysicalMS + MaxLogical must NOT overflow int64 or wrap negative!
	clk := NewClock("node-a")
	clk.Restore(Timestamp{PhysicalMS: MaxPhysicalMS, Logical: MaxLogical, NodeID: "node-a"})
	next := clk.Now()
	if next.PhysicalMS < 0 || next.PhysicalMS > MaxPhysicalMS {
		t.Fatalf("Next/Now overflowed MaxPhysicalMS: %+v", next)
	}
	if _, err := Parse(next.String()); err != nil {
		t.Fatalf("clamped timestamp failed Parse round-trip: %v", err)
	}
}
