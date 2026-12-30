package hlc

import (
	"math"
	"testing"
	"time"
)

func TestRound3_ParseRejectsNegativePhysicalAndLogicalOverflow(t *testing.T) {
	if _, err := Parse("-000000000000001:000000:n1"); err == nil {
		t.Fatalf("expected Parse to reject negative physical timestamp")
	}
	if _, err := Parse("0001700000000000:1000000:n1"); err == nil {
		t.Fatalf("expected Parse to reject logical > MaxLogical")
	}
	ts, err := Parse("0001700000000000:999999:n1")
	if err != nil {
		t.Fatalf("valid boundary HLC failed Parse: %v", err)
	}
	if ts.PhysicalMS != 1700000000000 || ts.Logical != MaxLogical || ts.NodeID != "n1" {
		t.Fatalf("unexpected parsed timestamp: %+v", ts)
	}
	// String() must also clamp malformed in-memory structs safely.
	malformed := Timestamp{PhysicalMS: -50, Logical: MaxLogical + 500, NodeID: "n1"}
	if got := malformed.String(); got != "0000000000000000:999999:n1" {
		t.Fatalf("expected clamped canonical string, got %q", got)
	}
}

func TestRound3_SetMaxDriftSubMillisecondClampAndOverflowSafeDriftCheck(t *testing.T) {
	clk := NewClock("node-a")
	clk.nowFunc = func() int64 { return 1_700_000_000_000 }

	// Sub-millisecond positive duration MUST clamp up to 1ms instead of truncating to 0 (disabled!)
	clk.SetMaxDrift(500 * time.Microsecond)
	exceeds, _, maxDrift := clk.CheckFutureDrift(Timestamp{PhysicalMS: 1_700_000_000_010, Logical: 0, NodeID: "node-b"})
	if maxDrift != time.Millisecond {
		t.Fatalf("expected sub-ms maxDrift to clamp to 1ms, got %v", maxDrift)
	}
	if !exceeds {
		t.Fatalf("expected 10ms future timestamp to exceed clamped 1ms drift guard")
	}

	// Overflow-safe signed drift check with extreme negative and extreme positive PhysicalMS
	exceedsNeg, driftNeg, _ := clk.CheckFutureDrift(Timestamp{PhysicalMS: math.MinInt64, Logical: 0, NodeID: "node-b"})
	if exceedsNeg {
		t.Fatalf("extreme past timestamp must not report exceeds=true")
	}
	if driftNeg != time.Duration(math.MinInt64) {
		t.Fatalf("expected saturated negative drift, got %v", driftNeg)
	}

	exceedsPos, driftPos, _ := clk.CheckFutureDrift(Timestamp{PhysicalMS: math.MaxInt64, Logical: 0, NodeID: "node-b"})
	if !exceedsPos {
		t.Fatalf("extreme future timestamp must report exceeds=true")
	}
	if driftPos != time.Duration(math.MaxInt64) {
		t.Fatalf("expected saturated positive drift, got %v", driftPos)
	}
}
