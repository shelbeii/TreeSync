package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

// TestLatencySlidingWindowAndOutlierFilter verifies that:
// 1. Fresh engines report AvgLatencyMS=0, LatencySamples=0 (never faking sub-ms latency).
// 2. Historical catch-up replays (>60s) and negative clock-skew events are excluded from live latency.
// 3. Old high-latency spikes decay completely once 64 newer live events arrive.
func TestLatencySlidingWindowAndOutlierFilter(t *testing.T) {
	eng := &NodeEngine{}

	if avg, cnt := eng.latencySnapshot(); avg != 0 || cnt != 0 {
		t.Fatalf("expected empty latency snapshot (0,0), got (%d,%d)", avg, cnt)
	}

	// Negative clock skew & >60s catch-up / NTP drift outliers must be ignored
	eng.recordLatencySamples([]int64{-5000, -1, 60_001, 163_899, 900_000})
	if avg, cnt := eng.latencySnapshot(); avg != 0 || cnt != 0 {
		t.Fatalf("expected outliers to be filtered out, got (%d,%d)", avg, cnt)
	}

	// Seed 32 slow-ish live samples (4000ms)
	slow := make([]int64, 32)
	for i := range slow {
		slow[i] = 4000
	}
	eng.recordLatencySamples(slow)
	if avg, cnt := eng.latencySnapshot(); avg != 4000 || cnt != 32 {
		t.Fatalf("expected (4000,32), got (%d,%d)", avg, cnt)
	}

	// Push 64 fast live samples (20ms): the 64-slot ring buffer must completely evict old 4000ms spikes!
	fast := make([]int64, latencyWindowSize)
	for i := range fast {
		fast[i] = 20
	}
	eng.recordLatencySamples(fast)
	if avg, cnt := eng.latencySnapshot(); avg != 20 || cnt != latencyWindowSize {
		t.Fatalf("expected sliding window to converge to (20,%d), got (%d,%d)", latencyWindowSize, avg, cnt)
	}

	// Another >60s outlier after steady state must NOT perturb the 20ms steady-state average
	eng.recordLatencySample(163_899)
	if avg, cnt := eng.latencySnapshot(); avg != 20 || cnt != latencyWindowSize {
		t.Fatalf("outlier perturbed steady-state average: got (%d,%d)", avg, cnt)
	}
}

// TestApplyBatchLatencyExcludesHistoricalBacklog verifies end-to-end ApplyBatch telemetry:
// a 3-minute-old backlog event must not poison AvgLatencyMS, while fresh events populate LatencySamples.
func TestApplyBatchLatencyExcludesHistoricalBacklog(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "lat.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.ExecDDL(ctx, `CREATE TABLE orders (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatal(err)
	}

	cfg := setupTestTwoNodeConfig(t, []*rules.SyncRule{{
		ID:               "r1",
		TableName:        "orders",
		Enabled:          true,
		PrimaryKey:       "id",
		ScopeType:        rules.ScopeBroadcast,
		Direction:        rules.DirectionBidirectional,
		ConflictStrategy: rules.ConflictHLCLWW,
	}})

	eng, err := NewNodeEngine(ctx, "group-hq", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// 1. Apply an event created 164 seconds ago (simulating offline backlog catch-up or NTP clock skew)
	oldEvt := model.SyncEvent{
		EventID:      "evt-old-backlog-1",
		OriginNodeID: "branch-a",
		OriginLevel:  1,
		TableName:    "orders",
		Op:           model.OpInsert,
		PKColumn:     "id",
		PKValue:      "O1",
		HLC:          hlc.Timestamp{PhysicalMS: time.Now().Add(-164 * time.Second).UnixMilli(), Logical: 1, NodeID: "branch-a"},
		AfterData:    map[string]any{"id": "O1", "val": "old"},
		CreatedAt:    time.Now().Add(-164 * time.Second),
	}
	if _, err := eng.ApplyBatch(ctx, "branch-a", []model.SyncEvent{oldEvt}); err != nil {
		t.Fatalf("ApplyBatch old event failed: %v", err)
	}
	st := eng.RuntimeStats(ctx)
	if st.AppliedCount != 1 {
		t.Fatalf("expected AppliedCount=1, got %d", st.AppliedCount)
	}
	if st.LatencySamples != 0 || st.AvgLatencyMS != 0 {
		t.Fatalf("expected 164s backlog event to be excluded from live latency, got avg=%d samples=%d", st.AvgLatencyMS, st.LatencySamples)
	}

	// 2. Apply 3 fresh live events (~25ms ago): LatencySamples must become 3 and AvgLatencyMS must be realistic (<1000ms)
	now := time.Now()
	fresh := make([]model.SyncEvent, 3)
	for i := range fresh {
		ts := now.Add(-25 * time.Millisecond)
		fresh[i] = model.SyncEvent{
			EventID:      fmt.Sprintf("evt-fresh-%d", i),
			OriginNodeID: "branch-a",
			OriginLevel:  1,
			TableName:    "orders",
			Op:           model.OpInsert,
			PKColumn:     "id",
			PKValue:      fmt.Sprintf("F%d", i),
			HLC:          hlc.Timestamp{PhysicalMS: ts.UnixMilli(), Logical: uint32(i + 1), NodeID: "branch-a"},
			AfterData:    map[string]any{"id": fmt.Sprintf("F%d", i), "val": "live"},
			CreatedAt:    ts,
		}
	}
	if _, err := eng.ApplyBatch(ctx, "branch-a", fresh); err != nil {
		t.Fatalf("ApplyBatch fresh events failed: %v", err)
	}
	st = eng.RuntimeStats(ctx)
	if st.LatencySamples != 3 {
		t.Fatalf("expected LatencySamples=3, got %d", st.LatencySamples)
	}
	if st.AvgLatencyMS < 10 || st.AvgLatencyMS > 5000 {
		t.Fatalf("expected realistic live AvgLatencyMS (~25ms), got %dms", st.AvgLatencyMS)
	}
}
