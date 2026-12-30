package conflict

import (
	"testing"

	"github.com/treesync/treesync/internal/hlc"
)

func TestRound5_TargetWinsCrossDBTimestampAndJSONEquivalence(t *testing.T) {
	r := &TargetWinsResolver{}
	meta := &RowMeta{
		TableName:      "events",
		PKValue:        "1",
		LastHLC:        hlc.Timestamp{PhysicalMS: 1000, Logical: 1, NodeID: "src"},
		LastOriginNode: "src",
	}
	// Pure-sink PostgreSQL target row has TIMESTAMPTZ RFC3339, JSONB formatted with spaces/key order, and bool true;
	// incoming MySQL source BeforeData has MySQL DATETIME string, compact JSON with different key order, and int 1.
	localRow := map[string]any{
		"id":         "1",
		"created_at": "2026-01-01T12:00:00Z",
		"payload":    `{"a": 1, "b": "x"}`,
		"active":     true,
		"title":      "v1",
	}
	incoming := IncomingEvent{
		Op:         "UPDATE",
		OriginNode: "src",
		HLC:        hlc.Timestamp{PhysicalMS: 2000, Logical: 1, NodeID: "src"},
		BaseHLC:    meta.LastHLC,
		BeforeData: map[string]any{
			"id":         "1",
			"created_at": "2026-01-01 12:00:00",
			"payload":    `{"b":"x","a":1}`,
			"active":     int64(1),
			"title":      "v1",
		},
		AfterData: map[string]any{
			"id":         "1",
			"created_at": "2026-01-01 12:00:00",
			"payload":    `{"b":"x","a":1}`,
			"active":     int64(1),
			"title":      "v2",
		},
	}

	res := r.Resolve(localRow, meta, incoming)
	if res.Action != ActionApplyRemote {
		t.Fatalf("expected normal cross-DB source update to apply cleanly under TARGET_WINS, got action=%s summary=%s", res.Action, res.Summary)
	}
}

func TestRound5_TargetWinsPreservesPureSinkLocalDelete(t *testing.T) {
	r := &TargetWinsResolver{}
	// Live meta (not tombstoned), but live target row was deleted locally on pure sink -> localData == nil!
	meta := &RowMeta{
		TableName:      "orders",
		PKValue:        "k1",
		LastHLC:        hlc.Timestamp{PhysicalMS: 1000, Logical: 1, NodeID: "src"},
		LastOriginNode: "src",
	}
	incoming := IncomingEvent{
		Op:         "UPDATE",
		OriginNode: "src",
		HLC:        hlc.Timestamp{PhysicalMS: 2000, Logical: 1, NodeID: "src"},
		BaseHLC:    meta.LastHLC,
		AfterData:  map[string]any{"id": "k1", "val": "resurrected"},
	}
	res := r.Resolve(nil, meta, incoming)
	if res.Action != ActionKeepLocal {
		t.Fatalf("expected TARGET_WINS to preserve pure-sink local deletion instead of resurrecting, got %s (%s)", res.Action, res.Summary)
	}
}

func TestRound5_FieldMergeInfersChangedColsFromBeforeData(t *testing.T) {
	baseTS := hlc.Timestamp{PhysicalMS: 1000, Logical: 1, NodeID: "hq"}
	updTS := hlc.Timestamp{PhysicalMS: 2000, Logical: 1, NodeID: "node-a"}
	stamps := buildIncomingColStamps(IncomingEvent{
		Op:         "UPDATE",
		OriginNode: "node-a",
		HLC:        updTS,
		BaseHLC:    baseTS,
		BeforeData: map[string]any{"id": "1", "a": "old-a", "b": "same-b"},
		AfterData:  map[string]any{"id": "1", "a": "new-a", "b": "same-b"},
		// ChangedCols intentionally empty!
	})
	if hlc.Compare(stamps["a"].HLC, updTS) != 0 {
		t.Fatalf("changed col 'a' should be stamped with updTS, got %v", stamps["a"].HLC)
	}
	if hlc.Compare(stamps["b"].HLC, baseTS) != 0 {
		t.Fatalf("untouched col 'b' should stay at baseTS, got %v", stamps["b"].HLC)
	}
}
