package conflict

import (
	"testing"

	"github.com/treesync/treesync/internal/hlc"
)

func TestRound10_TargetWinsAndManualReviewProtectReinsertedRowOverStaleTombstone(t *testing.T) {
	t2 := hlc.Timestamp{PhysicalMS: 2000, Logical: 0, NodeID: "src"}
	t3 := hlc.Timestamp{PhysicalMS: 3000, Logical: 0, NodeID: "src"}
	// Pure-sink target received DELETE at t2 (stale tombstone), then locally re-inserted row pk=1.
	localData := map[string]any{"id": "1", "name": "target-reinserted"}
	localMeta := &RowMeta{
		TableName:      "orders",
		PKValue:        "1",
		LastHLC:        t2,
		LastOriginNode: "src",
		ColStamps: map[string]ColStamp{
			DeletedMetaSentinel: {HLC: t2, OriginNode: "src"},
		},
	}
	incoming := IncomingEvent{
		EventID:    "evt-reinsert",
		Op:         "INSERT",
		OriginNode: "src",
		HLC:        t3,
		AfterData:  map[string]any{"id": "1", "name": "source-new"},
	}

	twRes := (&TargetWinsResolver{}).Resolve(localData, localMeta, incoming)
	if twRes.Action != ActionKeepLocal {
		t.Fatalf("TARGET_WINS expected ActionKeepLocal for re-inserted live row over stale tombstone, got %s", twRes.Action)
	}
	if _, stillDel := twRes.UpdatedColStamps[DeletedMetaSentinel]; stillDel {
		t.Fatalf("TARGET_WINS must strip DeletedMetaSentinel from UpdatedColStamps of preserved live row")
	}

	mrRes := (&ManualReviewResolver{}).Resolve(localData, localMeta, incoming)
	if mrRes.Action != ActionQueueManual {
		t.Fatalf("MANUAL_REVIEW expected ActionQueueManual for re-inserted live row over stale tombstone, got %s", mrRes.Action)
	}
	if _, stillDel := mrRes.UpdatedColStamps[DeletedMetaSentinel]; stillDel {
		t.Fatalf("MANUAL_REVIEW must strip DeletedMetaSentinel from UpdatedColStamps of live row")
	}
}

func TestRound10_InferTouchedColumnsNoOpUpdateDoesNotClobberConcurrentEdits(t *testing.T) {
	t1 := hlc.Timestamp{PhysicalMS: 1000, Logical: 0, NodeID: "a"}
	t2 := hlc.Timestamp{PhysicalMS: 2000, Logical: 0, NodeID: "b"}
	t3 := hlc.Timestamp{PhysicalMS: 3000, Logical: 0, NodeID: "a"}

	// No-op UPDATE (e.g. source-only column dropped by IGNORE_EXTRA_COLS): BeforeData == AfterData.
	incoming := IncomingEvent{
		EventID:    "evt-noop",
		Op:         "UPDATE",
		OriginNode: "a",
		HLC:        t3,
		BaseHLC:    t1,
		BeforeData: map[string]any{"id": "1", "notes": "old"},
		AfterData:  map[string]any{"id": "1", "notes": "old"},
	}
	touched := inferTouchedColumns(incoming)
	if len(touched) != 0 {
		t.Fatalf("expected 0 touched columns for no-op UPDATE, got %#v", touched)
	}

	localData := map[string]any{"id": "1", "notes": "edited-by-b"}
	localMeta := &RowMeta{
		TableName:      "items",
		PKValue:        "1",
		LastHLC:        t2,
		LastOriginNode: "b",
		ColStamps: map[string]ColStamp{
			"id":    {HLC: t1, OriginNode: "a"},
			"notes": {HLC: t2, OriginNode: "b"},
		},
	}
	res := (&FieldMergeResolver{}).Resolve(localData, localMeta, incoming)
	if res.Action != ActionKeepLocal {
		t.Fatalf("expected ActionKeepLocal for no-op UPDATE against concurrent edit, got %s (final=%#v)", res.Action, res.FinalData)
	}
	if res.FinalData["notes"] != "edited-by-b" {
		t.Fatalf("no-op UPDATE clobbered concurrent edit: got %#v", res.FinalData)
	}
}

func TestRound10_ParseConflictBoolDoesNotEquateDistinctStrings(t *testing.T) {
	if targetWinsValuesEqual("t", "true") {
		t.Fatalf("distinct VARCHAR strings 't' and 'true' must NOT be treated as equal")
	}
	if targetWinsValuesEqual("f", "0") {
		t.Fatalf("distinct VARCHAR strings 'f' and '0' must NOT be treated as equal")
	}
	if !targetWinsValuesEqual(true, "1") || !targetWinsValuesEqual(int64(0), "false") {
		t.Fatalf("cross-dialect bool/int <-> string equivalence must still hold")
	}
}
