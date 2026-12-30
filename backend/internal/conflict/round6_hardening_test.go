package conflict

import (
	"testing"

	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/rules"
)

func TestRound6_ManualReviewProtectsBrownfieldAndPureSinkEdits(t *testing.T) {
	resolver := Get(rules.ConflictManualReview)

	// 1. Unmanaged brownfield local row (localData != nil && localMeta == nil)
	res1 := resolver.Resolve(
		map[string]any{"id": 1, "name": "local-brownfield"},
		nil,
		IncomingEvent{
			EventID:    "e-brown",
			Op:         "INSERT",
			HLC:        hlc.Timestamp{PhysicalMS: 1000, NodeID: "node-a"},
			OriginNode: "node-a",
			AfterData:  map[string]any{"id": 1, "name": "remote-val"},
		},
	)
	if res1.Action != ActionQueueManual || !res1.ConflictDetected {
		t.Fatalf("expected MANUAL_REVIEW to protect brownfield local row, got %+v", res1)
	}

	// 2. Pure-sink local target deletion vs remote UPDATE
	meta := &RowMeta{
		TableName:      "orders",
		PKValue:        "1",
		LastHLC:        hlc.Timestamp{PhysicalMS: 1000, NodeID: "node-a"},
		LastOriginNode: "node-a",
	}
	res2 := resolver.Resolve(nil, meta, IncomingEvent{
		EventID:    "e-upd",
		Op:         "UPDATE",
		HLC:        hlc.Timestamp{PhysicalMS: 2000, NodeID: "node-a"},
		BaseHLC:    meta.LastHLC,
		OriginNode: "node-a",
		BeforeData: map[string]any{"id": 1, "status": "OLD"},
		AfterData:  map[string]any{"id": 1, "status": "NEW"},
	})
	if res2.Action != ActionQueueManual || !res2.ConflictDetected {
		t.Fatalf("expected MANUAL_REVIEW to queue remote UPDATE against locally deleted target row, got %+v", res2)
	}

	// 3. Pure-sink uncaptured local edit detected via BeforeData divergence
	res3 := resolver.Resolve(
		map[string]any{"id": 1, "status": "LOCAL_MANUAL_EDIT"},
		meta,
		IncomingEvent{
			EventID:    "e-upd2",
			Op:         "UPDATE",
			HLC:        hlc.Timestamp{PhysicalMS: 2000, NodeID: "node-a"},
			BaseHLC:    meta.LastHLC,
			OriginNode: "node-a",
			BeforeData: map[string]any{"id": 1, "status": "OLD"},
			AfterData:  map[string]any{"id": 1, "status": "NEW"},
		},
	)
	if res3.Action != ActionQueueManual || !res3.ConflictDetected {
		t.Fatalf("expected MANUAL_REVIEW to detect uncaptured pure-sink local edit via BeforeData, got %+v", res3)
	}
}

func TestRound6_FieldMergeWarmRowInfersChangedColsFromBeforeData(t *testing.T) {
	fm := Get(rules.ConflictFieldMerge)
	baseHLC := hlc.Timestamp{PhysicalMS: 1000, NodeID: "node-a"}
	localMeta := &RowMeta{
		TableName:      "orders",
		PKValue:        "1",
		LastHLC:        hlc.Timestamp{PhysicalMS: 1500, NodeID: "node-b"},
		LastOriginNode: "node-b",
		ColStamps: map[string]ColStamp{
			"id":     {HLC: baseHLC, OriginNode: "node-a"},
			"status": {HLC: baseHLC, OriginNode: "node-a"},
			"note":   {HLC: hlc.Timestamp{PhysicalMS: 1500, NodeID: "node-b"}, OriginNode: "node-b"},
		},
	}
	localData := map[string]any{"id": 1, "status": "OPEN", "note": "edited-by-b"}

	// Incoming UPDATE from node-a at higher HLC (2000) with EMPTY ChangedCols,
	// having only modified "status" (note is unchanged in BeforeData vs AfterData).
	res := fm.Resolve(localData, localMeta, IncomingEvent{
		EventID:    "e-fm",
		Op:         "UPDATE",
		HLC:        hlc.Timestamp{PhysicalMS: 2000, NodeID: "node-a"},
		BaseHLC:    baseHLC,
		OriginNode: "node-a",
		BeforeData: map[string]any{"id": 1, "status": "OPEN", "note": "initial"},
		AfterData:  map[string]any{"id": 1, "status": "PAID", "note": "initial"},
		// ChangedCols intentionally empty!
	})
	if res.FinalData["status"] != "PAID" {
		t.Fatalf("expected status=PAID, got %v", res.FinalData["status"])
	}
	if res.FinalData["note"] != "edited-by-b" {
		t.Fatalf("CRDT split-brain: warm FIELD_MERGE clobbered untouched column 'note' -> %v", res.FinalData["note"])
	}

	// Brownfield UPDATE (localMeta == nil, localData != nil) must also preserve untouched columns
	resBrown := fm.Resolve(
		map[string]any{"id": 2, "status": "OPEN", "local_only_val": "keep-me"},
		nil,
		IncomingEvent{
			EventID:     "e-fm-brown",
			Op:          "UPDATE",
			HLC:         hlc.Timestamp{PhysicalMS: 2000, NodeID: "node-a"},
			OriginNode:  "node-a",
			BeforeData:  map[string]any{"id": 2, "status": "OPEN", "local_only_val": "old"},
			AfterData:   map[string]any{"id": 2, "status": "SHIPPED", "local_only_val": "old"},
			ChangedCols: []string{"status"},
		},
	)
	if resBrown.FinalData["status"] != "SHIPPED" || resBrown.FinalData["local_only_val"] != "keep-me" {
		t.Fatalf("expected brownfield FIELD_MERGE UPDATE to preserve untouched local column, got %+v", resBrown.FinalData)
	}
}

func TestRound6_CanonicalConflictJSONRejectsTrailingGarbage(t *testing.T) {
	if targetWinsValuesEqual(`{"a":1}`, `{"a":1} trailing-garbage`) {
		t.Fatal("canonicalConflictJSON must reject trailing non-JSON garbage")
	}
	if !targetWinsValuesEqual(`{"b":2,"a":1}`, `{"a":1, "b":2}`) {
		t.Fatal("valid equivalent JSON objects should compare equal")
	}
}
