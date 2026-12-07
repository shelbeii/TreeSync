package conflict

import (
	"testing"

	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/rules"
)

func TestAllConflictStrategiesDeterministicAndCommutative(t *testing.T) {
	baseTS := hlc.Timestamp{PhysicalMS: 1000, Logical: 0, NodeID: "station-e1"}
	groupTS := hlc.Timestamp{PhysicalMS: 2000, Logical: 0, NodeID: "group-hq"}
	stationTS := hlc.Timestamp{PhysicalMS: 2500, Logical: 0, NodeID: "station-e1"}

	// Group edited status='APPROVED', Station concurrently edited notes='Site Checked'
	groupData := map[string]any{"order_id": "WO-1", "status": "APPROVED", "notes": "init"}
	stationData := map[string]any{"order_id": "WO-1", "status": "OPEN", "notes": "Site Checked"}

	// 1. FIELD_MERGE must be strictly commutative (Group-then-Station == Station-then-Group!)
	fm := Get(rules.ConflictFieldMerge)

	// Path A: Local has Group edit, Remote brings Station edit
	metaGroup := &RowMeta{
		TableName: "biz_work_orders", PKValue: "WO-1",
		LastHLC: groupTS, LastOriginNode: "group-hq", LastOriginLevel: 0,
		ColStamps: map[string]ColStamp{
			"order_id": {HLC: baseTS, OriginNode: "station-e1", OriginLevel: 2},
			"status":   {HLC: groupTS, OriginNode: "group-hq", OriginLevel: 0},
			"notes":    {HLC: baseTS, OriginNode: "station-e1", OriginLevel: 2},
		},
	}
	resA := fm.Resolve(groupData, metaGroup, IncomingEvent{
		EventID: "e-s", Op: "UPDATE", HLC: stationTS, BaseHLC: baseTS,
		OriginNode: "station-e1", OriginLevel: 2, AfterData: stationData, ChangedCols: []string{"notes"},
	})

	// Path B: Local has Station edit, Remote brings Group edit
	metaStation := &RowMeta{
		TableName: "biz_work_orders", PKValue: "WO-1",
		LastHLC: stationTS, LastOriginNode: "station-e1", LastOriginLevel: 2,
		ColStamps: map[string]ColStamp{
			"order_id": {HLC: baseTS, OriginNode: "station-e1", OriginLevel: 2},
			"status":   {HLC: baseTS, OriginNode: "station-e1", OriginLevel: 2},
			"notes":    {HLC: stationTS, OriginNode: "station-e1", OriginLevel: 2},
		},
	}
	resB := fm.Resolve(stationData, metaStation, IncomingEvent{
		EventID: "e-g", Op: "UPDATE", HLC: groupTS, BaseHLC: baseTS,
		OriginNode: "group-hq", OriginLevel: 0, AfterData: groupData, ChangedCols: []string{"status"},
	})

	if resA.FinalData["status"] != "APPROVED" || resA.FinalData["notes"] != "Site Checked" {
		t.Fatalf("FIELD_MERGE Path A failed: %v", resA.FinalData)
	}
	if resB.FinalData["status"] != "APPROVED" || resB.FinalData["notes"] != "Site Checked" {
		t.Fatalf("FIELD_MERGE Path B failed (non-commutative!): %v", resB.FinalData)
	}

	// 2. HIGHER_LEVEL_WINS: Group (L0) beats Station (L2) even though Station has larger HLC (2500 > 2000)!
	hlw := Get(rules.ConflictHigherLevelWins)
	resHLW := hlw.Resolve(stationData, metaStation, IncomingEvent{
		EventID: "e-g", Op: "UPDATE", HLC: groupTS, BaseHLC: baseTS,
		OriginNode: "group-hq", OriginLevel: 0, AfterData: groupData,
	})
	if resHLW.Action != ActionApplyRemote || resHLW.WinnerOrigin != "group-hq" {
		t.Fatalf("HIGHER_LEVEL_WINS expected group-hq to win, got %+v", resHLW)
	}

	// 3. LOWER_LEVEL_WINS: Station (L2) beats Group (L0)
	llw := Get(rules.ConflictLowerLevelWins)
	resLLW := llw.Resolve(groupData, metaGroup, IncomingEvent{
		EventID: "e-s", Op: "UPDATE", HLC: stationTS, BaseHLC: baseTS,
		OriginNode: "station-e1", OriginLevel: 2, AfterData: stationData,
	})
	if resLLW.Action != ActionApplyRemote || resLLW.WinnerOrigin != "station-e1" {
		t.Fatalf("LOWER_LEVEL_WINS expected station-e1 to win, got %+v", resLLW)
	}

	// 4. HLC_LWW: stationTS (2500) beats groupTS (2000)
	lww := Get(rules.ConflictHLCLWW)
	resLWW := lww.Resolve(groupData, metaGroup, IncomingEvent{
		EventID: "e-s", Op: "UPDATE", HLC: stationTS, BaseHLC: baseTS,
		OriginNode: "station-e1", OriginLevel: 2, AfterData: stationData,
	})
	if resLWW.Action != ActionApplyRemote || resLWW.WinnerOrigin != "station-e1" {
		t.Fatalf("HLC_LWW expected higher HLC to win, got %+v", resLWW)
	}

	// 5. MANUAL_REVIEW: must queue without overwriting local
	man := Get(rules.ConflictManualReview)
	resMan := man.Resolve(groupData, metaGroup, IncomingEvent{
		EventID: "e-s", Op: "UPDATE", HLC: stationTS, BaseHLC: baseTS,
		OriginNode: "station-e1", OriginLevel: 2, AfterData: stationData,
	})
	if resMan.Action != ActionQueueManual || !resMan.ConflictDetected {
		t.Fatalf("MANUAL_REVIEW expected ActionQueueManual, got %+v", resMan)
	}
}

func TestFieldMerge_PostMergeSameOriginEditDoesNotClobberMergedColumn(t *testing.T) {
	// Regression test for P0 bug: after Group and Station merge (status="APPROVED" from group-hq, notes="Site" from station-e1),
	// a subsequent edit from station-e1 touching ONLY "title" with an older snapshot of "status" MUST NOT overwrite "status"
	// just because LastOriginNode == incoming.OriginNode ("station-e1")!
	baseTS := hlc.Timestamp{PhysicalMS: 1000, Logical: 0, NodeID: "station-e1"}
	groupTS := hlc.Timestamp{PhysicalMS: 2000, Logical: 0, NodeID: "group-hq"}
	stationTS1 := hlc.Timestamp{PhysicalMS: 2500, Logical: 0, NodeID: "station-e1"}
	stationTS2 := hlc.Timestamp{PhysicalMS: 3000, Logical: 0, NodeID: "station-e1"}

	localMergedRow := map[string]any{"order_id": "WO-1", "status": "APPROVED", "notes": "Site", "title": "Old"}
	localMergedMeta := &RowMeta{
		TableName: "biz_work_orders", PKValue: "WO-1",
		LastHLC: stationTS1, LastOriginNode: "station-e1", LastOriginLevel: 2,
		ColStamps: map[string]ColStamp{
			"order_id": {HLC: baseTS, OriginNode: "station-e1", OriginLevel: 2},
			"status":   {HLC: groupTS, OriginNode: "group-hq", OriginLevel: 0},
			"notes":    {HLC: stationTS1, OriginNode: "station-e1", OriginLevel: 2},
			"title":    {HLC: baseTS, OriginNode: "station-e1", OriginLevel: 2},
		},
	}

	fm := Get(rules.ConflictFieldMerge)
	res := fm.Resolve(localMergedRow, localMergedMeta, IncomingEvent{
		EventID: "e-s2", Op: "UPDATE", HLC: stationTS2, BaseHLC: stationTS1,
		OriginNode: "station-e1", OriginLevel: 2,
		AfterData:   map[string]any{"order_id": "WO-1", "status": "OPEN", "notes": "Site", "title": "Updated Title"},
		ChangedCols: []string{"title"},
	})
	if res.FinalData["status"] != "APPROVED" {
		t.Fatalf("P0 REGRESSION: post-merge same-origin edit clobbered status=%v (want APPROVED)", res.FinalData["status"])
	}
	if res.FinalData["title"] != "Updated Title" {
		t.Fatalf("expected title updated to 'Updated Title', got %v", res.FinalData["title"])
	}

	// Cold metadata (localMeta == nil): untouched columns must be stamped with BaseHLC, NOT incoming.HLC!
	resCold := fm.Resolve(nil, nil, IncomingEvent{
		EventID: "e-cold", Op: "UPDATE", HLC: stationTS2, BaseHLC: baseTS,
		OriginNode: "station-e1", OriginLevel: 2,
		AfterData:   map[string]any{"order_id": "WO-2", "status": "OPEN", "title": "New"},
		ChangedCols: []string{"title"},
	})
	if hlc.Compare(resCold.UpdatedColStamps["title"].HLC, stationTS2) != 0 {
		t.Fatalf("changed column must get incoming.HLC")
	}
	if hlc.Compare(resCold.UpdatedColStamps["status"].HLC, baseTS) != 0 {
		t.Fatalf("untouched column on cold metadata must get BaseHLC (%v), got %v", baseTS, resCold.UpdatedColStamps["status"].HLC)
	}
}
