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

func TestGraphAuditRegressions_ConflictResolvers(t *testing.T) {
	tsEarly := hlc.Timestamp{PhysicalMS: 1000, Logical: 1, NodeID: "node-a"}
	tsLate := hlc.Timestamp{PhysicalMS: 2000, Logical: 1, NodeID: "node-b"}

	// 1. TargetWinsResolver MUST preserve pre-existing unmanaged local target rows (localData != nil && localMeta == nil)
	tw := Get(rules.ConflictTargetWins)
	twRes := tw.Resolve(
		map[string]any{"id": "K1", "val": "existing-local"},
		nil,
		IncomingEvent{
			EventID: "e-tw", Op: "INSERT", HLC: tsLate,
			OriginNode: "source", OriginPriority: 100,
			AfterData: map[string]any{"id": "K1", "val": "incoming-remote"},
		},
	)
	if twRes.Action != ActionKeepLocal {
		t.Fatalf("TARGET_WINS must preserve pre-existing unmanaged local row, got %s", twRes.Action)
	}

	// 2. FieldMergeResolver tombstone resurrection preserves ColStamps and propagates WinnerPriority
	fm := Get(rules.ConflictFieldMerge)
	deadMeta := &RowMeta{
		TableName: "items", PKValue: "I1", LastHLC: tsEarly, LastOriginNode: "node-a", LastOriginPriority: 50,
		ColStamps: map[string]ColStamp{
			DeletedMetaSentinel: {HLC: tsEarly, OriginNode: "node-a"},
		},
	}
	resurrectRes := fm.Resolve(
		nil,
		deadMeta,
		IncomingEvent{
			EventID: "e-revive", Op: "INSERT", HLC: tsLate,
			OriginNode: "node-b", OriginPriority: 80,
			AfterData: map[string]any{"id": "I1", "name": "revived"},
		},
	)
	if resurrectRes.Action != ActionApplyRemote {
		t.Fatalf("expected newer remote write to resurrect tombstone, got %s", resurrectRes.Action)
	}
	if len(resurrectRes.UpdatedColStamps) == 0 || resurrectRes.UpdatedColStamps["name"].OriginNode != "node-b" {
		t.Fatalf("expected tombstone resurrection to populate ColStamps, got %+v", resurrectRes.UpdatedColStamps)
	}
	if _, stillDeleted := resurrectRes.UpdatedColStamps[DeletedMetaSentinel]; stillDeleted {
		t.Fatalf("resurrection must clear DeletedMetaSentinel")
	}
	if resurrectRes.WinnerPriority != 80 {
		t.Fatalf("expected WinnerPriority=80 on resurrection, got %d", resurrectRes.WinnerPriority)
	}

	// 3. FieldMergeResolver concurrent merge where remote wins 0 columns MUST return ActionKeepLocal
	liveMeta := &RowMeta{
		TableName: "items", PKValue: "I2", LastHLC: tsLate, LastOriginNode: "node-b", LastOriginPriority: 90,
		ColStamps: map[string]ColStamp{
			"id":   {HLC: tsLate, OriginNode: "node-b"},
			"name": {HLC: tsLate, OriginNode: "node-b"},
		},
	}
	loseRes := fm.Resolve(
		map[string]any{"id": "I2", "name": "newer"},
		liveMeta,
		IncomingEvent{
			EventID: "e-lose", Op: "UPDATE", HLC: tsEarly, BaseHLC: hlc.Timestamp{PhysicalMS: 500, NodeID: "node-a"},
			OriginNode: "node-a", OriginPriority: 50,
			AfterData: map[string]any{"id": "I2", "name": "older"}, ChangedCols: []string{"name"},
		},
	)
	if loseRes.Action != ActionKeepLocal {
		t.Fatalf("expected ActionKeepLocal when remote wins 0 columns in concurrent FieldMerge, got %s", loseRes.Action)
	}

	// 4. HLCLWWResolver propagates WinnerPriority on apply path
	lww := Get(rules.ConflictHLCLWW)
	lwwRes := lww.Resolve(
		map[string]any{"id": "I3", "v": 1},
		&RowMeta{LastHLC: tsEarly, LastOriginNode: "node-a", LastOriginPriority: 40},
		IncomingEvent{
			EventID: "e-lww", Op: "UPDATE", HLC: tsLate,
			OriginNode: "node-b", OriginPriority: 95,
			AfterData: map[string]any{"id": "I3", "v": 2},
		},
	)
	if lwwRes.Action != ActionApplyRemote || lwwRes.WinnerPriority != 95 {
		t.Fatalf("expected HLCLWW apply with WinnerPriority=95, got action=%s prio=%d", lwwRes.Action, lwwRes.WinnerPriority)
	}
}
