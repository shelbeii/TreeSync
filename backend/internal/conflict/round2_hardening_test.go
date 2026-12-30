package conflict

import (
	"testing"

	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/rules"
)

func TestFieldMerge_LosingDeleteRaisesOlderColumnStampsFor3NodeConvergence(t *testing.T) {
	t1 := hlc.Timestamp{PhysicalMS: 1000, Logical: 0, NodeID: "node-a"}
	t2 := hlc.Timestamp{PhysicalMS: 2000, Logical: 0, NodeID: "node-b"}
	t3 := hlc.Timestamp{PhysicalMS: 3000, Logical: 0, NodeID: "node-c"}

	fm := Get(rules.ConflictFieldMerge)

	// Node-C has a live row whose `status` was modified at t3 (newer than delete at t2),
	// while `notes` still sits at t1 (older than delete at t2).
	localRow := map[string]any{"id": "1", "status": "ACTIVE", "notes": "old"}
	localMeta := &RowMeta{
		TableName: "orders", PKValue: "1",
		LastHLC: t3, LastOriginNode: "node-c", LastOriginLevel: 0,
		ColStamps: map[string]ColStamp{
			"id":     {HLC: t1, OriginNode: "node-a"},
			"status": {HLC: t3, OriginNode: "node-c"},
			"notes":  {HLC: t1, OriginNode: "node-a"},
		},
	}

	res := fm.Resolve(localRow, localMeta, IncomingEvent{
		EventID: "del-b", Op: "DELETE", HLC: t2, OriginNode: "node-b",
	})
	if res.Action != ActionKeepLocal {
		t.Fatalf("expected ActionKeepLocal when live row HLC %s > delete HLC %s, got %s", t3, t2, res.Action)
	}
	if hlc.Compare(res.UpdatedColStamps["notes"].HLC, t2) < 0 {
		t.Fatalf("expected older column stamp 'notes' to be raised to at least delete HLC %s, got %s", t2, res.UpdatedColStamps["notes"].HLC)
	}
	if hlc.Compare(res.UpdatedColStamps["status"].HLC, t3) != 0 {
		t.Fatalf("expected newer column stamp 'status' to remain %s, got %s", t3, res.UpdatedColStamps["status"].HLC)
	}
}

func TestTargetWins_CrossDBNormalizedEqualityAndDeleteProtection(t *testing.T) {
	t1 := hlc.Timestamp{PhysicalMS: 1000, Logical: 0, NodeID: "node-a"}
	t2 := hlc.Timestamp{PhysicalMS: 2000, Logical: 0, NodeID: "node-b"}
	tw := Get(rules.ConflictTargetWins)

	localMeta := &RowMeta{
		TableName: "items", PKValue: "1",
		LastHLC: t1, LastOriginNode: "node-a",
	}

	// Cross-DB equivalent representations (bool true vs "1", DECIMAL "12.50" vs 12.5)
	// must NOT be treated as a false local divergence.
	localRow := map[string]any{"id": int64(1), "enabled": true, "price": "12.50"}
	beforeData := map[string]any{"id": "1", "enabled": int64(1), "price": float64(12.5)}
	afterData := map[string]any{"id": "1", "enabled": int64(0), "price": "15.00"}

	resUpd := tw.Resolve(localRow, localMeta, IncomingEvent{
		EventID: "upd-1", Op: "UPDATE", HLC: t2, OriginNode: "node-a",
		BeforeData: beforeData, AfterData: afterData,
	})
	if resUpd.Action != ActionApplyRemote {
		t.Fatalf("expected ActionApplyRemote when local matches BeforeData canonically, got %s (conflict=%v)", resUpd.Action, resUpd.ConflictDetected)
	}

	// If local row was independently modified (price=99.00 != beforeData 12.5),
	// incoming DELETE under TARGET_WINS must preserve local target modifications!
	modifiedLocal := map[string]any{"id": int64(1), "enabled": true, "price": "99.00"}
	resDel := tw.Resolve(modifiedLocal, localMeta, IncomingEvent{
		EventID: "del-1", Op: "DELETE", HLC: t2, OriginNode: "node-a",
		BeforeData: beforeData,
	})
	if resDel.Action != ActionKeepLocal || !resDel.ConflictDetected {
		t.Fatalf("expected ActionKeepLocal+ConflictDetected when TARGET_WINS local row diverged from DELETE BeforeData, got %+v", resDel)
	}
}
