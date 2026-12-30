package engine

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func TestDeepAudit_ManualConflictDeletePreservesRemoteOpAndExecutesDelete(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "node.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.ExecDDL(ctx, `CREATE TABLE biz_audit (id TEXT PRIMARY KEY, amount INTEGER, note TEXT)`); err != nil {
		t.Fatal(err)
	}
	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Name: "HQ", Role: "group", Online: true},
		{ID: "branch", Name: "Branch", Role: "branch", ParentID: "hq", Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules: []*rules.SyncRule{
			{
				ID:               "r-audit",
				TableName:        "biz_audit",
				Enabled:          true,
				PrimaryKey:       "id",
				ScopeType:        rules.ScopeBroadcast,
				Direction:        rules.DirectionBidirectional,
				ConflictStrategy: rules.ConflictManualReview,
			},
		},
	}
	eng, err := NewNodeEngine(ctx, "hq", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// Create local row and capture so _sync_row_meta has local HLC
	if err := db.DirectUpsertRow(ctx, "biz_audit", "id", map[string]any{"id": "A-1", "amount": 100, "note": "local-edit"}); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.CaptureLocalChanges(ctx, 50); err != nil {
		t.Fatal(err)
	}

	// Apply a concurrent remote OpDelete with stale BaseHLC -> should queue MANUAL_REVIEW conflict with RemoteOp=DELETE
	delEvt := model.SyncEvent{
		EventID:       "evt-remote-del-1",
		TableName:     "biz_audit",
		Op:            model.OpDelete,
		PKColumn:      "id",
		PKValue:       "A-1",
		OriginNodeID:  "branch",
		OriginLevel:   1,
		HLC:           hlc.Timestamp{PhysicalMS: eng.Clock().Now().PhysicalMS + 10, Logical: 1, NodeID: "branch"},
		BaseHLC:       hlc.Timestamp{PhysicalMS: 1, Logical: 0, NodeID: "init"},
		BeforeData:    map[string]any{"id": "A-1", "amount": 50, "note": "old"},
		ConfigVersion: 1,
	}
	resp, err := eng.ApplyBatch(ctx, "branch", []model.SyncEvent{delEvt})
	if err != nil {
		t.Fatalf("ApplyBatch: %v", err)
	}
	if resp.ConflictsQueued != 1 {
		t.Fatalf("expected 1 manual conflict queued, got %+v", resp)
	}
	conflicts, err := db.ListConflicts(ctx, "PENDING", 10)
	if err != nil || len(conflicts) != 1 {
		t.Fatalf("expected 1 pending conflict, got len=%d err=%v", len(conflicts), err)
	}
	if conflicts[0].RemoteOp != string(model.OpDelete) {
		t.Fatalf("expected persisted RemoteOp=%q, got %q", model.OpDelete, conflicts[0].RemoteOp)
	}

	// Resolving with ACCEPT_REMOTE must actually DELETE the local row (not fail or upsert empty data!)
	resolvedEvt, err := eng.ResolveManualConflict(ctx, conflicts[0].ConflictID, "ACCEPT_REMOTE", nil)
	if err != nil {
		t.Fatalf("ResolveManualConflict(ACCEPT_REMOTE) on DELETE conflict failed: %v", err)
	}
	if resolvedEvt.Op != model.OpDelete && resolvedEvt.Op != model.OpRevokeDelete {
		t.Fatalf("expected resolution event Op=DELETE or REVOKE_DELETE, got %q", resolvedEvt.Op)
	}
	rowAfter, err := db.GetRowByPK(ctx, "biz_audit", "id", "A-1")
	if err != nil {
		t.Fatalf("GetRowByPK: %v", err)
	}
	if rowAfter != nil {
		t.Fatalf("expected row A-1 to be deleted after ACCEPT_REMOTE on DELETE conflict, still got %+v", rowAfter)
	}
}
