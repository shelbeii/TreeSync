package engine

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func TestRetryDLQ_NoDeadlockAndDDLMismatchRejected(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Name: "HQ", Level: 0, Online: true},
		{ID: "b1", Name: "B1", ParentID: "hq", Level: 1, Online: true},
	})
	if err != nil {
		t.Fatalf("NewTopology: %v", err)
	}
	cfg := &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules: []*rules.SyncRule{
			{ID: "r1", TableName: "items", PrimaryKey: "id", ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, Enabled: true, SyncDDL: true},
			{ID: "r-all", TableName: "*", ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, Enabled: true, SyncDDL: true},
		},
	}
	eng := openTestSQLiteEngine(t, dir, "hq", []string{`CREATE TABLE items (id TEXT PRIMARY KEY, val TEXT);`}, cfg)

	// 1. Insert a DLQ record and verify RetryDLQ completes without self-deadlock under concurrency!
	evt := model.SyncEvent{
		EventID:       "evt-retry-deadlock-1",
		TableName:     "items",
		Op:            model.OpInsert,
		PKColumn:      "id",
		PKValue:       "k1",
		OriginNodeID:  "b1",
		HLC:           eng.Clock().Now(),
		AfterData:     map[string]any{"id": "k1", "val": "hello"},
		ConfigVersion: 1,
	}
	dlqID := eng.dlqRecordID(evt.EventID)
	if err := eng.db.SaveDLQ(ctx, model.DLQRecord{
		DLQID:     dlqID,
		EventID:   evt.EventID,
		TableName: evt.TableName,
		PKValue:   evt.PKValue,
		Payload:   evt,
		ErrorMsg:  "simulated transient error",
		Status:    "PENDING",
		CreatedAt: time.Now(),
	}); err != nil {
		t.Fatalf("SaveDLQ: %v", err)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		var wg sync.WaitGroup
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = eng.RetryDLQ(ctx, dlqID)
			}()
		}
		wg.Wait()
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("RetryDLQ deadlocked!")
	}
	row, err := eng.db.GetRowByPK(ctx, "items", "id", "k1")
	if err != nil || row == nil || row["val"] != "hello" {
		t.Fatalf("expected row k1='hello' applied via RetryDLQ, got row=%v err=%v", row, err)
	}

	// 2. DDL event with mismatched remoteSchema.TableName or targeting _sync_* must fail closed.
	badDDL := model.SyncEvent{
		EventID:       "evt-bad-ddl-1",
		TableName:     "items",
		Op:            model.OpDDL,
		PKColumn:      "id",
		PKValue:       "items",
		OriginNodeID:  "b1",
		HLC:           eng.Clock().Now(),
		AfterData: map[string]any{
			"ddl_action": ddlActionCreateTable,
			"schema": &storage.TableSchema{
				TableName:   "other_table",
				Columns:     []storage.ColumnSchema{{Name: "id", LogicalType: storage.LogicalString}},
				PrimaryKeys: []string{"id"},
			},
		},
		ConfigVersion: 1,
	}
	if err := eng.applyDDLEventInternal(ctx, cfg, "b1", badDDL, &model.PushResponse{}, false); err == nil {
		t.Fatal("expected mismatched remoteSchema.TableName DDL to be rejected")
	}

	sysDDL := model.SyncEvent{
		EventID:       "evt-sys-ddl-1",
		TableName:     "_sync_evil",
		Op:            model.OpDDL,
		PKColumn:      "id",
		PKValue:       "_sync_evil",
		OriginNodeID:  "b1",
		HLC:           eng.Clock().Now(),
		AfterData: map[string]any{
			"ddl_action": ddlActionCreateTable,
			"schema": &storage.TableSchema{
				TableName:   "_sync_evil",
				Columns:     []storage.ColumnSchema{{Name: "id", LogicalType: storage.LogicalString}},
				PrimaryKeys: []string{"id"},
			},
		},
		ConfigVersion: 1,
	}
	// Inject a direct rule matching _sync_evil to prove applyDDLEventInternal's reserved-table guard fails closed
	// even if a misconfigured/malicious rule matches a system table name.
	eng.cfgMu.Lock()
	eng.ruleByTable["_sync_evil"] = &rules.SyncRule{ID: "r-evil", TableName: "_sync_evil", PrimaryKey: "id", Enabled: true, SyncDDL: true}
	eng.cfgMu.Unlock()
	if err := eng.applyDDLEventInternal(ctx, cfg, "b1", sysDDL, &model.PushResponse{}, false); err == nil {
		t.Fatal("expected _sync_* system table DDL to be rejected")
	}
}

func TestHotReloadGraphConfig_PreservesReEnabledFromNowEdgeCheckpoints(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	makeCfg := func(ver int64, enabled bool) *model.ClusterConfig {
		g, err := topology.NewGraphTopology(ver,
			[]*topology.GraphNode{
				{ID: "node-a", Name: "A", Online: true},
				{ID: "node-b", Name: "B", Online: true},
				{ID: "node-c", Name: "C", Online: true},
			},
			[]*topology.SyncEdge{
				{ID: "e-ab", SourceNodeID: "node-a", TargetNodeID: "node-b", Bidirectional: false, Enabled: enabled, InitMode: topology.EdgeInitFromNow},
				{ID: "e-ac", SourceNodeID: "node-a", TargetNodeID: "node-c", Bidirectional: false, Enabled: true},
			}, nil, nil)
		if err != nil {
			t.Fatalf("NewGraphTopology: %v", err)
		}
		return &model.ClusterConfig{
			Version: ver,
			Mode:    "graph",
			Graph:   g,
			EdgeBindings: map[string]*rules.EdgeRuleBinding{
				"e-ab": {
					EdgeID:     "e-ab",
					TableRules: []*rules.EdgeTableRule{{ID: "r1", Enabled: true, SourceTable: "items", PrimaryKey: "id"}},
				},
				"e-ac": {
					EdgeID:     "e-ac",
					TableRules: []*rules.EdgeTableRule{{ID: "r2", Enabled: true, SourceTable: "items", PrimaryKey: "id"}},
				},
			},
		}
	}

	eng := openTestSQLiteEngine(t, dir, "node-a", []string{`CREATE TABLE items (id TEXT PRIMARY KEY, val TEXT);`}, makeCfg(1, true))
	// Emit 1 event while enabled and record pull_ack at seq 1
	if err := eng.db.ExecDDL(ctx, `INSERT INTO items(id, val) VALUES ('k1', 'v1')`); err != nil {
		t.Fatalf("insert k1: %v", err)
	}
	if _, err := eng.CaptureLocalChanges(ctx, 100); err != nil {
		t.Fatalf("capture k1: %v", err)
	}
	if !eng.RecordPeerPullAck(ctx, "edge:e-ab:node-b", 1) {
		t.Fatalf("RecordPeerPullAck returned false")
	}

	// Pause edge at v2, insert k2 while paused
	if err := eng.HotReloadConfig(ctx, makeCfg(2, false)); err != nil {
		t.Fatalf("HotReloadConfig pause: %v", err)
	}
	if err := eng.db.ExecDDL(ctx, `INSERT INTO items(id, val) VALUES ('k2', 'v2')`); err != nil {
		t.Fatalf("insert k2: %v", err)
	}
	if _, err := eng.CaptureLocalChanges(ctx, 100); err != nil {
		t.Fatalf("capture k2: %v", err)
	}

	// Re-enable edge at v3: pull_floor MUST NOT advance past seq 1, and k2 written during pause must now drain & deliver!
	if err := eng.HotReloadConfig(ctx, makeCfg(3, true)); err != nil {
		t.Fatalf("HotReloadConfig resume: %v", err)
	}
	if _, err := eng.CaptureLocalChanges(ctx, 100); err != nil {
		t.Fatalf("capture after resume: %v", err)
	}
	floor, err := eng.db.GetCheckpoint(ctx, "edge:e-ab:node-b", "pull_floor")
	if err != nil {
		t.Fatalf("GetCheckpoint pull_floor: %v", err)
	}
	if floor > 1 {
		t.Fatalf("expected re-enabled from_now edge to preserve checkpoint <= 1, got pull_floor=%d", floor)
	}
	resp, err := eng.PullForEdge(ctx, "e-ab", "node-b", 1, 100)
	if err != nil {
		t.Fatalf("PullForEdge: %v", err)
	}
	if len(resp.Events) != 1 || resp.Events[0].PKValue != "k2" {
		t.Fatalf("expected k2 written during pause to still be delivered on resume, got %+v", resp.Events)
	}
}

func TestAuthoritativeRevoke_PreservesSourceHLCAndCheckOutboxReplayDetectsForcePrunedGap(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Name: "HQ", Level: 0, Online: true},
		{ID: "b1", Name: "B1", ParentID: "hq", Level: 1, Online: true},
	})
	if err != nil {
		t.Fatalf("NewTopology: %v", err)
	}
	cfg := &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules: []*rules.SyncRule{
			{ID: "r1", TableName: "items", PrimaryKey: "id", ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, Enabled: true},
		},
	}
	eng := openTestSQLiteEngine(t, dir, "b1", []string{`CREATE TABLE items (id TEXT PRIMARY KEY, val TEXT);`}, cfg)

	// 1. Seed a row with HLC at t=1000, then revoke it with a lower source HLC (t=2000),
	// verifying tombstone LastHLC does NOT jump to b1's current wall clock!
	t1 := hlc.Timestamp{PhysicalMS: 1000, Logical: 0, NodeID: "hq"}
	tRevoke := hlc.Timestamp{PhysicalMS: 2000, Logical: 0, NodeID: "hq"}
	res, err := eng.ApplyBatch(ctx, "hq", []model.SyncEvent{
		{
			EventID: "ins-1", TableName: "items", Op: model.OpInsert, PKColumn: "id", PKValue: "k1",
			OriginNodeID: "hq", HLC: t1, AfterData: map[string]any{"id": "k1", "val": "v1"}, ConfigVersion: 1,
		},
		{
			EventID: "rev-1", TableName: "items", Op: model.OpRevokeDelete, PKColumn: "id", PKValue: "k1",
			OriginNodeID: "hq", HLC: tRevoke, TargetNodes: []string{"b1"}, ConfigVersion: 1,
		},
	})
	if err != nil || res.Applied != 2 {
		t.Fatalf("ApplyBatch: res=%+v err=%v", res, err)
	}
	meta, err := eng.db.GetRowMeta(ctx, "items", "k1")
	if err != nil || meta == nil {
		t.Fatalf("GetRowMeta: meta=%v err=%v", meta, err)
	}
	if hlc.Compare(meta.LastHLC, tRevoke) != 0 {
		t.Fatalf("expected authoritative REVOKE_DELETE to keep source HLC %s (not receiver clock), got %s", tRevoke, meta.LastHLC)
	}

	// 2. CheckOutboxReplay must still report OUTBOX_FORCE_PRUNED even when peer ack > afterSeq!
	if !eng.RecordPeerPullAck(ctx, "hq", 10) {
		t.Fatalf("RecordPeerPullAck returned false")
	}
	if err := eng.RecordHistoryGap(ctx, model.HistoryGapRecord{
		GapID:             "gap-force-1",
		NodeID:            "b1",
		PeerID:            "hq",
		Kind:              model.GapKindOutboxForcePruned,
		RemovedFromSeq:    11,
		RemovedThroughSeq: 20,
		ExpectedPos:       "11",
		ActualPos:         "20",
		Status:            model.GapStatusOpen,
	}); err != nil {
		t.Fatalf("RecordHistoryGap: %v", err)
	}
	replayGap, replayErr := eng.CheckOutboxReplay(ctx, "hq", 5)
	if replayErr != nil {
		t.Fatalf("CheckOutboxReplay err: %v", replayErr)
	}
	if replayGap == nil || replayGap.PrunedThroughSeq != 20 {
		t.Fatalf("expected CheckOutboxReplay to report OUTBOX_FORCE_PRUNED gap through seq 20 when ack(10) > afterSeq(5), got %+v", replayGap)
	}
}

func TestCaptureLocalUpdate_MergesLiveUntouchedColsAfterConcurrentRemoteMerge(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "dc-bj", Name: "Beijing", Level: 0, Online: true},
		{ID: "dc-sz", Name: "Shenzhen", ParentID: "dc-bj", Level: 1, Online: true},
	})
	if err != nil {
		t.Fatalf("NewTopology: %v", err)
	}
	cfg := &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules: []*rules.SyncRule{
			{
				ID: "r-orders", TableName: "orders", PrimaryKey: "id",
				ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional,
				ConflictStrategy: rules.ConflictFieldMerge, Enabled: true,
			},
		},
	}
	eng := openTestSQLiteEngine(t, dir, "dc-bj", []string{`CREATE TABLE orders (id TEXT PRIMARY KEY, amount REAL, notes TEXT);`}, cfg)

	// 1. Seed initial row and capture it.
	if err := eng.db.ExecDDL(ctx, `INSERT INTO orders(id, amount, notes) VALUES ('o1', 1888.5, 'init')`); err != nil {
		t.Fatalf("insert o1: %v", err)
	}
	if _, err := eng.CaptureLocalChanges(ctx, 50); err != nil {
		t.Fatalf("capture initial insert: %v", err)
	}

	// 2. Apply remote FIELD_MERGE update from dc-sz updating amount=3333.25 on dc-bj first.
	//    Live row on dc-bj is now {amount: 3333.25, notes: 'bj-note'} (simulating local SQL committed
	//    notes='bj-note' while amount was 1888.5, remote merge wrote amount=3333.25, and async MySQL
	//    Binlog delivers the earlier local UPDATE raw capture slightly afterwards).
	tRemote := eng.Clock().Now()
	if res, err := eng.ApplyBatch(ctx, "dc-sz", []model.SyncEvent{{
		EventID:       "evt-sz-amount",
		TableName:     "orders",
		Op:            model.OpUpdate,
		PKColumn:      "id",
		PKValue:       "o1",
		OriginNodeID:  "dc-sz",
		OriginLevel:   1,
		HLC:           tRemote,
		BeforeData:    map[string]any{"id": "o1", "amount": 1888.5, "notes": "init"},
		AfterData:     map[string]any{"id": "o1", "amount": 3333.25, "notes": "bj-note"},
		ChangedCols:   []string{"amount"},
		ConfigVersion: 1,
	}}); err != nil || res.Applied != 1 {
		t.Fatalf("ApplyBatch remote amount: res=%+v err=%v", res, err)
	}

	// 3. Enqueue the delayed raw capture (pre-merge snapshot still showing amount=1888.5, ChangedCols=["notes"]).
	if err := eng.db.ExecDDL(ctx, `INSERT INTO _sync_raw_capture(table_name, op, pk_value, before_json, after_json)
		VALUES ('orders', 'UPDATE', 'o1', '{"id":"o1","amount":1888.5,"notes":"init"}', '{"id":"o1","amount":1888.5,"notes":"bj-note"}')`); err != nil {
		t.Fatalf("inject delayed raw capture: %v", err)
	}

	// 4. Now local capture drains the delayed local UPDATE.
	//    The emitted outbox event MUST preserve ChangedCols=["notes"] AND carry live untouched amount=3333.25!
	emitted, err := eng.CaptureLocalChanges(ctx, 50)
	if err != nil || emitted != 1 {
		t.Fatalf("CaptureLocalChanges delayed local update: emitted=%d err=%v", emitted, err)
	}
	evts, err := eng.db.FetchOutboxAfter(ctx, 0, 20)
	if err != nil || len(evts) == 0 {
		t.Fatalf("FetchOutboxAfter: len=%d err=%v", len(evts), err)
	}
	last := evts[len(evts)-1]
	if last.OriginNodeID != "dc-bj" {
		t.Fatalf("expected last outbox event origin=dc-bj, got %q", last.OriginNodeID)
	}
	if last.AfterData["notes"] != "bj-note" {
		t.Fatalf("expected notes='bj-note', got %v", last.AfterData["notes"])
	}
	if amt, ok := last.AfterData["amount"].(float64); !ok || amt != 3333.25 {
		t.Fatalf("expected delayed local UPDATE outbox AfterData to preserve live untouched amount=3333.25 (not stale 1888.5), got %#v", last.AfterData["amount"])
	}
}
