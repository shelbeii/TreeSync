package engine

import (
	"context"
	"path/filepath"
	"slices"
	"testing"

	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func TestRound9_BatchFieldMergePreservesBrownfieldRowOnUpdate(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "r9_brownfield_merge.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, `CREATE TABLE users (id TEXT PRIMARY KEY, name TEXT, email TEXT, phone TEXT)`); err != nil {
		t.Fatal(err)
	}
	// Pre-populate brownfield row directly in DB WITHOUT any _sync_row_meta entry.
	if err := db.ExecDDL(ctx, `INSERT INTO users (id, name, email, phone) VALUES ('u1', 'Alice', 'alice@old.com', '13800000001')`); err != nil {
		t.Fatal(err)
	}

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true},
		{ID: "br", Role: "branch", ParentID: "hq", Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules: []*rules.SyncRule{
			{
				ID:               "r-users",
				TableName:        "users",
				PrimaryKey:       "id",
				ScopeType:        rules.ScopeBroadcast,
				Direction:        rules.DirectionBidirectional,
				ConflictStrategy: rules.ConflictFieldMerge,
				Enabled:          true,
			},
		},
	}
	eng, err := NewNodeEngine(ctx, "hq", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// Remote UPDATE modifies ONLY email (ChangedCols=["email"]) with a partial AfterData payload.
	// BatchCapableAdapter must prefetch the brownfield local row on OpUpdate too so name/phone are preserved!
	ts := hlc.NewClock("br").Now()
	resp, err := eng.ApplyBatch(ctx, "br", []model.SyncEvent{
		{
			EventID:      "evt-u1-email",
			TableName:    "users",
			Op:           model.OpUpdate,
			PKColumn:     "id",
			PKValue:      "u1",
			OriginNodeID: "br",
			HLC:          ts,
			ChangedCols:  []string{"email"},
			AfterData: map[string]any{
				"id":    "u1",
				"email": "alice@new.com",
			},
		},
	})
	if err != nil {
		t.Fatalf("ApplyBatch: %v", err)
	}
	if resp.Applied != 1 {
		t.Fatalf("expected Applied=1, got %+v", resp)
	}
	row, err := db.GetRowByPK(ctx, "users", "id", "u1")
	if err != nil || row == nil {
		t.Fatalf("GetRowByPK: row=%v err=%v", row, err)
	}
	if row["email"] != "alice@new.com" {
		t.Fatalf("expected updated email 'alice@new.com', got %v", row["email"])
	}
	if row["name"] != "Alice" || row["phone"] != "13800000001" {
		t.Fatalf("brownfield columns clobbered! expected name=Alice phone=13800000001, got %#v", row)
	}
}

func TestRound9_FieldMergeMultiHopRelayEmitsMergedAfterData(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "r9_relay_merge.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, `CREATE TABLE profiles (id TEXT PRIMARY KEY, email TEXT, phone TEXT)`); err != nil {
		t.Fatal(err)
	}

	g := &topology.GraphTopology{
		Version:            1,
		ControlPlaneNodeID: "a",
		Nodes: map[string]*topology.GraphNode{
			"a": {ID: "a", Name: "A", Online: true, Priority: 10},
			"b": {ID: "b", Name: "B", Online: true, Priority: 20},
			"c": {ID: "c", Name: "C", Online: true, Priority: 30},
		},
		Edges: map[string]*topology.SyncEdge{
			"e_ab": {ID: "e_ab", SourceNodeID: "a", TargetNodeID: "b", Bidirectional: true, Enabled: true, RelayPolicy: topology.RelayAll},
			"e_bc": {ID: "e_bc", SourceNodeID: "b", TargetNodeID: "c", Bidirectional: false, Enabled: true, RelayPolicy: topology.RelayAll},
		},
	}
	if err := g.Recompute(); err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{
		Version: 1,
		Mode:    "graph",
		Graph:   g,
		EdgeBindings: map[string]*rules.EdgeRuleBinding{
			"e_ab": {
				EdgeID: "e_ab",
				TableRules: []*rules.EdgeTableRule{
					{ID: "r1", Enabled: true, SourceTable: "profiles", PrimaryKey: "id", ConflictStrategy: rules.ConflictFieldMerge},
				},
			},
			"e_bc": {
				EdgeID: "e_bc",
				TableRules: []*rules.EdgeTableRule{
					{ID: "r2", Enabled: true, SourceTable: "profiles", PrimaryKey: "id", ConflictStrategy: rules.ConflictFieldMerge},
				},
			},
		},
	}

	engB, err := NewNodeEngine(ctx, "b", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer engB.Close()

	// Seed initial row on B and locally update phone so B holds a newer col stamp for phone.
	if err := db.ExecDDL(ctx, `INSERT INTO profiles (id, email, phone) VALUES ('p1', 'old@x.com', '111')`); err != nil {
		t.Fatal(err)
	}
	if _, err := engB.DrainLocalChanges(ctx, 100, 5); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, `UPDATE profiles SET phone = '222-local' WHERE id = 'p1'`); err != nil {
		t.Fatal(err)
	}
	if _, err := engB.DrainLocalChanges(ctx, 100, 5); err != nil {
		t.Fatal(err)
	}
	seqBefore, _ := db.MaxOutboxSeq(ctx)

	// Remote update from A changes ONLY email with an older phone value ("111").
	// Stamp remoteTS strictly after B's local INSERT/UPDATE physical ms so email wins deterministically
	// regardless of sub-millisecond test speed, while phone (unchanged by A) keeps B's "222-local"!
	bMeta, err := db.GetRowMeta(ctx, "profiles", "p1")
	if err != nil || bMeta == nil {
		t.Fatalf("expected row meta on B: meta=%v err=%v", bMeta, err)
	}
	remoteTS := hlc.Timestamp{PhysicalMS: bMeta.LastHLC.PhysicalMS + 5, Logical: 0, NodeID: "a"}
	resp, err := engB.ApplyBatchForEdge(ctx, "a", "e_ab", []model.SyncEvent{
		{
			EventID:      "evt-a-email",
			TableName:    "profiles",
			Op:           model.OpUpdate,
			PKColumn:     "id",
			PKValue:      "p1",
			OriginNodeID: "a",
			HLC:          remoteTS,
			ChangedCols:  []string{"email"},
			AfterData:    map[string]any{"id": "p1", "email": "new@a.com", "phone": "111"},
		},
	})
	if err != nil || resp.Applied != 1 {
		t.Fatalf("ApplyBatchForEdge: resp=%+v err=%v", resp, err)
	}

	relayed, err := db.FetchOutboxAfter(ctx, seqBefore, 20)
	if err != nil || len(relayed) == 0 {
		t.Fatalf("expected relayed event in B outbox, got len=%d err=%v", len(relayed), err)
	}
	last := relayed[len(relayed)-1]
	if last.AfterData["email"] != "new@a.com" || last.AfterData["phone"] != "222-local" {
		t.Fatalf("relayed AfterData lost FIELD_MERGE result! got %#v", last.AfterData)
	}
}

func TestRound9_ProjectEventForEdgeRepairFilterExitKeepsTargetPKCols(t *testing.T) {
	g := &topology.GraphTopology{
		Version: 1,
		Nodes: map[string]*topology.GraphNode{
			"s": {ID: "s", Name: "S", Online: true},
			"t": {ID: "t", Name: "T", Online: true},
		},
		Edges: map[string]*topology.SyncEdge{
			"e1": {ID: "e1", SourceNodeID: "s", TargetNodeID: "t", Enabled: true, RelayPolicy: topology.RelayAll},
		},
	}
	if err := g.Recompute(); err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{
		Version: 1,
		Mode:    "graph",
		Graph:   g,
		EdgeBindings: map[string]*rules.EdgeRuleBinding{
			"e1": {
				EdgeID: "e1",
				TableRules: []*rules.EdgeTableRule{
					{
						ID:               "r1",
						Enabled:          true,
						SourceTable:      "orders",
						PrimaryKey:       "id",
						TargetPrimaryKey: "tenant_id,item_id",
						ColumnMapping:    map[string]string{"org_id": "tenant_id", "id": "item_id"},
						RowFilters:       []rules.FilterCondition{{Column: "status", Op: "=", Value: "ACTIVE"}},
					},
				},
			},
		},
	}
	eng := &NodeEngine{nodeID: "s"}
	evt := model.SyncEvent{
		EventID:      "rep-1",
		TableName:    "orders",
		Op:           model.OpRepairUpsert,
		PKColumn:     "id",
		PKValue:      "100",
		OriginNodeID: "s",
		AfterData:    map[string]any{"id": "100", "org_id": "ORG-9", "status": "ARCHIVED"},
	}
	proj, ok := eng.ProjectEventForEdge(cfg, "e1", "t", evt)
	if !ok {
		t.Fatalf("expected filter-exit OpRepairUpsert to emit OpRevokeDelete")
	}
	if proj.Op != model.OpRevokeDelete {
		t.Fatalf("expected OpRevokeDelete, got %s", proj.Op)
	}
	wantPK := storage.EncodePKValues([]string{"ORG-9", "100"})
	if proj.PKValue != wantPK {
		t.Fatalf("expected composite target PK %q preserved on revoke, got %q", wantPK, proj.PKValue)
	}
}

func TestRound9_OutboxRingResetsOnTruncationWhenAfterSeqZero(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "r9_ring_trunc.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, `CREATE TABLE t (id TEXT PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true},
		{ID: "br", Role: "branch", ParentID: "hq", Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules: []*rules.SyncRule{
			{ID: "r1", TableName: "t", PrimaryKey: "id", ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, Enabled: true},
		},
	}
	eng, err := NewNodeEngine(ctx, "hq", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	// Populate 4 events into DB & outboxRing (seq 1..4).
	clk := hlc.NewClock("hq")
	for i := 1; i <= 4; i++ {
		e := model.SyncEvent{
			EventID: "old-" + string(rune('0'+i)), TableName: "t", Op: model.OpInsert,
			PKColumn: "id", PKValue: string(rune('0' + i)), OriginNodeID: "hq", HLC: clk.Now(),
		}
		seq, err := db.AppendOutbox(ctx, &e)
		if err != nil {
			t.Fatal(err)
		}
		e.SeqID = seq
		eng.outboxRing.Push(e)
	}
	if eng.outboxRing.MaxSeq() != 4 {
		t.Fatalf("expected ring MaxSeq=4, got %d", eng.outboxRing.MaxSeq())
	}

	// Simulate external DB restore/truncation where _sync_outbox is recreated with seq 1..2 (new EventIDs!).
	if err := db.ExecDDL(ctx, `DELETE FROM _sync_outbox; DELETE FROM sqlite_sequence WHERE name = '_sync_outbox'`); err != nil {
		t.Fatal(err)
	}
	fresh := model.SyncEvent{
		EventID: "fresh-1", TableName: "t", Op: model.OpInsert,
		PKColumn: "id", PKValue: "f1", OriginNodeID: "hq", HLC: clk.Now(),
	}
	if _, err := db.AppendOutbox(ctx, &fresh); err != nil {
		t.Fatal(err)
	}

	// Pull with afterSeq=0 (<= dbMaxSeq=1): ring MUST detect ring.MaxSeq()(4) > dbMaxSeq(1), reset, and return fresh-1!
	resp, err := eng.PullForPeer(ctx, "br", 0, 10)
	if err != nil {
		t.Fatalf("PullForPeer: %v", err)
	}
	if len(resp.Events) != 1 || resp.Events[0].EventID != "fresh-1" {
		t.Fatalf("expected fresh-1 after outbox truncation reset, got %+v", resp.Events)
	}
}

func TestRound9_CompileUnionCaptureRulesKeepsExcludeTables(t *testing.T) {
	g := &topology.GraphTopology{
		Version: 1,
		Nodes: map[string]*topology.GraphNode{
			"a": {ID: "a", Name: "A", Online: true},
			"b": {ID: "b", Name: "B", Online: true},
			"c": {ID: "c", Name: "C", Online: true},
		},
		Edges: map[string]*topology.SyncEdge{
			"e_in":  {ID: "e_in", SourceNodeID: "a", TargetNodeID: "b", Bidirectional: false, Enabled: true},
			"e_out": {ID: "e_out", SourceNodeID: "b", TargetNodeID: "c", Bidirectional: false, Enabled: true},
		},
	}
	if err := g.Recompute(); err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{
		Version: 1,
		Mode:    "graph",
		Graph:   g,
		EdgeBindings: map[string]*rules.EdgeRuleBinding{
			"e_in": {
				EdgeID: "e_in",
				TableRules: []*rules.EdgeTableRule{
					{
						ID:               "wild-in",
						Enabled:          true,
						SourceTable:      "biz_*",
						ConflictStrategy: rules.ConflictFieldMerge,
					},
				},
			},
			"e_out": {
				EdgeID: "e_out",
				TableRules: []*rules.EdgeTableRule{
					{
						ID:               "wild-out",
						Enabled:          true,
						SourceTable:      "*",
						ExcludeTables:    []string{"biz_audit"},
						ConflictStrategy: rules.ConflictHLCLWW,
					},
				},
			},
		},
	}
	compiled := compileUnionCaptureRules("b", cfg, map[string][]*rules.EdgeTableRule{}, map[string][]*rules.EdgeTableRule{})
	var bizRule *rules.SyncRule
	for _, r := range compiled {
		if r.TableName == "biz_*" {
			bizRule = r
		}
	}
	if bizRule == nil {
		t.Fatalf("expected materialized union rule for overlapping wildcard 'biz_*', got %+v", compiled)
	}
	if !slices.Contains(bizRule.ExcludeTables, "biz_audit") {
		t.Fatalf("expected materialized 'biz_*' union rule to preserve ExcludeTables ['biz_audit'], got %v", bizRule.ExcludeTables)
	}
}
