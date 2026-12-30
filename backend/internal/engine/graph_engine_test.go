package engine

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func openTestSQLiteEngine(t *testing.T, dir, nodeID string, ddls []string, cfg *model.ClusterConfig) *NodeEngine {
	t.Helper()
	db, err := storage.OpenAdapter("sqlite", filepath.Join(dir, nodeID+".db"))
	if err != nil {
		t.Fatalf("open sqlite %s: %v", nodeID, err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
	for _, ddl := range ddls {
		if err := db.ExecDDL(ctx, ddl); err != nil {
			t.Fatalf("exec ddl on %s: %v", nodeID, err)
		}
	}
	eng, err := NewNodeEngine(ctx, nodeID, db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("NewNodeEngine %s: %v", nodeID, err)
	}
	t.Cleanup(func() { _ = eng.Close() })
	return eng
}

func TestGraphEngineFanOutTransformAndFilterExitRevoke(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	srcDDL := []string{`CREATE TABLE orders (id TEXT PRIMARY KEY, status TEXT, phone TEXT, secret_cost REAL, title TEXT);`}
	tgtCDDL := []string{`CREATE TABLE ods_orders (id TEXT PRIMARY KEY, status TEXT, phone TEXT, order_title TEXT, _src_node TEXT);`}

	g, err := topology.NewGraphTopology(1,
		[]*topology.GraphNode{
			{ID: "node-a", Name: "A", Priority: 100, Online: true},
			{ID: "node-b", Name: "B", Priority: 80, Online: true},
			{ID: "node-c", Name: "C", Priority: 50, Online: true},
		},
		[]*topology.SyncEdge{
			{ID: "e-ab", SourceNodeID: "node-a", TargetNodeID: "node-b", Bidirectional: true, Enabled: true, RelayPolicy: topology.RelayAll},
			{ID: "e-ac", SourceNodeID: "node-a", TargetNodeID: "node-c", Bidirectional: false, Enabled: true, RelayPolicy: topology.RelayLocalOnly},
		}, nil, nil)
	if err != nil {
		t.Fatalf("NewGraphTopology: %v", err)
	}

	cfg := &model.ClusterConfig{
		Version: 1,
		Mode:    "graph",
		Graph:   g,
		EdgeBindings: map[string]*rules.EdgeRuleBinding{
			"e-ab": {
				EdgeID: "e-ab",
				TableRules: []*rules.EdgeTableRule{
					{ID: "r-ab", Enabled: true, SourceTable: "orders", PrimaryKey: "id", ConflictStrategy: rules.ConflictFieldMerge},
				},
			},
			"e-ac": {
				EdgeID: "e-ac",
				TableRules: []*rules.EdgeTableRule{
					{
						ID:             "r-ac",
						Enabled:        true,
						SourceTable:    "orders",
						TargetTable:    "ods_orders",
						PrimaryKey:     "id",
						ExcludeColumns: []string{"secret_cost"},
						ColumnMapping:  map[string]string{"title": "order_title"},
						ColumnTransforms: []rules.ColumnTransform{
							{Column: "phone", Type: rules.TransformMaskPhone},
							{Column: "_src_node", Type: rules.TransformSourceNodeTag},
						},
						RowFilters:       []rules.FilterCondition{{Column: "status", Op: "=", Value: "PAID"}},
						ConflictStrategy: rules.ConflictSourceWins,
					},
				},
			},
		},
	}

	engA := openTestSQLiteEngine(t, dir, "node-a", srcDDL, cfg)
	engB := openTestSQLiteEngine(t, dir, "node-b", srcDDL, cfg)
	engC := openTestSQLiteEngine(t, dir, "node-c", tgtCDDL, cfg)

	// Insert 1 PAID row and 1 DRAFT row on A
	if err := engA.DB().DirectUpsertRow(ctx, "orders", "id", map[string]any{
		"id": "O1", "status": "PAID", "phone": "13812345678", "secret_cost": 42.5, "title": "Paid Order",
	}); err != nil {
		t.Fatalf("insert O1: %v", err)
	}
	if err := engA.DB().DirectUpsertRow(ctx, "orders", "id", map[string]any{
		"id": "O2", "status": "DRAFT", "phone": "13900001111", "secret_cost": 10.0, "title": "Draft Order",
	}); err != nil {
		t.Fatalf("insert O2: %v", err)
	}

	// Pull for e-ab -> B should get BOTH O1 and O2 verbatim (full columns, unmasked)
	pullB, err := engA.PullForEdge(ctx, "e-ab", "node-b", 0, 100)
	if err != nil {
		t.Fatalf("PullForEdge e-ab: %v", err)
	}
	if len(pullB.Events) != 2 {
		t.Fatalf("expected 2 events for e-ab, got %d", len(pullB.Events))
	}
	if _, err := engB.ApplyBatchForEdge(ctx, "node-a", "e-ab", pullB.Events); err != nil {
		t.Fatalf("ApplyBatchForEdge B: %v", err)
	}
	rowB, _ := engB.DB().GetRowByPK(ctx, "orders", "id", "O1")
	if rowB["phone"] != "13812345678" || rowB["secret_cost"] != 42.5 {
		t.Fatalf("node-b expected lossless copy, got %+v", rowB)
	}

	// Pull for e-ac -> C should ONLY get O1, renamed to ods_orders, phone masked, secret_cost stripped, _src_node injected!
	pullC, err := engA.PullForEdge(ctx, "e-ac", "node-c", 0, 100)
	if err != nil {
		t.Fatalf("PullForEdge e-ac: %v", err)
	}
	if len(pullC.Events) != 1 || pullC.Events[0].TableName != "ods_orders" {
		t.Fatalf("expected 1 renamed event for e-ac, got %+v", pullC.Events)
	}
	if _, err := engC.ApplyBatchForEdge(ctx, "node-a", "e-ac", pullC.Events); err != nil {
		t.Fatalf("ApplyBatchForEdge C: %v", err)
	}
	rowC, _ := engC.DB().GetRowByPK(ctx, "ods_orders", "id", "O1")
	if rowC == nil || rowC["phone"] != "138****5678" || rowC["order_title"] != "Paid Order" || rowC["_src_node"] != "node-a" {
		t.Fatalf("node-c unexpected transformed row: %+v", rowC)
	}
	if rowC2, _ := engC.DB().GetRowByPK(ctx, "ods_orders", "id", "O2"); rowC2 != nil {
		t.Fatalf("DRAFT row O2 should have been filtered on e-ac, got %+v", rowC2)
	}

	// Update O1 on A from PAID -> CANCELLED -> edge e-ac MUST synthesize REVOKE_DELETE removing O1 from C while B gets UPDATED!
	if err := engA.DB().DirectUpsertRow(ctx, "orders", "id", map[string]any{
		"id": "O1", "status": "CANCELLED", "phone": "13812345678", "secret_cost": 42.5, "title": "Paid Order",
	}); err != nil {
		t.Fatalf("update O1: %v", err)
	}
	pullC2, err := engA.PullForEdge(ctx, "e-ac", "node-c", pullC.LastSeqID, 100)
	if err != nil {
		t.Fatalf("PullForEdge e-ac #2: %v", err)
	}
	if len(pullC2.Events) != 1 || pullC2.Events[0].Op != model.OpRevokeDelete {
		t.Fatalf("expected synthesized REVOKE_DELETE on filter exit, got %+v", pullC2.Events)
	}
	if _, err := engC.ApplyBatchForEdge(ctx, "node-a", "e-ac", pullC2.Events); err != nil {
		t.Fatalf("ApplyBatchForEdge C revoke: %v", err)
	}
	if gone, _ := engC.DB().GetRowByPK(ctx, "ods_orders", "id", "O1"); gone != nil {
		t.Fatalf("O1 should be deleted on C after exiting edge filter, got %+v", gone)
	}
}

func TestGraphEngineThreeHopCycleNoLoopStormAndFieldMerge(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	ddl := []string{`CREATE TABLE items (id TEXT PRIMARY KEY, name TEXT, notes TEXT);`}

	g, err := topology.NewGraphTopology(1,
		[]*topology.GraphNode{
			{ID: "a", Name: "A", Priority: 30, Online: true},
			{ID: "b", Name: "B", Priority: 20, Online: true},
			{ID: "c", Name: "C", Priority: 10, Online: true},
		},
		[]*topology.SyncEdge{
			{ID: "e-ab", SourceNodeID: "a", TargetNodeID: "b", Enabled: true, RelayPolicy: topology.RelayAll},
			{ID: "e-bc", SourceNodeID: "b", TargetNodeID: "c", Enabled: true, RelayPolicy: topology.RelayAll},
			{ID: "e-ca", SourceNodeID: "c", TargetNodeID: "a", Enabled: true, RelayPolicy: topology.RelayAll},
		}, nil, nil)
	if err != nil {
		t.Fatalf("NewGraphTopology: %v", err)
	}
	tpl := &rules.RuleTemplate{
		ID: "tpl-merge",
		TableRules: []*rules.EdgeTableRule{
			{ID: "r1", Enabled: true, SourceTable: "items", PrimaryKey: "id", ConflictStrategy: rules.ConflictFieldMerge},
		},
	}
	cfg := &model.ClusterConfig{
		Version:       1,
		Mode:          "graph",
		Graph:         g,
		RuleTemplates: []*rules.RuleTemplate{tpl},
		EdgeBindings: map[string]*rules.EdgeRuleBinding{
			"e-ab": {EdgeID: "e-ab", TemplateID: "tpl-merge"},
			"e-bc": {EdgeID: "e-bc", TemplateID: "tpl-merge"},
			"e-ca": {EdgeID: "e-ca", TemplateID: "tpl-merge"},
		},
	}

	engA := openTestSQLiteEngine(t, dir, "a", ddl, cfg)
	engB := openTestSQLiteEngine(t, dir, "b", ddl, cfg)
	engC := openTestSQLiteEngine(t, dir, "c", ddl, cfg)

	// Write initial row on A and circulate through A -> B -> C -> A
	_ = engA.DB().DirectUpsertRow(ctx, "items", "id", map[string]any{"id": "I1", "name": "Init", "notes": "N0"})
	p1, _ := engA.PullForEdge(ctx, "e-ab", "b", 0, 100)
	_, _ = engB.ApplyBatchForEdge(ctx, "a", "e-ab", p1.Events)
	p2, _ := engB.PullForEdge(ctx, "e-bc", "c", 0, 100)
	if len(p2.Events) != 1 {
		t.Fatalf("expected B to relay A's event to C, got %d", len(p2.Events))
	}
	_, _ = engC.ApplyBatchForEdge(ctx, "b", "e-bc", p2.Events)

	// C MUST NOT loop A's event back to A (OriginNodeID == "a" && "a" in Hops)
	p3, _ := engC.PullForEdge(ctx, "e-ca", "a", 0, 100)
	if len(p3.Events) != 0 {
		t.Fatalf("loop prevention failed: C attempted to send A's own event back to A: %+v", p3.Events)
	}
	seqBefore, _ := engA.DB().MaxOutboxSeq(ctx)
	if seqBefore != 1 {
		t.Fatalf("expected exactly 1 outbox event on A, got %d", seqBefore)
	}

	// Concurrent edits on A (name) and C (notes) -> FIELD_MERGE converges cleanly across all 3 nodes!
	_ = engA.DB().DirectUpsertRow(ctx, "items", "id", map[string]any{"id": "I1", "name": "FromA", "notes": "N0"})
	_ = engC.DB().DirectUpsertRow(ctx, "items", "id", map[string]any{"id": "I1", "name": "Init", "notes": "FromC"})

	curA, curB, curC := p1.LastSeqID, p2.LastSeqID, p3.LastSeqID
	for round := 0; round < 3; round++ {
		pb, _ := engA.PullForEdge(ctx, "e-ab", "b", curA, 100)
		curA = pb.LastSeqID
		if len(pb.Events) > 0 {
			_, _ = engB.ApplyBatchForEdge(ctx, "a", "e-ab", pb.Events)
		}
		pc, _ := engB.PullForEdge(ctx, "e-bc", "c", curB, 100)
		curB = pc.LastSeqID
		if len(pc.Events) > 0 {
			_, _ = engC.ApplyBatchForEdge(ctx, "b", "e-bc", pc.Events)
		}
		pa, _ := engC.PullForEdge(ctx, "e-ca", "a", curC, 100)
		curC = pa.LastSeqID
		if len(pa.Events) > 0 {
			_, _ = engA.ApplyBatchForEdge(ctx, "c", "e-ca", pa.Events)
		}
	}

	for _, pair := range []struct {
		name string
		eng  *NodeEngine
	}{{"A", engA}, {"B", engB}, {"C", engC}} {
		row, _ := pair.eng.DB().GetRowByPK(ctx, "items", "id", "I1")
		if row["name"] != "FromA" || row["notes"] != "FromC" {
			t.Fatalf("node %s failed to converge FIELD_MERGE across 3-hop cycle: got %+v", pair.name, row)
		}
	}
}

func TestGraphEngineFanInCompositePKAndRelayLocalOnly(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	srcDDL := []string{`CREATE TABLE tickets (id INTEGER PRIMARY KEY, subject TEXT);`}
	whDDL := []string{`CREATE TABLE all_tickets (_src_node TEXT, id INTEGER, subject TEXT, PRIMARY KEY (_src_node, id));`}

	g, _ := topology.NewGraphTopology(1,
		[]*topology.GraphNode{
			{ID: "s1", Online: true},
			{ID: "s2", Online: true},
			{ID: "wh", Online: true},
			{ID: "downstream", Online: true},
		},
		[]*topology.SyncEdge{
			{ID: "e-s1-wh", SourceNodeID: "s1", TargetNodeID: "wh", Enabled: true, RelayPolicy: topology.RelayAll},
			{ID: "e-s2-wh", SourceNodeID: "s2", TargetNodeID: "wh", Enabled: true, RelayPolicy: topology.RelayAll},
			{ID: "e-wh-down", SourceNodeID: "wh", TargetNodeID: "downstream", Enabled: true, RelayPolicy: topology.RelayLocalOnly},
		}, nil, nil)

	fanInRule := &rules.EdgeTableRule{
		ID:               "r-fanin",
		Enabled:          true,
		SourceTable:      "tickets",
		TargetTable:      "all_tickets",
		PrimaryKey:       "id",
		TargetPrimaryKey: "_src_node,id",
		ColumnTransforms: []rules.ColumnTransform{{Column: "_src_node", Type: rules.TransformSourceNodeTag}},
		ConflictStrategy: rules.ConflictSourceWins,
	}
	cfg := &model.ClusterConfig{
		Version: 1,
		Mode:    "graph",
		Graph:   g,
		EdgeBindings: map[string]*rules.EdgeRuleBinding{
			"e-s1-wh": {EdgeID: "e-s1-wh", TableRules: []*rules.EdgeTableRule{fanInRule}},
			"e-s2-wh": {EdgeID: "e-s2-wh", TableRules: []*rules.EdgeTableRule{fanInRule}},
			"e-wh-down": {
				EdgeID:     "e-wh-down",
				TableRules: []*rules.EdgeTableRule{{ID: "r-down", Enabled: true, SourceTable: "all_tickets", PrimaryKey: "_src_node,id"}},
			},
		},
	}

	engS1 := openTestSQLiteEngine(t, dir, "s1", srcDDL, cfg)
	engS2 := openTestSQLiteEngine(t, dir, "s2", srcDDL, cfg)
	engWH := openTestSQLiteEngine(t, dir, "wh", whDDL, cfg)

	// Both S1 and S2 insert id=1 -> must NOT overwrite each other on warehouse!
	_ = engS1.DB().DirectUpsertRow(ctx, "tickets", "id", map[string]any{"id": 1, "subject": "From S1"})
	_ = engS2.DB().DirectUpsertRow(ctx, "tickets", "id", map[string]any{"id": 1, "subject": "From S2"})

	p1, _ := engS1.PullForEdge(ctx, "e-s1-wh", "wh", 0, 100)
	p2, _ := engS2.PullForEdge(ctx, "e-s2-wh", "wh", 0, 100)
	if _, err := engWH.ApplyBatchForEdge(ctx, "s1", "e-s1-wh", p1.Events); err != nil {
		t.Fatalf("apply s1->wh: %v", err)
	}
	if _, err := engWH.ApplyBatchForEdge(ctx, "s2", "e-s2-wh", p2.Events); err != nil {
		t.Fatalf("apply s2->wh: %v", err)
	}

	rows, err := engWH.DB().QueryRows(ctx, "all_tickets", "_src_node,id", "", 100)
	if err != nil || len(rows) != 2 {
		t.Fatalf("expected 2 non-colliding rows on warehouse, got %d (err=%v, rows=%+v)", len(rows), err, rows)
	}

	// Because e-wh-down has RelayPolicy = LOCAL_ONLY, WH MUST NOT forward S1/S2's relayed events to downstream!
	pDown, _ := engWH.PullForEdge(ctx, "e-wh-down", "downstream", 0, 100)
	if len(pDown.Events) != 0 {
		t.Fatalf("expected 0 relayed events on LOCAL_ONLY edge e-wh-down, got %+v", pDown.Events)
	}
}

func TestGraphAuditRegressions_PureSinkDDLWildcardPKAndRelaySuppression(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	// 1. Pure-sink Graph node MUST apply incoming OpDDL (CREATE TABLE) via resolveApplyRule
	//    AND wildcard rule with ColumnMapping preserves concrete non-`id` PK!
	g, err := topology.NewGraphTopology(1,
		[]*topology.GraphNode{
			{ID: "src", Priority: 80, LegacyLevel: 0, Online: true},
			{ID: "sink", Priority: 40, LegacyLevel: 2, Online: true},
			{ID: "down", Priority: 20, LegacyLevel: 3, Online: true},
		},
		[]*topology.SyncEdge{
			{ID: "e-src-sink", SourceNodeID: "src", TargetNodeID: "sink", Enabled: true, RelayPolicy: topology.RelayAll},
			{ID: "e-sink-down", SourceNodeID: "sink", TargetNodeID: "down", Enabled: true, RelayPolicy: topology.RelayAll},
		}, nil, nil)
	if err != nil {
		t.Fatalf("NewGraphTopology: %v", err)
	}
	cfg := &model.ClusterConfig{
		Version: 1,
		Mode:    "graph",
		Graph:   g,
		EdgeBindings: map[string]*rules.EdgeRuleBinding{
			"e-src-sink": {
				EdgeID: "e-src-sink",
				TableRules: []*rules.EdgeTableRule{
					{
						ID: "r-wild", Enabled: true, SourceTable: "*", SyncDDL: true, AutoDiscover: true,
						ColumnMapping: map[string]string{"order_id": "oid"},
						ConflictStrategy: rules.ConflictTargetWins,
					},
					{
						ID: "r-manual", Enabled: true, SourceTable: "audit_tbl", PrimaryKey: "aid",
						ConflictStrategy: rules.ConflictManualReview,
					},
				},
			},
			"e-sink-down": {
				EdgeID: "e-sink-down",
				TableRules: []*rules.EdgeTableRule{
					{ID: "r-d1", Enabled: true, SourceTable: "biz_orders", PrimaryKey: "oid", ConflictStrategy: rules.ConflictHLCLWW},
					{ID: "r-d2", Enabled: true, SourceTable: "audit_tbl", PrimaryKey: "aid", ConflictStrategy: rules.ConflictHLCLWW},
				},
			},
		},
	}

	srcDDL := []string{
		`CREATE TABLE biz_orders (order_id TEXT PRIMARY KEY, amount REAL);`,
		`CREATE TABLE audit_tbl (aid TEXT PRIMARY KEY, val TEXT);`,
	}
	sinkDDL := []string{
		`CREATE TABLE biz_orders (oid TEXT PRIMARY KEY, amount REAL);`,
		`CREATE TABLE audit_tbl (aid TEXT PRIMARY KEY, val TEXT);`,
	}
	engSrc := openTestSQLiteEngine(t, dir, "src", srcDDL, cfg)
	engSink := openTestSQLiteEngine(t, dir, "sink", sinkDDL, cfg)

	// NodeLevel() in Graph mode MUST read GraphNode.LegacyLevel
	if engSink.NodeLevel() != 2 {
		t.Fatalf("expected NodeLevel()=2 from GraphNode.LegacyLevel, got %d", engSink.NodeLevel())
	}

	// Wildcard + ColumnMapping (order_id -> oid) MUST emit PKColumn="oid" and NOT clobber to "id"!
	_ = engSrc.DB().DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{"order_id": "ORD-77", "amount": 99.5})
	pull1, err := engSrc.PullForEdge(ctx, "e-src-sink", "sink", 0, 100)
	if err != nil || len(pull1.Events) != 1 {
		t.Fatalf("PullForEdge wildcard: err=%v events=%+v", err, pull1.Events)
	}
	if pull1.Events[0].PKColumn != "oid" || pull1.Events[0].PKValue != "ORD-77" {
		t.Fatalf("wildcard ColumnMapping clobbered PK: got PKColumn=%q PKValue=%q", pull1.Events[0].PKColumn, pull1.Events[0].PKValue)
	}

	// Pre-populate sink with existing local row so TARGET_WINS keeps local AND suppresses relay to down!
	_ = engSink.DB().DirectUpsertRow(ctx, "biz_orders", "oid", map[string]any{"oid": "ORD-77", "amount": 111.0})
	_, _ = engSink.CaptureLocalChanges(ctx, 100)
	seqBeforeTW, _ := engSink.DB().MaxOutboxSeq(ctx)
	if _, err := engSink.ApplyBatchForEdge(ctx, "src", "e-src-sink", pull1.Events); err != nil {
		t.Fatalf("ApplyBatchForEdge TARGET_WINS: %v", err)
	}
	rowSink, _ := engSink.DB().GetRowByPK(ctx, "biz_orders", "oid", "ORD-77")
	if rowSink == nil || rowSink["amount"] != 111.0 {
		t.Fatalf("TARGET_WINS failed to preserve local row, got %+v", rowSink)
	}
	seqAfterTW, _ := engSink.DB().MaxOutboxSeq(ctx)
	if seqAfterTW != seqBeforeTW {
		t.Fatalf("TARGET_WINS KEEP_LOCAL must NOT enqueue relay event (outbox %d -> %d)", seqBeforeTW, seqAfterTW)
	}

	// MANUAL_REVIEW conflict MUST queue pending conflict AND suppress outbound relay!
	_ = engSink.DB().DirectUpsertRow(ctx, "audit_tbl", "aid", map[string]any{"aid": "A1", "val": "sink-v1"})
	_, _ = engSink.CaptureLocalChanges(ctx, 100)
	_ = engSrc.DB().DirectUpsertRow(ctx, "audit_tbl", "aid", map[string]any{"aid": "A1", "val": "src-v2"})
	pullM, _ := engSrc.PullForEdge(ctx, "e-src-sink", "sink", pull1.LastSeqID, 100)
	seqBeforeM, _ := engSink.DB().MaxOutboxSeq(ctx)
	if _, err := engSink.ApplyBatchForEdge(ctx, "src", "e-src-sink", pullM.Events); err != nil {
		t.Fatalf("ApplyBatchForEdge MANUAL_REVIEW: %v", err)
	}
	seqAfterM, _ := engSink.DB().MaxOutboxSeq(ctx)
	if seqAfterM != seqBeforeM {
		t.Fatalf("MANUAL_REVIEW QUEUE_MANUAL must NOT relay unresolved event (outbox %d -> %d)", seqBeforeM, seqAfterM)
	}
	pend, _ := engSink.DB().CountPendingConflicts(ctx)
	if pend != 1 {
		t.Fatalf("expected 1 pending manual conflict, got %d", pend)
	}

	// Pure-sink DDL apply: send OpDDL CREATE TABLE on a sink with 0 outgoing edges!
	gPure, _ := topology.NewGraphTopology(1,
		[]*topology.GraphNode{{ID: "src", Online: true}, {ID: "pure-sink", Online: true}},
		[]*topology.SyncEdge{{ID: "e-ddl", SourceNodeID: "src", TargetNodeID: "pure-sink", Enabled: true}},
		nil, nil)
	cfgPure := &model.ClusterConfig{
		Version: 1, Mode: "graph", Graph: gPure,
		EdgeBindings: map[string]*rules.EdgeRuleBinding{
			"e-ddl": {EdgeID: "e-ddl", TableRules: []*rules.EdgeTableRule{
				{ID: "r-ddl", Enabled: true, SourceTable: "*", SyncDDL: true, AutoDiscover: true, ConflictStrategy: rules.ConflictHLCLWW},
			}},
		},
	}
	engPureSink := openTestSQLiteEngine(t, dir, "pure-sink", nil, cfgPure)
	ddlEvt := model.SyncEvent{
		EventID: "ddl-evt-1", EdgeID: "e-ddl", TableName: "new_metrics", Op: model.OpDDL,
		PKColumn: "mid", PKValue: ddlActionCreateTable + ":new_metrics",
		OriginNodeID: "src", Hops: []string{"src"}, HLC: engSrc.Clock().Now(), ConfigVersion: 1,
		AfterData: map[string]any{
			"ddl_action":    ddlActionCreateTable,
			"source_driver": "sqlite",
			"schema": map[string]any{
				"table_name":   "new_metrics",
				"primary_keys": []any{"mid"},
				"columns": []any{
					map[string]any{"name": "mid", "logical_type": "string", "nullable": false, "primary_key": true},
					map[string]any{"name": "score", "logical_type": "float", "nullable": true},
				},
			},
		},
	}
	respDDL, err := engPureSink.ApplyBatchForEdge(ctx, "src", "e-ddl", []model.SyncEvent{ddlEvt})
	if err != nil || respDDL.Applied != 1 {
		t.Fatalf("pure-sink OpDDL failed: err=%v resp=%+v", err, respDDL)
	}
	tables, err := engPureSink.DB().ListTables(ctx)
	foundNewMetrics := false
	for _, tbl := range tables {
		if tbl == "new_metrics" {
			foundNewMetrics = true
			break
		}
	}
	if err != nil || !foundNewMetrics {
		t.Fatalf("expected pure-sink to create table new_metrics via OpDDL, tables=%v err=%v", tables, err)
	}
}
