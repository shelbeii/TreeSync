package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

func TestRound9_HAPromotionSameTermDoesNotLivelock(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "r9_ha_promote.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	eng, err := engine.NewNodeEngine(ctx, "hq", db, topology.CaptureTriggerOutbox, &model.ClusterConfig{
		Version:  1,
		Topology: topo,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	a := NewNodeAgent(eng, "ha-secret", false, time.Second)
	a.bgStarted.Store(true) // Exercise async ha-promote path matching StartBackgroundLoop
	lease := a.EnableActiveStandbyLease("inst-1", 10*time.Second)
	if ok, err := lease.TryAcquireOrRenew(ctx); err != nil || !ok {
		t.Fatalf("TryAcquireOrRenew: ok=%v err=%v", ok, err)
	}
	term := lease.FencingTerm()

	// Hold haTransitionMu to simulate a slow (>1s) OnHALeaderChange(true) still in flight.
	a.haTransitionMu.Lock()
	// First resetLeaderContext starts async promotion for fencing term; 3 subsequent lease-tick calls
	// for the SAME term must NOT bump haPromoteGen or spawn duplicate ha-promote goroutines!
	for i := 0; i < 4; i++ {
		a.resetLeaderContext(ctx, true)
	}
	if gen := a.haPromoteGen.Load(); gen != 1 {
		a.haTransitionMu.Unlock()
		t.Fatalf("expected haPromoteGen=1 across 4 same-term lease renewals, got %d (livelock!)", gen)
	}
	a.leaderMu.Lock()
	promotingTerm := a.haPromotingTerm
	a.leaderMu.Unlock()
	if promotingTerm != term || !a.haPromotePending.Load() {
		a.haTransitionMu.Unlock()
		t.Fatalf("expected haPromotingTerm=%d & pending=true, got term=%d pending=%v", term, promotingTerm, a.haPromotePending.Load())
	}

	// Release haTransitionMu and verify the single async promotion completes cleanly.
	a.haTransitionMu.Unlock()
	a.inFlight.Wait()
	if a.haPromotePending.Load() || a.haPromotedTerm.Load() != term {
		t.Fatalf("expected promotion for term %d to finish, got pending=%v promotedTerm=%d", term, a.haPromotePending.Load(), a.haPromotedTerm.Load())
	}

	// Demotion must cleanly clear haPromotingTerm and leaderCtx.
	a.resetLeaderContext(ctx, false)
	a.leaderMu.Lock()
	clearedTerm := a.haPromotingTerm
	a.leaderMu.Unlock()
	if clearedTerm != 0 {
		t.Fatalf("expected haPromotingTerm=0 after demotion, got %d", clearedTerm)
	}
}

func TestRound9_EdgeTargetColumnProjectorKeepsMappedOwnerColumn(t *testing.T) {
	er := &rules.EdgeTableRule{
		ID:             "r1",
		Enabled:        true,
		SourceTable:    "orders",
		PrimaryKey:     "id",
		OwnerColumn:    "org_id",
		IncludeColumns: []string{"id", "title"},
		ColumnMapping:  map[string]string{"org_id": "owner_org"},
	}
	proj := newEdgeTargetColumnProjector(er, "id", nil)
	if proj == nil {
		t.Fatalf("expected non-nil target column projector")
	}
	got := proj.project(map[string]any{
		"id":        "1",
		"title":     "widget",
		"owner_org": "branch-1",
		"extra":     "drop-me",
	})
	if got["owner_org"] != "branch-1" {
		t.Fatalf("expected mapped owner column 'owner_org' preserved, got %#v", got)
	}
	if _, dropped := got["extra"]; dropped {
		t.Fatalf("expected unincluded column 'extra' dropped, got %#v", got)
	}
}

func TestRound9_HandleRowMetaBatchScopedBySharedEdgeAndTriggerRejectsNonDialer(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "r9_rowmeta_scope.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, `
		CREATE TABLE public_items (id TEXT PRIMARY KEY, name TEXT);
		CREATE TABLE secret_payroll (id TEXT PRIMARY KEY, salary INT);
	`); err != nil {
		t.Fatal(err)
	}

	g := &topology.GraphTopology{
		Version:            1,
		ControlPlaneNodeID: "cp",
		Nodes: map[string]*topology.GraphNode{
			"cp": {ID: "cp", Name: "CP", Online: true, Endpoint: "http://127.0.0.1:19001"},
			"n1": {ID: "n1", Name: "N1", Online: true, Endpoint: "http://127.0.0.1:19002"},
			"n2": {ID: "n2", Name: "N2", Online: true, Endpoint: "http://127.0.0.1:19003"},
			"n3": {ID: "n3", Name: "N3", Online: true, Endpoint: "http://127.0.0.1:19004"},
		},
		Edges: map[string]*topology.SyncEdge{
			"e_pub": {ID: "e_pub", SourceNodeID: "n1", TargetNodeID: "n2", Enabled: true, DialDirection: topology.DialTargetToSource},
			"e_sec": {ID: "e_sec", SourceNodeID: "n1", TargetNodeID: "n3", Enabled: true, DialDirection: topology.DialSourceToTarget},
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
			"e_pub": {
				EdgeID: "e_pub",
				TableRules: []*rules.EdgeTableRule{
					{ID: "rp", Enabled: true, SourceTable: "public_items", PrimaryKey: "id", ConflictStrategy: rules.ConflictHLCLWW},
				},
			},
			"e_sec": {
				EdgeID: "e_sec",
				TableRules: []*rules.EdgeTableRule{
					{ID: "rs", Enabled: true, SourceTable: "secret_payroll", PrimaryKey: "id", ConflictStrategy: rules.ConflictHLCLWW},
				},
			},
		},
	}
	eng, err := engine.NewNodeEngine(ctx, "n1", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	agent := NewNodeAgent(eng, "test-secret", false, time.Second)

	// 1. TriggerEdgeSync on n1 for e_pub (DialTargetToSource -> only n2 dials!) must be rejected.
	if err := agent.TriggerEdgeSync(ctx, "e_pub"); err == nil || !strings.Contains(err.Error(), "not the dialer") {
		t.Fatalf("expected non-dialer rejection on TriggerEdgeSync, got %v", err)
	}

	// Helper to invoke handleRowMetaBatch with a valid HMAC-signed request from callerID.
	callRowMeta := func(callerID, table string) int {
		raw, _ := json.Marshal(transport.RowMetaBatchRequest{TableName: table, PKValues: []string{"1"}})
		req := httptest.NewRequest(http.MethodPost, "/api/v1/sync/row-meta/batch", bytes.NewReader(raw))
		transport.SignRequest(req, "test-secret", callerID, raw)
		rec := httptest.NewRecorder()
		agent.handleRowMetaBatch(rec, req)
		return rec.Code
	}

	// 2. Peer n2 (only shares public_items with n1) MUST be denied 403 on secret_payroll.
	if code := callRowMeta("n2", "secret_payroll"); code != http.StatusForbidden {
		t.Fatalf("expected 403 Forbidden for cross-edge peer n2 probing secret_payroll, got %d", code)
	}
	// 3. Peer n2 MUST be allowed 200 on shared table public_items.
	if code := callRowMeta("n2", "public_items"); code != http.StatusOK {
		t.Fatalf("expected 200 OK for peer n2 on shared table public_items, got %d", code)
	}
	// 4. Control Plane cp MUST be allowed 200 on secret_payroll.
	if code := callRowMeta("cp", "secret_payroll"); code != http.StatusOK {
		t.Fatalf("expected 200 OK for control plane cp on secret_payroll, got %d", code)
	}
}

func TestRound9_DialDirectionFlipAlignsPushCursorBeyondPrunedFloor(t *testing.T) {
	ctx := context.Background()
	dbSrc, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "r9_flip_src.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer dbSrc.Close()
	dbDst, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "r9_flip_dst.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer dbDst.Close()
	if err := dbSrc.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	if err := dbDst.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	for _, db := range []*storage.SQLiteAdapter{dbSrc, dbDst} {
		if err := db.ExecDDL(ctx, `CREATE TABLE items (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
			t.Fatal(err)
		}
	}

	// Spin up real HTTP server for target node n2.
	dstMux := http.NewServeMux()
	dstSrv := httptest.NewServer(dstMux)
	defer dstSrv.Close()

	g := &topology.GraphTopology{
		Version:            1,
		ControlPlaneNodeID: "n1",
		Nodes: map[string]*topology.GraphNode{
			"n1": {ID: "n1", Name: "N1", Online: true, Endpoint: "http://127.0.0.1:19101"},
			"n2": {ID: "n2", Name: "N2", Online: true, Endpoint: dstSrv.URL},
		},
		Edges: map[string]*topology.SyncEdge{
			"e1": {ID: "e1", SourceNodeID: "n1", TargetNodeID: "n2", Enabled: true, DialDirection: topology.DialSourceToTarget, SyncMode: topology.EdgeSyncIntervalPoll},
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
					{ID: "r1", Enabled: true, SourceTable: "items", PrimaryKey: "id", ConflictStrategy: rules.ConflictHLCLWW},
				},
			},
		},
	}
	engSrc, err := engine.NewNodeEngine(ctx, "n1", dbSrc, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer engSrc.Close()
	engDst, err := engine.NewNodeEngine(ctx, "n2", dbDst, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer engDst.Close()

	srcAgent := NewNodeAgent(engSrc, "flip-secret", false, time.Second)
	dstAgent := NewNodeAgent(engDst, "flip-secret", false, time.Second)
	defer srcAgent.Tunnel.Close()
	defer dstAgent.Tunnel.Close()
	dstAgent.RegisterDataPlaneRoutes(dstMux)

	// Simulate prior target_to_source operation: seq 1..5 were pulled by n2 (peer_pull_ack=5) and GC pruned seq 1..5,
	// while n1's push cursor remained at 0! Then seq 6 arrives after flipping DialDirection -> source_to_target.
	clk := hlc.NewClock("n1")
	var seq5 int64
	for i := 1; i <= 5; i++ {
		seq, err := dbSrc.AppendOutbox(ctx, &model.SyncEvent{
			EventID: "old-" + string(rune('0'+i)), TableName: "items", Op: model.OpInsert,
			PKColumn: "id", PKValue: string(rune('0' + i)), OriginNodeID: "n1", HLC: clk.Now(),
			AfterData: map[string]any{"id": string(rune('0' + i)), "val": "old"},
		})
		if err != nil {
			t.Fatal(err)
		}
		seq5 = seq
	}
	ck := storage.EdgeCheckpointKey("e1")
	if err := dbSrc.SetCheckpoint(ctx, ck, "peer_pull_ack", seq5); err != nil {
		t.Fatal(err)
	}
	if err := dbSrc.SaveConfig(ctx, storage.OutboxPrunedThroughKey, seq5, []byte("{}")); err != nil {
		t.Fatal(err)
	}
	if err := dbSrc.ExecDDL(ctx, `DELETE FROM _sync_outbox`); err != nil {
		t.Fatal(err)
	}
	// New event seq 6 arrives after the flip.
	if _, err := dbSrc.AppendOutbox(ctx, &model.SyncEvent{
		EventID: "new-6", TableName: "items", Op: model.OpInsert,
		PKColumn: "id", PKValue: "k6", OriginNodeID: "n1", HLC: clk.Now(),
		AfterData: map[string]any{"id": "k6", "val": "after-flip"},
	}); err != nil {
		t.Fatal(err)
	}

	// TriggerEdgeSync on n1 must align push cursor to peer_pull_ack=5 instead of failing with ErrOutboxReplayBlocked,
	// and cleanly push k6 to n2!
	if err := srcAgent.TriggerEdgeSync(ctx, "e1"); err != nil {
		t.Fatalf("TriggerEdgeSync after DialDirection flip failed: %v", err)
	}
	row, err := dbDst.GetRowByPK(ctx, "items", "id", "k6")
	if err != nil || row == nil || row["val"] != "after-flip" {
		t.Fatalf("expected k6='after-flip' delivered to n2, got row=%#v err=%v", row, err)
	}
}
