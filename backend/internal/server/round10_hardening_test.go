package server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

func TestRound10_ConfigLoaderValidatesDriverCaptureModeAndIdentifiers(t *testing.T) {
	tmp := t.TempDir()
	writeCase := func(name, content string) string {
		p := filepath.Join(tmp, name)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}

	// 1. Typo capture_mode: binlog must be rejected (no silent fallback to trigger_outbox).
	p1 := writeCase("bad_capture.yaml", `
node_id: hq
cluster_secret: sec
nodes:
  - id: hq
    role: root
    endpoint: http://127.0.0.1:27310
    db:
      driver: mysql
      capture_mode: binlog
      dsn: root:pw@tcp(127.0.0.1:3306)/app
`)
	if _, _, err := LoadNodeFileConfig(p1); err == nil || !strings.Contains(err.Error(), "capture_mode") {
		t.Fatalf("expected capture_mode validation error, got %v", err)
	}

	// 2. postgres + mysql_binlog mismatch must be rejected.
	p2 := writeCase("bad_combo.yaml", `
node_id: hq
cluster_secret: sec
nodes:
  - id: hq
    role: root
    endpoint: http://127.0.0.1:27310
    db:
      driver: postgres
      capture_mode: mysql_binlog
      dsn: postgres://u:p@127.0.0.1:5432/app
`)
	if _, _, err := LoadNodeFileConfig(p2); err == nil || !strings.Contains(err.Error(), "mysql_binlog") {
		t.Fatalf("expected driver/capture_mode mismatch error, got %v", err)
	}

	// 3. Invalid meta_db identifier must be rejected.
	p3 := writeCase("bad_metadb.yaml", `
node_id: hq
cluster_secret: sec
nodes:
  - id: hq
    role: root
    endpoint: http://127.0.0.1:27310
    db:
      driver: mysql
      meta_db: "bad;drop"
      dsn: root:pw@tcp(127.0.0.1:3306)/app
`)
	if _, _, err := LoadNodeFileConfig(p3); err == nil || !strings.Contains(err.Error(), "meta_db") {
		t.Fatalf("expected invalid meta_db error, got %v", err)
	}
}

func TestRound10_EdgeTargetProjectorColumnMappingCollisionAndWriteEdgeOpError(t *testing.T) {
	// 1. ExcludeColumns=["col_b"] + ColumnMapping={"col_a":"col_b"} must NOT strip mapped destination "col_b".
	er := &rules.EdgeTableRule{
		ID:             "r1",
		Enabled:        true,
		SourceTable:    "orders",
		PrimaryKey:     "id",
		ExcludeColumns: []string{"col_b", "drop_me"},
		ColumnMapping:  map[string]string{"col_a": "col_b"},
	}
	proj := newEdgeTargetColumnProjector(er, "id", nil)
	got := proj.project(map[string]any{"id": "1", "col_b": "mapped-from-a", "drop_me": "secret"})
	if got["col_b"] != "mapped-from-a" {
		t.Fatalf("expected mapped target column 'col_b' retained, got %#v", got)
	}
	if _, exists := got["drop_me"]; exists {
		t.Fatalf("expected unmapped excluded column 'drop_me' stripped, got %#v", got)
	}

	// 2. writeEdgeOpError HTTP status mappings (413, 409, 503, 500, 400).
	checkCode := func(err error, want int) {
		t.Helper()
		rec := httptest.NewRecorder()
		writeEdgeOpError(rec, err)
		if rec.Code != want {
			t.Fatalf("writeEdgeOpError(%v) = HTTP %d, want %d", err, rec.Code, want)
		}
	}
	checkCode(&transport.PayloadTooLargeError{MaxBytes: 1024}, http.StatusRequestEntityTooLarge)
	checkCode(errors.New("edge repair already in progress"), http.StatusConflict)
	checkCode(errors.New("concurrent audit limit reached"), http.StatusServiceUnavailable)
	checkCode(errors.New("edge \"e1\" is disabled"), http.StatusBadRequest)
	checkCode(errors.New("unexpected tcp connection reset"), http.StatusInternalServerError)
}

func TestRound10_RunAutoReconcileSkipsCronAndProtectsTargetWinsFromNow(t *testing.T) {
	ctx := context.Background()
	dbSrc, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "r10_auto_src.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer dbSrc.Close()
	dbTgt, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "r10_auto_tgt.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer dbTgt.Close()
	for _, db := range []*storage.SQLiteAdapter{dbSrc, dbTgt} {
		if err := db.InitSystemTables(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db.ExecDDL(ctx, `CREATE TABLE archive (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
			t.Fatal(err)
		}
	}
	// Historical row exists ONLY on target (e.g. cold archive under InitMode: from_now + TARGET_WINS).
	if err := dbTgt.ExecDDL(ctx, `INSERT INTO archive (id, val) VALUES ('hist-1', 'keep-me')`); err != nil {
		t.Fatal(err)
	}

	tgtMux := http.NewServeMux()
	tgtSrv := httptest.NewServer(tgtMux)
	defer tgtSrv.Close()

	g := &topology.GraphTopology{
		Version:            1,
		ControlPlaneNodeID: "src",
		Nodes: map[string]*topology.GraphNode{
			"src": {ID: "src", Name: "Src", Online: true, Endpoint: "http://127.0.0.1:19201"},
			"tgt": {ID: "tgt", Name: "Tgt", Online: true, Endpoint: tgtSrv.URL},
		},
		Edges: map[string]*topology.SyncEdge{
			"e_arch": {
				ID:            "e_arch",
				SourceNodeID:  "src",
				TargetNodeID:  "tgt",
				Bidirectional: false,
				Enabled:       true,
				DialDirection: topology.DialSourceToTarget,
				SyncMode:      topology.EdgeSyncIntervalPoll,
				InitMode:      topology.EdgeInitFromNow,
			},
			"e_cron": {
				ID:            "e_cron",
				SourceNodeID:  "src",
				TargetNodeID:  "tgt",
				Bidirectional: false,
				Enabled:       true,
				DialDirection: topology.DialSourceToTarget,
				SyncMode:      topology.EdgeSyncCronBatch,
				CronExpr:      "0 2 * * *",
			},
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
			"e_arch": {
				EdgeID: "e_arch",
				TableRules: []*rules.EdgeTableRule{
					{ID: "r1", Enabled: true, SourceTable: "archive", PrimaryKey: "id", ConflictStrategy: rules.ConflictTargetWins},
				},
			},
			"e_cron": {
				EdgeID: "e_cron",
				TableRules: []*rules.EdgeTableRule{
					{ID: "r2", Enabled: true, SourceTable: "archive", PrimaryKey: "id", ConflictStrategy: rules.ConflictSourceWins},
				},
			},
		},
	}
	engSrc, err := engine.NewNodeEngine(ctx, "src", dbSrc, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer engSrc.Close()
	engTgt, err := engine.NewNodeEngine(ctx, "tgt", dbTgt, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer engTgt.Close()

	srcAgent := NewNodeAgent(engSrc, "auto-secret", false, time.Second)
	tgtAgent := NewNodeAgent(engTgt, "auto-secret", false, time.Second)
	defer srcAgent.Tunnel.Close()
	defer tgtAgent.Tunnel.Close()
	tgtAgent.RegisterDataPlaneRoutes(tgtMux)

	tuning := srcAgent.Tuning()
	tuning.AutoReconcileRepair = true
	srcAgent.SetTuning(tuning)

	drifts, repaired := srcAgent.RunAutoReconcilePass(ctx)
	// e_arch detects drift (drifts=1) but MUST NOT run destructive SOURCE_WINS auto-repair (repaired=0);
	// e_cron is skipped completely!
	if drifts != 1 || repaired != 0 {
		t.Fatalf("expected drifts=1 (from e_arch only, skipping e_cron) and repaired=0, got drifts=%d repaired=%d", drifts, repaired)
	}
	row, err := dbTgt.GetRowByPK(ctx, "archive", "id", "hist-1")
	if err != nil || row == nil || row["val"] != "keep-me" {
		t.Fatalf("historical target row 'hist-1' was destroyed by RunAutoReconcilePass! row=%#v err=%v", row, err)
	}

	// Also verify IsOutboxForcePrunedForPeer blocks when an OPEN OUTBOX_FORCE_PRUNED gap exists on e_arch.
	if err := storage.RecordHistoryGap(ctx, dbSrc, model.HistoryGapRecord{
		GapID:      "gap-r10-ws",
		NodeID:     "src",
		PeerID:     storage.EdgeCheckpointKey("e_arch"),
		EdgeID:     "e_arch",
		Kind:       model.GapKindOutboxForcePruned,
		Status:     model.GapStatusOpen,
		DetectedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := engSrc.HistoryGaps(ctx); err != nil {
		t.Fatal(err)
	}
	if !engSrc.IsOutboxForcePrunedForPeer(ctx, "tgt", "e_arch") {
		t.Fatalf("expected IsOutboxForcePrunedForPeer=true for open OUTBOX_FORCE_PRUNED gap on e_arch")
	}
}
