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

func TestDoc13PendingVersionMonotonicity(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "node.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	wrap := &failSaveConfigAdapter{DBAdapter: db}
	topo, err := topology.NewTopology(1, []*topology.Node{{ID: "hq", Name: "initial", Role: "group", Online: true}})
	if err != nil {
		t.Fatal(err)
	}
	initial := &model.ClusterConfig{Version: 1, Topology: topo}
	eng, err := NewNodeEngine(ctx, "hq", wrap, topology.CaptureTriggerOutbox, initial)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	makeCfg := func(v int64, name string) *model.ClusterConfig {
		tc := topo.Clone()
		tc.Nodes["hq"].Name = name
		return &model.ClusterConfig{Version: v, Topology: tc}
	}
	wrap.failActivation.Store(true)
	if err := eng.HotReloadConfig(ctx, makeCfg(3, "newer")); err == nil {
		t.Fatal("missing injected failure")
	}
	if eng.Config().Version != 1 || eng.PersistedConfigVersion() != 3 {
		t.Fatal("setup did not leave v3 durable and v1 active")
	}
	wrap.failActivation.Store(false)
	delayedErr := eng.HotReloadConfig(ctx, makeCfg(2, "older"))
	saved, _, _, err := db.LoadConfig(ctx, "cluster_config")
	if err != nil {
		t.Fatal(err)
	}
	restored, ok := ResolveStartupConfig(ctx, "hq", db, initial)
	t.Logf("delayed v2 err=%v active=%d saved=%d restart v=%d restored=%t", delayedErr, eng.Config().Version, saved, restored.Version, ok)
	if delayedErr == nil || saved != 3 || !ok || restored.Version != 3 {
		t.Fatal("a late v2 must not replace durable v3")
	}
}

func TestDoc13RuntimeCaptureMatchesPublishedMode(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "node.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.ExecDDL(ctx, "CREATE TABLE items (id TEXT PRIMARY KEY, updated_at TEXT)"); err != nil {
		t.Fatal(err)
	}
	tc, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true, DB: topology.DBConfig{Driver: "sqlite", CaptureMode: topology.CaptureTriggerOutbox}},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{Version: 1, Topology: tc, Rules: []*rules.SyncRule{{ID: "items", TableName: "items", PrimaryKey: "id", Enabled: true}}}
	eng, err := NewNodeEngine(ctx, "hq", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	next := tc.Clone()
	next.Nodes["hq"].DB.CaptureMode = topology.CaptureWatermarkPoll
	err = eng.HotReloadConfig(ctx, &model.ClusterConfig{Version: 2, Topology: next, Rules: cfg.Rules})
	actual := eng.CaptureMode()
	advertised := eng.Config().Topology.Nodes["hq"].DB.CaptureMode
	t.Logf("hot reload err=%v active config version=%d topology capture=%s engine capture=%s", err, eng.Config().Version, advertised, actual)
	if err == nil && advertised != actual {
		t.Fatal("publishing a capture mode must apply it or report restart required")
	}
}
