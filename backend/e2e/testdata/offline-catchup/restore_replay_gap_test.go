package offline

import (
	"context"
	"database/sql"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

func TestRestoreBehindConfirmedPrune(t *testing.T) {
	for _, scenario := range []struct {
		name                string
		prune               bool
		legacy              bool
		empty               bool
		advanceDuringResume bool
	}{
		{name: "durable boundary after GC", prune: true},
		{name: "empty outbox after GC", prune: true, empty: true},
		{name: "legacy cleanup with newer ACK still retained", prune: true, legacy: true},
		{name: "new GC during verified resume", prune: true, advanceDuringResume: true},
		{name: "rollback with history still available"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			testRestoreBehindPrune(t, scenario.prune, scenario.legacy, scenario.empty, scenario.advanceDuringResume)
		})
	}
}

func testRestoreBehindPrune(t *testing.T, prune, legacy, empty, advanceDuringResume bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true},
		{ID: "east", Role: "branch", ParentID: "hq", Online: true, TransportMode: topology.TransportDirectPushPull},
	})
	must(err)
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: []*rules.SyncRule{{
		ID: "orders", TableName: "orders", PrimaryKey: "id", Enabled: true,
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional,
		ConflictStrategy: rules.ConflictHLCLWW,
	}}}
	dir := t.TempDir()
	sourcePath, targetPath := filepath.Join(dir, "source.db"), filepath.Join(dir, "target.db")
	backupPath := filepath.Join(dir, "backup.db")
	boot := func(id, path string) (*server.NodeAgent, *storage.SQLiteAdapter) {
		t.Helper()
		db, err := storage.NewSQLiteAdapter(path)
		must(err)
		t.Cleanup(func() { _ = db.Close() })
		must(db.ExecDDL(ctx, "CREATE TABLE IF NOT EXISTS orders (id INTEGER PRIMARY KEY, payload TEXT NOT NULL)"))
		node, err := engine.NewNodeEngine(ctx, id, db, topology.CaptureTriggerOutbox, cfg)
		must(err)
		agent := server.NewNodeAgent(node, "isolated-rollback-probe", false, time.Hour)
		t.Cleanup(agent.Stop)
		return agent, db
	}
	source, sourceDB := boot("hq", sourcePath)
	target, targetDB := boot("east", targetPath)
	var pruneOnResume atomic.Bool
	listen := func() {
		t.Helper()
		var addr string
		if advanceDuringResume {
			mux := http.NewServeMux()
			active, db := source, sourceDB
			active.RegisterDataPlaneRoutes(mux)
			fixture := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/v1/sync/pull" && r.URL.Query().Has("source_epoch") && pruneOnResume.Swap(false) {
					if err := db.ExecDDL(ctx, "UPDATE _sync_outbox SET created_at='2000-01-01 00:00:00' WHERE seq_id=3"); err != nil {
						t.Errorf("age row during resume: %v", err)
					} else if rep, err := active.RunSidecarGC(ctx); err != nil || rep.OutboxDeleted != 1 {
						t.Errorf("GC during resume: %+v %v", rep, err)
					}
				}
				mux.ServeHTTP(w, r)
			}))
			t.Cleanup(fixture.Close)
			addr = fixture.URL
		} else {
			var err error
			addr, err = source.ListenAndServe("127.0.0.1:0")
			must(err)
		}
		topo = cfg.Topology.Clone()
		topo.Version++
		topo.Nodes["hq"].Endpoint = addr
		cfg = &model.ClusterConfig{Version: topo.Version, Topology: topo, Rules: cfg.Rules}
		must(source.Engine.HotReloadConfig(ctx, cfg))
	}
	listen()
	must(target.Engine.HotReloadConfig(ctx, cfg))
	sync := func() {
		t.Helper()
		for range 2 {
			must(target.SyncOnce(ctx))
		}
	}
	assertCursor := func(db storage.DBAdapter, peer, direction string, want int64) {
		t.Helper()
		got, err := db.GetCheckpoint(ctx, peer, direction)
		must(err)
		if got != want {
			t.Fatalf("%s %s checkpoint = %d, want %d", peer, direction, got, want)
		}
	}
	must(sourceDB.ExecDDL(ctx, "INSERT INTO orders VALUES(1, 'in backup')"))
	sync()
	assertCursor(targetDB, "hq", "pull", 1)
	originalEpoch := target.Engine.NodeEpoch()
	backupConn, err := sql.Open("sqlite", targetPath)
	must(err)
	_, err = backupConn.ExecContext(ctx, "VACUUM INTO ?", backupPath)
	must(err)
	must(backupConn.Close())

	must(sourceDB.ExecDDL(ctx, "INSERT INTO orders VALUES(2, 'confirmed after backup')"))
	sync()
	must(sourceDB.ExecDDL(ctx, "INSERT INTO orders VALUES(3, 'later acknowledgment')"))
	sync()
	assertCursor(targetDB, "hq", "pull", 3)
	assertCursor(sourceDB, "east", "peer_pull_ack", 3)
	boundary := int64(2)
	if legacy || empty {
		boundary = 3
	}
	if prune {
		age := "UPDATE _sync_outbox SET created_at='2000-01-01 00:00:00'"
		wantDeleted := int64(3)
		if !empty {
			age += " WHERE seq_id <= 2"
			wantDeleted = 2
		}
		must(sourceDB.ExecDDL(ctx, age))
		gc, err := source.RunSidecarGC(ctx)
		must(err)
		if gc.OutboxDeleted != wantDeleted || gc.OutboxBacklogRows != 3-wantDeleted {
			t.Fatalf("unexpected ordinary GC results: %+v", gc)
		}
		if legacy {
			must(sourceDB.ExecDDL(ctx, "DELETE FROM _sync_config_store WHERE config_key='outbox_pruned_through'"))
		}
	}

	target.Stop()
	must(targetDB.Close())
	source.Stop()
	must(sourceDB.Close())
	source, sourceDB = boot("hq", sourcePath)
	listen()
	target, targetDB = boot("east", backupPath)
	must(target.Engine.HotReloadConfig(ctx, cfg))
	if target.Engine.NodeEpoch() != originalEpoch {
		t.Fatal("backup must retain the original node epoch")
	}
	assertCursor(targetDB, "hq", "pull", 1)
	if !empty {
		must(sourceDB.ExecDDL(ctx, "INSERT INTO orders VALUES(4, 'new after recovery')"))
	}
	sync()
	verifyRows := func() {
		t.Helper()
		assertCursor(targetDB, "hq", "pull", 4)
		for _, id := range []string{"1", "2", "3", "4"} {
			row, err := targetDB.GetRowByPK(ctx, "orders", "id", id)
			must(err)
			if row == nil {
				t.Fatalf("missing business row %s after replay", id)
			}
		}
	}
	if !prune {
		verifyRows()
		gaps, err := target.Engine.HistoryGaps(ctx)
		must(err)
		if len(gaps) != 0 {
			t.Fatalf("fully retained rollback created a gap: %+v", gaps)
		}
		return
	}

	assertCursor(targetDB, "hq", "pull", 1)
	assertCursor(sourceDB, "east", "peer_pull_ack", 3)
	for _, id := range []string{"2", "3", "4"} {
		row, err := targetDB.GetRowByPK(ctx, "orders", "id", id)
		must(err)
		if row != nil {
			t.Fatalf("applied row %s past the open gap: %v", id, row)
		}
	}
	gaps, err := target.Engine.HistoryGaps(ctx)
	must(err)
	if len(gaps) != 1 || gaps[0].Status != model.GapStatusOpen || gaps[0].Kind != model.GapKindOutboxReplay ||
		gaps[0].NodeID != "east" || gaps[0].PeerID != "hq" || gaps[0].SourceEpoch != source.Engine.NodeEpoch() ||
		gaps[0].ExpectedPos != "seq:1" || gaps[0].RemovedThroughSeq != boundary {
		t.Fatalf("unexpected receiver gap evidence: %+v", gaps)
	}
	gap := gaps[0]
	if target.IsPeerDetectedOffline("hq") {
		t.Fatal("the replay gap was treated as a dead source")
	}
	if resolved, err := target.Engine.ResolveHistoryGap(ctx, gap.GapID); err == nil || resolved {
		t.Fatalf("unverified resolution released the replay guard: %t %v", resolved, err)
	}
	if empty {
		must(sourceDB.ExecDDL(ctx, "INSERT INTO orders VALUES(4, 'new after recovery')"))
	}
	push, err := source.Engine.PullForPeer(ctx, "east", 3, 10)
	must(err)
	if len(push.Events) != 1 || push.Events[0].SeqID != 4 {
		t.Fatalf("expected one live event after the gap: %+v", push.Events)
	}
	if _, err := target.Engine.ApplyBatch(ctx, "hq", push.Events); err != engine.ErrOutboxReplayBlocked {
		t.Fatalf("ordinary inbound push bypassed a known gap: %v", err)
	}
	_, pullErr := target.Client.Pull(ctx, cfg.Topology, cfg.Topology.Nodes["hq"], cfg.Topology.Nodes["east"], 1, 10)
	if httpErr, ok := pullErr.(*transport.PeerHTTPError); !ok || httpErr.StatusCode != 409 || httpErr.ErrorCode != model.GapKindOutboxReplay {
		t.Fatalf("missing replay gap signal: %v", pullErr)
	}

	target.Stop()
	must(targetDB.Close())
	target, targetDB = boot("east", backupPath)
	must(target.Engine.HotReloadConfig(ctx, cfg))
	sync()
	assertCursor(targetDB, "hq", "pull", 1)
	gaps, err = target.Engine.HistoryGaps(ctx)
	must(err)
	if len(gaps) != 1 || gaps[0].GapID != gap.GapID || gaps[0].Revision != gap.Revision {
		t.Fatalf("restart or repeated pulls duplicated gap evidence: %+v", gaps)
	}

	// Establish the current state through a separate, consistent snapshot.
	// Record the verified revision only after checking the rebuilt data.
	_, err = target.BootstrapTableSnapshot(ctx, "orders", cfg.Topology.Nodes["hq"])
	must(err)
	for _, id := range []string{"2", "3", "4"} {
		row, err := targetDB.GetRowByPK(ctx, "orders", "id", id)
		must(err)
		if row == nil {
			t.Fatalf("snapshot did not restore business row %s", id)
		}
	}
	assertCursor(targetDB, "hq", "pull", 1)
	historyComplete := false
	resolved, err := target.Engine.ResolveHistoryGapWithNote(ctx, gap.GapID, "verified consistent snapshot", &historyComplete, &gap.Revision)
	must(err)
	if !resolved {
		t.Fatal("could not record the verified gap resolution")
	}
	target.Stop()
	must(targetDB.Close())
	target, targetDB = boot("east", backupPath)
	must(target.Engine.HotReloadConfig(ctx, cfg))
	pruneOnResume.Store(advanceDuringResume)
	sync()
	if advanceDuringResume {
		assertCursor(targetDB, "hq", "pull", 1)
		gaps, err := target.Engine.HistoryGaps(ctx)
		must(err)
		if len(gaps) != 2 {
			t.Fatalf("a changed boundary should reopen a durable gap: %+v", gaps)
		}
		for _, newer := range gaps {
			if newer.Status != model.GapStatusOpen {
				continue
			}
			if newer.ExpectedPos != "seq:1" || newer.RemovedThroughSeq != 3 {
				t.Fatalf("reopened gap has wrong evidence: %+v", newer)
			}
			ok, err := target.Engine.ResolveHistoryGapWithNote(ctx, newer.GapID, "verified rebuilt snapshot through row 4", &historyComplete, &newer.Revision)
			must(err)
			if !ok {
				t.Fatal("could not resolve the extended gap")
			}
		}
		sync()
	}
	verifyRows()
	t.Logf("backup_cursor=1 source_ack=3 flagged_through=%d unique_gap=true cursor_while_open=1 verified_cursor=4", boundary)
}
