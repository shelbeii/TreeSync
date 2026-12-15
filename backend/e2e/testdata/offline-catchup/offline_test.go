package offline

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/reconcile"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

func TestAgedOutboxRetentionAndCatchUp(t *testing.T) {
	testAgedOutboxCatchUp(t, false, 10100, "")
}

func TestRestoredBackupWithDatabaseCapacityLimit(t *testing.T) {
	testAgedOutboxCatchUp(t, true, 10100, "")
}

func testAgedOutboxCatchUp(t *testing.T, restore bool, lastOfflineID int, fullVolume string) {
	t.Helper()
	const (
		seedRows    = 100
		updatedRows = 1000
		deletedRows = 200
		liveWrites  = 20
	)
	offlineEvents := lastOfflineID - seedRows + updatedRows + deletedRows
	finalCursor := int64(seedRows + offlineEvents + liveWrites)
	finalRows := lastOfflineID - deletedRows + liveWrites
	// Race instrumentation makes the file-backed SQLite fixture substantially slower.
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true},
		{ID: "east", Role: "branch", ParentID: "hq", Online: true, TransportMode: topology.TransportDirectPushPull},
	})
	if err != nil {
		t.Fatal(err)
	}
	rule := &rules.SyncRule{ID: "orders", TableName: "orders", PrimaryKey: "id", Enabled: true,
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: []*rules.SyncRule{rule}}
	dir := t.TempDir()
	boot := func(id, path string) (*server.NodeAgent, *storage.SQLiteAdapter) {
		t.Helper()
		db, err := storage.NewSQLiteAdapter(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		if err := db.ExecDDL(ctx, "CREATE TABLE IF NOT EXISTS orders (id INTEGER PRIMARY KEY, revision INTEGER NOT NULL, payload TEXT NOT NULL)"); err != nil {
			t.Fatal(err)
		}
		eng, err := engine.NewNodeEngine(ctx, id, db, topology.CaptureTriggerOutbox, cfg)
		if err != nil {
			t.Fatal(err)
		}
		agent := server.NewNodeAgent(eng, "doc15-catchup", false, time.Hour)
		t.Cleanup(agent.Stop)
		return agent, db
	}
	sourcePath, targetPath := filepath.Join(dir, "hq.db"), filepath.Join(dir, "east.db")
	source, sourceDB := boot("hq", sourcePath)
	target, targetDB := boot("east", targetPath)
	addr, err := source.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	topo = topo.Clone()
	topo.Version++
	topo.Nodes["hq"].Endpoint = addr
	cfg = &model.ClusterConfig{Version: topo.Version, Topology: topo, Rules: cfg.Rules}
	for _, agent := range []*server.NodeAgent{source, target} {
		if err := agent.Engine.HotReloadConfig(ctx, cfg); err != nil {
			t.Fatal(err)
		}
	}
	writeRows := func(start, end int) error {
		return sourceDB.ExecDDL(ctx, fmt.Sprintf(`WITH RECURSIVE seq(id) AS (
		SELECT %d UNION ALL SELECT id+1 FROM seq WHERE id<%d)
		INSERT INTO orders SELECT id,1,printf('%%0256d',id) FROM seq`, start, end))
	}
	if err := writeRows(1, seedRows); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := target.SyncOnce(ctx); err != nil {
			t.Fatal(err)
		}
	}
	checkpoint, err := targetDB.GetCheckpoint(ctx, "hq", "pull")
	if err != nil || checkpoint != seedRows {
		t.Fatalf("seed checkpoint=%d err=%v", checkpoint, err)
	}
	target.Stop()
	if err := targetDB.Close(); err != nil {
		t.Fatal(err)
	}
	if restore {
		// The backup is reopened from a different path with only the saved business and sidecar state.
		restoreDir := t.TempDir()
		if fullVolume != "" {
			restoreDir, err = os.MkdirTemp(fullVolume, "treesync-full-")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.RemoveAll(restoreDir) })
		}
		restoredPath := filepath.Join(restoreDir, "restored.db")
		backupSource, err := sql.Open("sqlite", targetPath)
		if err != nil {
			t.Fatal(err)
		}
		_, err = backupSource.ExecContext(ctx, "VACUUM INTO ?", restoredPath)
		_ = backupSource.Close()
		if err != nil {
			t.Fatal(err)
		}
		targetPath = restoredPath
	}
	if err := writeRows(seedRows+1, lastOfflineID); err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		fmt.Sprintf("UPDATE orders SET revision=2 WHERE id > 1000 AND id <= %d", 1000+updatedRows),
		fmt.Sprintf("DELETE FROM orders WHERE id <= %d", deletedRows),
	} {
		if err := sourceDB.ExecDDL(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := source.Engine.DrainLocalChanges(ctx, 500, 1000); err != nil || n != offlineEvents {
		t.Fatalf("offline capture=%d err=%v", n, err)
	}
	fresh := source.RefreshSidecarStatus(ctx)
	if !fresh.BacklogOK || fresh.Backlog.Rows != int64(offlineEvents) || fresh.Backlog.SlowestPeer != "east" ||
		fresh.BacklogWarning != (offlineEvents >= source.Tuning().OutboxWarnRows) {
		t.Fatalf("fresh unconfirmed backlog=%+v", fresh)
	}
	if err := sourceDB.ExecDDL(ctx, "UPDATE _sync_outbox SET created_at='2000-01-01 00:00:00'"); err != nil {
		t.Fatal(err)
	}
	diskBefore := sqliteFootprint(sourcePath)
	aged := source.RefreshSidecarStatus(ctx)
	if !aged.BacklogOK || !aged.BacklogWarning || aged.Backlog.Rows != int64(offlineEvents) ||
		aged.Backlog.OldestAge(time.Now()) < 30*24*time.Hour || !aged.Capacity.FreeKnown {
		t.Fatalf("aged offline backlog=%+v", aged)
	}
	// Enable the age override, then apply a reserve above the observed free space.
	// Safe GC must still reclaim the 100 confirmed events and leave all unconfirmed events intact.
	sourceTune := source.Tuning()
	pressuredTune := sourceTune
	pressuredTune.OutboxMaxRetentionDays = 1
	pressuredTune.SidecarMinFreeMB = int(aged.Capacity.FreeBytes>>20) + 1024
	source.SetTuning(pressuredTune)
	gc, err := source.RunSidecarGC(ctx)
	if err != nil || gc.OutboxDeleted != seedRows || gc.OutboxBacklogRows != int64(offlineEvents) {
		t.Fatalf("safe GC crossed the disconnected peer watermark: %+v %v", gc, err)
	}
	if gaps, err := source.Engine.HistoryGaps(ctx); err != nil || len(gaps) != 0 {
		t.Fatalf("healthy retained history had a gap: %+v %v", gaps, err)
	}
	source.SetTuning(sourceTune)
	recoverStarted := time.Now()
	target, targetDB = boot("east", targetPath)
	if cp, err := targetDB.GetCheckpoint(ctx, "hq", "pull"); err != nil || cp != checkpoint {
		t.Fatalf("restarted target checkpoint=%d err=%v", cp, err)
	}

	tune := target.Tuning()
	tune.BatchSize, tune.MaxBatchesPerCycle = 250, 4
	target.SetTuning(tune)
	if restore {
		appliedBefore, err := targetDB.CountAppliedEvents(ctx)
		if err != nil {
			t.Fatal(err)
		}
		restoreCapacity := func() {
			if err := targetDB.ExecDDL(ctx, "PRAGMA max_page_count=1073741823"); err != nil {
				t.Fatal(err)
			}
		}
		if fullVolume == "" {
			if err := targetDB.ExecDDL(ctx, "PRAGMA max_page_count=1"); err != nil {
				t.Fatal(err)
			}
		} else {
			restoreCapacity = fillIsolatedVolume(t, filepath.Dir(targetPath))
		}
		full := target.RefreshSidecarStatus(ctx)
		if !full.CapacityProbeOK || !full.CapacityPressure {
			t.Fatalf("full destination was missed by capacity probe: %+v", full)
		}
		batch, err := source.Engine.PullForPeer(ctx, "east", checkpoint, tune.BatchSize)
		if err != nil || batch == nil || len(batch.Events) == 0 {
			t.Fatalf("expected retained changes after backup: %+v %v", batch, err)
		}
		if _, err := target.Engine.ApplyBatch(ctx, "hq", batch.Events); err == nil || !strings.Contains(err.Error(), "database or disk is full") || strings.Contains(err.Error(), "DLQ record") {
			t.Fatalf("expected a retryable SQLite capacity error before DLQ handling, got %v", err)
		}
		targetAddr, err := target.ListenAndServe("127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		peer := *topo.Nodes["east"]
		peer.Endpoint = targetAddr
		for range 3 {
			_, pushErr := source.Client.Push(ctx, topo, &peer, topo.Nodes["hq"], batch.Events)
			var peerErr *transport.PeerHTTPError
			if !errors.As(pushErr, &peerErr) || peerErr.StatusCode != 503 || peerErr.ErrorCode != transport.SidecarCapacityCode {
				t.Fatalf("expected retryable HTTP capacity error, got %v", pushErr)
			}
			source.RecordPeerProbe("east", pushErr)
			if err := target.SyncOnce(ctx); err != nil || target.IsPeerDetectedOffline("hq") || source.IsPeerDetectedOffline("east") {
				t.Fatalf("capacity failure marked a healthy peer offline: %v", err)
			}
			// The sender has free space but knows the destination is full. This
			// hold also protects the backlog from an enabled age override.
			senderTune := sourceTune
			senderTune.OutboxMaxRetentionDays = 1
			source.SetTuning(senderTune)
			gc, err := source.RunSidecarGC(ctx)
			if err != nil || gc.OutboxDeleted != 0 || gc.OutboxBacklogRows != int64(offlineEvents) {
				t.Fatalf("capacity retry changed sender history: %+v %v", gc, err)
			}
		}
		source.SetTuning(sourceTune)
		if cp, err := targetDB.GetCheckpoint(ctx, "hq", "pull"); err != nil || cp != checkpoint {
			t.Fatalf("capacity failure advanced pull cursor to %d: %v", cp, err)
		}
		if applied, err := targetDB.CountAppliedEvents(ctx); err != nil || applied != appliedBefore {
			t.Fatalf("capacity failure left durable apply receipts: got %d want %d: %v", applied, appliedBefore, err)
		}
		if row, err := targetDB.GetRowByPK(ctx, "orders", "id", fmt.Sprint(seedRows+1)); err != nil || row != nil {
			t.Fatalf("capacity failure left a partially applied row: %v %v", row, err)
		}
		if cp, err := sourceDB.GetCheckpoint(ctx, "east", "peer_pull_ack"); err != nil || cp != checkpoint {
			t.Fatalf("sender acknowledgment changed during failures: %d %v", cp, err)
		}
		if dlq, err := targetDB.CountPendingDLQ(ctx); err != nil || dlq != 0 {
			t.Fatalf("capacity failure emitted DLQ entries: %d %v", dlq, err)
		}
		if gaps, err := source.Engine.HistoryGaps(ctx); err != nil || len(gaps) != 0 {
			t.Fatalf("capacity failure created a sender history gap: %+v %v", gaps, err)
		}
		if _, _, err := target.RepairNodes(ctx, "orders", topo.Nodes["hq"], topo.Nodes["east"], model.RepairModeSourceWins); !errors.Is(err, server.ErrSidecarCapacity) {
			t.Fatalf("new repair was not deferred under capacity pressure: %v", err)
		}
		t.Logf("capacity_failure_cursor=%d capacity_failure_applied_receipts=%d failed_write_operations=%d volume_free_bytes=%d sqlite_quota_full=%t target_file_bytes=%d",
			checkpoint, appliedBefore, target.SidecarStatus().WriteFailures, full.Capacity.FreeBytes, full.Capacity.QuotaFull, sqliteFootprint(targetPath))
		restoreCapacity()
	}
	started := time.Now()
	cycles := 0
	var reclaimedDuringCatchup int64
	for {
		cycles++
		if err := target.SyncOnce(ctx); err != nil {
			t.Fatal(err)
		}
		if cycles <= liveWrites {
			id := lastOfflineID + cycles
			if err := writeRows(id, id); err != nil {
				t.Fatal(err)
			}
		}
		confirmed, err := targetDB.GetCheckpoint(ctx, "hq", "pull")
		if err != nil || ctx.Err() != nil {
			t.Fatalf("catch-up interrupted at %d: %v %v", confirmed, err, ctx.Err())
		}
		if confirmed > finalCursor {
			t.Fatalf("target advanced past the fixture's final cursor: %d", confirmed)
		}
		if restore && cycles == 2 {
			ack, err := sourceDB.GetCheckpoint(ctx, "east", "peer_pull_ack")
			if err != nil || ack <= checkpoint || ack >= int64(seedRows+offlineEvents) {
				t.Fatalf("expected partial progress during catch-up: %d %v", ack, err)
			}
			// A partial ACK proves only this prefix was applied. Keep protecting
			// the old unconfirmed suffix until the receiver reaches the tail.
			senderTune := sourceTune
			senderTune.OutboxMaxRetentionDays = 1
			source.SetTuning(senderTune)
			gc, err := source.RunSidecarGC(ctx)
			source.SetTuning(sourceTune)
			reclaimedDuringCatchup = ack - checkpoint
			if err != nil || gc.OutboxDeleted != reclaimedDuringCatchup || gc.OutboxBacklogRows < int64(offlineEvents)-reclaimedDuringCatchup {
				t.Fatalf("GC crossed a partial catch-up acknowledgment %d: %+v %v", ack, gc, err)
			}
		}
		if confirmed == finalCursor {
			break
		}
	}
	caughtUp := time.Since(started)
	if err := target.SyncOnce(ctx); err != nil {
		t.Fatal(err)
	}
	sb, sr, err := reconcile.ComputeScopedBuckets(ctx, sourceDB, topo, rule, "east", true)
	if err != nil {
		t.Fatal(err)
	}
	tb, tr, err := reconcile.ComputeScopedBuckets(ctx, targetDB, topo, rule, "east", true)
	if err != nil {
		t.Fatal(err)
	}
	verified := reconcile.CompareBuckets("hq", "east", "orders", sb, sr, tb, tr)
	if !verified.Consistent || verified.MatchedCount != finalRows {
		t.Fatalf("post-catch-up reconciliation: %+v", verified)
	}
	for id := 1; id <= deletedRows; id++ {
		meta, err := targetDB.GetRowMeta(ctx, "orders", fmt.Sprint(id))
		if err != nil || meta == nil {
			t.Fatalf("missing replicated tombstone for %d: %+v %v", id, meta, err)
		}
		if _, ok := meta.ColStamps[conflict.DeletedMetaSentinel]; !ok {
			t.Fatalf("missing tombstone marker for %d: %+v", id, meta)
		}
	}
	gc, err = source.Engine.PruneSidecarSafe(ctx, engine.SidecarRetentionConfig{OutboxRetention: 24 * time.Hour})
	if err != nil || gc.OutboxDeleted+reclaimedDuringCatchup != int64(offlineEvents) || gc.OutboxBacklogRows != liveWrites {
		t.Fatalf("post-confirmation aged event reclamation: %+v %v", gc, err)
	}
	if latest := source.RefreshSidecarStatus(ctx); !latest.BacklogOK || latest.BacklogWarning || latest.Backlog.Rows != 0 {
		t.Fatalf("source backlog warning did not clear after catch-up: %+v", latest)
	}
	if latest := target.RefreshSidecarStatus(ctx); latest.CapacityPressure || (restore && latest.WriteFailures < 7) {
		t.Fatalf("target capacity pressure did not clear after catch-up: %+v", latest)
	}
	if gaps, err := source.Engine.HistoryGaps(ctx); err != nil || len(gaps) != 0 {
		t.Fatalf("catch-up created a sender history gap: %+v %v", gaps, err)
	}
	var metrics strings.Builder
	source.WriteSidecarMetrics(&metrics)
	for _, line := range []string{`treesync_outbox_unconfirmed_rows{node="hq"} 0`, `treesync_outbox_backlog_warning{node="hq"} 0`, `treesync_outbox_capacity_blocked_peers{node="hq"} 0`} {
		if !strings.Contains(metrics.String(), line+"\n") {
			t.Fatalf("missing %q in metrics:\n%s", line, metrics.String())
		}
	}
	t.Logf("retained_while_offline=%d persisted_restart_cursor=%d live_writes_during_recovery=%d confirmed=%d verified_rows=%d verified_tombstones=%d cycles=%d catchup=%s source_disk_before_gc_bytes=%d source_disk_after_recovery_bytes=%d reclaimed_confirmed_during_catchup=%d",
		offlineEvents, checkpoint, liveWrites, finalCursor, finalRows, deletedRows, cycles, caughtUp.Round(time.Millisecond), diskBefore, sqliteFootprint(sourcePath), reclaimedDuringCatchup)
	if restore {
		t.Logf("restore_through_final_verification=%s", time.Since(recoverStarted).Round(time.Millisecond))
	}
}

func sqliteFootprint(path string) int64 {
	var bytes int64
	for _, suffix := range []string{"", "-wal", "-shm"} {
		if info, err := os.Stat(path + suffix); err == nil {
			bytes += info.Size()
		}
	}
	return bytes
}

func fillIsolatedVolume(t *testing.T, dir string) func() {
	t.Helper()
	f, err := os.CreateTemp(dir, "fill-")
	if err != nil {
		t.Fatal(err)
	}
	path := f.Name()
	t.Cleanup(func() { _ = os.Remove(path) })
	chunk := make([]byte, 1<<20)
	var filled int64
	for {
		n, err := f.Write(chunk)
		filled += int64(n)
		if err == nil && filled <= 512<<20 {
			continue
		}
		_ = f.Close()
		if !storage.IsCapacityError(err) {
			t.Fatalf("expected isolated filesystem to return ENOSPC after %d bytes: %v", filled, err)
		}
		t.Logf("filesystem_full_injected_bytes=%d error=%v", filled, err)
		break
	}
	return func() {
		t.Helper()
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
	}
}
