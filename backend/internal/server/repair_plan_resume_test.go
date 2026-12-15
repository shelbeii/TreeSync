package server

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/reconcile"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func TestPagedRepairRestartsAfterTargetCommitAndCheckpointFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dir := t.TempDir()
	sourcePath := filepath.Join(dir, "hq.db")
	coordinator, target, base := snapshotAgentsAt(t, dir)
	openProbe := func(path string) *sql.DB {
		t.Helper()
		pool, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = pool.Close() })
		return pool
	}
	sourceSQL, targetSQL := openProbe(sourcePath), openProbe(filepath.Join(dir, "east.db"))
	for _, a := range []*NodeAgent{coordinator, target} {
		if err := a.Engine.DB().ExecDDL(ctx, "ALTER TABLE orders ADD COLUMN revision INTEGER"); err != nil {
			t.Fatal(err)
		}
	}
	const total = 235
	const revision int64 = 9007199254740993
	for i := 0; i < total; i++ {
		id := fmt.Sprintf("k%03d", i)
		err := coordinator.Engine.DB().DirectUpsertRow(ctx, "orders", "id", map[string]any{"id": id, "value": "planned", "revision": revision})
		if err != nil {
			t.Fatal(err)
		}
	}
	var losePushReply atomic.Bool
	var pushCalls atomic.Int32
	mux := http.NewServeMux()
	target.RegisterDataPlaneRoutes(mux)
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/sync/push" {
			pushCalls.Add(1)
			if losePushReply.Load() {
				committed := httptest.NewRecorder()
				mux.ServeHTTP(committed, r)
				if committed.Code != http.StatusOK {
					t.Errorf("fault must follow a committed target push: %d %s", committed.Code, committed.Body.String())
				}
				http.Error(w, "injected lost target response", http.StatusGatewayTimeout)
				return
			}
		}
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(remote.Close)
	addr, err := coordinator.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg := activateSnapshotEndpoints(t, coordinator, target, base, addr, remote.URL)
	hq, east := cfg.Topology.Nodes["hq"], cfg.Topology.Nodes["east"]
	db := coordinator.Engine.DB().(*storage.SQLiteAdapter)
	targetDB := target.Engine.DB().(*storage.SQLiteAdapter)
	const repairID = "paged-commit-window"
	key, _ := repairJobKey(repairID)
	pageKey := repairPageKey(key, repairToTarget, 0)
	count := func(pool *sql.DB, query string, args ...any) int {
		t.Helper()
		var value int
		if err := pool.QueryRowContext(ctx, query, args...).Scan(&value); err != nil {
			t.Fatal(err)
		}
		return value
	}
	exec := func(statement string) {
		t.Helper()
		if err := db.ExecDDL(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	manifest := func() repairManifest {
		t.Helper()
		_, raw, found, err := db.LoadConfig(ctx, key)
		if err != nil || !found {
			t.Fatalf("repair manifest missing: %v", err)
		}
		var job repairManifest
		if err := json.Unmarshal(raw, &job); err != nil {
			t.Fatal(err)
		}
		return job
	}
	step := func(maxPages int) (*model.AuditReport, model.RepairBreakdown, error) {
		return coordinator.RepairNodesBatch(ctx, "orders", hq, east, model.RepairModeSourceWins, repairID, maxPages)
	}
	exec(fmt.Sprintf(`CREATE TRIGGER repair_publish_fault BEFORE INSERT ON _sync_config_store WHEN NEW.config_key='%s'
		BEGIN SELECT raise(ABORT, 'injected plan publish failure'); END`, repairPageKey(key, repairToTarget, 1)))
	if _, _, err := step(1); err == nil || !strings.Contains(err.Error(), "injected plan publish failure") {
		t.Fatalf("expected plan transaction failure: %v", err)
	}
	if count(sourceSQL, "SELECT COUNT(*) FROM _sync_config_store WHERE config_key LIKE ?", key+"%") != 0 || count(targetSQL, "SELECT COUNT(*) FROM orders") != 0 {
		t.Fatal("an incomplete plan was published or sent")
	}
	exec("DROP TRIGGER repair_publish_fault")
	losePushReply.Store(true)
	if _, _, err := step(1); err == nil || !strings.Contains(err.Error(), "injected lost target response") {
		t.Fatalf("expected lost push reply after target commit: %v", err)
	}
	job := manifest()
	if job.Next[repairToTarget] != 0 || job.Summary.AppliedCount != 0 || count(targetSQL, "SELECT COUNT(*) FROM orders") != 100 {
		t.Fatalf("unexpected target/coordinator boundary: %+v", job.Summary)
	}
	coordinator.Stop()
	db, err = storage.NewSQLiteAdapter(sourcePath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	eng, err := engine.NewNodeEngine(ctx, "hq", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	coordinator = NewNodeAgent(eng, snapshotSecret, false, time.Hour)
	t.Cleanup(coordinator.Stop)
	losePushReply.Store(false)
	preResumePushes := pushCalls.Load()
	exec(fmt.Sprintf(`CREATE TRIGGER repair_checkpoint_fault BEFORE UPDATE ON _sync_config_store WHEN NEW.config_key='%s'
		BEGIN SELECT raise(ABORT, 'injected checkpoint failure'); END`, key))
	if _, _, err := step(1); err == nil || !strings.Contains(err.Error(), "injected checkpoint failure") {
		t.Fatalf("expected checkpoint failure after target receipt and relay: %v", err)
	}
	job = manifest()
	page, err := loadRepairPlanPage(ctx, db, pageKey, &job)
	if err != nil || len(page.Operations) != 100 || len(page.Outcomes) != 0 ||
		page.Operations[0].Status != string(conflict.ActionApplyRemote) || job.Next[repairToTarget] != 0 || pushCalls.Load() != preResumePushes {
		t.Fatalf("checkpoint rollback lost target receipts or resent rows: next=%v pushes=%d err=%v", job.Next, pushCalls.Load(), err)
	}
	relayed := count(sourceSQL, "SELECT COUNT(*) FROM _sync_outbox WHERE table_name='orders' AND event_id LIKE 'repair-%'")
	if relayed != 100 {
		t.Fatalf("expected 100 durable origin relay seeds before the interruption, got %d", relayed)
	}
	exec("DROP TRIGGER repair_checkpoint_fault")
	_, first, err := step(1)
	if err != nil || first.AppliedCount != 100 || first.PendingCount != total-100 || first.PagesProcessed != 1 ||
		first.VerifyStatus != "REPAIR_PENDING" || !first.RowsTruncated || pushCalls.Load() != preResumePushes ||
		count(sourceSQL, "SELECT COUNT(*) FROM _sync_outbox WHERE table_name='orders' AND event_id LIKE 'repair-%'") != relayed {
		t.Fatalf("restart duplicated target or relay effects: %+v %v", first, err)
	}
	job = manifest()
	page, err = loadRepairPlanPage(ctx, db, pageKey, &job)
	if err != nil || len(page.Operations) != 0 || len(page.Outcomes) != 100 || job.Next[repairToTarget] != 1 {
		t.Fatalf("checkpoint did not replace payloads with receipts: next=%v err=%v", job.Next, err)
	}
	putSnapshotRow(t, targetDB, "k000", "concurrent edit")
	putSnapshotRow(t, db, "new-after-plan", "new drift")
	_, second, err := step(1)
	if err != nil || second.AppliedCount != 200 || second.PendingCount != total-200 || second.PagesProcessed != 1 {
		t.Fatalf("expected exactly a second durable page: %+v %v", second, err)
	}
	after, final, err := step(1)
	if err != nil || !final.Verified || final.VerifyStatus != "DRIFT_REMAINING" || final.AppliedCount != total || final.VerifiedCount != total-1 ||
		final.PendingCount != 0 || final.PagesProcessed != 1 || after.DifferenceCounts == nil || after.DifferenceCounts.Missing != 1 || after.DifferenceCounts.Mismatch != 1 ||
		count(targetSQL, "SELECT COUNT(*) FROM orders WHERE revision=?", revision) != total {
		t.Fatalf("final counts, numeric precision or remaining drift are incorrect: %+v %v", final, err)
	}
	pushes := pushCalls.Load()
	_, repeat, err := step(0)
	if err != nil || repeat.AppliedCount != total || repeat.VerifiedCount != total-1 || repeat.PagesProcessed != 0 || pushCalls.Load() != pushes {
		t.Fatalf("completed repair was replayed on an identical ID: %+v %v", repeat, err)
	}
	row, err := targetDB.GetRowByPK(ctx, "orders", "id", "k000")
	if err != nil || row == nil || row["value"] != "concurrent edit" {
		t.Fatalf("idempotent retry overwrote a newer target row: %v %v", row, err)
	}
}

func TestPagedRepairMigratesInlinePlanWithOriginalIDs(t *testing.T) {
	ctx := context.Background()
	source, target, base := snapshotAgents(t)
	addr, err := source.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	peer, err := target.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg := activateSnapshotEndpoints(t, source, target, base, addr, peer)
	hq, east := cfg.Topology.Nodes["hq"], cfg.Topology.Nodes["east"]
	db := source.Engine.DB()
	const id = "old-inline-job"
	old := repairJob{ID: id, Table: "orders", Source: hq.ID, Target: east.ID, Mode: model.RepairModeSourceWins, Version: cfg.Version}
	for _, pk := range []string{"first", "second"} {
		putSnapshotRow(t, db, pk, "original")
		row := map[string]any{"id": pk, "value": "original"}
		evt := source.buildRepairEvent(ctx, cfg, cfg.Rules[0], id, "orders", model.OpRepairUpsert, hq, east, pk, row)
		evt.ExpectedAbsent, evt.ExpectedHashVersion = true, reconcile.HashVersion2
		hash := reconcile.HashProjectedRowVersioned(row, reconcile.HashVersion2, reconcile.ColumnTypeMap(ctx, db, "orders"))
		old.ToTarget = append(old.ToTarget, repairOperation{Event: evt, SourceHash: hash})
	}
	if _, err := target.Engine.ApplyBatch(ctx, hq.ID, []model.SyncEvent{old.ToTarget[0].Event}); err != nil {
		t.Fatal(err)
	}
	old.ToTarget[0].Status = string(conflict.ActionApplyRemote)
	raw, err := json.Marshal(old)
	if err != nil {
		t.Fatal(err)
	}
	key, _ := repairJobKey(id)
	if err := db.SaveConfig(ctx, key, cfg.Version, raw); err != nil {
		t.Fatal(err)
	}
	_, result, err := source.RepairNodesWithID(ctx, "orders", hq, east, old.Mode, id)
	if err != nil || result.AppliedCount != 2 || result.VerifiedCount != 2 || len(result.Rows) != 2 ||
		result.Rows[0].EventID != old.ToTarget[0].Event.EventID || result.Rows[1].EventID != old.ToTarget[1].Event.EventID {
		t.Fatalf("inline migration changed results or event IDs: %+v %v", result, err)
	}
	_, saved, found, err := db.LoadConfig(ctx, key)
	var paged repairManifest
	if err != nil || !found || json.Unmarshal(saved, &paged) != nil || paged.Format != repairPlanFormat || paged.Next[0] != 1 ||
		json.Unmarshal(saved, &old) == nil {
		t.Fatalf("stored plan did not migrate or reject the legacy reader: %s %v", saved, err)
	}
}

func TestRepairPlanSplitsByPayloadBytes(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "bytes.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	job := repairManifest{Format: repairPlanFormat, Paged: true, ID: "byte-bound", Version: 1}
	staging, err := openRepairPlanStaging(ctx, &job, 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer staging.Close()
	const width = 600 << 10
	for i := range 3 {
		event := model.SyncEvent{PKValue: fmt.Sprint(i), AfterData: map[string]any{"value": strings.Repeat("p", width)}}
		if err := staging.add(repairToTarget, repairOperation{Event: event}); err != nil {
			t.Fatal(err)
		}
	}
	key, _ := repairJobKey(job.ID)
	if err := staging.publish(ctx, db, key, "", true, 128<<20); err != nil {
		t.Fatal(err)
	}
	if job.PageCount[0] != 3 {
		t.Fatalf("wide input was not split into bounded pages: %v", job.PageCount)
	}
	for _, page := range []int{0, 1, 2} {
		_, raw, found, err := db.LoadConfig(ctx, repairPageKey(key, repairToTarget, page))
		if err != nil || !found || len(raw) < width || len(raw) > repairPlanPageBytes {
			t.Fatalf("unexpected persisted page %d: bytes=%d err=%v", page, len(raw), err)
		}
	}
}
