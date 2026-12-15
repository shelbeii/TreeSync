package server

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/storage"
)

func TestRepairQuotaKeepsPendingPlanAndExpiredID(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	source, target, base := snapshotAgents(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	addr, err := source.ListenAndServe("127.0.0.1:0")
	must(err)
	peer, err := target.ListenAndServe("127.0.0.1:0")
	must(err)
	cfg := activateSnapshotEndpoints(t, source, target, base, addr, peer)
	hq, east := cfg.Topology.Nodes["hq"], cfg.Topology.Nodes["east"]
	db, receiver := source.Engine.DB(), target.Engine.DB()
	tuning := source.Tuning()
	tuning.RepairTempDir = t.TempDir()
	tuning.RepairTempJobMaxMB, tuning.RepairTempNodeMaxMB = 16, 32
	tuning.RepairJobMaxMB, tuning.RepairNodeMaxMB = 1, 2
	source.SetTuning(tuning)
	must(db.ExecDDL(ctx, `WITH RECURSIVE seq(n) AS (
		SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<260
	) INSERT INTO orders(id,value) SELECT printf('row-%03d',n),printf('%05120d',n) FROM seq`))
	step := func(agent *NodeAgent, id string, pages int) (model.RepairBreakdown, error) {
		t.Helper()
		_, bd, err := agent.RepairNodesBatch(ctx, "orders", hq, east, model.RepairModeSourceWins, id, pages)
		return bd, err
	}
	assertMissing := func(db storage.DBAdapter, id string) {
		t.Helper()
		if row, err := db.GetRowByPK(ctx, "orders", "id", id); err != nil || row != nil {
			t.Fatalf("unexpected applied row %q: %v %v", id, row, err)
		}
	}
	assertNoRecord := func(key string) {
		t.Helper()
		if _, _, found, err := db.LoadConfig(ctx, key); err != nil || found {
			t.Fatalf("unexpected durable record %q: %t %v", key, found, err)
		}
	}
	if _, err := step(source, "over-single", 1); !errors.Is(err, storage.ErrRepairQuota) ||
		!strings.Contains(err.Error(), "job budget") || strings.Contains(err.Error(), "temporary storage") {
		t.Fatalf("oversized plan should fail the job quota: %v", err)
	}
	key, _ := repairJobKey("over-single")
	assertNoRecord(key)
	assertMissing(receiver, "row-001")
	if entries, err := os.ReadDir(source.repairTempRoot(tuning)); err != nil || len(entries) != 1 || entries[0].Name() != "gate" {
		t.Fatalf("rejected job did not reclaim temporary files: %v %v", entries, err)
	}

	tuning.RepairJobMaxMB = 2
	source.SetTuning(tuning)
	const id = "quota-resume"
	first, err := step(source, id, 1)
	if err != nil || first.AppliedCount != 100 || first.PendingCount != 160 {
		t.Fatalf("first batch: %+v %v", first, err)
	}
	if _, err := step(source, "over-node", 1); !errors.Is(err, storage.ErrRepairQuota) || !strings.Contains(err.Error(), "node holds") {
		t.Fatalf("plans individually fit but node quota should reject the second: %v", err)
	}
	key, _ = repairJobKey("over-node")
	assertNoRecord(key)
	assertMissing(receiver, "row-101")

	key, _ = repairJobKey(id)
	expiryKey := "repair_expiry:" + strings.TrimPrefix(key, storage.RepairJobKeyPrefix)
	assertNoRecord(expiryKey)
	must(source.pruneRepairReceipts(ctx))
	tuning.RepairNodeMaxMB = 1
	restarted := NewNodeAgent(source.Engine, snapshotSecret, false, time.Hour)
	t.Cleanup(restarted.Stop)
	restarted.SetTuning(tuning)
	last, err := step(restarted, id, 0)
	if err != nil || last.AppliedCount != 260 || last.PendingCount != 0 || last.PagesProcessed != 2 || !last.Verified {
		t.Fatalf("admitted plan must resume despite lower quota: %+v %v", last, err)
	}
	expires, _, found, err := db.LoadConfig(ctx, expiryKey)
	if err != nil || !found || expires <= time.Now().Unix() {
		t.Fatalf("completed job has no active retention window: %d %t %v", expires, found, err)
	}
	// Force expiration using the database clock rather than sleeping in CI.
	must(db.ExecDDL(ctx, "UPDATE _sync_config_store SET version=0 WHERE config_key='"+expiryKey+"'"))
	must(db.ExecDDL(ctx, "CREATE TRIGGER fail_receipt_compaction BEFORE UPDATE ON _sync_config_store WHEN NEW.config_key='"+key+
		"' BEGIN SELECT RAISE(ABORT, 'injected terminal receipt failure'); END"))
	if err := restarted.pruneRepairReceipts(ctx); err == nil {
		t.Fatal("receipt compaction did not encounter the injected failure")
	}
	if _, _, found, err := db.LoadConfig(ctx, repairPageKey(key, repairToTarget, 0)); err != nil || !found {
		t.Fatalf("failed compaction removed a page receipt: %v %v", found, err)
	}
	must(db.ExecDDL(ctx, "DROP TRIGGER fail_receipt_compaction"))
	must(restarted.pruneRepairReceipts(ctx))
	_, raw, found, err := db.LoadConfig(ctx, key)
	var terminal repairManifest
	if err != nil || !found || json.Unmarshal(raw, &terminal) != nil || terminal.Format != repairExpiredFormat ||
		terminal.Summary.AppliedCount != 260 || len(raw) > 2048 {
		t.Fatalf("missing compact terminal receipt: %s %v", raw, err)
	}
	for page := range 3 {
		assertNoRecord(repairPageKey(key, repairToTarget, page))
	}
	assertNoRecord("repair_charge:" + strings.TrimPrefix(key, storage.RepairJobKeyPrefix))
	assertNoRecord(expiryKey)

	putSnapshotRow(t, db, "after-expiry", "new business row")
	another := NewNodeAgent(source.Engine, snapshotSecret, false, time.Hour)
	t.Cleanup(another.Stop)
	another.SetTuning(tuning)
	if _, err := step(another, id, 0); !errors.Is(err, ErrRepairReceiptExpired) {
		t.Fatalf("expired repair ID was not rejected after restart: %v", err)
	}
	assertMissing(receiver, "after-expiry")
	fresh, err := step(another, "new-explicit-id", 0)
	if err != nil || fresh.AppliedCount != 1 {
		t.Fatalf("released capacity could not be used by a new repair ID: %+v %v", fresh, err)
	}
}

func TestRepairTemporaryProcessExitReclaimsWorkspace(t *testing.T) {
	const workerEnv = "TREESYNC_TEST_REPAIR_CRASH_TEMP"
	if dir := os.Getenv(workerEnv); dir != "" {
		dbDir := filepath.Join(dir, "process-fixture")
		if err := os.Mkdir(dbDir, 0700); err != nil {
			t.Fatal(err)
		}
		source, _, _ := snapshotAgentsAt(t, dbDir)
		tuning := source.Tuning()
		tuning.RepairTempDir = dir
		source.SetTuning(tuning)
		work, cleanup, err := source.beginRepairTemp(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		defer cleanup()
		private := repairWorkspace(work).dir
		if err := os.WriteFile(filepath.Join(private, "left-behind.ndjson"), []byte("partial plan"), 0600); err != nil {
			t.Fatal(err)
		}
		// The parent terminates this test process with the workspace still locked.
		os.Stdout.WriteString("workspace=" + private + "\n")
		time.Sleep(30 * time.Second)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	source, _, _ := snapshotAgents(t)
	tuning := source.Tuning()
	tuning.RepairTempDir = t.TempDir()
	source.SetTuning(tuning)
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRepairTemporaryProcessExitReclaimsWorkspace$")
	cmd.Env = append(os.Environ(), workerEnv+"="+tuning.RepairTempDir)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}()
	scan := bufio.NewScanner(stdout)
	var workspace string
	for scan.Scan() {
		if path, ok := strings.CutPrefix(scan.Text(), "workspace="); ok {
			workspace = path
			break
		}
	}
	if workspace == "" || filepath.Dir(workspace) != source.repairTempRoot(tuning) {
		t.Fatalf("worker did not open the expected workspace: %q %v", workspace, scan.Err())
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err == nil {
		t.Fatal("worker exited normally")
	}
	if _, err := os.Stat(filepath.Join(workspace, "left-behind.ndjson")); err != nil {
		t.Fatalf("crash did not leave a temporary file: %v", err)
	}
	if err := source.reclaimRepairTemp(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(workspace); !os.IsNotExist(err) {
		t.Fatalf("crashed worker workspace survived reclamation: %v", err)
	}
}

func TestRepairTemporaryReservationsAndOrphanReclaim(t *testing.T) {
	ctx := context.Background()
	source, _, _ := snapshotAgents(t)
	tuning := source.Tuning()
	tuning.RepairTempDir = t.TempDir()
	tuning.RepairTempJobMaxMB, tuning.RepairTempNodeMaxMB = 1, 1
	source.SetTuning(tuning)
	other := NewNodeAgent(source.Engine, snapshotSecret, false, time.Hour)
	other.SetTuning(tuning)
	t.Cleanup(other.Stop)
	root := source.repairTempRoot(tuning)
	if err := os.MkdirAll(root, 0700); err != nil {
		t.Fatal(err)
	}
	orphan, err := os.MkdirTemp(root, "work-")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(orphan, "partial-stage.ndjson"), []byte("partial"), 0600); err != nil {
		t.Fatal(err)
	}
	workCtx, release, err := source.beginRepairTemp(ctx)
	if err != nil {
		t.Fatal(err)
	}
	work := repairWorkspace(workCtx)
	if _, err := os.Stat(orphan); !os.IsNotExist(err) {
		t.Fatalf("workspace with released lock was not reclaimed: %v", err)
	}
	if _, cleanup, err := other.beginRepairTemp(ctx); !errors.Is(err, storage.ErrRepairQuota) {
		if cleanup != nil {
			cleanup()
		}
		t.Fatalf("overlapping coordinator bypassed the temporary node quota: %v", err)
	}
	if _, err := os.Stat(work.dir); err != nil {
		t.Fatalf("another coordinator removed an active workspace: %v", err)
	}
	details, err := openAuditDetails(workCtx, false)
	if err != nil {
		t.Fatal(err)
	}
	err = details.append(workCtx, "orders", AuditMissing, "large", "", "", make([]byte, 600<<10), nil)
	details.Close()
	if !errors.Is(repairTempError(err), storage.ErrRepairQuota) {
		t.Fatalf("temporary SQLite detail file bypassed its page limit: %v", err)
	}
	release()
	if _, err := os.Stat(work.dir); !os.IsNotExist(err) {
		t.Fatalf("completed temporary workspace remained on disk: %v", err)
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	_, cleanup, err := other.beginRepairTemp(cancelCtx)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	cleanup()
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 1 || entries[0].Name() != "gate" {
		t.Fatalf("cancelled workspace leaked files: %v %v", entries, err)
	}
}
