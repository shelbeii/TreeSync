package server

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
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
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

// TestRound7_GraphEdgePushBlockedOnForcedOutboxPrune verifies that Graph-mode syncGraphEdge
// checks CheckOutboxReplay AFTER ReadPushBatchForEdge and fails closed instead of silently
// pushing past an OUTBOX_FORCE_PRUNED boundary or advancing the edge push checkpoint.
func TestRound7_GraphEdgePushBlockedOnForcedOutboxPrune(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dir := t.TempDir()
	srcDB, err := storage.NewSQLiteAdapter(filepath.Join(dir, "src.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer srcDB.Close()
	tgtDB, err := storage.NewSQLiteAdapter(filepath.Join(dir, "tgt.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer tgtDB.Close()

	if err := srcDB.ExecDDL(ctx, `CREATE TABLE orders (id TEXT PRIMARY KEY, value TEXT)`); err != nil {
		t.Fatal(err)
	}
	if err := tgtDB.ExecDDL(ctx, `CREATE TABLE orders (id TEXT PRIMARY KEY, value TEXT)`); err != nil {
		t.Fatal(err)
	}

	g, err := topology.NewGraphTopology(1,
		[]*topology.GraphNode{
			{ID: "src", Name: "Src", Online: true},
			{ID: "tgt", Name: "Tgt", Online: true},
		},
		[]*topology.SyncEdge{
			{ID: "e-gap", SourceNodeID: "src", TargetNodeID: "tgt", Enabled: true, DialDirection: topology.DialSourceToTarget},
		}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{Version: 1, Mode: "graph", Graph: g}
	srcEng, err := engine.NewNodeEngine(ctx, "src", srcDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer srcEng.Close()
	tgtEng, err := engine.NewNodeEngine(ctx, "tgt", tgtDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer tgtEng.Close()

	srcAgent := NewNodeAgent(srcEng, "r7-graph-gap", false, time.Hour)
	defer srcAgent.Stop()
	tgtAgent := NewNodeAgent(tgtEng, "r7-graph-gap", false, time.Hour)
	defer tgtAgent.Stop()

	srcAddr, err := srcAgent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tgtAddr, err := tgtAgent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	g.Nodes["src"].Endpoint = srcAddr
	g.Nodes["tgt"].Endpoint = tgtAddr
	cfg2 := &model.ClusterConfig{Version: 2, Mode: "graph", Graph: g}
	if err := srcEng.HotReloadConfig(ctx, cfg2); err != nil {
		t.Fatal(err)
	}
	if err := tgtEng.HotReloadConfig(ctx, cfg2); err != nil {
		t.Fatal(err)
	}

	// Record an open OUTBOX_FORCE_PRUNED gap for edge "e-gap" beyond push cursor 0,
	// and append an outbox event at seq > 1.
	if err := srcEng.RecordHistoryGap(ctx, model.HistoryGapRecord{
		Kind:              model.GapKindOutboxForcePruned,
		Status:            model.GapStatusOpen,
		NodeID:            "src",
		PeerID:            "tgt",
		EdgeID:            "e-gap",
		SourceEpoch:       srcEng.NodeEpoch(),
		ExpectedPos:       "seq:0",
		ActualPos:         "seq:1",
		RemovedThroughSeq: 1,
		Message:           "simulated graph edge forced outbox prune",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := srcDB.AppendOutbox(ctx, &model.SyncEvent{
		EventID:      "ev-r7-gap-3",
		TableName:    "orders",
		Op:           model.OpInsert,
		PKColumn:     "id",
		PKValue:      "o-3",
		OriginNodeID: "src",
		HLC:          srcEng.Clock().Now(),
		AfterData:    map[string]any{"id": "o-3", "value": "v3"},
	}); err != nil {
		t.Fatal(err)
	}

	activeCfg := srcEng.Config()
	_, err = srcAgent.syncEdge(ctx, activeCfg, activeCfg.Graph, activeCfg.Graph.Edges["e-gap"], activeCfg.Graph.Nodes["src"], activeCfg.Graph.Nodes["tgt"])
	if err == nil {
		t.Fatalf("expected Graph-mode syncGraphEdge to fail closed on OUTBOX_FORCE_PRUNED gap, got nil")
	}
	if !strings.Contains(err.Error(), "outbox") && !errors.Is(err, engine.ErrOutboxReplayBlocked) {
		t.Fatalf("expected outbox replay gap error, got: %v", err)
	}
	// Target MUST NOT have received 'o-3' past the pruned gap.
	if row, rErr := tgtDB.GetRowByPK(ctx, "orders", "id", "o-3"); rErr != nil || row != nil {
		t.Fatalf("target received row past OUTBOX_FORCE_PRUNED gap! row=%v err=%v", row, rErr)
	}
}

// TestRound7_HAPromotionTermFailClosedUntilPromoted verifies lock-free gating via haElecting,
// haPromotePending, and haPromoteFailedTerm — AND verifies getLeaderContext never deadlocks
// when invoking LeaderWriteContext while holding leaderMu.
func TestRound7_HAPromotionTermFailClosedUntilPromoted(t *testing.T) {
	ctx := context.Background()
	source, _, _ := snapshotAgents(t)
	guard := source.EnableActiveStandbyLease("inst-r7", 30*time.Second)

	// Before lease acquisition, haElecting gates leadership fail-closed.
	source.haElecting.Store(true)
	acquired, err := guard.TryAcquireOrRenew(ctx)
	if err != nil || !acquired {
		t.Fatalf("TryAcquireOrRenew: acquired=%v err=%v", acquired, err)
	}
	term := guard.FencingTerm()
	if term <= 0 {
		t.Fatalf("expected positive fencing term, got %d", term)
	}
	if source.IsLeader() {
		t.Fatalf("expected IsLeader() == false while haElecting is true")
	}
	if _, ok := source.LeaderWriteContext(ctx); ok {
		t.Fatalf("expected LeaderWriteContext() == false while haElecting is true")
	}

	// Hand off from haElecting -> haPromotePending (mirrors runLeaseStep -> resetLeaderContext).
	source.haPromotePending.Store(true)
	source.haElecting.Store(false)
	if source.IsLeader() {
		t.Fatalf("expected IsLeader() == false while haPromotePending is true")
	}

	// If promotion fails for this term, haPromoteFailedTerm keeps it fail-closed after haPromotePending clears.
	source.haPromoteFailedTerm.Store(term)
	source.haPromotePending.Store(false)
	if source.IsLeader() {
		t.Fatalf("expected IsLeader() == false when haPromoteFailedTerm matches active term %d", term)
	}
	if _, ok := source.LeaderWriteContext(ctx); ok {
		t.Fatalf("expected LeaderWriteContext() == false when haPromoteFailedTerm matches active term %d", term)
	}

	// Once promotion succeeds (haPromoteFailedTerm cleared), IsLeader(), LeaderWriteContext(), and getLeaderContext()
	// all succeed without deadlocking on leaderMu.
	source.haPromoteFailedTerm.Store(0)
	if !source.IsLeader() {
		t.Fatalf("expected IsLeader() == true once promotion succeeds")
	}
	if _, ok := source.LeaderWriteContext(ctx); !ok {
		t.Fatalf("expected LeaderWriteContext() == true once promoted")
	}
	if lctx := source.getLeaderContext(ctx); lctx.Err() != nil {
		t.Fatalf("expected getLeaderContext() to succeed without deadlock, got err=%v", lctx.Err())
	}

	// Demotion immediately cancels leaderCtx and clears leader status.
	source.resetLeaderContext(ctx, false)
	_ = guard.Release(ctx)
	if source.IsLeader() {
		t.Fatalf("expected IsLeader() == false after demotion and lease release")
	}
}

// TestRound7_OutboxReplayEdgeIDExactMatchAndUnverifiedRange verifies that:
//  1. pullEdgeWithReplayCheck checks UnverifiedRange && AcknowledgedSeq <= afterSeq.
//  2. A resolved gap on another edgeID ("edge-other") NEVER unlocks resumption on "edge-target".
func TestRound7_OutboxReplayEdgeIDExactMatchAndUnverifiedRange(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	dir := t.TempDir()
	db, err := storage.NewSQLiteAdapter(filepath.Join(dir, "node.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.ExecDDL(ctx, `CREATE TABLE items (id TEXT PRIMARY KEY, v TEXT)`); err != nil {
		t.Fatal(err)
	}

	// Stub peer returning 409 OUTBOX_REPLAY_GAP.
	var proofToReturn model.OutboxReplayGap
	var pullCalls int
	peerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pullCalls++
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-TreeSync-Error", model.GapKindOutboxReplay)
		w.WriteHeader(http.StatusConflict)
		_ = json.NewEncoder(w).Encode(proofToReturn)
	}))
	defer peerSrv.Close()

	g, err := topology.NewGraphTopology(1,
		[]*topology.GraphNode{
			{ID: "peer", Name: "Peer", Endpoint: peerSrv.URL, Online: true},
			{ID: "local", Name: "Local", Endpoint: "http://127.0.0.1:1", Online: true},
		},
		[]*topology.SyncEdge{
			{ID: "edge-target", SourceNodeID: "peer", TargetNodeID: "local", Enabled: true, DialDirection: topology.DialTargetToSource},
		}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{Version: 1, Mode: "graph", Graph: g}
	eng, err := engine.NewNodeEngine(ctx, "local", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	agent := NewNodeAgent(eng, "", false, time.Hour)
	defer agent.Stop()

	// Case 1: UnverifiedRange=true with AcknowledgedSeq <= afterSeq MUST be rejected without recording a gap!
	proofToReturn = model.OutboxReplayGap{
		SourceNodeID:     "peer",
		SourceEpoch:      "epoch-1",
		RequestedSeq:     10,
		PrunedThroughSeq: 20,
		AcknowledgedSeq:  5, // invalid for UnverifiedRange
		UnverifiedRange:  true,
	}
	_, err = agent.pullEdgeWithReplayCheck(ctx, g, g.Edges["edge-target"], g.Nodes["peer"], g.Nodes["local"], 10, 100, 1<<20)
	if err == nil || !strings.Contains(err.Error(), "lacks an earlier acknowledgment") {
		t.Fatalf("expected rejection of invalid UnverifiedRange proof, got: %v", err)
	}
	gaps, err := eng.HistoryGaps(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(gaps) != 0 {
		t.Fatalf("invalid UnverifiedRange proof must not persist a history gap, got %d", len(gaps))
	}

	// Case 2: A RESOLVED gap on "edge-other" MUST NOT allow "edge-target" to call PullAfterVerifiedGap!
	if err := eng.RecordHistoryGap(ctx, model.HistoryGapRecord{
		Kind:              model.GapKindOutboxReplay,
		NodeID:            "local",
		PeerID:            "peer",
		EdgeID:            "edge-other",
		SourceEpoch:       "epoch-1",
		ExpectedPos:       "seq:10",
		ActualPos:         "seq:20",
		RemovedThroughSeq: 20,
		Status:            model.GapStatusResolved,
		Message:           "resolved on another edge",
	}); err != nil {
		t.Fatal(err)
	}
	// Mark the gap resolved explicitly via ResolveHistoryGap.
	allGaps, _ := eng.HistoryGaps(ctx)
	for _, gp := range allGaps {
		_, _ = eng.ResolveHistoryGap(ctx, gp.GapID)
	}

	pullCalls = 0
	proofToReturn = model.OutboxReplayGap{
		SourceNodeID:     "peer",
		SourceEpoch:      "epoch-1",
		RequestedSeq:     10,
		PrunedThroughSeq: 20,
		AcknowledgedSeq:  20,
		UnverifiedRange:  false,
	}
	_, err = agent.pullEdgeWithReplayCheck(ctx, g, g.Edges["edge-target"], g.Nodes["peer"], g.Nodes["local"], 10, 100, 1<<20)
	if err == nil {
		t.Fatalf("expected 409 error for edge-target")
	}
	if pullCalls != 1 {
		t.Fatalf("resolved gap on edge-other triggered a second PullAfterVerifiedGap call on edge-target! pullCalls=%d", pullCalls)
	}
}

// TestRound7_RepairPruneSkipsFailingHeadAndNeverForgesConsistent verifies:
//  1. pruneRepairReceipts uses ExpiredRepairReceiptsAfter keyset pagination so a single failing
//     head receipt does not starve compaction of subsequent expired receipts.
//  2. compactRepairReceipt never forges Verified=true / CONSISTENT when VerifyStatus=="" and Verified==false.
func TestRound7_RepairPruneSkipsFailingHeadAndNeverForgesConsistent(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	source, _, _ := snapshotAgents(t)
	db := source.Engine.DB()

	// Seed 2 expired repair receipts; corrupt firstKey via trigger so its update fails while secondKey succeeds.
	keyA, _ := repairJobKey("job-r7-a")
	keyB, _ := repairJobKey("job-r7-b")
	// Ensure we know which key sorts first lexicographically.
	firstKey, secondKey := keyA, keyB
	if secondKey < firstKey {
		firstKey, secondKey = secondKey, firstKey
	}

	seedReceipt := func(k string, verified bool) {
		t.Helper()
		m := repairManifest{
			Format:  repairPlanFormat,
			ID:      k,
			Table:   "orders",
			Source:  "hq",
			Target:  "east",
			Mode:    model.RepairModeSourceWins,
			Version: 1,
			Summary: model.RepairBreakdown{
				PlannedCount: 3,
				AppliedCount: 3,
				Verified:     verified,
				VerifyStatus: "", // deliberately empty to verify no CONSISTENT forgery
			},
		}
		raw, _ := json.Marshal(m)
		if err := db.SaveConfig(ctx, k, 1, raw); err != nil {
			t.Fatal(err)
		}
		expKey := "repair_expiry:" + strings.TrimPrefix(k, storage.RepairJobKeyPrefix)
		if err := db.SaveConfig(ctx, expKey, 0, []byte("{}")); err != nil {
			t.Fatal(err)
		}
	}
	seedReceipt(firstKey, false)
	seedReceipt(secondKey, false)

	// Block updates to firstKey so its compaction fails.
	if err := db.ExecDDL(ctx, "CREATE TRIGGER r7_block_first BEFORE UPDATE ON _sync_config_store WHEN NEW.config_key='"+firstKey+
		"' BEGIN SELECT RAISE(ABORT, 'injected head failure'); END"); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.ExecDDL(ctx, "DROP TRIGGER IF EXISTS r7_block_first") }()

	pruneErr := source.pruneRepairReceipts(ctx)
	if pruneErr == nil {
		t.Fatalf("expected pruneRepairReceipts to report injected failure on firstKey")
	}

	// secondKey MUST STILL have been compacted cleanly despite firstKey failing!
	_, rawSecond, found, err := db.LoadConfig(ctx, secondKey)
	if err != nil || !found {
		t.Fatalf("secondKey missing after prune: found=%v err=%v", found, err)
	}
	var compacted repairManifest
	if err := json.Unmarshal(rawSecond, &compacted); err != nil {
		t.Fatal(err)
	}
	if compacted.Format != repairExpiredFormat {
		t.Fatalf("expected secondKey to compact to %d, got %d", repairExpiredFormat, compacted.Format)
	}
	if compacted.Summary.Verified || compacted.Summary.VerifyStatus == "CONSISTENT" {
		t.Fatalf("compactRepairReceipt forged Verified/CONSISTENT on unverified manifest! %+v", compacted)
	}
}

// TestRound7_AdminReplayOversizedGzipReturns409 verifies that replayAdminReceipt rejects
// corrupted or oversized gzipped cached bodies with 409 REQUEST_RESULT_UNAVAILABLE instead of
// serving truncated JSON or raw gzip bytes to a non-gzip caller.
func TestRound7_AdminReplayOversizedGzipReturns409(t *testing.T) {
	fp := sha256.Sum256([]byte("payload"))

	// Case 1: Corrupted gzip bytes
	badReceipt := adminRequestReceipt{
		Fingerprint:     fp,
		Status:          http.StatusOK,
		ContentType:     "application/json",
		ContentEncoding: "gzip",
		Body:            []byte("not-a-valid-gzip-stream"),
	}
	rawBad, _ := json.Marshal(badReceipt)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/sync/table/rows", nil)
	rec := httptest.NewRecorder()
	replayAdminReceipt(rec, req, rawBad, fp)
	if rec.Code != http.StatusConflict || rec.Header().Get("X-TreeSync-Error") != "REQUEST_RESULT_UNAVAILABLE" {
		t.Fatalf("expected 409 REQUEST_RESULT_UNAVAILABLE for corrupt gzip replay, got %d hdr=%q",
			rec.Code, rec.Header().Get("X-TreeSync-Error"))
	}

	// Case 2: Valid gzip stream decompressing to > maxAdminCachedResponseSize*4 (8 MiB + 1 KiB of zeros compresses tiny!)
	var gzBuf bytes.Buffer
	gw := gzip.NewWriter(&gzBuf)
	zeros := make([]byte, 64*1024)
	totalNeeded := maxAdminCachedResponseSize*4 + 1024
	for written := 0; written < totalNeeded; written += len(zeros) {
		if _, err := gw.Write(zeros); err != nil {
			t.Fatal(err)
		}
	}
	if err := gw.Close(); err != nil {
		t.Fatal(err)
	}
	bigReceipt := adminRequestReceipt{
		Fingerprint:     fp,
		Status:          http.StatusOK,
		ContentType:     "application/json",
		ContentEncoding: "gzip",
		Body:            gzBuf.Bytes(),
	}
	rawBig, _ := json.Marshal(bigReceipt)
	req2 := httptest.NewRequest(http.MethodPost, "/api/v1/sync/table/rows", nil)
	rec2 := httptest.NewRecorder()
	replayAdminReceipt(rec2, req2, rawBig, fp)
	if rec2.Code != http.StatusConflict || rec2.Header().Get("X-TreeSync-Error") != "REQUEST_RESULT_UNAVAILABLE" {
		t.Fatalf("expected 409 REQUEST_RESULT_UNAVAILABLE for oversized gzip replay, got %d hdr=%q bodyLen=%d",
			rec2.Code, rec2.Header().Get("X-TreeSync-Error"), rec2.Body.Len())
	}
}

// TestRound7_InteractiveAuditOrphanDirSwept verifies that sweepRepairTemp removes unlocked
// orphaned interactive-audit/proc-* directories while preserving an active process's locked dir.
func TestRound7_InteractiveAuditOrphanDirSwept(t *testing.T) {
	source, _, _ := snapshotAgents(t)
	tuning := source.Tuning()
	tuning.RepairTempDir = t.TempDir()
	source.SetTuning(tuning)

	// Create our live locked interactive-audit proc-* dir.
	liveDir := source.InteractiveAuditTempDir()
	if !strings.Contains(filepath.Base(liveDir), "proc-") {
		t.Fatalf("expected per-process proc-* dir, got %q", liveDir)
	}

	// Create a simulated dead-process orphan proc-* dir (unlocked).
	parentDir := filepath.Dir(liveDir)
	orphanDir := filepath.Join(parentDir, "proc-dead-orphan")
	if err := os.MkdirAll(orphanDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(orphanDir, "audit-leftover.sqlite"), []byte("stale"), 0600); err != nil {
		t.Fatal(err)
	}

	root := source.repairTempRoot(tuning)
	if _, err := sweepRepairTemp(root); err != nil {
		t.Fatalf("sweepRepairTemp: %v", err)
	}

	if _, err := os.Stat(orphanDir); !os.IsNotExist(err) {
		t.Fatalf("expected unlocked orphan interactive-audit dir to be swept, stat err=%v", err)
	}
	if _, err := os.Stat(liveDir); err != nil {
		t.Fatalf("expected live locked interactive-audit dir to be preserved, stat err=%v", err)
	}

	// Closing the agent releases the lock and removes its proc-* directory.
	source.closeInteractiveAuditTempDir()
	if _, err := os.Stat(liveDir); !os.IsNotExist(err) {
		t.Fatalf("expected live interactive-audit dir to be removed on close, stat err=%v", err)
	}
}

// TestRound7_SidecarGCSkipOutboxPreservesOutbox verifies SidecarRetentionConfig.SkipOutbox=true
// never prunes _sync_outbox rows even when MaxLagRetentionHours is set.
func TestRound7_SidecarGCSkipOutboxPreservesOutbox(t *testing.T) {
	ctx := context.Background()
	source, _, _ := snapshotAgents(t)
	db := source.Engine.DB()
	if _, err := db.AppendOutbox(ctx, &model.SyncEvent{
		EventID:      "ev-skip-outbox-1",
		TableName:    "orders",
		Op:           model.OpInsert,
		PKColumn:     "id",
		PKValue:      "keep-1",
		OriginNodeID: "hq",
		HLC:          source.Engine.Clock().Now(),
		AfterData:    map[string]any{"id": "keep-1", "value": "val"},
	}); err != nil {
		t.Fatal(err)
	}
	// Backdate outbox timestamp far into the past so MaxLagRetentionHours would prune it if SkipOutbox were false.
	if err := db.ExecDDL(ctx, `UPDATE _sync_outbox SET created_at = '2020-01-01 00:00:00'`); err != nil {
		t.Fatal(err)
	}
	res, err := source.Engine.PruneSidecarSafe(ctx, engine.SidecarRetentionConfig{
		SkipOutbox:         true,
		OutboxMaxRetention: time.Hour,
		AllowForceOutboxPrune: func() bool {
			return true
		},
	})
	if err != nil {
		t.Fatalf("PruneSidecarSafe(SkipOutbox=true): %v", err)
	}
	if res.OutboxDeleted != 0 {
		t.Fatalf("expected OutboxDeleted == 0 when SkipOutbox=true, got %d", res.OutboxDeleted)
	}
	evts, err := db.FetchOutboxAfter(ctx, 0, 10)
	if err != nil || len(evts) == 0 {
		t.Fatalf("expected outbox rows preserved when SkipOutbox=true, count=%d err=%v", len(evts), err)
	}
}

var _ = transport.HeaderNodeID
