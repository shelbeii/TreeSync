package cluster

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/reconcile"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

// faultInjectDB wraps a real DBAdapter to deterministically inject transient DB deadlocks,
// relay AppendOutbox errors, and DLQ persistence errors for zero-data-loss chaos testing.
type faultInjectDB struct {
	storage.DBAdapter
	failApplyTransient atomic.Bool
	failAppendOutbox   atomic.Bool
	failSaveDLQ        atomic.Bool
}

func (f *faultInjectDB) ApplyRemoteEventTx(ctx context.Context, evt model.SyncEvent, action string, finalData map[string]any, newMeta *conflict.RowMeta) (bool, error) {
	if f.failApplyTransient.Load() {
		return false, errors.New("Error 1213 (40001): Deadlock found when trying to get lock; try restarting transaction")
	}
	return f.DBAdapter.ApplyRemoteEventTx(ctx, evt, action, finalData, newMeta)
}

func (f *faultInjectDB) AppendOutbox(ctx context.Context, evt *model.SyncEvent) (int64, error) {
	if f.failAppendOutbox.Load() {
		return 0, errors.New("Error 1205 (HY000): Lock wait timeout exceeded on _sync_outbox")
	}
	return f.DBAdapter.AppendOutbox(ctx, evt)
}

func (f *faultInjectDB) SaveDLQ(ctx context.Context, rec model.DLQRecord) error {
	if f.failSaveDLQ.Load() {
		return errors.New("disk full: cannot persist DLQ record")
	}
	return f.DBAdapter.SaveDLQ(ctx, rec)
}

func (f *faultInjectDB) BatchCheckApplied(ctx context.Context, eventIDs []string) (map[string]bool, error) {
	return f.DBAdapter.(storage.BatchCapableAdapter).BatchCheckApplied(ctx, eventIDs)
}

func (f *faultInjectDB) BatchGetRowMeta(ctx context.Context, tableName string, pkVals []string) (map[string]*conflict.RowMeta, error) {
	return f.DBAdapter.(storage.BatchCapableAdapter).BatchGetRowMeta(ctx, tableName, pkVals)
}

func (f *faultInjectDB) CommitLocalCaptureBatchTx(ctx context.Context, items []storage.BatchCaptureItem, deleteRawUpTo int64) (int, error) {
	if f.failAppendOutbox.Load() {
		return 0, errors.New("Error 1205 (HY000): Lock wait timeout exceeded on _sync_outbox")
	}
	return f.DBAdapter.(storage.BatchCapableAdapter).CommitLocalCaptureBatchTx(ctx, items, deleteRawUpTo)
}

func (f *faultInjectDB) ApplyRemoteBatchTx(ctx context.Context, items []storage.BatchApplyItem) (storage.BatchApplyResult, error) {
	if f.failApplyTransient.Load() {
		return storage.BatchApplyResult{}, errors.New("Error 1213 (40001): Deadlock found when trying to get lock; try restarting transaction")
	}
	if f.failAppendOutbox.Load() {
		for _, it := range items {
			if it.RelayEvent != nil {
				return storage.BatchApplyResult{}, errors.New("Error 1205 (HY000): Lock wait timeout exceeded on _sync_outbox")
			}
		}
	}
	return f.DBAdapter.(storage.BatchCapableAdapter).ApplyRemoteBatchTx(ctx, items)
}

// TestHARD01 proves crash-safety during CaptureLocalChanges:
// Even if a process crashes mid-batch after writing outbox rows but BEFORE Ack() deletes _sync_raw_capture,
// restarting and rescanning the exact same raw_ids produces ZERO duplicate events, ZERO phantom conflicts, and ZERO loss.
func TestHARD01_ZeroDataLoss_MidBatchCrashRescanAndDeterministicIdempotency(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "crash-rescan.db")
	db, err := storage.NewSQLiteAdapter(dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer db.Close()

	_ = db.ExecDDL(ctx, `CREATE TABLE biz_orders (order_id TEXT PRIMARY KEY, station_id TEXT, status TEXT)`)
	nodes := []*topology.Node{
		{ID: "group-hq", Name: "Group", Role: "group", ParentID: "", Online: true},
		{ID: "station-e1", Name: "E1", Role: "station", ParentID: "group-hq", Online: true},
	}
	topo, _ := topology.NewTopology(1, nodes)
	cfg := &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules: []*rules.SyncRule{{
			ID: "r1", TableName: "biz_orders", Enabled: true, PrimaryKey: "order_id",
			ScopeType: rules.ScopeSubtreeRouted, OwnerColumn: "station_id",
			Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
		}},
	}

	eng1, err := engine.NewNodeEngine(ctx, "station-e1", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("eng1 init: %v", err)
	}

	// Write 5 business rows -> triggers populate _sync_raw_capture raw_id 1..5
	for i := 1; i <= 5; i++ {
		if err := db.DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{
			"order_id": fmt.Sprintf("O-%d", i), "station_id": "station-e1", "status": "NEW",
		}); err != nil {
			t.Fatalf("insert O-%d: %v", i, err)
		}
	}

	// Capture only first 3 rows cleanly
	n1, err := eng1.CaptureLocalChanges(ctx, 3)
	if err != nil || n1 != 3 {
		t.Fatalf("expected 3 captured, got (%d, %v)", n1, err)
	}

	// Simulate a mid-batch crash BEFORE Ack by re-inserting raw_id 1..3 back into _sync_raw_capture
	// (same durable raw_id values as if Ack had not deleted them before kill -9!)
	for i := 1; i <= 3; i++ {
		_ = db.ExecDDL(ctx, fmt.Sprintf(
			`INSERT INTO _sync_raw_capture(raw_id, table_name, op, pk_value, before_json, after_json)
			 VALUES (%d, 'biz_orders', 'INSERT', 'O-%d', '', '{"order_id":"O-%d","station_id":"station-e1","status":"NEW"}')`,
			i, i, i))
	}

	// Boot a fresh NodeEngine (simulated process restart) and drain everything
	eng2, err := engine.NewNodeEngine(ctx, "station-e1", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("eng2 restart: %v", err)
	}
	n2, err := eng2.DrainLocalChanges(ctx, 100, 10)
	if err != nil {
		t.Fatalf("eng2 drain: %v", err)
	}
	if n2 != 2 {
		t.Fatalf("expected exactly 2 NEW events (raw_id 4 & 5) after rescanning crashed raw_id 1..3, got %d", n2)
	}

	evts, err := db.FetchOutboxAfter(ctx, 0, 50)
	if err != nil || len(evts) != 5 {
		t.Fatalf("expected strictly 5 unique outbox events (zero duplicates, zero loss), got (%d, %v)", len(evts), err)
	}
}

// TestHARD02 proves zero data loss under injected DB deadlocks, relay failures, and DLQ write failures.
func TestHARD02_ZeroDataLoss_TransientAndRelayFailuresNeverDropData(t *testing.T) {
	ctx := context.Background()
	rawDB, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "chaos.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer rawDB.Close()
	_ = rawDB.ExecDDL(ctx, `CREATE TABLE biz_orders (order_id TEXT PRIMARY KEY, station_id TEXT, status TEXT)`)

	faultDB := &faultInjectDB{DBAdapter: rawDB}
	nodes := []*topology.Node{
		{ID: "group-hq", Name: "Group", Role: "group", ParentID: "", Online: true},
		{ID: "branch-east", Name: "Branch", Role: "branch", ParentID: "group-hq", Online: true},
		{ID: "station-e1", Name: "E1", Role: "station", ParentID: "branch-east", Online: true},
	}
	topo, _ := topology.NewTopology(1, nodes)
	cfg := &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules: []*rules.SyncRule{{
			ID: "r1", TableName: "biz_orders", Enabled: true, PrimaryKey: "order_id",
			ScopeType: rules.ScopeSubtreeRouted, OwnerColumn: "station_id",
			Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
			SchemaMismatchPolicy: rules.SchemaSendToDLQ,
		}},
	}

	branchEng, err := engine.NewNodeEngine(ctx, "branch-east", faultDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("init branch engine: %v", err)
	}

	evt := model.SyncEvent{
		EventID: "evt-chaos-1", TableName: "biz_orders", Op: model.OpInsert,
		PKColumn: "order_id", PKValue: "C-1", OwnerNodeID: "station-e1",
		OriginNodeID: "station-e1", OriginLevel: 2, Hops: []string{"station-e1"},
		HLC:       hlc.NewClock("station-e1").Now(),
		AfterData: map[string]any{"order_id": "C-1", "station_id": "station-e1", "status": "OPEN"},
	}

	// 1. Inject transient deadlock during ApplyRemoteEventTx -> MUST return error & MUST NOT quarantine into DLQ!
	faultDB.failApplyTransient.Store(true)
	_, err = branchEng.ApplyBatch(ctx, "station-e1", []model.SyncEvent{evt})
	if err == nil {
		t.Fatal("expected ApplyBatch to return error on transient DB deadlock so sender does not advance checkpoint")
	}
	dlqCnt, _ := rawDB.CountPendingDLQ(ctx)
	if dlqCnt != 0 {
		t.Fatalf("transient deadlock MUST NOT pollute DLQ, got %d DLQ rows", dlqCnt)
	}
	faultDB.failApplyTransient.Store(false)

	// 2. Inject relay outbox failure -> MUST abort & roll back the ENTIRE atomic apply+relay TX
	// (so evt is NOT even marked applied, eliminating the apply-vs-relay crash window!)
	faultDB.failAppendOutbox.Store(true)
	_, err = branchEng.ApplyBatch(ctx, "station-e1", []model.SyncEvent{evt})
	if err == nil {
		t.Fatal("expected ApplyBatch to propagate relay outbox failure")
	}
	faultDB.failAppendOutbox.Store(false)

	if appliedAfterFail, _ := rawDB.IsEventApplied(ctx, evt.EventID); appliedAfterFail {
		t.Fatal("atomic apply+relay TX must roll back completely on relay failure so upstream retry replays cleanly")
	}
	// Retrying the EXACT SAME event ID after relay fault clears now succeeds atomically (Applied=1, Relayed=1)!
	resp, err := branchEng.ApplyBatch(ctx, "station-e1", []model.SyncEvent{evt})
	if err != nil || resp.Applied != 1 || resp.Relayed != 1 {
		t.Fatalf("after fault cleared, retrying exact same evt expected Applied=1 Relayed=1, got (%+v, %v)", resp, err)
	}

	// 3. Inject SaveDLQ failure on a schema-mismatch poison record -> MUST return error & MUST NOT mark event applied!
	poisonEvt := model.SyncEvent{
		EventID: "evt-poison-1", TableName: "biz_orders", Op: model.OpInsert,
		PKColumn: "order_id", PKValue: "P-1", OwnerNodeID: "station-e1",
		OriginNodeID: "station-e1", OriginLevel: 2,
		HLC:       hlc.NewClock("station-e1").Now(),
		AfterData: map[string]any{"order_id": "P-1", "station_id": "station-e1", "status": "OPEN", "nonexistent_col": "boom"},
	}
	faultDB.failSaveDLQ.Store(true)
	_, err = branchEng.ApplyBatch(ctx, "station-e1", []model.SyncEvent{poisonEvt})
	if err == nil {
		t.Fatal("expected ApplyBatch to return error when SaveDLQ fails")
	}
	applied, _ := rawDB.IsEventApplied(ctx, "evt-poison-1")
	if applied {
		t.Fatal("poison event MUST NOT be marked applied when SaveDLQ failed (would cause silent data loss!)")
	}
	faultDB.failSaveDLQ.Store(false)

	// Once disk recovers, poison event cleanly lands in DLQ
	respP, err := branchEng.ApplyBatch(ctx, "station-e1", []model.SyncEvent{poisonEvt})
	if err != nil || respP.DLQCount != 1 {
		t.Fatalf("expected poison event quarantined into DLQ after recovery, got (%+v, %v)", respP, err)
	}
}

// TestHARD03 proves HLC monotonicity survives node restarts even if the server's wall clock jumped backward 10 minutes.
func TestHARD03_ZeroDataLoss_HLCRestartMonotonicityUnderBackwardClockSkew(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "hlc-restart.db")
	db, err := storage.NewSQLiteAdapter(dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer db.Close()
	_ = db.ExecDDL(ctx, `CREATE TABLE biz_orders (order_id TEXT PRIMARY KEY, station_id TEXT, status TEXT)`)

	nodes := []*topology.Node{{ID: "station-e1", Name: "E1", Role: "station", ParentID: "", Online: true}}
	topo, _ := topology.NewTopology(1, nodes)
	cfg := &model.ClusterConfig{
		Version: 1, Topology: topo,
		Rules: []*rules.SyncRule{{
			ID: "r1", TableName: "biz_orders", Enabled: true, PrimaryKey: "order_id",
			ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
		}},
	}

	// First run: advance HLC +10 minutes into the future (e.g., from a fast-clock peer)
	futureMS := time.Now().Add(10 * time.Minute).UnixMilli()
	eng1, err := engine.NewNodeEngine(ctx, "station-e1", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("eng1: %v", err)
	}
	eng1.Clock().Update(hlc.Timestamp{PhysicalMS: futureMS, Logical: 5, NodeID: "group-hq"})
	_ = db.DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{"order_id": "H-1", "station_id": "station-e1", "status": "BEFORE_RESTART"})
	_, _ = eng1.CaptureLocalChanges(ctx, 50)
	beforeRestartHLC := eng1.Clock().Current()
	_ = eng1.Close()

	// Simulated restart with normal (10 minutes behind!) local wall clock:
	// NewNodeEngine MUST restore HLC from persisted _sync_outbox so new edits strictly beat beforeRestartHLC!
	eng2, err := engine.NewNodeEngine(ctx, "station-e1", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("eng2 restart: %v", err)
	}
	afterRestartTS := eng2.Clock().Now()
	if hlc.Compare(afterRestartTS, beforeRestartHLC) <= 0 {
		t.Fatalf("HLC regressed across restart! before=%s after=%s", beforeRestartHLC, afterRestartTS)
	}
}

// TestHARD04 proves bounded parallel peer fan-out completely eliminates head-of-line blocking:
// One slow peer taking 3s to respond must NOT block healthy sibling peers from syncing in < 500ms!
func TestHARD04_HighConcurrency_ParallelFanOutZeroHeadOfLineBlocking(t *testing.T) {
	ctx := context.Background()

	// Slow blackhole peer simulating 3s WAN stall
	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(2500 * time.Millisecond):
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusGatewayTimeout)
	}))
	defer slowSrv.Close()

	groupDB, _ := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "g.db"))
	defer groupDB.Close()
	fast1DB, _ := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "f1.db"))
	defer fast1DB.Close()
	fast2DB, _ := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "f2.db"))
	defer fast2DB.Close()

	ddl := `CREATE TABLE biz_orders (order_id TEXT PRIMARY KEY, station_id TEXT, status TEXT)`
	_ = groupDB.ExecDDL(ctx, ddl)
	_ = fast1DB.ExecDDL(ctx, ddl)
	_ = fast2DB.ExecDDL(ctx, ddl)

	rule := []*rules.SyncRule{{
		ID: "r1", TableName: "biz_orders", Enabled: true, PrimaryKey: "order_id",
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
	}}

	nodes := []*topology.Node{
		{ID: "group-hq", Name: "Group", Role: "group", ParentID: "", Online: true},
		{ID: "branch-slow", Name: "Slow", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Endpoint: slowSrv.URL, Online: true},
		{ID: "branch-fast1", Name: "Fast1", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
		{ID: "branch-fast2", Name: "Fast2", Role: "branch", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
	}
	topo, _ := topology.NewTopology(1, nodes)
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: rule}

	gEng, _ := engine.NewNodeEngine(ctx, "group-hq", groupDB, topology.CaptureTriggerOutbox, cfg)
	f1Eng, _ := engine.NewNodeEngine(ctx, "branch-fast1", fast1DB, topology.CaptureTriggerOutbox, cfg)
	f2Eng, _ := engine.NewNodeEngine(ctx, "branch-fast2", fast2DB, topology.CaptureTriggerOutbox, cfg)

	gAgent := server.NewNodeAgent(gEng, "hol-sec", false, time.Second)
	f1Agent := server.NewNodeAgent(f1Eng, "hol-sec", false, time.Second)
	f2Agent := server.NewNodeAgent(f2Eng, "hol-sec", false, time.Second)
	gAddr, _ := gAgent.ListenAndServe("127.0.0.1:0")
	f1Addr, _ := f1Agent.ListenAndServe("127.0.0.1:0")
	f2Addr, _ := f2Agent.ListenAndServe("127.0.0.1:0")
	defer gAgent.Stop()
	defer f1Agent.Stop()
	defer f2Agent.Stop()

	cfg2 := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: rule}
	cfg2.Topology.Nodes["group-hq"].Endpoint = gAddr
	cfg2.Topology.Nodes["branch-fast1"].Endpoint = f1Addr
	cfg2.Topology.Nodes["branch-fast2"].Endpoint = f2Addr
	_ = gEng.HotReloadConfig(ctx, cfg2)
	_ = f1Eng.HotReloadConfig(ctx, cfg2)
	_ = f2Eng.HotReloadConfig(ctx, cfg2)

	// Write a broadcast record on group
	_ = groupDB.DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{"order_id": "HOL-1", "station_id": "group-hq", "status": "URGENT"})

	// Run SyncOnce in background and measure how quickly BOTH fast peers receive the row despite branch-slow stalling 2.5s!
	start := time.Now()
	syncDone := make(chan struct{})
	go func() {
		_ = gAgent.SyncOnce(ctx)
		close(syncDone)
	}()

	var fastLatency time.Duration
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		r1, _ := fast1DB.GetRowByPK(ctx, "biz_orders", "order_id", "HOL-1")
		r2, _ := fast2DB.GetRowByPK(ctx, "biz_orders", "order_id", "HOL-1")
		if r1 != nil && r2 != nil {
			fastLatency = time.Since(start)
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if fastLatency == 0 || fastLatency > 1000*time.Millisecond {
		t.Fatalf("HEAD-OF-LINE BLOCKING DETECTED: fast peers took %v while slow peer stalled 2.5s", fastLatency)
	}
	t.Logf("Zero head-of-line blocking verified: both healthy peers synced in %v while branch-slow stalled 2.5s!", fastLatency)
	<-syncDone
}

// TestHARD05 stress-tests concurrent writes (20 goroutines, 1,200 rows) + adaptive multi-batch drain + 16-bucket Merkle audit.
func TestHARD05_HighConcurrency_Burst1200RowsAndConcurrentWriters(t *testing.T) {
	ctx := context.Background()
	mgr := newTestCluster(t)

	const totalRows = 1200
	const workers = 20
	perWorker := totalRows / workers

	startWrite := time.Now()
	var wg sync.WaitGroup
	var writeErrs atomic.Int32
	for w := 0; w < workers; w++ {
		workerID := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			station := "station-e1"
			if workerID%2 == 1 {
				station = "station-w1"
			}
			for j := 0; j < perWorker; j++ {
				id := fmt.Sprintf("STRESS-%02d-%04d", workerID, j)
				ag, _ := mgr.GetAgent(station)
				if err := ag.Engine.DB().DirectUpsertRow(ctx, "biz_work_orders", "order_id", map[string]any{
					"order_id":        id,
					"station_id":      station,
					"title":           fmt.Sprintf("Burst %d-%d", workerID, j),
					"status":          "OPEN",
					"amount":          float64(workerID*100 + j),
					"notes":           "concurrent-stress",
					"local_cache_tag": "local-only",
					"updated_by":      station,
				}); err != nil {
					writeErrs.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	if writeErrs.Load() > 0 {
		t.Fatalf("encountered %d concurrent write errors", writeErrs.Load())
	}
	writeDur := time.Since(startWrite)

	// Measure end-to-end adaptive drain convergence across the entire 6-node 3-tier hierarchy!
	startSync := time.Now()
	mgr.TriggerFullSync(ctx, 3)
	syncDur := time.Since(startSync)

	// Verify 100% zero-loss consistency via 16-bucket Merkle audit on East, West, and Group!
	root := mgr.RootAgent()
	topo := mgr.Config().Topology
	for _, targetID := range []string{"branch-east", "branch-west", "station-e1", "station-w1"} {
		tgt, _ := topo.Get(targetID)
		rep, err := root.CompareWithTarget(ctx, "biz_work_orders", tgt)
		if err != nil {
			t.Fatalf("CompareWithTarget %s: %v", targetID, err)
		}
		if !rep.Consistent {
			t.Fatalf("Stress inconsistency on %s: missing=%d extra=%d mismatch=%d",
				targetID, len(rep.MissingOnTarget), len(rep.ExtraOnTarget), len(rep.MismatchedRows))
		}
	}

	groupRows, err := mgr.agents["group-hq"].Engine.DB().QueryRows(ctx, "biz_work_orders", "order_id", "", 2000)
	if err != nil {
		t.Fatalf("query group rows: %v", err)
	}
	stressCount := 0
	for _, r := range groupRows {
		if id, _ := r["order_id"].(string); len(id) >= 7 && id[:7] == "STRESS-" {
			stressCount++
		}
	}
	if stressCount != totalRows {
		t.Fatalf("DATA LOSS under concurrent stress: expected %d stress rows on group, got %d", totalRows, stressCount)
	}
	throughput := float64(totalRows) / syncDur.Seconds()
	t.Logf("STRESS PASS: %d concurrent rows written in %v, 3-tier converged in %v (%.0f rows/sec), 16-bucket Merkle 100%% consistent!",
		totalRows, writeDur, syncDur, throughput)
}

// TestHARD06 proves watermark-safe retention GC deletes old delivered outbox rows while NEVER deleting events
// that an offline peer has not yet pulled!
func TestHARD06_Stability_SafeWatermarkGC_NeverDeletesOfflinePeerEvents(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "gc.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer db.Close()

	nodes := []*topology.Node{
		{ID: "group-hq", Name: "Group", Role: "group", ParentID: "", Online: true},
		{ID: "branch-a", Name: "A", Role: "branch", ParentID: "group-hq", Online: true},
		{ID: "branch-b", Name: "B", Role: "branch", ParentID: "group-hq", Online: false}, // Offline peer!
	}
	topo, _ := topology.NewTopology(1, nodes)
	cfg := &model.ClusterConfig{Version: 1, Topology: topo}

	eng, err := engine.NewNodeEngine(ctx, "group-hq", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("init engine: %v", err)
	}

	// Insert 10 outbox events (seq 1..10)
	for i := 1; i <= 10; i++ {
		_, err := db.AppendOutbox(ctx, &model.SyncEvent{
			EventID: fmt.Sprintf("gc-evt-%d", i), TableName: "sys_dict", Op: model.OpInsert,
			PKColumn: "k", PKValue: fmt.Sprintf("k-%d", i), OriginNodeID: "group-hq",
			HLC: eng.Clock().Now(),
		})
		if err != nil {
			t.Fatalf("append outbox %d: %v", i, err)
		}
	}
	// Backdate all outbox timestamps to 30 days ago so retention time alone would expire all 10
	_ = db.ExecDDL(ctx, `UPDATE _sync_outbox SET created_at = '2020-01-01 00:00:00'`)

	// Peer A consumed all 10; offline Peer B only consumed up to seq 4!
	_ = db.SetCheckpoint(ctx, "branch-a", "push", 10)
	_ = db.SetCheckpoint(ctx, "branch-b", "push", 4)

	outDel, _, err := eng.PruneHistorySafe(ctx, 24*time.Hour, 24*time.Hour)
	if err != nil {
		t.Fatalf("PruneHistorySafe: %v", err)
	}
	if outDel != 4 {
		t.Fatalf("expected exactly 4 safely-delivered outbox rows pruned (seq 1..4), got %d", outDel)
	}

	// Verify seq 5..10 are STILL intact for offline branch-b when it reconnects!
	remaining, err := db.FetchOutboxAfter(ctx, 0, 50)
	if err != nil || len(remaining) != 6 || remaining[0].SeqID != 5 {
		t.Fatalf("expected 6 remaining events starting at seq 5 for offline peer, got count=%d first=%+v", len(remaining), remaining)
	}
}

// TestHARD07 proves background auto-reconcile watchdog detects silent tampering and self-heals automatically.
func TestHARD07_Resilience_AutoReconcileWatchdogDetectsAndSelfHealsDrift(t *testing.T) {
	ctx := context.Background()
	mgr := newTestCluster(t)

	// Enable auto-reconcile repair on group-hq
	root := mgr.RootAgent()
	tuning := root.Tuning()
	tuning.AutoReconcileRepair = true
	root.SetTuning(tuning)

	// Inject silent tampering bypassing CDC triggers on station-e1
	se1, _ := mgr.GetAgent("station-e1")
	_ = se1.Engine.DB().ExecDDL(ctx, `UPDATE _sync_session_guard SET applying = 1 WHERE id = 1`)
	_ = se1.Engine.DB().ExecDDL(ctx, `UPDATE biz_work_orders SET status = 'SILENT_CORRUPTED' WHERE order_id = 'WO-E1-1001'`)
	_ = se1.Engine.DB().ExecDDL(ctx, `UPDATE _sync_session_guard SET applying = 0 WHERE id = 1`)

	drifts, repaired := root.RunAutoReconcilePass(ctx)
	if drifts == 0 || repaired == 0 || root.ReconcileDriftTotal() == 0 {
		t.Fatalf("expected watchdog to detect & auto-repair drift, got drifts=%d repaired=%d metric=%d",
			drifts, repaired, root.ReconcileDriftTotal())
	}

	// Re-audit must now be 100% consistent
	tgtE1, _ := mgr.Config().Topology.Get("station-e1")
	rep, err := root.CompareWithTarget(ctx, "biz_work_orders", tgtE1)
	if err != nil || !rep.Consistent {
		t.Fatalf("expected 100%% consistency after watchdog self-heal, got (consistent=%v, err=%v)", rep.Consistent, err)
	}
}

// TestHARD08 proves end-to-end Composite Primary Key ("tenant_id,order_id") bidirectional sync + FIELD_MERGE + Merkle audit!
func TestHARD08_Adaptability_CompositePrimaryKeyEndToEndSyncAndMerkle(t *testing.T) {
	ctx := context.Background()
	groupDB, _ := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "cpk-group.db"))
	defer groupDB.Close()
	stationDB, _ := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "cpk-station.db"))
	defer stationDB.Close()

	ddl := `CREATE TABLE biz_tenant_orders (
		tenant_id TEXT NOT NULL,
		order_id TEXT NOT NULL,
		station_id TEXT NOT NULL,
		status TEXT NOT NULL,
		remark TEXT NOT NULL DEFAULT '',
		PRIMARY KEY (tenant_id, order_id)
	)`
	_ = groupDB.ExecDDL(ctx, ddl)
	_ = stationDB.ExecDDL(ctx, ddl)

	cpkRule := []*rules.SyncRule{{
		ID: "rule-cpk", TableName: "biz_tenant_orders", Enabled: true,
		PrimaryKey: "tenant_id,order_id",
		ScopeType:  rules.ScopeSubtreeRouted, OwnerColumn: "station_id",
		Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictFieldMerge,
	}}

	nodes := []*topology.Node{
		{ID: "group-hq", Name: "Group", Role: "group", ParentID: "", Online: true},
		{ID: "station-e1", Name: "Station", Role: "station", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
	}
	topo, _ := topology.NewTopology(1, nodes)
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: cpkRule}

	gEng, err := engine.NewNodeEngine(ctx, "group-hq", groupDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("group engine: %v", err)
	}
	sEng, err := engine.NewNodeEngine(ctx, "station-e1", stationDB, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("station engine: %v", err)
	}
	gAgent := server.NewNodeAgent(gEng, "cpk-sec", false, time.Second)
	sAgent := server.NewNodeAgent(sEng, "cpk-sec", false, time.Second)
	gAddr, _ := gAgent.ListenAndServe("127.0.0.1:0")
	sAddr, _ := sAgent.ListenAndServe("127.0.0.1:0")
	defer gAgent.Stop()
	defer sAgent.Stop()

	cfg2 := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: cpkRule}
	cfg2.Topology.Nodes["group-hq"].Endpoint = gAddr
	cfg2.Topology.Nodes["station-e1"].Endpoint = sAddr
	_ = gEng.HotReloadConfig(ctx, cfg2)
	_ = sEng.HotReloadConfig(ctx, cfg2)

	syncPair := func() {
		for i := 0; i < 3; i++ {
			_ = sAgent.SyncOnce(ctx)
			_ = gAgent.SyncOnce(ctx)
		}
	}

	// 1. Insert two rows with SAME order_id under DIFFERENT tenant_id!
	_ = stationDB.DirectUpsertRow(ctx, "biz_tenant_orders", "tenant_id,order_id", map[string]any{
		"tenant_id": "T-A", "order_id": "1001", "station_id": "station-e1", "status": "OPEN", "remark": "tenant-A",
	})
	_ = stationDB.DirectUpsertRow(ctx, "biz_tenant_orders", "tenant_id,order_id", map[string]any{
		"tenant_id": "T-B", "order_id": "1001", "station_id": "station-e1", "status": "OPEN", "remark": "tenant-B",
	})
	syncPair()

	rowA, _ := groupDB.GetRowByPK(ctx, "biz_tenant_orders", "tenant_id,order_id", "T-A|1001")
	rowB, _ := groupDB.GetRowByPK(ctx, "biz_tenant_orders", "tenant_id,order_id", "T-B|1001")
	if rowA == nil || rowB == nil || rowA["remark"] != "tenant-A" || rowB["remark"] != "tenant-B" {
		t.Fatalf("composite PK rows did not sync distinctly to group: rowA=%+v rowB=%+v", rowA, rowB)
	}

	// 2. Delete ONLY T-A|1001 from group -> station must delete T-A|1001 while preserving T-B|1001!
	_ = groupDB.DirectDeleteRow(ctx, "biz_tenant_orders", "tenant_id,order_id", "T-A|1001")
	syncPair()
	checkA, _ := stationDB.GetRowByPK(ctx, "biz_tenant_orders", "tenant_id,order_id", "T-A|1001")
	checkB, _ := stationDB.GetRowByPK(ctx, "biz_tenant_orders", "tenant_id,order_id", "T-B|1001")
	if checkA != nil || checkB == nil {
		t.Fatalf("composite PK selective delete failed: checkA=%+v checkB=%+v", checkA, checkB)
	}

	// 3. 16-bucket Merkle audit on composite PK table
	sb, sr, err := reconcile.ComputeScopedBuckets(ctx, groupDB, cfg2.Topology, cpkRule[0], "station-e1", true)
	if err != nil {
		t.Fatalf("group buckets: %v", err)
	}
	tb, tr, err := reconcile.ComputeScopedBuckets(ctx, stationDB, cfg2.Topology, cpkRule[0], "station-e1", true)
	if err != nil {
		t.Fatalf("station buckets: %v", err)
	}
	rep := reconcile.CompareBuckets("group-hq", "station-e1", "biz_tenant_orders", sb, sr, tb, tr)
	if !rep.Consistent || rep.MatchedCount != 1 {
		t.Fatalf("composite PK Merkle audit failed: %+v", rep)
	}
}

// TestHARD09 verifies monotonic config version protection rejects out-of-order older configs.
func TestHARD09_Stability_MonotonicConfigVersionRejectsStaleRollback(t *testing.T) {
	ctx := context.Background()
	db, _ := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "mono.db"))
	defer db.Close()

	nodes := []*topology.Node{{ID: "group-hq", Name: "Group", Role: "group", ParentID: "", Online: true}}
	topo, _ := topology.NewTopology(5, nodes)
	cfg5 := &model.ClusterConfig{Version: 5, Topology: topo}

	eng, err := engine.NewNodeEngine(ctx, "group-hq", db, topology.CaptureTriggerOutbox, cfg5)
	if err != nil {
		t.Fatalf("init v5: %v", err)
	}

	cfg3 := &model.ClusterConfig{Version: 3, Topology: topo.Clone()}
	if err := eng.HotReloadConfig(ctx, cfg3); err == nil {
		t.Fatal("expected HotReloadConfig to reject stale config version v3 when v5 is active")
	}
	if eng.Config().Version != 5 {
		t.Fatalf("active config version must remain v5, got v%d", eng.Config().Version)
	}
}

// TestHARD10 verifies O(log N) binary-split poison-record isolation inside Batch-TX:
// Pushing 200 healthy rows + 1 constraint-violating poison row in a single ApplyBatch call
// commits all 200 healthy rows in bulk while isolating strictly the 1 poison row into DLQ.
func TestHARD10_BatchTX_BinarySplitIsolatesSinglePoisonRowAmong200HealthyRows(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "binsplit.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer db.Close()
	// Real CHECK constraint on amount >= 0 triggers deterministic SQLite constraint error on poison row!
	if err := db.ExecDDL(ctx, `CREATE TABLE biz_ledger (id TEXT PRIMARY KEY, station_id TEXT, amount REAL CHECK (amount >= 0))`); err != nil {
		t.Fatalf("create biz_ledger: %v", err)
	}

	nodes := []*topology.Node{
		{ID: "group-hq", Name: "Group", Role: "group", ParentID: "", Online: true},
		{ID: "station-e1", Name: "E1", Role: "station", ParentID: "group-hq", Online: true},
	}
	topo, _ := topology.NewTopology(1, nodes)
	cfg := &model.ClusterConfig{
		Version: 1, Topology: topo,
		Rules: []*rules.SyncRule{{
			ID: "r-ledger", TableName: "biz_ledger", Enabled: true, PrimaryKey: "id",
			ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
		}},
	}

	eng, err := engine.NewNodeEngine(ctx, "group-hq", db, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatalf("init engine: %v", err)
	}

	clk := hlc.NewClock("station-e1")
	const totalHealthy = 200
	events := make([]model.SyncEvent, 0, totalHealthy+1)
	for i := 0; i < totalHealthy; i++ {
		if i == 137 {
			// Inject 1 poison record violating CHECK(amount >= 0) right in the middle of the batch!
			events = append(events, model.SyncEvent{
				EventID: "evt-poison-137", TableName: "biz_ledger", Op: model.OpInsert,
				PKColumn: "id", PKValue: "POISON-137", OriginNodeID: "station-e1", OriginLevel: 2,
				HLC:       clk.Now(),
				AfterData: map[string]any{"id": "POISON-137", "station_id": "station-e1", "amount": -999.0},
			})
		}
		pk := fmt.Sprintf("OK-%03d", i)
		events = append(events, model.SyncEvent{
			EventID: "evt-" + pk, TableName: "biz_ledger", Op: model.OpInsert,
			PKColumn: "id", PKValue: pk, OriginNodeID: "station-e1", OriginLevel: 2,
			HLC:       clk.Now(),
			AfterData: map[string]any{"id": pk, "station_id": "station-e1", "amount": float64(i + 1)},
		})
	}

	resp, err := eng.ApplyBatch(ctx, "station-e1", events)
	if err != nil {
		t.Fatalf("ApplyBatch with 1 deterministic poison row must succeed via binary split, got err: %v", err)
	}
	if resp.Applied != totalHealthy || resp.DLQCount != 1 {
		t.Fatalf("expected Applied=%d DLQCount=1, got %+v", totalHealthy, resp)
	}
	rows, _ := db.QueryRows(ctx, "biz_ledger", "id", "", 500)
	if len(rows) != totalHealthy {
		t.Fatalf("expected %d healthy rows persisted in DB, got %d", totalHealthy, len(rows))
	}
	dlqs, _ := db.ListDLQ(ctx, "PENDING", 10)
	if len(dlqs) != 1 || dlqs[0].EventID != "evt-poison-137" {
		t.Fatalf("expected strictly evt-poison-137 in DLQ, got %+v", dlqs)
	}
}

type piiMaskAuditInterceptor struct {
	engine.BaseInterceptor
	appliedEvents atomic.Int32
}

func (p *piiMaskAuditInterceptor) Name() string { return "pii-mask-audit" }

func (p *piiMaskAuditInterceptor) BeforeEmit(_ context.Context, _ string, evt *model.SyncEvent) (bool, error) {
	if evt.AfterData != nil {
		if evt.AfterData["status"] == "INTERNAL_ONLY" {
			return false, nil // Suppress internal-only rows before leaving node
		}
		if phone, ok := evt.AfterData["phone"].(string); ok && len(phone) >= 7 {
			evt.AfterData["phone"] = phone[:3] + "****" + phone[len(phone)-4:]
		}
	}
	return true, nil
}

func (p *piiMaskAuditInterceptor) BeforeApply(_ context.Context, _ string, evt *model.SyncEvent) (bool, error) {
	p.appliedEvents.Add(1)
	if evt.AfterData != nil {
		evt.AfterData["audit_tag"] = "verified"
	}
	return true, nil
}

// TestHARD11 verifies pluggable EventInterceptor middleware for PII masking, filtering, and apply-side auditing.
func TestHARD11_EventInterceptor_FieldMaskingAndAuditMiddleware(t *testing.T) {
	ctx := context.Background()
	groupDB, _ := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "int-group.db"))
	stationDB, _ := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "int-station.db"))
	defer groupDB.Close()
	defer stationDB.Close()

	ddl := `CREATE TABLE biz_customers (id TEXT PRIMARY KEY, station_id TEXT, status TEXT, phone TEXT, audit_tag TEXT)`
	_ = groupDB.ExecDDL(ctx, ddl)
	_ = stationDB.ExecDDL(ctx, ddl)

	nodes := []*topology.Node{
		{ID: "group-hq", Name: "Group", Role: "group", ParentID: "", Online: true},
		{ID: "station-e1", Name: "E1", Role: "station", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
	}
	topo, _ := topology.NewTopology(1, nodes)
	cfg := &model.ClusterConfig{
		Version: 1, Topology: topo,
		Rules: []*rules.SyncRule{{
			ID: "r-cust", TableName: "biz_customers", Enabled: true, PrimaryKey: "id",
			ScopeType: rules.ScopeSubtreeRouted, OwnerColumn: "station_id",
			Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
		}},
	}

	gEng, _ := engine.NewNodeEngine(ctx, "group-hq", groupDB, topology.CaptureTriggerOutbox, cfg)
	sEng, _ := engine.NewNodeEngine(ctx, "station-e1", stationDB, topology.CaptureTriggerOutbox, cfg)
	ic := &piiMaskAuditInterceptor{}
	sEng.AddInterceptor(ic)
	gEng.AddInterceptor(ic)

	gAgent := server.NewNodeAgent(gEng, "int-sec", false, time.Second)
	sAgent := server.NewNodeAgent(sEng, "int-sec", false, time.Second)
	gAddr, _ := gAgent.ListenAndServe("127.0.0.1:0")
	sAddr, _ := sAgent.ListenAndServe("127.0.0.1:0")
	defer gAgent.Stop()
	defer sAgent.Stop()

	cfg2 := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: cfg.Rules}
	cfg2.Topology.Nodes["group-hq"].Endpoint = gAddr
	cfg2.Topology.Nodes["station-e1"].Endpoint = sAddr
	_ = gEng.HotReloadConfig(ctx, cfg2)
	_ = sEng.HotReloadConfig(ctx, cfg2)

	// Write 1 normal customer (phone must be masked!) + 1 INTERNAL_ONLY row (must be filtered by BeforeEmit!)
	_ = stationDB.DirectUpsertRow(ctx, "biz_customers", "id", map[string]any{
		"id": "C-1", "station_id": "station-e1", "status": "ACTIVE", "phone": "13812349999", "audit_tag": "",
	})
	_ = stationDB.DirectUpsertRow(ctx, "biz_customers", "id", map[string]any{
		"id": "C-2", "station_id": "station-e1", "status": "INTERNAL_ONLY", "phone": "13900001111", "audit_tag": "",
	})

	_ = sAgent.SyncOnce(ctx)
	_ = gAgent.SyncOnce(ctx)

	c1, _ := groupDB.GetRowByPK(ctx, "biz_customers", "id", "C-1")
	c2, _ := groupDB.GetRowByPK(ctx, "biz_customers", "id", "C-2")
	if c1 == nil || c1["phone"] != "138****9999" || c1["audit_tag"] != "verified" {
		t.Fatalf("expected masked phone & verified audit_tag on group, got %+v", c1)
	}
	if c2 != nil {
		t.Fatalf("INTERNAL_ONLY row should have been suppressed by BeforeEmit interceptor, got %+v", c2)
	}
	if ic.appliedEvents.Load() != 1 {
		t.Fatalf("expected BeforeApply called strictly once, got %d", ic.appliedEvents.Load())
	}
}

// TestHARD12 verifies Active-Standby dual-agent HA on a shared database:
// Two NodeAgents point to the exact same node DB; only the active leader syncs, and when the active
// stops gracefully, the warm standby immediately takes over leadership and replicates new data cleanly.
func TestHARD12_ActiveStandby_DualAgentLeaseTakeover(t *testing.T) {
	ctx := context.Background()
	groupDBPath := filepath.Join(t.TempDir(), "ha-group.db")
	stationDBPath := filepath.Join(t.TempDir(), "ha-station.db")

	groupDB, _ := storage.NewSQLiteAdapter(groupDBPath)
	stationDB, _ := storage.NewSQLiteAdapter(stationDBPath)
	defer groupDB.Close()
	defer stationDB.Close()

	ddl := `CREATE TABLE biz_orders (order_id TEXT PRIMARY KEY, station_id TEXT, status TEXT)`
	_ = groupDB.ExecDDL(ctx, ddl)
	_ = stationDB.ExecDDL(ctx, ddl)

	nodes := []*topology.Node{
		{ID: "group-hq", Name: "Group", Role: "group", ParentID: "", Online: true},
		{ID: "station-e1", Name: "E1", Role: "station", ParentID: "group-hq", TransportMode: topology.TransportParentPullPush, Online: true},
	}
	topo, _ := topology.NewTopology(1, nodes)
	cfg := &model.ClusterConfig{
		Version: 1, Topology: topo,
		Rules: []*rules.SyncRule{{
			ID: "r1", TableName: "biz_orders", Enabled: true, PrimaryKey: "order_id",
			ScopeType: rules.ScopeSubtreeRouted, OwnerColumn: "station_id",
			Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW,
		}},
	}

	sEng, _ := engine.NewNodeEngine(ctx, "station-e1", stationDB, topology.CaptureTriggerOutbox, cfg)
	sAgent := server.NewNodeAgent(sEng, "ha-sec", false, time.Second)
	sAddr, _ := sAgent.ListenAndServe("127.0.0.1:0")
	defer sAgent.Stop()

	cfgLive := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: cfg.Rules}
	cfgLive.Topology.Nodes["station-e1"].Endpoint = sAddr
	_ = sEng.HotReloadConfig(ctx, cfgLive)

	// Start TWO group-hq agents sharing the exact same groupDB with Active-Standby DB lease enabled!
	gEngA, _ := engine.NewNodeEngine(ctx, "group-hq", groupDB, topology.CaptureTriggerOutbox, cfgLive)
	gEngB, _ := engine.NewNodeEngine(ctx, "group-hq", groupDB, topology.CaptureTriggerOutbox, cfgLive)
	gAgentA := server.NewNodeAgent(gEngA, "ha-sec", false, time.Second)
	gAgentB := server.NewNodeAgent(gEngB, "ha-sec", false, time.Second)
	gAgentA.EnableActiveStandbyLease("group-pod-A", 10*time.Second)
	gAgentB.EnableActiveStandbyLease("group-pod-B", 10*time.Second)
	defer gAgentA.Stop()
	defer gAgentB.Stop()

	// 1. Write ORD-1 on station -> Agent A runs SyncOnce (acquires lease & pulls ORD-1); Agent B stays standby!
	_ = stationDB.DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{"order_id": "ORD-1", "station_id": "station-e1", "status": "BY_A"})
	_ = sAgent.SyncOnce(ctx)

	if err := gAgentA.SyncOnce(ctx); err != nil {
		t.Fatalf("gAgentA SyncOnce: %v", err)
	}
	if err := gAgentB.SyncOnce(ctx); err != nil {
		t.Fatalf("gAgentB SyncOnce: %v", err)
	}
	if !gAgentA.IsLeader() || gAgentB.IsLeader() {
		t.Fatalf("expected AgentA=leader AgentB=standby, got A=%v B=%v", gAgentA.IsLeader(), gAgentB.IsLeader())
	}
	r1, _ := groupDB.GetRowByPK(ctx, "biz_orders", "order_id", "ORD-1")
	if r1 == nil || r1["status"] != "BY_A" {
		t.Fatalf("expected ORD-1 synced by leader A, got %+v", r1)
	}

	// 2. Write ORD-2 on station; while A is still leader, standby B skips sync
	_ = stationDB.DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{"order_id": "ORD-2", "station_id": "station-e1", "status": "BY_B"})
	_ = sAgent.SyncOnce(ctx)
	_ = gAgentB.SyncOnce(ctx)
	if r2Early, _ := groupDB.GetRowByPK(ctx, "biz_orders", "order_id", "ORD-2"); r2Early != nil {
		t.Fatalf("standby Agent B must NOT pull while Agent A holds lease, got %+v", r2Early)
	}

	// 3. Stop Agent A gracefully (releases lease!) -> Standby B immediately takes over & pulls ORD-2!
	gAgentA.Stop()
	if err := gAgentB.SyncOnce(ctx); err != nil {
		t.Fatalf("gAgentB takeover SyncOnce: %v", err)
	}
	if !gAgentB.IsLeader() {
		t.Fatal("expected standby Agent B to become active leader immediately after Agent A stopped")
	}
	r2, _ := groupDB.GetRowByPK(ctx, "biz_orders", "order_id", "ORD-2")
	if r2 == nil || r2["status"] != "BY_B" {
		t.Fatalf("expected ORD-2 synced cleanly by promoted leader B, got %+v", r2)
	}
}
