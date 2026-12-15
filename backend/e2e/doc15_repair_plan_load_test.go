//go:build dbmatrix && loadbaseline

package e2e

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func TestLoadRepairDensePlan(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	const table = "repair_dense"
	rows := loadParam(t, "TREESYNC_REPAIR_PLAN_ROWS", 60000, 300, 240000)
	dsn, _ := bootLoadPostgres(t, coldMySQLFixture{ctx: ctx, t: t})
	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true},
		{ID: "east", Role: "branch", ParentID: "hq", Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	rule := &rules.SyncRule{ID: table, TableName: table, PrimaryKey: "id", Enabled: true,
		ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: []*rules.SyncRule{rule}}
	active := topo.Clone()
	active.Version++
	var agents []*server.NodeAgent
	var databases []*storage.PostgresAdapter
	for _, node := range []string{"hq", "east"} {
		schema := "repair_" + node
		db, err := storage.NewPostgresAdapterWithAdapterOptions(storage.AdapterOptions{
			DSN: dsn, BizSchema: schema, MetaDB: schema + "_meta", MaxOpenConns: 6, MaxIdleConns: 6,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		qualified := schema + "." + table
		loadSQL(t, ctx, db, "CREATE SCHEMA "+schema, "CREATE TABLE "+qualified+" (id BIGINT PRIMARY KEY, payload TEXT NOT NULL)")
		if node == "hq" {
			loadSQL(t, ctx, db, fmt.Sprintf("INSERT INTO %s SELECT id, repeat(md5(id::text),32) FROM generate_series(1,%d) AS id", qualified, rows))
		}
		eng, err := engine.NewNodeEngine(ctx, node, db, topology.CaptureTriggerOutbox, cfg)
		if err != nil {
			t.Fatal(err)
		}
		agent := server.NewNodeAgent(eng, "doc15-dense-repair", false, time.Hour)
		t.Cleanup(agent.Stop)
		addr, err := agent.ListenAndServe("127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		active.Nodes[node].Endpoint = addr
		agents = append(agents, agent)
		databases = append(databases, db)
	}
	cfg = &model.ClusterConfig{Version: active.Version, Topology: active, Rules: cfg.Rules}
	for _, agent := range agents {
		if err := agent.Engine.HotReloadConfig(ctx, cfg); err != nil {
			t.Fatal(err)
		}
	}
	const id = "dense-repair-plan"
	if os.Getenv("TREESYNC_REPAIR_PLAN_QUOTA_CHECK") == "1" {
		agent := agents[0]
		tuning := agent.Tuning()
		limited := tuning
		limited.RepairJobMaxMB = 64
		agent.SetTuning(limited)
		stats, _, err := measureRepairPlanLoad(func() (model.RepairBreakdown, error) {
			_, bd, err := agent.RepairRecoveryTable(ctx, table, active.Nodes["hq"], active.Nodes["east"], model.RepairModeSourceWins, id, 1)
			return bd, err
		})
		if !errors.Is(err, storage.ErrRepairQuota) || !strings.Contains(err.Error(), "job budget") {
			t.Fatalf("expected oversized plan to be rejected: %v", err)
		}
		var targetRows, sidecarRows int
		if err := databases[1].DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM repair_east."+table).Scan(&targetRows); err != nil || targetRows != 0 {
			t.Fatalf("rejected plan wrote %d target rows: %v", targetRows, err)
		}
		if err := databases[0].DB().QueryRowContext(ctx, `SELECT COUNT(*) FROM repair_hq_meta._sync_config_store
			WHERE left(config_key, 11) = 'repair_job:' OR left(config_key, 14) = 'repair_charge:'`).Scan(&sidecarRows); err != nil || sidecarRows != 0 {
			t.Fatalf("rejected plan left %d sidecar records: %v", sidecarRows, err)
		}
		stats["stage"], stats["rows"], stats["job_limit_mb"] = "job_quota_rejection", rows, limited.RepairJobMaxMB
		stats["target_rows"], stats["sidecar_records"] = targetRows, sidecarRows
		emitLoadJSON(t, "dense_repair_plan", stats)
		agent.SetTuning(tuning)
	}
	for index, stage := range []string{"initial_plan_and_page", "reuse_plan_and_page"} {
		next := (index + 1) * 100
		stats, breakdown, err := measureRepairPlanLoad(func() (model.RepairBreakdown, error) {
			_, bd, err := agents[0].RepairRecoveryTable(ctx, table, active.Nodes["hq"], active.Nodes["east"], model.RepairModeSourceWins, id, 1)
			return bd, err
		})
		if err != nil || breakdown.PlannedCount != rows || breakdown.AppliedCount != next || breakdown.PendingCount != rows-next ||
			breakdown.VerifyStatus != "REPAIR_PENDING" || breakdown.PagesProcessed != 1 {
			t.Fatalf("repair phase %s did not advance an exact page: planned=%d applied=%d pending=%d pages=%d verify=%s err=%v",
				stage, breakdown.PlannedCount, breakdown.AppliedCount, breakdown.PendingCount, breakdown.PagesProcessed, breakdown.VerifyStatus, err)
		}
		var count int
		if err := databases[1].DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM repair_east."+table).Scan(&count); err != nil || count != next {
			t.Fatalf("phase %s got %d physical rows, expected %d: %v", stage, count, next, err)
		}
		if err := databases[1].DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM repair_east."+table+" WHERE payload <> repeat(md5(id::text),32)").Scan(&count); err != nil || count != 0 {
			t.Fatalf("phase %s committed corrupted rows: %d %v", stage, count, err)
		}
		var records, maxBytes, totalBytes int64
		err = databases[0].DB().QueryRowContext(ctx, `SELECT count(*), max(octet_length(payload_json)), sum(octet_length(payload_json))
			FROM repair_hq_meta._sync_config_store WHERE left(config_key, 11) = 'repair_job:'`).Scan(&records, &maxBytes, &totalBytes)
		if err != nil {
			t.Fatal(err)
		}
		stats["stage"], stats["rows"], stats["payload_bytes"] = stage, rows, 1024
		stats["applied"], stats["pending"], stats["returned_outcomes"] = breakdown.AppliedCount, breakdown.PendingCount, len(breakdown.Rows)
		stats["durable_records"], stats["largest_record_bytes"], stats["durable_payload_bytes"] = records, maxBytes, totalBytes
		emitLoadJSON(t, "dense_repair_plan", stats)
	}
	if os.Getenv("TREESYNC_REPAIR_PLAN_FINISH") == "1" {
		for _, stage := range []string{"complete_all_pages", "completed_id_retry"} {
			var report *model.AuditReport
			stats, bd, err := measureRepairPlanLoad(func() (model.RepairBreakdown, error) {
				result, bd, err := agents[0].RepairRecoveryTable(ctx, table, active.Nodes["hq"], active.Nodes["east"], model.RepairModeSourceWins, id, 0)
				report = result
				return bd, err
			})
			if err != nil || report == nil || !report.Consistent || report.MatchedCount != rows || bd.AppliedCount != rows || bd.VerifiedCount != rows ||
				bd.PendingCount != 0 || (stage == "completed_id_retry" && bd.PagesProcessed != 0) {
				t.Fatalf("phase %s did not verify the original repair: applied=%d verified=%d pending=%d pages=%d err=%v",
					stage, bd.AppliedCount, bd.VerifiedCount, bd.PendingCount, bd.PagesProcessed, err)
			}
			var count int
			if err := databases[1].DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM repair_east."+table+" WHERE payload=repeat(md5(id::text),32)").Scan(&count); err != nil || count != rows {
				t.Fatalf("unexpected repaired content: %d %v", count, err)
			}
			stats["stage"], stats["rows"], stats["payload_bytes"] = stage, rows, 1024
			stats["applied"], stats["pending"], stats["pages_processed"] = bd.AppliedCount, bd.PendingCount, bd.PagesProcessed
			emitLoadJSON(t, "dense_repair_plan", stats)
		}
		loadSQL(t, ctx, databases[0], `UPDATE repair_hq_meta._sync_config_store SET version=0 WHERE left(config_key,14)='repair_expiry:'`)
		started := time.Now()
		if _, err := agents[0].RunSidecarGC(ctx); err != nil {
			t.Fatal(err)
		}
		compactionSeconds := time.Since(started).Seconds()
		var records, receiptBytes int
		if err := databases[0].DB().QueryRowContext(ctx, `SELECT count(*), sum(octet_length(payload_json))
			FROM repair_hq_meta._sync_config_store WHERE left(config_key,11)='repair_job:'`).Scan(&records, &receiptBytes); err != nil || records != 1 || receiptBytes > 2048 {
			t.Fatalf("expired job left %d records, %d bytes: %v", records, receiptBytes, err)
		}
		loadSQL(t, ctx, databases[0], "INSERT INTO repair_hq."+table+" (id,payload) VALUES (-1,'new drift')")
		_, _, err := agents[0].RepairNodesBatch(ctx, table, active.Nodes["hq"], active.Nodes["east"], model.RepairModeSourceWins, id, 0)
		if !errors.Is(err, server.ErrRepairReceiptExpired) {
			t.Fatalf("former ID should return an expired receipt: %v", err)
		}
		var count int
		if err := databases[1].DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM repair_east."+table+" WHERE id=-1").Scan(&count); err != nil || count != 0 {
			t.Fatalf("expired ID applied new drift, target rows=%d: %v", count, err)
		}
		emitLoadJSON(t, "dense_repair_plan", map[string]any{
			"stage": "expired_id_retry", "rows": rows, "compaction_seconds": compactionSeconds,
			"durable_records": records, "durable_payload_bytes": receiptBytes, "new_target_rows": count,
		})
	}
}

func measureRepairPlanLoad(run func() (model.RepairBreakdown, error)) (map[string]any, model.RepairBreakdown, error) {
	runtime.GC()
	baseline := auditLoadHeap()
	stop, peak := make(chan struct{}), make(chan uint64, 1)
	go func() {
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		maxHeap := baseline
		for {
			maxHeap = max(maxHeap, auditLoadHeap())
			select {
			case <-stop:
				peak <- maxHeap
				return
			case <-ticker.C:
			}
		}
	}()
	started := time.Now()
	breakdown, err := run()
	duration := time.Since(started)
	close(stop)
	return map[string]any{"baseline_heap_bytes": baseline, "peak_heap_bytes": <-peak, "seconds": duration.Seconds()}, breakdown, err
}
