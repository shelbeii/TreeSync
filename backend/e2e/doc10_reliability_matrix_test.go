//go:build dbmatrix

package e2e

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/cluster"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/reconcile"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

type repairCommitProbe struct {
	storage.DBAdapter
	storage.BatchCapableAdapter
	beforeCommit func(context.Context) error
}

func (d *repairCommitProbe) ApplyRemoteBatchTx(ctx context.Context, items []storage.BatchApplyItem) (storage.BatchApplyResult, error) {
	if d.beforeCommit != nil {
		hook := d.beforeCommit
		d.beforeCommit = nil
		if err := hook(ctx); err != nil {
			return storage.BatchApplyResult{}, err
		}
	}
	return d.BatchCapableAdapter.ApplyRemoteBatchTx(ctx, items)
}

func TestMatrix_Doc10RepairConditionsInsideCommit(t *testing.T) {
	for _, fixture := range []struct{ driver, dsn, schema string }{
		{"mysql", os.Getenv("MATRIX_MYSQL84_DSN"), "doc10_repair_guard"},
		{"postgres", os.Getenv("MATRIX_PG_DSN"), "doc10_repair_guard"},
	} {
		t.Run(fixture.driver, func(t *testing.T) {
			if fixture.dsn == "" {
				t.Skip("database matrix DSN missing")
			}
			db := waitAdapter(t, fixture.driver, fixture.dsn, "", fixture.schema)
			ctx := context.Background()
			const table = "doc10_cas"
			if err := db.ExecDDL(ctx, "CREATE TABLE IF NOT EXISTS "+table+" (id VARCHAR(50) PRIMARY KEY,val VARCHAR(50))"); err != nil {
				t.Fatal(err)
			}
			wrapped := &repairCommitProbe{DBAdapter: db, BatchCapableAdapter: db.(storage.BatchCapableAdapter)}
			topo, err := topology.NewTopology(1, []*topology.Node{{ID: "hq", Role: "group", Online: true}, {ID: "br", Role: "branch", ParentID: "hq", Online: true}})
			if err != nil {
				t.Fatal(err)
			}
			rule := &rules.SyncRule{ID: "guard", TableName: table, Enabled: true, PrimaryKey: "id", ScopeType: rules.ScopeBroadcast}
			eng, err := engine.NewNodeEngine(ctx, "br", wrapped, topology.CaptureTriggerOutbox, &model.ClusterConfig{Version: 1, Topology: topo, Rules: []*rules.SyncRule{rule}})
			if err != nil {
				t.Fatal(err)
			}
			defer eng.Close()
			for _, existing := range []bool{true, false} {
				t.Run(fmt.Sprintf("existing=%t", existing), func(t *testing.T) {
					key := fmt.Sprintf("guard-%d", time.Now().UnixNano())
					evt := model.SyncEvent{EventID: key, TableName: table, Op: model.OpRepairUpsert, PKColumn: "id", PKValue: key, OriginNodeID: "hq",
						ConfigVersion: 1, ExpectedAbsent: !existing, AfterData: map[string]any{"id": key, "val": "repair"}}
					if existing {
						row := map[string]any{"id": key, "val": "initial"}
						if err := db.DirectUpsertRow(ctx, table, "id", row); err != nil {
							t.Fatal(err)
						}
						evt.ExpectedTargetHash = reconcile.HashProjectedRow(row)
					}
					evt.HLC = eng.Clock().Now()
					businessDB := db.(interface{ DB() *sql.DB }).DB()
					wrapped.beforeCommit = func(ctx context.Context) error {
						stmt := "INSERT INTO " + table + " (id,val) VALUES (?, 'business') ON DUPLICATE KEY UPDATE val='business'"
						if fixture.driver == "postgres" {
							stmt = "INSERT INTO " + table + " (id,val) VALUES ($1, 'business') ON CONFLICT(id) DO UPDATE SET val='business'"
						}
						_, err := businessDB.ExecContext(ctx, stmt, key)
						return err
					}
					resp, err := eng.ApplyBatch(ctx, "hq", []model.SyncEvent{evt})
					if err != nil || wrapped.beforeCommit != nil || resp.ConcurrentSkipped != 1 || resp.Applied != 0 {
						t.Fatalf("expected transactional skip, got %+v, err=%v", resp, err)
					}
					lookup := "SELECT val FROM " + table + " WHERE id=?"
					if fixture.driver == "postgres" {
						lookup = "SELECT val FROM " + table + " WHERE id=$1"
					}
					var value string
					if err := businessDB.QueryRowContext(ctx, lookup, key).Scan(&value); err != nil || value != "business" {
						t.Fatalf("business result %q, err=%v", value, err)
					}
					if marked, err := db.IsEventApplied(ctx, evt.EventID); err != nil || marked {
						t.Fatalf("skipped repair must not be marked as applied, marked=%v err=%v", marked, err)
					}
				})
			}
		})
	}
}

func TestMatrix_Doc10MySQLRepairHonorsPrimaryKeyOnUniqueCollision(t *testing.T) {
	dsn := os.Getenv("MATRIX_MYSQL84_DSN")
	if dsn == "" {
		t.Skip("database matrix DSN missing")
	}
	ctx := context.Background()
	suffix := fmt.Sprint(time.Now().UnixNano())
	meta, table := "doc10_unique_meta_"+suffix, "doc10_unique_"+suffix
	db := waitAdapter(t, "mysql", dsn, "", meta)
	if err := db.ExecDDL(ctx, "CREATE TABLE "+table+" (id VARCHAR(40) PRIMARY KEY, code VARCHAR(40) UNIQUE, payload VARCHAR(40))"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = db.ExecDDL(ctx, "DROP TABLE IF EXISTS "+table)
		_, _ = db.(interface{ DB() *sql.DB }).DB().ExecContext(ctx, "DROP DATABASE IF EXISTS "+meta)
	})
	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true}, {ID: "br", Role: "branch", ParentID: "hq", Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	rule := &rules.SyncRule{ID: "orders", TableName: table, Enabled: true, PrimaryKey: "id", ScopeType: rules.ScopeBroadcast}
	eng, err := engine.NewNodeEngine(ctx, "br", db, topology.CaptureTriggerOutbox,
		&model.ClusterConfig{Version: 1, Topology: topo, Rules: []*rules.SyncRule{rule}})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	for _, name := range []string{"absent", "existing", "relay"} {
		t.Run(name, func(t *testing.T) {
			wanted, other, healthy := name+"-wanted", name+"-other", name+"-healthy"
			write := func(id, code, payload string) map[string]any {
				t.Helper()
				row := map[string]any{"id": id, "code": code, "payload": payload}
				if err := db.DirectUpsertRow(ctx, table, "id", row); err != nil {
					t.Fatal(err)
				}
				return row
			}
			write(other, name+"-shared", "keep")
			makeRepair := func(id, code, payload string) model.SyncEvent {
				return model.SyncEvent{
					EventID: "repair-" + id, TableName: table, PKColumn: "id", PKValue: id, OriginNodeID: "hq",
					Op: model.OpRepairUpsert, ConfigVersion: 1, HLC: eng.Clock().Now(),
					AfterData: map[string]any{"id": id, "code": code, "payload": payload},
				}
			}
			collision := makeRepair(wanted, name+"-shared", "from-source")
			collision.ExpectedAbsent = name == "absent"
			if name == "existing" {
				before := write(wanted, name+"-original", "old-wanted")
				collision.ExpectedTargetHash = reconcile.HashProjectedRow(before)
			}
			good := makeRepair(healthy, name+"-free", "inserted")
			good.ExpectedAbsent = true
			resp, err := eng.ApplyBatch(ctx, "hq", []model.SyncEvent{collision, good})
			if err != nil || resp.Applied != 1 || resp.DLQCount != 1 || resp.ConcurrentSkipped != 0 {
				t.Fatalf("unique conflict should go to DLQ without blocking the healthy repair: %+v %v", resp, err)
			}
			unrelated, err := db.GetRowByPK(ctx, table, "id", other)
			if err != nil || unrelated["payload"] != "keep" {
				t.Fatalf("another business row was changed: %v %v", unrelated, err)
			}
			intended, err := db.GetRowByPK(ctx, table, "id", wanted)
			if err != nil || (name == "existing" && intended["payload"] != "old-wanted") || (name != "existing" && intended != nil) {
				t.Fatalf("conflicting write was not rolled back: %v %v", intended, err)
			}
			healthyRow, err := db.GetRowByPK(ctx, table, "id", healthy)
			if err != nil || healthyRow["payload"] != "inserted" {
				t.Fatalf("healthy row did not commit: %v %v", healthyRow, err)
			}
		})
	}
}

func TestMatrix_Doc10OutboxGapEvidence(t *testing.T) {
	dsn := os.Getenv("MATRIX_PG_DSN")
	if dsn == "" {
		t.Skip("database matrix DSN missing")
	}
	for _, fixture := range []struct {
		name string
		hole bool
	}{{"seqhole", true}, {"nonprefix", false}} {
		t.Run(fixture.name, func(t *testing.T) {
			ctx := context.Background()
			meta := fmt.Sprintf("doc10_%s_%d", fixture.name, time.Now().UnixNano())
			db := waitAdapter(t, "postgres", dsn, "public", meta).(*storage.PostgresAdapter)
			t.Cleanup(func() { _, _ = db.DB().ExecContext(ctx, "DROP SCHEMA IF EXISTS "+meta+" CASCADE") })
			topo, err := topology.NewTopology(1, []*topology.Node{{ID: "hq", Role: "group", Online: true}, {ID: "br", Role: "branch", ParentID: "hq", Online: true}})
			if err != nil {
				t.Fatal(err)
			}
			eng, err := engine.NewNodeEngine(ctx, "hq", db, topology.CaptureTriggerOutbox, &model.ClusterConfig{Version: 1, Topology: topo})
			if err != nil {
				t.Fatal(err)
			}
			defer eng.Close()
			appendEvent := func(id string, expired bool) int64 {
				t.Helper()
				evt := model.SyncEvent{EventID: id, TableName: "orders", Op: model.OpUpdate, PKColumn: "id", PKValue: id, OriginNodeID: "hq", HLC: eng.Clock().Now()}
				seq, err := db.AppendOutbox(ctx, &evt)
				if err != nil {
					t.Fatal(err)
				}
				if expired {
					if _, err := db.DB().ExecContext(ctx, "UPDATE "+meta+"._sync_outbox SET created_at=now()-interval '2 days' WHERE seq_id=$1", seq); err != nil {
						t.Fatal(err)
					}
				}
				return seq
			}
			first := appendEvent("first", true)
			if err := db.SetCheckpoint(ctx, "br", "push", first); err != nil {
				t.Fatal(err)
			}
			if fixture.hole {
				tx, err := db.DB().BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				if _, err := tx.ExecContext(ctx, "SELECT nextval(pg_get_serial_sequence($1, 'seq_id'))", meta+"._sync_outbox"); err != nil {
					t.Fatal(err)
				}
				if err := tx.Rollback(); err != nil {
					t.Fatal(err)
				}
			} else {
				appendEvent("second", false)
			}
			third := appendEvent("third", !fixture.hole)
			_, err = eng.PruneSidecarSafe(ctx, engine.SidecarRetentionConfig{OutboxRetention: time.Hour, OutboxMaxRetention: 24 * time.Hour})
			if err != nil {
				t.Fatal(err)
			}
			survivors, err := db.FetchOutboxAfter(ctx, 0, 10)
			if err != nil || len(survivors) != 1 {
				t.Fatalf("expected one retained event, got %+v, err=%v", survivors, err)
			}
			gaps, err := eng.HistoryGaps(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if fixture.hole {
				if len(gaps) != 0 || survivors[0].SeqID != third {
					t.Fatalf("sequence hole reported as lost: %+v", gaps)
				}
				return
			}
			if len(gaps) != 1 || gaps[0].RemovedFromSeq != third || gaps[0].RemovedThroughSeq != third ||
				gaps[0].SourceEpoch != eng.NodeEpoch() || survivors[0].SeqID >= third {
				t.Fatalf("unconfirmed deletion must be recorded precisely: %+v", gaps)
			}
		})
	}
}

func TestMatrix_Doc10CrossDBGapRecovery(t *testing.T) {
	pgDSN, mysqlDSN := os.Getenv("MATRIX_PG_DSN"), os.Getenv("MATRIX_MYSQL84_DSN")
	if pgDSN == "" || mysqlDSN == "" {
		t.Skip("both isolated matrix databases are required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	meta := fmt.Sprintf("doc10_recovery_%d", time.Now().UnixNano())
	source := waitAdapter(t, "postgres", pgDSN, "public", meta).(*storage.PostgresAdapter)
	target := waitAdapter(t, "mysql", mysqlDSN, "", meta).(*storage.MySQLAdapter)
	table := meta + "_orders"
	for _, db := range []storage.DBAdapter{source, target} {
		if err := db.ExecDDL(ctx, "CREATE TABLE "+table+" (id VARCHAR(40) PRIMARY KEY, val VARCHAR(40))"); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.ExecDDL(context.Background(), "DROP TABLE "+table) })
	}
	t.Cleanup(func() { _, _ = source.DB().ExecContext(context.Background(), "DROP SCHEMA IF EXISTS "+meta+" CASCADE") })
	t.Cleanup(func() { _, _ = target.DB().ExecContext(context.Background(), "DROP DATABASE IF EXISTS "+meta) })
	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true},
		{ID: "branch", Role: "branch", ParentID: "hq", Online: true, TransportMode: topology.TransportParentPullPush},
	})
	if err != nil {
		t.Fatal(err)
	}
	rule := &rules.SyncRule{ID: "orders", TableName: table, PrimaryKey: "id", Enabled: true, ScopeType: rules.ScopeBroadcast}
	v1 := &model.ClusterConfig{Version: 1, Topology: topo, Rules: []*rules.SyncRule{rule}}
	boot := func(id string, db storage.DBAdapter) (*server.NodeAgent, string) {
		t.Helper()
		eng, err := engine.NewNodeEngine(ctx, id, db, topology.CaptureTriggerOutbox, v1)
		if err != nil {
			t.Fatal(err)
		}
		agent := server.NewNodeAgent(eng, "doc10-recovery", true, time.Hour)
		addr, err := agent.ListenAndServe("127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(agent.Stop)
		return agent, addr
	}
	hq, hqAddr := boot("hq", source)
	branch, branchAddr := boot("branch", target)
	cfg := &model.ClusterConfig{Version: 2, Topology: topo.Clone(), Rules: v1.Rules}
	cfg.Topology.Nodes["hq"].Endpoint = hqAddr
	cfg.Topology.Nodes["branch"].Endpoint = branchAddr
	for _, agent := range []*server.NodeAgent{hq, branch} {
		if err := agent.Engine.HotReloadConfig(ctx, cfg); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 120; i++ {
		id := fmt.Sprintf("O-%03d", i)
		if err := source.DirectUpsertRow(ctx, table, "id", map[string]any{"id": id, "val": "rebuild"}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := hq.Engine.DrainLocalChanges(ctx, 250, 10); err != nil {
		t.Fatal(err)
	}
	if _, err := source.DB().ExecContext(ctx, "UPDATE "+meta+"._sync_outbox SET created_at=now()-interval '2 days'"); err != nil {
		t.Fatal(err)
	}
	if _, err := hq.Engine.PruneSidecarSafe(ctx, engine.SidecarRetentionConfig{OutboxMaxRetention: time.Hour}); err != nil {
		t.Fatal(err)
	}
	gaps, err := hq.Engine.HistoryGaps(ctx)
	if err != nil || len(gaps) != 1 {
		t.Fatalf("expected a measured gap: %+v %v", gaps, err)
	}
	m := cluster.NewStandaloneManager(hq, cfg)
	defer m.Close()
	first, err := m.RebuildHistoryGap(ctx, "hq", gaps[0].GapID, cluster.GapRebuildOptions{RepairMode: model.RepairModeSourceWins, MaxPagesPerRun: 1})
	if err != nil || first.Status != model.GapJobPaused {
		t.Fatalf("expected pause after first recovery page, got %+v %v", first, err)
	}
	rows, err := target.QueryRows(ctx, table, "id", "", 200)
	if err != nil || len(rows) != 100 {
		t.Fatalf("expected 100 physically committed rows, got %d %v", len(rows), err)
	}
	budget := hq.Client.MaxBodyBytes()
	hq.Client.SetMaxBodyBytes(7 << 10)
	preflight, err := hq.CompareRecoveryNodes(ctx, table, cfg.Topology.Nodes["hq"], cfg.Topology.Nodes["branch"])
	hq.Client.SetMaxBodyBytes(budget)
	if err != nil || preflight == nil || len(preflight.MissingOnTarget) != 20 || preflight.Consistent {
		t.Fatalf("bounded recovery comparison should find the remaining rows: %+v %v", preflight, err)
	}
	if err := source.DirectUpsertRow(ctx, table, "id", map[string]any{"id": "LATE", "val": "incremental"}); err != nil {
		t.Fatal(err)
	}
	restarted := cluster.NewStandaloneManager(hq, cfg)
	defer restarted.Close()
	final, err := restarted.RebuildHistoryGap(ctx, "hq", gaps[0].GapID, cluster.GapRebuildOptions{})
	if err != nil || final.JobID != first.JobID || final.RowsRepaired != 120 || !final.CurrentStateVerified ||
		final.HistoryComplete || final.PeerConfirmedWatermark < final.SourceWatermark {
		t.Fatalf("expected deterministic resume and confirmed incremental fence: %+v %v", final, err)
	}
	rows, err = target.QueryRows(ctx, table, "id", "", 200)
	if err != nil || len(rows) != 121 {
		t.Fatalf("expected 121 recovered rows, got %d %v", len(rows), err)
	}
}
