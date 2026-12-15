//go:build dbmatrix

package e2e

import (
	"context"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/reconcile"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func TestMatrix_Doc15DurableClockAndConflictLedger(t *testing.T) {
	fixtures := []struct{ name, driver, dsn, schema string }{
		{"MySQL", "mysql", envOr("MATRIX_MYSQL84_DSN", "root:rootpass@tcp(127.0.0.1:33284)/treesync_biz"), ""},
		{"PostgreSQL", "postgres", envOr("MATRIX_PG_DSN", "postgres://treesync:rootpass@127.0.0.1:54326/treesync_biz?sslmode=disable"), "public"},
	}
	for _, f := range fixtures {
		t.Run(f.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			const meta = "treesync_meta_doc15"
			db := waitAdapter(t, f.driver, f.dsn, f.schema, meta)
			if err := db.InitSystemTables(ctx); err != nil {
				t.Fatal(err)
			}
			second := waitAdapter(t, f.driver, f.dsn, f.schema, meta)
			const table = "biz_doc15_clock"
			if err := db.ExecDDL(ctx, "CREATE TABLE IF NOT EXISTS "+table+" (id VARCHAR(63) PRIMARY KEY)"); err != nil {
				t.Fatal(err)
			}
			future := hlc.Timestamp{PhysicalMS: time.Now().Add(time.Minute).UnixMilli(), Logical: 21, NodeID: "source"}
			evt := model.SyncEvent{EventID: "doc15-snapshot-" + future.String(), TableName: table,
				PKColumn: "id", PKValue: future.String(), OriginNodeID: "source", Op: model.OpRepairUpsert, HLC: future, ExpectedAbsent: true}
			items := []storage.BatchApplyItem{{Event: evt, Action: "APPLY_REMOTE", FinalData: map[string]any{"id": evt.PKValue}, CheckTarget: storage.RowAbsent}}
			if res, err := db.(storage.BatchCapableAdapter).ApplyRemoteBatchTx(ctx, items); err != nil || res.Applied != 1 {
				t.Fatalf("snapshot transaction: %+v err=%v", res, err)
			}
			evt.EventID += "-old"
			evt.HLC.Logical--
			if _, err := db.AppendOutbox(ctx, &evt); err != nil {
				t.Fatal(err)
			}
			floor, err := second.LoadClockFloor(ctx)
			if err != nil || floor.PhysicalMS != future.PhysicalMS || floor.Logical != future.Logical {
				t.Fatalf("restored floor: %s want physical/logical of %s err=%v", floor, future, err)
			}
			evt.EventID += "-manual"
			evt.Op = model.OpDelete
			conflict := model.ConflictRecord{ConflictID: "conflict-" + evt.PKValue, EventID: evt.EventID, TableName: table,
				PKColumn: evt.PKColumn, PKValue: evt.PKValue, Strategy: rules.ConflictManualReview, Status: "PENDING", CreatedAt: time.Now()}
			type result struct {
				queued bool
				err    error
			}
			start := make(chan struct{})
			results := make(chan result, 2)
			for _, writer := range []storage.DBAdapter{db, second} {
				go func() {
					<-start
					queued, err := writer.QueueManualConflict(ctx, evt, conflict)
					results <- result{queued, err}
				}()
			}
			close(start)
			first, last := <-results, <-results
			if first.err != nil || last.err != nil || first.queued == last.queued {
				t.Fatalf("expected one committed conflict: first=%+v last=%+v", first, last)
			}
			if applied, err := second.IsEventApplied(ctx, evt.EventID); !applied || err != nil {
				t.Fatalf("expected a committed ledger entry: applied=%v err=%v", applied, err)
			}
		})
	}
}

func TestMatrix_Doc15OnlineSnapshotReadView(t *testing.T) {
	fixtures := []struct{ name, driver, dsn, schema string }{
		{"mysql", "mysql", envOr("MATRIX_MYSQL84_DSN", "root:rootpass@tcp(127.0.0.1:33284)/treesync_biz"), ""},
		{"mysql56", "mysql", envOr("MATRIX_MYSQL56_DSN", "root:rootpass@tcp(127.0.0.1:33256)/treesync_biz"), ""},
		{"postgres", "postgres", envOr("MATRIX_PG_DSN", "postgres://treesync:rootpass@127.0.0.1:54326/treesync_biz?sslmode=disable"), "public"},
	}
	for _, f := range fixtures {
		t.Run(f.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			db := waitAdapter(t, f.driver, f.dsn, f.schema, "treesync_meta_doc15_snapshot")
			if err := db.InitSystemTables(ctx); err != nil {
				t.Fatal(err)
			}
			for _, query := range []string{
				"CREATE TABLE doc15_snapshot_rows (id VARCHAR(63) PRIMARY KEY, dept VARCHAR(63), val VARCHAR(63))",
				"CREATE TABLE doc15_snapshot_depts (id VARCHAR(63) PRIMARY KEY, owner_code VARCHAR(63))",
				"INSERT INTO doc15_snapshot_depts (id,owner_code) VALUES ('shared','E'), ('other','E')",
				"INSERT INTO doc15_snapshot_rows (id,dept,val) VALUES ('a','shared','a0'), ('b','shared','b0'), ('d','other','d0')",
			} {
				if err := db.ExecDDL(ctx, query); err != nil {
					t.Fatal(err)
				}
			}
			t.Cleanup(func() {
				_ = db.ExecDDL(context.Background(), "DROP TABLE IF EXISTS doc15_snapshot_rows")
				_ = db.ExecDDL(context.Background(), "DROP TABLE IF EXISTS doc15_snapshot_depts")
			})
			topo, err := topology.NewTopology(1, []*topology.Node{
				{ID: "root", Role: "group", Online: true},
				{ID: "east", Role: "branch", ParentID: "root", Online: true, BizCodes: []string{"E"}},
				{ID: "west", Role: "branch", ParentID: "root", Online: true, BizCodes: []string{"W"}},
			})
			if err != nil {
				t.Fatal(err)
			}
			rule := &rules.SyncRule{TableName: "doc15_snapshot_rows", PrimaryKey: "id", ScopeType: rules.ScopeSubtreeRouted,
				OwnerMode: rules.OwnerModeLookup, OwnerColumn: "dept",
				OwnerLookup: &rules.OwnerLookupConfig{Table: "doc15_snapshot_depts", KeyColumn: "id", ValueColumn: "owner_code"},
			}
			ts := hlc.Timestamp{PhysicalMS: time.Now().UnixMilli(), NodeID: "root"}
			meta := &conflict.RowMeta{TableName: rule.TableName, PKValue: "b", LastHLC: ts, LastOriginNode: "root"}
			if err := db.UpsertRowMeta(ctx, meta); err != nil {
				t.Fatal(err)
			}
			evt := model.SyncEvent{EventID: "snap-before-" + ts.String(), TableName: rule.TableName, PKColumn: "id", PKValue: "b", HLC: ts}
			seq, err := db.AppendOutbox(ctx, &evt)
			if err != nil || seq == 0 {
				t.Fatalf("initial outbox append: %d %v", seq, err)
			}
			view, err := storage.OpenOnlineSnapshot(ctx, db, rule)
			if err != nil {
				t.Fatal(err)
			}
			defer view.Close()
			if floor, err := view.OutboxPosition(ctx); floor != seq || err != nil {
				t.Fatalf("read boundary: %d want %d err=%v", floor, seq, err)
			}
			p1, err := reconcile.ReadScopedSnapshotPage(ctx, view, topo, rule, "root", "east", "", 1)
			if err != nil || len(p1.Rows) != 1 || p1.NextPK != "a" {
				t.Fatalf("page 1: %+v err=%v", p1, err)
			}
			for _, query := range []string{
				"UPDATE doc15_snapshot_depts SET owner_code = 'W'",
				"INSERT INTO doc15_snapshot_rows (id,dept,val) VALUES ('aa','shared','new')",
				"UPDATE doc15_snapshot_rows SET val = 'b1' WHERE id = 'b'",
				"DELETE FROM doc15_snapshot_rows WHERE id = 'd'",
			} {
				if err := db.ExecDDL(ctx, query); err != nil {
					t.Fatal(err)
				}
			}
			meta.LastHLC.Logical++
			if err := db.UpsertRowMeta(ctx, meta); err != nil {
				t.Fatal(err)
			}
			evt.EventID += "-after"
			laterSeq, err := db.AppendOutbox(ctx, &evt)
			if err != nil || laterSeq <= seq {
				t.Fatalf("concurrent outbox append: %d err=%v", laterSeq, err)
			}
			p2, err := reconcile.ReadScopedSnapshotPage(ctx, view, topo, rule, "root", "east", p1.NextPK, 3)
			if err != nil || len(p2.Rows) != 2 || p2.Rows[0]["val"] != "b0" || p2.Rows[1]["id"] != "d" ||
				p2.RowOwners["b"] != "east" || p2.RowOwners["d"] != "east" || p2.RowVersions["b"].HLC != ts {
				t.Fatalf("page 2 mixed read boundaries: %+v err=%v", p2, err)
			}
			if floor, err := view.OutboxPosition(ctx); floor != seq || err != nil {
				t.Fatalf("outbox boundary moved: %d want %d err=%v", floor, seq, err)
			}
		})
	}
}
