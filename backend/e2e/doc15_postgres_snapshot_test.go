//go:build dbmatrix

package e2e

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/reconcile"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func TestMatrix_Doc15PostgresSnapshotBatchAbsence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	pg, eng, table := newPostgresSnapshotTarget(t, ctx,
		"tenant TEXT NOT NULL, id BIGINT NOT NULL, payload TEXT CHECK (payload <> 'poison'), PRIMARY KEY (tenant,id)")
	const key = "tenant,id"
	row := func(id int, payload string) map[string]any {
		return map[string]any{"tenant": "a|b", "id": int64(id), "payload": payload}
	}
	stamp := hlc.Timestamp{PhysicalMS: time.Now().UnixMilli(), NodeID: "hq"}
	tomb := reconcile.ExtractPKValue(row(203, ""), key)
	if err := pg.UpsertRowMeta(ctx, &conflict.RowMeta{TableName: table, PKValue: tomb, LastHLC: stamp,
		LastOriginNode: "east", ColStamps: map[string]conflict.ColStamp{conflict.DeletedMetaSentinel: {HLC: stamp, OriginNode: "east"}},
	}); err != nil {
		t.Fatal(err)
	}
	page := &model.SnapshotPage{TableName: table, PKColumn: key, SnapshotHLC: stamp}
	for id := 1; id <= 205; id++ {
		page.Rows = append(page.Rows, row(id, fmt.Sprintf("snapshot-%d", id)))
	}

	// Hold a concurrent business insert open until the snapshot is waiting on its absence lock.
	writer, err := pg.DB().BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Rollback()
	if _, err := writer.ExecContext(ctx, `INSERT INTO `+table+` VALUES ($1, 103, 'local')`, "a|b"); err != nil {
		t.Fatal(err)
	}
	done := startPostgresSnapshotApply(ctx, eng, page)
	waitPostgresSnapshotLock(t, ctx, pg, done, `SELECT EXISTS (SELECT 1 FROM pg_locks
		WHERE relation=$1::regclass AND mode='ShareRowExclusiveLock' AND NOT granted)`, "public."+table)
	if err := writer.Commit(); err != nil {
		t.Fatal(err)
	}
	checkPostgresSnapshotOutcome(t, ctx, done, 203)
	localKey := reconcile.ExtractPKValue(row(103, ""), key)
	local, err := pg.GetRowByPK(ctx, table, key, localKey)
	if err != nil || local["payload"] != "local" {
		t.Fatalf("snapshot replaced the concurrent row: %v %v", local, err)
	}
	if meta, err := pg.GetRowMeta(ctx, table, localKey); err != nil || meta != nil {
		t.Fatalf("concurrent row received snapshot metadata: %v %v", meta, err)
	}
	if got, err := pg.GetRowByPK(ctx, table, key, tomb); err != nil || got != nil {
		t.Fatalf("snapshot resurrected the tombstoned row: %v %v", got, err)
	}
	if n, err := eng.ApplySnapshotPage(ctx, page, "hq", 0); err != nil || n != 0 {
		t.Fatalf("snapshot replay inserted %d rows: %v", n, err)
	}

	bad := &model.SnapshotPage{TableName: table, PKColumn: key, SnapshotHLC: stamp}
	for id := 301; id <= 449; id++ {
		bad.Rows = append(bad.Rows, row(id, "valid"))
	}
	bad.Rows = append(bad.Rows, row(450, "poison"))
	if n, err := eng.ApplySnapshotPage(ctx, bad, "hq", 0); err == nil || n != 0 {
		t.Fatalf("snapshot reported %d rows for a failed page: %v", n, err)
	}
	var count int
	if err := pg.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table).Scan(&count); err != nil || count != 204 {
		t.Fatalf("page failure left partial rows: count=%d %v", count, err)
	}
	if n, err := pg.CountAppliedEvents(ctx); err != nil || n != 203 {
		t.Fatalf("skipped or rolled-back rows acquired receipts: count=%d %v", n, err)
	}
}

func TestMatrix_Doc15PostgresSnapshotPrimaryKeyConcurrency(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	pg, eng, table := newPostgresSnapshotTarget(t, ctx,
		"tenant TEXT NOT NULL, id BIGINT NOT NULL, payload TEXT NOT NULL UNIQUE, PRIMARY KEY (tenant,id)")
	const key = "tenant,id"
	row := func(id int, payload string) map[string]any {
		return map[string]any{"tenant": "a|b", "id": int64(id), "payload": payload}
	}
	pk := func(id int) string { return reconcile.ExtractPKValue(row(id, ""), key) }
	stamp := hlc.Timestamp{PhysicalMS: time.Now().UnixMilli(), NodeID: "hq"}
	page := &model.SnapshotPage{TableName: table, PKColumn: key, SnapshotHLC: stamp}
	for id := 1; id <= 205; id++ {
		page.Rows = append(page.Rows, row(id, fmt.Sprintf("snapshot-%d", id)))
	}
	if err := pg.UpsertRowMeta(ctx, &conflict.RowMeta{TableName: table, PKValue: pk(203), LastHLC: stamp,
		LastOriginNode: "east", ColStamps: map[string]conflict.ColStamp{conflict.DeletedMetaSentinel: {HLC: stamp, OriginNode: "east"}},
	}); err != nil {
		t.Fatal(err)
	}
	seed, err := pg.DB().BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer seed.Rollback()
	if _, err := seed.ExecContext(ctx, `SELECT set_config('treesync.applying','1',true)`); err != nil {
		t.Fatal(err)
	}
	if _, err := seed.ExecContext(ctx, `INSERT INTO `+table+` VALUES ($1,204,'old-local')`, "a|b"); err != nil {
		t.Fatal(err)
	}
	if err := seed.Commit(); err != nil {
		t.Fatal(err)
	}

	writer, err := pg.DB().BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Rollback()
	if _, err := writer.ExecContext(ctx, `INSERT INTO `+table+` VALUES ($1,103,'local')`, "a|b"); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.ExecContext(ctx, `DELETE FROM `+table+` WHERE tenant=$1 AND id=204`, "a|b"); err != nil {
		t.Fatal(err)
	}
	done := startPostgresSnapshotApply(ctx, eng, page)
	waitPostgresSnapshotLock(t, ctx, pg, done, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
		WHERE pid<>pg_backend_pid() AND wait_event_type='Lock' AND wait_event='transactionid'
		AND query LIKE $1)`, "INSERT INTO %"+table+"%")
	disjoint, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	if _, err := pg.DB().ExecContext(disjoint, `INSERT INTO `+table+` VALUES ($1,900,'other-writer')`, "a|b"); err != nil {
		t.Fatalf("snapshot blocked a disjoint same-table writer: %v", err)
	}
	if err := writer.Commit(); err != nil {
		t.Fatal(err)
	}
	checkPostgresSnapshotOutcome(t, ctx, done, 202)
	if got, err := pg.GetRowByPK(ctx, table, key, pk(103)); err != nil || got["payload"] != "local" {
		t.Fatalf("snapshot changed the concurrently inserted row: %v %v", got, err)
	}
	if meta, err := pg.GetRowMeta(ctx, table, pk(103)); err != nil || meta != nil {
		t.Fatalf("conflicting row received snapshot metadata: %v %v", meta, err)
	}
	for _, id := range []int{203, 204} {
		if got, err := pg.GetRowByPK(ctx, table, key, pk(id)); err != nil || got != nil {
			t.Fatalf("snapshot restored deleted row %d: %v %v", id, got, err)
		}
	}

	// A secondary unique violation in a later insert chunk rolls back the whole page.
	bad := &model.SnapshotPage{TableName: table, PKColumn: key, SnapshotHLC: stamp}
	for id := 301; id <= 449; id++ {
		bad.Rows = append(bad.Rows, row(id, fmt.Sprintf("extra-%d", id)))
	}
	bad.Rows = append(bad.Rows, row(450, "snapshot-1"))
	if n, err := eng.ApplySnapshotPage(ctx, bad, "hq", 0); err == nil || n != 0 {
		t.Fatalf("snapshot reported %d rows for a secondary unique violation: %v", n, err)
	}
	var count int
	if err := pg.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table).Scan(&count); err != nil || count != 204 {
		t.Fatalf("page failure left partial rows: count=%d %v", count, err)
	}
	if n, err := pg.CountAppliedEvents(ctx); err != nil || n != 202 {
		t.Fatalf("skipped or rolled-back rows acquired receipts: count=%d %v", n, err)
	}
	if _, err := eng.CaptureLocalChanges(ctx, 1000); err != nil {
		t.Fatal(err)
	}
	if n, err := eng.ApplySnapshotPage(ctx, page, "hq", 0); err != nil || n != 0 {
		t.Fatalf("snapshot replay inserted %d rows after capturing the concurrent delete: %v", n, err)
	}
	if got, err := pg.GetRowMeta(ctx, table, pk(204)); err != nil || got == nil || got.ColStamps[conflict.DeletedMetaSentinel].HLC.IsZero() {
		t.Fatalf("concurrent delete lost its tombstone: %v %v", got, err)
	}
}

func newPostgresSnapshotTarget(t *testing.T, ctx context.Context, definition string) (*storage.PostgresAdapter, *engine.NodeEngine, string) {
	t.Helper()
	suffix := strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
	metaSchema := "treesync_meta_doc15_pgsnap_" + suffix
	table := "doc15_pg_snapshot_batch_" + suffix
	pg := waitAdapter(t, "postgres", envOr("MATRIX_PG_DSN", "postgres://treesync:rootpass@127.0.0.1:54326/treesync_biz?sslmode=disable"),
		"public", metaSchema).(*storage.PostgresAdapter)
	const key = "tenant,id"
	if err := pg.ExecDDL(ctx, "CREATE TABLE "+table+" ("+definition+")"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		_ = pg.ExecDDL(cleanup, "DROP TABLE IF EXISTS "+table)
		_ = pg.ExecDDL(cleanup, "DROP SCHEMA IF EXISTS "+metaSchema+" CASCADE")
	})
	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true},
		{ID: "east", Role: "branch", ParentID: "hq", Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	rule := &rules.SyncRule{ID: table, TableName: table, PrimaryKey: key, Enabled: true, ScopeType: rules.ScopeBroadcast,
		Direction: rules.DirectionBidirectional, ConflictStrategy: rules.ConflictHLCLWW}
	eng, err := engine.NewNodeEngine(ctx, "east", pg, topology.CaptureTriggerOutbox, &model.ClusterConfig{
		Version: 1, Topology: topo, Rules: []*rules.SyncRule{rule},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = eng.Close() })
	return pg, eng, table
}

type pgSnapshotOutcome struct {
	n   int
	err error
}

func startPostgresSnapshotApply(ctx context.Context, eng *engine.NodeEngine, page *model.SnapshotPage) <-chan pgSnapshotOutcome {
	done := make(chan pgSnapshotOutcome, 1)
	go func() {
		n, err := eng.ApplySnapshotPage(ctx, page, "hq", 0)
		done <- pgSnapshotOutcome{n, err}
	}()
	return done
}

func waitPostgresSnapshotLock(t *testing.T, ctx context.Context, pg *storage.PostgresAdapter, done <-chan pgSnapshotOutcome, query, arg string) {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var waiting bool
		err := pg.DB().QueryRowContext(ctx, query, arg).Scan(&waiting)
		if err != nil {
			t.Fatal(err)
		}
		if waiting {
			return
		}
		select {
		case r := <-done:
			t.Fatalf("snapshot finished before the business insert committed: %+v", r)
		case <-deadline.C:
			t.Fatal("snapshot never waited for the business insert")
		case <-ticker.C:
		}
	}
}

func checkPostgresSnapshotOutcome(t *testing.T, ctx context.Context, done <-chan pgSnapshotOutcome, want int) {
	t.Helper()
	select {
	case r := <-done:
		if r.err != nil || r.n != want {
			t.Fatalf("snapshot applied %d rows, want %d: %v", r.n, want, r.err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
