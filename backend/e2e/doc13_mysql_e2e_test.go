//go:build dbmatrix

package e2e

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/storage"
	"testing"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/topology"
)

func TestMatrix_Doc13TimestampTriggerCrossSession(t *testing.T) {
	ctx := context.Background()
	const table = "review_stamps"
	dsn := os.Getenv("MATRIX_MYSQL84_DSN")
	if dsn == "" {
		t.Skip("MATRIX_MYSQL84_DSN not configured")
	}
	admin := waitAdapter(t, "mysql", dsn, "", "")
	raw := admin.(interface{ DB() *sql.DB }).DB()
	config, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	suffix := fmt.Sprint(time.Now().UnixNano())
	srcSchema, dstSchema := "doc13_tz_src_"+suffix, "doc13_tz_dst_"+suffix
	open := func(schema, zone string) storage.DBAdapter {
		if _, err := raw.ExecContext(ctx, "CREATE DATABASE "+schema); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_, _ = raw.ExecContext(ctx, "DROP DATABASE IF EXISTS "+schema)
			_, _ = raw.ExecContext(ctx, "DROP DATABASE IF EXISTS "+schema+"_meta")
		})
		copy := config.Clone()
		copy.DBName = schema
		if copy.Params == nil {
			copy.Params = make(map[string]string)
		}
		copy.Params["time_zone"] = "'" + zone + "'"
		return waitAdapter(t, "mysql", copy.FormatDSN(), "", schema+"_meta")
	}
	src, dst := open(srcSchema, "+08:00"), open(dstSchema, "+00:00")
	for _, adapter := range []interface {
		ExecDDL(context.Context, string) error
	}{src, dst} {
		if err := adapter.ExecDDL(ctx, "CREATE TABLE "+table+"(id VARCHAR(16) PRIMARY KEY, stamp TIMESTAMP(6) NOT NULL) ENGINE=InnoDB"); err != nil {
			t.Fatal(err)
		}
	}
	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true}, {ID: "branch", Role: "branch", ParentID: "hq", Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &model.ClusterConfig{Version: 1, Topology: topo, Rules: []*rules.SyncRule{
		{ID: "stamps", TableName: table, PrimaryKey: "id", Enabled: true, ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional},
	}}
	source, err := engine.NewNodeEngine(ctx, "hq", src, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	target, err := engine.NewNodeEngine(ctx, "branch", dst, topology.CaptureTriggerOutbox, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	if err := src.DirectUpsertRow(ctx, table, "id", map[string]any{"id": "E1", "stamp": "2026-12-01T00:00:00.123456Z"}); err != nil {
		t.Fatal(err)
	}
	if n, err := source.DrainLocalChanges(ctx, 10, 2); err != nil || n != 1 {
		t.Fatalf("capture n=%d err=%v", n, err)
	}
	evts, err := src.FetchOutboxAfter(ctx, 0, 10)
	if err != nil || len(evts) != 1 {
		t.Fatalf("outbox events=%+v err=%v", evts, err)
	}
	resp, err := target.ApplyBatch(ctx, "hq", evts)
	if err != nil || resp.Applied != 1 {
		t.Fatalf("apply result=%+v err=%v", resp, err)
	}
	var sourceTime, targetTime string
	if err := src.(interface{ DB() *sql.DB }).DB().QueryRowContext(ctx, "SELECT UNIX_TIMESTAMP(stamp) FROM "+table+" WHERE id='E1'").Scan(&sourceTime); err != nil {
		t.Fatal(err)
	}
	if err := dst.(interface{ DB() *sql.DB }).DB().QueryRowContext(ctx, "SELECT UNIX_TIMESTAMP(stamp) FROM "+table+" WHERE id='E1'").Scan(&targetTime); err != nil {
		t.Fatal(err)
	}
	t.Logf("source epoch=%s trigger payload=%T(%v) destination epoch=%s", sourceTime, evts[0].AfterData["stamp"], evts[0].AfterData["stamp"], targetTime)
	if sourceTime != targetTime {
		t.Fatal("trigger capture must preserve a TIMESTAMP instant across different SQL session zones")
	}
	legacyWriter, err := src.(interface{ DB() *sql.DB }).DB().Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer legacyWriter.Close()
	if _, err := legacyWriter.ExecContext(ctx, "SET SESSION sql_mode = ''"); err != nil {
		t.Fatal(err)
	}
	if _, err := legacyWriter.ExecContext(ctx, "INSERT INTO "+table+" (id, stamp) VALUES ('Z1', '0000-00-00 00:00:00')"); err != nil {
		t.Fatal(err)
	}
	if n, err := source.DrainLocalChanges(ctx, 10, 2); err != nil || n != 1 {
		t.Fatalf("capture of legacy zero TIMESTAMP n=%d err=%v", n, err)
	}
	legacy, err := src.FetchOutboxAfter(ctx, evts[0].SeqID, 10)
	if err != nil || len(legacy) != 1 || legacy[0].AfterData["stamp"] != "0000-00-00 00:00:00.000000" {
		t.Fatalf("legacy zero TIMESTAMP must remain a zero-date sentinel: %+v err=%v", legacy, err)
	}
}

func TestMatrix_Doc13LeaseTermFencesWrites(t *testing.T) {
	for _, fx := range []struct{ driver, dsn, schema string }{
		{"mysql", os.Getenv("MATRIX_MYSQL84_DSN"), ""},
		{"postgres", os.Getenv("MATRIX_PG_DSN"), "public"},
	} {
		t.Run(fx.driver, func(t *testing.T) {
			if fx.dsn == "" {
				t.Skip("database fixture is required")
			}
			ctx := context.Background()
			suffix := fmt.Sprint(time.Now().UnixNano())
			meta, table := "doc13_lease_meta_"+suffix, "doc13_lease_"+suffix
			db := waitAdapter(t, fx.driver, fx.dsn, fx.schema, meta)
			raw := db.(interface{ DB() *sql.DB }).DB()
			t.Cleanup(func() {
				_ = db.ExecDDL(ctx, "DROP TABLE IF EXISTS "+table)
				if fx.driver == "postgres" {
					_, _ = raw.ExecContext(ctx, "DROP SCHEMA IF EXISTS "+meta+" CASCADE")
				} else {
					_, _ = raw.ExecContext(ctx, "DROP DATABASE IF EXISTS "+meta)
				}
			})
			if err := db.InitSystemTables(ctx); err != nil {
				t.Fatal(err)
			}
			if err := db.ExecDDL(ctx, "CREATE TABLE "+table+" (id INT PRIMARY KEY, val VARCHAR(20))"); err != nil {
				t.Fatal(err)
			}
			lease := db.(storage.LeaseStoreAdapter)
			start := time.Now().UnixMilli()
			const key = "leader_lease_doc13"
			ok, firstTerm, err := lease.TryAcquireOrRenewLeaseAt(ctx, key, "first", start, 2000)
			if !ok || err != nil {
				t.Fatalf("acquire first lease: %t %v", ok, err)
			}
			old := storage.WithLeaderFence(ctx, key, "first", firstTerm, start, db)
			ok, nextTerm, err := lease.TryAcquireOrRenewLeaseAt(ctx, key, "next", start+3000, 2000)
			if !ok || nextTerm <= firstTerm || err != nil {
				t.Fatalf("acquire next lease: %t %d %v", ok, nextTerm, err)
			}
			next := storage.WithLeaderFence(ctx, key, "next", nextTerm, start+3000, db)
			if err := db.DirectUpsertRow(next, table, "id", map[string]any{"id": 1, "val": "next"}); err != nil {
				t.Fatal(err)
			}
			row := map[string]any{"id": 1, "val": "old"}
			if err := db.DirectUpsertRow(old, table, "id", row); !errors.Is(err, storage.ErrLeaseFenced) {
				t.Fatalf("old direct write must be fenced: %v", err)
			}
			evt := model.SyncEvent{EventID: "old-apply", TableName: table, PKColumn: "id", PKValue: "1", Op: model.OpUpdate}
			if _, err := db.ApplyRemoteEventTx(old, evt, string(conflict.ActionApplyRemote), row, nil); !errors.Is(err, storage.ErrLeaseFenced) {
				t.Fatalf("old sync write must be fenced: %v", err)
			}
			if err := db.SetCheckpoint(old, "peer", "push", 11); !errors.Is(err, storage.ErrLeaseFenced) {
				t.Fatalf("old checkpoint must be fenced: %v", err)
			}
			got, err := db.GetRowByPK(ctx, table, "id", "1")
			if err != nil || got["val"] != "next" {
				t.Fatalf("new leader row was changed: %+v err=%v", got, err)
			}
			if seq, err := db.GetCheckpoint(ctx, "peer", "push"); err != nil || seq != 0 {
				t.Fatalf("stale checkpoint committed: seq=%d err=%v", seq, err)
			}
			if applied, err := db.IsEventApplied(ctx, evt.EventID); err != nil || applied {
				t.Fatalf("stale applied marker committed: applied=%t err=%v", applied, err)
			}
		})
	}
}
