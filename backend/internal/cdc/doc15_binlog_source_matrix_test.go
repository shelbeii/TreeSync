//go:build dbmatrix

package cdc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/testutil"
)

func TestDoc15BinlogRejectsUnexpectedSource(t *testing.T) {
	primaryDSN, standbyDSN := os.Getenv("DOC10_MYSQL_PURGE_DSN"), os.Getenv("MATRIX_MYSQL80_DSN")
	if primaryDSN == "" || standbyDSN == "" {
		t.Skip("isolated MySQL source and replacement fixtures are required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	meta := fmt.Sprintf("doc15_source_%d", time.Now().UnixNano())
	table := "doc15_binlog_source_rows"
	openFixture := func(dsn string) *storage.MySQLAdapter {
		t.Helper()
		db, err := storage.NewMySQLAdapterWithOptions(dsn, meta)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_, _ = db.DB().ExecContext(context.Background(), "DROP TABLE IF EXISTS "+table)
			_, _ = db.DB().ExecContext(context.Background(), "DROP DATABASE IF EXISTS "+meta)
			_ = db.Close()
		})
		if err := db.InitSystemTables(ctx); err != nil {
			t.Fatal(err)
		}
		if err := db.ExecDDL(ctx, "CREATE TABLE "+table+" (id VARCHAR(100) PRIMARY KEY, value MEDIUMTEXT)"); err != nil {
			t.Fatal(err)
		}
		return db
	}
	primary, standby := openFixture(primaryDSN), openFixture(standbyDSN)
	for range 16 {
		before, err := queryCurrentBinlogPosition(ctx, primary.DB(), primary.ServerInfo())
		if err != nil {
			t.Fatal(err)
		}
		after, err := queryCurrentBinlogPosition(ctx, standby.DB(), standby.ServerInfo())
		if err != nil {
			t.Fatal(err)
		}
		switch mysql.CompareBinlogFileName(before.Name, after.Name) {
		case 0:
			for _, db := range []*storage.MySQLAdapter{primary, standby} {
				if err := db.ExecDDL(ctx, "FLUSH BINARY LOGS"); err != nil {
					t.Fatal(err)
				}
			}
		case -1:
			if err := primary.ExecDDL(ctx, "FLUSH BINARY LOGS"); err != nil {
				t.Fatal(err)
			}
			continue
		case 1:
			if err := standby.ExecDDL(ctx, "FLUSH BINARY LOGS"); err != nil {
				t.Fatal(err)
			}
			continue
		}
		break
	}
	primaryID, err := storage.ReadMySQLBinlogSource(ctx, primary.DB())
	if err != nil {
		t.Fatal(err)
	}
	standbyID, err := storage.ReadMySQLBinlogSource(ctx, standby.DB())
	if err != nil || standbyID == primaryID {
		t.Fatalf("replacement must have a different identity: %s %s %v", primaryID, standbyID, err)
	}
	primaryConfig, err := mysqldriver.ParseDSN(primaryDSN)
	if err != nil {
		t.Fatal(err)
	}
	standbyConfig, err := mysqldriver.ParseDSN(standbyDSN)
	if err != nil {
		t.Fatal(err)
	}
	primaryAddr := primaryConfig.Addr
	proxy := testutil.StartSwitchingTCPProxy(t, primaryAddr)
	primaryConfig.Addr = proxy.Addr()
	viaProxy, err := storage.NewMySQLAdapterWithOptions(primaryConfig.FormatDSN(), meta)
	if err != nil {
		t.Fatal(err)
	}
	defer viaProxy.Close()
	rule := &rules.SyncRule{TableName: table, PrimaryKey: "id", Enabled: true}
	capture := NewMySQLBinlogCapture()
	defer capture.Close()
	if err := capture.Configure(ctx, viaProxy, []*rules.SyncRule{rule}); err != nil || !capture.IsStreamingBinlog() {
		t.Fatalf("open original stream: %v", err)
	}
	insert := func(db *storage.MySQLAdapter, key, value string) {
		t.Helper()
		if _, err := db.DB().ExecContext(ctx, "INSERT INTO "+table+" (id,value) VALUES (?,?)", key, value); err != nil {
			t.Fatal(err)
		}
	}
	waitRows := func(c *MySQLBinlogCapture, ids ...string) []model.RawChange {
		t.Helper()
		for range 100 {
			rows, err := c.Poll(ctx, viaProxy, 10)
			if err != nil {
				var unavailable *CaptureUnavailableError
				if errors.As(err, &unavailable) && (unavailable.Status.Code == BinlogStartingCode || unavailable.Status.Code == BinlogReconnectingCode) {
					time.Sleep(100 * time.Millisecond)
					continue
				}
				t.Fatal(err)
			}
			if len(rows) >= len(ids) {
				if len(rows) != len(ids) {
					t.Fatalf("expected only %v, got %+v", ids, rows)
				}
				for i, id := range ids {
					if rows[i].PKValue != id {
						t.Fatalf("expected rows %v, got %+v", ids, rows)
					}
				}
				return rows
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("binlog did not resume with %v", ids)
		return nil
	}
	if _, err := primary.DB().ExecContext(ctx, "INSERT INTO "+table+" (id,value) VALUES ('before-first','same source'),('before-tail','same source')"); err != nil {
		t.Fatal(err)
	}
	rows := waitRows(capture, "before-first", "before-tail")
	if err := capture.Ack(ctx, viaProxy, rows[0].RawID); err != nil || capture.BufferLen() != 1 {
		t.Fatal(err)
	}
	proxy.SwitchTo(primaryAddr)
	insert(primary, "after-disconnect", "same source")
	rows = waitRows(capture, "before-tail", "after-disconnect")
	if err := capture.Ack(ctx, viaProxy, rows[1].RawID); err != nil {
		t.Fatal(err)
	}
	ver, saved, found, err := primary.LoadConfig(ctx, binlogCheckpointConfigKey)
	var checkpoint binlogCheckpoint
	if err != nil || !found || json.Unmarshal(saved, &checkpoint) != nil || checkpoint.Source != primaryID {
		t.Fatalf("missing original checkpoint: version=%d source=%q err=%v", ver, checkpoint.Source, err)
	}
	// Place the same file and a valid overlapping offset on a different MySQL server.
	for i := range 3 {
		insert(standby, fmt.Sprintf("replacement-only-%d", i), strings.Repeat("x", 50000))
	}
	size, exists, err := binlogFileSize(ctx, standby.DB(), checkpoint.File)
	if err != nil || !exists || uint64(checkpoint.Pos) > size {
		t.Fatalf("fixture failed to overlap coordinates: %s:%d, replacement length=%d err=%v", checkpoint.File, checkpoint.Pos, size, err)
	}
	if err := standby.SaveConfig(ctx, binlogCheckpointConfigKey, ver, saved); err != nil {
		t.Fatal(err)
	}
	insert(primary, "unconfirmed", "must replay from original position")
	id := waitRows(capture, "unconfirmed")[0].RawID
	var mismatch *storage.BinlogSourceMismatch
	if err := capture.Ack(ctx, standby, id); !errors.As(err, &mismatch) || capture.BufferLen() != 1 {
		t.Fatalf("ack on replacement could not preserve unconfirmed row: %v buffer=%d", err, capture.BufferLen())
	}
	event := model.SyncEvent{EventID: "wrong-source-event", TableName: table, PKColumn: "id", PKValue: "unconfirmed", Op: model.OpInsert}
	bound := capture.SourceWriteContext(ctx)
	if _, err := standby.BatchCheckApplied(bound, []string{event.EventID}); !errors.As(err, &mismatch) {
		t.Fatalf("capture deduplication read used the replacement: %v", err)
	}
	if _, err := standby.CommitLocalCaptureBatchTx(bound, []storage.BatchCaptureItem{{Event: &event}}, 0); !errors.As(err, &mismatch) {
		t.Fatalf("capture write on replacement was not rejected: %v", err)
	}

	proxy.SwitchTo(standbyConfig.Addr)
	for range 100 {
		_, err = capture.Poll(ctx, viaProxy, 10)
		if errors.As(err, &mismatch) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !errors.As(err, &mismatch) || mismatch.Expected != primaryID || mismatch.Actual != standbyID || capture.IsStreamingBinlog() {
		t.Fatalf("reconnect did not stop on source change: %v streaming=%v", err, capture.IsStreamingBinlog())
	}
	restart := NewMySQLBinlogCapture()
	defer restart.Close()
	if err := restart.Configure(ctx, viaProxy, []*rules.SyncRule{rule}); !errors.As(err, &mismatch) || restart.IsStreamingBinlog() {
		t.Fatalf("restart accepted copied checkpoint on replacement: %v", err)
	}
	if _, err := RecoveryBinlogPosition(ctx, standby); !errors.As(err, &mismatch) {
		t.Fatalf("recovery reported a position on the replacement: %v", err)
	}
	for _, db := range []*storage.MySQLAdapter{primary, standby} {
		v, payload, found, err := db.LoadConfig(ctx, binlogCheckpointConfigKey)
		if err != nil || !found || v != ver || string(payload) != string(saved) {
			t.Fatalf("checkpoint changed during the blocked switch: version=%d found=%v err=%v", v, found, err)
		}
		gaps, err := storage.LoadHistoryGaps(ctx, db)
		if err != nil || len(gaps) != 0 {
			t.Fatalf("instance change was misclassified as purge: %+v %v", gaps, err)
		}
	}
	proxy.SwitchTo(primaryAddr)
	if err := restart.Configure(ctx, viaProxy, []*rules.SyncRule{rule}); err != nil || !restart.IsStreamingBinlog() {
		t.Fatalf("restore the original source: %v", err)
	}
	if err := restart.Ack(ctx, viaProxy, waitRows(restart, "unconfirmed")[0].RawID); err != nil {
		t.Fatal(err)
	}
}
