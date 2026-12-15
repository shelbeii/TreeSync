//go:build dbmatrix

package cdc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/storage"
)

func TestDoc10BinlogPurgeRequiresDurableGap(t *testing.T) {
	dsn := os.Getenv("DOC10_MYSQL_PURGE_DSN")
	if dsn == "" {
		t.Skip("isolated MySQL matrix DSN missing")
	}
	ctx := context.Background()
	meta := fmt.Sprintf("doc10_gap_%d", time.Now().UnixNano())
	db, err := storage.NewMySQLAdapterWithOptions(dsn, meta)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	defer db.DB().ExecContext(ctx, "DROP DATABASE IF EXISTS "+meta)
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}

	capture := NewMySQLBinlogCapture()
	if err := capture.Configure(ctx, db, nil); err != nil || !capture.IsStreamingBinlog() {
		t.Fatalf("start binlog capture: %v", err)
	}
	if err := capture.Close(); err != nil {
		t.Fatal(err)
	}
	_, saved, ok, err := db.LoadConfig(ctx, binlogCheckpointConfigKey)
	if err != nil || !ok {
		t.Fatalf("missing initial checkpoint: %v", err)
	}
	var before binlogCheckpoint
	if err := json.Unmarshal(saved, &before); err != nil {
		t.Fatal(err)
	}
	if _, err := db.DB().ExecContext(ctx, "FLUSH BINARY LOGS"); err != nil {
		t.Fatal(err)
	}
	newPos, err := queryCurrentBinlogPosition(ctx, db.DB(), db.ServerInfo())
	if err != nil || newPos.Name == before.File {
		t.Fatalf("rotate binlog: old=%v actual=%v err=%v", before, newPos, err)
	}
	if _, err := db.DB().ExecContext(ctx, fmt.Sprintf("PURGE BINARY LOGS TO '%s'", newPos.Name)); err != nil {
		t.Fatal(err)
	}
	trigger := meta + ".reject_gap"
	query := "CREATE TRIGGER " + trigger + " BEFORE INSERT ON " + meta + "._sync_config_store" +
		" FOR EACH ROW BEGIN IF NEW.config_key='history_gaps' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='injected gap failure'; END IF; END"
	if _, err := db.DB().ExecContext(ctx, query); err != nil {
		t.Fatal(err)
	}
	resumed := NewMySQLBinlogCapture()
	defer resumed.Close()
	if err := resumed.Configure(ctx, db, nil); err == nil || resumed.IsStreamingBinlog() {
		t.Fatalf("resume should reject a lost position without durable evidence: %v", err)
	}
	_, afterFailure, _, err := db.LoadConfig(ctx, binlogCheckpointConfigKey)
	if err != nil || string(afterFailure) != string(saved) {
		t.Fatalf("checkpoint changed without a durable gap: %s -> %s (%v)", saved, afterFailure, err)
	}
	if _, err := db.DB().ExecContext(ctx, "DROP TRIGGER "+trigger); err != nil {
		t.Fatal(err)
	}
	if err := resumed.Configure(ctx, db, nil); err != nil || !resumed.IsStreamingBinlog() {
		t.Fatalf("resume after restoring metadata storage: %v", err)
	}
	gaps, err := storage.LoadHistoryGaps(ctx, db)
	if err != nil || len(gaps) != 1 || gaps[0].Kind != model.GapKindBinlogPurged || gaps[0].ExpectedPos != fmt.Sprintf("%s:%d", before.File, before.Pos) {
		t.Fatalf("missing purge evidence: %+v, err=%v", gaps, err)
	}
}

func TestDoc15BinlogCheckpointRequiresDurablePosition(t *testing.T) {
	dsn := os.Getenv("DOC10_MYSQL_PURGE_DSN")
	if dsn == "" {
		t.Skip("isolated MySQL matrix DSN missing")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	meta := fmt.Sprintf("doc15_checkpoint_%d", time.Now().UnixNano())
	db, err := storage.NewMySQLAdapterWithOptions(dsn, meta)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	defer db.DB().ExecContext(context.Background(), "DROP DATABASE IF EXISTS "+meta)
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	trigger := meta + ".reject_checkpoint"
	query := "CREATE TRIGGER " + trigger + " BEFORE INSERT ON " + meta + "._sync_config_store" +
		" FOR EACH ROW BEGIN IF NEW.config_key='binlog_checkpoint' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='injected checkpoint failure'; END IF; END"
	if _, err := db.DB().ExecContext(ctx, query); err != nil {
		t.Fatal(err)
	}
	capture := NewMySQLBinlogCapture()
	defer capture.Close()
	if err := capture.Configure(ctx, db, nil); !errors.Is(err, errBinlogCheckpoint) || capture.IsStreamingBinlog() {
		t.Fatalf("initial checkpoint write failure did not stop capture: %v", err)
	}
	if _, _, found, err := db.LoadConfig(ctx, binlogCheckpointConfigKey); err != nil || found {
		t.Fatalf("initial checkpoint unexpectedly exists: found=%v err=%v", found, err)
	}
	if _, err := db.DB().ExecContext(ctx, "DROP TRIGGER "+trigger); err != nil {
		t.Fatal(err)
	}
	for _, payload := range []string{"", "{", `{"file":"mysql-bin.000001","pos":0}`} {
		if err := db.SaveConfig(ctx, binlogCheckpointConfigKey, 42, []byte(payload)); err != nil {
			t.Fatal(err)
		}
		if err := capture.Configure(ctx, db, nil); !errors.Is(err, errBinlogCheckpoint) || capture.IsStreamingBinlog() {
			t.Fatalf("invalid persisted checkpoint did not stop capture: %v", err)
		}
		version, saved, found, err := db.LoadConfig(ctx, binlogCheckpointConfigKey)
		if err != nil || !found || version != 42 || string(saved) != payload {
			t.Fatalf("persisted checkpoint changed: version=%d found=%v err=%v", version, found, err)
		}
	}
	pos, err := queryCurrentBinlogPosition(ctx, db.DB(), db.ServerInfo())
	if err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(binlogCheckpoint{File: pos.Name, Pos: pos.Pos})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SaveConfig(ctx, binlogCheckpointConfigKey, 43, payload); err != nil {
		t.Fatal(err)
	}
	if err := capture.Configure(ctx, db, nil); err != nil || !capture.IsStreamingBinlog() {
		t.Fatalf("valid saved checkpoint could not resume capture: %v", err)
	}
	version, raw, found, err := db.LoadConfig(ctx, binlogCheckpointConfigKey)
	var migrated binlogCheckpoint
	if err != nil || !found || version != 44 || json.Unmarshal(raw, &migrated) != nil || migrated.Source == "" || migrated.File != pos.Name || migrated.Pos != pos.Pos {
		t.Fatalf("legacy checkpoint did not gain a source at the original position: version=%d position=%+v err=%v", version, migrated, err)
	}
	if err := capture.Close(); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []binlogCheckpoint{
		{File: migrated.File, Pos: ^uint32(0), Source: migrated.Source},
		{File: "mysql-bin.bad-index", Pos: 4, Source: migrated.Source},
	} {
		payload, err := json.Marshal(invalid)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.SaveConfig(ctx, binlogCheckpointConfigKey, 45, payload); err != nil {
			t.Fatal(err)
		}
		if err := capture.Configure(ctx, db, nil); !errors.Is(err, errBinlogCheckpoint) || capture.IsStreamingBinlog() {
			t.Fatalf("invalid position %+v did not stop capture: %v", invalid, err)
		}
		v, actual, _, err := db.LoadConfig(ctx, binlogCheckpointConfigKey)
		if err != nil || v != 45 || string(actual) != string(payload) {
			t.Fatalf("invalid checkpoint changed: version=%d err=%v", v, err)
		}
	}
}
