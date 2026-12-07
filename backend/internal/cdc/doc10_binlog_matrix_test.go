//go:build dbmatrix

package cdc

import (
	"context"
	"encoding/json"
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
