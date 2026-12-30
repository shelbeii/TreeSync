package cdc

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
)

func TestRound6_WatermarkPollSameSecondNullCaseInsensitiveAndEviction(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "wm.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, `CREATE TABLE items (ID INTEGER PRIMARY KEY, val TEXT, UPDATED_AT TEXT)`); err != nil {
		t.Fatal(err)
	}
	// Row 1 has fixed 1-second timestamp; Row 2 has NULL watermark
	if err := db.DirectUpsertRow(ctx, "items", "ID", map[string]any{"ID": 1, "val": "v1", "UPDATED_AT": "2026-12-26 10:00:00"}); err != nil {
		t.Fatal(err)
	}
	if err := db.DirectUpsertRow(ctx, "items", "ID", map[string]any{"ID": 2, "val": "null-v1", "UPDATED_AT": nil}); err != nil {
		t.Fatal(err)
	}

	capPlugin := NewWatermarkPollCapture("updated_at") // intentionally lowercase vs UPPERCASE DB columns!
	r := &rules.SyncRule{ID: "r1", TableName: "items", PrimaryKey: "id", Enabled: true}
	if err := capPlugin.Configure(ctx, db, []*rules.SyncRule{r}); err != nil {
		t.Fatal(err)
	}

	// 1. Initial poll captures both rows despite column case mismatch
	c1, err := capPlugin.Poll(ctx, db, 100)
	if err != nil || len(c1) != 2 {
		t.Fatalf("expected 2 initial rows, got len=%d err=%v", len(c1), err)
	}
	if err := capPlugin.Ack(ctx, db, c1[len(c1)-1].RawID); err != nil {
		t.Fatal(err)
	}

	// 2. Same-second update on row 1 + NULL-watermark update on row 2 MUST BOTH be detected!
	if err := db.DirectUpsertRow(ctx, "items", "ID", map[string]any{"ID": 1, "val": "v2-same-second", "UPDATED_AT": "2026-12-26 10:00:00"}); err != nil {
		t.Fatal(err)
	}
	if err := db.DirectUpsertRow(ctx, "items", "ID", map[string]any{"ID": 2, "val": "null-v2", "UPDATED_AT": nil}); err != nil {
		t.Fatal(err)
	}
	c2, err := capPlugin.Poll(ctx, db, 100)
	if err != nil || len(c2) != 2 {
		t.Fatalf("expected 2 updates (same-second + NULL watermark), got len=%d err=%v", len(c2), err)
	}
	if err := capPlugin.Ack(ctx, db, c2[len(c2)-1].RawID); err != nil {
		t.Fatal(err)
	}

	// 3. Delete row 2, perform clean full sweep (evicts row 2 from snapshot), then re-insert row 2 with same NULL watermark!
	if err := db.DirectDeleteRow(ctx, "items", "ID", "2"); err != nil {
		t.Fatal(err)
	}
	cSweep, err := capPlugin.Poll(ctx, db, 100)
	if err != nil || len(cSweep) != 0 {
		t.Fatalf("expected 0 changes on delete sweep, got len=%d err=%v", len(cSweep), err)
	}
	if err := db.DirectUpsertRow(ctx, "items", "ID", map[string]any{"ID": 2, "val": "null-v2", "UPDATED_AT": nil}); err != nil {
		t.Fatal(err)
	}
	c3, err := capPlugin.Poll(ctx, db, 100)
	if err != nil || len(c3) != 1 || c3[0].PKValue != "2" {
		t.Fatalf("expected re-inserted row 2 to be detected after sweep eviction, got %+v err=%v", c3, err)
	}
}

func TestRound6_BinlogDSNHelpersAndWatermarkCleanup(t *testing.T) {
	if dsnHasLocParam("user:alloc=1@tcp(127.0.0.1:3306)/db?parseTime=true") {
		t.Fatal("dsnHasLocParam matched password substring instead of query param")
	}
	if !dsnHasLocParam("user:pass@tcp(127.0.0.1:3306)/db?parseTime=true&loc=Local") {
		t.Fatal("dsnHasLocParam failed to match query parameter loc=Local")
	}

	// Custom unregistered TLS profile must fail closed instead of silently downgrading to plaintext
	dsnCfg := mysqldriver.NewConfig()
	dsnCfg.Addr = "127.0.0.1:3306"
	dsnCfg.TLSConfig = "custom-prod-ca"
	if _, err := makeBinlogSyncerConfig(&storage.MySQLAdapter{}, dsnCfg, 1, "biz"); err == nil {
		t.Fatal("expected makeBinlogSyncerConfig to fail closed on custom TLS profile without tls.Config")
	}

	// Canceled InitializeBinlogRecoveryWatermark must remove partial file so retries don't fail with EEXIST
	wmPath := filepath.Join(t.TempDir(), "wm.sqlite")
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := InitializeBinlogRecoveryWatermark(canceledCtx, wmPath, "node-a"); err == nil {
		t.Fatal("expected error with canceled context")
	}
	if _, statErr := os.Stat(wmPath); !os.IsNotExist(statErr) {
		t.Fatalf("expected failed InitializeBinlogRecoveryWatermark to clean up partial file, statErr=%v", statErr)
	}
}
