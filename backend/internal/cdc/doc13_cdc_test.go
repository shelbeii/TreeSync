package cdc

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
)

type reviewFaultRows struct{ storage.DBAdapter }

func (d reviewFaultRows) QueryRows(ctx context.Context, table, pk, after string, limit int) ([]map[string]any, error) {
	if table == "cold" {
		return nil, errors.New("injected business SELECT failure")
	}
	return d.DBAdapter.QueryRows(ctx, table, pk, after, limit)
}

func TestDoc13WatermarkReadFaultVisible(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "wm.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	capture := NewWatermarkPollCapture("updated_at")
	wrapped := reviewFaultRows{db}
	list := []*rules.SyncRule{{ID: "cold", TableName: "cold", PrimaryKey: "id", Enabled: true}}
	if err := capture.Configure(ctx, wrapped, list); err != nil {
		t.Fatal(err)
	}
	rows, err := capture.Poll(ctx, wrapped, 10)
	t.Logf("failed source read: events=%d poll_error=%v", len(rows), err)
	if err == nil {
		t.Fatal("source failure must be visible to the caller")
	}
}

func TestDoc13WatermarkFairProgress(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "wm.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"hot", "cold"} {
		if err := db.ExecDDL(ctx, "CREATE TABLE "+table+" (id TEXT PRIMARY KEY, updated_at TEXT)"); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.DirectUpsertRow(ctx, "cold", "id", map[string]any{"id": "before-hot", "updated_at": "1"}); err != nil {
		t.Fatal(err)
	}
	capture := NewWatermarkPollCapture("updated_at")
	list := []*rules.SyncRule{
		{ID: "hot", TableName: "hot", PrimaryKey: "id", Enabled: true},
		{ID: "cold", TableName: "cold", PrimaryKey: "id", Enabled: true},
	}
	if err := capture.Configure(ctx, db, list); err != nil {
		t.Fatal(err)
	}
	seen := make(map[string]int)
	for n := 0; n < 20; n++ {
		id := fmt.Sprintf("%04d", n)
		if err := db.DirectUpsertRow(ctx, "hot", "id", map[string]any{"id": id, "updated_at": id}); err != nil {
			t.Fatal(err)
		}
		rows, err := capture.Poll(ctx, db, 1)
		if err != nil || len(rows) != 1 {
			t.Fatalf("poll %d rows=%+v err=%v", n, rows, err)
		}
		seen[rows[0].TableName]++
		if err := capture.Ack(ctx, db, rows[0].RawID); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("after 20 successful scans: observed events per table=%v", seen)
	if seen["cold"] == 0 {
		t.Fatal("continuous writes to the first table starved a pending row in the second table")
	}
}
