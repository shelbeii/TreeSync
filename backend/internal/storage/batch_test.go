package storage

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
)

func TestSQLiteBatchCapableAdapter_CaptureApplyAndRelayAtomicity(t *testing.T) {
	ctx := context.Background()
	db, err := NewSQLiteAdapter(filepath.Join(t.TempDir(), "batch.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatalf("init sys tables: %v", err)
	}
	if err := db.ExecDDL(ctx, `CREATE TABLE biz_items (id TEXT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if err := db.EnsureTriggers(ctx, &rules.SyncRule{TableName: "biz_items", PrimaryKey: "id", Enabled: true}); err != nil {
		t.Fatalf("ensure triggers: %v", err)
	}

	// 1. Write 2 rows directly -> triggers populate _sync_raw_capture
	_ = db.DirectUpsertRow(ctx, "biz_items", "id", map[string]any{"id": "L1", "val": "a"})
	_ = db.DirectUpsertRow(ctx, "biz_items", "id", map[string]any{"id": "L2", "val": "b"})
	raws, err := db.FetchRawChanges(ctx, 0, 10)
	if err != nil || len(raws) != 2 {
		t.Fatalf("expected 2 raw changes, got (%d, %v)", len(raws), err)
	}

	clk := hlc.NewClock("node-a")
	items := make([]BatchCaptureItem, 0, 2)
	var maxRaw int64
	for _, rc := range raws {
		if rc.RawID > maxRaw {
			maxRaw = rc.RawID
		}
		ts := clk.Now()
		evt := model.SyncEvent{
			EventID: "cap-node-a-" + rc.PKValue, TableName: "biz_items", Op: model.OpInsert,
			PKColumn: "id", PKValue: rc.PKValue, OriginNodeID: "node-a", HLC: ts, AfterData: rc.AfterData,
		}
		meta := &conflict.RowMeta{
			TableName: "biz_items", PKValue: rc.PKValue, LastHLC: ts, LastOriginNode: "node-a", LastEventID: evt.EventID,
		}
		items = append(items, BatchCaptureItem{Event: &evt, RowMeta: meta, MarkOrigin: true})
	}

	emitted, err := db.CommitLocalCaptureBatchTx(ctx, items, maxRaw)
	if err != nil || emitted != 2 {
		t.Fatalf("CommitLocalCaptureBatchTx = (%d, %v), want (2, nil)", emitted, err)
	}
	// Raw capture MUST already be deleted inside the same atomic tx
	leftover, _ := db.FetchRawChanges(ctx, 0, 10)
	if len(leftover) != 0 {
		t.Fatalf("expected 0 leftover raw changes after atomic batch capture, got %d", len(leftover))
	}

	// 2. BatchCheckApplied & BatchGetRowMeta
	appliedMap, err := db.BatchCheckApplied(ctx, []string{"cap-node-a-L1", "cap-node-a-L2", "missing"})
	if err != nil || !appliedMap["cap-node-a-L1"] || !appliedMap["cap-node-a-L2"] || appliedMap["missing"] {
		t.Fatalf("unexpected BatchCheckApplied result: (%+v, %v)", appliedMap, err)
	}
	metaMap, err := db.BatchGetRowMeta(ctx, "biz_items", []string{"L1", "L2", "L3"})
	if err != nil || len(metaMap) != 2 || metaMap["L1"] == nil || metaMap["L2"] == nil {
		t.Fatalf("unexpected BatchGetRowMeta result: (%+v, %v)", metaMap, err)
	}

	// 3. ApplyRemoteBatchTx with business DML + atomic relay + in-TX idempotency + loop-guard suppression!
	ts1, ts2 := clk.Now(), clk.Now()
	relay1 := model.SyncEvent{
		EventID: "rem-1", TableName: "biz_items", Op: model.OpInsert, PKColumn: "id", PKValue: "R1",
		OriginNodeID: "node-b", ReceivedFrom: "node-b", HLC: ts1, AfterData: map[string]any{"id": "R1", "val": "remote-1"},
	}
	evt2 := model.SyncEvent{
		EventID: "rem-2", TableName: "biz_items", Op: model.OpInsert, PKColumn: "id", PKValue: "R2",
		OriginNodeID: "node-b", HLC: ts2, AfterData: map[string]any{"id": "R2", "val": "remote-2"},
	}
	applyItems := []BatchApplyItem{
		{
			Event: relay1, Action: string(conflict.ActionApplyRemote), FinalData: relay1.AfterData,
			NewMeta:    &conflict.RowMeta{TableName: "biz_items", PKValue: "R1", LastHLC: ts1, LastOriginNode: "node-b", LastEventID: "rem-1"},
			RelayEvent: &relay1,
		},
		{
			Event: evt2, Action: string(conflict.ActionApplyRemote), FinalData: evt2.AfterData,
			NewMeta: &conflict.RowMeta{TableName: "biz_items", PKValue: "R2", LastHLC: ts2, LastOriginNode: "node-b", LastEventID: "rem-2"},
		},
		// Duplicate inside same batch must be skipped idempotently
		{
			Event: evt2, Action: string(conflict.ActionApplyRemote), FinalData: evt2.AfterData,
		},
	}

	res, err := db.ApplyRemoteBatchTx(ctx, applyItems)
	if err != nil {
		t.Fatalf("ApplyRemoteBatchTx failed: %v", err)
	}
	if res.Applied != 2 || res.SkippedIdemp != 1 || res.Relayed != 1 {
		t.Fatalf("unexpected BatchApplyResult: %+v, want Applied=2 SkippedIdemp=1 Relayed=1", res)
	}
	// Session guard must have suppressed triggers during batch apply (0 raw_capture loop rows!)
	loopRaws, _ := db.FetchRawChanges(ctx, 0, 10)
	if len(loopRaws) != 0 {
		t.Fatalf("loop prevention guard failed in ApplyRemoteBatchTx: got %d raw rows", len(loopRaws))
	}
	// Verify atomic relay landed in _sync_outbox alongside L1, L2
	outbox, _ := db.FetchOutboxAfter(ctx, 0, 20)
	if len(outbox) != 3 {
		t.Fatalf("expected 3 total outbox rows (2 local + 1 relayed), got %d", len(outbox))
	}
}
