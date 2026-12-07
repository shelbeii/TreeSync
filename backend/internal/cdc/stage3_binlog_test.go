package cdc

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
)

func TestStage3_BinlogColResolveErrorNoSilentDropAndDeterministicKey(t *testing.T) {
	activeRules := map[string]*rules.SyncRule{
		"biz_work_orders": {
			TableName:  "biz_work_orders",
			Enabled:    true,
			PrimaryKey: "order_id",
		},
	}

	failLookup := true
	resolver := func(table string, forceRefresh bool) ([]string, error) {
		if failLookup {
			return nil, errors.New("temporary information_schema timeout")
		}
		return []string{"order_id", "status", "amount"}, nil
	}

	proc := newBinlogTxProcessor(
		"treesync_biz",
		"treesync_meta",
		mysql.Position{Name: "mysql-bin.000005", Pos: 100},
		activeRules,
		resolver,
	)

	// Case-insensitive table name in binlog (e.g. lower_case_table_names mismatch)
	upperTM := makeTableMap("TREESYNC_BIZ", "BIZ_WORK_ORDERS", nil)

	_, _, err := proc.HandleEventErr(makeEvent(replication.QUERY_EVENT, 120, &replication.QueryEvent{Query: []byte("BEGIN")}))
	if err != nil {
		t.Fatalf("BEGIN failed: %v", err)
	}

	rowsEv := makeEvent(replication.WRITE_ROWS_EVENTv2, 260, &replication.RowsEvent{
		Table: upperTM,
		Rows: [][]any{
			{"WO-1", "OPEN", int64(100)},
			{"WO-2", "OPEN", int64(200)},
		},
	})

	// 1. Transient DB error during column resolution MUST return an error instead of silently dropping rows!
	if _, _, err := proc.HandleEventErr(rowsEv); err == nil {
		t.Fatal("expected HandleEventErr to return error when column resolver fails transiently")
	}

	// 2. Once DB recovers, retrying the SAME RowsEvent succeeds and produces canonical table names + deterministic SourceEventKeys.
	failLookup = false
	if _, _, err := proc.HandleEventErr(rowsEv); err != nil {
		t.Fatalf("retry HandleEventErr after recovery failed: %v", err)
	}
	committed, pos, err := proc.HandleEventErr(makeEvent(replication.XID_EVENT, 320, &replication.XIDEvent{XID: 42}))
	if err != nil {
		t.Fatalf("XIDEvent failed: %v", err)
	}
	if len(committed) != 2 {
		t.Fatalf("expected 2 committed rows after retry, got %d", len(committed))
	}
	if pos.Name != "mysql-bin.000005" || pos.Pos != 320 {
		t.Fatalf("unexpected committed position: %+v", pos)
	}
	if committed[0].TableName != "biz_work_orders" || committed[1].TableName != "biz_work_orders" {
		t.Fatalf("expected canonical rule table name 'biz_work_orders', got %q and %q", committed[0].TableName, committed[1].TableName)
	}
	if committed[0].SourceEventKey != "mysql-bin.000005:260:0:0" || committed[1].SourceEventKey != "mysql-bin.000005:260:0:1" {
		t.Fatalf("unexpected deterministic SourceEventKeys: %q, %q", committed[0].SourceEventKey, committed[1].SourceEventKey)
	}
}

func TestStage3_BinlogHACaptureControllerStandbyGatingAndSetMaxBufferBroadcast(t *testing.T) {
	ctx := context.Background()
	capPlugin := NewMySQLBinlogCapture()

	// 1. Standby start must skip starting stream/fallback and suppress Poll/Ack
	capPlugin.SetStandby(true)
	if err := capPlugin.Configure(ctx, nil, []*rules.SyncRule{{TableName: "orders", Enabled: true, PrimaryKey: "id"}}); err != nil {
		t.Fatalf("Configure in standby mode must not fail: %v", err)
	}
	if capPlugin.IsStreamingBinlog() {
		t.Fatal("warm standby must never start live binlog streaming")
	}
	capPlugin.PushBinlogChange(model.RawChange{TableName: "orders", Op: model.OpInsert, PKValue: "O-1"})
	polled, err := capPlugin.Poll(ctx, nil, 10)
	if err != nil || len(polled) != 0 {
		t.Fatalf("standby Poll must return 0 events, got (%d, %v)", len(polled), err)
	}

	// 2. PauseForStandby must discard stale buffered T0 events & checkpoint state
	if err := capPlugin.PauseForStandby(); err != nil {
		t.Fatalf("PauseForStandby failed: %v", err)
	}
	if capPlugin.BufferLen() != 0 {
		t.Fatalf("PauseForStandby must discard stale T0 buffer, got len=%d", capPlugin.BufferLen())
	}

	// 3. Raising SetMaxBuffer while producer is waiting on spaceCond MUST broadcast and unblock immediately!
	capPlugin.SetStandby(false)
	capPlugin.SetMaxBuffer(1)
	capPlugin.PushBinlogChange(model.RawChange{TableName: "orders", Op: model.OpInsert, PKValue: "O-2"})
	capPlugin.mu.Lock()
	capPlugin.running = true
	capPlugin.mu.Unlock()

	unblocked := make(chan struct{})
	go func() {
		capPlugin.mu.Lock()
		for capPlugin.maxBuffer > 0 && len(capPlugin.buffer) >= capPlugin.maxBuffer && capPlugin.running {
			capPlugin.spaceCond.Wait()
		}
		capPlugin.mu.Unlock()
		close(unblocked)
	}()

	time.Sleep(25 * time.Millisecond)
	capPlugin.SetMaxBuffer(10)
	select {
	case <-unblocked:
	case <-time.After(2 * time.Second):
		t.Fatal("SetMaxBuffer did not broadcast spaceCond to unblock waiting producer")
	}
}

func TestStage3_BinlogTransactionPayloadUniqueKeysAndDroppedTableIsolation(t *testing.T) {
	activeRules := map[string]*rules.SyncRule{
		"orders":      {TableName: "orders", Enabled: true, PrimaryKey: "id"},
		"dropped_tbl": {TableName: "dropped_tbl", Enabled: true, PrimaryKey: "id"},
	}
	resolver := func(table string, forceRefresh bool) ([]string, error) {
		if table == "orders" {
			return []string{"id", "val"}, nil
		}
		// Simulate a dropped table returning empty schema with nil error
		return nil, nil
	}
	proc := newBinlogTxProcessor(
		"treesync_biz",
		"treesync_meta",
		mysql.Position{Name: "mysql-bin.000005", Pos: 100},
		activeRules,
		resolver,
	)

	ordersTM := makeTableMap("treesync_biz", "orders", nil)
	droppedTM := makeTableMap("treesync_biz", "dropped_tbl", nil)

	// MySQL 8.0.20+ TransactionPayloadEvent stamps every inner event with the payload-start LogPos (500).
	payloadEv := makeEvent(replication.TRANSACTION_PAYLOAD_EVENT, 500, &replication.TransactionPayloadEvent{
		Events: []*replication.BinlogEvent{
			makeEvent(replication.QUERY_EVENT, 500, &replication.QueryEvent{Query: []byte("BEGIN")}),
			makeEvent(replication.WRITE_ROWS_EVENTv2, 500, &replication.RowsEvent{
				Table: ordersTM,
				Rows:  [][]any{{"O-1", "first"}},
			}),
			makeEvent(replication.WRITE_ROWS_EVENTv2, 500, &replication.RowsEvent{
				Table: droppedTM,
				Rows:  [][]any{{"D-1", "gone"}},
			}),
			makeEvent(replication.WRITE_ROWS_EVENTv2, 500, &replication.RowsEvent{
				Table: ordersTM,
				Rows:  [][]any{{"O-2", "second"}},
			}),
			makeEvent(replication.XID_EVENT, 500, &replication.XIDEvent{XID: 99}),
		},
	})

	// 1. Strict pass (HandleEventErr) must return retryable errBinlogTableMetadataMissing and cleanly roll back txPending/txRowsEventSeq.
	if _, _, err := proc.HandleEventErr(payloadEv); !errors.Is(err, errBinlogTableMetadataMissing) {
		t.Fatalf("expected strict HandleEventErr to return errBinlogTableMetadataMissing, got %v", err)
	}
	if len(proc.txPending) != 0 || proc.txRowsEventSeq != 0 {
		t.Fatalf("expected clean rollback after TransactionPayloadEvent error, got pending=%d rowsSeq=%d", len(proc.txPending), proc.txRowsEventSeq)
	}

	// 2. After retry exhaustion, skipMissingTable=true skips ONLY dropped_tbl and preserves both healthy sibling orders rows with unique keys!
	committed, pos, err := proc.handleEventInternal(payloadEv, true)
	if err != nil {
		t.Fatalf("TransactionPayloadEvent(skipMissingTable=true) failed: %v", err)
	}
	if pos.Pos != 500 {
		t.Fatalf("expected committed pos 500, got %+v", pos)
	}
	if len(committed) != 2 {
		t.Fatalf("expected 2 healthy rows preserved (dropped table skipped), got %d", len(committed))
	}
	if committed[0].SourceEventKey == committed[1].SourceEventKey {
		t.Fatalf("collision in TransactionPayloadEvent SourceEventKeys: both got %q", committed[0].SourceEventKey)
	}
	if committed[0].SourceEventKey != "mysql-bin.000005:500:0:0" || committed[1].SourceEventKey != "mysql-bin.000005:500:1:0" {
		t.Fatalf("unexpected compressed payload SourceEventKeys: %q, %q", committed[0].SourceEventKey, committed[1].SourceEventKey)
	}
}
