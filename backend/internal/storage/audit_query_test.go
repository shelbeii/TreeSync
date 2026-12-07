package storage

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
)

func openTestSQLiteForAudit(t *testing.T) *SQLiteAdapter {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "audit_paged.db")
	db, err := NewSQLiteAdapter(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteAdapter: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.InitSystemTables(context.Background()); err != nil {
		t.Fatalf("InitSystemTables: %v", err)
	}
	return db
}

func TestAuditQueryPaged_Conflicts(t *testing.T) {
	ctx := context.Background()
	db := openTestSQLiteForAudit(t)

	base := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	for i := 1; i <= 25; i++ {
		status := "PENDING"
		tbl := "biz_work_orders"
		pk := fmt.Sprintf("WO-%03d", i)
		summary := fmt.Sprintf("conflict summary #%d", i)
		if i > 12 && i <= 20 {
			status = "AUTO_RESOLVED"
			tbl = "biz_pricing_policy"
			pk = fmt.Sprintf("POL-%03d", i)
		} else if i > 20 {
			status = "RESOLVED"
			tbl = "biz_pricing_policy"
			pk = fmt.Sprintf("POL-%03d", i)
			if i == 25 {
				summary = "discount 100% literal match"
			}
		}
		err := db.SaveConflict(ctx, model.ConflictRecord{
			ConflictID: fmt.Sprintf("cnf-%03d", i),
			EventID:    fmt.Sprintf("evt-%03d", i),
			TableName:  tbl,
			PKColumn:   "id",
			PKValue:    pk,
			Strategy:   rules.ConflictManualReview,
			Status:     status,
			LocalData:  map[string]any{"id": pk, "val": i},
			RemoteData: map[string]any{"id": pk, "val": i + 100},
			LocalHLC:   "1000:0@node-a",
			RemoteHLC:  "1001:0@node-b",
			LocalNode:  "node-a",
			RemoteNode: "node-b",
			Summary:    summary,
			CreatedAt:  base.Add(time.Duration(i) * time.Second),
		})
		if err != nil {
			t.Fatalf("SaveConflict(%d): %v", i, err)
		}
	}

	// Page 1, 2, 3 across ALL statuses: 10 + 10 + 5 = 25 unique records in descending CreatedAt order.
	seen := map[string]bool{}
	for pageIdx, wantLen := range []int{10, 10, 5} {
		p, err := QueryConflictsPaged(ctx, db, ConflictQuery{
			Status: "ALL",
			Limit:  10,
			Offset: pageIdx * 10,
		})
		if err != nil {
			t.Fatalf("page %d: %v", pageIdx+1, err)
		}
		if p.Total != 25 || p.PendingTotal != 12 {
			t.Fatalf("page %d totals = (%d,%d), want (25,12)", pageIdx+1, p.Total, p.PendingTotal)
		}
		wantMore := pageIdx < 2
		if p.HasMore != wantMore {
			t.Fatalf("page %d HasMore=%v, want %v", pageIdx+1, p.HasMore, wantMore)
		}
		if len(p.Items) != wantLen {
			t.Fatalf("page %d len=%d, want %d", pageIdx+1, len(p.Items), wantLen)
		}
		for _, rec := range p.Items {
			if seen[rec.ConflictID] {
				t.Fatalf("duplicate conflict %s across pages", rec.ConflictID)
			}
			seen[rec.ConflictID] = true
		}
	}
	if len(seen) != 25 {
		t.Fatalf("visited %d unique conflicts, want 25", len(seen))
	}

	// Filter by status=RESOLVED -> Total=5, while PendingTotal still reports true 12 pending conflicts.
	resPage, err := QueryConflictsPaged(ctx, db, ConflictQuery{Status: "RESOLVED", Limit: 20, Offset: 0})
	if err != nil {
		t.Fatal(err)
	}
	if resPage.Total != 5 || len(resPage.Items) != 5 || resPage.PendingTotal != 12 || resPage.HasMore {
		t.Fatalf("RESOLVED filter mismatch: %+v", resPage)
	}

	// Case-insensitive search + literal % LIKE wildcard escaping.
	pctPage, err := QueryConflictsPaged(ctx, db, ConflictQuery{Status: "ALL", Search: "100%", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if pctPage.Total != 1 || len(pctPage.Items) != 1 || pctPage.Items[0].ConflictID != "cnf-025" {
		t.Fatalf("literal %% search mismatch: total=%d items=%+v", pctPage.Total, pctPage.Items)
	}

	woPage, err := QueryConflictsPaged(ctx, db, ConflictQuery{Status: "PENDING", Search: "wo-007", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if woPage.Total != 1 || len(woPage.Items) != 1 || woPage.Items[0].PKValue != "WO-007" {
		t.Fatalf("search wo-007 mismatch: %+v", woPage)
	}
}

func TestAuditQueryPaged_DLQAndLightweightProjection(t *testing.T) {
	ctx := context.Background()
	db := openTestSQLiteForAudit(t)

	base := time.Date(2026, 5, 2, 12, 0, 0, 0, time.UTC)
	for i := 1; i <= 22; i++ {
		status := "PENDING"
		errMsg := fmt.Sprintf("schema mismatch missing col_%d", i)
		if i > 15 && i <= 19 {
			status = "RETRIED"
		} else if i > 19 {
			status = "DISMISSED"
			errMsg = "manual dismiss timeout"
		}
		err := db.SaveDLQ(ctx, model.DLQRecord{
			DLQID:      fmt.Sprintf("dlq-%03d", i),
			EventID:    fmt.Sprintf("evt-dlq-%03d", i),
			TableName:  "biz_work_orders",
			PKValue:    fmt.Sprintf("WO-DLQ-%03d", i),
			ErrorMsg:   errMsg,
			RetryCount: i % 3,
			Status:     status,
			CreatedAt:  base.Add(time.Duration(i) * time.Second),
			Payload: model.SyncEvent{
				EventID:   fmt.Sprintf("evt-dlq-%03d", i),
				TableName: "biz_work_orders",
				PKValue:   fmt.Sprintf("WO-DLQ-%03d", i),
				Op:        model.OpUpdate,
				AfterData: map[string]any{"heavy_blob": "very-large-json-payload-content"},
			},
		})
		if err != nil {
			t.Fatalf("SaveDLQ(%d): %v", i, err)
		}
	}

	// Lightweight list (IncludePayload=false): must omit heavy payload JSON while preserving totals & pagination.
	p1, err := QueryDLQPaged(ctx, db, DLQQuery{
		Status:         "PENDING",
		Limit:          10,
		Offset:         0,
		IncludePayload: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	if p1.Total != 15 || p1.PendingTotal != 15 || !p1.HasMore || len(p1.Items) != 10 {
		t.Fatalf("DLQ page 1 mismatch: total=%d pending=%d hasMore=%v len=%d", p1.Total, p1.PendingTotal, p1.HasMore, len(p1.Items))
	}
	for _, it := range p1.Items {
		if it.Payload.EventID != "" || len(it.Payload.AfterData) != 0 {
			t.Fatalf("expected empty Payload when IncludePayload=false, got %+v", it.Payload)
		}
	}

	// Full detail via GetDLQ must still return full payload.
	full, err := db.GetDLQ(ctx, p1.Items[0].DLQID)
	if err != nil || full == nil {
		t.Fatalf("GetDLQ: rec=%v err=%v", full, err)
	}
	if full.Payload.AfterData["heavy_blob"] != "very-large-json-payload-content" {
		t.Fatalf("GetDLQ missing full payload: %+v", full.Payload)
	}

	// Search by error_msg across statuses.
	srch, err := QueryDLQPaged(ctx, db, DLQQuery{
		Status:         "ALL",
		Search:         "manual dismiss",
		Limit:          10,
		IncludePayload: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if srch.Total != 3 || srch.PendingTotal != 15 || len(srch.Items) != 3 {
		t.Fatalf("DLQ search mismatch: total=%d pending=%d len=%d", srch.Total, srch.PendingTotal, len(srch.Items))
	}
	if srch.Items[0].Payload.AfterData["heavy_blob"] != "very-large-json-payload-content" {
		t.Fatalf("expected full payload when IncludePayload=true")
	}
}

func TestAuditQueryPaged_EventsAndGetEventByID(t *testing.T) {
	ctx := context.Background()
	db := openTestSQLiteForAudit(t)

	for i := 1; i <= 30; i++ {
		op := model.OpInsert
		changed := []string{"title", "amount"}
		if i%3 == 0 {
			op = model.OpUpdate
			changed = []string{"status", "special_col"}
		} else if i%5 == 0 {
			op = model.OpDelete
			changed = nil
		}
		evt := &model.SyncEvent{
			EventID:      fmt.Sprintf("evt-out-%03d", i),
			TableName:    "biz_work_orders",
			Op:           op,
			PKColumn:     "order_id",
			PKValue:      fmt.Sprintf("WO-%03d", i),
			OriginNodeID: "station-w1",
			OriginLevel:  2,
			Hops:         []string{"station-w1", "branch-west"},
			HLC:          hlc.Timestamp{PhysicalMS: int64(1700000000000 + i*1000), Logical: 0, NodeID: "station-w1"},
			BeforeData:   map[string]any{"order_id": fmt.Sprintf("WO-%03d", i), "notes": "before-body"},
			AfterData:    map[string]any{"order_id": fmt.Sprintf("WO-%03d", i), "notes": "after-body"},
			ChangedCols:  changed,
		}
		if _, err := db.AppendOutbox(ctx, evt); err != nil {
			t.Fatalf("AppendOutbox(%d): %v", i, err)
		}
	}

	// Lightweight paginated query (IncludePayload=false) + Op filter + ChangedCols search.
	p1, err := QueryEventsPaged(ctx, db, EventQuery{
		Op:             model.OpUpdate,
		Search:         "special_col",
		Limit:          4,
		Offset:         0,
		IncludePayload: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Multiples of 3 in 1..30 => 10 UPDATE events.
	if p1.Total != 10 || !p1.HasMore || len(p1.Events) != 4 {
		t.Fatalf("events page 1 mismatch: total=%d hasMore=%v len=%d", p1.Total, p1.HasMore, len(p1.Events))
	}
	if p1.Events[0].EventID != "evt-out-030" {
		t.Fatalf("expected newest UPDATE evt-out-030 first, got %s", p1.Events[0].EventID)
	}
	for _, ev := range p1.Events {
		if len(ev.BeforeData) != 0 || len(ev.AfterData) != 0 {
			t.Fatalf("expected before/after omitted when IncludePayload=false, got before=%v after=%v", ev.BeforeData, ev.AfterData)
		}
		if len(ev.ChangedCols) == 0 || len(ev.Hops) != 2 {
			t.Fatalf("expected metadata preserved in lightweight list, got %+v", ev)
		}
	}

	// On-demand full event detail lookup.
	detail, err := GetEventByID(ctx, db, "evt-out-030")
	if err != nil || detail == nil {
		t.Fatalf("GetEventByID: evt=%v err=%v", detail, err)
	}
	if detail.BeforeData["notes"] != "before-body" || detail.AfterData["notes"] != "after-body" {
		t.Fatalf("GetEventByID missing full before/after data: %+v", detail)
	}

	// Missing event returns nil, nil cleanly.
	missing, err := GetEventByID(ctx, db, "non-existent-evt")
	if err != nil || missing != nil {
		t.Fatalf("expected nil for missing event, got %v err=%v", missing, err)
	}
}
