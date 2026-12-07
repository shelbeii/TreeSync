package reconcile

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func TestStage2_MultisetBucketAcc_OrderIndependentAndNoXORCancel(t *testing.T) {
	items := [][2]string{
		{"pk-1", "hash-aaa"},
		{"pk-2", "hash-bbb"},
		{"pk-3", "hash-ccc"},
		{"pk-4", "hash-ddd"},
		{"pk-5", "hash-eee"},
	}

	var accFwd, accRev, accShuf multisetBucketAcc
	for _, it := range items {
		accFwd.Add(it[0], it[1])
	}
	for i := len(items) - 1; i >= 0; i-- {
		accRev.Add(items[i][0], items[i][1])
	}
	for _, idx := range []int{2, 4, 0, 3, 1} {
		accShuf.Add(items[idx][0], items[idx][1])
	}

	hFwd := accFwd.FinalizeHex(len(items))
	hRev := accRev.FinalizeHex(len(items))
	hShuf := accShuf.FinalizeHex(len(items))
	if hFwd != hRev || hFwd != hShuf {
		t.Fatalf("multisetBucketAcc must be strictly order-independent: fwd=%s rev=%s shuf=%s", hFwd, hRev, hShuf)
	}

	// Verify duplicate elements NEVER self-cancel (unlike naive XOR where A ^ A == 0!)
	var accEmpty, accDup multisetBucketAcc
	accDup.Add("pk-x", "hash-same")
	accDup.Add("pk-x", "hash-same")
	if accEmpty.FinalizeHex(0) == accDup.FinalizeHex(2) || accEmpty.FinalizeHex(2) == accDup.FinalizeHex(2) {
		t.Fatalf("duplicate multiset elements must NOT cancel out to empty hash")
	}
}

func TestStage2_StreamingMerklePhase1_O1RAMAndMatchesPhase2(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "merkle.db"))
	if err != nil {
		t.Fatalf("NewSQLiteAdapter: %v", err)
	}
	defer db.Close()

	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatalf("InitSystemTables: %v", err)
	}
	if err := db.ExecDDL(ctx, `CREATE TABLE biz_m (id TEXT PRIMARY KEY, owner TEXT, amount TEXT)`); err != nil {
		t.Fatalf("ExecDDL: %v", err)
	}
	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Name: "HQ", Role: "group", Online: true},
		{ID: "b1", Name: "B1", Role: "branch", ParentID: "hq", Online: true},
	})
	if err != nil {
		t.Fatalf("NewTopology: %v", err)
	}
	rule := &rules.SyncRule{
		ID:          "r-m",
		TableName:   "biz_m",
		PrimaryKey:  "id",
		ScopeType:   rules.ScopeSubtreeRouted,
		OwnerColumn: "owner",
		Enabled:     true,
	}

	for i := 0; i < 120; i++ {
		owner := "b1"
		if i%3 == 0 {
			owner = "hq"
		}
		if err := db.DirectUpsertRow(ctx, "biz_m", "id", map[string]any{
			"id":     fmt.Sprintf("ROW-%04d", i),
			"owner":  owner,
			"amount": fmt.Sprintf("%d.50", i*10),
		}); err != nil {
			t.Fatalf("seed row %d: %v", i, err)
		}
	}

	// Phase 1: includeRowHashes = false -> MUST NOT allocate RowHash maps or rowByPK!
	p1Buckets, p1Rows, err := ComputeScopedBucketsForNode(ctx, db, topo, rule, "hq", "b1", false, nil, nil)
	if err != nil {
		t.Fatalf("Phase 1 failed: %v", err)
	}
	if p1Rows != nil {
		t.Fatalf("Phase 1 must not retain rowByPK in RAM")
	}
	for _, b := range p1Buckets {
		if b.RowHash != nil {
			t.Fatalf("Phase 1 bucket %d must have nil RowHash (true O(1) RAM!), got len=%d", b.BucketID, len(b.RowHash))
		}
	}

	// Phase 2: includeRowHashes = true -> hashes MUST match Phase 1 bit-for-bit!
	p2Buckets, p2Rows, err := ComputeScopedBucketsForNode(ctx, db, topo, rule, "hq", "b1", true, nil, nil)
	if err != nil {
		t.Fatalf("Phase 2 failed: %v", err)
	}
	if len(p2Rows) != 80 { // 120 - 40 hq-only rows = 80 rows in b1's scope
		t.Fatalf("expected 80 rows in b1 scope, got %d", len(p2Rows))
	}
	for i := range p1Buckets {
		if p1Buckets[i].RowCount != p2Buckets[i].RowCount || p1Buckets[i].Hash != p2Buckets[i].Hash {
			t.Fatalf("bucket %d Phase 1 vs Phase 2 mismatch: p1=(%d,%s) p2=(%d,%s)",
				i, p1Buckets[i].RowCount, p1Buckets[i].Hash, p2Buckets[i].RowCount, p2Buckets[i].Hash)
		}
	}
}

func TestStage3_ScopedSnapshotPageFilteredMidBatchHasMore(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "snap-filter.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, `CREATE TABLE orders (id TEXT PRIMARY KEY, station_id TEXT, val TEXT)`); err != nil {
		t.Fatal(err)
	}
	rows := [][3]string{
		{"1", "station-e1", "a"},
		{"2", "station-e1", "b"},
		{"3", "station-w1", "c"},
		{"4", "station-e1", "d"},
		{"5", "station-e1", "e"},
		{"6", "station-w1", "f"},
	}
	for _, r := range rows {
		if err := db.DirectUpsertRow(ctx, "orders", "id", map[string]any{"id": r[0], "station_id": r[1], "val": r[2]}); err != nil {
			t.Fatal(err)
		}
	}

	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "group-hq", Name: "HQ", Role: "group", Level: 0, Online: true},
		{ID: "station-e1", Name: "E1", Role: "station", ParentID: "group-hq", Level: 1, Online: true},
		{ID: "station-w1", Name: "W1", Role: "station", ParentID: "group-hq", Level: 1, Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	rule := &rules.SyncRule{
		ID:          "r-orders",
		TableName:   "orders",
		Enabled:     true,
		PrimaryKey:  "id",
		ScopeType:   rules.ScopeSubtreeRouted,
		OwnerMode:   rules.OwnerModeColumn,
		OwnerColumn: "station_id",
		Direction:   rules.DirectionBidirectional,
	}

	var gotIDs []string
	afterPK := ""
	pages := 0
	for {
		pages++
		if pages > 10 {
			t.Fatal("infinite pagination loop")
		}
		page, err := FetchScopedSnapshotPageWithResolver(ctx, db, topo, rule, "station-e1", afterPK, 2, nil)
		if err != nil {
			t.Fatalf("FetchScopedSnapshotPageWithResolver page %d failed: %v", pages, err)
		}
		for _, r := range page.Rows {
			gotIDs = append(gotIDs, fmt.Sprint(r["id"]))
		}
		if pages == 1 && !page.HasMore {
			t.Fatalf("page 1 broke early at limit=2 inside 6-row scan yet returned HasMore=false (tail rows dropped!)")
		}
		if !page.HasMore || page.NextPK == "" || page.NextPK == afterPK {
			break
		}
		afterPK = page.NextPK
	}
	want := []string{"1", "2", "4", "5"}
	if len(gotIDs) != len(want) {
		t.Fatalf("expected %v rows for station-e1, got %v", want, gotIDs)
	}
	for i := range want {
		if gotIDs[i] != want[i] {
			t.Fatalf("row[%d] = %q, want %q (all=%v)", i, gotIDs[i], want[i], gotIDs)
		}
	}
}
