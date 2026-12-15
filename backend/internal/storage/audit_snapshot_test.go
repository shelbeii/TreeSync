package storage

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/topology"
)

func TestAuditSnapshotKeepsOneReadBoundaryAcrossConcurrentWrites(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "snapshot.db")
	reader, err := NewSQLiteAdapter(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	writer, err := NewSQLiteAdapter(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.Close() })
	for _, statement := range []string{
		"CREATE TABLE snapshot_rows (id TEXT PRIMARY KEY, val TEXT)",
		"INSERT INTO snapshot_rows (id, val) VALUES ('a', 'a0'), ('b', 'b0'), ('c', 'c0')",
	} {
		if err := writer.ExecDDL(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	view, err := OpenAuditSnapshot(ctx, reader, &rules.SyncRule{TableName: "snapshot_rows", PrimaryKey: "id"})
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	first, err := view.ReadPage(ctx, "snapshot_rows", "", 1)
	if err != nil || len(first) != 1 || first[0]["id"] != "a" {
		t.Fatalf("snapshot page 1: rows=%v err=%v", first, err)
	}
	for _, statement := range []string{
		"INSERT INTO snapshot_rows (id, val) VALUES ('aa', 'new')",
		"UPDATE snapshot_rows SET val = 'b1' WHERE id = 'b'",
		"DELETE FROM snapshot_rows WHERE id = 'c'",
	} {
		if err := writer.ExecDDL(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	remaining, err := view.ReadPage(ctx, "snapshot_rows", "a", 3)
	if err != nil || len(remaining) != 2 || remaining[0]["id"] != "b" || remaining[0]["val"] != "b0" || remaining[1]["id"] != "c" {
		t.Fatalf("snapshot page 2 mixed versions: rows=%v err=%v", remaining, err)
	}
	live, err := writer.QueryRows(ctx, "snapshot_rows", "id", "a", 3)
	if err != nil || len(live) != 2 || live[0]["id"] != "aa" || live[1]["id"] != "b" || live[1]["val"] != "b1" {
		t.Fatalf("concurrent writes did not commit: rows=%v err=%v", live, err)
	}
}

func TestAuditSnapshotBatchesOwnersWithinReadBoundary(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	db, err := NewSQLiteAdapter(filepath.Join(t.TempDir(), "owners.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		"CREATE TABLE orders (id TEXT PRIMARY KEY, department TEXT)",
		"CREATE TABLE departments (id INTEGER PRIMARY KEY, owner TEXT)",
		"INSERT INTO departments VALUES (7, 'E'), (8, NULL)",
		`WITH RECURSIVE ids(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM ids WHERE n<105)
		 INSERT INTO orders SELECT printf('%03d',n), 'missing' FROM ids`,
		"UPDATE orders SET department='007' WHERE id IN ('001','105')",
		"UPDATE orders SET department='8' WHERE id='002'",
		"INSERT INTO _sync_row_meta (table_name,pk_value,last_hlc,last_origin_node,last_origin_level,last_event_id,col_stamps_json,owner_node_id) VALUES ('orders','002','0:0:','',0,'','{}','west')",
	} {
		if err := db.ExecDDL(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	topo, err := topology.NewTopology(1, []*topology.Node{
		{ID: "hq", Role: "group", Online: true},
		{ID: "east", Role: "branch", ParentID: "hq", Online: true, BizCodes: []string{"E"}},
		{ID: "west", Role: "branch", ParentID: "hq", Online: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	rule := &rules.SyncRule{TableName: "orders", PrimaryKey: "id", ScopeType: rules.ScopeSubtreeRouted,
		OwnerMode: rules.OwnerModeLookup, OwnerColumn: "department", CascadeToDescendants: true,
		OwnerLookup: &rules.OwnerLookupConfig{Table: "departments", KeyColumn: "id", ValueColumn: "owner"}}
	view, err := OpenOnlineSnapshot(ctx, db, rule)
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	rows, err := view.ReadPage(ctx, "orders", "", 110)
	if err != nil || len(rows) != 105 {
		t.Fatalf("read snapshot rows: %d %v", len(rows), err)
	}
	for _, stmt := range []string{
		"UPDATE departments SET owner='west' WHERE id=7",
		"UPDATE _sync_row_meta SET owner_node_id='east' WHERE table_name='orders' AND pk_value='002'",
	} {
		if err := db.ExecDDL(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	keys := make([]string, len(rows))
	for i := range rows {
		keys[i] = fmt.Sprint(rows[i]["id"])
	}
	owners, err := view.ResolveOwners(ctx, rule, topo, "hq", rows, keys)
	if err != nil || len(owners) != 105 || owners["001"] != "east" || owners["105"] != "east" || owners["002"] != "west" || owners["104"] != "" {
		t.Fatalf("snapshot resolved wrong owners: %+v %v", owners, err)
	}
}
