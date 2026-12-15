package reconcile

import (
	"context"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
)

func TestStreamScopedAuditRowsKeepsReadViewAcrossPages(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "audit.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.ExecDDL(ctx, "CREATE TABLE audit_rows (id INTEGER PRIMARY KEY, value TEXT NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<225) INSERT INTO audit_rows SELECT i, 'initial' FROM n"); err != nil {
		t.Fatal(err)
	}
	rule := &rules.SyncRule{TableName: "audit_rows", PrimaryKey: "id", ScopeType: rules.ScopeBroadcast}
	base, _, err := ComputeScopedBucketsForNodeVersioned(ctx, db, nil, rule, "source", "source", false, nil, nil, HashVersion2)
	if err != nil {
		t.Fatal(err)
	}
	selected := make(map[int]bool)
	for i := range DefaultBucketCount {
		selected[i] = true
	}
	seen := make(map[string]any)
	streamed, err := StreamScopedAuditRows(ctx, db, nil, rule, "source", "source", HashVersion2, selected,
		func(pk, _ string, row map[string]any) error {
			seen[pk] = row["value"]
			if len(seen) == 1 {
				for _, stmt := range []string{
					"UPDATE audit_rows SET value='changed' WHERE id=210",
					"DELETE FROM audit_rows WHERE id=220",
					"INSERT INTO audit_rows VALUES (501,'new')",
				} {
					if err := db.ExecDDL(ctx, stmt); err != nil {
						return err
					}
				}
			}
			return nil
		})
	if err != nil || len(seen) != 225 || seen["210"] != "initial" || seen["220"] != "initial" || seen["501"] != nil || !reflect.DeepEqual(base, streamed) {
		t.Fatalf("stream mixed read views: rows=%d row210=%v row220=%v row501=%v err=%v", len(seen), seen["210"], seen["220"], seen["501"], err)
	}
	live, _, err := ComputeScopedBucketsForNodeVersioned(ctx, db, nil, rule, "source", "source", false, nil, nil, HashVersion2)
	if err != nil || reflect.DeepEqual(live, streamed) {
		t.Fatalf("expected concurrent changes outside the captured view: %v", err)
	}
}
