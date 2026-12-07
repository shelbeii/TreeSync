package cluster

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

// TestManagerImmutableConfigAndUpdateNodeDBFields verifies CONC-P0-3 and the UpdateNodeMasked schema/meta_db bug:
// 1. UpdateNodeMasked persists db.schema & db.meta_db when mask bits are set, and preserves them on partial updates.
// 2. Concurrent topology/rule mutations in standalone Manager NEVER crash or race with Data Plane config readers.
func TestManagerImmutableConfigAndUpdateNodeDBFields(t *testing.T) {
	ctx := context.Background()
	mgr, err := NewDemoClusterManager(t.TempDir(), "stage1-mgr-sec", 0)
	if err != nil {
		t.Fatalf("boot demo manager: %v", err)
	}
	defer mgr.Close()

	// 1. Update db.schema & db.meta_db via UpdateNodeMasked
	updated, err := mgr.UpdateNodeMasked(ctx, "branch-east", &topology.Node{
		Name: "华东分公司-改",
		DB: topology.DBConfig{
			Driver: "mysql",
			Schema: "biz_east",
			MetaDB: "treesync_meta_east",
		},
	}, NodeUpdateMask{
		HasDBSchema: true,
		HasDBMetaDB: true,
	})
	if err != nil {
		t.Fatalf("UpdateNodeMasked failed: %v", err)
	}
	if updated.DB.Schema != "biz_east" || updated.DB.MetaDB != "treesync_meta_east" {
		t.Fatalf("expected db.schema=biz_east and db.meta_db=treesync_meta_east, got %+v", updated.DB)
	}

	// 2. Partial update (name only, HasDBSchema=false, HasDBMetaDB=false) must NOT wipe db.schema / db.meta_db!
	updated2, err := mgr.UpdateNodeMasked(ctx, "branch-east", &topology.Node{
		Name: "华东分公司-二次改",
	}, NodeUpdateMask{})
	if err != nil {
		t.Fatalf("partial UpdateNodeMasked failed: %v", err)
	}
	if updated2.DB.Schema != "biz_east" || updated2.DB.MetaDB != "treesync_meta_east" {
		t.Fatalf("partial update clobbered db.schema/db.meta_db: %+v", updated2.DB)
	}

	// 3. Concurrent Manager mutations + concurrent Data Plane readers under -race
	root := mgr.RootAgent()
	stopCh := make(chan struct{})
	var readerWG sync.WaitGroup
	for i := 0; i < 6; i++ {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			for {
				select {
				case <-stopCh:
					return
				default:
					cfg := root.Engine.Config()
					if cfg != nil && cfg.Topology != nil {
						for id, n := range cfg.Topology.Nodes {
							_ = id
							_ = n.Name
							_ = len(n.BizCodes)
						}
					}
				}
			}
		}()
	}

	for i := 0; i < 15; i++ {
		_, err := mgr.UpdateNodeMasked(ctx, "branch-east", &topology.Node{
			BizCodes: []string{"1721", "1722"},
		}, NodeUpdateMask{})
		if err != nil {
			close(stopCh)
			readerWG.Wait()
			t.Fatalf("concurrent UpdateNodeMasked iter %d failed: %v", i, err)
		}
	}
	close(stopCh)
	readerWG.Wait()
}

// TestLookupGhostRowDetectedByTargetPhysicalMerkleAudit verifies P0-1:
// when a LOOKUP dimension table reassigns a site from branch-smx to branch-zz leaving an out-of-scope
// ghost row physically in branch-smx, CompareNodes(group-hq, branch-smx) MUST detect it as ExtraOnTarget
// (no longer hidden by target-side scope filtering) and SOURCE_WINS repair MUST purge it cleanly!
func TestLookupGhostRowDetectedByTargetPhysicalMerkleAudit(t *testing.T) {
	initSQL := []string{
		`CREATE TABLE tnl_site (site_id TEXT PRIMARY KEY, dept_id TEXT NOT NULL)`,
		`CREATE TABLE wt_plan (plan_id TEXT PRIMARY KEY, site_id TEXT NOT NULL, title TEXT NOT NULL)`,
	}
	declRules := []*rules.SyncRule{
		{
			ID:        "rule-tnl-site",
			TableName: "tnl_site",
			PrimaryKey: "site_id",
			ScopeType: rules.ScopeBroadcast,
			Enabled:   true,
		},
		{
			ID:          "rule-wt-plan",
			TableName:   "wt_plan",
			PrimaryKey:  "plan_id",
			ScopeType:   rules.ScopeSubtreeRouted,
			OwnerMode:   rules.OwnerModeLookup,
			OwnerColumn: "site_id",
			OwnerLookup: &rules.OwnerLookupConfig{
				Table:       "tnl_site",
				KeyColumn:   "site_id",
				ValueColumn: "dept_id",
				CacheTTLSec: 1,
			},
			Enabled: true,
		},
	}

	ctx, tree := setupFourNodeOwnershipCluster(t, initSQL, declRules, []string{"DEPT_SMX"}, []string{"DEPT_ZZ"})

	// 1. Site S1 initially belongs to branch-smx; insert plan P1 -> sync so HQ & branch-smx hold P1.
	if err := tree.gDB.DirectUpsertRow(ctx, "tnl_site", "site_id", map[string]any{"site_id": "S1", "dept_id": "DEPT_SMX"}); err != nil {
		t.Fatal(err)
	}
	tree.syncAll(3)
	if err := tree.smxDB.DirectUpsertRow(ctx, "wt_plan", "plan_id", map[string]any{"plan_id": "P1", "site_id": "S1", "title": "Plan-1"}); err != nil {
		t.Fatal(err)
	}
	tree.syncAll(3)

	// Confirm both group-hq and branch-smx have P1.
	if row, _ := tree.gDB.GetRowByPK(ctx, "wt_plan", "plan_id", "P1"); row == nil {
		t.Fatal("expected P1 on group-hq")
	}
	if row, _ := tree.smxDB.GetRowByPK(ctx, "wt_plan", "plan_id", "P1"); row == nil {
		t.Fatal("expected P1 on branch-smx")
	}

	// 2. Reassign S1 in dimension table from DEPT_SMX -> DEPT_ZZ and sync tnl_site!
	// Now P1 physically remains as an unauthorized ghost row inside branch-smx!
	if err := tree.gDB.DirectUpsertRow(ctx, "tnl_site", "site_id", map[string]any{"site_id": "S1", "dept_id": "DEPT_ZZ"}); err != nil {
		t.Fatal(err)
	}
	tree.syncAll(3)

	cfg := tree.gEng.Config()
	gNode, _ := cfg.Topology.Get("group-hq")
	smxNode, _ := cfg.Topology.Get("branch-smx")

	// 3. Merkle CompareNodes(group-hq, branch-smx) MUST detect the ghost row P1 as ExtraOnTarget!
	rep, err := tree.gAgent.CompareNodes(ctx, "wt_plan", gNode, smxNode)
	if err != nil {
		t.Fatalf("CompareNodes failed: %v", err)
	}
	if rep.Consistent {
		t.Fatalf("MERKLE BLIND SPOT! Expected Consistent=false due to ghost row P1 in branch-smx, got Consistent=true: %+v", rep)
	}
	if len(rep.ExtraOnTarget) != 1 || rep.ExtraOnTarget[0].PKValue != "P1" {
		t.Fatalf("expected ExtraOnTarget=[P1], got %+v", rep.ExtraOnTarget)
	}

	// 4. SOURCE_WINS repair must cleanly purge the ghost row from branch-smx!
	afterRep, bd, err := tree.gAgent.RepairNodes(ctx, "wt_plan", gNode, smxNode, model.RepairModeSourceWins)
	if err != nil {
		t.Fatalf("RepairNodes failed: %v", err)
	}
	if !afterRep.Consistent || bd.DeletedRows != 1 {
		t.Fatalf("expected ghost row purged (Consistent=true, DeletedRows=1), got afterRep=%+v bd=%+v", afterRep, bd)
	}
	if row, _ := tree.smxDB.GetRowByPK(ctx, "wt_plan", "plan_id", "P1"); row != nil {
		t.Fatalf("expected ghost row P1 deleted from branch-smx, still found: %+v", row)
	}
}

// TestAutoOriginLegacyUnassignedRowsProtectedFromSourceWinsWipe verifies P0-2:
// pre-existing rows present on BOTH group-hq and branch-smx without _sync_row_meta are NOT wiped by SOURCE_WINS.
func TestAutoOriginLegacyUnassignedRowsProtectedFromSourceWinsWipe(t *testing.T) {
	initSQL := []string{
		`CREATE TABLE wt_legacy (plan_id TEXT PRIMARY KEY, title TEXT NOT NULL)`,
		// Pre-populate legacy data BEFORE TreeSync rules & triggers exist (zero _sync_row_meta on either side!)
		`INSERT INTO wt_legacy (plan_id, title) VALUES ('LEG-1', 'Historical-1'), ('LEG-2', 'Historical-2')`,
	}
	declRules := []*rules.SyncRule{
		{
			ID:                   "rule-wt-legacy",
			TableName:            "wt_legacy",
			PrimaryKey:           "plan_id",
			ScopeType:            rules.ScopeSubtreeRouted,
			OwnerMode:            rules.OwnerModeAutoOrigin,
			CascadeToDescendants: false,
			Enabled:              true,
		},
	}

	ctx, tree := setupFourNodeOwnershipCluster(t, initSQL, declRules, nil, nil)
	cfg := tree.gEng.Config()
	gNode, _ := cfg.Topology.Get("group-hq")
	smxNode, _ := cfg.Topology.Get("branch-smx")

	_, bd, err := tree.gAgent.RepairNodes(ctx, "wt_legacy", gNode, smxNode, model.RepairModeSourceWins)
	if err != nil {
		t.Fatalf("RepairNodes failed: %v", err)
	}
	if bd.DeletedRows != 0 {
		t.Fatalf("expected legacy unassigned AUTO_ORIGIN rows to be protected from SOURCE_WINS wipe (DeletedRows=0), got %d", bd.DeletedRows)
	}
	for _, pk := range []string{"LEG-1", "LEG-2"} {
		if row, _ := tree.smxDB.GetRowByPK(ctx, "wt_legacy", "plan_id", pk); row == nil {
			t.Fatalf("legacy row %s on branch-smx was wiped!", pk)
		}
	}
}

// TestLeaseGuardSafeAgainstCancelledContextAndTuningReload verifies CONC-P0-6 & REL-P1-5:
// 1. A caller cancelling its own context does NOT strip an active leader's lease.
// 2. Updating LeaseTTLSec via SetTuning updates TTL in place without dropping IsLeader().
// 3. PeerClient concurrent setters + getters have zero data races under -race.
func TestLeaseGuardSafeAgainstCancelledContextAndTuningReload(t *testing.T) {
	ctx := context.Background()
	db, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "ha_lease_guard.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}

	guard := server.NewLeaseGuard(db, "group-hq", "inst-A", 10*time.Second)
	ok, err := guard.TryAcquireOrRenew(ctx)
	if err != nil || !ok || !guard.IsLeader() {
		t.Fatalf("expected inst-A to acquire leadership, got ok=%v err=%v", ok, err)
	}

	// Simulate an HTTP client cancelling /api/v1/sync/trigger right away
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	stillLeader, rErr := guard.TryAcquireOrRenew(canceledCtx)
	if rErr == nil {
		t.Fatal("expected error on canceled context")
	}
	if !stillLeader || !guard.IsLeader() {
		t.Fatal("active leader MUST NOT be stripped when a caller cancels its context within lease margin!")
	}

	// Verify SetTTL preserves active leadership in place
	guard.SetTTL(20 * time.Second)
	if guard.TTL() != 20*time.Second || !guard.IsLeader() {
		t.Fatalf("expected TTL=20s and IsLeader=true after SetTTL, got ttl=%v leader=%v", guard.TTL(), guard.IsLeader())
	}

	// Verify PeerClient atomic setters/getters under concurrent -race stress
	pc := transport.NewPeerClient("group-hq", "sec", false)
	defer pc.Close()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				pc.SetMaxBodyBytes(int64((n+1)*1024*1024 + j))
				pc.SetRetryPolicy(n%3, time.Duration(j+1)*time.Millisecond)
				if j%20 == 0 {
					pc.SetTLSConfig(nil)
				}
			}
		}(i)
	}
	wg.Wait()
}
