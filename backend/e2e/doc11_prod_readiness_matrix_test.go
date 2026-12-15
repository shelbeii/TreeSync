//go:build dbmatrix

package e2e

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

// Issue 1 (Live MySQL 8.4 + MariaDB 11.4): PK-bound writes MUST NEVER silently hijack another PK row on
// secondary UNIQUE constraint conflicts across single-row, duplicate, batch, and DirectUpsertRow paths.
func TestMatrix_Doc11MySQLSecondaryUniquePKBoundWrite(t *testing.T) {
	fixtures := []struct {
		name string
		dsn  string
	}{
		{"mysql84", os.Getenv("MATRIX_MYSQL84_DSN")},
		{"mariadb114", os.Getenv("MATRIX_MARIADB_DSN")},
	}
	for _, fx := range fixtures {
		t.Run(fx.name, func(t *testing.T) {
			if fx.dsn == "" {
				t.Skipf("%s DSN not configured", fx.name)
			}
			ctx := context.Background()
			suffix := fmt.Sprint(time.Now().UnixNano())
			meta := fmt.Sprintf("doc11_uniq_%s_%s", fx.name, suffix)
			table := fmt.Sprintf("biz_customers_%s", suffix)
			db := waitAdapter(t, "mysql", fx.dsn, "", meta)
			rawDB := db.(interface{ DB() *sql.DB }).DB()

			if err := db.ExecDDL(ctx, "CREATE TABLE "+table+" (id INT PRIMARY KEY, code VARCHAR(32) NOT NULL, name VARCHAR(64) NOT NULL) ENGINE=InnoDB"); err != nil {
				t.Fatalf("create %s: %v", table, err)
			}
			t.Cleanup(func() {
				_ = db.ExecDDL(ctx, "DROP TABLE IF EXISTS "+table)
				_, _ = rawDB.ExecContext(ctx, "DROP DATABASE IF EXISTS "+meta)
			})

			topo, err := topology.NewTopology(1, []*topology.Node{
				{ID: "hq", Role: "group", Online: true},
				{ID: "br", Role: "branch", ParentID: "hq", Online: true},
			})
			if err != nil {
				t.Fatal(err)
			}
			rule := &rules.SyncRule{
				ID: "r-cust", TableName: table, Enabled: true, PrimaryKey: "id",
				ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional,
			}
			eng, err := engine.NewNodeEngine(ctx, "br", db, topology.CaptureTriggerOutbox, &model.ClusterConfig{
				Version: 1, Topology: topo, Rules: []*rules.SyncRule{rule},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer eng.Close()

			// Seed existing business row: id=101, code='C01', name='Alice'
			if _, err := rawDB.ExecContext(ctx, "INSERT INTO "+table+" (id, code, name) VALUES (101, 'C01', 'Alice')"); err != nil {
				t.Fatal(err)
			}

			makeEvt := func(evtID string, id int, code, name string) model.SyncEvent {
				return model.SyncEvent{
					EventID:       evtID,
					TableName:     table,
					Op:            model.OpInsert,
					PKColumn:      "id",
					PKValue:       fmt.Sprint(id),
					OriginNodeID:  "hq",
					ConfigVersion: 1,
					HLC:           eng.Clock().Now(),
					AfterData:     map[string]any{"id": id, "code": code, "name": name},
				}
			}

			// Prime the write metadata cache before a DBA adds a unique index through another connection.
			if err := db.DirectUpsertRow(ctx, table, "id", map[string]any{"id": 101, "code": "C01", "name": "Alice"}); err != nil {
				t.Fatal(err)
			}
			if _, err := rawDB.ExecContext(ctx, "ALTER TABLE "+table+" ADD UNIQUE KEY uk_code (code)"); err != nil {
				t.Fatal(err)
			}
			single := makeEvt("evt-single-tx", 304, "C01", "Single-Tx")
			if applied, err := db.ApplyRemoteEventTx(ctx, single, string(conflict.ActionApplyRemote), single.AfterData, nil); err == nil || applied {
				t.Fatalf("direct transaction must reject a conflicting secondary key after DDL: applied=%t err=%v", applied, err)
			}

			// 1. Single-row sync apply with secondary unique collision (id=202, code='C01').
			conflictEvt := makeEvt("evt-conflict-202-a", 202, "C01", "Bob")
			resp1, err := eng.ApplyBatch(ctx, "hq", []model.SyncEvent{conflictEvt})
			if err != nil || resp1.Applied != 0 || resp1.DLQCount != 1 {
				t.Fatalf("single-row unique collision must go to DLQ: resp=%+v err=%v", resp1, err)
			}

			// 2. Duplicate delivery of same conflicting write must still leave 101 intact and 202 absent.
			respDup, err := eng.ApplyBatch(ctx, "hq", []model.SyncEvent{makeEvt("evt-conflict-202-dup", 202, "C01", "Bob-Dup")})
			if err != nil || respDup.Applied != 0 || respDup.DLQCount != 1 {
				t.Fatalf("duplicate unique collision must also go to DLQ: resp=%+v err=%v", respDup, err)
			}

			// 3. Batch apply [201(C02), 202(C01), 203(C03)] -> 201 & 203 commit, 202 goes to DLQ, 101 untouched!
			respBatch, err := eng.ApplyBatch(ctx, "hq", []model.SyncEvent{
				makeEvt("evt-201", 201, "C02", "Carol"),
				makeEvt("evt-conflict-202-batch", 202, "C01", "Bob-Batch"),
				makeEvt("evt-203", 203, "C03", "Dave"),
			})
			if err != nil || respBatch.Applied != 2 || respBatch.DLQCount != 1 {
				t.Fatalf("batch apply expected 2 applied + 1 DLQ, got %+v err=%v", respBatch, err)
			}

			// Independent raw SQL assertions.
			assertRow := func(id int, wantExists bool, wantCode, wantName string) {
				t.Helper()
				var code, name string
				err := rawDB.QueryRowContext(ctx, "SELECT code, name FROM "+table+" WHERE id = ?", id).Scan(&code, &name)
				if !wantExists {
					if err != sql.ErrNoRows {
						t.Fatalf("id=%d expected absent, got code=%q name=%q err=%v", id, code, name, err)
					}
					return
				}
				if err != nil || code != wantCode || name != wantName {
					t.Fatalf("id=%d got (%q,%q) err=%v, want (%q,%q)", id, code, name, err, wantCode, wantName)
				}
			}
			assertRow(101, true, "C01", "Alice")
			assertRow(202, false, "", "")
			assertRow(201, true, "C02", "Carol")
			assertRow(203, true, "C03", "Dave")

			// Verify PENDING DLQ contains pk_value='202'.
			dlqItems, err := db.ListDLQ(ctx, "PENDING", 20)
			if err != nil || len(dlqItems) < 1 {
				t.Fatalf("expected PENDING DLQ records for id=202, got %+v err=%v", dlqItems, err)
			}
			found202 := false
			for _, item := range dlqItems {
				if item.TableName == table && item.PKValue == "202" && item.Status == "PENDING" {
					found202 = true
				}
			}
			if !found202 {
				t.Fatalf("expected PENDING DLQ for pk=202, got %+v", dlqItems)
			}

			// 4. DirectUpsertRow with secondary unique conflict MUST fail and NOT overwrite 101!
			if err := db.DirectUpsertRow(ctx, table, "id", map[string]any{"id": 303, "code": "C01", "name": "Mallory"}); err == nil {
				t.Fatal("DirectUpsertRow should have rejected secondary UNIQUE collision")
			}
			assertRow(101, true, "C01", "Alice")
			assertRow(303, false, "", "")
			assertRow(304, false, "", "")

			// Concurrent creation of the same PK still succeeds through the PK-bound path.
			const writers = 6
			start := make(chan struct{})
			results := make(chan error, writers)
			for range writers {
				go func() {
					<-start
					results <- db.DirectUpsertRow(ctx, table, "id", map[string]any{"id": 401, "code": "C04", "name": "Shared PK"})
				}()
			}
			close(start)
			for range writers {
				if err := <-results; err != nil {
					t.Errorf("concurrent upsert of the same PK failed: %v", err)
				}
			}
			assertRow(401, true, "C04", "Shared PK")

			// 5. Updating id=101 itself MUST succeed normally!
			updEvt := model.SyncEvent{
				EventID:       "evt-update-101",
				TableName:     table,
				Op:            model.OpUpdate,
				PKColumn:      "id",
				PKValue:       "101",
				OriginNodeID:  "hq",
				ConfigVersion: 1,
				HLC:           eng.Clock().Now(),
				AfterData:     map[string]any{"id": 101, "code": "C01", "name": "Alice-v2"},
			}
			respUpd, err := eng.ApplyBatch(ctx, "hq", []model.SyncEvent{updEvt})
			if err != nil || respUpd.Applied != 1 || respUpd.DLQCount != 0 {
				t.Fatalf("legitimate update to id=101 failed: %+v err=%v", respUpd, err)
			}
			assertRow(101, true, "C01", "Alice-v2")
		})
	}
}

// Issue 2 (Live MySQL 8.4 + MariaDB 11.4 + PostgreSQL 17): Continuous trigger capture during rule hot reload
// and live schema evolution (ALTER TABLE ADD COLUMN) under concurrent INSERT/UPDATE/DELETE traffic -> ZERO missed ops.
func TestMatrix_Doc11ContinuousTriggerCaptureDuringHotReload(t *testing.T) {
	fixtures := []struct {
		name      string
		driver    string
		dsn       string
		bizSchema string
	}{
		{"mysql84", "mysql", os.Getenv("MATRIX_MYSQL84_DSN"), ""},
		{"mariadb114", "mysql", os.Getenv("MATRIX_MARIADB_DSN"), ""},
		{"postgres17", "postgres", os.Getenv("MATRIX_PG_DSN"), "public"},
	}
	for _, fx := range fixtures {
		t.Run(fx.name, func(t *testing.T) {
			if fx.dsn == "" {
				t.Skipf("%s DSN not configured", fx.name)
			}
			ctx := context.Background()
			suffix := fmt.Sprint(time.Now().UnixNano())
			meta := fmt.Sprintf("doc11_trg_%s_%s", fx.name, suffix)
			ordersTbl := fmt.Sprintf("doc11_orders_%s", suffix)
			otherTbl := fmt.Sprintf("doc11_other_%s", suffix)

			srcDB := waitAdapter(t, fx.driver, fx.dsn, fx.bizSchema, meta)
			rawDB := srcDB.(interface{ DB() *sql.DB }).DB()

			if err := srcDB.ExecDDL(ctx, "CREATE TABLE "+ordersTbl+" (id VARCHAR(64) PRIMARY KEY, seq INT NOT NULL, val VARCHAR(64) NOT NULL)"); err != nil {
				t.Fatalf("create %s: %v", ordersTbl, err)
			}
			if err := srcDB.ExecDDL(ctx, "CREATE TABLE "+otherTbl+" (id VARCHAR(64) PRIMARY KEY, val VARCHAR(64) NOT NULL)"); err != nil {
				t.Fatalf("create %s: %v", otherTbl, err)
			}
			t.Cleanup(func() {
				_ = srcDB.ExecDDL(ctx, "DROP TABLE IF EXISTS "+ordersTbl)
				_ = srcDB.ExecDDL(ctx, "DROP TABLE IF EXISTS "+otherTbl)
				if fx.driver == "postgres" {
					_, _ = rawDB.ExecContext(ctx, "DROP SCHEMA IF EXISTS "+meta+" CASCADE")
				} else {
					_, _ = rawDB.ExecContext(ctx, "DROP DATABASE IF EXISTS "+meta)
				}
			})

			dstDB, err := storage.NewSQLiteAdapter(filepath.Join(t.TempDir(), "dst.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer dstDB.Close()
			if err := dstDB.ExecDDL(ctx, "CREATE TABLE "+ordersTbl+" (id TEXT PRIMARY KEY, seq INTEGER NOT NULL, val TEXT NOT NULL, extra_note TEXT DEFAULT '')"); err != nil {
				t.Fatal(err)
			}

			topo, err := topology.NewTopology(1, []*topology.Node{
				{ID: "hq", Role: "group", Online: true},
				{ID: "br", Role: "branch", ParentID: "hq", Online: true},
			})
			if err != nil {
				t.Fatal(err)
			}
			ordersRule := &rules.SyncRule{
				ID: "r-orders", TableName: ordersTbl, Enabled: true, PrimaryKey: "id",
				ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional,
				SchemaMismatchPolicy: rules.SchemaIgnoreExtraCols,
			}
			otherRule := &rules.SyncRule{
				ID: "r-other", TableName: otherTbl, Enabled: true, PrimaryKey: "id",
				ScopeType: rules.ScopeBroadcast, Direction: rules.DirectionBidirectional,
			}

			srcEng, err := engine.NewNodeEngine(ctx, "hq", srcDB, topology.CaptureTriggerOutbox, &model.ClusterConfig{
				Version: 1, Topology: topo, Rules: []*rules.SyncRule{ordersRule},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer srcEng.Close()

			dstEng, err := engine.NewNodeEngine(ctx, "br", dstDB, topology.CaptureTriggerOutbox, &model.ClusterConfig{
				Version: 1, Topology: topo, Rules: []*rules.SyncRule{ordersRule},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer dstEng.Close()

			var predecessorDDL string
			if fx.name == "mysql84" {
				mysql := srcDB.(*storage.MySQLAdapter)
				columns, err := mysql.GetTableColumnTypes(ctx, ordersTbl)
				if err != nil {
					t.Fatal(err)
				}
				info := mysql.ServerInfo()
				predecessorDDL = storage.BuildMySQLTriggerDDLsForInfo(ordersTbl, "id", meta, columns, info)[3]
			}

			// Independent ground-truth state tracker + continuous concurrent writer goroutine.
			var (
				stopWriter atomic.Bool
				writerErr  atomic.Value
				opsDone    atomic.Int64
				mu         sync.Mutex
				expected   = map[string]string{} // id -> val
				wg         sync.WaitGroup
			)

			execSQL := func(q string, args ...any) error {
				_, err := rawDB.ExecContext(ctx, q, args...)
				return err
			}

			wg.Add(1)
			go func() {
				defer wg.Done()
				var seq int
				for !stopWriter.Load() {
					seq++
					id := fmt.Sprintf("K-%04d", seq)
					valIns := fmt.Sprintf("ins-%d", seq)
					valUpd := fmt.Sprintf("upd-%d", seq)

					var insSQL, updSQL, delSQL string
					if fx.driver == "postgres" {
						insSQL = "INSERT INTO " + ordersTbl + " (id, seq, val) VALUES ($1, $2, $3)"
						updSQL = "UPDATE " + ordersTbl + " SET val = $1 WHERE id = $2"
						delSQL = "DELETE FROM " + ordersTbl + " WHERE id = $1"
					} else {
						insSQL = "INSERT INTO " + ordersTbl + " (id, seq, val) VALUES (?, ?, ?)"
						updSQL = "UPDATE " + ordersTbl + " SET val = ? WHERE id = ?"
						delSQL = "DELETE FROM " + ordersTbl + " WHERE id = ?"
					}

					if err := execSQL(insSQL, id, seq, valIns); err != nil {
						writerErr.Store(fmt.Errorf("insert %s: %w", id, err))
						return
					}
					mu.Lock()
					expected[id] = valIns
					mu.Unlock()
					opsDone.Add(1)

					if err := execSQL(updSQL, valUpd, id); err != nil {
						writerErr.Store(fmt.Errorf("update %s: %w", id, err))
						return
					}
					mu.Lock()
					expected[id] = valUpd
					mu.Unlock()
					opsDone.Add(1)

					// Delete every 3rd key so INSERT + UPDATE + DELETE are all exercised under live reload!
					if seq%3 == 0 {
						if err := execSQL(delSQL, id); err != nil {
							writerErr.Store(fmt.Errorf("delete %s: %w", id, err))
							return
						}
						mu.Lock()
						delete(expected, id)
						mu.Unlock()
						opsDone.Add(1)
					}
					time.Sleep(2 * time.Millisecond)
				}
			}()

			// Wait until concurrent writer has started committing ops.
			deadline := time.Now().Add(5 * time.Second)
			for opsDone.Load() < 12 && time.Now().Before(deadline) {
				time.Sleep(10 * time.Millisecond)
			}

			// Phase A: Hot reload unrelated rule (add/remove biz_other) 3 times under active writes.
			for ver := int64(2); ver <= 4; ver++ {
				rList := []*rules.SyncRule{ordersRule}
				if ver%2 == 0 {
					rList = append(rList, otherRule)
				}
				if err := srcEng.HotReloadConfig(ctx, &model.ClusterConfig{
					Version: ver, Topology: topo, Rules: rList,
				}); err != nil {
					stopWriter.Store(true)
					wg.Wait()
					t.Fatalf("Phase A HotReloadConfig v%d: %v", ver, err)
				}
				time.Sleep(25 * time.Millisecond)
			}

			// Phase B: Schema evolution on ordersTbl (ALTER TABLE ADD COLUMN) + live trigger cutover under active writes!
			if err := srcDB.ExecDDL(ctx, "ALTER TABLE "+ordersTbl+" ADD COLUMN extra_note VARCHAR(64) DEFAULT ''"); err != nil {
				stopWriter.Store(true)
				wg.Wait()
				t.Fatalf("ALTER TABLE %s: %v", ordersTbl, err)
			}
			if err := srcEng.HotReloadConfig(ctx, &model.ClusterConfig{
				Version: 5, Topology: topo, Rules: []*rules.SyncRule{ordersRule, otherRule},
			}); err != nil {
				stopWriter.Store(true)
				wg.Wait()
				t.Fatalf("Phase B HotReloadConfig after ALTER TABLE: %v", err)
			}
			time.Sleep(60 * time.Millisecond)

			stopWriter.Store(true)
			wg.Wait()
			if errVal := writerErr.Load(); errVal != nil {
				t.Fatalf("concurrent writer encountered error: %v", errVal)
			}
			if opsDone.Load() < 30 {
				t.Fatalf("expected >= 30 concurrent ops during reload, got %d", opsDone.Load())
			}

			// Write a post-ALTER row using the brand-new extra_note column to prove the cutover trigger captured it.
			var postSQL string
			if fx.driver == "postgres" {
				postSQL = "INSERT INTO " + ordersTbl + " (id, seq, val, extra_note) VALUES ($1, $2, $3, $4)"
			} else {
				postSQL = "INSERT INTO " + ordersTbl + " (id, seq, val, extra_note) VALUES (?, ?, ?, ?)"
			}
			if err := execSQL(postSQL, "POST-ALTER-1", 99999, "after-cutover", "captured-new-col"); err != nil {
				t.Fatalf("post-alter insert: %v", err)
			}
			expected["POST-ALTER-1"] = "after-cutover"

			// Drain all captured raw changes on source and replay entire outbox onto target SQLite engine.
			for i := 0; i < 20; i++ {
				n, err := srcEng.DrainLocalChanges(ctx, 500, 10)
				if err != nil {
					t.Fatalf("DrainLocalChanges: %v", err)
				}
				if n == 0 {
					break
				}
			}
			if predecessorDDL != "" {
				// Recreate the predecessor to model interruption between shadow CREATE and predecessor DROP.
				if err := srcDB.ExecDDL(ctx, predecessorDDL); err != nil {
					t.Fatal(err)
				}
				if err := execSQL(postSQL, "OVERLAP-1", 100000, "during-cutover", "old-schema-phase"); err != nil {
					t.Fatal(err)
				}
				expected["OVERLAP-1"] = "during-cutover"
				for _, want := range []int{1, 0} {
					if n, err := srcEng.CaptureLocalChanges(ctx, 1); err != nil || n != want {
						t.Fatalf("an interrupted trigger cutover must emit once across size-one batches: got=%d want=%d err=%v", n, want, err)
					}
				}
				if err := srcDB.EnsureTriggers(ctx, ordersRule); err != nil {
					t.Fatal(err)
				}
				if err := execSQL(postSQL, "OVERLAP-2", 100001, "cutover-complete", "new-schema-phase"); err != nil {
					t.Fatal(err)
				}
				expected["OVERLAP-2"] = "cutover-complete"
				if n, err := srcEng.CaptureLocalChanges(ctx, 1); err != nil || n != 1 {
					t.Fatalf("replacement must capture after removing its predecessor: n=%d err=%v", n, err)
				}
			}

			// Align target engine config version to v5 (matching source after hot reloads) before replaying outbox.
			if err := dstEng.HotReloadConfig(ctx, &model.ClusterConfig{
				Version: 5, Topology: topo, Rules: []*rules.SyncRule{ordersRule, otherRule},
			}); err != nil {
				t.Fatalf("dst HotReloadConfig v5: %v", err)
			}

			var cursor int64
			var captured int64
			for {
				batch, err := srcDB.FetchOutboxAfter(ctx, cursor, 500)
				if err != nil {
					t.Fatalf("FetchOutboxAfter: %v", err)
				}
				if len(batch) == 0 {
					break
				}
				captured += int64(len(batch))
				resp, err := dstEng.ApplyBatch(ctx, "hq", batch)
				if err != nil || resp.DLQCount != 0 {
					t.Fatalf("dst ApplyBatch failed: resp=%+v err=%v", resp, err)
				}
				cursor = batch[len(batch)-1].SeqID
			}
			wantCaptured := opsDone.Load() + 1
			if predecessorDDL != "" {
				wantCaptured += 2
			}
			if captured != wantCaptured {
				t.Fatalf("business mutations must yield exactly one event each: captured=%d committed=%d", captured, wantCaptured)
			}

			// Verify 100% row-for-row state convergence between writer ground-truth and target DB (ZERO missed ops!).
			dstRows, err := dstDB.QueryRows(ctx, ordersTbl, "id", "", 10000)
			if err != nil {
				t.Fatal(err)
			}
			if len(dstRows) != len(expected) {
				t.Fatalf("%s convergence row count mismatch after %d concurrent ops: dst=%d, expected=%d",
					fx.name, opsDone.Load(), len(dstRows), len(expected))
			}
			for _, row := range dstRows {
				id := fmt.Sprint(row["id"])
				val := fmt.Sprint(row["val"])
				wantVal, ok := expected[id]
				if !ok || val != wantVal {
					t.Fatalf("%s row %s mismatch: got val=%q, want (%v, %q)", fx.name, id, val, ok, wantVal)
				}
				if id == "POST-ALTER-1" && fmt.Sprint(row["extra_note"]) != "captured-new-col" {
					t.Fatalf("%s post-ALTER column extra_note not captured: row=%+v", fx.name, row)
				}
			}
			t.Logf("%s verified 0 missed ops across %d concurrent INSERT/UPDATE/DELETE ops + hot reloads + live ALTER TABLE cutover (%d final rows)",
				fx.name, opsDone.Load(), len(expected))
		})
	}
}

// Issue 4 (Live MySQL 8.4 + MariaDB 11.4 + PostgreSQL 17):
// Part A: Type-safe MySQL coercion (VARCHAR/TEXT byte-for-byte exact; DATETIME UTC normalized).
// Part B: Cross-DB MySQL DECIMAL(18,6) -> PostgreSQL NUMERIC(10,2) pre-write narrowing block & widen-then-succeed.
func TestMatrix_Doc11TypeSafeCoercionAndCrossDBDecimalNarrowing(t *testing.T) {
	mysqlDSN := os.Getenv("MATRIX_MYSQL84_DSN")
	pgDSN := os.Getenv("MATRIX_PG_DSN")
	if mysqlDSN == "" {
		t.Skip("MATRIX_MYSQL84_DSN not configured")
	}

	t.Run("mysql_column_type_aware_coercion", func(t *testing.T) {
		ctx := context.Background()
		suffix := fmt.Sprint(time.Now().UnixNano())
		meta := "doc11_types_meta_" + suffix
		table := "doc11_types_" + suffix
		db := waitAdapter(t, "mysql", mysqlDSN+"?loc=Asia%2FShanghai&time_zone=%27America%2FNew_York%27", "", meta)
		rawDB := db.(interface{ DB() *sql.DB }).DB()

		if err := db.ExecDDL(ctx, "CREATE TABLE "+table+" (id VARCHAR(64) PRIMARY KEY, raw_iso VARCHAR(64) NOT NULL, raw_text TEXT NOT NULL, event_ts DATETIME NOT NULL, event_instant TIMESTAMP(6) NOT NULL) ENGINE=InnoDB"); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = db.ExecDDL(ctx, "DROP TABLE IF EXISTS "+table)
			_, _ = rawDB.ExecContext(ctx, "DROP DATABASE IF EXISTS "+meta)
		})

		topo, _ := topology.NewTopology(1, []*topology.Node{
			{ID: "hq", Role: "group", Online: true},
			{ID: "br", Role: "branch", ParentID: "hq", Online: true},
		})
		rule := &rules.SyncRule{ID: "r-types", TableName: table, Enabled: true, PrimaryKey: "id", ScopeType: rules.ScopeBroadcast}
		eng, err := engine.NewNodeEngine(ctx, "br", db, topology.CaptureTriggerOutbox, &model.ClusterConfig{
			Version: 1, Topology: topo, Rules: []*rules.SyncRule{rule},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer eng.Close()

		const isoVal = "2026-12-01T08:00:00+08:00"
		// The two timestamps share New York wall time but are distinct instants at the DST fold.
		const first = "2026-11-01T01:30:00.123456-04:00"
		const second = "2026-11-01T01:30:00.123456-05:00"
		// 1. DirectUpsertRow path
		if err := db.DirectUpsertRow(ctx, table, "id", map[string]any{
			"id": "direct-1", "raw_iso": isoVal, "raw_text": isoVal, "event_ts": isoVal, "event_instant": first,
		}); err != nil {
			t.Fatalf("DirectUpsertRow: %v", err)
		}
		// 2. ApplyBatch multi-row path
		resp, err := eng.ApplyBatch(ctx, "hq", []model.SyncEvent{
			{
				EventID: "evt-t1", TableName: table, Op: model.OpInsert, PKColumn: "id", PKValue: "batch-1",
				OriginNodeID: "hq", ConfigVersion: 1, HLC: eng.Clock().Now(),
				AfterData: map[string]any{"id": "batch-1", "raw_iso": isoVal, "raw_text": isoVal, "event_ts": isoVal, "event_instant": first},
			},
			{
				EventID: "evt-t2", TableName: table, Op: model.OpInsert, PKColumn: "id", PKValue: "batch-2",
				OriginNodeID: "hq", ConfigVersion: 1, HLC: eng.Clock().Now(),
				AfterData: map[string]any{"id": "batch-2", "raw_iso": isoVal, "raw_text": isoVal, "event_ts": isoVal, "event_instant": second},
			},
		})
		if err != nil || resp.Applied != 2 || resp.DLQCount != 0 {
			t.Fatalf("ApplyBatch coercion test failed: %+v err=%v", resp, err)
		}

		for _, id := range []string{"direct-1", "batch-1", "batch-2"} {
			var gotISO, gotText, gotTS, epoch string
			err := rawDB.QueryRowContext(ctx,
				"SELECT raw_iso, raw_text, DATE_FORMAT(event_ts, '%Y-%m-%d %H:%i:%s'), UNIX_TIMESTAMP(event_instant) FROM "+table+" WHERE id = ?",
				id,
			).Scan(&gotISO, &gotText, &gotTS, &epoch)
			if err != nil {
				t.Fatalf("read back %s: %v", id, err)
			}
			if gotISO != isoVal {
				t.Fatalf("%s VARCHAR column was corrupted: got %q, want %q", id, gotISO, isoVal)
			}
			if gotText != isoVal {
				t.Fatalf("%s TEXT column was corrupted: got %q, want %q", id, gotText, isoVal)
			}
			if gotTS != "2026-12-01 08:00:00" {
				t.Fatalf("%s DATETIME must use the configured driver location, got %q", id, gotTS)
			}
			wantEpoch := "1793511000.123456"
			if id == "batch-2" {
				wantEpoch = "1793514600.123456"
			}
			if epoch != wantEpoch {
				t.Fatalf("%s TIMESTAMP instant shifted: got %s, want %s", id, epoch, wantEpoch)
			}
		}
	})

	t.Run("cross_db_mysql_decimal_18_6_to_pg_numeric_10_2_block_and_widen", func(t *testing.T) {
		if pgDSN == "" {
			t.Skip("MATRIX_PG_DSN not configured")
		}
		ctx := context.Background()
		suffix := fmt.Sprint(time.Now().UnixNano())
		mysqlMeta := "doc11_dec_my_" + suffix
		pgMeta := "doc11_dec_pg_" + suffix
		table := "doc11_money_" + suffix

		myDB := waitAdapter(t, "mysql", mysqlDSN, "", mysqlMeta)
		pgDB := waitAdapter(t, "postgres", pgDSN, "public", pgMeta)
		myRaw := myDB.(interface{ DB() *sql.DB }).DB()
		pgRaw := pgDB.(interface{ DB() *sql.DB }).DB()

		if err := myDB.ExecDDL(ctx, "CREATE TABLE "+table+" (id VARCHAR(64) PRIMARY KEY, amount DECIMAL(18,6) NOT NULL) ENGINE=InnoDB"); err != nil {
			t.Fatal(err)
		}
		if err := pgDB.ExecDDL(ctx, "CREATE TABLE public."+table+" (id VARCHAR(64) PRIMARY KEY, amount NUMERIC(10,2) NOT NULL)"); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = myDB.ExecDDL(ctx, "DROP TABLE IF EXISTS "+table)
			_ = pgDB.ExecDDL(ctx, "DROP TABLE IF EXISTS public."+table)
			_, _ = myRaw.ExecContext(ctx, "DROP DATABASE IF EXISTS "+mysqlMeta)
			_, _ = pgRaw.ExecContext(ctx, "DROP SCHEMA IF EXISTS "+pgMeta+" CASCADE")
		})

		if _, err := myRaw.ExecContext(ctx, "INSERT INTO "+table+" (id, amount) VALUES ('M-1', 1234567890.123456)"); err != nil {
			t.Fatal(err)
		}

		topo, _ := topology.NewTopology(1, []*topology.Node{
			{ID: "hq-mysql", Role: "group", Online: true},
			{ID: "br-pg", Role: "branch", ParentID: "hq-mysql", TransportMode: topology.TransportParentPullPush, Online: true},
		})
		rule := &rules.SyncRule{ID: "r-money", TableName: table, Enabled: true, PrimaryKey: "id", ScopeType: rules.ScopeBroadcast}
		cfg1 := &model.ClusterConfig{Version: 1, Topology: topo, Rules: []*rules.SyncRule{rule}}

		myEng, err := engine.NewNodeEngine(ctx, "hq-mysql", myDB, topology.CaptureTriggerOutbox, cfg1)
		if err != nil {
			t.Fatal(err)
		}
		defer myEng.Close()
		pgEng, err := engine.NewNodeEngine(ctx, "br-pg", pgDB, topology.CaptureTriggerOutbox, cfg1)
		if err != nil {
			t.Fatal(err)
		}
		defer pgEng.Close()

		myAgent := server.NewNodeAgent(myEng, "doc11-matrix-secret", false, time.Second)
		pgAgent := server.NewNodeAgent(pgEng, "doc11-matrix-secret", false, time.Second)
		myAddr, err := myAgent.ListenAndServe("127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer myAgent.Stop()
		pgAddr, err := pgAgent.ListenAndServe("127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer pgAgent.Stop()

		topo2 := topo.Clone()
		topo2.Nodes["hq-mysql"].Endpoint = myAddr
		topo2.Nodes["br-pg"].Endpoint = pgAddr
		cfg2 := &model.ClusterConfig{Version: 2, Topology: topo2, Rules: []*rules.SyncRule{rule}}
		if err := myEng.HotReloadConfig(ctx, cfg2); err != nil {
			t.Fatal(err)
		}
		if err := pgEng.HotReloadConfig(ctx, cfg2); err != nil {
			t.Fatal(err)
		}

		targetNode := topo2.Nodes["br-pg"]

		// 1. Preview MUST detect DECIMAL(18,6) -> NUMERIC(10,2) narrowing!
		preview, err := myAgent.PreviewBootstrapToTarget(ctx, targetNode, server.WholeDBBootstrapOptions{
			RuleID: "r-money", SyncDDL: true,
		})
		if err != nil {
			t.Fatalf("PreviewBootstrapToTarget: %v", err)
		}
		if !preview.HasNarrowingRisks || len(preview.TablePreviews) != 1 {
			t.Fatalf("expected HasNarrowingRisks=true on DECIMAL(18,6)->NUMERIC(10,2), got %+v", preview)
		}
		kinds := map[string]bool{}
		for _, iss := range preview.TablePreviews[0].ColumnIssues {
			kinds[iss.Kind] = true
		}
		if !kinds["decimal_integer_digits_narrowing"] || !kinds["decimal_scale_narrowing"] {
			t.Fatalf("expected both integer digits and scale narrowing issues, got %+v", preview.TablePreviews[0].ColumnIssues)
		}

		// 2. Bootstrap with AllowNarrowing=false MUST block BEFORE writing to PG!
		repBlocked, err := myAgent.PushWholeDatabaseToTargetWithOptions(ctx, targetNode, server.WholeDBBootstrapOptions{
			RuleID: "r-money", SyncDDL: true, AllowNarrowing: false,
		})
		if err != nil {
			t.Fatalf("PushWholeDatabaseToTargetWithOptions (blocked): %v", err)
		}
		if repBlocked.Status != model.BootstrapStatusFailed || repBlocked.TablesFailed != 1 {
			t.Fatalf("expected FAILED report when narrowing blocked, got %+v", repBlocked)
		}
		var pgCount int
		if err := pgRaw.QueryRowContext(ctx, "SELECT COUNT(*) FROM public."+table).Scan(&pgCount); err != nil || pgCount != 0 {
			t.Fatalf("target PG table MUST remain empty when narrowing blocks bootstrap, count=%d err=%v", pgCount, err)
		}

		// 3. Widen PostgreSQL column to NUMERIC(18,6) -> bootstrap succeeds with exact precision!
		if err := pgDB.ExecDDL(ctx, "ALTER TABLE public."+table+" ALTER COLUMN amount TYPE NUMERIC(18,6)"); err != nil {
			t.Fatal(err)
		}
		repOK, err := myAgent.PushWholeDatabaseToTargetWithOptions(ctx, targetNode, server.WholeDBBootstrapOptions{
			RuleID: "r-money", SyncDDL: true, AllowNarrowing: false,
		})
		if err != nil {
			t.Fatalf("PushWholeDatabaseToTargetWithOptions (widened): %v", err)
		}
		if repOK.Status != model.BootstrapStatusSuccess || repOK.TablesSynced != 1 || repOK.TablesFailed != 0 {
			t.Fatalf("expected SUCCESS after widening target column, got %+v", repOK)
		}
		var gotAmount string
		if err := pgRaw.QueryRowContext(ctx, "SELECT amount::text FROM public."+table+" WHERE id = 'M-1'").Scan(&gotAmount); err != nil {
			t.Fatal(err)
		}
		if strings.TrimSpace(gotAmount) != "1234567890.123456" {
			t.Fatalf("precision lost after widened cross-DB sync: got %q, want 1234567890.123456", gotAmount)
		}
	})
}

func TestMatrix_Doc11LegacyMySQLPreservesTriggerAndTimestamp(t *testing.T) {
	dsn := os.Getenv("MATRIX_MYSQL56_DSN")
	if dsn == "" {
		t.Skip("MATRIX_MYSQL56_DSN not configured")
	}
	ctx := context.Background()
	suffix := fmt.Sprint(time.Now().UnixNano())
	table, meta := "doc11_legacy_"+suffix, "doc11_legacy_meta_"+suffix
	db := waitAdapter(t, "mysql", dsn+"?loc=Asia%2FShanghai&time_zone=%27%2B00%3A00%27", "", meta)
	mysql := db.(*storage.MySQLAdapter)
	raw := mysql.DB()
	t.Cleanup(func() {
		_ = db.ExecDDL(ctx, "DROP TABLE IF EXISTS "+table)
		_, _ = raw.ExecContext(ctx, "DROP DATABASE IF EXISTS "+meta)
	})
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.ExecDDL(ctx, "CREATE TABLE "+table+" (id INT PRIMARY KEY, ts TIMESTAMP(6) NULL, label VARCHAR(32)) ENGINE=InnoDB"); err != nil {
		t.Fatal(err)
	}
	rule := &rules.SyncRule{ID: "legacy", TableName: table, PrimaryKey: "id", Enabled: true}
	if err := db.EnsureTriggers(ctx, rule); err != nil {
		t.Fatal(err)
	}
	if err := db.EnsureTriggers(ctx, rule); err != nil {
		t.Fatalf("unchanged legacy trigger with escaped text must support hot reload: %v", err)
	}
	if err := db.DirectUpsertRow(ctx, table, "id", map[string]any{"id": 1, "ts": "2026-12-01T08:00:00.123456+08:00"}); err != nil {
		t.Fatal(err)
	}
	var epoch string
	if err := raw.QueryRowContext(ctx, "SELECT UNIX_TIMESTAMP(ts) FROM "+table+" WHERE id=1").Scan(&epoch); err != nil || epoch != "1796083200.123456" {
		t.Fatalf("legacy MySQL shifted TIMESTAMP instant: epoch=%q err=%v", epoch, err)
	}
	if err := db.DirectUpsertRow(ctx, table, "id", map[string]any{"id": 2, "ts": "2050-01-01T00:00:00Z"}); err == nil {
		t.Fatal("out-of-range TIMESTAMP must be rejected even on a nullable column")
	}
	if err := db.ExecDDL(ctx, "ALTER TABLE "+table+" ADD COLUMN extra VARCHAR(32)"); err != nil {
		t.Fatal(err)
	}
	if err := db.EnsureTriggers(ctx, rule); err == nil || !strings.Contains(err.Error(), "cannot safely replace") {
		t.Fatalf("legacy MySQL must fail closed on in-place capture trigger changes: %v", err)
	}
	if _, err := raw.ExecContext(ctx, "INSERT INTO "+table+" (id, extra) VALUES (3, 'legacy-still-active')"); err != nil {
		t.Fatal(err)
	}
	captures, err := db.FetchRawChanges(ctx, 0, 10)
	var inserted int
	for _, captured := range captures {
		if captured.Op == model.OpInsert && captured.PKValue == "3" {
			inserted++
		}
	}
	if err != nil || inserted != 1 {
		t.Fatalf("original capture trigger must survive rejected replacement: rows=%+v err=%v", captures, err)
	}
}
