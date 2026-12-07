package storage

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestTransientDBErrorClassificationAndRetry(t *testing.T) {
	transientErrs := []error{
		errors.New("Error 1213 (40001): Deadlock found when trying to get lock; try restarting transaction"),
		errors.New("Error 1205 (HY000): Lock wait timeout exceeded"),
		errors.New("ERROR: deadlock detected (SQLSTATE 40P01)"),
		errors.New("ERROR: could not serialize access due to concurrent update (SQLSTATE 40001)"),
		errors.New("database is locked (SQLITE_BUSY)"),
		errors.New("driver: bad connection"),
		errors.New("read tcp: connection reset by peer"),
	}
	for _, err := range transientErrs {
		if !IsTransientDBError(err) {
			t.Errorf("expected IsTransientDBError(%q) == true", err.Error())
		}
	}

	deterministicErrs := []error{
		errors.New("Error 1054 (42S22): Unknown column 'foo' in 'field list'"),
		errors.New("schema mismatch: target table missing columns [extra_v2]"),
		errors.New("ERROR: duplicate key value violates unique constraint (SQLSTATE 23505)"),
		errors.New("Data too long for column 'title' at row 1"),
	}
	for _, err := range deterministicErrs {
		if IsTransientDBError(err) {
			t.Errorf("expected IsTransientDBError(%q) == false", err.Error())
		}
	}

	// Verify RetryTransient retries transient failures until success
	attempts := 0
	err := RetryTransient(context.Background(), 4, func() error {
		attempts++
		if attempts < 3 {
			return errors.New("Error 1213 (40001): Deadlock found")
		}
		return nil
	})
	if err != nil || attempts != 3 {
		t.Fatalf("expected success on 3rd attempt, got (err=%v, attempts=%d)", err, attempts)
	}

	// Verify RetryTransient does NOT retry deterministic errors
	detAttempts := 0
	detErr := RetryTransient(context.Background(), 4, func() error {
		detAttempts++
		return errors.New("schema mismatch: missing col")
	})
	if detErr == nil || detAttempts != 1 {
		t.Fatalf("deterministic error must fail immediately on 1st attempt, got (err=%v, attempts=%d)", detErr, detAttempts)
	}

	// Verify extended Stage-1 transient classifications (context.Canceled, Windows TCP, pgx, disk full)
	extendedTransient := []error{
		context.Canceled,
		sql.ErrConnDone,
		sql.ErrTxDone,
		errors.New("read tcp 10.0.0.1: wsarecv: An existing connection was forcibly closed by the remote host"),
		errors.New("pgx: conn closed unexpectedly"),
		errors.New("pgx: conn busy"),
		errors.New("Error 1021 (HY000): Disk full"),
		errors.New("ERROR: could not extend file (SQLSTATE 53100)"),
		errors.New("database or disk is full (SQLITE_FULL)"),
	}
	for _, err := range extendedTransient {
		if !IsTransientDBError(err) {
			t.Errorf("expected IsTransientDBError(%v) == true", err)
		}
	}

	// Verify RetryTransient exits immediately on context.Canceled without sleeping/retrying
	cancelAttempts := 0
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = RetryTransient(cancelCtx, 4, func() error {
		cancelAttempts++
		return context.Canceled
	})
	if cancelAttempts != 1 {
		t.Fatalf("expected immediate exit on context.Canceled (1 attempt), got %d", cancelAttempts)
	}
}

func TestSQLiteImplicitFKSchemaIntrospectNoSelfDeadlock(t *testing.T) {
	db, err := NewSQLiteAdapter(filepath.Join(t.TempDir(), "fk_deadlock.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer db.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if err := db.ExecDDL(ctx, `CREATE TABLE parent_tbl (id TEXT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatal(err)
	}
	// Implicit target column FK (`REFERENCES parent_tbl` omitting `(id)`) causes PRAGMA foreign_key_list
	// to return NULL for `to`, previously triggering a deterministic single-goroutine self-deadlock on MaxOpenConns(1)!
	if err := db.ExecDDL(ctx, `CREATE TABLE child_tbl (cid TEXT PRIMARY KEY, pid TEXT REFERENCES parent_tbl)`); err != nil {
		t.Fatal(err)
	}

	sc, err := db.GetTableSchema(ctx, "child_tbl")
	if err != nil {
		t.Fatalf("GetTableSchema deadlocked or failed: %v", err)
	}
	if sc == nil || len(sc.ForeignKeys) != 1 {
		t.Fatalf("expected 1 FK on child_tbl, got %+v", sc)
	}
	if sc.ForeignKeys[0].RefTable != "parent_tbl" || len(sc.ForeignKeys[0].RefColumns) != 1 || sc.ForeignKeys[0].RefColumns[0] != "id" {
		t.Fatalf("expected resolved implicit FK parent_tbl(id), got %+v", sc.ForeignKeys[0])
	}
}

func TestDynamicDriverRegistry(t *testing.T) {
	drivers := SupportedDrivers()
	joined := strings.Join(drivers, ",")
	for _, want := range []string{"mariadb", "mysql", "pg", "postgres", "postgresql", "sqlite", "sqlite3"} {
		if !strings.Contains(joined, want) {
			t.Errorf("SupportedDrivers() missing built-in driver %q: %v", want, drivers)
		}
	}

	// Register a custom mock dialect (demonstrates DM8 / KingbaseES / Oracle extensibility)
	called := false
	RegisterDriver("dm8_custom_test", func(opts AdapterOptions) (DBAdapter, error) {
		called = true
		return NewSQLiteAdapter(opts.DSN)
	})

	db, err := OpenAdapterWithConfig("DM8_CUSTOM_TEST", t.TempDir()+"/custom.db", "", "")
	if err != nil {
		t.Fatalf("OpenAdapterWithConfig for custom registered driver failed: %v", err)
	}
	defer db.Close()
	if !called {
		t.Fatal("custom registered driver factory was not invoked")
	}
}

func TestCompositePrimaryKeyParsingAndSQL(t *testing.T) {
	cols, err := ParsePrimaryKeys(" tenant_id , order_id ")
	if err != nil {
		t.Fatalf("ParsePrimaryKeys composite failed: %v", err)
	}
	if len(cols) != 2 || cols[0] != "tenant_id" || cols[1] != "order_id" {
		t.Fatalf("unexpected parsed cols: %v", cols)
	}

	if _, err := ParsePrimaryKeys("tenant_id, order_id; DROP TABLE x"); err == nil {
		t.Fatal("expected SQL injection in composite PK to be rejected")
	}

	parts, err := SplitPKValue("T01|ORD-99", cols)
	if err != nil || len(parts) != 2 || parts[0] != "T01" || parts[1] != "ORD-99" {
		t.Fatalf("SplitPKValue failed: (%v, %v)", parts, err)
	}

	// MySQL composite trigger & upsert
	trigMySQL := strings.Join(BuildMySQLTriggerDDLs("biz_items", "tenant_id,order_id", []string{"tenant_id", "order_id", "qty"}), "\n")
	if !strings.Contains(trigMySQL, "CONCAT_WS('|', CAST(NEW.`tenant_id` AS CHAR), CAST(NEW.`order_id` AS CHAR))") {
		t.Fatalf("MySQL composite trigger missing CONCAT_WS:\n%s", trigMySQL)
	}
	upMySQL := BuildMySQLUpsertSQL("biz_items", "tenant_id,order_id", []string{"order_id", "qty", "tenant_id"}, true)
	if !strings.Contains(upMySQL, "ON DUPLICATE KEY UPDATE `qty` = `_ts_new`.`qty`") || strings.Contains(upMySQL, "UPDATE `tenant_id`") {
		t.Fatalf("MySQL composite upsert should only update non-PK columns, got: %s", upMySQL)
	}

	// PostgreSQL composite trigger & ON CONFLICT
	trigPG := strings.Join(BuildPostgresTriggerDDLs("biz_items", "tenant_id,order_id", "public", "treesync_meta", DefaultPostgresServerInfo()), "\n")
	if !strings.Contains(trigPG, `concat_ws('|', CAST(NEW."tenant_id" AS TEXT), CAST(NEW."order_id" AS TEXT))`) {
		t.Fatalf("PG composite trigger missing concat_ws:\n%s", trigPG)
	}
	upPG := BuildPostgresUpsertSQL("public", "biz_items", "tenant_id,order_id", []string{"order_id", "qty", "tenant_id"})
	if !strings.Contains(upPG, `ON CONFLICT ("tenant_id", "order_id") DO UPDATE SET "qty" = EXCLUDED."qty"`) {
		t.Fatalf("PG composite upsert unexpected SQL: %s", upPG)
	}
}
