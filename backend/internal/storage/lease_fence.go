package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"time"
)

var ErrLeaseFenced = errors.New("write rejected because the leader lease changed or expired")

const mysqlLeaseClockMillis = "TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP(3)) DIV 1000"

type leaderFence struct {
	key, holder string
	term        int64
	nowMillis   int64
	leasePool   *sql.DB
}

type leaderFenceKey struct{}

// WithLeaderFence captures the authority of a write when the operation begins.
// A zero nowMillis delegates expiration checks to the database clock.
func WithLeaderFence(ctx context.Context, key, holder string, term, nowMillis int64, leaseDB DBAdapter) context.Context {
	if _, found := ctx.Value(leaderFenceKey{}).(leaderFence); found {
		return ctx
	}
	fence := leaderFence{key: key, holder: holder, term: term, nowMillis: nowMillis}
	if mysql, ok := leaseDB.(*MySQLAdapter); ok {
		fence.leasePool = mysql.db
	}
	return context.WithValue(ctx, leaderFenceKey{}, fence)
}

func mysqlDDLLockKey(metaDB, leaseKey string) string {
	sum := sha256.Sum256([]byte(metaDB + ":" + leaseKey))
	return "treesync:ddl:" + hex.EncodeToString(sum[:20])
}

func checkLeaderFenceQuery(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, table, dialect string, withShareLock bool) error {
	fence, ok := ctx.Value(leaderFenceKey{}).(leaderFence)
	if !ok {
		return nil
	}
	arg := "?"
	clock := "CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)"
	lock := ""
	switch dialect {
	case "mysql":
		clock = mysqlLeaseClockMillis
		if withShareLock {
			lock = " LOCK IN SHARE MODE"
		}
	case "postgres":
		arg = "$1"
		clock = "CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT)"
		if withShareLock {
			lock = " FOR SHARE"
		}
	}
	var holder string
	var term, expires, now int64
	query := fmt.Sprintf("SELECT holder_id, fencing_term, expires_at_ms, %s FROM %s WHERE lease_key = %s%s", clock, table, arg, lock)
	if err := q.QueryRowContext(ctx, query, fence.key).Scan(&holder, &term, &expires, &now); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrLeaseFenced
		}
		return err
	}
	if fence.nowMillis > 0 {
		now = fence.nowMillis
	}
	if holder != fence.holder || term != fence.term || expires <= now {
		return ErrLeaseFenced
	}
	return nil
}

func checkLeaderFence(ctx context.Context, tx *sql.Tx, table, dialect string) error {
	return checkLeaderFenceQuery(ctx, tx, table, dialect, true)
}

func checkLeaderFencePreflight(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, table, dialect string) error {
	return checkLeaderFenceQuery(ctx, q, table, dialect, false)
}

func commitLeaderWrite(ctx context.Context, tx *sql.Tx, table, dialect string) error {
	if err := checkLeaderFence(ctx, tx, table, dialect); err != nil {
		return err
	}
	return tx.Commit()
}

// beginFencedWrite checks the actual connection before MySQL statements can
// change either transactional or non-transactional tables.
func beginFencedWrite(ctx context.Context, db interface {
	BeginTx(context.Context, *sql.TxOptions) (*sql.Tx, error)
}, dialect string, options *sql.TxOptions) (*sql.Tx, error) {
	tx, err := db.BeginTx(ctx, options)
	if err != nil {
		return nil, err
	}
	if dialect == "mysql" {
		if err := checkMySQLBinlogSource(ctx, tx); err != nil {
			_ = tx.Rollback()
			return nil, err
		}
	}
	return tx, nil
}

func withLeaderWrite(ctx context.Context, db *sql.DB, table, dialect string, write func(sqlExecer) error) error {
	checkSource := dialect == "mysql" && mysqlBinlogSource(ctx) != ""
	if _, ok := ctx.Value(leaderFenceKey{}).(leaderFence); !ok && !checkSource {
		return write(db)
	}
	tx, err := beginFencedWrite(ctx, db, dialect, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := write(tx); err != nil {
		return err
	}
	return commitLeaderWrite(ctx, tx, table, dialect)
}

func execLeaderWrite(ctx context.Context, db *sql.DB, table, dialect, query string, args ...any) (sql.Result, error) {
	if _, ok := ctx.Value(leaderFenceKey{}).(leaderFence); !ok && (dialect != "mysql" || mysqlBinlogSource(ctx) == "") {
		return db.ExecContext(ctx, query, args...)
	}
	var result sql.Result
	err := withLeaderWrite(ctx, db, table, dialect, func(exec sqlExecer) error {
		var err error
		result, err = exec.ExecContext(ctx, query, args...)
		return err
	})
	return result, err
}

// MySQL DDL implicitly commits its session. Hold a dedicated session advisory lock
// on the lease pool instead of an InnoDB LOCK IN SHARE MODE row lock so the active
// leader's own ha-lease-loop renewals (FOR UPDATE) never self-deadlock on long DDLs,
// while standby takeovers still coordinate on the same advisory lock key.
func (a *MySQLAdapter) withLeaderDDL(ctx context.Context, ddl func() error) error {
	fence, ok := ctx.Value(leaderFenceKey{}).(leaderFence)
	if !ok {
		return ddl()
	}
	guardPool := fence.leasePool
	if guardPool == nil {
		guardPool = a.db
	}
	if guardPool == a.db && a.db.Stats().MaxOpenConnections == 1 {
		return fmt.Errorf("MySQL HA schema changes need at least two database connections")
	}
	if err := a.acquireDDLSem(ctx); err != nil {
		return err
	}
	defer a.releaseDDLSem()

	conn, err := guardPool.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := checkMySQLBinlogSource(ctx, conn); err != nil {
		return err
	}
	lockKey := mysqlDDLLockKey(a.metaDB, fence.key)
	var acquired sql.NullInt64
	if err := conn.QueryRowContext(ctx, "SELECT GET_LOCK(?, 5)", lockKey).Scan(&acquired); err != nil || acquired.Int64 != 1 {
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		if err != nil {
			return fmt.Errorf("acquire MySQL HA DDL lock: %w", err)
		}
		return fmt.Errorf("acquire MySQL HA DDL lock timed out (result=%v)", acquired)
	}
	defer func() {
		releaseCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		var released sql.NullInt64
		if rErr := conn.QueryRowContext(releaseCtx, "SELECT RELEASE_LOCK(?)", lockKey).Scan(&released); rErr != nil || released.Int64 != 1 {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
	}()
	if err := checkLeaderFencePreflight(ctx, conn, a.sysTable("_sync_leader_lease"), "mysql"); err != nil {
		return err
	}
	return ddl()
}
