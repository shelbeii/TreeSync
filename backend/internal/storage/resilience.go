package storage

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// CompositePKSep separates column values when encoding a legacy composite primary key into pk_value.
const CompositePKSep = "|"

// CompositePKV2Prefix marks an unambiguous length-prefixed composite PK encoding
// ("ts2:<len>:<val>|<len>:<val>...") used automatically whenever any PK component contains
// CompositePKSep or starts with CompositePKV2Prefix, preserving 100% byte-level compatibility
// with legacy row_meta / outbox / snapshot cursors for ordinary PKs.
const CompositePKV2Prefix = "ts2:"

// EncodePKValues encodes single or composite primary key column values into a canonical pk_value.
// Ordinary composite keys without '|' or 'ts2:' prefix stay 100% backward compatible ("a|b");
// keys containing '|' or 'ts2:' automatically switch to unambiguous length-prefixed v2 encoding.
func EncodePKValues(parts []string) string {
	if len(parts) == 0 {
		return ""
	}
	if len(parts) == 1 {
		return parts[0]
	}
	needV2 := strings.HasPrefix(parts[0], CompositePKV2Prefix)
	if !needV2 {
		for _, p := range parts {
			if strings.Contains(p, CompositePKSep) {
				needV2 = true
				break
			}
		}
	}
	if !needV2 {
		return strings.Join(parts, CompositePKSep)
	}
	var sb strings.Builder
	sb.WriteString(CompositePKV2Prefix)
	for i, p := range parts {
		if i > 0 {
			sb.WriteString(CompositePKSep)
		}
		sb.WriteString(strconv.Itoa(len(p)))
		sb.WriteByte(':')
		sb.WriteString(p)
	}
	return sb.String()
}

// AdapterOptions holds extensible connection, schema isolation, and pool tuning parameters for DBAdapter factories.
type AdapterOptions struct {
	DSN             string
	BizSchema       string
	MetaDB          string
	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxLifetime time.Duration
}

// AdapterFactory constructs a DBAdapter from AdapterOptions.
type AdapterFactory func(opts AdapterOptions) (DBAdapter, error)

var (
	driverRegMu sync.RWMutex
	driverReg   = map[string]AdapterFactory{}
)

// RegisterDriver registers a pluggable DBAdapter driver factory by name (case-insensitive).
// Third-party dialects (e.g. DM8, KingbaseES, Oracle, SQL Server) can register via init() without modifying core code.
func RegisterDriver(name string, factory AdapterFactory) {
	key := strings.ToLower(strings.TrimSpace(name))
	if key == "" || factory == nil {
		return
	}
	driverRegMu.Lock()
	defer driverRegMu.Unlock()
	driverReg[key] = factory
}

// SupportedDrivers returns the sorted list of registered storage driver names.
func SupportedDrivers() []string {
	driverRegMu.RLock()
	defer driverRegMu.RUnlock()
	out := make([]string, 0, len(driverReg))
	for k := range driverReg {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func lookupDriverFactory(driverName string) (AdapterFactory, bool) {
	driverRegMu.RLock()
	defer driverRegMu.RUnlock()
	fn, ok := driverReg[strings.ToLower(strings.TrimSpace(driverName))]
	return fn, ok
}

// ParsePrimaryKeys parses a single ("order_id") or comma-separated composite ("tenant_id,order_id") primary key spec
// and validates every column identifier against SQL injection.
func ParsePrimaryKeys(pkSpec string) ([]string, error) {
	raw := strings.TrimSpace(pkSpec)
	if raw == "" {
		return nil, fmt.Errorf("primary key specification cannot be empty")
	}
	parts := strings.Split(raw, ",")
	cols := make([]string, 0, len(parts))
	seen := make(map[string]bool, len(parts))
	for _, p := range parts {
		c := strings.TrimSpace(p)
		if err := ValidateIdentifier(c); err != nil {
			return nil, err
		}
		if seen[c] {
			continue
		}
		seen[c] = true
		cols = append(cols, c)
	}
	if len(cols) == 0 {
		return nil, fmt.Errorf("no valid primary key columns in %q", pkSpec)
	}
	return cols, nil
}

// SplitPKValue splits an encoded pk_value (v2 length-prefixed or legacy '|'-delimited)
// into per-column values matching pkCols.
func SplitPKValue(pkVal string, pkCols []string) ([]string, error) {
	if len(pkCols) <= 1 {
		return []string{pkVal}, nil
	}
	if strings.HasPrefix(pkVal, CompositePKV2Prefix) {
		rest := pkVal[len(CompositePKV2Prefix):]
		parts := make([]string, 0, len(pkCols))
		for len(parts) < len(pkCols) {
			colon := strings.IndexByte(rest, ':')
			if colon <= 0 {
				return nil, fmt.Errorf("malformed v2 composite pk %q (missing segment length)", pkVal)
			}
			n, err := strconv.Atoi(rest[:colon])
			if err != nil || n < 0 {
				return nil, fmt.Errorf("malformed v2 composite pk %q (invalid length %q)", pkVal, rest[:colon])
			}
			rest = rest[colon+1:]
			if len(rest) < n {
				return nil, fmt.Errorf("malformed v2 composite pk %q (truncated segment)", pkVal)
			}
			parts = append(parts, rest[:n])
			rest = rest[n:]
			if len(parts) < len(pkCols) {
				if !strings.HasPrefix(rest, CompositePKSep) {
					return nil, fmt.Errorf("malformed v2 composite pk %q (missing delimiter between segments)", pkVal)
				}
				rest = rest[len(CompositePKSep):]
			}
		}
		if len(rest) != 0 {
			return nil, fmt.Errorf("malformed v2 composite pk %q (trailing %d bytes)", pkVal, len(rest))
		}
		return parts, nil
	}
	parts := strings.Split(pkVal, CompositePKSep)
	if len(parts) != len(pkCols) {
		return nil, fmt.Errorf("composite pk value %q has %d segments, expected %d for columns %v", pkVal, len(parts), len(pkCols), pkCols)
	}
	return parts, nil
}

// IsTransientDBError reports whether err is a transient database/network failure (deadlock, lock wait timeout,
// serialization conflict, SQLITE_BUSY, dropped connection) that should be retried rather than quarantined into DLQ.
func IsTransientDBError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, driver.ErrBadConn) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, sql.ErrConnDone) || errors.Is(err, sql.ErrTxDone) {
		return true
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || IsCapacityError(err) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	msg := strings.ToLower(err.Error())
	transientTokens := []string{
		// MySQL / MariaDB transient codes (deadlock, lock wait, disk/table full, failover read_only, shutdown, Galera)
		"error 1213", // ER_LOCK_DEADLOCK
		"error 1205", // ER_LOCK_WAIT_TIMEOUT
		"error 1206", // ER_LOCK_TABLE_FULL
		"error 1040", // ER_CON_COUNT_ERROR
		"error 1047", // ER_UNKNOWN_COM_ERROR / WSREP not ready
		"error 1053", // ER_SERVER_SHUTDOWN
		"error 1180", // ER_ERROR_DURING_COMMIT (Galera/PXC)
		"error 1290", // ER_OPTION_PREVENTS_STATEMENT (--read-only during failover)
		"error 1317", // ER_QUERY_INTERRUPTED
		"error 1615", // ER_NEED_REPREPARE
		"error 1836", // ER_READ_ONLY_MODE
		"error 2006", // CR_SERVER_GONE_ERROR
		"error 2013", // CR_SERVER_LOST
		"deadlock found",
		"lock wait timeout",
		"try restarting transaction",
		"invalid connection",
		"bad connection",
		"packets.go",
		// PostgreSQL / pgx transient SQLSTATEs (deadlock, serialization, resource exhaustion, failover read_only, connection drops)
		"sqlstate 40p01", // deadlock_detected
		"sqlstate 40001", // serialization_failure
		"sqlstate 55p03", // lock_not_available
		"sqlstate 25006", // read_only_sql_transaction (primary/replica switchover)
		"sqlstate 57014", // query_canceled
		"sqlstate 57p01", // admin_shutdown
		"sqlstate 57p02", // crash_shutdown
		"sqlstate 57p03", // cannot_connect_now
		"sqlstate 08000", // connection_exception
		"sqlstate 08001", // sqlclient_unable_to_establish_sqlconnection
		"sqlstate 08006", // connection_failure
		"sqlstate 08003", // connection_does_not_exist
		"sqlstate 08p01", // protocol_violation / drop
		"sqlstate 53200", // out_of_memory
		"sqlstate 53300", // too_many_connections
		"deadlock detected",
		"could not serialize access",
		"read-only transaction",
		"conn closed",
		"conn busy",
		"failed to connect",
		"server closed the connection unexpectedly",
		// SQLite transient errors
		"sqlite_busy",
		"sqlite_locked",
		"sqlite_ioerr",
		"database is locked",
		"database table is locked",
		// Generic TCP / Windows / Go net transient drops
		"connection reset by peer",
		"broken pipe",
		"connection refused",
		"unexpected eof",
		"i/o timeout",
		"use of closed network connection",
		"wsarecv",
		"wsasend",
		"forcibly closed",
	}
	for _, tok := range transientTokens {
		if strings.Contains(msg, tok) {
			return true
		}
	}
	return false
}

// IsDuplicateColumnError reports whether err indicates an ALTER TABLE ADD COLUMN failed because
// the target column already exists (MySQL 1060 / 42S21, PostgreSQL 42701, SQLite duplicate column).
func IsDuplicateColumnError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "error 1060") ||
		strings.Contains(msg, "(42s21)") ||
		strings.Contains(msg, "duplicate column name") ||
		strings.Contains(msg, "sqlstate 42701") {
		return true
	}
	return strings.Contains(msg, "column") && strings.Contains(msg, "already exists")
}

// IsTableAlreadyExistsError reports whether err indicates a CREATE TABLE failed because the table
// was concurrently created (MySQL 1050 / 42S01, PostgreSQL 42P07, SQLite table already exists).
func IsTableAlreadyExistsError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "error 1050") ||
		strings.Contains(msg, "(42s01)") ||
		strings.Contains(msg, "sqlstate 42p07") {
		return true
	}
	return (strings.Contains(msg, "table") || strings.Contains(msg, "relation")) && strings.Contains(msg, "already exists")
}

// RetryTransient executes fn with exponential backoff and jitter on fast transient database errors.
// Non-transient errors, context cancellations, and slow lock-wait timeouts beyond budget return immediately
// so caller retries do not amplify lock storms (e.g. 4 x 50s MySQL Error 1205 cascades).
func RetryTransient(ctx context.Context, maxAttempts int, fn func() error) error {
	if maxAttempts <= 0 {
		maxAttempts = 4
	}
	start := time.Now()
	var lastErr error
	baseDelay := 20 * time.Millisecond
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		lastErr = fn()
		if lastErr == nil {
			return nil
		}
		if errors.Is(lastErr, context.Canceled) || ctx.Err() != nil {
			return lastErr
		}
		if !IsTransientDBError(lastErr) || attempt == maxAttempts {
			return lastErr
		}
		// Avoid retry amplification storms when an operation already stalled waiting on InnoDB locks (Error 1205)
		// or exceeded a 4s wall-clock retry budget (let the outer peer sync cycle retry cleanly instead).
		lowMsg := strings.ToLower(lastErr.Error())
		if (strings.Contains(lowMsg, "error 1205") || strings.Contains(lowMsg, "lock wait timeout")) && time.Since(start) >= 2*time.Second {
			return lastErr
		}
		if time.Since(start) >= 4*time.Second {
			return lastErr
		}
		jitter := time.Duration(rand.Intn(25)) * time.Millisecond
		delay := baseDelay<<(attempt-1) + jitter
		if delay > 500*time.Millisecond {
			delay = 500 * time.Millisecond
		}
		select {
		case <-ctx.Done():
			return lastErr
		case <-time.After(delay):
		}
	}
	return lastErr
}
