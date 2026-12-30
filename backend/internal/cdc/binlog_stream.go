package cdc

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/treesync/treesync/internal/storage"
)

func dsnHasLocParam(rawDSN string) bool {
	qIdx := strings.IndexByte(rawDSN, '?')
	if qIdx < 0 {
		return false
	}
	for _, part := range strings.Split(rawDSN[qIdx+1:], "&") {
		if k, _, ok := strings.Cut(part, "="); ok && strings.EqualFold(strings.TrimSpace(k), "loc") {
			return true
		}
	}
	return false
}

func makeBinlogSyncerConfig(db *storage.MySQLAdapter, dsn *mysqldriver.Config, masterServerID uint32, bizDB string) (replication.BinlogSyncerConfig, error) {
	host, portText, err := net.SplitHostPort(dsn.Addr)
	if err != nil {
		host = dsn.Addr
	}
	if host == "" {
		host = "127.0.0.1"
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port <= 0 || port > 65535 {
		port = 3306
	}
	cfg := replication.BinlogSyncerConfig{
		ServerID: computeSlaveServerID(masterServerID, host, port, bizDB),
		Flavor:   mysql.MySQLFlavor, Host: host, Port: uint16(port), User: dsn.User, Password: dsn.Passwd,
		Charset: "utf8mb4", UseDecimal: true, TimestampStringLocation: time.UTC, VerifyChecksum: true,
		HeartbeatPeriod: 10 * time.Second, ReadTimeout: 30 * time.Second,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	if db.ServerInfo().Flavor == storage.FlavorMariaDB {
		// MariaDB 11.4+ may omit end positions. Annotate_rows keeps the byte ranges contiguous.
		cfg.Flavor, cfg.FillZeroLogPos = mysql.MariaDBFlavor, true
	}
	// Always keep TimestampStringLocation = time.UTC (only affects MYSQL_TYPE_TIMESTAMP/TIMESTAMP2,
	// never DATETIME) so binlog TIMESTAMP values normalize deterministically to RFC3339 UTC ("...Z")
	// matching TriggerOutbox regardless of source/target session time_zone or DSN loc=.
	tlsName := strings.TrimSpace(dsn.TLSConfig)
	switch strings.ToLower(tlsName) {
	case "", "false":
		// Plaintext explicitly requested or default.
	case "skip-verify":
		log.Print("[TreeSync BinlogCDC] WARN: TLS certificate verification disabled via tls=skip-verify")
		cfg.TLSConfig = &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS12}
	case "true", "preferred":
		cfg.TLSConfig = &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12}
	default:
		if dsn.TLS != nil {
			cfg.TLSConfig = dsn.TLS.Clone()
		} else {
			return cfg, fmt.Errorf("%w: unsupported custom TLS profile %q on binlog DSN (refusing plaintext downgrade)", errBinlogCheckpoint, tlsName)
		}
	}
	return cfg, nil
}

type binlogStream struct {
	syncer    *replication.BinlogSyncer
	streamer  *replication.BinlogStreamer
	connMu    sync.Mutex
	rawConn   net.Conn
	closing   atomic.Bool
	mysqlGTID bool
}

func openBinlogStream(ctx context.Context, cfg replication.BinlogSyncerConfig, source string, pos mysql.Position, anchor *binlogAnchor) (*binlogStream, error) {
	stream := &binlogStream{}
	// Reconnect with a new syncer. The library otherwise reuses the previous
	// server's thread ID for KILL, which can refer to a different session after a restart.
	cfg.DisableRetrySync = true
	dialer := &net.Dialer{}
	cfg.Dialer = func(dialCtx context.Context, network, address string) (net.Conn, error) {
		if stream.closing.Load() {
			return nil, net.ErrClosed
		}
		dialCtx, cancel := context.WithCancel(dialCtx)
		stop := context.AfterFunc(ctx, cancel)
		defer func() { stop(); cancel() }()
		conn, err := dialer.DialContext(dialCtx, network, address)
		if err != nil {
			return nil, err
		}
		stream.connMu.Lock()
		if stream.closing.Load() {
			stream.connMu.Unlock()
			_ = conn.Close()
			return nil, net.ErrClosed
		}
		stream.rawConn = conn
		stream.connMu.Unlock()
		return conn, nil
	}
	cfg.Option = func(conn *client.Conn) error {
		actual, err := binlogReplicationSource(conn)
		if err != nil {
			return fmt.Errorf("%w: inspect replication connection: %w", errBinlogCheckpoint, err)
		}
		if actual != source {
			return &storage.BinlogSourceMismatch{Expected: source, Actual: actual}
		}
		if cfg.Flavor == mysql.MySQLFlavor {
			gtidOn, gErr := mysqlGTIDModeOn(conn)
			if gErr != nil {
				return fmt.Errorf("inspect replication gtid_mode: %w", gErr)
			}
			stream.mysqlGTID = gtidOn
		}
		return nil
	}
	stream.syncer = replication.NewBinlogSyncer(cfg)
	start := pos
	if anchor != nil {
		start.Pos = anchor.Start
	}
	stopStart := context.AfterFunc(ctx, stream.close)
	var err error
	stream.streamer, err = stream.syncer.StartSync(start)
	stopped := stopStart()
	if err == nil && (!stopped || ctx.Err() != nil) {
		err = ctx.Err()
		if err == nil {
			err = context.Canceled
		}
	}
	if err == nil && anchor != nil {
		err = verifyBinlogAnchor(ctx, stream.streamer, pos, anchor)
	}
	if err != nil {
		stream.close()
		return nil, err
	}
	return stream, nil
}

func mysqlGTIDModeOn(conn *client.Conn) (bool, error) {
	result, err := conn.Execute("SELECT @@GLOBAL.gtid_mode")
	if err != nil {
		var myErr *mysql.MyError
		if errors.As(err, &myErr) && myErr.Code == 1193 {
			// ER_UNKNOWN_SYSTEM_VARIABLE (e.g. MariaDB or pre-GTID MySQL)
			return false, nil
		}
		return false, err
	}
	defer result.Close()
	mode, err := result.GetString(0, 0)
	if err != nil {
		return false, err
	}
	return strings.EqualFold(mode, "ON"), nil
}

func (s *binlogStream) close() {
	// Close the underlying raw TCP socket FIRST so any stalled handshake/auth/dump inside
	// go-mysql's BinlogSyncer.StartSync (which holds b.m.Lock()) unblocks immediately before
	// s.syncer.Close() acquires b.m.Lock().
	if s.closing.CompareAndSwap(false, true) {
		s.connMu.Lock()
		c := s.rawConn
		s.rawConn = nil
		s.connMu.Unlock()
		if c != nil {
			_ = c.Close()
		}
		if s.syncer != nil {
			s.syncer.Close()
		}
	}
}

func binlogReplicationSource(conn *client.Conn) (string, error) {
	result, err := conn.Execute(storage.MySQLBinlogSourceVariables)
	if err != nil {
		return "", err
	}
	defer result.Close()
	vars := make(map[string]string, result.RowNumber())
	for i := 0; i < result.RowNumber(); i++ {
		name, err := result.GetString(i, 0)
		if err != nil {
			return "", err
		}
		value, err := result.GetString(i, 1)
		if err != nil {
			return "", err
		}
		vars[strings.ToLower(name)] = strings.Clone(value)
	}
	return storage.MySQLBinlogSourceIdentity(vars)
}

func retryBinlogStream(ctx context.Context, cfg replication.BinlogSyncerConfig, source string, pos mysql.Position, anchor *binlogAnchor) (*binlogStream, error) {
	var lastLog time.Time
	backoff := time.Second
	const maxBackoff = 15 * time.Second
	for {
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
		stream, err := openBinlogStream(ctx, cfg, source, pos, anchor)
		if err == nil || fatalBinlogStreamError(err) {
			return stream, err
		}
		if backoff < maxBackoff {
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		}
		if time.Since(lastLog) >= 10*time.Second {
			log.Printf("[TreeSync BinlogCDC] reconnect at %s: %v", pos.String(), err)
			lastLog = time.Now()
		}
	}
}

func isTransientBinlogServerCode(code uint16) bool {
	switch code {
	case 1152, // ER_ABORTING_CONNECTION
		1161, // ER_NET_WRITE_INTERRUPTED
		1927, // ER_CONNECTION_KILLED
		4031: // ER_CLIENT_INTERACTION_TIMEOUT
		return true
	default:
		return false
	}
}

func fatalBinlogStreamError(err error) bool {
	var sourceErr *storage.BinlogSourceMismatch
	var serverErr *mysql.MyError
	if errors.Is(err, errBinlogHistoryChanged) || errors.As(err, &sourceErr) {
		return true
	}
	if errors.As(err, &serverErr) {
		if isTransientBinlogServerCode(serverErr.Code) || storage.IsTransientDBError(err) {
			return false
		}
		return true
	}
	return false
}
