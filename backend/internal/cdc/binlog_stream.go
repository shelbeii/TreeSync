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
	"sync/atomic"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/treesync/treesync/internal/storage"
)

func makeBinlogSyncerConfig(db *storage.MySQLAdapter, dsn *mysqldriver.Config, masterServerID uint32, bizDB string) replication.BinlogSyncerConfig {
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
		Charset: "utf8mb4", UseDecimal: true, TimestampStringLocation: time.Local, VerifyChecksum: true,
		HeartbeatPeriod: 10 * time.Second, ReadTimeout: 30 * time.Second,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	if db.ServerInfo().Flavor == storage.FlavorMariaDB {
		// MariaDB 11.4+ may omit end positions. Annotate_rows keeps the byte ranges contiguous.
		cfg.Flavor, cfg.FillZeroLogPos = mysql.MariaDBFlavor, true
	}
	if strings.Contains(strings.ToLower(db.DSN()), "loc=") && dsn.Loc != nil {
		cfg.TimestampStringLocation = dsn.Loc
	}
	switch strings.ToLower(strings.TrimSpace(dsn.TLSConfig)) {
	case "skip-verify":
		log.Print("[TreeSync BinlogCDC] WARN: TLS certificate verification disabled via tls=skip-verify")
		cfg.TLSConfig = &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS12}
	case "true", "preferred":
		cfg.TLSConfig = &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12}
	}
	return cfg
}

type binlogStream struct {
	syncer    *replication.BinlogSyncer
	streamer  *replication.BinlogStreamer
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
		return dialer.DialContext(dialCtx, network, address)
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
			stream.mysqlGTID = mysqlGTIDModeOn(conn)
		}
		return nil
	}
	stream.syncer = replication.NewBinlogSyncer(cfg)
	start := pos
	if anchor != nil {
		start.Pos = anchor.Start
	}
	var err error
	stream.streamer, err = stream.syncer.StartSync(start)
	if err == nil && anchor != nil {
		err = verifyBinlogAnchor(ctx, stream.streamer, pos, anchor)
	}
	if err != nil {
		stream.close()
		return nil, err
	}
	return stream, nil
}

func mysqlGTIDModeOn(conn *client.Conn) bool {
	result, err := conn.Execute("SELECT @@GLOBAL.gtid_mode")
	if err != nil {
		return false
	}
	defer result.Close()
	mode, err := result.GetString(0, 0)
	return err == nil && strings.EqualFold(mode, "ON")
}

func (s *binlogStream) close() {
	// The library's Close tries to open a second connection for KILL. Close
	// the owned stream socket instead, since the endpoint can now route anywhere.
	if s.closing.CompareAndSwap(false, true) {
		s.syncer.Close()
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
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
		stream, err := openBinlogStream(ctx, cfg, source, pos, anchor)
		if err == nil || fatalBinlogStreamError(err) {
			return stream, err
		}
		if time.Since(lastLog) >= 10*time.Second {
			log.Printf("[TreeSync BinlogCDC] reconnect at %s: %v", pos.String(), err)
			lastLog = time.Now()
		}
	}
}

func fatalBinlogStreamError(err error) bool {
	var sourceErr *storage.BinlogSourceMismatch
	var serverErr *mysql.MyError
	return errors.Is(err, errBinlogHistoryChanged) || errors.As(err, &sourceErr) || (errors.As(err, &serverErr) && !storage.IsTransientDBError(err))
}
