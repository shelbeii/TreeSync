package cdc

import (
	"context"
	"crypto/tls"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log"
	"log/slog"
	"math"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

const (
	binlogCheckpointConfigKey = "binlog_checkpoint"
	defaultMaxBinlogBuffer    = 10000
)

var errPersistBinlogGap = errors.New("persist purged binlog gap")

type binlogCheckpoint struct {
	File string `json:"file"`
	Pos  uint32 `json:"pos"`
}

type bufferedBinlogChange struct {
	change      model.RawChange
	pos         mysql.Position
	hasMoreInTx bool // true for non-final rows of a multi-row transaction so partial Poll/Ack never advances checkpoint early!
}

// ColumnResolver resolves ordered column names for a business table.
type ColumnResolver func(tableName string, forceRefresh bool) ([]string, error)

// binlogTxProcessor decodes a stream of MySQL ROW binlog events into transactional RawChange batches,
// dropping any transaction that touches _sync_tx_marker to guarantee zero replication loops.
type binlogTxProcessor struct {
	bizDB       string
	metaDB      string
	rulesMu     sync.RWMutex
	rules       map[string]*rules.SyncRule // tableName -> enabled rule
	resolveCols ColumnResolver

	currentFile    string
	lastPos        uint32
	inTx           bool
	txIsSyncReplay bool
	txRowsEventSeq int
	txPending      []model.RawChange
}

var errBinlogTableMetadataMissing = errors.New("binlog table column metadata unavailable")

func normalizeRuleMap(activeRules map[string]*rules.SyncRule) map[string]*rules.SyncRule {
	norm := make(map[string]*rules.SyncRule, len(activeRules))
	for k, r := range activeRules {
		if r == nil {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(k))
		if key == "" {
			key = strings.ToLower(strings.TrimSpace(r.TableName))
		}
		if key != "" {
			norm[key] = r
		}
	}
	return norm
}

func newBinlogTxProcessor(bizDB, metaDB string, startPos mysql.Position, activeRules map[string]*rules.SyncRule, resolver ColumnResolver) *binlogTxProcessor {
	return &binlogTxProcessor{
		bizDB:       strings.ToLower(strings.TrimSpace(bizDB)),
		metaDB:      strings.ToLower(strings.TrimSpace(metaDB)),
		rules:       normalizeRuleMap(activeRules),
		resolveCols: resolver,
		currentFile: startPos.Name,
		lastPos:     startPos.Pos,
	}
}

func (p *binlogTxProcessor) updateRules(activeRules map[string]*rules.SyncRule) {
	norm := normalizeRuleMap(activeRules)
	p.rulesMu.Lock()
	p.rules = norm
	p.rulesMu.Unlock()
}

func (p *binlogTxProcessor) lookupRule(table string) (*rules.SyncRule, bool) {
	key := strings.ToLower(strings.TrimSpace(table))
	p.rulesMu.RLock()
	r, ok := p.rules[key]
	p.rulesMu.RUnlock()
	return r, ok
}

func (p *binlogTxProcessor) isMarkerTable(schema, table string) bool {
	if !strings.EqualFold(table, "_sync_tx_marker") {
		return false
	}
	s := strings.ToLower(strings.TrimSpace(schema))
	if p.metaDB != "" && s == p.metaDB {
		return true
	}
	return s == p.bizDB
}

// HandleEvent processes a single replication.BinlogEvent and returns any committed RawChanges
// together with the committed binlog position. Callers that must pause/retry on transient
// column-resolution failures should call HandleEventErr directly.
func (p *binlogTxProcessor) HandleEvent(ev *replication.BinlogEvent) ([]model.RawChange, mysql.Position) {
	committed, pos, _ := p.HandleEventErr(ev)
	return committed, pos
}

// HandleEventErr processes a single replication.BinlogEvent, returning an error if column metadata
// resolution fails for a matched business table so readLoop can retry the SAME event instead of
// silently dropping rows and advancing binlog_checkpoint on XIDEvent.
func (p *binlogTxProcessor) HandleEventErr(ev *replication.BinlogEvent) ([]model.RawChange, mysql.Position, error) {
	return p.handleEventInternal(ev, false)
}

func (p *binlogTxProcessor) handleEventInternal(ev *replication.BinlogEvent, skipMissingTable bool) ([]model.RawChange, mysql.Position, error) {
	if ev == nil || ev.Header == nil {
		return nil, mysql.Position{Name: p.currentFile, Pos: p.lastPos}, nil
	}
	if ev.Header.LogPos > 0 {
		p.lastPos = ev.Header.LogPos
	}

	switch body := ev.Event.(type) {
	case *replication.RotateEvent:
		p.currentFile = string(body.NextLogName)
		p.lastPos = uint32(body.Position)
		return nil, mysql.Position{Name: p.currentFile, Pos: p.lastPos}, nil

	case *replication.MariadbGTIDEvent:
		// MariaDB omits `QUERY_EVENT: BEGIN` for transactional GTID events; start tx state here so
		// `_sync_tx_marker` updates inside the same tx suppress subsequent business row events.
		if !body.IsStandalone() && !body.IsDDL() {
			p.inTx = true
			p.txIsSyncReplay = false
			p.txRowsEventSeq = 0
			clear(p.txPending)
			p.txPending = p.txPending[:0]
		}
		return nil, mysql.Position{Name: p.currentFile, Pos: p.lastPos}, nil

	case *replication.QueryEvent:
		q := strings.ToUpper(strings.TrimSpace(string(body.Query)))
		switch {
		case q == "BEGIN":
			p.inTx = true
			p.txIsSyncReplay = false
			p.txRowsEventSeq = 0
			clear(p.txPending)
			p.txPending = p.txPending[:0]
		case q == "COMMIT":
			committed, pos := p.flushTx()
			return committed, pos, nil
		case q == "ROLLBACK":
			p.resetTx()
		case strings.HasPrefix(q, "ALTER "), strings.HasPrefix(q, "CREATE "), strings.HasPrefix(q, "DROP "), strings.HasPrefix(q, "RENAME "):
			// Schema DDL observed: force refresh on next table lookup via empty-name cache invalidation signal.
			if p.resolveCols != nil {
				_, _ = p.resolveCols("", true)
			}
		}
		return nil, mysql.Position{Name: p.currentFile, Pos: p.lastPos}, nil

	case *replication.TransactionPayloadEvent:
		// MySQL 8.0.20+ binlog_transaction_compression=ON wraps inner events inside TransactionPayloadEvent.
		// Snapshot tx state so a transient error mid-payload never leaves duplicate rows on retry.
		pendingSnap := len(p.txPending)
		inTxSnap := p.inTx
		replaySnap := p.txIsSyncReplay
		rowsSeqSnap := p.txRowsEventSeq
		lastPosSnap := p.lastPos
		var allCommitted []model.RawChange
		pos := mysql.Position{Name: p.currentFile, Pos: p.lastPos}
		for _, inner := range body.Events {
			committed, innerPos, err := p.handleEventInternal(inner, skipMissingTable)
			if err != nil {
				if skipMissingTable && errors.Is(err, errBinlogTableMetadataMissing) {
					continue
				}
				clear(p.txPending[pendingSnap:])
				p.txPending = p.txPending[:pendingSnap]
				p.inTx = inTxSnap
				p.txIsSyncReplay = replaySnap
				p.txRowsEventSeq = rowsSeqSnap
				p.lastPos = lastPosSnap
				return nil, pos, err
			}
			if len(committed) > 0 {
				allCommitted = append(allCommitted, committed...)
			}
			if innerPos.Name != "" && innerPos.Pos > 0 {
				pos = innerPos
			}
		}
		return allCommitted, pos, nil

	case *replication.XIDEvent:
		committed, pos := p.flushTx()
		return committed, pos, nil

	case *replication.RowsEvent:
		if err := p.handleRowsEvent(ev.Header.EventType, ev.Header.LogPos, body); err != nil {
			if skipMissingTable && errors.Is(err, errBinlogTableMetadataMissing) {
				return nil, mysql.Position{Name: p.currentFile, Pos: p.lastPos}, nil
			}
			return nil, mysql.Position{Name: p.currentFile, Pos: p.lastPos}, err
		}
		if !p.inTx {
			committed, pos := p.flushTx()
			return committed, pos, nil
		}
		return nil, mysql.Position{Name: p.currentFile, Pos: p.lastPos}, nil
	}

	return nil, mysql.Position{Name: p.currentFile, Pos: p.lastPos}, nil
}

func (p *binlogTxProcessor) resetTx() {
	p.inTx = false
	p.txIsSyncReplay = false
	p.txRowsEventSeq = 0
	// Release huge backing arrays and zero pointers after transactions so maps return to GC immediately.
	if cap(p.txPending) > 2048 {
		p.txPending = nil
	} else {
		clear(p.txPending)
		p.txPending = p.txPending[:0]
	}
}

func (p *binlogTxProcessor) flushTx() ([]model.RawChange, mysql.Position) {
	pos := mysql.Position{Name: p.currentFile, Pos: p.lastPos}
	if p.txIsSyncReplay || len(p.txPending) == 0 {
		p.resetTx()
		return nil, pos
	}
	committed := make([]model.RawChange, len(p.txPending))
	copy(committed, p.txPending)
	p.resetTx()
	return committed, pos
}

func (p *binlogTxProcessor) handleRowsEvent(eventType replication.EventType, logPos uint32, re *replication.RowsEvent) error {
	if re == nil || re.Table == nil {
		return nil
	}
	schema := string(re.Table.Schema)
	table := string(re.Table.Table)

	// Loop-prevention marker check: any transaction modifying _sync_tx_marker is a TreeSync remote replay.
	if p.isMarkerTable(schema, table) {
		p.txIsSyncReplay = true
		clear(p.txPending)
		p.txPending = p.txPending[:0]
		return nil
	}
	if p.txIsSyncReplay {
		return nil
	}

	if !strings.EqualFold(schema, p.bizDB) {
		return nil
	}
	if strings.HasPrefix(strings.ToLower(table), "_sync_") {
		return nil
	}

	rule, ok := p.lookupRule(table)
	if !ok || !rule.Enabled {
		return nil
	}

	// Prefer column names embedded in TableMapEvent (MySQL 8.0+ binlog_row_metadata=FULL);
	// otherwise resolve from cached information_schema.COLUMNS.
	cols := re.Table.ColumnNameString()
	if len(cols) == 0 && p.resolveCols != nil {
		var err error
		cols, err = p.resolveCols(table, false)
		if err != nil || (len(re.Rows) > 0 && len(cols) < len(re.Rows[0])) {
			var refreshErr error
			cols, refreshErr = p.resolveCols(table, true)
			if refreshErr != nil {
				err = refreshErr
			}
		}
		if len(cols) == 0 && err != nil {
			return fmt.Errorf("resolve binlog columns for %s.%s: %w", schema, table, err)
		}
	}
	if len(cols) == 0 {
		return fmt.Errorf("%w: %s.%s (rows=%d)", errBinlogTableMetadataMissing, schema, table, len(re.Rows))
	}

	canonTable := rule.TableName
	if canonTable == "" {
		canonTable = table
	}
	// Include monotonic per-transaction RowsEvent index (`evSeq`) so MySQL 8.0.20+ compressed
	// TransactionPayloadEvent inner RowsEvents (which share identical stamped payload-start LogPos)
	// NEVER collide on deterministic EventID!
	effPos := logPos
	if effPos == 0 {
		effPos = p.lastPos
	}
	evSeq := p.txRowsEventSeq
	p.txRowsEventSeq++
	makeSourceKey := func(rowIdx int) string {
		if p.currentFile != "" && effPos > 0 {
			return fmt.Sprintf("%s:%d:%d:%d", p.currentFile, effPos, evSeq, rowIdx)
		}
		if effPos > 0 {
			return fmt.Sprintf("%d:%d:%d", effPos, evSeq, rowIdx)
		}
		return ""
	}

	now := time.Now()
	switch eventType {
	case replication.WRITE_ROWS_EVENTv0, replication.WRITE_ROWS_EVENTv1, replication.WRITE_ROWS_EVENTv2:
		for i, row := range re.Rows {
			after := binlogRowToMap(cols, row)
			pk := extractBinlogPK(after, rule.PrimaryKeyColumns())
			p.txPending = append(p.txPending, model.RawChange{
				SourceEventKey: makeSourceKey(i),
				TableName:      canonTable,
				Op:             model.OpInsert,
				PKValue:        pk,
				AfterData:      after,
				CapturedAt:     now,
			})
		}

	case replication.UPDATE_ROWS_EVENTv0, replication.UPDATE_ROWS_EVENTv1, replication.UPDATE_ROWS_EVENTv2, replication.PARTIAL_UPDATE_ROWS_EVENT:
		for i := 0; i+1 < len(re.Rows); i += 2 {
			before := binlogRowToMap(cols, re.Rows[i])
			after := binlogRowToMap(cols, re.Rows[i+1])
			pk := extractBinlogPK(after, rule.PrimaryKeyColumns())
			p.txPending = append(p.txPending, model.RawChange{
				SourceEventKey: makeSourceKey(i / 2),
				TableName:      canonTable,
				Op:             model.OpUpdate,
				PKValue:        pk,
				BeforeData:     before,
				AfterData:      after,
				CapturedAt:     now,
			})
		}

	case replication.DELETE_ROWS_EVENTv0, replication.DELETE_ROWS_EVENTv1, replication.DELETE_ROWS_EVENTv2:
		for i, row := range re.Rows {
			before := binlogRowToMap(cols, row)
			pk := extractBinlogPK(before, rule.PrimaryKeyColumns())
			p.txPending = append(p.txPending, model.RawChange{
				SourceEventKey: makeSourceKey(i),
				TableName:      canonTable,
				Op:             model.OpDelete,
				PKValue:        pk,
				BeforeData:     before,
				CapturedAt:     now,
			})
		}
	}
	return nil
}

func formatExactPKVal(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case []byte:
		return string(x)
	case int:
		return strconv.Itoa(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case int16:
		return strconv.FormatInt(int64(x), 10)
	case int8:
		return strconv.FormatInt(int64(x), 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case uint32:
		return strconv.FormatUint(uint64(x), 10)
	case uint16:
		return strconv.FormatUint(uint64(x), 10)
	case uint8:
		return strconv.FormatUint(uint64(x), 10)
	case json.Number:
		return x.String()
	case float64:
		if !math.IsNaN(x) && !math.IsInf(x, 0) && math.Trunc(x) == x && x >= -9007199254740992 && x <= 9007199254740992 {
			return strconv.FormatInt(int64(x), 10)
		}
		return strconv.FormatFloat(x, 'f', -1, 64)
	case float32:
		f := float64(x)
		if !math.IsNaN(f) && !math.IsInf(f, 0) && math.Trunc(f) == f {
			return strconv.FormatInt(int64(f), 10)
		}
		return strconv.FormatFloat(f, 'f', -1, 32)
	default:
		return fmt.Sprint(x)
	}
}

func extractBinlogPK(row map[string]any, pkCols []string) string {
	if len(pkCols) <= 1 {
		if len(pkCols) == 0 {
			return ""
		}
		return formatExactPKVal(row[pkCols[0]])
	}
	parts := make([]string, len(pkCols))
	for i, c := range pkCols {
		parts[i] = formatExactPKVal(row[c])
	}
	return storage.EncodePKValues(parts)
}

func binlogRowToMap(cols []string, row []any) map[string]any {
	m := make(map[string]any, len(cols))
	for i := 0; i < len(cols) && i < len(row); i++ {
		m[cols[i]] = normalizeBinlogValue(row[i])
	}
	return m
}

// normalizeBinlogValue preserves exact int64/uint64 integers (preventing 64-bit Snowflake ID rounding
// and "1e+06" scientific notation PK corruption!) and exact DECIMAL strings (via UseDecimal=true).
func normalizeBinlogValue(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case []byte:
		return string(x)
	case int8:
		return int64(x)
	case int16:
		return int64(x)
	case int32:
		return int64(x)
	case int64:
		return x
	case uint8:
		return int64(x)
	case uint16:
		return int64(x)
	case uint32:
		return int64(x)
	case uint64:
		if x <= math.MaxInt64 {
			return int64(x)
		}
		return strconv.FormatUint(x, 10)
	case float32:
		return float64(x)
	case time.Time:
		if x.Nanosecond() != 0 {
			return strings.TrimRight(x.Format("2006-01-02 15:04:05.000000"), "0")
		}
		return x.Format("2006-01-02 15:04:05")
	case fmt.Stringer:
		// Preserves shopspring/decimal.Decimal exact text representation without float64 precision loss.
		return x.String()
	default:
		return v
	}
}

// --- MySQLBinlogCapture (Native Real-Time MySQL/MariaDB ROW Binlog Stream Plugin) ---

// MySQLBinlogCapture streams live MySQL/MariaDB ROW-format binlog events via go-mysql replication,
// filters out remote replay transactions tagged with _sync_tx_marker for guaranteed zero loops,
// persists confirmed binlog coordinates to _sync_config_store for crash-safe resumption, and
// gracefully falls back to TriggerOutboxCapture when running on non-MySQL DBs or without ROW binlog.
type MySQLBinlogCapture struct {
	mu           sync.Mutex
	spaceCond    *sync.Cond // Backpressure barrier preventing unbounded memory growth under burst TPS
	maxBuffer    int
	buffer       []bufferedBinlogChange
	nextID       int64
	fallback     *TriggerOutboxCapture
	useBinlog    bool
	fellBack     bool
	running      bool
	standby      bool // Active-Standby HA gating: warm standbys never stream or buffer stale T0 events
	stopCancel   context.CancelFunc
	syncer       *replication.BinlogSyncer
	doneCh       chan struct{}
	processor    *binlogTxProcessor
	colCacheMu   sync.RWMutex
	colCache     map[string][]string
	checkpointV  int64
	lastSavedPos mysql.Position
	streamGen    uint64 // Monotonic generation incremented on stopStream so stale pre-demotion Ack() never regresses shared checkpoint
}

var (
	_ HACaptureController  = (*MySQLBinlogCapture)(nil)
	_ PendingTriggerHealer = (*MySQLBinlogCapture)(nil)
)

func NewMySQLBinlogCapture() *MySQLBinlogCapture {
	c := &MySQLBinlogCapture{
		maxBuffer: defaultMaxBinlogBuffer,
		fallback:  NewTriggerOutboxCapture(),
		colCache:  make(map[string][]string),
	}
	c.spaceCond = sync.NewCond(&c.mu)
	return c
}

// SetMaxBuffer configures the bounded backpressure queue capacity (default 10,000 events).
func (c *MySQLBinlogCapture) SetMaxBuffer(n int) {
	c.mu.Lock()
	if n > 0 {
		c.maxBuffer = n
		if c.spaceCond != nil {
			c.spaceCond.Broadcast()
		}
	}
	c.mu.Unlock()
}

// SetStandby toggles Active-Standby gating before Configure() is invoked.
func (c *MySQLBinlogCapture) SetStandby(standby bool) {
	c.mu.Lock()
	c.standby = standby
	c.mu.Unlock()
}

// PauseForStandby stops any running binlog stream and clears buffered in-memory events and
// cached checkpoint positions so a demoted node can NEVER replay stale T0 rows upon later promotion.
func (c *MySQLBinlogCapture) PauseForStandby() error {
	return c.stopStream(true, true)
}

// ResumeAsLeader exits standby mode, cleanly stops any prior stream, discards stale state,
// and starts streaming from the latest persisted binlog_checkpoint in the shared metadata DB.
func (c *MySQLBinlogCapture) ResumeAsLeader(ctx context.Context, db storage.DBAdapter, activeRules []*rules.SyncRule) error {
	_ = c.stopStream(false, true)
	c.mu.Lock()
	c.standby = false
	c.mu.Unlock()
	return c.Configure(ctx, db, activeRules)
}

// HasPendingTables delegates to the fallback TriggerOutboxCapture when binlog streaming fell back to triggers.
func (c *MySQLBinlogCapture) HasPendingTables() bool {
	c.mu.Lock()
	fb := c.fellBack && !c.standby
	c.mu.Unlock()
	if !fb {
		return false
	}
	return c.fallback.HasPendingTables()
}

// EnsurePendingTables delegates late-table trigger self-healing to TriggerOutboxCapture when in fallback mode.
func (c *MySQLBinlogCapture) EnsurePendingTables(ctx context.Context, db storage.DBAdapter) ([]string, error) {
	c.mu.Lock()
	fb := c.fellBack && !c.standby
	c.mu.Unlock()
	if !fb {
		return nil, nil
	}
	return c.fallback.EnsurePendingTables(ctx, db)
}

// BufferLen returns the current number of buffered unacknowledged binlog changes.
func (c *MySQLBinlogCapture) BufferLen() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.buffer)
}

func (c *MySQLBinlogCapture) Mode() topology.CaptureMode {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fellBack {
		return topology.CaptureTriggerOutbox
	}
	return topology.CaptureMySQLBinlog
}

// IsStreamingBinlog reports whether live MySQL ROW binlog streaming is active (vs trigger fallback).
func (c *MySQLBinlogCapture) IsStreamingBinlog() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.useBinlog && c.running
}

func (c *MySQLBinlogCapture) Configure(ctx context.Context, db storage.DBAdapter, activeRules []*rules.SyncRule) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	ruleMap := make(map[string]*rules.SyncRule, len(activeRules))
	for _, r := range activeRules {
		if r != nil && r.Enabled {
			cp := r.DeepCopy()
			ruleMap[strings.ToLower(strings.TrimSpace(cp.TableName))] = cp
		}
	}

	// Active-Standby HA gating: warm standby MUST NOT start a MySQL binlog stream or accumulate stale rows.
	if c.standby {
		if c.processor != nil {
			c.processor.updateRules(ruleMap)
		}
		return nil
	}

	// If stream is already running, hot-update active rules without interrupting the binlog connection.
	if c.useBinlog && c.running && c.processor != nil {
		c.processor.updateRules(ruleMap)
		return nil
	}

	mysqlDB, ok := db.(*storage.MySQLAdapter)
	if !ok {
		c.useBinlog = false
		c.fellBack = true
		return c.fallback.Configure(ctx, db, activeRules)
	}

	if err := c.startBinlogStreamLocked(ctx, mysqlDB, ruleMap); err != nil {
		if errors.Is(err, errPersistBinlogGap) {
			return err
		}
		log.Printf("[TreeSync BinlogCDC] Falling back to trigger_outbox (%v)", err)
		c.useBinlog = false
		c.fellBack = true
		return c.fallback.Configure(ctx, db, activeRules)
	}
	c.useBinlog = true
	c.fellBack = false
	return nil
}

func (c *MySQLBinlogCapture) startBinlogStreamLocked(ctx context.Context, mysqlDB *storage.MySQLAdapter, ruleMap map[string]*rules.SyncRule) error {
	var logBinRaw, binlogFormat string
	if err := mysqlDB.DB().QueryRowContext(ctx, `SELECT @@log_bin, @@binlog_format`).Scan(&logBinRaw, &binlogFormat); err != nil {
		return fmt.Errorf("query binlog settings: %w", err)
	}
	logBinNorm := strings.ToUpper(strings.TrimSpace(logBinRaw))
	if logBinNorm != "1" && logBinNorm != "ON" {
		return fmt.Errorf("binary logging is disabled (@@log_bin=%s)", logBinRaw)
	}
	if !strings.EqualFold(strings.TrimSpace(binlogFormat), "ROW") {
		return fmt.Errorf("binlog_format is %q (requires ROW)", binlogFormat)
	}
	// Verify @@binlog_row_image=FULL so before/after row payloads are never partially missing.
	var rowImage string
	if err := mysqlDB.DB().QueryRowContext(ctx, `SELECT @@binlog_row_image`).Scan(&rowImage); err == nil {
		rowImage = strings.TrimSpace(rowImage)
		if rowImage != "" && !strings.EqualFold(rowImage, "FULL") {
			return fmt.Errorf("binlog_row_image is %q (requires FULL for complete before/after row images)", rowImage)
		}
	}

	dsnCfg, err := mysqldriver.ParseDSN(mysqlDB.DSN())
	if err != nil {
		return fmt.Errorf("parse mysql dsn: %w", err)
	}
	host, portStr, err := net.SplitHostPort(dsnCfg.Addr)
	if err != nil {
		host = dsnCfg.Addr
		portStr = "3306"
	}
	if host == "" {
		host = "127.0.0.1"
	}
	portInt, err := strconv.Atoi(portStr)
	if err != nil || portInt <= 0 || portInt > 65535 {
		portInt = 3306
	}

	bizDB := dsnCfg.DBName
	if bizDB == "" {
		bizDB, err = mysqlDB.DatabaseName(ctx)
		if err != nil || bizDB == "" {
			return fmt.Errorf("determine active business database: %w", err)
		}
	}

	info := mysqlDB.ServerInfo()
	startPos, needPersistStart, err := c.resolveStartPosition(ctx, mysqlDB, info, ruleMap)
	if err != nil {
		return fmt.Errorf("resolve binlog position: %w", err)
	}

	var masterServerID uint32 = 1
	_ = mysqlDB.DB().QueryRowContext(ctx, `SELECT @@server_id`).Scan(&masterServerID)
	slaveServerID := computeSlaveServerID(masterServerID, host, portInt, bizDB)

	flavor := mysql.MySQLFlavor
	if info.Flavor == storage.FlavorMariaDB {
		flavor = mysql.MariaDBFlavor
	}

	syncerCfg := replication.BinlogSyncerConfig{
		ServerID:                slaveServerID,
		Flavor:                  flavor,
		Host:                    host,
		Port:                    uint16(portInt),
		User:                    dsnCfg.User,
		Password:                dsnCfg.Passwd,
		Charset:                 "utf8mb4",
		ParseTime:               false,
		UseDecimal:              true,
		TimestampStringLocation: time.Local,
		VerifyChecksum:          true,
		HeartbeatPeriod:         10 * time.Second,
		ReadTimeout:             30 * time.Second,
		Logger:                  slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	if strings.Contains(strings.ToLower(mysqlDB.DSN()), "loc=") && dsnCfg.Loc != nil {
		syncerCfg.TimestampStringLocation = dsnCfg.Loc
	}
	switch strings.ToLower(strings.TrimSpace(dsnCfg.TLSConfig)) {
	case "skip-verify":
		log.Printf("[TreeSync BinlogCDC] WARN: TLS certificate verification disabled via tls=skip-verify")
		syncerCfg.TLSConfig = &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS12}
	case "true", "preferred":
		syncerCfg.TLSConfig = &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12}
	}

	syncer := replication.NewBinlogSyncer(syncerCfg)
	streamer, err := syncer.StartSync(startPos)
	if err != nil {
		syncer.Close()
		return fmt.Errorf("start binlog sync at %s: %w", startPos.String(), err)
	}
	// Persist initial/reset livePos ONLY AFTER StartSync succeeds so failed binlog startup
	// (falling back to trigger_outbox) never leaves a stale binlog_checkpoint behind!
	if needPersistStart && startPos.Name != "" && startPos.Pos > 0 {
		nextVer := c.checkpointV + 1
		if raw, mErr := json.Marshal(binlogCheckpoint{File: startPos.Name, Pos: startPos.Pos}); mErr == nil {
			if saveErr := mysqlDB.SaveConfig(ctx, binlogCheckpointConfigKey, nextVer, raw); saveErr == nil {
				c.checkpointV = nextVer
				c.lastSavedPos = startPos
			} else {
				log.Printf("[TreeSync BinlogCDC] WARN: failed to persist initial binlog checkpoint %s: %v", startPos.String(), saveErr)
			}
		}
	}

	// Pre-warm column cache for enabled tables (case-insensitive keys for lower_case_table_names safety)
	c.colCacheMu.Lock()
	c.colCache = make(map[string][]string, len(ruleMap))
	for tblKey, r := range ruleMap {
		lookupName := tblKey
		if r != nil && r.TableName != "" {
			lookupName = r.TableName
		}
		if cols, colErr := mysqlDB.GetTableColumns(ctx, lookupName); colErr == nil && len(cols) > 0 {
			c.colCache[tblKey] = cols
		}
	}
	c.colCacheMu.Unlock()

	resolver := func(tableName string, forceRefresh bool) ([]string, error) {
		if tableName == "" && forceRefresh {
			c.colCacheMu.Lock()
			c.colCache = make(map[string][]string)
			c.colCacheMu.Unlock()
			return nil, nil
		}
		cacheKey := strings.ToLower(strings.TrimSpace(tableName))
		if !forceRefresh {
			c.colCacheMu.RLock()
			cached, ok := c.colCache[cacheKey]
			c.colCacheMu.RUnlock()
			if ok && len(cached) > 0 {
				return cached, nil
			}
		}
		qCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		cols, qErr := mysqlDB.GetTableColumns(qCtx, tableName)
		if qErr != nil {
			return nil, qErr
		}
		c.colCacheMu.Lock()
		c.colCache[cacheKey] = cols
		c.colCacheMu.Unlock()
		return cols, nil
	}

	processor := newBinlogTxProcessor(bizDB, mysqlDB.MetaDB(), startPos, ruleMap, resolver)

	streamCtx, cancel := context.WithCancel(context.Background())
	doneCh := make(chan struct{})
	c.syncer = syncer
	c.stopCancel = cancel
	c.doneCh = doneCh
	c.processor = processor
	c.running = true

	log.Printf("[TreeSync BinlogCDC] Streaming ROW binlog from %s:%d (flavor=%s version=%s db=%s meta_db=%s pos=%s slave_id=%d)",
		host, portInt, flavor, info.RawVersion, bizDB, mysqlDB.MetaDB(), startPos.String(), slaveServerID)

	go c.readLoop(streamCtx, streamer, doneCh)
	return nil
}

func computeSlaveServerID(masterServerID uint32, host string, port int, dbName string) uint32 {
	// Include per-process random salt so two HA/blue-green agents sharing the same MySQL instance
	// never collide on slave server_id and kick each other's binlog dump connection.
	h := crc32.ChecksumIEEE([]byte(fmt.Sprintf("%s:%d/%s#%s", host, port, dbName, uuid.NewString())))
	id := 100000 + (h % 800000)
	if id == masterServerID {
		id++
	}
	return id
}

func (c *MySQLBinlogCapture) resolveStartPosition(ctx context.Context, mysqlDB *storage.MySQLAdapter, info storage.MySQLServerInfo, ruleMap map[string]*rules.SyncRule) (mysql.Position, bool, error) {
	// 1. Query current server master/binary-log position (MySQL 8.4+ uses SHOW BINARY LOG STATUS).
	livePos, err := queryCurrentBinlogPosition(ctx, mysqlDB.DB(), info)
	if err != nil {
		return mysql.Position{}, false, err
	}

	// 2. Check persisted binlog checkpoint for crash-safe resumption (fail closed on DB errors!).
	ver, payload, found, loadErr := mysqlDB.LoadConfig(ctx, binlogCheckpointConfigKey)
	if loadErr != nil {
		return mysql.Position{}, false, fmt.Errorf("load persisted binlog checkpoint: %w", loadErr)
	}
	if found && len(payload) > 0 {
		var saved binlogCheckpoint
		if json.Unmarshal(payload, &saved) == nil && saved.File != "" && saved.Pos > 0 {
			c.checkpointV = ver
			exists, chkErr := binlogFileExists(ctx, mysqlDB.DB(), saved.File)
			if chkErr != nil {
				return mysql.Position{}, false, fmt.Errorf("verify persisted binlog file %s: %w", saved.File, chkErr)
			}
			if exists {
				savedPos := mysql.Position{Name: saved.File, Pos: saved.Pos}
				c.lastSavedPos = savedPos
				return savedPos, false, nil
			}
			affected := make([]string, 0, len(ruleMap))
			for tbl, r := range ruleMap {
				if r != nil && r.TableName != "" {
					affected = append(affected, r.TableName)
				} else if tbl != "" {
					affected = append(affected, tbl)
				}
			}
			sort.Strings(affected)
			if err := storage.RecordHistoryGap(ctx, mysqlDB, model.HistoryGapRecord{
				Kind:           model.GapKindBinlogPurged,
				ExpectedPos:    fmt.Sprintf("%s:%d", saved.File, saved.Pos),
				ActualPos:      livePos.String(),
				AffectedTables: affected,
				Status:         model.GapStatusOpen,
				Message:        fmt.Sprintf("MySQL Binlog 文件 %s（位点 %d）已被服务端清理，采集器已从 %s 续流；请对受影响表执行一致性对账重建", saved.File, saved.Pos, livePos.String()),
			}); err != nil {
				return mysql.Position{}, false, fmt.Errorf("%w: %w", errPersistBinlogGap, err)
			}
			log.Printf("[TreeSync BinlogCDC] WARN: persisted binlog %s:%d was purged; recorded a history gap before selecting live position %s",
				saved.File, saved.Pos, livePos.String())
		}
	}
	return livePos, true, nil
}

func queryCurrentBinlogPosition(ctx context.Context, db *sql.DB, info storage.MySQLServerInfo) (mysql.Position, error) {
	queries := []string{"SHOW MASTER STATUS", "SHOW BINARY LOG STATUS"}
	if info.UseShowBinaryLogStatus {
		queries = []string{"SHOW BINARY LOG STATUS", "SHOW MASTER STATUS"}
	}

	var lastErr error
	for _, q := range queries {
		pos, err := scanBinlogStatusQuery(ctx, db, q)
		if err == nil && pos.Name != "" {
			return pos, nil
		}
		lastErr = err
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("empty binary log status (is log_bin enabled?)")
	}
	return mysql.Position{}, lastErr
}

func RecoveryBinlogPosition(ctx context.Context, db *storage.MySQLAdapter) (string, error) {
	pos, err := queryCurrentBinlogPosition(ctx, db.DB(), db.ServerInfo())
	if err != nil {
		return "", err
	}
	return pos.String(), nil
}

func scanBinlogStatusQuery(ctx context.Context, db *sql.DB, query string) (mysql.Position, error) {
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return mysql.Position{}, err
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return mysql.Position{}, err
	}
	if len(cols) < 2 {
		return mysql.Position{}, fmt.Errorf("unexpected column count %d from %s", len(cols), query)
	}
	if !rows.Next() {
		return mysql.Position{}, fmt.Errorf("no rows returned from %s", query)
	}
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if err := rows.Scan(ptrs...); err != nil {
		return mysql.Position{}, err
	}

	var file string
	switch x := vals[0].(type) {
	case []byte:
		file = string(x)
	case string:
		file = x
	}
	var pos uint32
	switch x := vals[1].(type) {
	case int64:
		pos = uint32(x)
	case uint64:
		pos = uint32(x)
	case []byte:
		n, _ := strconv.ParseUint(string(x), 10, 32)
		pos = uint32(n)
	case string:
		n, _ := strconv.ParseUint(x, 10, 32)
		pos = uint32(n)
	}
	return mysql.Position{Name: file, Pos: pos}, nil
}

func binlogFileExists(ctx context.Context, db *sql.DB, targetFile string) (bool, error) {
	rows, err := db.QueryContext(ctx, `SHOW BINARY LOGS`)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil || len(cols) == 0 {
		return false, err
	}
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			continue
		}
		var name string
		switch x := vals[0].(type) {
		case []byte:
			name = string(x)
		case string:
			name = x
		}
		if name == targetFile {
			return true, nil
		}
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	return false, nil
}

func (c *MySQLBinlogCapture) readLoop(ctx context.Context, streamer *replication.BinlogStreamer, doneCh chan struct{}) {
	defer close(doneCh)
	defer func() {
		if rec := recover(); rec != nil {
			log.Printf("[TreeSync BinlogCDC] recovered panic in readLoop: %v", rec)
			c.mu.Lock()
			c.running = false
			if c.spaceCond != nil {
				c.spaceCond.Broadcast()
			}
			c.mu.Unlock()
		}
	}()
	var lastErrLog time.Time
	for {
		ev, err := streamer.GetEvent(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if time.Since(lastErrLog) >= 10*time.Second {
				log.Printf("[TreeSync BinlogCDC] stream error (retrying): %v", err)
				lastErrLog = time.Now()
			}
			// Transient timeout / disconnect: back off briefly and continue (BinlogSyncer auto-reconnects)
			select {
			case <-ctx.Done():
				return
			case <-time.After(300 * time.Millisecond):
				continue
			}
		}

		// Decode event OUTSIDE c.mu so column lookups against information_schema never block Poll/Ack/Close!
		c.mu.Lock()
		proc := c.processor
		running := c.running
		c.mu.Unlock()
		if !running || ctx.Err() != nil {
			return
		}
		var (
			committed []model.RawChange
			pos       mysql.Position
		)
		if proc != nil {
			var handleErr error
			backoff := 200 * time.Millisecond
			missingRetries := 0
			for {
				committed, pos, handleErr = proc.HandleEventErr(ev)
				if handleErr == nil {
					break
				}
				if errors.Is(handleErr, errBinlogTableMetadataMissing) {
					missingRetries++
					if missingRetries >= 3 {
						log.Printf("[TreeSync BinlogCDC] WARN: skipping dropped/missing table metadata after %d retries (%v)", missingRetries, handleErr)
						// Re-run with skipMissingTable=true so sibling healthy tables inside a compressed
						// TransactionPayloadEvent are preserved rather than rolled back together!
						committed, pos, _ = proc.handleEventInternal(ev, true)
						break
					}
				} else if time.Since(lastErrLog) >= 5*time.Second {
					log.Printf("[TreeSync BinlogCDC] WARN: transient column resolution error (pausing event advance & retrying): %v", handleErr)
					lastErrLog = time.Now()
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(backoff):
				}
				if backoff < 2*time.Second {
					backoff *= 2
				}
			}
		}
		if len(committed) == 0 {
			continue
		}

		c.mu.Lock()
		// Bounded backpressure: pause reading from MySQL TCP stream if buffer hits high-water mark,
		// preventing OOM while preserving zero-loss delivery via TCP flow control.
		for c.maxBuffer > 0 && len(c.buffer) >= c.maxBuffer && c.running && ctx.Err() == nil {
			c.spaceCond.Wait()
		}
		if !c.running || ctx.Err() != nil {
			c.mu.Unlock()
			return
		}
		for i, rc := range committed {
			c.nextID++
			rc.RawID = c.nextID
			if rc.CapturedAt.IsZero() {
				rc.CapturedAt = time.Now()
			}
			c.buffer = append(c.buffer, bufferedBinlogChange{
				change:      rc,
				pos:         pos,
				hasMoreInTx: i < len(committed)-1,
			})
		}
		c.mu.Unlock()
	}
}

// PushBinlogChange allows custom/test binlog feeders to inject decoded changes into the capture pipeline.
func (c *MySQLBinlogCapture) PushBinlogChange(rc model.RawChange) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextID++
	rc.RawID = c.nextID
	if rc.CapturedAt.IsZero() {
		rc.CapturedAt = time.Now()
	}
	c.buffer = append(c.buffer, bufferedBinlogChange{change: rc})
}

func (c *MySQLBinlogCapture) Poll(ctx context.Context, db storage.DBAdapter, limit int) ([]model.RawChange, error) {
	c.mu.Lock()
	if c.standby {
		c.mu.Unlock()
		return nil, nil
	}
	useBinlog := c.useBinlog
	if useBinlog {
		n := len(c.buffer)
		if limit > 0 && n > limit {
			n = limit
		}
		out := make([]model.RawChange, n)
		for i := 0; i < n; i++ {
			out[i] = c.buffer[i].change
		}
		c.mu.Unlock()
		return out, nil
	}
	c.mu.Unlock()
	return c.fallback.Poll(ctx, db, limit)
}

func (c *MySQLBinlogCapture) Ack(ctx context.Context, db storage.DBAdapter, upToID int64) error {
	c.mu.Lock()
	if c.standby {
		c.mu.Unlock()
		return nil
	}
	if c.useBinlog {
		var ackedPos mysql.Position
		idx := 0
		for idx < len(c.buffer) && c.buffer[idx].change.RawID <= upToID {
			// CRITICAL ZERO-LOSS GUARD: ONLY advance persisted binlog checkpoint when the FINAL
			// row of a transaction (!hasMoreInTx) has been acknowledged! Otherwise a partial
			// Poll/Ack of a multi-row transaction would persist XIDEvent pos early and lose tail rows on crash.
			if !c.buffer[idx].hasMoreInTx && c.buffer[idx].pos.Name != "" && c.buffer[idx].pos.Pos > 0 {
				ackedPos = c.buffer[idx].pos
			}
			c.buffer[idx] = bufferedBinlogChange{} // Zero pointers immediately to prevent GC retention leak
			idx++
		}
		remaining := len(c.buffer) - idx
		if remaining == 0 {
			if cap(c.buffer) > 4096 {
				c.buffer = nil
			} else {
				c.buffer = c.buffer[:0]
			}
		} else if idx > 0 {
			// Compact remaining elements to head of slice so backing array never drifts unboundedly.
			copy(c.buffer, c.buffer[idx:])
			for i := remaining; i < len(c.buffer); i++ {
				c.buffer[i] = bufferedBinlogChange{}
			}
			c.buffer = c.buffer[:remaining]
		}
		if idx > 0 && c.spaceCond != nil {
			c.spaceCond.Broadcast()
		}
		needSave := ackedPos.Name != "" && ackedPos.Pos > 0 && ackedPos != c.lastSavedPos
		var nextVer int64
		savedGen := c.streamGen
		if needSave {
			nextVer = c.checkpointV + 1
		}
		c.mu.Unlock()

		if needSave && db != nil {
			raw, err := json.Marshal(binlogCheckpoint{File: ackedPos.Name, Pos: ackedPos.Pos})
			if err != nil {
				return err
			}
			// Guard against post-demotion checkpoint regression before writing to shared metadata DB.
			c.mu.Lock()
			aborted := c.standby || c.streamGen != savedGen
			c.mu.Unlock()
			if aborted {
				return nil
			}
			if err := db.SaveConfig(ctx, binlogCheckpointConfigKey, nextVer, raw); err != nil {
				return fmt.Errorf("persist binlog checkpoint %s: %w", ackedPos.String(), err)
			}
			c.mu.Lock()
			if !c.standby && c.streamGen == savedGen && nextVer > c.checkpointV {
				c.checkpointV = nextVer
				c.lastSavedPos = ackedPos
			}
			c.mu.Unlock()
		}
		return nil
	}
	c.mu.Unlock()
	return c.fallback.Ack(ctx, db, upToID)
}

// Close stops the background MySQL binlog syncer cleanly if active.
func (c *MySQLBinlogCapture) Close() error {
	return c.stopStream(false, false)
}

func (c *MySQLBinlogCapture) stopStream(enterStandby, clearBuffer bool) error {
	c.mu.Lock()
	cancel := c.stopCancel
	syncer := c.syncer
	doneCh := c.doneCh
	c.running = false
	c.streamGen++
	if enterStandby {
		c.standby = true
	}
	if clearBuffer {
		c.buffer = nil
		c.lastSavedPos = mysql.Position{}
		c.checkpointV = 0
	}
	c.stopCancel = nil
	c.syncer = nil
	c.doneCh = nil
	if c.spaceCond != nil {
		c.spaceCond.Broadcast()
	}
	c.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if syncer != nil {
		syncer.Close()
	}
	if doneCh != nil {
		select {
		case <-doneCh:
		case <-time.After(3 * time.Second):
		}
	}
	return nil
}
