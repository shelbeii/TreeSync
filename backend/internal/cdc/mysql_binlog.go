package cdc

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"log"
	"maps"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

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
var errBinlogColumnOrder = errors.New("binlog column order cannot be verified")
var errBinlogCheckpoint = errors.New("persisted binlog checkpoint cannot be verified")

type binlogColMeta struct {
	Unsigned    bool     `json:"u,omitempty"`
	EnumMembers []string `json:"e,omitempty"`
	SetMembers  []string `json:"s,omitempty"`
}

func cloneBinlogColMeta(cm binlogColMeta) binlogColMeta {
	return binlogColMeta{
		Unsigned:    cm.Unsigned,
		EnumMembers: slices.Clone(cm.EnumMembers),
		SetMembers:  slices.Clone(cm.SetMembers),
	}
}

func cloneBinlogTableColMeta(src map[int]binlogColMeta) map[int]binlogColMeta {
	if len(src) == 0 {
		return nil
	}
	out := make(map[int]binlogColMeta, len(src))
	for k, v := range src {
		out[k] = cloneBinlogColMeta(v)
	}
	return out
}

// parseMySQLColumnTypeMeta extracts UNSIGNED integer flags and ENUM/SET member lists from a MySQL COLUMN_TYPE string.
func parseMySQLColumnTypeMeta(raw string) (binlogColMeta, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return binlogColMeta{}, false
	}
	lower := strings.ToLower(trimmed)
	var out binlogColMeta
	if strings.HasPrefix(lower, "enum(") || strings.HasPrefix(lower, "set(") {
		isEnum := strings.HasPrefix(lower, "enum(")
		openIdx := strings.IndexByte(trimmed, '(')
		closeIdx := strings.LastIndexByte(trimmed, ')')
		if openIdx >= 0 && closeIdx > openIdx {
			members := parseSQLQuotedList(trimmed[openIdx+1 : closeIdx])
			if len(members) > 0 {
				if isEnum {
					out.EnumMembers = members
				} else {
					out.SetMembers = members
				}
				return out, true
			}
		}
		return binlogColMeta{}, false
	}
	if strings.Contains(lower, "unsigned") {
		base := lower
		if idx := strings.IndexAny(base, "( "); idx > 0 {
			base = base[:idx]
		}
		switch base {
		case "tinyint", "smallint", "mediumint", "int", "integer", "bigint":
			out.Unsigned = true
			return out, true
		}
	}
	return binlogColMeta{}, false
}

// parseSQLQuotedList parses MySQL ENUM/SET member literals like `'pending','paid','it''s'`.
func parseSQLQuotedList(body string) []string {
	var out []string
	i := 0
	n := len(body)
	for i < n {
		for i < n && (body[i] == ' ' || body[i] == '\t' || body[i] == ',') {
			i++
		}
		if i >= n {
			break
		}
		if body[i] != '\'' && body[i] != '"' {
			for i < n && body[i] != ',' {
				i++
			}
			continue
		}
		quote := body[i]
		i++
		var sb strings.Builder
		for i < n {
			ch := body[i]
			if ch == '\\' && i+1 < n {
				i++
				sb.WriteByte(body[i])
				i++
				continue
			}
			if ch == quote {
				if i+1 < n && body[i+1] == quote {
					sb.WriteByte(quote)
					i += 2
					continue
				}
				i++
				break
			}
			sb.WriteByte(ch)
			i++
		}
		out = append(out, sb.String())
	}
	return out
}

type binlogCheckpoint struct {
	File          string                           `json:"file"`
	Pos           uint32                           `json:"pos"`
	Source        string                           `json:"source,omitempty"`
	Columns       map[string][]string              `json:"columns,omitempty"`
	VirtualCols   map[string][]int                 `json:"virtual_cols,omitempty"`
	ColMeta       map[string]map[int]binlogColMeta `json:"col_meta,omitempty"`
	Anchor        *binlogAnchor                    `json:"anchor,omitempty"`
	MySQLGTIDs    *string                          `json:"mysql_gtid_set,omitempty"`
	GTIDKeysAfter *binlogGTIDKeyBoundary           `json:"gtid_keys_after,omitempty"`
}

type bufferedBinlogChange struct {
	change      model.RawChange
	pos         mysql.Position
	columns     map[string][]string              // immutable schema proof at this transaction's commit position
	virtualCols map[string][]int                 // immutable VIRTUAL GENERATED column indexes at commit position
	colMeta     map[string]map[int]binlogColMeta // immutable ENUM/SET/UNSIGNED metadata at commit position
	anchor      *binlogAnchor                    // attached only to the last buffered row of the transaction
	mysqlGTIDs  *string                          // immutable prefix at the final row's commit position
	hasMoreInTx bool                             // true for non-final rows of a multi-row transaction so partial Poll/Ack never advances checkpoint early!
}

// ColumnResolver resolves ordered column names for a business table.
type ColumnResolver func(tableName string, forceRefresh bool) ([]string, error)

// binlogTxProcessor decodes a stream of MySQL ROW binlog events into transactional RawChange batches,
// dropping any transaction that touches _sync_tx_marker to guarantee zero replication loops.
type binlogTxProcessor struct {
	bizDB           string
	metaDB          string
	rulesMu         sync.RWMutex
	rules           map[string]*rules.SyncRule       // tableName -> enabled rule
	hotColumns      map[string][]string              // thread-safe column schema additions for hot-added tables on MINIMAL metadata
	hotVirtualCols  map[string][]int                 // thread-safe VIRTUAL GENERATED column indexes for hot-added tables
	hotColMeta      map[string]map[int]binlogColMeta // thread-safe ENUM/SET/UNSIGNED metadata for hot-added tables
	resolveCols     ColumnResolver
	columns         map[string][]string              // production fallback, immutable between schema changes
	virtualCols     map[string][]int                 // 0-based VIRTUAL GENERATED column indexes per lowercased table name
	colMeta         map[string]map[int]binlogColMeta // 0-based ENUM/SET/UNSIGNED column metadata per lowercased table name
	liveCatalog     map[string][]string
	liveVirtualCols map[string][]int
	liveColMeta     map[string]map[int]binlogColMeta
	livePos         mysql.Position

	currentFile         string
	lastPos             uint32
	legacyMariaDBKeyPos uint32 // nonzero when preserving MariaDB keys based on original wire positions
	inTx                bool
	txIsSyncReplay      bool
	txRowsEventSeq      int
	gtidKeysAfter       *binlogGTIDKeyBoundary
	txGTIDKey           string
	txRowOrdinal        uint64
	txPending           []model.RawChange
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

func (p *binlogTxProcessor) mergeHotColumns(extra map[string][]string, extraVirtuals map[string][]int, extraMeta map[string]map[int]binlogColMeta) {
	if len(extra) == 0 && len(extraVirtuals) == 0 && len(extraMeta) == 0 {
		return
	}
	p.rulesMu.Lock()
	if len(extra) > 0 {
		if p.hotColumns == nil {
			p.hotColumns = make(map[string][]string, len(extra))
		}
		for k, cols := range extra {
			if len(cols) > 0 {
				p.hotColumns[strings.ToLower(strings.TrimSpace(k))] = append([]string(nil), cols...)
			}
		}
	}
	if len(extraVirtuals) > 0 {
		if p.hotVirtualCols == nil {
			p.hotVirtualCols = make(map[string][]int, len(extraVirtuals))
		}
		for k, vIdxs := range extraVirtuals {
			if len(vIdxs) > 0 {
				p.hotVirtualCols[strings.ToLower(strings.TrimSpace(k))] = append([]int(nil), vIdxs...)
			}
		}
	}
	if len(extraMeta) > 0 {
		if p.hotColMeta == nil {
			p.hotColMeta = make(map[string]map[int]binlogColMeta, len(extraMeta))
		}
		for k, cm := range extraMeta {
			if len(cm) > 0 {
				p.hotColMeta[strings.ToLower(strings.TrimSpace(k))] = cloneBinlogTableColMeta(cm)
			}
		}
	}
	p.rulesMu.Unlock()
}

func (p *binlogTxProcessor) lookupHotColMeta(table string) map[int]binlogColMeta {
	key := strings.ToLower(strings.TrimSpace(table))
	p.rulesMu.RLock()
	m := p.hotColMeta[key]
	p.rulesMu.RUnlock()
	return m
}

func (p *binlogTxProcessor) lookupHotVirtualCols(table string) []int {
	key := strings.ToLower(strings.TrimSpace(table))
	p.rulesMu.RLock()
	v := p.hotVirtualCols[key]
	p.rulesMu.RUnlock()
	return v
}

func (p *binlogTxProcessor) lookupHotColumns(table string) []string {
	key := strings.ToLower(strings.TrimSpace(table))
	p.rulesMu.RLock()
	cols := p.hotColumns[key]
	p.rulesMu.RUnlock()
	return cols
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
	if p.legacyMariaDBKeyPos != 0 && ev.Header.EventType != replication.MARIADB_ANNOTATE_ROWS_EVENT {
		if wirePos := wireBinlogEndPos(ev); wirePos > 0 {
			p.legacyMariaDBKeyPos = wirePos
		}
	}
	if ev.Header.LogPos > 0 {
		// An older checkpoint can have no persisted column order. Once all
		// pre-anchor events have been read, the catalog sampled at the live
		// position describes subsequent events, including the first new write.
		if p.liveCatalog != nil && (mysql.Position{Name: p.currentFile, Pos: ev.Header.LogPos}).Compare(p.livePos) > 0 {
			p.columns = p.liveCatalog
			p.virtualCols = p.liveVirtualCols
			p.colMeta = p.liveColMeta
			p.liveCatalog = nil
			p.liveVirtualCols = nil
			p.liveColMeta = nil
		}
		p.lastPos = ev.Header.LogPos
	}

	switch body := ev.Event.(type) {
	case *replication.RotateEvent:
		nextFile := string(body.NextLogName)
		if p.gtidKeysAfter != nil && (!p.gtidKeysAfter.sameSeries(nextFile) || mysql.CompareBinlogFileName(nextFile, p.currentFile) < 0) {
			return nil, mysql.Position{Name: p.currentFile, Pos: p.lastPos}, fmt.Errorf("%w: unexpected rotation from %q to %q", errBinlogGTIDKey, p.currentFile, nextFile)
		}
		p.currentFile = nextFile
		p.lastPos = uint32(body.Position)
		if p.legacyMariaDBKeyPos != 0 {
			p.legacyMariaDBKeyPos = p.lastPos
		}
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

	case *replication.GTIDEvent:
		p.beginGTIDKey(ev, body)
	case *replication.GtidTaggedLogEvent:
		p.beginGTIDKey(ev, &body.GTIDEvent)

	case *replication.QueryEvent:
		query := string(body.Query)
		q := strings.ToUpper(strings.TrimSpace(query))
		switch {
		case q == "BEGIN":
			p.inTx = true
			p.txIsSyncReplay = false
			p.txRowsEventSeq = 0
			p.txRowOrdinal = 0
			clear(p.txPending)
			p.txPending = p.txPending[:0]
		case q == "COMMIT":
			committed, pos := p.flushTx()
			return committed, pos, nil
		case q == "ROLLBACK":
			p.resetTx()
		default:
			if !p.inTx {
				p.txGTIDKey = ""
			}
			if p.applyColumnDDL(query, string(body.Schema)) && p.resolveCols != nil {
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
		gtidKeySnap, ordinalSnap := p.txGTIDKey, p.txRowOrdinal
		lastPosSnap := p.lastPos
		columnsSnap := p.columns
		virtualsSnap := p.virtualCols
		colMetaSnap := p.colMeta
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
				p.txGTIDKey, p.txRowOrdinal = gtidKeySnap, ordinalSnap
				p.lastPos = lastPosSnap
				p.columns = columnsSnap
				p.virtualCols = virtualsSnap
				p.colMeta = colMetaSnap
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
		keyPos := ev.Header.LogPos
		if p.legacyMariaDBKeyPos != 0 {
			keyPos = p.legacyMariaDBKeyPos
		}
		count := len(body.Rows)
		if p.txGTIDKey != "" {
			switch ev.Header.EventType {
			case replication.UPDATE_ROWS_EVENTv0, replication.UPDATE_ROWS_EVENTv1, replication.UPDATE_ROWS_EVENTv2,
				replication.PARTIAL_UPDATE_ROWS_EVENT, replication.MARIADB_UPDATE_ROWS_COMPRESSED_EVENT_V1:
				if count%2 != 0 {
					return nil, mysql.Position{Name: p.currentFile, Pos: p.lastPos}, fmt.Errorf("%w: incomplete update row pair at %s:%d", errBinlogGTIDKey, p.currentFile, keyPos)
				}
				count /= 2
			}
		}
		if err := p.handleRowsEvent(ev.Header.EventType, keyPos, body); err != nil {
			if skipMissingTable && errors.Is(err, errBinlogTableMetadataMissing) {
				return nil, mysql.Position{Name: p.currentFile, Pos: p.lastPos}, nil
			}
			return nil, mysql.Position{Name: p.currentFile, Pos: p.lastPos}, err
		}
		if p.txGTIDKey != "" {
			// Count every row, even for tables excluded by the local rules.
			p.txRowOrdinal += uint64(count)
		}
		if !p.inTx {
			committed, pos := p.flushTx()
			return committed, pos, nil
		}
		return nil, mysql.Position{Name: p.currentFile, Pos: p.lastPos}, nil
	}

	return nil, mysql.Position{Name: p.currentFile, Pos: p.lastPos}, nil
}

func (p *binlogTxProcessor) invalidateColumnProof(query, schema string) {
	p.rulesMu.RLock()
	hasHot := len(p.hotColumns) > 0 || len(p.hotVirtualCols) > 0 || len(p.hotColMeta) > 0
	p.rulesMu.RUnlock()
	if len(p.columns) == 0 && !hasHot {
		return
	}
	tokens := strings.FieldsFunc(strings.ToLower(query), func(r rune) bool {
		return !(r == '_' || r >= 'a' && r <= 'z' || r >= '0' && r <= '9')
	})
	if schema != "" && !strings.EqualFold(schema, p.bizDB) && !slices.Contains(tokens, p.bizDB) {
		return
	}
	if (strings.HasPrefix(query, "DROP DATABASE ") || strings.HasPrefix(query, "DROP SCHEMA ")) && slices.Contains(tokens, p.bizDB) {
		p.columns = make(map[string][]string)
		p.virtualCols = make(map[string][]int)
		p.colMeta = make(map[string]map[int]binlogColMeta)
		p.rulesMu.Lock()
		p.hotColumns = nil
		p.hotVirtualCols = nil
		p.hotColMeta = nil
		p.rulesMu.Unlock()
		return
	}
	for _, token := range tokens {
		if p.columns[token] != nil {
			p.columns = maps.Clone(p.columns)
			delete(p.columns, token)
		}
		if p.virtualCols[token] != nil {
			p.virtualCols = maps.Clone(p.virtualCols)
			delete(p.virtualCols, token)
		}
		if p.colMeta[token] != nil {
			p.colMeta = maps.Clone(p.colMeta)
			delete(p.colMeta, token)
		}
		p.rulesMu.Lock()
		if p.hotColumns != nil {
			delete(p.hotColumns, token)
		}
		if p.hotVirtualCols != nil {
			delete(p.hotVirtualCols, token)
		}
		if p.hotColMeta != nil {
			delete(p.hotColMeta, token)
		}
		p.rulesMu.Unlock()
	}
}

func (p *binlogTxProcessor) resetTx() {
	p.inTx = false
	p.txIsSyncReplay = false
	p.txRowsEventSeq = 0
	p.txGTIDKey, p.txRowOrdinal = "", 0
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

	// Fail closed on partial JSON updates or minimal/noblob row images (SkippedColumns) so we NEVER
	// overwrite target columns with nil/missing values from incomplete binlog row images!
	// Exception: MySQL VIRTUAL GENERATED columns legitimately appear in SkippedColumns even under
	// binlog_row_image=FULL, so allow them ONLY when every skipped index is a proven virtual column.
	if eventType == replication.PARTIAL_UPDATE_ROWS_EVENT {
		return fmt.Errorf("%w: PARTIAL_UPDATE_ROWS_EVENT on %s.%s at %s:%d is unsupported (set binlog_row_value_options='' and binlog_row_image=FULL)", errBinlogColumnOrder, schema, table, p.currentFile, logPos)
	}
	tableKeyLower := strings.ToLower(table)
	virtualIdxList := p.virtualCols[tableKeyLower]
	if len(virtualIdxList) == 0 {
		if hotV := p.lookupHotVirtualCols(tableKeyLower); len(hotV) > 0 {
			p.setVirtualCols(tableKeyLower, hotV)
			virtualIdxList = p.virtualCols[tableKeyLower]
		}
	}
	tableColMeta := p.colMeta[tableKeyLower]
	if len(tableColMeta) == 0 {
		if hotM := p.lookupHotColMeta(tableKeyLower); len(hotM) > 0 {
			p.setColMeta(tableKeyLower, hotM)
			tableColMeta = p.colMeta[tableKeyLower]
		}
	}
	var virtualSet map[int]bool
	if len(virtualIdxList) > 0 {
		virtualSet = make(map[int]bool, len(virtualIdxList))
		for _, idx := range virtualIdxList {
			virtualSet[idx] = true
		}
	}
	for _, skipped := range re.SkippedColumns {
		for _, colIdx := range skipped {
			if !virtualSet[colIdx] {
				return fmt.Errorf("%w: row event on %s.%s at %s:%d has skipped column index %d (set binlog_row_image=FULL)", errBinlogColumnOrder, schema, table, p.currentFile, logPos, colIdx)
			}
		}
	}

	// Named row images are authoritative. A production fallback must be bound
	// to a known binlog position and remain valid through the event being read.
	cols := re.Table.ColumnNameString()
	named := len(cols) > 0
	if !named && p.columns != nil {
		key := strings.ToLower(table)
		cols = p.columns[key]
		if len(cols) == 0 {
			if hotCols := p.lookupHotColumns(key); len(hotCols) > 0 {
				p.columns = maps.Clone(p.columns)
				p.columns[key] = append([]string(nil), hotCols...)
				cols = p.columns[key]
			}
		}
		if len(cols) == 0 {
			return fmt.Errorf("%w for %s.%s at %s:%d; row event has no column names or historical schema", errBinlogColumnOrder, schema, table, p.currentFile, logPos)
		}
	}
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
	if re.Table.ColumnCount > 0 && uint64(len(cols)) != re.Table.ColumnCount {
		return fmt.Errorf("%w for %s.%s at %s:%d: expected %d columns, event has %d", errBinlogColumnOrder, schema, table, p.currentFile, logPos, len(cols), re.Table.ColumnCount)
	}
	for _, row := range re.Rows {
		if len(cols) != len(row) {
			return fmt.Errorf("%w for %s.%s at %s:%d: expected %d values, event has %d", errBinlogColumnOrder, schema, table, p.currentFile, logPos, len(cols), len(row))
		}
	}
	if named && p.columns != nil {
		key := strings.ToLower(table)
		if !slices.Equal(p.columns[key], cols) {
			p.columns = maps.Clone(p.columns)
			p.columns[key] = cols
		}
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
		if p.txGTIDKey != "" {
			return p.txGTIDKey + strconv.FormatUint(p.txRowOrdinal+uint64(rowIdx), 10)
		}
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
	case replication.WRITE_ROWS_EVENTv0, replication.WRITE_ROWS_EVENTv1, replication.WRITE_ROWS_EVENTv2, replication.MARIADB_WRITE_ROWS_COMPRESSED_EVENT_V1:
		for i, row := range re.Rows {
			after := binlogRowToMapTypedWithMeta(re.Table, cols, row, virtualSet, tableColMeta)
			pk := extractBinlogPK(after, rule.PrimaryKeyColumns())
			p.txPending = append(p.txPending, model.RawChange{
				SourceEventKey: makeSourceKey(i),
				GTIDEventKey:   p.txGTIDKey != "",
				TableName:      canonTable,
				Op:             model.OpInsert,
				PKValue:        pk,
				AfterData:      after,
				CapturedAt:     now,
			})
		}

	case replication.UPDATE_ROWS_EVENTv0, replication.UPDATE_ROWS_EVENTv1, replication.UPDATE_ROWS_EVENTv2, replication.MARIADB_UPDATE_ROWS_COMPRESSED_EVENT_V1:
		for i := 0; i+1 < len(re.Rows); i += 2 {
			before := binlogRowToMapTypedWithMeta(re.Table, cols, re.Rows[i], virtualSet, tableColMeta)
			after := binlogRowToMapTypedWithMeta(re.Table, cols, re.Rows[i+1], virtualSet, tableColMeta)
			pk := extractBinlogPK(after, rule.PrimaryKeyColumns())
			p.txPending = append(p.txPending, model.RawChange{
				SourceEventKey: makeSourceKey(i / 2),
				GTIDEventKey:   p.txGTIDKey != "",
				TableName:      canonTable,
				Op:             model.OpUpdate,
				PKValue:        pk,
				BeforeData:     before,
				AfterData:      after,
				CapturedAt:     now,
			})
		}

	case replication.DELETE_ROWS_EVENTv0, replication.DELETE_ROWS_EVENTv1, replication.DELETE_ROWS_EVENTv2, replication.MARIADB_DELETE_ROWS_COMPRESSED_EVENT_V1:
		for i, row := range re.Rows {
			before := binlogRowToMapTypedWithMeta(re.Table, cols, row, virtualSet, tableColMeta)
			pk := extractBinlogPK(before, rule.PrimaryKeyColumns())
			p.txPending = append(p.txPending, model.RawChange{
				SourceEventKey: makeSourceKey(i),
				GTIDEventKey:   p.txGTIDKey != "",
				TableName:      canonTable,
				Op:             model.OpDelete,
				PKValue:        pk,
				BeforeData:     before,
				CapturedAt:     now,
			})
		}

	default:
		return fmt.Errorf("%w: unsupported binlog row event type %s on %s.%s at %s:%d", errBinlogColumnOrder, eventType.String(), schema, table, p.currentFile, logPos)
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
		v, _ := storage.LookupRowField(row, pkCols[0])
		return formatExactPKVal(v)
	}
	parts := make([]string, len(pkCols))
	for i, c := range pkCols {
		v, _ := storage.LookupRowField(row, c)
		parts[i] = formatExactPKVal(v)
	}
	return storage.EncodePKValues(parts)
}

func binlogRowToMap(cols []string, row []any) map[string]any {
	return binlogRowToMapTyped(nil, cols, row, nil)
}

func binlogRowToMapTyped(tme *replication.TableMapEvent, cols []string, row []any, skipCols map[int]bool) map[string]any {
	return binlogRowToMapTypedWithMeta(tme, cols, row, skipCols, nil)
}

func binlogRowToMapTypedWithMeta(tme *replication.TableMapEvent, cols []string, row []any, skipCols map[int]bool, tableColMeta map[int]binlogColMeta) map[string]any {
	m := make(map[string]any, len(cols))
	var (
		collMap       map[int]uint64
		enumMap       map[int][]string
		setMap        map[int][]string
		hasSignedness bool
	)
	if tme != nil {
		collMap = tme.CollationMap()
		enumMap = tme.EnumStrValueMap()
		setMap = tme.SetStrValueMap()
		hasSignedness = len(tme.SignednessBitmap) > 0
	}
	for i := 0; i < len(cols) && i < len(row); i++ {
		if skipCols[i] {
			continue
		}
		var colType byte
		if tme != nil && i < len(tme.ColumnType) {
			colType = tme.ColumnType[i]
		}
		coll, hasColl := collMap[i]
		cm := tableColMeta[i]
		val := row[i]
		// Resolve ENUM ordinals & SET bitmasks to string member names so cross-DB sync, row filters,
		// FIELD_MERGE, and Merkle v2 match SELECT/TriggerOutbox 1:1.
		if val != nil && (colType == mysql.MYSQL_TYPE_ENUM || colType == mysql.MYSQL_TYPE_SET) {
			if ord, ok := binlogToInt64(val); ok {
				if colType == mysql.MYSQL_TYPE_ENUM {
					members := enumMap[i]
					if len(members) == 0 {
						members = cm.EnumMembers
					}
					if len(members) > 0 {
						if ord == 0 {
							val = ""
						} else if ord >= 1 && int(ord) <= len(members) {
							val = members[ord-1]
						}
					}
				} else {
					members := setMap[i]
					if len(members) == 0 {
						members = cm.SetMembers
					}
					if len(members) > 0 {
						mask := uint64(ord)
						var chosen []string
						for bit, name := range members {
							if bit < 64 && mask&(uint64(1)<<uint(bit)) != 0 {
								chosen = append(chosen, name)
							}
						}
						val = strings.Join(chosen, ",")
					}
				}
			}
		} else if val != nil && !hasSignedness && cm.Unsigned {
			// MySQL 5.6/5.7 & MariaDB (binlog_row_metadata=NO_LOG) omit SignednessBitmap, causing go-mysql
			// to decode UNSIGNED integers as signed negative values. Re-interpret using catalog Unsigned flag!
			val = binlogReinterpretUnsigned(val, colType)
		}
		m[cols[i]] = normalizeBinlogColumnValue(val, colType, coll, hasColl)
	}
	return m
}

func binlogToInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int32:
		return int64(x), true
	case int16:
		return int64(x), true
	case int8:
		return int64(x), true
	case int:
		return int64(x), true
	case uint64:
		if x <= math.MaxInt64 {
			return int64(x), true
		}
	case uint32:
		return int64(x), true
	case uint16:
		return int64(x), true
	case uint8:
		return int64(x), true
	}
	return 0, false
}

func binlogReinterpretUnsigned(v any, colType byte) any {
	switch colType {
	case mysql.MYSQL_TYPE_TINY:
		if x, ok := v.(int8); ok {
			return int64(uint8(x))
		}
	case mysql.MYSQL_TYPE_SHORT:
		if x, ok := v.(int16); ok {
			return int64(uint16(x))
		}
	case mysql.MYSQL_TYPE_INT24:
		if x, ok := v.(int32); ok {
			return int64(uint32(x) & 0xFFFFFF)
		}
	case mysql.MYSQL_TYPE_LONG:
		if x, ok := v.(int32); ok {
			return int64(uint32(x))
		}
	case mysql.MYSQL_TYPE_LONGLONG:
		if x, ok := v.(int64); ok {
			u := uint64(x)
			if u <= math.MaxInt64 {
				return int64(u)
			}
			return strconv.FormatUint(u, 10)
		}
	}
	return v
}

func formatBinlogUTCTimestamp(s string) string {
	// Convert naive UTC MySQL TIMESTAMP string "YYYY-MM-DD HH:MM:SS[.ffffff]" to RFC3339 UTC "...Z"
	// matching TriggerOutbox so targets in non-UTC session time zones never shift TIMESTAMP by timezone offset!
	if len(s) >= 19 && s[4] == '-' && s[7] == '-' && s[10] == ' ' && !strings.HasPrefix(s, "0000-00-00") {
		last := s[len(s)-1]
		if last != 'Z' && last != 'z' && !strings.ContainsAny(s[11:], "+-") {
			return s[:10] + "T" + s[11:] + "Z"
		}
	}
	return s
}

func isBinaryBinlogColumn(colType byte, coll uint64, hasColl bool) bool {
	if colType == mysql.MYSQL_TYPE_BIT || colType == mysql.MYSQL_TYPE_GEOMETRY {
		return true
	}
	// MySQL binary collation ID is 63 (distinguishes BLOB/BINARY/VARBINARY from TEXT/VARCHAR).
	return hasColl && coll == 63
}

func normalizeBinlogColumnValue(v any, colType byte, coll uint64, hasColl bool) any {
	isTS := colType == mysql.MYSQL_TYPE_TIMESTAMP || colType == mysql.MYSQL_TYPE_TIMESTAMP2
	switch x := v.(type) {
	case []byte:
		if isBinaryBinlogColumn(colType, coll, hasColl) || !utf8.Valid(x) {
			wireType := colType
			if wireType == 0 {
				wireType = mysql.MYSQL_TYPE_BLOB
			}
			return fmt.Sprintf("base64:type%d:%s", wireType, base64.StdEncoding.EncodeToString(x))
		}
		s := string(x)
		if isTS {
			return formatBinlogUTCTimestamp(s)
		}
		return s
	case string:
		if isBinaryBinlogColumn(colType, coll, hasColl) {
			wireType := colType
			if wireType == 0 {
				wireType = mysql.MYSQL_TYPE_BLOB
			}
			return fmt.Sprintf("base64:type%d:%s", wireType, base64.StdEncoding.EncodeToString([]byte(x)))
		}
		if isTS {
			return formatBinlogUTCTimestamp(x)
		}
		return x
	default:
		return normalizeBinlogValue(v)
	}
}

// normalizeBinlogValue preserves exact int64/uint64 integers (preventing 64-bit Snowflake ID rounding
// and "1e+06" scientific notation PK corruption!) and exact DECIMAL strings (via UseDecimal=true).
func normalizeBinlogValue(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case []byte:
		if !utf8.Valid(x) {
			return fmt.Sprintf("base64:type%d:%s", mysql.MYSQL_TYPE_BLOB, base64.StdEncoding.EncodeToString(x))
		}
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
		if x.Nanosecond()/1000 != 0 {
			return strings.TrimRight(strings.TrimRight(x.Format("2006-01-02 15:04:05.000000"), "0"), ".")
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
	mu              sync.Mutex
	ackMu           sync.Mutex // Serializes checkpoint persistence without holding c.mu across slow DB I/O
	spaceCond       *sync.Cond // Backpressure barrier preventing unbounded memory growth under burst TPS
	maxBuffer       int
	buffer          []bufferedBinlogChange
	nextID          int64
	fallback        *TriggerOutboxCapture
	useBinlog       bool
	fellBack        bool
	running         bool
	standby         bool // Active-Standby HA gating: warm standbys never stream or buffer stale T0 events
	streamGen       uint64
	stopCancel      context.CancelFunc
	doneCh          chan struct{}
	processor       *binlogTxProcessor
	decodeErr       error
	streamErr       error
	sourceID        string
	readiness       atomic.Pointer[binlogReadiness]
	checkpointV          int64
	lastSavedPos         mysql.Position
	lastSavedCols        map[string][]string
	lastSavedVirtualCols map[string][]int
	lastSavedColMeta     map[string]map[int]binlogColMeta
	lastSavedAnchor      *binlogAnchor
	lastSavedGTIDs       *string
	lastSavedAt          time.Time
	idlePos              mysql.Position
	idleColumns          map[string][]string
	idleVirtualCols      map[string][]int
	idleColMeta          map[string]map[int]binlogColMeta
	idleAnchor           *binlogAnchor
	idleGTIDs            *string
	watermark       *BinlogRecoveryWatermark
	haCheckpoint    watermarkCheckpoint
	requestGTIDKeys bool
	gtidKeysAfter   *binlogGTIDKeyBoundary
}

var (
	_ HACaptureController  = (*MySQLBinlogCapture)(nil)
	_ PendingTriggerHealer = (*MySQLBinlogCapture)(nil)
)

func NewMySQLBinlogCapture() *MySQLBinlogCapture {
	c := &MySQLBinlogCapture{
		maxBuffer: defaultMaxBinlogBuffer,
		fallback:  NewTriggerOutboxCapture(),
	}
	c.spaceCond = sync.NewCond(&c.mu)
	return c
}

func NewMySQLBinlogCaptureWithRecoveryWatermark(w *BinlogRecoveryWatermark, gtidEventKeys bool) *MySQLBinlogCapture {
	c := NewMySQLBinlogCapture()
	c.watermark = w
	c.requestGTIDKeys = gtidEventKeys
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
	if standby {
		c.setReadiness(false, "standby", "", nil)
	}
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

	// If stream is already running, sample column order & VIRTUAL GENERATED indexes for any newly watched tables
	// OUTSIDE c.mu so DB RTT/MDL waits never block Poll()/Ack()/readLoop()!
	if c.useBinlog && c.running && c.processor != nil {
		proc := c.processor
		var missingRules map[string]*rules.SyncRule
		mysqlDB, isMySQL := db.(*storage.MySQLAdapter)
		if isMySQL {
			missingRules = make(map[string]*rules.SyncRule)
			proc.rulesMu.RLock()
			for k, r := range ruleMap {
				if _, known := proc.rules[k]; !known {
					if _, hotKnown := proc.hotColumns[k]; !hotKnown {
						missingRules[k] = r
					}
				}
			}
			proc.rulesMu.RUnlock()
		}
		if isMySQL && len(missingRules) > 0 {
			info := mysqlDB.ServerInfo()
			c.mu.Unlock()
			var extraCols map[string][]string
			var extraVirtuals map[string][]int
			var extraMeta map[string]map[int]binlogColMeta
			if conn, cErr := mysqlDB.DB().Conn(ctx); cErr == nil {
				_, extraCols, extraVirtuals, extraMeta, _ = sampleBinlogCatalogFull(ctx, conn, info, missingRules)
				_ = conn.Close()
			}
			c.mu.Lock()
			if c.useBinlog && c.running && c.processor == proc {
				proc.mergeHotColumns(extraCols, extraVirtuals, extraMeta)
			}
		}
		if c.processor != nil {
			c.processor.updateRules(ruleMap)
		}
		return nil
	}
	if c.streamErr != nil {
		return c.streamErr
	}
	c.setReadiness(false, "starting", BinlogStartingCode, nil)

	mysqlDB, ok := db.(*storage.MySQLAdapter)
	if !ok {
		if c.watermark != nil {
			err := fmt.Errorf("%w: native MySQL binlog is required", errBinlogWatermark)
			c.setBlocked(err)
			return err
		}
		return c.configureFallbackLocked(ctx, db, activeRules)
	}

	if err := storage.RetryTransient(ctx, 3, func() error {
		return c.startBinlogStreamLocked(ctx, mysqlDB, ruleMap)
	}); err != nil {
		var sourceErr *storage.BinlogSourceMismatch
		if c.watermark != nil || errors.Is(err, errPersistBinlogGap) || errors.Is(err, errBinlogColumnOrder) || errors.Is(err, errBinlogCheckpoint) || errors.As(err, &sourceErr) {
			c.setBlocked(err)
			return err
		}
		log.Printf("[TreeSync BinlogCDC] Falling back to trigger_outbox (%v)", err)
		return c.configureFallbackLocked(ctx, db, activeRules)
	}
	c.useBinlog = true
	c.fellBack = false
	return nil
}

func (c *MySQLBinlogCapture) configureFallbackLocked(ctx context.Context, db storage.DBAdapter, activeRules []*rules.SyncRule) error {
	c.useBinlog, c.fellBack = false, true
	if err := c.fallback.Configure(ctx, db, activeRules); err != nil {
		c.setBlocked(err)
		return err
	}
	c.setReadiness(true, "trigger_fallback", "", nil)
	return nil
}

func (c *MySQLBinlogCapture) startBinlogStreamLocked(ctx context.Context, mysqlDB *storage.MySQLAdapter, ruleMap map[string]*rules.SyncRule) (startErr error) {
	conn, err := mysqlDB.DB().Conn(ctx)
	if err != nil {
		return fmt.Errorf("%w: open source connection: %w", errBinlogCheckpoint, err)
	}
	defer conn.Close()
	source, err := storage.ReadMySQLBinlogSource(ctx, conn)
	if err != nil {
		return fmt.Errorf("%w: read source identity: %w", errBinlogCheckpoint, err)
	}
	ver, payload, found, err := mysqlDB.LoadConfigFromConn(ctx, conn, binlogCheckpointConfigKey)
	if err != nil {
		return fmt.Errorf("%w: read sidecar: %w", errBinlogCheckpoint, err)
	}
	var saved binlogCheckpoint
	if found {
		// An existing stream must not silently change capture mode, including
		// when the newly reached server reports that its binlog is disabled.
		defer func() {
			if startErr != nil && !errors.Is(startErr, errBinlogCheckpoint) {
				startErr = fmt.Errorf("%w: %w", errBinlogCheckpoint, startErr)
			}
		}()
		if err := json.Unmarshal(payload, &saved); err != nil {
			return fmt.Errorf("%w: decode saved position: %w", errBinlogCheckpoint, err)
		}
		if strings.TrimSpace(saved.File) == "" || saved.Pos < 4 {
			return fmt.Errorf("%w: saved file or position is invalid", errBinlogCheckpoint)
		}
		if err := saved.Anchor.validate(saved.Pos); err != nil {
			return err
		}
		if saved.MySQLGTIDs != nil {
			if saved.Anchor == nil {
				return fmt.Errorf("%w: MySQL GTID set has no transaction anchor", errBinlogCheckpoint)
			}
			if _, err := parseCheckpointGTIDs(*saved.MySQLGTIDs); err != nil {
				return err
			}
		}
		if saved.Source != "" && saved.Source != source {
			return fmt.Errorf("checkpoint %s:%d: %w", saved.File, saved.Pos, &storage.BinlogSourceMismatch{Expected: saved.Source, Actual: source})
		}
	}
	if c.sourceID != "" && c.sourceID != source {
		return &storage.BinlogSourceMismatch{Expected: c.sourceID, Actual: source}
	}
	gtidKeysAfter := saved.GTIDKeysAfter
	if (gtidKeysAfter != nil || c.requestGTIDKeys) && mysqlDB.ServerInfo().Flavor != storage.FlavorMySQL {
		return fmt.Errorf("%w: requires native MySQL", errBinlogGTIDKey)
	}
	if gtidKeysAfter != nil && saved.Source == "" {
		return fmt.Errorf("%w: the event-key boundary has no source identity", errBinlogGTIDKey)
	}
	var sharedCheckpoint watermarkCheckpoint
	if c.watermark == nil && (gtidKeysAfter != nil || c.requestGTIDKeys) {
		if gtidKeysAfter == nil || c.requestGTIDKeys {
			return fmt.Errorf("%w: activation requires an independent recovery watermark", errBinlogGTIDKey)
		}
		if err := mysqlDB.CheckMySQLHACaptureCheckpoint(ctx, conn, ver, payload); err != nil {
			return fmt.Errorf("%w: %w", errBinlogGTIDKey, err)
		}
		sharedCheckpoint = identifyWatermarkCheckpoint(ver, payload)
	}
	var state watermarkState
	var scope watermarkSource
	var local watermarkCheckpoint
	if c.watermark != nil {
		state, scope, local, err = c.inspectWatermark(ctx, mysqlDB, conn, source, ver, payload, found)
		if err != nil {
			return err
		}
	}

	var logBinRaw, binlogFormat string
	if err := conn.QueryRowContext(ctx, `SELECT @@log_bin, @@binlog_format`).Scan(&logBinRaw, &binlogFormat); err != nil {
		return fmt.Errorf("query binlog settings: %w", err)
	}
	logBinNorm := strings.ToUpper(strings.TrimSpace(logBinRaw))
	if logBinNorm != "1" && logBinNorm != "ON" {
		return fmt.Errorf("binary logging is disabled (@@log_bin=%s)", logBinRaw)
	}
	if !strings.EqualFold(strings.TrimSpace(binlogFormat), "ROW") {
		return fmt.Errorf("binlog_format is %q (requires ROW)", binlogFormat)
	}
	// Verify @@binlog_row_image=FULL (fail closed on query errors) so before/after row payloads are never partially missing.
	var rowImage string
	if err := conn.QueryRowContext(ctx, `SELECT @@binlog_row_image`).Scan(&rowImage); err != nil {
		return fmt.Errorf("query binlog_row_image: %w", err)
	}
	rowImage = strings.TrimSpace(rowImage)
	if !strings.EqualFold(rowImage, "FULL") {
		return fmt.Errorf("binlog_row_image is %q (requires FULL for complete before/after row images)", rowImage)
	}

	dsnCfg, err := mysqldriver.ParseDSN(mysqlDB.DSN())
	if err != nil {
		return fmt.Errorf("parse mysql dsn: %w", err)
	}
	bizDB := dsnCfg.DBName
	if bizDB == "" {
		err = conn.QueryRowContext(ctx, `SELECT DATABASE()`).Scan(&bizDB)
		if err != nil || bizDB == "" {
			return fmt.Errorf("determine active business database (name %q): %v", bizDB, err)
		}
	}

	info := mysqlDB.ServerInfo()
	livePos, catalog, liveVirtualCols, liveColMeta, err := sampleBinlogCatalogFull(ctx, conn, info, ruleMap)
	if err != nil {
		return fmt.Errorf("%w: sample source schema: %w", errBinlogColumnOrder, err)
	}
	if gtidKeysAfter != nil {
		if err := gtidKeysAfter.validate(livePos); err != nil {
			return err
		}
	}
	startPos, gap, err := resolveBinlogStartPosition(ctx, conn, saved, ruleMap, livePos)
	if err != nil {
		return fmt.Errorf("resolve binlog position: %w", err)
	}
	columns := saved.Columns
	virtualCols := saved.VirtualCols
	colMeta := saved.ColMeta
	if startPos == livePos {
		columns = catalog
		virtualCols = liveVirtualCols
		colMeta = liveColMeta
	} else {
		// Backward-compat upgrade for checkpoints written before VirtualCols/ColMeta persistence:
		// safely seed only tables whose saved column list still matches the live catalog 1:1.
		if virtualCols == nil && len(liveVirtualCols) > 0 {
			if len(columns) == 0 {
				virtualCols = liveVirtualCols
			} else {
				seeded := make(map[string][]int)
				for k, vIdxs := range liveVirtualCols {
					if slices.Equal(columns[k], catalog[k]) {
						seeded[k] = slices.Clone(vIdxs)
					}
				}
				if len(seeded) > 0 {
					virtualCols = seeded
				}
			}
		}
		if colMeta == nil && len(liveColMeta) > 0 {
			if len(columns) == 0 {
				colMeta = liveColMeta
			} else {
				seeded := make(map[string]map[int]binlogColMeta)
				for k, cm := range liveColMeta {
					if slices.Equal(columns[k], catalog[k]) {
						seeded[k] = cloneBinlogTableColMeta(cm)
					}
				}
				if len(seeded) > 0 {
					colMeta = seeded
				}
			}
		}
	}

	var masterServerID uint32 = 1
	_ = conn.QueryRowContext(ctx, `SELECT @@server_id`).Scan(&masterServerID)
	// Subsequent writes verify their own transaction's connection before
	// touching the sidecar. Release the startup connection, including on a one-connection pool.
	if err := conn.Close(); err != nil {
		return fmt.Errorf("%w: release source inspection connection: %w", errBinlogCheckpoint, err)
	}
	ctx = storage.WithMySQLBinlogSource(ctx, source)
	if gap != nil {
		if gtidKeysAfter != nil {
			gap.ActualPos = ""
			gap.Message = fmt.Sprintf("MySQL Binlog 文件 %s（位点 %d）已清理，GTID 事件键已启用，采集停在原断点", saved.File, saved.Pos)
		}
		if err := storage.RecordHistoryGap(ctx, mysqlDB, *gap); err != nil {
			return fmt.Errorf("%w: %w", errPersistBinlogGap, err)
		}
		if gtidKeysAfter != nil {
			return fmt.Errorf("%w: saved log %s was purged", errBinlogGTIDKey, saved.File)
		}
		log.Printf("[TreeSync BinlogCDC] WARN: source %s purged %s; recorded history gap before selecting %s", source, gap.ExpectedPos, gap.ActualPos)
	}
	syncerCfg, err := makeBinlogSyncerConfig(mysqlDB, dsnCfg, masterServerID, bizDB)
	if err != nil {
		return err
	}

	anchor := saved.Anchor
	if gap != nil {
		anchor = nil
	}
	stream, err := openBinlogStream(ctx, syncerCfg, source, startPos, anchor)
	if err != nil {
		return fmt.Errorf("start binlog sync at %s: %w", startPos.String(), err)
	}
	var acknowledgedGTIDs *string
	if gap == nil && stream.mysqlGTID {
		acknowledgedGTIDs = saved.MySQLGTIDs
	}
	if (gtidKeysAfter != nil || c.requestGTIDKeys) && !stream.mysqlGTID {
		stream.close()
		return fmt.Errorf("%w: the replication connection requires GTID_MODE=ON", errBinlogGTIDKey)
	}
	activateGTIDKeys := c.requestGTIDKeys && gtidKeysAfter == nil && acknowledgedGTIDs != nil && anchor != nil
	if activateGTIDKeys {
		// Everything visible before this sample could already have a legacy
		// outbox ID, including rows beyond a partially acknowledged checkpoint.
		gtidKeysAfter = &binlogGTIDKeyBoundary{File: livePos.Name, Pos: livePos.Pos}
	} else if c.requestGTIDKeys && gtidKeysAfter == nil {
		log.Print("[TreeSync BinlogCDC] GTID event keys will activate on a later startup with a verified GTID checkpoint")
	}
	if gtidKeysAfter != nil && !gtidKeysAfter.sameSeries(startPos.Name) {
		stream.close()
		return fmt.Errorf("%w: start file %q is outside the event-key boundary's log series", errBinlogGTIDKey, startPos.Name)
	}
	if c.watermark != nil {
		if err := c.watermark.reconcile(ctx, state, scope, local); err != nil {
			stream.close()
			return err
		}
	}
	// Bind legacy checkpoints before consuming events and preserve their coordinates.
	if !found || gap != nil || saved.Source == "" || activateGTIDKeys {
		ver++
		updatedHA, saveErr := c.saveBinlogCheckpoint(ctx, mysqlDB, ver, binlogCheckpoint{
			File: startPos.Name, Pos: startPos.Pos, Source: source, Columns: columns,
			VirtualCols: virtualCols, ColMeta: colMeta, Anchor: anchor,
			MySQLGTIDs: acknowledgedGTIDs, GTIDKeysAfter: gtidKeysAfter,
		}, sharedCheckpoint)
		if saveErr != nil {
			stream.close()
			return fmt.Errorf("%w: persist initial position %s: %w", errBinlogCheckpoint, startPos.String(), saveErr)
		}
		sharedCheckpoint = updatedHA
	}

	processor := newBinlogTxProcessor(bizDB, mysqlDB.MetaDB(), startPos, ruleMap, nil)
	processor.gtidKeysAfter = gtidKeysAfter
	if syncerCfg.FillZeroLogPos {
		processor.legacyMariaDBKeyPos = startPos.Pos
	}
	processor.columns = columns
	if processor.columns == nil {
		processor.columns = make(map[string][]string)
	}
	processor.virtualCols = virtualCols
	processor.colMeta = colMeta
	if startPos.Compare(livePos) < 0 {
		processor.livePos, processor.liveCatalog, processor.liveVirtualCols, processor.liveColMeta = livePos, catalog, liveVirtualCols, liveColMeta
	}

	streamCtx, cancel := context.WithCancel(context.Background())
	doneCh := make(chan struct{})
	c.streamGen++
	c.stopCancel = cancel
	c.doneCh = doneCh
	c.processor = processor
	c.decodeErr = nil
	c.streamErr = nil
	c.sourceID = source
	c.gtidKeysAfter = gtidKeysAfter
	if anchor != nil {
		c.setReadiness(true, "streaming", "", nil)
	} else {
		c.setReadiness(false, "starting", BinlogStartingCode, nil)
	}
	c.lastSavedPos, c.checkpointV = startPos, ver
	c.lastSavedCols, c.lastSavedVirtualCols, c.lastSavedColMeta = columns, virtualCols, colMeta
	c.lastSavedAnchor, c.lastSavedGTIDs = anchor, acknowledgedGTIDs
	c.lastSavedAt = time.Now()
	c.idlePos, c.idleColumns, c.idleVirtualCols, c.idleColMeta, c.idleAnchor, c.idleGTIDs = mysql.Position{}, nil, nil, nil, nil, nil
	c.haCheckpoint = sharedCheckpoint
	c.running = true

	// Enable _sync_tx_marker writes BEFORE starting readLoop so remote replay transactions
	// applied concurrently during startup are immediately loop-filtered.
	mysqlDB.SetBinlogMarkerEnabled(true)

	log.Printf("[TreeSync BinlogCDC] Streaming ROW binlog from %s:%d (source=%s flavor=%s version=%s db=%s meta_db=%s pos=%s slave_id=%d)",
		syncerCfg.Host, syncerCfg.Port, source, syncerCfg.Flavor, info.RawVersion, bizDB, mysqlDB.MetaDB(), startPos.String(), syncerCfg.ServerID)

	go c.readLoop(streamCtx, mysqlDB, stream, syncerCfg, source, startPos, anchor, acknowledgedGTIDs, processor, doneCh)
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

func resolveBinlogStartPosition(ctx context.Context, conn binlogQueryer, saved binlogCheckpoint, ruleMap map[string]*rules.SyncRule, livePos mysql.Position) (mysql.Position, *model.HistoryGapRecord, error) {
	if saved.File == "" {
		return livePos, nil, nil
	}
	size, exists, err := binlogFileSize(ctx, conn, saved.File)
	if err != nil {
		return mysql.Position{}, nil, fmt.Errorf("%w: inspect source log file %s: %w", errBinlogCheckpoint, saved.File, err)
	}
	savedPos := mysql.Position{Name: saved.File, Pos: saved.Pos}
	if exists {
		if uint64(saved.Pos) > size {
			return mysql.Position{}, nil, fmt.Errorf("%w: saved position %s exceeds the current file size %d", errBinlogCheckpoint, savedPos.String(), size)
		}
		return savedPos, nil, nil
	}
	savedSeries, liveSeries := strings.LastIndexByte(saved.File, '.'), strings.LastIndexByte(livePos.Name, '.')
	savedSeq, savedErr := strconv.ParseUint(saved.File[savedSeries+1:], 10, 64)
	liveSeq, liveErr := strconv.ParseUint(livePos.Name[liveSeries+1:], 10, 64)
	if savedSeries < 0 || liveSeries < 0 || savedErr != nil || liveErr != nil || saved.File[:savedSeries] != livePos.Name[:liveSeries] || savedSeq >= liveSeq {
		return mysql.Position{}, nil, fmt.Errorf("%w: missing saved log %s is not an older file in the current series %s", errBinlogCheckpoint, savedPos.String(), livePos.String())
	}
	affected := make([]string, 0, len(ruleMap))
	for _, r := range ruleMap {
		affected = append(affected, r.TableName)
	}
	sort.Strings(affected)
	return livePos, &model.HistoryGapRecord{
		Kind:           model.GapKindBinlogPurged,
		ExpectedPos:    fmt.Sprintf("%s:%d", saved.File, saved.Pos),
		ActualPos:      livePos.String(),
		AffectedTables: affected,
		Status:         model.GapStatusOpen,
		Message:        fmt.Sprintf("MySQL Binlog 文件 %s（位点 %d）已清理。新起点为 %s，请对受影响表执行一致性对账重建", saved.File, saved.Pos, livePos.String()),
	}, nil
}

func (c *MySQLBinlogCapture) saveBinlogCheckpoint(ctx context.Context, db storage.DBAdapter, version int64, checkpoint binlogCheckpoint, haCP watermarkCheckpoint) (watermarkCheckpoint, error) {
	raw, err := json.Marshal(checkpoint)
	if err != nil {
		return haCP, err
	}
	ctx = storage.WithMySQLBinlogSource(ctx, checkpoint.Source)
	if c.watermark != nil {
		mysqlDB, ok := db.(*storage.MySQLAdapter)
		if !ok {
			return haCP, fmt.Errorf("%w: native MySQL binlog is required", errBinlogWatermark)
		}
		err = c.watermark.advance(ctx, identifyWatermarkCheckpoint(version, raw), func(previous watermarkCheckpoint) error {
			matched, err := mysqlDB.CompareAndSetConfig(ctx, binlogCheckpointConfigKey, previous.Version, previous.SHA256, version, raw)
			if err != nil {
				return fmt.Errorf("%w: persist source checkpoint: %w", errBinlogWatermark, err)
			}
			if !matched {
				return fmt.Errorf("%w: source changed before checkpoint version %d", errBinlogWatermarkMismatch, version)
			}
			return nil
		})
		return haCP, err
	}
	if haCP.Version > 0 {
		if !storage.HasLeaderFence(ctx) {
			return haCP, storage.ErrLeaseFenced
		}
		mysqlDB := db.(*storage.MySQLAdapter)
		matched, err := mysqlDB.CompareAndSetConfig(ctx, binlogCheckpointConfigKey, haCP.Version, haCP.SHA256, version, raw)
		if err != nil {
			return haCP, err
		}
		if !matched {
			return haCP, fmt.Errorf("%w: shared HA checkpoint changed before version %d", errBinlogCheckpoint, version)
		}
		return identifyWatermarkCheckpoint(version, raw), nil
	}
	return haCP, storage.RetryTransient(ctx, 3, func() error {
		return db.SaveConfig(ctx, binlogCheckpointConfigKey, version, raw)
	})
}

type binlogQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// sampleBinlogCatalog holds MySQL metadata locks on the watched tables while
// reading the live binlog position. The returned column order is valid there.
func sampleBinlogCatalog(ctx context.Context, db *sql.Conn, info storage.MySQLServerInfo, rules map[string]*rules.SyncRule) (mysql.Position, map[string][]string, error) {
	pos, cols, _, err := sampleBinlogCatalogWithVirtuals(ctx, db, info, rules)
	return pos, cols, err
}

func sampleBinlogCatalogWithVirtuals(ctx context.Context, db *sql.Conn, info storage.MySQLServerInfo, rules map[string]*rules.SyncRule) (mysql.Position, map[string][]string, map[string][]int, error) {
	pos, cols, virtuals, _, err := sampleBinlogCatalogFull(ctx, db, info, rules)
	return pos, cols, virtuals, err
}

func sampleBinlogCatalogFull(ctx context.Context, db *sql.Conn, info storage.MySQLServerInfo, rules map[string]*rules.SyncRule) (mysql.Position, map[string][]string, map[string][]int, map[string]map[int]binlogColMeta, error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return mysql.Position{}, nil, nil, nil, err
	}
	defer tx.Rollback()
	keys := slices.Sorted(maps.Keys(rules))
	columns := make(map[string][]string, len(keys))
	virtualCols := make(map[string][]int)
	colMeta := make(map[string]map[int]binlogColMeta)
	for _, key := range keys {
		table := rules[key].TableName
		if err := storage.ValidateIdentifier(table); err != nil {
			return mysql.Position{}, nil, nil, nil, err
		}
		rows, err := tx.QueryContext(ctx, "SELECT * FROM `"+table+"` LIMIT 0")
		if err != nil {
			var myErr *mysqldriver.MySQLError
			if errors.As(err, &myErr) && myErr.Number == 1146 {
				continue // this rule's table has not been created yet
			}
			return mysql.Position{}, nil, nil, nil, err
		}
		cols, err := rows.Columns()
		closeErr := rows.Close()
		if err := errors.Join(err, closeErr); err != nil {
			return mysql.Position{}, nil, nil, nil, err
		}
		columns[key] = cols
		// Capture 0-based VIRTUAL GENERATED indexes AND ENUM/SET/UNSIGNED column metadata in a single catalog query.
		vRows, vErr := tx.QueryContext(ctx, `
			SELECT ORDINAL_POSITION - 1, COALESCE(EXTRA, ''), COALESCE(COLUMN_TYPE, '')
			FROM information_schema.COLUMNS
			WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?
			ORDER BY ORDINAL_POSITION`, table)
		if vErr != nil {
			return mysql.Position{}, nil, nil, nil, fmt.Errorf("sample column metadata for %s: %w", table, vErr)
		}
		var vIdxs []int
		var tblMeta map[int]binlogColMeta
		for vRows.Next() {
			var idx int
			var extra, cType string
			if sErr := vRows.Scan(&idx, &extra, &cType); sErr != nil {
				_ = vRows.Close()
				return mysql.Position{}, nil, nil, nil, fmt.Errorf("scan column metadata for %s: %w", table, sErr)
			}
			if idx < 0 {
				continue
			}
			if strings.Contains(strings.ToUpper(extra), "VIRTUAL") {
				vIdxs = append(vIdxs, idx)
			}
			if cm, ok := parseMySQLColumnTypeMeta(cType); ok {
				if tblMeta == nil {
					tblMeta = make(map[int]binlogColMeta)
				}
				tblMeta[idx] = cm
			}
		}
		if rErr := errors.Join(vRows.Err(), vRows.Close()); rErr != nil {
			return mysql.Position{}, nil, nil, nil, fmt.Errorf("iterate column metadata for %s: %w", table, rErr)
		}
		if len(vIdxs) > 0 {
			virtualCols[key] = vIdxs
		}
		if len(tblMeta) > 0 {
			colMeta[key] = tblMeta
		}
	}
	pos, err := queryCurrentBinlogPosition(ctx, tx, info)
	return pos, columns, virtualCols, colMeta, err
}

func queryCurrentBinlogPosition(ctx context.Context, db binlogQueryer, info storage.MySQLServerInfo) (mysql.Position, error) {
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
	conn, err := db.DB().Conn(ctx)
	if err != nil {
		return "", err
	}
	defer conn.Close()
	actual, err := storage.ReadMySQLBinlogSource(ctx, conn)
	if err != nil {
		return "", err
	}
	_, raw, found, err := db.LoadConfigFromConn(ctx, conn, binlogCheckpointConfigKey)
	if err != nil {
		return "", err
	}
	var checkpoint binlogCheckpoint
	if !found || json.Unmarshal(raw, &checkpoint) != nil || checkpoint.Source == "" || checkpoint.File == "" || checkpoint.Pos < 4 {
		return "", fmt.Errorf("%w: recovery needs a valid checkpoint with a source identity", errBinlogCheckpoint)
	}
	if checkpoint.Source != actual {
		return "", &storage.BinlogSourceMismatch{Expected: checkpoint.Source, Actual: actual}
	}
	pos, err := queryCurrentBinlogPosition(ctx, conn, db.ServerInfo())
	if err != nil {
		return "", err
	}
	return pos.String(), nil
}

func scanBinlogStatusQuery(ctx context.Context, db binlogQueryer, query string) (mysql.Position, error) {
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

func binlogFileSize(ctx context.Context, db binlogQueryer, targetFile string) (uint64, bool, error) {
	rows, err := db.QueryContext(ctx, `SHOW BINARY LOGS`)
	if err != nil {
		return 0, false, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return 0, false, err
	}
	if len(cols) < 2 {
		return 0, false, fmt.Errorf("SHOW BINARY LOGS did not include file sizes")
	}
	var name string
	var size uint64
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	ptrs[0], ptrs[1] = &name, &size
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return 0, false, err
		}
		if name == targetFile {
			return size, true, nil
		}
	}
	return 0, false, rows.Err()
}

func (c *MySQLBinlogCapture) readLoop(ctx context.Context, db *storage.MySQLAdapter, stream *binlogStream, cfg replication.BinlogSyncerConfig, source string, resumePos mysql.Position, resumeAnchor *binlogAnchor, resumeGTIDs *string, proc *binlogTxProcessor, doneCh chan struct{}) {
	defer close(doneCh)
	defer func() {
		if stream != nil {
			stream.close()
		}
		if rec := recover(); rec != nil {
			c.failStream(doneCh, fmt.Errorf("binlog reader panic: %v", rec))
		}
	}()
	resumeColumns, resumeVirtualCols, resumeColMeta := proc.columns, proc.virtualCols, proc.colMeta
	liveCatalog, liveVirtualCols, liveColMeta := proc.liveCatalog, proc.liveVirtualCols, proc.liveColMeta
	var lastErrLog time.Time
	awaitingStream := resumeAnchor == nil
	var anchorBuilder binlogAnchorBuilder
	var gtidProgress mysqlBinlogGTIDs
	gtidProgress.reset(stream.mysqlGTID, resumePos, resumeGTIDs)
	for {
		ev, err := stream.streamer.GetEvent(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			stream.close()
			if fatalBinlogStreamError(err) {
				c.failStream(doneCh, err)
				return
			}
			c.mu.Lock()
			if c.doneCh == doneCh {
				c.setReadiness(false, "reconnecting", BinlogReconnectingCode, err)
				// If an idle checkpoint was durably persisted ahead of resumePos while buffer was empty,
				// adopt that persisted coordinate/anchor for reconnect (never advance to unpersisted quiet events).
				if len(c.buffer) == 0 && c.lastSavedPos.Compare(resumePos) > 0 {
					resumePos = c.lastSavedPos
					resumeColumns = c.lastSavedCols
					resumeVirtualCols = c.lastSavedVirtualCols
					resumeColMeta = c.lastSavedColMeta
					resumeAnchor = c.lastSavedAnchor
					resumeGTIDs = c.lastSavedGTIDs
				}
			}
			c.mu.Unlock()
			awaitingStream = true
			stream, err = retryBinlogStream(ctx, cfg, source, resumePos, resumeAnchor)
			if err != nil {
				if ctx.Err() == nil {
					c.failStream(doneCh, err)
				}
				return
			}
			if proc.gtidKeysAfter != nil && !stream.mysqlGTID {
				c.failStream(doneCh, fmt.Errorf("%w: the replication connection requires GTID_MODE=ON", errBinlogGTIDKey))
				return
			}
			if c.watermark != nil {
				// Serialize reconnect watermark inspection against Ack/persistIdleCheckpoint via ackMu
				// (NOT c.mu) to prevent TOCTOU false watermark mismatch without blocking Poll/BufferLen.
				c.ackMu.Lock()
				checkCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
				err = storage.RetryTransient(checkCtx, 3, func() error {
					return c.checkWatermarkAfterReconnect(checkCtx, db, source)
				})
				cancel()
				c.ackMu.Unlock()
				if err != nil {
					if ctx.Err() == nil {
						c.failStream(doneCh, err)
					}
					return
				}
			}
			// Replay only the unbuffered part of the stream. Its unfinished
			// transaction and any later column changes were local to the lost connection.
			proc.resetTx()
			anchorBuilder.reset()
			gtidProgress.reset(stream.mysqlGTID, resumePos, resumeGTIDs)
			proc.currentFile, proc.lastPos, proc.columns, proc.virtualCols, proc.colMeta = resumePos.Name, resumePos.Pos, resumeColumns, resumeVirtualCols, resumeColMeta
			if cfg.FillZeroLogPos {
				proc.legacyMariaDBKeyPos = resumePos.Pos
			}
			proc.liveCatalog, proc.liveVirtualCols, proc.liveColMeta = nil, nil, nil
			if resumePos.Compare(proc.livePos) < 0 {
				proc.liveCatalog, proc.liveVirtualCols, proc.liveColMeta = liveCatalog, liveVirtualCols, liveColMeta
			}
			if resumeAnchor != nil {
				c.mu.Lock()
				if c.doneCh == doneCh && c.running {
					c.setReadiness(true, "streaming", "", nil)
				}
				c.mu.Unlock()
				awaitingStream = false
			}
			continue
		}

		// Decode event OUTSIDE c.mu so column lookups against information_schema never block Poll/Ack/Close!
		c.mu.Lock()
		running := c.running && c.doneCh == doneCh
		c.mu.Unlock()
		if !running || ctx.Err() != nil {
			return
		}
		var (
			committed []model.RawChange
			pos       mysql.Position
		)
		if proc != nil {
			wasInTx := proc.inTx
			var handleErr error
			backoff := 200 * time.Millisecond
			missingRetries := 0
			for {
				committed, pos, handleErr = proc.HandleEventErr(ev)
				if errors.Is(handleErr, errBinlogGTIDKey) {
					c.failStream(doneCh, handleErr)
					return
				}
				if handleErr == nil || errors.Is(handleErr, errBinlogColumnOrder) {
					c.mu.Lock()
					if c.processor == proc && c.running {
						c.decodeErr = handleErr
						if handleErr != nil {
							c.setBlocked(handleErr)
							awaitingStream = true
						}
					}
					c.mu.Unlock()
				}
				if handleErr == nil {
					break
				}
				if errors.Is(handleErr, errBinlogTableMetadataMissing) {
					missingRetries++
					if missingRetries >= 3 {
						if proc.gtidKeysAfter != nil {
							c.failStream(doneCh, fmt.Errorf("%w: %w", errBinlogGTIDKey, handleErr))
							return
						}
						log.Printf("[TreeSync BinlogCDC] WARN: skipping dropped/missing table metadata after %d retries (%v)", missingRetries, handleErr)
						// Re-run with skipMissingTable=true so sibling healthy tables inside a compressed
						// TransactionPayloadEvent are preserved rather than rolled back together!
						committed, pos, _ = proc.handleEventInternal(ev, true)
						gtidProgress.forget()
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
			anchorBuilder.observe(ev, wasInTx, proc.inTx)
		}
		gtidProgress.observe(ev)
		if awaitingStream {
			c.mu.Lock()
			if c.doneCh == doneCh {
				c.setReadiness(true, "streaming", "", nil)
			}
			c.mu.Unlock()
			awaitingStream = false
		}
		if len(committed) == 0 {
			// Record verified quiet/replay/unmatched transaction coordinates as an idle-checkpoint candidate
			// ONLY on genuine commit boundaries (mysqlBinlogCommit) so offline StageMySQLHandoff /
			// findHandoffPosition always finds a matching commit GTID snapshot (never anchoring on ROLLBACK!).
			if proc != nil && !proc.inTx && mysqlBinlogCommit(ev) && pos.Name != "" && pos.Pos >= 4 {
				quietAnchor := anchorBuilder.anchor(pos)
				if quietAnchor != nil {
					quietGTIDs := gtidProgress.snapshot(ev, quietAnchor)
					c.mu.Lock()
					if c.running && c.doneCh == doneCh && len(c.buffer) == 0 &&
						pos.Compare(c.lastSavedPos) > 0 &&
						(!stream.mysqlGTID || quietGTIDs != nil) {
						c.idlePos = pos
						c.idleColumns = proc.columns
						c.idleVirtualCols = proc.virtualCols
						c.idleColMeta = proc.colMeta
						c.idleAnchor = quietAnchor
						c.idleGTIDs = quietGTIDs
					}
					c.mu.Unlock()
				}
			}
			continue
		}
		anchor := anchorBuilder.anchor(pos)
		if resumeAnchor != nil && anchor == nil {
			c.failStream(doneCh, fmt.Errorf("%w: missing transaction anchor at %s", errBinlogCheckpoint, pos))
			return
		}
		gtids := gtidProgress.snapshot(ev, anchor)
		stableKey := committed[0].GTIDEventKey
		if stableKey != proc.gtidKeysAfter.before(pos) || stableKey && gtids == nil {
			c.failStream(doneCh, fmt.Errorf("%w: missing GTID proof for transaction at %s", errBinlogGTIDKey, pos))
			return
		}

		c.mu.Lock()
		// Bounded backpressure: pause reading from MySQL TCP stream if buffer hits high-water mark,
		// preventing OOM while preserving zero-loss delivery via TCP flow control.
		for c.maxBuffer > 0 && len(c.buffer) >= c.maxBuffer && c.running && c.doneCh == doneCh && ctx.Err() == nil {
			c.spaceCond.Wait()
		}
		if !c.running || c.doneCh != doneCh || ctx.Err() != nil {
			c.mu.Unlock()
			return
		}
		for i, rc := range committed {
			c.nextID++
			rc.RawID = c.nextID
			if rc.CapturedAt.IsZero() {
				rc.CapturedAt = time.Now()
			}
			change := bufferedBinlogChange{
				change:      rc,
				pos:         pos,
				columns:     proc.columns,
				virtualCols: proc.virtualCols,
				colMeta:     proc.colMeta,
				hasMoreInTx: i < len(committed)-1,
			}
			if !change.hasMoreInTx {
				change.anchor = anchor
				change.mysqlGTIDs = gtids
			}
			c.buffer = append(c.buffer, change)
		}
		// Clear pending idle position once newer committed events are buffered so Poll() can never
		// persist an older idle coordinate out of order.
		c.idlePos, c.idleColumns, c.idleVirtualCols, c.idleColMeta, c.idleAnchor, c.idleGTIDs = mysql.Position{}, nil, nil, nil, nil, nil
		resumePos, resumeColumns, resumeVirtualCols, resumeColMeta, resumeAnchor, resumeGTIDs = pos, proc.columns, proc.virtualCols, proc.colMeta, anchor, gtids
		c.mu.Unlock()
	}
}

func (c *MySQLBinlogCapture) failStream(doneCh chan struct{}, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.doneCh == doneCh {
		c.running = false
		c.streamErr = fmt.Errorf("binlog stream stopped at saved checkpoint %s: %w", c.lastSavedPos.String(), err)
		c.setBlocked(c.streamErr)
		c.spaceCond.Broadcast()
		log.Printf("[TreeSync BinlogCDC] %v", c.streamErr)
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
	if c.haCheckpoint.Version > 0 && !storage.HasLeaderFence(ctx) {
		c.mu.Unlock()
		return nil, storage.ErrLeaseFenced
	}
	if err := c.captureUnavailable(); err != nil && (c.streamErr != nil || !c.useBinlog || len(c.buffer) == 0) {
		c.mu.Unlock()
		return nil, err
	}
	useBinlog := c.useBinlog
	if useBinlog {
		n := len(c.buffer)
		if n == 0 && c.decodeErr != nil {
			err := c.decodeErr
			c.mu.Unlock()
			return nil, err
		}
		if limit > 0 && n > limit {
			n = limit
		}
		out := make([]model.RawChange, n)
		for i := 0; i < n; i++ {
			out[i] = c.buffer[i].change
		}
		var (
			needIdleSave bool
			idlePos      mysql.Position
			idleCols     map[string][]string
			idleVirtuals map[string][]int
			idleMeta     map[string]map[int]binlogColMeta
			idleAnchor   *binlogAnchor
			idleGTIDs    *string
		)
		if n == 0 && db != nil && c.idlePos.Name != "" && c.idlePos.Pos >= 4 && c.idlePos.Compare(c.lastSavedPos) > 0 {
			if time.Since(c.lastSavedAt) >= 30*time.Second {
				needIdleSave = true
				idlePos, idleCols, idleVirtuals, idleMeta, idleAnchor, idleGTIDs = c.idlePos, c.idleColumns, c.idleVirtualCols, c.idleColMeta, c.idleAnchor, c.idleGTIDs
			}
		}
		c.mu.Unlock()
		if needIdleSave {
			c.persistIdleCheckpoint(ctx, db, idlePos, idleCols, idleVirtuals, idleMeta, idleAnchor, idleGTIDs)
		}
		return out, nil
	}
	c.mu.Unlock()
	return c.fallback.Poll(ctx, db, limit)
}

func (c *MySQLBinlogCapture) persistIdleCheckpoint(ctx context.Context, db storage.DBAdapter, pos mysql.Position, cols map[string][]string, virtuals map[string][]int, colMeta map[string]map[int]binlogColMeta, anchor *binlogAnchor, gtids *string) {
	c.ackMu.Lock()
	defer c.ackMu.Unlock()
	c.mu.Lock()
	if !c.useBinlog || c.standby || c.streamErr != nil || len(c.buffer) > 0 || c.idlePos != pos || pos.Compare(c.lastSavedPos) <= 0 {
		c.mu.Unlock()
		return
	}
	gen := c.streamGen
	nextVersion := c.checkpointV + 1
	haCP := c.haCheckpoint
	cp := binlogCheckpoint{
		File: pos.Name, Pos: pos.Pos, Source: c.sourceID, Columns: cols,
		VirtualCols: virtuals, ColMeta: colMeta, Anchor: anchor,
		MySQLGTIDs: gtids, GTIDKeysAfter: c.gtidKeysAfter,
	}
	c.mu.Unlock()

	updatedHA, err := c.saveBinlogCheckpoint(ctx, db, nextVersion, cp, haCP)
	if err != nil {
		// Mirror Ack() fail-closed handling when Recovery Watermark or shared HA CAS checkpoint fails
		// so watermark.Pending cannot stay wedged while reporting Ready=true; otherwise back off 30s.
		c.mu.Lock()
		if c.useBinlog && c.streamGen == gen {
			if c.watermark != nil || haCP.Version > 0 {
				cancel := c.stopCancel
				c.streamErr = err
				c.running = false
				c.setBlocked(err)
				c.spaceCond.Broadcast()
				c.mu.Unlock()
				if cancel != nil {
					cancel()
				}
				return
			}
			c.lastSavedAt = time.Now()
		}
		c.mu.Unlock()
		return
	}
	c.mu.Lock()
	if c.useBinlog && c.streamGen == gen && c.checkpointV+1 == nextVersion {
		c.checkpointV = nextVersion
		c.haCheckpoint = updatedHA
		c.lastSavedPos = pos
		c.lastSavedCols = cols
		c.lastSavedVirtualCols = virtuals
		c.lastSavedColMeta = colMeta
		c.lastSavedAnchor = anchor
		c.lastSavedGTIDs = gtids
		c.lastSavedAt = time.Now()
		if c.idlePos == pos {
			c.idlePos, c.idleColumns, c.idleVirtualCols, c.idleColMeta, c.idleAnchor, c.idleGTIDs = mysql.Position{}, nil, nil, nil, nil, nil
		}
	}
	c.mu.Unlock()
}

// SourceWriteContext binds the outbox transaction to the stream's physical source.
func (c *MySQLBinlogCapture) SourceWriteContext(ctx context.Context) context.Context {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.useBinlog {
		return storage.WithMySQLBinlogSource(ctx, c.sourceID)
	}
	return ctx
}

func (c *MySQLBinlogCapture) Ack(ctx context.Context, db storage.DBAdapter, upToID int64) error {
	c.ackMu.Lock()
	defer c.ackMu.Unlock()

	c.mu.Lock()
	if c.standby {
		c.mu.Unlock()
		return nil
	}
	if c.useBinlog {
		if c.haCheckpoint.Version > 0 && !storage.HasLeaderFence(ctx) {
			c.mu.Unlock()
			return storage.ErrLeaseFenced
		}
		if c.streamErr != nil {
			err := c.streamErr
			c.mu.Unlock()
			return err
		}
		var ackedPos mysql.Position
		var ackedColumns map[string][]string
		var ackedVirtualCols map[string][]int
		var ackedColMeta map[string]map[int]binlogColMeta
		var ackedAnchor *binlogAnchor
		var ackedGTIDs *string
		idx := 0
		for idx < len(c.buffer) && c.buffer[idx].change.RawID <= upToID {
			// CRITICAL ZERO-LOSS GUARD: ONLY advance persisted binlog checkpoint when the FINAL
			// row of a transaction (!hasMoreInTx) has been acknowledged! Otherwise a partial
			// Poll/Ack of a multi-row transaction would persist XIDEvent pos early and lose tail rows on crash.
			if !c.buffer[idx].hasMoreInTx && c.buffer[idx].pos.Name != "" && c.buffer[idx].pos.Pos > 0 {
				ackedPos = c.buffer[idx].pos
				ackedColumns = c.buffer[idx].columns
				ackedVirtualCols = c.buffer[idx].virtualCols
				ackedColMeta = c.buffer[idx].colMeta
				ackedAnchor = c.buffer[idx].anchor
				ackedGTIDs = c.buffer[idx].mysqlGTIDs
			}
			idx++
		}
		gen := c.streamGen
		needSave := ackedPos.Name != "" && ackedPos.Pos > 0 && ackedPos != c.lastSavedPos && db != nil
		nextVersion := c.checkpointV + 1
		haCP := c.haCheckpoint
		cp := binlogCheckpoint{
			File: ackedPos.Name, Pos: ackedPos.Pos, Source: c.sourceID, Columns: ackedColumns,
			VirtualCols: ackedVirtualCols, ColMeta: ackedColMeta, Anchor: ackedAnchor,
			MySQLGTIDs: ackedGTIDs, GTIDKeysAfter: c.gtidKeysAfter,
		}
		c.mu.Unlock()

		// Persist binlog_checkpoint OUTSIDE c.mu so slow DB I/O never stalls readLoop/Poll/BufferLen!
		updatedHA := haCP
		if needSave {
			var saveErr error
			updatedHA, saveErr = c.saveBinlogCheckpoint(ctx, db, nextVersion, cp, haCP)
			if saveErr != nil {
				c.mu.Lock()
				if c.streamGen == gen && (c.watermark != nil || c.haCheckpoint.Version > 0) {
					c.streamErr = saveErr
					c.running = false
					c.setBlocked(saveErr)
					if c.stopCancel != nil {
						c.stopCancel()
					}
					c.spaceCond.Broadcast()
				}
				c.mu.Unlock()
				return fmt.Errorf("persist binlog checkpoint %s: %w", ackedPos.String(), saveErr)
			}
		}

		c.mu.Lock()
		defer c.mu.Unlock()
		if c.streamGen != gen {
			// Stream was stopped or restarted while we were persisting the checkpoint; do NOT mutate
			// the newer generation's checkpointV, lastSavedPos, or buffer!
			return nil
		}
		if needSave && c.checkpointV+1 == nextVersion {
			c.checkpointV, c.haCheckpoint, c.lastSavedPos, c.lastSavedAt = nextVersion, updatedHA, ackedPos, time.Now()
			c.lastSavedCols, c.lastSavedVirtualCols, c.lastSavedColMeta = ackedColumns, ackedVirtualCols, ackedColMeta
			c.lastSavedAnchor, c.lastSavedGTIDs = ackedAnchor, ackedGTIDs
			if c.idlePos.Name != "" && c.idlePos.Compare(ackedPos) <= 0 {
				c.idlePos, c.idleColumns, c.idleVirtualCols, c.idleColMeta, c.idleAnchor, c.idleGTIDs = mysql.Position{}, nil, nil, nil, nil, nil
			}
		}
		// Recompute prefix length safely in case stopStream cleared c.buffer concurrently.
		dropN := 0
		for dropN < len(c.buffer) && c.buffer[dropN].change.RawID <= upToID {
			dropN++
		}
		clear(c.buffer[:dropN])
		remaining := len(c.buffer) - dropN
		if remaining == 0 {
			if cap(c.buffer) > 4096 {
				c.buffer = nil
			} else {
				c.buffer = c.buffer[:0]
			}
		} else if dropN > 0 {
			// Compact remaining elements to head of slice so backing array never drifts unboundedly.
			copy(c.buffer, c.buffer[dropN:])
			for i := remaining; i < len(c.buffer); i++ {
				c.buffer[i] = bufferedBinlogChange{}
			}
			c.buffer = c.buffer[:remaining]
		}
		if dropN > 0 && c.spaceCond != nil {
			c.spaceCond.Broadcast()
		}
		return nil
	}
	c.mu.Unlock()
	return c.fallback.Ack(ctx, db, upToID)
}

// Close stops the background MySQL binlog syncer cleanly if active.
func (c *MySQLBinlogCapture) Close() error {
	return c.stopStream(false, true)
}

func (c *MySQLBinlogCapture) stopStream(enterStandby, clearBuffer bool) error {
	c.mu.Lock()
	c.streamGen++
	cancel := c.stopCancel
	doneCh := c.doneCh
	c.running = false
	if enterStandby {
		c.standby = true
		c.setReadiness(false, "standby", "", nil)
	} else {
		c.setReadiness(false, "stopped", "", nil)
	}
	if clearBuffer {
		c.buffer = nil
		c.lastSavedPos = mysql.Position{}
		c.lastSavedCols, c.lastSavedVirtualCols, c.lastSavedColMeta = nil, nil, nil
		c.lastSavedAnchor, c.lastSavedGTIDs = nil, nil
		c.lastSavedAt = time.Time{}
		c.idlePos, c.idleColumns, c.idleVirtualCols, c.idleColMeta, c.idleAnchor, c.idleGTIDs = mysql.Position{}, nil, nil, nil, nil, nil
		c.checkpointV = 0
		c.haCheckpoint = watermarkCheckpoint{}
		c.streamErr = nil
	}
	c.stopCancel = nil
	c.doneCh = nil
	if c.spaceCond != nil {
		c.spaceCond.Broadcast()
	}
	c.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if doneCh != nil {
		select {
		case <-doneCh:
		case <-time.After(3 * time.Second):
		}
	}
	return nil
}
