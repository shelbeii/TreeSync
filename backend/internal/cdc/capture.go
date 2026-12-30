package cdc

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

// CapturePlugin is the pluggable Change Data Capture interface.
// Built-in implementations:
//   - trigger_outbox (default, transactional, MySQL / MariaDB / PostgreSQL / SQLite)
//   - mysql_binlog   (native MySQL/MariaDB ROW binlog streaming with _sync_tx_marker loop filter)
//   - watermark_poll (zero-DDL polling fallback)
//
// Plugins holding background streams (such as MySQLBinlogCapture) may additionally implement io.Closer.
type CapturePlugin interface {
	Mode() topology.CaptureMode
	Configure(ctx context.Context, db storage.DBAdapter, activeRules []*rules.SyncRule) error
	Poll(ctx context.Context, db storage.DBAdapter, limit int) ([]model.RawChange, error)
	Ack(ctx context.Context, db storage.DBAdapter, upToID int64) error
}

// PendingTriggerHealer is optionally implemented by capture plugins (e.g., TriggerOutboxCapture)
// that defer trigger installation for configured tables absent from the local DB during Configure().
// When those tables are created later (e.g., manually via SQL), EnsurePendingTables auto-installs triggers.
type PendingTriggerHealer interface {
	HasPendingTables() bool
	EnsurePendingTables(ctx context.Context, db storage.DBAdapter) ([]string, error)
}

// HACaptureController is optionally implemented by streaming capture plugins (e.g., MySQLBinlogCapture)
// to support Active-Standby HA gating: a warm standby must not open a binlog stream or buffer stale T0 events,
// and on leadership transitions must discard stale buffered state and resume from the latest persisted checkpoint.
type HACaptureController interface {
	SetStandby(standby bool)
	PauseForStandby() error
	ResumeAsLeader(ctx context.Context, db storage.DBAdapter, activeRules []*rules.SyncRule) error
}

// Factory constructs a CapturePlugin instance.
type Factory func() CapturePlugin

var (
	regMu    sync.RWMutex
	registry = map[topology.CaptureMode]Factory{}
)

func init() {
	Register(topology.CaptureTriggerOutbox, func() CapturePlugin { return NewTriggerOutboxCapture() })
	Register(topology.CaptureWatermarkPoll, func() CapturePlugin { return NewWatermarkPollCapture("updated_at") })
	Register(topology.CaptureMySQLBinlog, func() CapturePlugin { return NewMySQLBinlogCapture() })
}

// Register adds a custom CapturePlugin factory for high extensibility.
func Register(mode topology.CaptureMode, fn Factory) {
	regMu.Lock()
	defer regMu.Unlock()
	registry[mode] = fn
}

// Create instantiates a CapturePlugin by mode, defaulting to TriggerOutboxCapture.
func Create(mode topology.CaptureMode) CapturePlugin {
	regMu.RLock()
	defer regMu.RUnlock()
	if fn, ok := registry[mode]; ok {
		return fn()
	}
	return NewTriggerOutboxCapture()
}

// --- 1. TriggerOutboxCapture (Default Production & Embedded Plugin) ---

type TriggerOutboxCapture struct {
	mu              sync.Mutex
	installedTables map[string]bool
	pendingTables   map[string]*rules.SyncRule // enabled rule tables absent from DB at Configure() time
	pkColsByTable   map[string][]string        // tableName (lowercased) -> ordered PK columns for composite PK canonicalization
	hasPending      atomic.Bool                // lock-free O(1) indicator so steady state has zero overhead
	lastRawID       int64
}

var _ PendingTriggerHealer = (*TriggerOutboxCapture)(nil)

func NewTriggerOutboxCapture() *TriggerOutboxCapture {
	return &TriggerOutboxCapture{
		installedTables: make(map[string]bool),
		pendingTables:   make(map[string]*rules.SyncRule),
		pkColsByTable:   make(map[string][]string),
	}
}

func (c *TriggerOutboxCapture) Mode() topology.CaptureMode {
	return topology.CaptureTriggerOutbox
}

func (c *TriggerOutboxCapture) HasPendingTables() bool {
	return c.hasPending.Load()
}

func (c *TriggerOutboxCapture) Configure(ctx context.Context, db storage.DBAdapter, activeRules []*rules.SyncRule) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	wanted := make(map[string]*rules.SyncRule)
	pkColsMap := make(map[string][]string, len(activeRules))
	for _, r := range activeRules {
		if r != nil && r.Enabled {
			wanted[r.TableName] = r.DeepCopy()
			if cols := r.PrimaryKeyColumns(); len(cols) > 1 {
				pkColsMap[r.TableName] = cols
			}
		}
	}
	c.pkColsByTable = pkColsMap

	var firstErr error
	// Drop triggers for tables this capture previously installed that are no longer enabled.
	// Deliberately do NOT sweep unknown pre-existing triggers from DB catalog so unrelated tables
	// avoid unexpected DDL metadata locks and orphan-trigger discard telemetry (TS-DOC-17) remains intact.
	for tbl := range c.installedTables {
		if _, ok := wanted[tbl]; !ok {
			if err := db.DropTriggers(ctx, tbl); err != nil {
				if firstErr == nil {
					firstErr = fmt.Errorf("drop triggers for %s: %w", tbl, err)
				}
				continue
			}
			delete(c.installedTables, tbl)
		}
	}

	// Ensure triggers for all enabled tables that currently exist in this DB;
	// track absent tables in pendingTables so late manual CREATE TABLE self-heals automatically.
	existingTables, err := db.ListTables(ctx)
	if err != nil {
		return err
	}
	tableSet := make(map[string]bool, len(existingTables))
	for _, t := range existingTables {
		tableSet[t] = true
	}

	wantedNames := make([]string, 0, len(wanted))
	for tbl := range wanted {
		wantedNames = append(wantedNames, tbl)
	}
	sort.Strings(wantedNames)

	nextPending := make(map[string]*rules.SyncRule)
	for _, tbl := range wantedNames {
		r := wanted[tbl]
		if !tableSet[tbl] {
			delete(c.installedTables, tbl)
			nextPending[tbl] = r
			continue
		}
		if err := db.EnsureTriggers(ctx, r); err != nil {
			// Keep failed table (and any remaining tables that fail) in pendingTables so EnsurePendingTables
			// or the next Configure() cleanly recovers after a mid-way failure!
			nextPending[tbl] = r
			if firstErr == nil {
				firstErr = fmt.Errorf("configure triggers for %s: %w", tbl, err)
			}
			continue
		}
		c.installedTables[tbl] = true
	}
	c.pendingTables = nextPending
	c.hasPending.Store(len(nextPending) > 0)
	return firstErr
}

// EnsurePendingTables checks whether any deferred rule tables have since been created in the local DB,
// automatically installs their CDC triggers, and removes healed tables from the pending set.
func (c *TriggerOutboxCapture) EnsurePendingTables(ctx context.Context, db storage.DBAdapter) ([]string, error) {
	if !c.hasPending.Load() {
		return nil, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.pendingTables) == 0 {
		c.hasPending.Store(false)
		return nil, nil
	}

	existingTables, err := db.ListTables(ctx)
	if err != nil {
		return nil, err
	}
	tableSet := make(map[string]bool, len(existingTables))
	for _, t := range existingTables {
		tableSet[t] = true
	}

	var healed []string
	var firstErr error
	for tbl, r := range c.pendingTables {
		if !tableSet[tbl] {
			continue
		}
		if err := db.EnsureTriggers(ctx, r); err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("auto-install triggers for late-created table %s: %w", tbl, err)
			}
			continue
		}
		c.installedTables[tbl] = true
		delete(c.pendingTables, tbl)
		healed = append(healed, tbl)
	}
	c.hasPending.Store(len(c.pendingTables) > 0)
	sort.Strings(healed)
	return healed, firstErr
}

func (c *TriggerOutboxCapture) Poll(ctx context.Context, db storage.DBAdapter, limit int) ([]model.RawChange, error) {
	// Always query from raw_id > 0 because consumed raw rows are deleted by exact raw_id IN (...).
	// Using a monotonic in-memory lastRawID cursor would permanently skip lower raw_ids from
	// concurrent MVCC transactions that allocated raw_id earlier but committed slightly later!
	changes, err := db.FetchRawChanges(ctx, 0, limit)
	if err != nil || len(changes) == 0 {
		return changes, err
	}
	c.mu.Lock()
	pkMap := c.pkColsByTable
	c.mu.Unlock()
	if len(pkMap) == 0 {
		return changes, nil
	}
	// Re-canonicalize composite PK values from AfterData/BeforeData using storage.EncodePKValues
	// so composite PKs containing '|' or 'ts2:' never collide with SQL CONCAT_WS('|', ...) triggers!
	for i := range changes {
		pkCols := pkMap[changes[i].TableName]
		if len(pkCols) <= 1 {
			continue
		}
		srcRow := changes[i].AfterData
		if changes[i].Op == model.OpDelete || len(srcRow) == 0 {
			srcRow = changes[i].BeforeData
		}
		if len(srcRow) == 0 {
			continue
		}
		allPresent := true
		for _, col := range pkCols {
			if _, ok := storage.LookupRowField(srcRow, col); !ok {
				allPresent = false
				break
			}
		}
		if allPresent {
			changes[i].PKValue = extractBinlogPK(srcRow, pkCols)
		}
	}
	return changes, nil
}

func (c *TriggerOutboxCapture) Ack(ctx context.Context, db storage.DBAdapter, upToID int64) error {
	if upToID <= 0 {
		return nil
	}
	if err := db.DeleteRawChangesUpTo(ctx, upToID); err != nil {
		return err
	}
	c.mu.Lock()
	if upToID > c.lastRawID {
		c.lastRawID = upToID
	}
	c.mu.Unlock()
	return nil
}

// --- 2. WatermarkPollCapture (Zero-DDL Legacy DB Fallback Plugin) ---

const (
	watermarkCheckpointKey = "watermark_poll_checkpoint"
	watermarkPendingKey    = "watermark_poll_pending"
)

type watermarkPendingEntry struct {
	RawID      int64
	TableName  string
	PKValue    string
	Watermark  string
	CursorNext string // keyset cursor position after this row (or "" if wrapped to table end)
	Change     model.RawChange
}

type watermarkPendingBatch struct {
	Entries     []watermarkPendingEntry `json:"entries"`
	CursorAfter map[string]string       `json:"cursor_after"`
	EvictedPKs  map[string][]string     `json:"evicted_pks,omitempty"`
}

// WatermarkScanError identifies failed tables in a poll that may also have staged healthy-table rows.
type WatermarkScanError struct{ Cause error }

func (e *WatermarkScanError) Error() string { return e.Cause.Error() }
func (e *WatermarkScanError) Unwrap() error { return e.Cause }

type persistedWatermarkCheckpoint struct {
	WatermarkCol string                       `json:"watermark_col"`
	Snapshot     map[string]map[string]string `json:"snapshot"`
	ScanCursor   map[string]string            `json:"scan_cursor"`
	SeqCounter   int64                        `json:"seq_counter"`
}

type WatermarkPollCapture struct {
	mu                sync.Mutex
	watermarkCol      string
	rules             []*rules.SyncRule
	confirmedSnapshot map[string]map[string]string // table -> pk -> confirmed watermark+digest fingerprint
	confirmedCursor   map[string]string            // table -> confirmed keyset scan cursor
	confirmedVersion  int64                        // monotonic checkpoint save version
	inFlight          *watermarkPendingBatch       // unacknowledged batch awaiting Outbox commit + Ack
	sweepSeen         map[string]map[string]bool   // table -> PKs seen since cursor reset to "" (for full-sweep deleted-PK eviction)
	seqCounter        int64
	nextRule          int
	loadedFromDB      bool
	standby           bool
}

var _ HACaptureController = (*WatermarkPollCapture)(nil)

func NewWatermarkPollCapture(watermarkCol string) *WatermarkPollCapture {
	if watermarkCol == "" {
		watermarkCol = "updated_at"
	}
	return &WatermarkPollCapture{
		watermarkCol:      watermarkCol,
		confirmedSnapshot: make(map[string]map[string]string),
		confirmedCursor:   make(map[string]string),
		sweepSeen:         make(map[string]map[string]bool),
	}
}

func (c *WatermarkPollCapture) Mode() topology.CaptureMode {
	return topology.CaptureWatermarkPoll
}

func (c *WatermarkPollCapture) SetStandby(standby bool) {
	c.mu.Lock()
	c.standby = standby
	if standby {
		c.inFlight = nil
		c.sweepSeen = make(map[string]map[string]bool)
		c.loadedFromDB = false
	}
	c.mu.Unlock()
}

func (c *WatermarkPollCapture) PauseForStandby() error {
	c.SetStandby(true)
	return nil
}

func (c *WatermarkPollCapture) ResumeAsLeader(ctx context.Context, db storage.DBAdapter, activeRules []*rules.SyncRule) error {
	c.mu.Lock()
	c.standby = false
	c.inFlight = nil
	c.sweepSeen = make(map[string]map[string]bool)
	c.loadedFromDB = false
	c.mu.Unlock()
	return c.Configure(ctx, db, activeRules)
}

func (c *WatermarkPollCapture) loadCheckpointLocked(ctx context.Context, db storage.DBAdapter) error {
	if c.loadedFromDB || db == nil {
		return nil
	}
	ver, payload, found, err := db.LoadConfig(ctx, watermarkCheckpointKey)
	if err != nil {
		return fmt.Errorf("load watermark_poll checkpoint: %w", err)
	}
	cp := persistedWatermarkCheckpoint{
		Snapshot:   make(map[string]map[string]string),
		ScanCursor: make(map[string]string),
	}
	if found && len(payload) > 0 {
		if err := json.Unmarshal(payload, &cp); err != nil {
			return fmt.Errorf("decode watermark_poll checkpoint: %w", err)
		}
	}
	_, payload, found, err = db.LoadConfig(ctx, watermarkPendingKey)
	if err != nil {
		return fmt.Errorf("load watermark_poll pending batch: %w", err)
	}
	var pending watermarkPendingBatch
	if found && len(payload) > 0 {
		if err := model.DecodeJSONPreserveNumbers(payload, &pending); err != nil {
			return fmt.Errorf("decode watermark_poll pending batch: %w", err)
		}
	}
	// ACK is written first, so a surviving pending record can include already confirmed entries.
	seq := cp.SeqCounter
	firstUnacked := len(pending.Entries)
	for i, entry := range pending.Entries {
		if entry.RawID > seq {
			seq = entry.RawID
			if i < firstUnacked {
				firstUnacked = i
			}
		}
	}
	c.confirmedSnapshot = cp.Snapshot
	c.confirmedCursor = cp.ScanCursor
	c.confirmedVersion = ver
	c.seqCounter = seq
	c.inFlight = nil
	if firstUnacked < len(pending.Entries) {
		pending.Entries = pending.Entries[firstUnacked:]
		c.inFlight = &pending
	}
	c.loadedFromDB = true
	return nil
}

func (c *WatermarkPollCapture) Configure(ctx context.Context, db storage.DBAdapter, activeRules []*rules.SyncRule) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.rules = make([]*rules.SyncRule, 0, len(activeRules))
	c.nextRule = 0
	for _, r := range activeRules {
		if r != nil {
			c.rules = append(c.rules, r.DeepCopy())
		}
	}
	if db != nil && !c.standby {
		// Best-effort initial load; if DB is not initialized yet, Poll() will retry and propagate errors.
		_ = c.loadCheckpointLocked(ctx, db)
	}
	return nil
}

func resolveWatermarkColKey(sample map[string]any, col string) (string, bool) {
	if _, ok := sample[col]; ok {
		return col, true
	}
	for k := range sample {
		if strings.EqualFold(k, col) {
			return k, true
		}
	}
	return "", false
}

func resolveWatermarkPKCols(sample map[string]any, pkCols []string) []string {
	resolved := make([]string, len(pkCols))
	for i, c := range pkCols {
		if k, ok := resolveWatermarkColKey(sample, c); ok {
			resolved[i] = k
		} else {
			resolved[i] = c
		}
	}
	return resolved
}

func watermarkRowDigest(row map[string]any) string {
	keys := make([]string, 0, len(row))
	for k := range row {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	h := sha256.New()
	for _, k := range keys {
		h.Write([]byte(k))
		h.Write([]byte{0})
		h.Write([]byte(formatWatermarkValue(row[k])))
		h.Write([]byte{1})
	}
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return hex.EncodeToString(sum[:8])
}

func buildWatermarkFingerprint(wm string, row map[string]any) string {
	return wm + "\x1f" + watermarkRowDigest(row)
}

func extractWatermarkPK(row map[string]any, pkCols []string) string {
	if len(pkCols) <= 1 {
		if len(pkCols) == 0 {
			return ""
		}
		return formatExactPKVal(row[pkCols[0]])
	}
	parts := make([]string, len(pkCols))
	for i, col := range pkCols {
		parts[i] = formatExactPKVal(row[col])
	}
	return storage.EncodePKValues(parts)
}

func formatWatermarkValue(v any) string {
	if v == nil {
		return ""
	}
	if t, ok := v.(time.Time); ok {
		return t.UTC().Format(time.RFC3339Nano)
	}
	return formatExactPKVal(v)
}

func buildWatermarkSourceKey(tableName, op, pk, wm string, seq int64) string {
	sum := sha256.Sum256([]byte(tableName + "\x00" + op + "\x00" + pk + "\x00" + wm + "\x00" + strconv.FormatInt(seq, 10)))
	return "wm2:" + hex.EncodeToString(sum[:12])
}

func cloneRawChange(rc model.RawChange) model.RawChange {
	cp := rc
	if rc.BeforeData != nil {
		cp.BeforeData = make(map[string]any, len(rc.BeforeData))
		for k, v := range rc.BeforeData {
			cp.BeforeData[k] = v
		}
	}
	if rc.AfterData != nil {
		cp.AfterData = make(map[string]any, len(rc.AfterData))
		for k, v := range rc.AfterData {
			cp.AfterData[k] = v
		}
	}
	return cp
}

func (c *WatermarkPollCapture) Poll(ctx context.Context, db storage.DBAdapter, limit int) ([]model.RawChange, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.standby {
		return nil, nil
	}
	if err := c.loadCheckpointLocked(ctx, db); err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 200
	}

	// If the previously delivered batch has not been acknowledged (e.g. Outbox commit failed),
	// re-deliver the exact same unconfirmed entries with identical RawIDs & SourceEventKeys.
	if c.inFlight != nil && len(c.inFlight.Entries) > 0 {
		n := len(c.inFlight.Entries)
		if n > limit {
			n = limit
		}
		out := make([]model.RawChange, n)
		for i := 0; i < n; i++ {
			out[i] = cloneRawChange(c.inFlight.Entries[i].Change)
		}
		return out, nil
	}

	var (
		changes       []model.RawChange
		entries       []watermarkPendingEntry
		readErrors    []error
		stagedCur     = make(map[string]string, len(c.confirmedCursor))
		stagedEvicted map[string][]string
		seq           = c.seqCounter
	)
	for tbl, cur := range c.confirmedCursor {
		stagedCur[tbl] = cur
	}

	for offset := range c.rules {
		i := (c.nextRule + offset) % len(c.rules)
		r := c.rules[i]
		if r == nil || !r.Enabled {
			continue
		}
		if len(changes) >= limit {
			break
		}
		remainingBudget := limit - len(changes)
		pkCols := r.PrimaryKeyColumns()
		afterPK := stagedCur[r.TableName]
		rows, err := db.QueryRows(ctx, r.TableName, r.PrimaryKey, afterPK, remainingBudget)
		if err != nil {
			readErrors = append(readErrors, fmt.Errorf("watermark scan %s: %w", r.TableName, err))
			continue
		}
		reachedEnd := len(rows) < remainingBudget
		seen := c.confirmedSnapshot[r.TableName]
		lastScannedPK := afterPK
		if afterPK == "" {
			if c.sweepSeen == nil {
				c.sweepSeen = make(map[string]map[string]bool)
			}
			c.sweepSeen[r.TableName] = make(map[string]bool, len(rows))
		}
		sweepSet := c.sweepSeen[r.TableName]

		wmKey := c.watermarkCol
		resolvedPKCols := pkCols
		if len(rows) > 0 {
			var ok bool
			wmKey, ok = resolveWatermarkColKey(rows[0], c.watermarkCol)
			if !ok {
				readErrors = append(readErrors, fmt.Errorf("watermark scan %s: required column %q is missing", r.TableName, c.watermarkCol))
				continue
			}
			resolvedPKCols = resolveWatermarkPKCols(rows[0], pkCols)
		}
		for idx, row := range rows {
			pk := extractWatermarkPK(row, resolvedPKCols)
			lastScannedPK = pk
			if sweepSet != nil {
				sweepSet[pk] = true
			}
			wm := formatWatermarkValue(row[wmKey])
			fp := buildWatermarkFingerprint(wm, row)
			var (
				prev   string
				exists bool
			)
			if seen != nil {
				prev, exists = seen[pk]
			}
			var op string
			if !exists {
				op = model.OpInsert
			} else if prev != fp {
				op = model.OpUpdate
			} else {
				continue
			}

			cursorAfterRow := pk
			if reachedEnd && idx == len(rows)-1 {
				cursorAfterRow = ""
			}
			seq++
			rc := model.RawChange{
				RawID:          seq,
				SourceEventKey: buildWatermarkSourceKey(r.TableName, op, pk, fp, seq),
				TableName:      r.TableName,
				Op:             op,
				PKValue:        pk,
				AfterData:      row,
				CapturedAt:     time.Now(),
			}
			changes = append(changes, cloneRawChange(rc))
			entries = append(entries, watermarkPendingEntry{
				RawID:      rc.RawID,
				TableName:  r.TableName,
				PKValue:    pk,
				Watermark:  fp,
				CursorNext: cursorAfterRow,
				Change:     rc,
			})
		}

		if reachedEnd {
			stagedCur[r.TableName] = ""
			// A full table sweep from "" to end finished: compute deleted PKs absent from this sweep
			// regardless of whether other rows changed in this poll, preventing unbounded snapshot growth!
			if sweepSet != nil && seen != nil {
				var evicted []string
				for pk := range seen {
					if !sweepSet[pk] {
						evicted = append(evicted, pk)
					}
				}
				if len(evicted) > 0 {
					if stagedEvicted == nil {
						stagedEvicted = make(map[string][]string)
					}
					stagedEvicted[r.TableName] = evicted
				}
			}
			delete(c.sweepSeen, r.TableName)
		} else if len(rows) > 0 {
			stagedCur[r.TableName] = lastScannedPK
		}
	}

	if len(c.rules) > 0 {
		c.nextRule = (c.nextRule + 1) % len(c.rules)
	}
	var scanErr error
	if err := errors.Join(readErrors...); err != nil {
		scanErr = &WatermarkScanError{Cause: err}
	}
	if len(changes) == 0 {
		// No unacked changes found on this scan slice -> apply any full-sweep evictions & advance idle cursors safely.
		for tbl, pks := range stagedEvicted {
			if m := c.confirmedSnapshot[tbl]; m != nil {
				for _, pk := range pks {
					delete(m, pk)
				}
			}
		}
		c.confirmedCursor = stagedCur
		return nil, scanErr
	}

	batch := &watermarkPendingBatch{Entries: entries, CursorAfter: stagedCur, EvictedPKs: stagedEvicted}
	payload, err := json.Marshal(batch)
	if err != nil {
		return nil, fmt.Errorf("encode watermark_poll pending batch: %w", err)
	}
	if err := db.SaveConfig(ctx, watermarkPendingKey, seq, payload); err != nil {
		// A retry reloads durable state even if the save committed and its response was lost.
		c.loadedFromDB = false
		return nil, fmt.Errorf("persist watermark_poll pending batch: %w", err)
	}
	c.seqCounter = seq
	c.inFlight = batch
	return changes, scanErr
}

func (c *WatermarkPollCapture) Ack(ctx context.Context, db storage.DBAdapter, upToID int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if upToID <= 0 || c.inFlight == nil || len(c.inFlight.Entries) == 0 {
		return nil
	}

	var (
		acked     []watermarkPendingEntry
		remaining []watermarkPendingEntry
	)
	for _, ent := range c.inFlight.Entries {
		if ent.RawID <= upToID {
			acked = append(acked, ent)
		} else {
			remaining = append(remaining, ent)
		}
	}
	if len(acked) == 0 {
		return nil
	}

	// Build candidate next confirmed state without mutating in-memory state until durable save succeeds.
	nextSnap := make(map[string]map[string]string, len(c.confirmedSnapshot)+len(acked))
	for tbl, m := range c.confirmedSnapshot {
		cp := make(map[string]string, len(m))
		for pk, wm := range m {
			cp[pk] = wm
		}
		nextSnap[tbl] = cp
	}
	nextCur := make(map[string]string, len(c.confirmedCursor)+len(c.inFlight.CursorAfter))
	for tbl, cur := range c.confirmedCursor {
		nextCur[tbl] = cur
	}
	if len(remaining) == 0 {
		for tbl, cur := range c.inFlight.CursorAfter {
			nextCur[tbl] = cur
		}
		for tbl, pks := range c.inFlight.EvictedPKs {
			if m := nextSnap[tbl]; m != nil {
				for _, pk := range pks {
					delete(m, pk)
				}
			}
		}
	} else {
		for _, ent := range acked {
			nextCur[ent.TableName] = ent.CursorNext
		}
	}
	for _, ent := range acked {
		m := nextSnap[ent.TableName]
		if m == nil {
			m = make(map[string]string)
			nextSnap[ent.TableName] = m
		}
		m[ent.PKValue] = ent.Watermark
	}

	nextVersion := c.confirmedVersion + 1
	if db != nil {
		payload, err := json.Marshal(persistedWatermarkCheckpoint{
			WatermarkCol: c.watermarkCol,
			Snapshot:     nextSnap,
			ScanCursor:   nextCur,
			SeqCounter:   acked[len(acked)-1].RawID,
		})
		if err != nil {
			return fmt.Errorf("marshal watermark_poll checkpoint: %w", err)
		}
		if err := db.SaveConfig(ctx, watermarkCheckpointKey, nextVersion, payload); err != nil {
			return fmt.Errorf("persist watermark_poll checkpoint: %w", err)
		}
	}

	c.confirmedSnapshot = nextSnap
	c.confirmedCursor = nextCur
	c.confirmedVersion = nextVersion
	if len(remaining) == 0 {
		c.inFlight = nil
		// Stale payload is harmless after the durable ACK, even if clearing it fails.
		if db != nil {
			_ = db.SaveConfig(ctx, watermarkPendingKey, c.seqCounter, []byte("{}"))
		}
	} else {
		c.inFlight = &watermarkPendingBatch{
			Entries:     remaining,
			CursorAfter: c.inFlight.CursorAfter,
			EvictedPKs:  c.inFlight.EvictedPKs,
		}
	}
	return nil
}
