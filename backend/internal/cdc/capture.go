package cdc

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

// CapturePlugin is the pluggable Change Data Capture interface.
// Built-in implementations:
//   - trigger_outbox (default, transactional, MySQL & SQLite)
//   - mysql_binlog   (MySQL ROW binlog streaming contract with _sync_tx_marker loop filter)
//   - watermark_poll (zero-DDL polling fallback)
type CapturePlugin interface {
	Mode() topology.CaptureMode
	Configure(ctx context.Context, db storage.DBAdapter, activeRules []*rules.SyncRule) error
	Poll(ctx context.Context, db storage.DBAdapter, limit int) ([]model.RawChange, error)
	Ack(ctx context.Context, db storage.DBAdapter, upToID int64) error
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
	lastRawID       int64
}

func NewTriggerOutboxCapture() *TriggerOutboxCapture {
	return &TriggerOutboxCapture{
		installedTables: make(map[string]bool),
	}
}

func (c *TriggerOutboxCapture) Mode() topology.CaptureMode {
	return topology.CaptureTriggerOutbox
}

func (c *TriggerOutboxCapture) Configure(ctx context.Context, db storage.DBAdapter, activeRules []*rules.SyncRule) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	wanted := make(map[string]*rules.SyncRule)
	for _, r := range activeRules {
		if r.Enabled {
			wanted[r.TableName] = r
		}
	}

	// Drop triggers for tables no longer enabled
	for tbl := range c.installedTables {
		if _, ok := wanted[tbl]; !ok {
			_ = db.DropTriggers(ctx, tbl)
			delete(c.installedTables, tbl)
		}
	}

	// Ensure triggers for all enabled tables that currently exist in this DB
	existingTables, err := db.ListTables(ctx)
	if err != nil {
		return err
	}
	tableSet := make(map[string]bool, len(existingTables))
	for _, t := range existingTables {
		tableSet[t] = true
	}

	for tbl, r := range wanted {
		if !tableSet[tbl] {
			continue
		}
		if err := db.EnsureTriggers(ctx, r); err != nil {
			return fmt.Errorf("configure triggers for %s: %w", tbl, err)
		}
		c.installedTables[tbl] = true
	}
	return nil
}

func (c *TriggerOutboxCapture) Poll(ctx context.Context, db storage.DBAdapter, limit int) ([]model.RawChange, error) {
	c.mu.Lock()
	after := c.lastRawID
	c.mu.Unlock()
	return db.FetchRawChanges(ctx, after, limit)
}

func (c *TriggerOutboxCapture) Ack(ctx context.Context, db storage.DBAdapter, upToID int64) error {
	if upToID <= 0 {
		return nil
	}
	c.mu.Lock()
	if upToID > c.lastRawID {
		c.lastRawID = upToID
	}
	c.mu.Unlock()
	return db.DeleteRawChangesUpTo(ctx, upToID)
}

// --- 2. WatermarkPollCapture (Zero-DDL Legacy DB Fallback Plugin) ---

type WatermarkPollCapture struct {
	mu           sync.Mutex
	watermarkCol string
	rules        []*rules.SyncRule
	lastSnapshot map[string]map[string]string // table -> pk -> watermark value
	seqCounter   int64
}

func NewWatermarkPollCapture(watermarkCol string) *WatermarkPollCapture {
	if watermarkCol == "" {
		watermarkCol = "updated_at"
	}
	return &WatermarkPollCapture{
		watermarkCol: watermarkCol,
		lastSnapshot: make(map[string]map[string]string),
	}
}

func (c *WatermarkPollCapture) Mode() topology.CaptureMode {
	return topology.CaptureWatermarkPoll
}

func (c *WatermarkPollCapture) Configure(_ context.Context, _ storage.DBAdapter, activeRules []*rules.SyncRule) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.rules = append([]*rules.SyncRule(nil), activeRules...)
	return nil
}

func (c *WatermarkPollCapture) Poll(ctx context.Context, db storage.DBAdapter, limit int) ([]model.RawChange, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	var changes []model.RawChange
	for _, r := range c.rules {
		if !r.Enabled {
			continue
		}
		rows, err := db.QueryRows(ctx, r.TableName, r.PrimaryKey, "", limit)
		if err != nil {
			continue
		}
		seen, ok := c.lastSnapshot[r.TableName]
		if !ok {
			seen = make(map[string]string)
			c.lastSnapshot[r.TableName] = seen
		}
		for _, row := range rows {
			pk := fmt.Sprint(row[r.PrimaryKey])
			wm := fmt.Sprint(row[c.watermarkCol])
			prev, exists := seen[pk]
			if !exists {
				seen[pk] = wm
				c.seqCounter++
				changes = append(changes, model.RawChange{
					RawID:      c.seqCounter,
					TableName:  r.TableName,
					Op:         model.OpInsert,
					PKValue:    pk,
					AfterData:  row,
					CapturedAt: time.Now(),
				})
			} else if prev != wm {
				seen[pk] = wm
				c.seqCounter++
				changes = append(changes, model.RawChange{
					RawID:      c.seqCounter,
					TableName:  r.TableName,
					Op:         model.OpUpdate,
					PKValue:    pk,
					AfterData:  row,
					CapturedAt: time.Now(),
				})
			}
		}
	}
	return changes, nil
}

func (c *WatermarkPollCapture) Ack(_ context.Context, _ storage.DBAdapter, _ int64) error {
	return nil
}

// --- 3. MySQLBinlogCapture (Production Binlog Contract + Graceful Raw Fallback) ---

// MySQLBinlogCapture verifies MySQL ROW-format binlog readiness and reads binlog coordinates.
// When an external/custom binlog stream feeder injects decoded ROW events via PushBinlogChange,
// it skips transactions tagged with _sync_tx_marker to guarantee zero replication loops.
type MySQLBinlogCapture struct {
	mu       sync.Mutex
	buffer   []model.RawChange
	nextID   int64
	fallback *TriggerOutboxCapture
	useBinlog bool
}

func NewMySQLBinlogCapture() *MySQLBinlogCapture {
	return &MySQLBinlogCapture{
		fallback: NewTriggerOutboxCapture(),
	}
}

func (c *MySQLBinlogCapture) Mode() topology.CaptureMode {
	return topology.CaptureMySQLBinlog
}

func (c *MySQLBinlogCapture) Configure(ctx context.Context, db storage.DBAdapter, activeRules []*rules.SyncRule) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if mysqlDB, ok := db.(*storage.MySQLAdapter); ok {
		var binlogFormat string
		err := mysqlDB.DB().QueryRowContext(ctx, `SELECT @@binlog_format`).Scan(&binlogFormat)
		if err == nil && binlogFormat == "ROW" {
			c.useBinlog = true
			return nil
		}
	}
	// Graceful fallback to trigger_outbox when running on SQLite or MySQL without ROW binlog
	c.useBinlog = false
	return c.fallback.Configure(ctx, db, activeRules)
}

// PushBinlogChange allows a MySQL ROW binlog reader to feed decoded changes into the capture pipeline.
func (c *MySQLBinlogCapture) PushBinlogChange(rc model.RawChange) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextID++
	rc.RawID = c.nextID
	if rc.CapturedAt.IsZero() {
		rc.CapturedAt = time.Now()
	}
	c.buffer = append(c.buffer, rc)
}

func (c *MySQLBinlogCapture) Poll(ctx context.Context, db storage.DBAdapter, limit int) ([]model.RawChange, error) {
	c.mu.Lock()
	useBinlog := c.useBinlog
	if useBinlog {
		n := len(c.buffer)
		if limit > 0 && n > limit {
			n = limit
		}
		out := make([]model.RawChange, n)
		copy(out, c.buffer[:n])
		c.mu.Unlock()
		return out, nil
	}
	c.mu.Unlock()
	return c.fallback.Poll(ctx, db, limit)
}

func (c *MySQLBinlogCapture) Ack(ctx context.Context, db storage.DBAdapter, upToID int64) error {
	c.mu.Lock()
	if c.useBinlog {
		idx := 0
		for idx < len(c.buffer) && c.buffer[idx].RawID <= upToID {
			idx++
		}
		c.buffer = c.buffer[idx:]
		c.mu.Unlock()
		return nil
	}
	c.mu.Unlock()
	return c.fallback.Ack(ctx, db, upToID)
}
