package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
)

var safeIdentRe = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

// EdgeCheckpointKey encodes a SyncEdge ID into the _sync_checkpoints.peer_node_id namespace
// without altering the existing composite primary key or colliding with legacy node IDs.
func EdgeCheckpointKey(edgeID string) string {
	return "edge:" + strings.TrimSpace(edgeID)
}

// ValidateIdentifier prevents SQL injection on dynamic table/column identifiers.
func ValidateIdentifier(ident string) error {
	if !safeIdentRe.MatchString(ident) {
		return fmt.Errorf("invalid SQL identifier: %q", ident)
	}
	return nil
}

// DBAdapter is the pluggable storage dialect abstraction (MySQL 5.6~9.x, MariaDB, PostgreSQL 10+, SQLite).
type DBAdapter interface {
	DriverName() string
	Close() error

	// System tables & schema introspection
	InitSystemTables(ctx context.Context) error
	ListTables(ctx context.Context) ([]string, error)
	GetTableColumns(ctx context.Context, tableName string) ([]string, error)
	ExecDDL(ctx context.Context, ddl string) error

	// Managed triggers for TriggerOutbox CDC (with loop-prevention session guard)
	EnsureTriggers(ctx context.Context, rule *rules.SyncRule) error
	DropTriggers(ctx context.Context, tableName string) error

	// Raw capture queue (written by triggers, drained by CapturePlugin)
	FetchRawChanges(ctx context.Context, afterID int64, limit int) ([]model.RawChange, error)
	DeleteRawChangesUpTo(ctx context.Context, maxID int64) error

	// Business table direct CRUD (used by Workbench & Snapshot/Reconcile)
	QueryRows(ctx context.Context, tableName string, pkCol string, afterPK string, limit int) ([]map[string]any, error)
	GetRowByPK(ctx context.Context, tableName string, pkCol string, pkVal string) (map[string]any, error)
	DirectUpsertRow(ctx context.Context, tableName string, pkCol string, row map[string]any) error
	DirectDeleteRow(ctx context.Context, tableName string, pkCol string, pkVal string) error

	// Sync-guarded atomic apply: checks idempotency, applies DML with loop suppression, updates _sync_applied_events & _sync_row_meta
	IsEventApplied(ctx context.Context, eventID string) (bool, error)
	// For REPAIR_UPSERT with ExpectedAbsent, an existing target counts as skipped.
	// The primary key absence check and insert must share the write transaction.
	ApplyRemoteEventTx(ctx context.Context, evt model.SyncEvent, action string, finalData map[string]any, newMeta *conflict.RowMeta) (alreadyApplied bool, err error)
	MarkEventApplied(ctx context.Context, evt model.SyncEvent, status string) error

	// Row metadata
	GetRowMeta(ctx context.Context, tableName, pkVal string) (*conflict.RowMeta, error)
	UpsertRowMeta(ctx context.Context, meta *conflict.RowMeta) error

	// Outbox ledger
	AppendOutbox(ctx context.Context, evt *model.SyncEvent) (int64, error)
	FetchOutboxAfter(ctx context.Context, afterSeq int64, limit int) ([]model.SyncEvent, error)
	FetchRecentOutbox(ctx context.Context, limit int) ([]model.SyncEvent, error)
	MaxOutboxSeq(ctx context.Context) (int64, error)
	CountAppliedEvents(ctx context.Context) (int64, error)

	// Peer checkpoints
	GetCheckpoint(ctx context.Context, peerID, direction string) (int64, error)
	SetCheckpoint(ctx context.Context, peerID, direction string, seq int64) error

	// Conflicts
	SaveConflict(ctx context.Context, rec model.ConflictRecord) error
	QueueManualConflict(ctx context.Context, evt model.SyncEvent, rec model.ConflictRecord) (queued bool, err error)
	ListConflicts(ctx context.Context, status string, limit int) ([]model.ConflictRecord, error)
	GetConflict(ctx context.Context, conflictID string) (*model.ConflictRecord, error)
	UpdateConflictResolution(ctx context.Context, conflictID, status, resolution string, mergedData map[string]any) error
	CountPendingConflicts(ctx context.Context) (int64, error)

	// Dead-letter queue
	SaveDLQ(ctx context.Context, rec model.DLQRecord) error
	ListDLQ(ctx context.Context, status string, limit int) ([]model.DLQRecord, error)
	GetDLQ(ctx context.Context, dlqID string) (*model.DLQRecord, error)
	UpdateDLQStatus(ctx context.Context, dlqID, status string, retryCount int, errMsg string) error
	CountPendingDLQ(ctx context.Context) (int64, error)

	// Config persistence
	SaveConfig(ctx context.Context, key string, version int64, payload []byte) error
	LoadConfig(ctx context.Context, key string) (version int64, payload []byte, found bool, err error)
	LoadClockFloor(ctx context.Context) (hlc.Timestamp, error)

	// Safe watermark-bounded history retention GC (never deletes outbox events above min peer checkpoint)
	PruneHistory(ctx context.Context, maxOutboxSeq int64, outboxBefore, appliedBefore time.Time) (outboxDeleted int64, appliedDeleted int64, err error)
}

// DBPoolStatsAdapter is optionally implemented by sql.DB-backed storage adapters to expose
// live connection-pool utilization metrics (open/in-use/idle/wait_count) to Prometheus /metrics.
type DBPoolStatsAdapter interface {
	DBStats() sql.DBStats
}

// OpenAdapter creates a DBAdapter for any registered driver ("mysql", "mariadb", "postgres", "sqlite", or custom).
func OpenAdapter(driver, dsn string) (DBAdapter, error) {
	return OpenAdapterWithConfig(driver, dsn, "", "")
}

// OpenAdapterWithOptions creates a DBAdapter with an optional dedicated metadata database/schema
// (metaDB is used by MySQL/MariaDB as a dedicated sidecar database and by PostgreSQL as a dedicated
// sidecar schema while preserving single-instance cross-schema ACID transactions).
func OpenAdapterWithOptions(driver, dsn, metaDB string) (DBAdapter, error) {
	return OpenAdapterWithConfig(driver, dsn, "", metaDB)
}

// OpenAdapterWithConfig creates a DBAdapter with optional business schema (PostgreSQL) and dedicated metadata DB/schema.
func OpenAdapterWithConfig(driver, dsn, bizSchema, metaDB string) (DBAdapter, error) {
	return OpenAdapterWithAdapterOptions(driver, AdapterOptions{
		DSN:       dsn,
		BizSchema: bizSchema,
		MetaDB:    metaDB,
	})
}

// OpenAdapterWithAdapterOptions resolves a DBAdapter from the dynamic driver registry with full pool & schema options.
func OpenAdapterWithAdapterOptions(driver string, opts AdapterOptions) (DBAdapter, error) {
	fn, ok := lookupDriverFactory(driver)
	if !ok {
		return nil, fmt.Errorf("unsupported database driver: %q (registered: %s)", driver, strings.Join(SupportedDrivers(), ", "))
	}
	return fn(opts)
}

// FilterColumnsForTarget filters row columns against existing target table columns
// according to the rule's SchemaMismatchPolicy.
func FilterColumnsForTarget(row map[string]any, targetCols []string, policy rules.SchemaMismatchPolicy) (map[string]any, error) {
	filtered, _, err := FilterColumnsForTargetWithDropped(row, targetCols, policy)
	return filtered, err
}

// FilterColumnsForTargetWithDropped filters row columns against existing target table columns
// according to the rule's SchemaMismatchPolicy and returns the sorted list of dropped missing columns.
func FilterColumnsForTargetWithDropped(row map[string]any, targetCols []string, policy rules.SchemaMismatchPolicy) (map[string]any, []string, error) {
	if row == nil {
		return nil, nil, nil
	}
	colSet := make(map[string]struct{}, len(targetCols))
	for _, c := range targetCols {
		colSet[c] = struct{}{}
	}
	return FilterColumnsForTargetSetWithDropped(row, colSet, policy)
}

// FilterColumnsForTargetSetWithDropped is the zero-alloc fast path of FilterColumnsForTargetWithDropped
// using a pre-built column set: when every column in row exists on target, row is returned directly without copying.
func FilterColumnsForTargetSetWithDropped(row map[string]any, colSet map[string]struct{}, policy rules.SchemaMismatchPolicy) (map[string]any, []string, error) {
	if row == nil {
		return nil, nil, nil
	}
	var missing []string
	for k := range row {
		if _, ok := colSet[k]; !ok {
			missing = append(missing, k)
		}
	}
	if len(missing) == 0 {
		return row, nil, nil
	}
	sort.Strings(missing)
	if policy == rules.SchemaSendToDLQ {
		return nil, missing, fmt.Errorf("schema mismatch: target table missing columns %v", missing)
	}
	filtered := make(map[string]any, len(row)-len(missing))
	for k, v := range row {
		if _, ok := colSet[k]; ok {
			filtered[k] = v
		}
	}
	return filtered, missing, nil
}

func marshalJSON(v any) string {
	if v == nil {
		return ""
	}
	switch x := v.(type) {
	case []string:
		if len(x) == 0 {
			return ""
		}
	case map[string]any:
		if len(x) == 0 {
			return ""
		}
	}
	b, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	return string(b)
}

// escapeRawJSONControlChars escapes raw unescaped ASCII control bytes (< 0x20) inside JSON string literals
// so legacy MySQL 5.6 trigger payloads containing rare control bytes (e.g. 0x01..0x1F) decode cleanly.
func escapeRawJSONControlChars(s string) (string, bool) {
	hasCtrl := false
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 {
			hasCtrl = true
			break
		}
	}
	if !hasCtrl {
		return s, false
	}
	var b strings.Builder
	b.Grow(len(s) + 16)
	inStr := false
	escaped := false
	changed := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if !inStr {
			if ch == '"' {
				inStr = true
			}
			b.WriteByte(ch)
			continue
		}
		if escaped {
			escaped = false
			b.WriteByte(ch)
			continue
		}
		if ch == '\\' {
			escaped = true
			b.WriteByte(ch)
			continue
		}
		if ch == '"' {
			inStr = false
			b.WriteByte(ch)
			continue
		}
		if ch < 0x20 {
			changed = true
			fmt.Fprintf(&b, "\\u%04x", ch)
			continue
		}
		b.WriteByte(ch)
	}
	return b.String(), changed
}

func unmarshalMap(s string) map[string]any {
	s = strings.TrimSpace(s)
	if s == "" || s == "{}" || s == "null" {
		return nil
	}
	dec := json.NewDecoder(strings.NewReader(s))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		if fixed, changed := escapeRawJSONControlChars(s); changed {
			dec2 := json.NewDecoder(strings.NewReader(fixed))
			dec2.UseNumber()
			m = nil
			if err2 := dec2.Decode(&m); err2 == nil {
				model.NormalizeJSONMap(m)
				return m
			}
		}
		return nil
	}
	model.NormalizeJSONMap(m)
	return m
}

// normalizeJSONNumberMap delegates to model.NormalizeJSONMap (preserving int64 and >15-digit decimals without wasted map writes).
func normalizeJSONNumberMap(m map[string]any) {
	model.NormalizeJSONMap(m)
}

func unmarshalStrings(s string) []string {
	s = strings.TrimSpace(s)
	if s == "" || s == "[]" || s == "null" {
		return nil
	}
	var arr []string
	if err := json.Unmarshal([]byte(s), &arr); err != nil {
		return nil
	}
	return arr
}
