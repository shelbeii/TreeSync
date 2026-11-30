package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
)

var safeIdentRe = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

// ValidateIdentifier prevents SQL injection on dynamic table/column identifiers.
func ValidateIdentifier(ident string) error {
	if !safeIdentRe.MatchString(ident) {
		return fmt.Errorf("invalid SQL identifier: %q", ident)
	}
	return nil
}

// DBAdapter is the pluggable storage dialect abstraction (MySQL 8.0, SQLite, extensible to PG/DM8).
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
}

// OpenAdapter creates a DBAdapter for the given driver ("mysql" or "sqlite").
func OpenAdapter(driver, dsn string) (DBAdapter, error) {
	switch strings.ToLower(strings.TrimSpace(driver)) {
	case "sqlite", "sqlite3":
		return NewSQLiteAdapter(dsn)
	case "mysql":
		return NewMySQLAdapter(dsn)
	default:
		return nil, fmt.Errorf("unsupported database driver: %q (supported: mysql, sqlite)", driver)
	}
}

// FilterColumnsForTarget filters row columns against existing target table columns
// according to the rule's SchemaMismatchPolicy.
func FilterColumnsForTarget(row map[string]any, targetCols []string, policy rules.SchemaMismatchPolicy) (map[string]any, error) {
	if row == nil {
		return nil, nil
	}
	colSet := make(map[string]bool, len(targetCols))
	for _, c := range targetCols {
		colSet[c] = true
	}
	filtered := make(map[string]any, len(row))
	var missing []string
	for k, v := range row {
		if colSet[k] {
			filtered[k] = v
		} else {
			missing = append(missing, k)
		}
	}
	if len(missing) > 0 && policy == rules.SchemaSendToDLQ {
		sort.Strings(missing)
		return nil, fmt.Errorf("schema mismatch: target table missing columns %v", missing)
	}
	return filtered, nil
}

func marshalJSON(v any) string {
	if v == nil {
		return ""
	}
	b, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	return string(b)
}

func unmarshalMap(s string) map[string]any {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(s), &m); err != nil {
		return nil
	}
	return m
}

func unmarshalStrings(s string) []string {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	var arr []string
	if err := json.Unmarshal([]byte(s), &arr); err != nil {
		return nil
	}
	return arr
}
