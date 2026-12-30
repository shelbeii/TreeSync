package storage

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/model"
)

// LookupRowField retrieves a column value from row using exact key lookup first and
// case-insensitive fallback second (for MySQL/SQLite case-insensitive PK column matching).
func LookupRowField(row map[string]any, col string) (any, bool) {
	if row == nil {
		return nil, false
	}
	if v, ok := row[col]; ok {
		return v, true
	}
	for k, v := range row {
		if strings.EqualFold(k, col) {
			return v, true
		}
	}
	return nil, false
}

// dedupAndSortRowsByPK deduplicates rows sharing the same PK (preserving the LAST row in causal order)
// and sorts the resulting rows in ascending PK order matching database B-Tree index order.
// Eliminates InnoDB/PostgreSQL AB-BA record/gap lock deadlocks across concurrent multi-row upsert transactions!
func dedupAndSortRowsByPK(rows []map[string]any, pkCols []string) []map[string]any {
	if len(rows) <= 1 || len(pkCols) == 0 {
		return rows
	}
	latestIdx := make(map[string]int, len(rows))
	var b strings.Builder
	for i, row := range rows {
		b.Reset()
		missing := false
		for j, c := range pkCols {
			if j > 0 {
				b.WriteByte(0)
			}
			v, ok := LookupRowField(row, c)
			if !ok {
				missing = true
				break
			}
			b.WriteString(formatPKAny(v))
		}
		if missing {
			// Never coalesce rows with missing PK fields under "" (preserve distinct rows so
			// downstream validation surfaces the error instead of silently dropping N-1 rows).
			latestIdx["\x01missing:"+strconv.Itoa(i)] = i
			continue
		}
		latestIdx[b.String()] = i
	}
	out := make([]map[string]any, 0, len(latestIdx))
	for _, idx := range latestIdx {
		out = append(out, rows[idx])
	}
	sortRowsByPKInPlace(out, pkCols)
	return out
}

// sortRowsByPK returns a PK-ascending sorted copy of rows (caller guarantees unique PKs, e.g. PostgreSQL chunks).
func sortRowsByPK(rows []map[string]any, pkCols []string) []map[string]any {
	if len(rows) <= 1 || len(pkCols) == 0 {
		return rows
	}
	out := make([]map[string]any, len(rows))
	copy(out, rows)
	sortRowsByPKInPlace(out, pkCols)
	return out
}

func sortRowsByPKInPlace(rows []map[string]any, pkCols []string) {
	sort.Slice(rows, func(i, j int) bool {
		for _, c := range pkCols {
			vi, _ := LookupRowField(rows[i], c)
			vj, _ := LookupRowField(rows[j], c)
			if cmp := comparePKAny(vi, vj); cmp != 0 {
				return cmp < 0
			}
		}
		return false
	})
}

func formatPKAny(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case []byte:
		return string(x)
	case json.Number:
		return x.String()
	case int:
		return strconv.Itoa(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	default:
		return fmt.Sprint(x)
	}
}

func tryInt64PK(v any) (int64, bool) {
	switch x := v.(type) {
	case int:
		return int64(x), true
	case int64:
		return x, true
	case int32:
		return int64(x), true
	case int16:
		return int64(x), true
	case int8:
		return int64(x), true
	case uint:
		if uint64(x) <= 1<<63-1 {
			return int64(x), true
		}
		return 0, false
	case uint64:
		if x <= 1<<63-1 {
			return int64(x), true
		}
		return 0, false
	case uint32:
		return int64(x), true
	case json.Number:
		n, err := x.Int64()
		return n, err == nil
	case float64:
		if x >= -9007199254740992 && x <= 9007199254740992 && float64(int64(x)) == x {
			return int64(x), true
		}
		return 0, false
	default:
		return 0, false
	}
}

// comparePKAny defines a strict weak ordering for B-Tree lock-order sorting:
// integer PKs compare numerically, string PKs compare lexicographically (matching VARCHAR B-Tree order),
// and mixed types partition cleanly without ever forming non-transitive cycles.
func comparePKAny(a, b any) int {
	ai, okA := tryInt64PK(a)
	bi, okB := tryInt64PK(b)
	if okA && okB {
		if ai < bi {
			return -1
		}
		if ai > bi {
			return 1
		}
		return 0
	}
	if okA != okB {
		if okA {
			return -1
		}
		return 1
	}
	return strings.Compare(formatPKAny(a), formatPKAny(b))
}

// BatchCaptureItem represents one local CDC event (plus optional metadata update & revocation)
// to be committed atomically inside a single database transaction.
type BatchCaptureItem struct {
	Event      *model.SyncEvent
	RowMeta    *conflict.RowMeta // nil for pure revocation events that don't overwrite row_meta
	MarkOrigin bool              // true to also record in _sync_applied_events('ORIGIN')
}

// BatchApplyItem represents one resolved remote event (optional business DML, idempotency mark,
// row metadata, and optional multi-hop relay event) to be committed atomically inside a single transaction.
type BatchApplyItem struct {
	Event                  model.SyncEvent
	Action                 string // conflict.ActionApplyRemote / ActionApplyMerged / ActionKeepLocal / "RELAY_ONLY" / "RULE_DISABLED"
	ApplyStatus            string // status recorded in _sync_applied_events
	FinalData              map[string]any
	NewMeta                *conflict.RowMeta
	CheckTarget            func(map[string]any) bool
	PreserveOrder          bool             // true on self-referencing FK / mixed-op tables to disable PK-ascending coalescing/reordering
	RelayEvent             *model.SyncEvent // non-nil when this node must relay the event onward (SAME TX -> zero relay loss window!)
	PendingConflict        *model.ConflictRecord
	ResolveConflictID      string
	ResolveConflictEventID string
	ResolutionChoice       string
}

// BatchApplyResult summarizes the outcome of a single atomic Batch-TX remote apply commit.
type BatchApplyResult struct {
	ConcurrentSkipped int
	Applied           int
	SkippedIdemp      int
	Relayed           int
	ConflictsQueued   int
}

// SnapshotBatchAdapter atomically applies insert-only rows from one table's snapshot page.
// Existing target rows count as concurrent skips and receive no snapshot metadata or receipt.
type SnapshotBatchAdapter interface {
	ApplyInsertOnlySnapshotTx(ctx context.Context, items []BatchApplyItem) (BatchApplyResult, error)
}

// BatchCapableAdapter is implemented by high-throughput DBAdapters (MySQL, MariaDB, PostgreSQL, SQLite)
// to execute bulk pre-reads and single-transaction atomic multi-row commits (1 fsync per batch instead of per row).
type BatchCapableAdapter interface {
	// BatchCheckApplied returns the set of eventIDs already present in _sync_applied_events in one IN(...) query.
	BatchCheckApplied(ctx context.Context, eventIDs []string) (map[string]bool, error)

	// BatchGetRowMeta fetches existing _sync_row_meta rows for (tableName, pkVals) in one query.
	BatchGetRowMeta(ctx context.Context, tableName string, pkVals []string) (map[string]*conflict.RowMeta, error)

	// CommitLocalCaptureBatchTx atomically commits a batch of locally captured events
	// (_sync_row_meta + _sync_outbox + _sync_applied_events) and optionally deletes _sync_raw_capture <= maxRawID
	// in ONE database transaction (1 fsync, zero mid-batch crash window).
	CommitLocalCaptureBatchTx(ctx context.Context, items []BatchCaptureItem, deleteRawUpTo int64) (emitted int, err error)

	// ApplyRemoteBatchTx atomically applies a batch of remote events (business DML + _sync_applied_events
	// + _sync_row_meta + relay _sync_outbox) inside ONE loop-guarded database transaction (1 fsync, zero relay loss window).
	ApplyRemoteBatchTx(ctx context.Context, items []BatchApplyItem) (BatchApplyResult, error)
}

// ExactRawDeleteBatchAdapter extends BatchCapableAdapter to delete ONLY the exact raw_id rows actually polled
// inside the same atomic capture transaction (DELETE ... WHERE raw_id IN (...)), eliminating MVCC
// AUTO_INCREMENT commit-order gaps where a slower concurrent transaction with a smaller raw_id could be deleted unseen.
type ExactRawDeleteBatchAdapter interface {
	CommitLocalCaptureBatchExactTx(ctx context.Context, items []BatchCaptureItem, deleteRawIDs []int64) (emitted int, err error)
}

// BatchRowLookupAdapter fetches multiple business rows for a primary key spec in bulk
// (`WHERE pk IN (...)` for single-column PKs), eliminating N+1 GetRowByPK calls during FIELD_MERGE & conflicts.
type BatchRowLookupAdapter interface {
	BatchGetRowsByPK(ctx context.Context, tableName, pkCol string, pkVals []string) (map[string]map[string]any, error)
}

const maxBatchSQLBytes = 2 * 1024 * 1024 // 2MB per-statement budget safely below MySQL's 4MB default max_allowed_packet

func approxValueBytes(v any) int {
	switch x := v.(type) {
	case nil:
		return 4
	case string:
		// Account conservatively for SQL quote/backslash escaping under interpolateParams=true.
		return len(x) + len(x)/8 + 4
	case []byte:
		return len(x)*2 + 4
	case map[string]any:
		return approxRowBytes(x)
	case []any:
		sz := 16
		for _, el := range x {
			sz += approxValueBytes(el) + 2
		}
		return sz
	default:
		return 16
	}
}

func approxRowBytes(row map[string]any) int {
	if len(row) == 0 {
		return 0
	}
	sz := 64
	for k, v := range row {
		sz += len(k) + 12 + approxValueBytes(v)
	}
	return sz
}

func approxEventBytes(evt *model.SyncEvent) int {
	if evt == nil {
		return 0
	}
	return 256 + len(evt.EventID) + len(evt.TableName) + len(evt.PKValue) +
		approxRowBytes(evt.BeforeData) + approxRowBytes(evt.AfterData)
}

func isPureDecimalPK(s string) bool {
	if s == "" {
		return false
	}
	i := 0
	if s[0] == '+' || s[0] == '-' {
		i = 1
	}
	dotIdx := -1
	digitsBefore, digitsAfter := 0, 0
	for ; i < len(s); i++ {
		c := s[i]
		if c == '.' {
			if dotIdx >= 0 {
				return false
			}
			dotIdx = i
		} else if c >= '0' && c <= '9' {
			if dotIdx < 0 {
				digitsBefore++
			} else {
				digitsAfter++
			}
		} else {
			return false
		}
	}
	return dotIdx >= 0 && digitsBefore > 0 && digitsAfter > 0
}

func normalizeBatchPKLookupKey(s string) string {
	trimmed := strings.TrimSpace(s)
	if raw, ok := decodeBinaryWireValue(trimmed); ok {
		return "bin:" + hex.EncodeToString(raw)
	}
	s = strings.ToLower(trimmed)
	if isPureDecimalPK(s) {
		trimmed := strings.TrimRight(strings.TrimRight(s, "0"), ".")
		if trimmed != "" {
			return trimmed
		}
	}
	return s
}

func normalizeBatchFetchedPKKey(v any) string {
	if b, ok := v.([]byte); ok {
		return "bin:" + hex.EncodeToString(b)
	}
	return normalizeBatchPKLookupKey(formatPKAny(v))
}

func mapBatchFetchedRows(chunk []string, col string, rows []map[string]any, result map[string]map[string]any) {
	reqExact := make(map[string]struct{}, len(chunk))
	reqNorm := make(map[string]string, len(chunk))
	reqNormAmbiguous := make(map[string]bool)
	for _, pk := range chunk {
		reqExact[pk] = struct{}{}
		nk := normalizeBatchPKLookupKey(pk)
		if prev, exists := reqNorm[nk]; exists && prev != pk {
			reqNormAmbiguous[nk] = true
		} else {
			reqNorm[nk] = pk
		}
	}
	for _, row := range rows {
		pkVal, _ := LookupRowField(row, col)
		rawKey := formatPKAny(pkVal)
		result[rawKey] = row
		if _, exact := reqExact[rawKey]; !exact {
			nk := normalizeBatchFetchedPKKey(pkVal)
			if !reqNormAmbiguous[nk] {
				if origPK, ok := reqNorm[nk]; ok {
					result[origPK] = row
				}
			}
		}
	}
}

func applyCommittedSeqIDs(assigned map[*model.SyncEvent]int64) {
	for evt, seq := range assigned {
		if evt != nil && seq > 0 {
			evt.SeqID = seq
		}
	}
}

// OutboxRangeAdapter allows PullForPeer to re-read an exact closed sequence window (afterSeq, maxSeq]
// after concurrent in-flight outbox writers complete, eliminating MVCC seq_id visibility gaps without serializing writes.
type OutboxRangeAdapter interface {
	FetchOutboxRange(ctx context.Context, afterSeq, maxSeq int64) ([]model.SyncEvent, error)
}
