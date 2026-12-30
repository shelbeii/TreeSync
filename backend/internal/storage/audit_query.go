package storage

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/treesync/treesync/internal/model"
)

const (
	DefaultAuditPageSize = 20
	MaxAuditPageSize     = 200
	MaxAuditQueryWindow  = 1000
	MaxAuditOffset       = 100000
	AuditSearchTimeout   = 5 * time.Second
)

// ConflictQuery configures server-side filtering and offset/limit pagination on _sync_conflicts.
type ConflictQuery struct {
	Status string
	Search string
	Limit  int
	Offset int
}

// ConflictPage holds one page of conflict records plus exact totals.
type ConflictPage struct {
	Items        []model.ConflictRecord `json:"conflicts"`
	Total        int64                  `json:"total"`
	PendingTotal int64                  `json:"pending_total"`
	HasMore      bool                   `json:"has_more"`
}

// DLQQuery configures server-side filtering, pagination, and optional lightweight projection on _sync_dlq.
type DLQQuery struct {
	Status         string
	Search         string
	Limit          int
	Offset         int
	IncludePayload bool
}

// DLQPage holds one page of DLQ records plus exact totals.
type DLQPage struct {
	Items        []model.DLQRecord `json:"items"`
	Total        int64             `json:"total"`
	PendingTotal int64             `json:"pending_total"`
	HasMore      bool              `json:"has_more"`
}

// EventQuery configures server-side filtering, pagination, and optional lightweight projection on _sync_outbox.
type EventQuery struct {
	Op             string
	Search         string
	Limit          int
	Offset         int
	IncludePayload bool
}

// EventPage holds one page of outbox events plus exact total count.
type EventPage struct {
	Events  []model.SyncEvent `json:"events"`
	Total   int64             `json:"total"`
	HasMore bool              `json:"has_more"`
}

// AuditQueryAdapter is an optional dialect interface implemented by SQLite, MySQL, and PostgreSQL
// adapters for indexed SQL pagination, server-side search, and lightweight list projections.
type AuditQueryAdapter interface {
	QueryConflictsPaged(ctx context.Context, q ConflictQuery) (*ConflictPage, error)
	QueryDLQPaged(ctx context.Context, q DLQQuery) (*DLQPage, error)
	QueryEventsPaged(ctx context.Context, q EventQuery) (*EventPage, error)
	GetEventByID(ctx context.Context, eventID string) (*model.SyncEvent, error)
}

// NormalizeAuditLimit clamps a requested page/window size into [1, maxLimit].
func NormalizeAuditLimit(limit, defaultLimit, maxLimit int) int {
	if limit <= 0 {
		return defaultLimit
	}
	if limit > maxLimit {
		return maxLimit
	}
	return limit
}

// NormalizeAuditOffset clamps offset into [0, MaxAuditOffset] to prevent unbounded OFFSET scans.
func NormalizeAuditOffset(offset int) int {
	if offset < 0 {
		return 0
	}
	if offset > MaxAuditOffset {
		return MaxAuditOffset
	}
	return offset
}

func withAuditSearchTimeout(ctx context.Context, search string) (context.Context, context.CancelFunc) {
	timeout := 15 * time.Second
	if strings.TrimSpace(search) != "" {
		timeout = AuditSearchTimeout
	}
	if dl, hasDL := ctx.Deadline(); hasDL && time.Until(dl) <= timeout {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, timeout)
}

// QueryConflictsPaged runs a filtered, paginated conflict query against any DBAdapter.
func QueryConflictsPaged(ctx context.Context, db DBAdapter, q ConflictQuery) (*ConflictPage, error) {
	q.Status = strings.TrimSpace(q.Status)
	q.Search = strings.TrimSpace(q.Search)
	q.Limit = NormalizeAuditLimit(q.Limit, DefaultAuditPageSize, MaxAuditQueryWindow)
	q.Offset = NormalizeAuditOffset(q.Offset)

	if aq, ok := db.(AuditQueryAdapter); ok {
		res, err := aq.QueryConflictsPaged(ctx, q)
		if err != nil {
			return nil, err
		}
		if res.Items == nil {
			res.Items = []model.ConflictRecord{}
		}
		return res, nil
	}

	// Graceful fallback for custom DBAdapter implementations.
	fetchCap := q.Offset + q.Limit
	if fetchCap < 200 {
		fetchCap = 200
	}
	all, err := db.ListConflicts(ctx, q.Status, fetchCap)
	if err != nil {
		return nil, err
	}
	filtered := filterConflictsInMemory(all, q.Search)
	total := int64(len(filtered))
	pending, _ := db.CountPendingConflicts(ctx)
	pageItems := sliceConflictRecords(filtered, q.Offset, q.Limit)
	return &ConflictPage{
		Items:        pageItems,
		Total:        total,
		PendingTotal: pending,
		HasMore:      int64(q.Offset+len(pageItems)) < total,
	}, nil
}

// QueryDLQPaged runs a filtered, paginated DLQ query against any DBAdapter.
func QueryDLQPaged(ctx context.Context, db DBAdapter, q DLQQuery) (*DLQPage, error) {
	q.Status = strings.TrimSpace(q.Status)
	q.Search = strings.TrimSpace(q.Search)
	q.Limit = NormalizeAuditLimit(q.Limit, DefaultAuditPageSize, MaxAuditQueryWindow)
	q.Offset = NormalizeAuditOffset(q.Offset)

	if aq, ok := db.(AuditQueryAdapter); ok {
		res, err := aq.QueryDLQPaged(ctx, q)
		if err != nil {
			return nil, err
		}
		if res.Items == nil {
			res.Items = []model.DLQRecord{}
		}
		return res, nil
	}

	fetchCap := q.Offset + q.Limit
	if fetchCap < 200 {
		fetchCap = 200
	}
	all, err := db.ListDLQ(ctx, q.Status, fetchCap)
	if err != nil {
		return nil, err
	}
	filtered := filterDLQInMemory(all, q.Search)
	if !q.IncludePayload {
		for i := range filtered {
			filtered[i].Payload = model.SyncEvent{}
		}
	}
	total := int64(len(filtered))
	pending, _ := db.CountPendingDLQ(ctx)
	pageItems := sliceDLQRecords(filtered, q.Offset, q.Limit)
	return &DLQPage{
		Items:        pageItems,
		Total:        total,
		PendingTotal: pending,
		HasMore:      int64(q.Offset+len(pageItems)) < total,
	}, nil
}

// QueryEventsPaged runs a filtered, paginated outbox event query against any DBAdapter.
func QueryEventsPaged(ctx context.Context, db DBAdapter, q EventQuery) (*EventPage, error) {
	q.Op = strings.TrimSpace(q.Op)
	q.Search = strings.TrimSpace(q.Search)
	q.Limit = NormalizeAuditLimit(q.Limit, DefaultAuditPageSize, MaxAuditQueryWindow)
	q.Offset = NormalizeAuditOffset(q.Offset)

	if aq, ok := db.(AuditQueryAdapter); ok {
		res, err := aq.QueryEventsPaged(ctx, q)
		if err != nil {
			return nil, err
		}
		if res.Events == nil {
			res.Events = []model.SyncEvent{}
		}
		return res, nil
	}

	fetchCap := q.Offset + q.Limit
	if fetchCap < 200 {
		fetchCap = 200
	}
	all, err := db.FetchRecentOutbox(ctx, fetchCap)
	if err != nil {
		return nil, err
	}
	filtered := filterEventsInMemory(all, q.Op, q.Search)
	if !q.IncludePayload {
		for i := range filtered {
			filtered[i].BeforeData = nil
			filtered[i].AfterData = nil
		}
	}
	total := int64(len(filtered))
	pageItems := sliceSyncEvents(filtered, q.Offset, q.Limit)
	return &EventPage{
		Events:  pageItems,
		Total:   total,
		HasMore: int64(q.Offset+len(pageItems)) < total,
	}, nil
}

// GetEventByID fetches a single full outbox SyncEvent (including BeforeData/AfterData) by event_id.
func GetEventByID(ctx context.Context, db DBAdapter, eventID string) (*model.SyncEvent, error) {
	eventID = strings.TrimSpace(eventID)
	if eventID == "" {
		return nil, nil
	}
	if aq, ok := db.(AuditQueryAdapter); ok {
		return aq.GetEventByID(ctx, eventID)
	}
	recent, err := db.FetchRecentOutbox(ctx, 500)
	if err != nil {
		return nil, err
	}
	for i := range recent {
		if recent[i].EventID == eventID {
			cp := recent[i]
			return &cp, nil
		}
	}
	return nil, nil
}

// buildAuditWhereClause constructs a parameterized WHERE clause for SQLite, MySQL, or PostgreSQL.
func buildAuditWhereClause(
	dialect string,
	eqCol, eqVal string,
	searchCols []string,
	search string,
) (whereSQL string, args []any, nextIdx int) {
	var parts []string
	nextIdx = 1

	ph := func(idx int) string {
		if dialect == "postgres" {
			return fmt.Sprintf("$%d", idx)
		}
		return "?"
	}

	if eqCol != "" && eqVal != "" && !strings.EqualFold(eqVal, "ALL") {
		parts = append(parts, fmt.Sprintf("%s = %s", eqCol, ph(nextIdx)))
		args = append(args, eqVal)
		nextIdx++
	}
	if strings.TrimSpace(search) != "" && len(searchCols) > 0 {
		searchSQL, searchArgs := BuildSearchWhereClause(dialect, searchCols, nextIdx, search)
		if searchSQL != "" {
			parts = append(parts, searchSQL)
			args = append(args, searchArgs...)
			nextIdx += len(searchArgs)
		}
	}
	if len(parts) > 0 {
		whereSQL = " WHERE " + strings.Join(parts, " AND ")
	}
	return whereSQL, args, nextIdx
}

var (
	conflictSearchCols = []string{"table_name", "pk_value", "conflict_id", "event_id", "summary"}
	dlqSearchCols      = []string{"table_name", "pk_value", "error_msg", "dlq_id", "event_id"}
	eventSearchCols    = []string{"table_name", "pk_value", "event_id", "changed_cols_json", "origin_node_id"}
)

func filterConflictsInMemory(in []model.ConflictRecord, search string) []model.ConflictRecord {
	if search == "" {
		return in
	}
	needle := strings.ToLower(search)
	out := make([]model.ConflictRecord, 0, len(in))
	for _, c := range in {
		if strings.Contains(strings.ToLower(c.TableName), needle) ||
			strings.Contains(strings.ToLower(c.PKValue), needle) ||
			strings.Contains(strings.ToLower(c.ConflictID), needle) ||
			strings.Contains(strings.ToLower(c.EventID), needle) ||
			strings.Contains(strings.ToLower(c.Summary), needle) {
			out = append(out, c)
		}
	}
	return out
}

func filterDLQInMemory(in []model.DLQRecord, search string) []model.DLQRecord {
	if search == "" {
		return in
	}
	needle := strings.ToLower(search)
	out := make([]model.DLQRecord, 0, len(in))
	for _, d := range in {
		if strings.Contains(strings.ToLower(d.TableName), needle) ||
			strings.Contains(strings.ToLower(d.PKValue), needle) ||
			strings.Contains(strings.ToLower(d.ErrorMsg), needle) ||
			strings.Contains(strings.ToLower(d.DLQID), needle) ||
			strings.Contains(strings.ToLower(d.EventID), needle) {
			out = append(out, d)
		}
	}
	return out
}

func filterEventsInMemory(in []model.SyncEvent, op, search string) []model.SyncEvent {
	needle := strings.ToLower(search)
	out := make([]model.SyncEvent, 0, len(in))
	for _, e := range in {
		if op != "" && !strings.EqualFold(op, "ALL") && !strings.EqualFold(e.Op, op) {
			continue
		}
		if needle != "" {
			matched := strings.Contains(strings.ToLower(e.TableName), needle) ||
				strings.Contains(strings.ToLower(e.PKValue), needle) ||
				strings.Contains(strings.ToLower(e.EventID), needle) ||
				strings.Contains(strings.ToLower(e.OriginNodeID), needle)
			if !matched {
				for _, col := range e.ChangedCols {
					if strings.Contains(strings.ToLower(col), needle) {
						matched = true
						break
					}
				}
			}
			if !matched {
				continue
			}
		}
		out = append(out, e)
	}
	return out
}

func sliceConflictRecords(in []model.ConflictRecord, offset, limit int) []model.ConflictRecord {
	if offset >= len(in) {
		return []model.ConflictRecord{}
	}
	end := offset + limit
	if end > len(in) {
		end = len(in)
	}
	return in[offset:end]
}

func sliceDLQRecords(in []model.DLQRecord, offset, limit int) []model.DLQRecord {
	if offset >= len(in) {
		return []model.DLQRecord{}
	}
	end := offset + limit
	if end > len(in) {
		end = len(in)
	}
	return in[offset:end]
}

func sliceSyncEvents(in []model.SyncEvent, offset, limit int) []model.SyncEvent {
	if offset >= len(in) {
		return []model.SyncEvent{}
	}
	end := offset + limit
	if end > len(in) {
		end = len(in)
	}
	return in[offset:end]
}
