package console

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/server"
)

const (
	auditReportTTL          = 15 * time.Minute
	maxRetainedAuditReports = 16
	maxRetainedAuditBytes   = 2 << 30
	auditReportPath         = "/api/v1/reconcile/reports/"
)

type retainedAuditReport struct {
	file    *server.AuditDetails
	bytes   int64
	expires time.Time
	timer   *time.Timer
	refs    int
	removed bool
}

type auditReportCache struct {
	mu      sync.Mutex
	closed  bool
	files   map[string]*retainedAuditReport
	bytes   int64
	builds  atomic.Int32
	readers atomic.Int32
}

func (c *auditReportCache) publish(file *server.AuditDetails, size int64) string {
	var toClose []*server.AuditDetails
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		if file != nil {
			file.Close()
		}
		return ""
	}
	if c.files == nil {
		c.files = make(map[string]*retainedAuditReport)
	}
	for len(c.files) >= maxRetainedAuditReports || c.bytes+size > maxRetainedAuditBytes {
		var oldestID string
		var oldestTime time.Time
		for id, entry := range c.files {
			if oldestID == "" || entry.expires.Before(oldestTime) {
				oldestID, oldestTime = id, entry.expires
			}
		}
		if oldestID == "" {
			break
		}
		if f := c.removeLocked(oldestID); f != nil {
			toClose = append(toClose, f)
		}
	}
	id := uuid.NewString()
	entry := &retainedAuditReport{file: file, bytes: size, expires: time.Now().Add(auditReportTTL)}
	c.files[id] = entry
	c.bytes += size
	entry.timer = time.AfterFunc(auditReportTTL, func() { c.remove(id) })
	c.mu.Unlock()
	for _, f := range toClose {
		f.Close()
	}
	return id
}

func (c *auditReportCache) removeLocked(id string) *server.AuditDetails {
	if entry := c.files[id]; entry != nil {
		delete(c.files, id)
		c.bytes -= entry.bytes
		entry.timer.Stop()
		entry.removed = true
		if entry.refs == 0 {
			return entry.file
		}
	}
	return nil
}

func (c *auditReportCache) acquire(id string) *retainedAuditReport {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	entry := c.files[id]
	if entry == nil || !time.Now().Before(entry.expires) {
		return nil
	}
	entry.refs++
	return entry
}

func (c *auditReportCache) release(entry *retainedAuditReport) {
	if entry == nil {
		return
	}
	c.mu.Lock()
	entry.refs--
	shouldClose := entry.removed && entry.refs == 0
	c.mu.Unlock()
	if shouldClose {
		entry.file.Close()
	}
}

func (c *auditReportCache) remove(id string) {
	c.mu.Lock()
	f := c.removeLocked(id)
	c.mu.Unlock()
	if f != nil {
		f.Close()
	}
}

func (c *auditReportCache) close() {
	c.mu.Lock()
	c.closed = true
	toClose := make([]*server.AuditDetails, 0, len(c.files))
	for id := range c.files {
		if f := c.removeLocked(id); f != nil {
			toClose = append(toClose, f)
		}
	}
	c.mu.Unlock()
	for _, f := range toClose {
		f.Close()
	}
}

func (s *Server) writePagedAudit(w http.ResponseWriter, r *http.Request,
	compare func(*server.AuditDetails) ([]*model.AuditReport, any, error),
) {
	w.Header().Set("Cache-Control", "no-store")
	if s.auditReports.builds.Add(1) > 2 {
		s.auditReports.builds.Add(-1)
		http.Error(w, "too many active audit report builds", http.StatusTooManyRequests)
		return
	}
	defer s.auditReports.builds.Add(-1)
	var (
		file *server.AuditDetails
		err  error
	)
	if root := s.mgr.RootAgent(); root != nil {
		file, err = root.OpenAuditDetails(r.Context())
	} else {
		file, err = server.OpenAuditDetails(r.Context())
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	published := false
	defer func() {
		if !published {
			file.Close()
		}
	}()
	tables, report, err := compare(file)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	var drifted []*model.AuditReport
	for _, table := range tables {
		if !table.Consistent {
			drifted = append(drifted, table)
		}
	}
	var publishedID string
	if len(drifted) != 0 {
		size, err := file.Seal()
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		if size > maxRetainedAuditBytes {
			writeErr(w, http.StatusInsufficientStorage, errors.New("audit details exceed the report cache budget"))
			return
		}
		if r.Context().Err() != nil {
			return
		}
		publishedID = s.auditReports.publish(file, size)
		published = true
		for _, table := range drifted {
			table.DetailID = publishedID
		}
	}
	encoded, mErr := json.Marshal(report)
	if mErr != nil {
		if publishedID != "" {
			s.auditReports.remove(publishedID)
		}
		writeErr(w, http.StatusInternalServerError, mErr)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	if _, wErr := w.Write(encoded); wErr != nil && publishedID != "" {
		s.auditReports.remove(publishedID)
	}
}

func (s *Server) handleAuditReportDetails(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	q := r.URL.Query()
	table := q.Get("table")
	if table == "" || len(q.Get("q")) > 1024 {
		http.Error(w, "invalid audit report query", http.StatusBadRequest)
		return
	}
	if s.auditReports.readers.Add(1) > 4 {
		s.auditReports.readers.Add(-1)
		http.Error(w, "too many active audit report readers", http.StatusTooManyRequests)
		return
	}
	defer s.auditReports.readers.Add(-1)
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	value, status, err := s.readAuditReportDetails(ctx, r, table)
	if err != nil {
		writeErr(w, status, err)
		return
	}
	writeJSON(w, http.StatusOK, value)
}

func (s *Server) readAuditReportDetails(ctx context.Context, r *http.Request, table string) (any, int, error) {
	entry := s.auditReports.acquire(r.PathValue("id"))
	if entry == nil {
		return nil, http.StatusGone, errors.New("对账报告已失效，请重新对账")
	}
	defer s.auditReports.release(entry)
	if raw := r.PathValue("row"); raw != "" {
		id, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || id < 1 {
			return nil, http.StatusBadRequest, errors.New("invalid audit row id")
		}
		row, err := entry.file.Row(ctx, table, id)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, http.StatusNotFound, errors.New("audit row not found")
		}
		return row, http.StatusInternalServerError, err
	}
	q := r.URL.Query()
	page, size, kind := 1, 20, 0
	for _, option := range []struct {
		name   string
		target *int
		lo, hi int
	}{{"page", &page, 1, 1_000_000_000}, {"page_size", &size, 1, 100}, {"kind", &kind, 0, int(server.AuditExtra)}} {
		if q.Has(option.name) {
			value, err := strconv.Atoi(q.Get(option.name))
			if err != nil || value < option.lo || value > option.hi {
				return nil, http.StatusBadRequest, errors.New("invalid audit pagination")
			}
			*option.target = value
		}
	}
	result, err := entry.file.Page(ctx, table, server.AuditDifferenceKind(kind), strings.TrimSpace(q.Get("q")), page, size)
	return result, http.StatusInternalServerError, err
}

func (s *Server) handleDiscardAuditReport(w http.ResponseWriter, r *http.Request) {
	s.auditReports.remove(r.PathValue("id"))
	w.WriteHeader(http.StatusNoContent)
}
