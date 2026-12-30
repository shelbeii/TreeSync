package server

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/reconcile"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/transport"
)

const maxConcurrentAuditStreams = 2

func (a *NodeAgent) supportsAuditStream() bool {
	switch a.Engine.DB().(type) {
	case *storage.SQLiteAdapter, *storage.PostgresAdapter, *storage.MySQLAdapter:
		return true
	default:
		return false
	}
}

func (a *NodeAgent) readAuditStream(ctx context.Context, req transport.AuditRowsRequest, visit func(transport.AuditStreamRow) error) (*transport.AuditRowsSummary, error) {
	if !a.supportsAuditStream() {
		return nil, transport.ErrAuditRowsUnsupported
	}
	cfg, rule, _ := a.Engine.SnapshotRule(req.TableName)
	if cfg == nil || cfg.Topology == nil || cfg.Topology.Nodes[req.ScopeNodeID] == nil || rule == nil {
		return nil, fmt.Errorf("audit requires a table rule and a known scope node")
	}
	if a.auditStreams.Add(1) > maxConcurrentAuditStreams {
		a.auditStreams.Add(-1)
		return nil, fmt.Errorf("audit read limit reached")
	}
	defer a.auditStreams.Add(-1)
	lease := a.LeaseGuard()
	var term int64
	if lease != nil {
		term = lease.FencingTerm()
	}
	check := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !a.IsOnline() || a.Engine.Config() != cfg || a.Engine.PersistedConfigVersion() > cfg.Version ||
			a.LeaseGuard() != lease || (lease != nil && (!lease.IsLeader() || lease.FencingTerm() != term)) {
			return fmt.Errorf("audit read view changed during scan")
		}
		return nil
	}
	if err := check(); err != nil {
		return nil, err
	}
	selected := make(map[int]bool, len(req.BucketIDs))
	for _, id := range req.BucketIDs {
		selected[id] = true
	}
	buckets, err := reconcile.StreamScopedAuditRows(ctx, a.Engine.DB(), cfg.Topology, rule, a.Engine.NodeID(),
		req.ScopeNodeID, req.HashVersion, selected, func(pk, hash string, row map[string]any) error {
			if err := check(); err != nil {
				return err
			}
			payload, err := json.Marshal(row)
			if err != nil {
				return err
			}
			return visit(transport.AuditStreamRow{PK: pk, Hash: hash, Data: payload})
		})
	if err != nil {
		return nil, err
	}
	if err := check(); err != nil {
		return nil, err
	}
	return &transport.AuditRowsSummary{NodeID: a.Engine.NodeID(), HashVersion: req.HashVersion, Buckets: buckets}, nil
}

func (a *NodeAgent) handleAuditRows(w http.ResponseWriter, r *http.Request) {
	body, ok := a.readVerifiedBody(w, r)
	if !ok || !a.authorizeInbound(w, r, "", true) {
		return
	}
	if !a.supportsAuditStream() {
		http.Error(w, "streamed audit requires a consistent read adapter", http.StatusNotImplemented)
		return
	}
	var req transport.AuditRowsRequest
	if err := model.DecodeJSONPreserveNumbers(body, &req); err != nil ||
		req.HashVersion < reconcile.HashVersion1 || req.HashVersion > reconcile.HashVersion2 || len(req.BucketIDs) > reconcile.DefaultBucketCount {
		http.Error(w, "invalid audit request", http.StatusBadRequest)
		return
	}
	for _, id := range req.BucketIDs {
		if id < 0 || id >= reconcile.DefaultBucketCount {
			http.Error(w, "invalid audit bucket", http.StatusBadRequest)
			return
		}
	}
	budget := a.maxBodyBytes()
	if req.MaxFrameBytes > 0 {
		budget = min(budget, req.MaxFrameBytes)
	}
	ctx, cancel := context.WithTimeout(r.Context(), transport.AuditRowsTimeout)
	defer cancel()

	w.Header().Set("Content-Type", transport.AuditRowsContentType)
	w.Header().Set("Vary", "Accept-Encoding")
	var output io.Writer = w
	var gz *gzip.Writer
	if strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
		w.Header().Set("Content-Encoding", "gzip")
		gz, _ = gzip.NewWriterLevel(w, gzip.BestSpeed)
		output = gz
	}
	// Start the response even when the first selected row is late in the scan.
	w.WriteHeader(http.StatusOK)
	response := http.NewResponseController(w)
	if deadline, ok := ctx.Deadline(); ok {
		_ = response.SetWriteDeadline(deadline)
		defer func() { _ = response.SetWriteDeadline(time.Time{}) }()
	}
	if gz != nil {
		// Registered AFTER SetWriteDeadline cleanup so LIFO closes/flushes gzip while the write deadline is still active!
		defer gz.Close()
	}
	_ = response.Flush()
	writer := bufio.NewWriterSize(output, 64<<10)
	write := func(frame transport.AuditRowsFrame) error {
		encoded, err := json.Marshal(frame)
		if err != nil {
			return err
		}
		if int64(len(encoded)) > budget {
			return &transport.PayloadTooLargeError{MaxBytes: budget}
		}
		if _, err := writer.Write(encoded); err != nil {
			return err
		}
		return writer.WriteByte('\n')
	}
	summary, err := a.readAuditStream(ctx, req, func(row transport.AuditStreamRow) error {
		if err := write(transport.AuditRowsFrame{Row: &row}); err != nil {
			return fmt.Errorf("audit row %q: %w", row.PK, err)
		}
		return nil
	})
	if err == nil {
		err = write(transport.AuditRowsFrame{Summary: summary})
	}
	if err != nil {
		var limited *transport.PayloadTooLargeError
		_ = write(transport.AuditRowsFrame{Error: err.Error(), Limited: errors.As(err, &limited)})
	}
	_ = writer.Flush()
}
