package transport

import (
	"bufio"
	"bytes"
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
	"github.com/treesync/treesync/internal/topology"
)

const (
	AuditRowsPath        = "/api/v1/sync/audit/rows"
	AuditRowsContentType = "application/x-ndjson"
	AuditRowsTimeout     = 3 * time.Minute
)

var ErrAuditRowsUnsupported = errors.New("peer does not support streamed audit rows")

type AuditRowsRequest struct {
	TableName     string `json:"table_name"`
	ScopeNodeID   string `json:"scope_node_id"`
	BucketIDs     []int  `json:"bucket_ids"`
	HashVersion   int    `json:"hash_version"`
	MaxFrameBytes int64  `json:"max_frame_bytes"`
}

type AuditStreamRow struct {
	PK   string          `json:"pk"`
	Hash string          `json:"hash"`
	Data json.RawMessage `json:"data"`
}

type AuditRowsSummary struct {
	NodeID      string              `json:"node_id"`
	HashVersion int                 `json:"hash_version"`
	Buckets     []model.AuditBucket `json:"buckets"`
}

type AuditRowsFrame struct {
	Row     *AuditStreamRow   `json:"row,omitempty"`
	Summary *AuditRowsSummary `json:"summary,omitempty"`
	Error   string            `json:"error,omitempty"`
	Limited bool              `json:"limited,omitempty"`
}

// StreamAuditRows applies the response budget to each uncompressed frame. An
// explicit summary is required, so EOF after a partial scan cannot verify a table.
func (c *PeerClient) StreamAuditRows(ctx context.Context, topo *topology.Topology, target, local *topology.Node,
	req AuditRowsRequest, visit func(AuditStreamRow) error,
) (*AuditRowsSummary, error) {
	client, err := c.clientFor(topo, target, local)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, AuditRowsTimeout)
	defer cancel()
	req.MaxFrameBytes = c.MaxBodyBytes()
	body, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(target.Endpoint, "/")+AuditRowsPath, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept-Encoding", "gzip")
	SignRequest(httpReq, c.secret, c.localNodeID, body)
	streamClient := *client
	streamClient.Timeout = 0 // The stream has its own context deadline.
	resp, err := streamClient.Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusMethodNotAllowed || resp.StatusCode == http.StatusNotImplemented {
		return nil, ErrAuditRowsUnsupported
	}
	if resp.StatusCode != http.StatusOK {
		message, err := ReadMaybeGzipLimited(resp.Body, resp.Header.Get("Content-Encoding"), min(req.MaxFrameBytes, 8192))
		if err != nil {
			return nil, err
		}
		return nil, &PeerHTTPError{PeerID: target.ID, StatusCode: resp.StatusCode, Body: strings.TrimSpace(string(message))}
	}
	if resp.Header.Get("Content-Type") != AuditRowsContentType {
		return nil, fmt.Errorf("node %s returned an invalid audit stream content type", target.ID)
	}
	var reader io.Reader = resp.Body
	if resp.Header.Get("Content-Encoding") == "gzip" {
		gz, err := gzip.NewReader(reader)
		if err != nil {
			return nil, err
		}
		defer gz.Close()
		reader = gz
	}
	return readAuditRows(reader, req.MaxFrameBytes, visit)
}

func readAuditRows(reader io.Reader, budget int64, visit func(AuditStreamRow) error) (*AuditRowsSummary, error) {
	scanner := bufio.NewScanner(reader)
	maxInt := int(^uint(0) >> 1)
	maxToken := int(min(budget, int64(maxInt-2))) + 2
	scanner.Buffer(make([]byte, min(32<<10, maxToken)), maxToken)
	var summary *AuditRowsSummary
	for scanner.Scan() {
		if summary != nil || int64(len(scanner.Bytes())) > budget {
			return nil, fmt.Errorf("audit stream contains data after its summary or exceeds the frame budget")
		}
		var frame AuditRowsFrame
		if err := json.Unmarshal(scanner.Bytes(), &frame); err != nil {
			return nil, err
		}
		switch {
		case frame.Error != "" && frame.Row == nil && frame.Summary == nil:
			if frame.Limited {
				return nil, fmt.Errorf("%s: %w", frame.Error, &PayloadTooLargeError{MaxBytes: budget})
			}
			return nil, errors.New(frame.Error)
		case frame.Row != nil && frame.Summary == nil && frame.Error == "":
			if frame.Row.Hash == "" || len(frame.Row.Data) == 0 {
				return nil, fmt.Errorf("audit stream row is missing a hash or payload")
			}
			if err := visit(*frame.Row); err != nil {
				return nil, err
			}
		case frame.Summary != nil && frame.Row == nil && frame.Error == "":
			summary = frame.Summary
		default:
			return nil, fmt.Errorf("invalid audit stream frame")
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if summary == nil {
		return nil, fmt.Errorf("audit stream ended without a summary: %w", io.ErrUnexpectedEOF)
	}
	return summary, nil
}
