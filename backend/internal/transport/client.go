package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/topology"
)

// PeerClient handles authenticated, compressed HTTP communication between TreeSync nodes,
// supporting direct connections, SSH bastion tunnels, and strict asymmetric firewall enforcement.
type PeerClient struct {
	localNodeID     string
	secret          string
	enforceFirewall bool
	directClient    *http.Client

	bastionMu      sync.Mutex
	bastionClients map[string]*http.Client
	bastionDialers map[string]*BastionDialer
}

// NewPeerClient constructs a PeerClient for localNodeID.
func NewPeerClient(localNodeID, secret string, enforceFirewall bool) *PeerClient {
	return &PeerClient{
		localNodeID:     localNodeID,
		secret:          secret,
		enforceFirewall: enforceFirewall,
		directClient: &http.Client{
			Timeout: 12 * time.Second,
			Transport: &http.Transport{
				DialContext: (&net.Dialer{
					Timeout:   4 * time.Second,
					KeepAlive: 30 * time.Second,
				}).DialContext,
			},
		},
		bastionClients: make(map[string]*http.Client),
		bastionDialers: make(map[string]*BastionDialer),
	}
}

// Close releases any cached SSH bastion connections.
func (c *PeerClient) Close() {
	c.bastionMu.Lock()
	defer c.bastionMu.Unlock()
	for _, d := range c.bastionDialers {
		_ = d.Close()
	}
	c.bastionDialers = map[string]*BastionDialer{}
	c.bastionClients = map[string]*http.Client{}
}

func (c *PeerClient) clientFor(topo *topology.Topology, target *topology.Node, localNode *topology.Node) (*http.Client, error) {
	if target == nil {
		return nil, fmt.Errorf("target node is nil")
	}
	if !target.Online {
		return nil, fmt.Errorf("target node %s is offline", target.ID)
	}

	useBastion := false
	var bastionCfg topology.BastionConfig

	if localNode != nil && localNode.TransportMode == topology.TransportSSHBastion && localNode.Bastion.Enabled && localNode.ParentID == target.ID {
		useBastion = true
		bastionCfg = localNode.Bastion
	}

	if c.enforceFirewall && topo != nil {
		dec := topo.CheckAsymmetricNetworkPolicy(c.localNodeID, target.ID)
		if !dec.Allowed {
			return nil, fmt.Errorf("firewall denied dial %s -> %s: %s", c.localNodeID, target.ID, dec.Reason)
		}
		if dec.RequireBastion && !useBastion {
			return nil, fmt.Errorf("firewall requires SSH bastion tunnel for %s -> %s (%s)", c.localNodeID, target.ID, dec.Reason)
		}
	}

	if !useBastion {
		return c.directClient, nil
	}

	key := fmt.Sprintf("%s:%d:%s", bastionCfg.Host, bastionCfg.Port, bastionCfg.Username)
	c.bastionMu.Lock()
	defer c.bastionMu.Unlock()
	if hc, ok := c.bastionClients[key]; ok {
		return hc, nil
	}
	dialer := NewBastionDialer(bastionCfg)
	hc := &http.Client{
		Timeout: 20 * time.Second,
		Transport: &http.Transport{
			DialContext: dialer.DialContext,
		},
	}
	c.bastionDialers[key] = dialer
	c.bastionClients[key] = hc
	return hc, nil
}

func (c *PeerClient) doJSON(ctx context.Context, topo *topology.Topology, target, local *topology.Node, method, path string, reqBody any, respOut any) error {
	hc, err := c.clientFor(topo, target, local)
	if err != nil {
		return err
	}
	baseURL := strings.TrimRight(target.Endpoint, "/")
	fullURL := baseURL + path

	var rawBody []byte
	var sendBody []byte
	compressed := false
	if reqBody != nil {
		rawBody, err = json.Marshal(reqBody)
		if err != nil {
			return err
		}
		if len(rawBody) > 1024 {
			if gz, gzErr := GzipCompress(rawBody); gzErr == nil {
				sendBody = gz
				compressed = true
			}
		}
		if !compressed {
			sendBody = rawBody
		}
	}

	req, err := http.NewRequestWithContext(ctx, method, fullURL, bytes.NewReader(sendBody))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept-Encoding", "gzip")
	if compressed {
		req.Header.Set("Content-Encoding", "gzip")
	}
	SignRequest(req, c.secret, c.localNodeID, rawBody)

	resp, err := hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	bodyBytes, err := ReadMaybeGzip(resp.Body, resp.Header.Get("Content-Encoding"))
	if err != nil {
		return err
	}
	if resp.StatusCode >= 400 {
		return fmt.Errorf("peer %s returned HTTP %d: %s", target.ID, resp.StatusCode, strings.TrimSpace(string(bodyBytes)))
	}
	if respOut != nil && len(bodyBytes) > 0 {
		return json.Unmarshal(bodyBytes, respOut)
	}
	return nil
}

// Pull fetches incremental events routed to c.localNodeID from target.
func (c *PeerClient) Pull(ctx context.Context, topo *topology.Topology, target, local *topology.Node, afterSeq int64, limit int) (*model.PullResponse, error) {
	q := url.Values{}
	q.Set("for_node", c.localNodeID)
	q.Set("after_seq", strconv.FormatInt(afterSeq, 10))
	q.Set("limit", strconv.Itoa(limit))

	var out model.PullResponse
	if err := c.doJSON(ctx, topo, target, local, http.MethodGet, "/api/v1/sync/pull?"+q.Encode(), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Push sends a batch of SyncEvents to target.
func (c *PeerClient) Push(ctx context.Context, topo *topology.Topology, target, local *topology.Node, events []model.SyncEvent) (*model.PushResponse, error) {
	var out model.PushResponse
	payload := model.PushRequest{
		FromNodeID: c.localNodeID,
		Events:     events,
	}
	if err := c.doJSON(ctx, topo, target, local, http.MethodPost, "/api/v1/sync/push", payload, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// PushConfig propagates a new versioned ClusterConfig down to target for zero-downtime hot reload.
func (c *PeerClient) PushConfig(ctx context.Context, topo *topology.Topology, target, local *topology.Node, cfg *model.ClusterConfig) error {
	return c.doJSON(ctx, topo, target, local, http.MethodPost, "/api/v1/sync/config/apply", cfg, nil)
}

// FetchSnapshotPage pulls one page of scoped initial snapshot rows from target.
func (c *PeerClient) FetchSnapshotPage(ctx context.Context, topo *topology.Topology, target, local *topology.Node, tableName, forNode, afterPK string, limit int) (*model.SnapshotPage, error) {
	q := url.Values{}
	q.Set("table", tableName)
	q.Set("for_node", forNode)
	q.Set("after_pk", afterPK)
	q.Set("limit", strconv.Itoa(limit))
	var out model.SnapshotPage
	if err := c.doJSON(ctx, topo, target, local, http.MethodGet, "/api/v1/sync/snapshot?"+q.Encode(), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// AuditBucketsRequest requests 16-bucket Merkle checksums from target for consistency verification.
type AuditBucketsRequest struct {
	TableName        string `json:"table_name"`
	ScopeNodeID      string `json:"scope_node_id"`
	IncludeRowHashes bool   `json:"include_row_hashes"`
}

type AuditBucketsResponse struct {
	NodeID  string                    `json:"node_id"`
	Buckets []model.AuditBucket       `json:"buckets"`
	Rows    map[string]map[string]any `json:"rows,omitempty"`
}

func (c *PeerClient) FetchAuditBuckets(ctx context.Context, topo *topology.Topology, target, local *topology.Node, req AuditBucketsRequest) (*AuditBucketsResponse, error) {
	var out AuditBucketsResponse
	if err := c.doJSON(ctx, topo, target, local, http.MethodPost, "/api/v1/sync/audit/buckets", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Health pings target's health endpoint.
func (c *PeerClient) Health(ctx context.Context, topo *topology.Topology, target, local *topology.Node) (*model.NodeRuntimeStats, error) {
	var out model.NodeRuntimeStats
	if err := c.doJSON(ctx, topo, target, local, http.MethodGet, "/api/v1/sync/health", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// FetchConflicts fetches conflict records from a remote node (control-plane federation).
func (c *PeerClient) FetchConflicts(ctx context.Context, topo *topology.Topology, target, local *topology.Node, status string) ([]model.ConflictRecord, error) {
	q := url.Values{}
	if status != "" {
		q.Set("status", status)
	}
	var out struct {
		Conflicts []model.ConflictRecord `json:"conflicts"`
	}
	if err := c.doJSON(ctx, topo, target, local, http.MethodGet, "/api/v1/sync/conflicts?"+q.Encode(), nil, &out); err != nil {
		return nil, err
	}
	return out.Conflicts, nil
}

// ResolveRemoteConflict resolves a manual conflict on a remote node.
func (c *PeerClient) ResolveRemoteConflict(ctx context.Context, topo *topology.Topology, target, local *topology.Node, conflictID, choice string, customData map[string]any) (*model.SyncEvent, error) {
	req := map[string]any{"conflict_id": conflictID, "choice": choice, "custom_data": customData}
	var out struct {
		Event *model.SyncEvent `json:"event"`
	}
	if err := c.doJSON(ctx, topo, target, local, http.MethodPost, "/api/v1/sync/conflicts/resolve", req, &out); err != nil {
		return nil, err
	}
	return out.Event, nil
}

// FetchDLQ fetches DLQ records from a remote node.
func (c *PeerClient) FetchDLQ(ctx context.Context, topo *topology.Topology, target, local *topology.Node, status string) ([]model.DLQRecord, error) {
	q := url.Values{}
	if status != "" {
		q.Set("status", status)
	}
	var out struct {
		Items []model.DLQRecord `json:"items"`
	}
	if err := c.doJSON(ctx, topo, target, local, http.MethodGet, "/api/v1/sync/dlq?"+q.Encode(), nil, &out); err != nil {
		return nil, err
	}
	return out.Items, nil
}

// RetryRemoteDLQ retries a quarantined DLQ record on a remote node.
func (c *PeerClient) RetryRemoteDLQ(ctx context.Context, topo *topology.Topology, target, local *topology.Node, dlqID string) error {
	return c.doJSON(ctx, topo, target, local, http.MethodPost, "/api/v1/sync/dlq/retry", map[string]string{"dlq_id": dlqID}, nil)
}

// DismissRemoteDLQ dismisses a DLQ record on a remote node.
func (c *PeerClient) DismissRemoteDLQ(ctx context.Context, topo *topology.Topology, target, local *topology.Node, dlqID string) error {
	return c.doJSON(ctx, topo, target, local, http.MethodPost, "/api/v1/sync/dlq/dismiss", map[string]string{"dlq_id": dlqID}, nil)
}

// FetchEvents fetches recent outbox events from a remote node.
func (c *PeerClient) FetchEvents(ctx context.Context, topo *topology.Topology, target, local *topology.Node, limit int) ([]model.SyncEvent, error) {
	q := url.Values{}
	q.Set("limit", strconv.Itoa(limit))
	var out struct {
		Events []model.SyncEvent `json:"events"`
	}
	if err := c.doJSON(ctx, topo, target, local, http.MethodGet, "/api/v1/sync/events?"+q.Encode(), nil, &out); err != nil {
		return nil, err
	}
	return out.Events, nil
}

// TriggerRemoteSync asks a remote node to run one immediate capture + sync cycle.
func (c *PeerClient) TriggerRemoteSync(ctx context.Context, topo *topology.Topology, target, local *topology.Node) error {
	return c.doJSON(ctx, topo, target, local, http.MethodPost, "/api/v1/sync/trigger", nil, nil)
}

// ApplySnapshotPageRequest pushes a scoped snapshot page top-down from parent/group to a descendant node.
type ApplySnapshotPageRequest struct {
	OriginNodeID string              `json:"origin_node_id"`
	OriginLevel  int                 `json:"origin_level"`
	Page         *model.SnapshotPage `json:"page"`
}

// PushSnapshotPage sends one scoped snapshot page top-down to target (firewall-compliant when child cannot dial group!).
func (c *PeerClient) PushSnapshotPage(ctx context.Context, topo *topology.Topology, target, local *topology.Node, req ApplySnapshotPageRequest) (int, error) {
	var out struct {
		AppliedRows int `json:"applied_rows"`
	}
	err := c.doJSON(ctx, topo, target, local, http.MethodPost, "/api/v1/sync/snapshot/apply", req, &out)
	return out.AppliedRows, err
}

// RemoteTableRowsResponse carries queried rows and column schema for a configured sync table on a remote node.
type RemoteTableRowsResponse struct {
	NodeID  string           `json:"node_id"`
	Table   string           `json:"table"`
	PKCol   string           `json:"pk_col"`
	Columns []string         `json:"columns"`
	Rows    []map[string]any `json:"rows"`
}

func (c *PeerClient) FetchRemoteTableRows(ctx context.Context, topo *topology.Topology, target, local *topology.Node, tableName string) (*RemoteTableRowsResponse, error) {
	q := url.Values{}
	q.Set("table", tableName)
	var out RemoteTableRowsResponse
	if err := c.doJSON(ctx, topo, target, local, http.MethodGet, "/api/v1/sync/table/rows?"+q.Encode(), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *PeerClient) UpsertRemoteTableRow(ctx context.Context, topo *topology.Topology, target, local *topology.Node, tableName string, row map[string]any) error {
	q := url.Values{}
	q.Set("table", tableName)
	return c.doJSON(ctx, topo, target, local, http.MethodPost, "/api/v1/sync/table/rows?"+q.Encode(), row, nil)
}

func (c *PeerClient) DeleteRemoteTableRow(ctx context.Context, topo *topology.Topology, target, local *topology.Node, tableName, pk string) error {
	q := url.Values{}
	q.Set("table", tableName)
	q.Set("pk", pk)
	return c.doJSON(ctx, topo, target, local, http.MethodDelete, "/api/v1/sync/table/rows?"+q.Encode(), nil, nil)
}

// TriggerRemoteSnapshot asks a remote node to pull a full scoped snapshot of tableName from sourceNodeID.
func (c *PeerClient) TriggerRemoteSnapshot(ctx context.Context, topo *topology.Topology, target, local *topology.Node, tableName, sourceNodeID string) (int, error) {
	var out struct {
		AppliedRows int `json:"applied_rows"`
	}
	err := c.doJSON(ctx, topo, target, local, http.MethodPost, "/api/v1/sync/snapshot/bootstrap", map[string]string{
		"table_name":     tableName,
		"source_node_id": sourceNodeID,
	}, &out)
	return out.AppliedRows, err
}
