package transport

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/topology"
)

func (c *PeerClient) clientForGraph(graph *topology.GraphTopology, edge *topology.SyncEdge, target, local *topology.GraphNode) (*http.Client, error) {
	if target == nil {
		return nil, fmt.Errorf("target graph node is nil")
	}
	if !target.Online {
		return nil, fmt.Errorf("target graph node %s is offline", target.ID)
	}

	isThirdParty := edge == nil || (c.localNodeID != edge.SourceNodeID && c.localNodeID != edge.TargetNodeID)
	useBastion := false
	var bastionCfg topology.BastionConfig
	if edge != nil && edge.TransportMode == topology.TransportSSHBastion && edge.Bastion.Enabled {
		// Scope the edge's SSH bastion strictly to the remote (non-dialer) side of that edge
		// so Control Plane audits on edge.SourceNodeID do not wrongly tunnel through target's bastion.
		// On DialMutual edges, either endpoint dialing the other uses edge.Bastion.
		if edge.DialDirection == topology.DialMutual {
			if (c.localNodeID == edge.SourceNodeID && target.ID == edge.TargetNodeID) ||
				(c.localNodeID == edge.TargetNodeID && target.ID == edge.SourceNodeID) ||
				(isThirdParty && target.ID == edge.TargetNodeID) {
				useBastion = true
				bastionCfg = edge.Bastion
			}
		} else {
			remoteSide := edge.TargetNodeID
			if edge.DialDirection == topology.DialTargetToSource {
				remoteSide = edge.SourceNodeID
			}
			if target.ID == remoteSide {
				useBastion = true
				bastionCfg = edge.Bastion
			}
		}
	}

	resolveIncidentBastion := func(onlyWhenNoDirect bool) (topology.BastionConfig, bool) {
		if graph == nil {
			return topology.BastionConfig{}, false
		}
		var fallbackBastion *topology.BastionConfig
		var zoneBastion *topology.BastionConfig
		localZone := ""
		if local != nil {
			localZone = local.NetworkZone
		}
		for _, inc := range graph.IncidentEdges(target.ID) {
			if inc == nil || !inc.Enabled {
				continue
			}
			if onlyWhenNoDirect && inc.TransportMode != topology.TransportSSHBastion &&
				((inc.SourceNodeID == c.localNodeID && inc.TargetNodeID == target.ID) ||
					(inc.TargetNodeID == c.localNodeID && inc.SourceNodeID == target.ID)) {
				// An explicit enabled direct edge exists between local and target; do not force bastion.
				return topology.BastionConfig{}, false
			}
			if inc.TransportMode != topology.TransportSSHBastion || !inc.Bastion.Enabled {
				continue
			}
			var matchRemote bool
			var dialerSide string
			if inc.DialDirection == topology.DialMutual {
				if target.ID == inc.TargetNodeID {
					matchRemote = true
					dialerSide = inc.SourceNodeID
				} else if target.ID == inc.SourceNodeID {
					matchRemote = true
					dialerSide = inc.TargetNodeID
				}
			} else {
				remoteSide := inc.TargetNodeID
				dialerSide = inc.SourceNodeID
				if inc.DialDirection == topology.DialTargetToSource {
					remoteSide = inc.SourceNodeID
					dialerSide = inc.TargetNodeID
				}
				matchRemote = target.ID == remoteSide
			}
			if !matchRemote {
				continue
			}
			bCopy := inc.Bastion
			if dialerSide == c.localNodeID {
				return bCopy, true
			}
			if zoneBastion == nil && localZone != "" {
				if dialNode, ok := graph.GetNode(dialerSide); ok && dialNode.NetworkZone == localZone {
					zoneBastion = &bCopy
				}
			}
			if fallbackBastion == nil {
				fallbackBastion = &bCopy
			}
		}
		if zoneBastion != nil {
			return *zoneBastion, true
		}
		if fallbackBastion != nil {
			return *fallbackBastion, true
		}
		return topology.BastionConfig{}, false
	}

	if c.enforceFirewall && graph != nil {
		dec := graph.CheckZonePolicy(c.localNodeID, target.ID)
		if !dec.Allowed {
			return nil, &PolicyBlockedError{
				FromNodeID: c.localNodeID,
				ToNodeID:   target.ID,
				Reason:     dec.Reason,
			}
		}
		if isThirdParty && dec.RequireBastion && !useBastion {
			if b, ok := resolveIncidentBastion(false); ok {
				useBastion = true
				bastionCfg = b
			}
		}
		if dec.RequireBastion && !useBastion {
			return nil, &PolicyBlockedError{
				FromNodeID:     c.localNodeID,
				ToNodeID:       target.ID,
				RequireBastion: true,
				Reason:         dec.Reason,
			}
		}
	}
	// Even when enforce_firewall=false or ZonePolicies is empty, Graph RPCs passing edge==nil
	// (PushConfigGraph, HealthGraph, FetchSchemasGraph, SetEdgeCheckpointGraph, federation) MUST
	// still route through target's configured incident SSH bastion when no direct edge connects them!
	if !useBastion && edge == nil && graph != nil {
		if b, ok := resolveIncidentBastion(true); ok {
			useBastion = true
			bastionCfg = b
		}
	}

	if !useBastion {
		if edge != nil {
			if factory, ok := lookupCustomDialer(edge.TransportMode); ok {
				cKey := string(edge.TransportMode) + ":edge:" + edge.ID
				c.bastionMu.Lock()
				if c.closed {
					c.bastionMu.Unlock()
					return nil, net.ErrClosed
				}
				if hc, exists := c.customClients[cKey]; exists {
					c.bastionMu.Unlock()
					return hc, nil
				}
				epoch := c.tlsEpoch
				var tlsClone *tls.Config
				if c.tlsConfig != nil {
					tlsClone = c.tlsConfig.Clone()
				}
				c.bastionMu.Unlock()
				dialFn, err := factory(local.ToLegacyNode(), target.ToLegacyNode())
				if err != nil {
					return nil, fmt.Errorf("custom dialer %s for edge %s: %w", edge.TransportMode, edge.ID, err)
				}
				hc := &http.Client{
					Timeout:       20 * time.Second,
					CheckRedirect: disallowRedirects,
					Transport: &http.Transport{
						DialContext:           dialFn,
						TLSClientConfig:       tlsClone,
						MaxIdleConns:          64,
						MaxIdleConnsPerHost:   16,
						IdleConnTimeout:       90 * time.Second,
						TLSHandshakeTimeout:   8 * time.Second,
						ResponseHeaderTimeout: 0,
					},
				}
				c.bastionMu.Lock()
				if c.closed {
					c.bastionMu.Unlock()
					hc.CloseIdleConnections()
					return nil, net.ErrClosed
				}
				if c.tlsEpoch != epoch {
					// SetTLSConfig rotated TLS while factory was running; do not cache stale TLS client.
					c.bastionMu.Unlock()
					return hc, nil
				}
				if existing, exists := c.customClients[cKey]; exists {
					c.bastionMu.Unlock()
					hc.CloseIdleConnections()
					return existing, nil
				}
				c.customClients[cKey] = hc
				c.bastionMu.Unlock()
				return hc, nil
			}
		}
		return c.getDirectClient(), nil
	}

	key := bastionCacheKey("edge:", bastionCfg)
	c.bastionMu.Lock()
	defer c.bastionMu.Unlock()
	if c.closed {
		return nil, net.ErrClosed
	}
	if hc, ok := c.bastionClients[key]; ok {
		return hc, nil
	}
	var tlsClone *tls.Config
	if c.tlsConfig != nil {
		tlsClone = c.tlsConfig.Clone()
	}
	dialer := NewBastionDialer(bastionCfg)
	hc := &http.Client{
		Timeout:       20 * time.Second,
		CheckRedirect: disallowRedirects,
		Transport: &http.Transport{
			DialContext:           dialer.DialContext,
			TLSClientConfig:       tlsClone,
			MaxIdleConns:          64,
			MaxIdleConnsPerHost:   16,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   8 * time.Second,
			ResponseHeaderTimeout: 0,
		},
	}
	c.bastionDialers[key] = dialer
	c.bastionClients[key] = hc
	return hc, nil
}

func (c *PeerClient) doJSONGraph(ctx context.Context, graph *topology.GraphTopology, edge *topology.SyncEdge, target, local *topology.GraphNode, method, path string, reqBody any, respOut any) error {
	hc, err := c.clientForGraph(graph, edge, target, local)
	if err != nil {
		return err
	}
	return c.doJSONWithClient(ctx, hc, target.ID, target.Endpoint, method, path, reqBody, respOut)
}

func (c *PeerClient) doJSONGraphLong(ctx context.Context, graph *topology.GraphTopology, edge *topology.SyncEdge, target, local *topology.GraphNode, method, path string, reqBody any, respOut any) error {
	hc, err := c.clientForGraph(graph, edge, target, local)
	if err != nil {
		return err
	}
	return c.doJSONWithClient(ctx, longOpHTTPClient(hc), target.ID, target.Endpoint, method, path, reqBody, respOut)
}

// FetchAuditBucketsGraph fetches 16-bucket Merkle checksums from a Graph node honoring edge bastion and ZonePolicy.
func (c *PeerClient) FetchAuditBucketsGraph(ctx context.Context, graph *topology.GraphTopology, edge *topology.SyncEdge, target, local *topology.GraphNode, req AuditBucketsRequest) (*AuditBucketsResponse, error) {
	var out AuditBucketsResponse
	if err := c.doJSONGraphLong(ctx, graph, edge, target, local, http.MethodPost, "/api/v1/sync/audit/buckets", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// FetchRowMetaBatchGraph fetches sidecar _sync_row_meta entries (including tombstones) from a Graph node
// honoring edge SSH bastion tunnels and ZonePolicy.
func (c *PeerClient) FetchRowMetaBatchGraph(ctx context.Context, graph *topology.GraphTopology, edge *topology.SyncEdge, target, local *topology.GraphNode, tableName string, pkValues []string) (map[string]*conflict.RowMeta, error) {
	if len(pkValues) == 0 {
		return map[string]*conflict.RowMeta{}, nil
	}
	var out RowMetaBatchResponse
	req := RowMetaBatchRequest{TableName: tableName, PKValues: pkValues}
	if err := c.doJSONGraph(ctx, graph, edge, target, local, http.MethodPost, "/api/v1/sync/row-meta/batch", req, &out); err != nil {
		return nil, err
	}
	if out.Metas == nil {
		return map[string]*conflict.RowMeta{}, nil
	}
	return out.Metas, nil
}

// PullEdge pulls projected events for a specific graph SyncEdge.
func (c *PeerClient) PullEdge(ctx context.Context, graph *topology.GraphTopology, edge *topology.SyncEdge, target, local *topology.GraphNode, afterSeq int64, limit int, maxBytes int64) (*model.PullResponse, error) {
	return c.PullEdgeWithOptions(ctx, graph, edge, target, local, afterSeq, limit, maxBytes, "")
}

// PullEdgeAfterVerifiedGap resumes a graph edge pull past a verified history gap boundary bound to sourceEpoch.
func (c *PeerClient) PullEdgeAfterVerifiedGap(ctx context.Context, graph *topology.GraphTopology, edge *topology.SyncEdge, target, local *topology.GraphNode, afterSeq int64, limit int, maxBytes int64, sourceEpoch string) (*model.PullResponse, error) {
	return c.PullEdgeWithOptions(ctx, graph, edge, target, local, afterSeq, limit, maxBytes, sourceEpoch)
}

func (c *PeerClient) PullEdgeWithOptions(ctx context.Context, graph *topology.GraphTopology, edge *topology.SyncEdge, target, local *topology.GraphNode, afterSeq int64, limit int, maxBytes int64, sourceEpoch string) (*model.PullResponse, error) {
	q := url.Values{}
	q.Set("for_node", c.localNodeID)
	if edge != nil {
		q.Set("edge_id", edge.ID)
	}
	q.Set("after_seq", strconv.FormatInt(afterSeq, 10))
	q.Set("limit", strconv.Itoa(limit))
	if maxBytes > 0 {
		q.Set("max_bytes", strconv.FormatInt(maxBytes, 10))
	}
	if sourceEpoch != "" {
		q.Set("source_epoch", sourceEpoch)
	}
	var out model.PullResponse
	if err := c.doJSONGraph(ctx, graph, edge, target, local, http.MethodGet, "/api/v1/sync/pull?"+q.Encode(), nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// PushEdge pushes a batch of projected events along a specific graph SyncEdge from this local node.
func (c *PeerClient) PushEdge(ctx context.Context, graph *topology.GraphTopology, edge *topology.SyncEdge, target, local *topology.GraphNode, events []model.SyncEvent) (*model.PushResponse, error) {
	return c.PushEdgeFrom(ctx, graph, edge, target, local, c.localNodeID, events)
}

// PushEdgeFrom pushes a batch of events along a specific graph SyncEdge attributing logical sender `fromNodeID`
// (used by Control Plane delegated RepairEdge so receiver relays attribute the edge's logical source).
func (c *PeerClient) PushEdgeFrom(ctx context.Context, graph *topology.GraphTopology, edge *topology.SyncEdge, target, local *topology.GraphNode, fromNodeID string, events []model.SyncEvent) (*model.PushResponse, error) {
	edgeID := ""
	if edge != nil {
		edgeID = edge.ID
	}
	if fromNodeID == "" {
		fromNodeID = c.localNodeID
	}
	payload := model.PushRequest{
		FromNodeID: fromNodeID,
		EdgeID:     edgeID,
		Events:     events,
	}
	var receipt struct {
		model.PushResponse
		Applied      *int `json:"applied"`
		SkippedIdemp *int `json:"skipped_idempotent"`
		DLQCount     *int `json:"dlq_count"`
	}
	if err := c.doJSONGraph(ctx, graph, edge, target, local, http.MethodPost, "/api/v1/sync/push", payload, &receipt); err != nil {
		return nil, err
	}
	out := receipt.PushResponse
	if out.NodeID != target.ID || out.Error != "" || receipt.Applied == nil || receipt.SkippedIdemp == nil || receipt.DLQCount == nil ||
		*receipt.Applied < 0 || *receipt.SkippedIdemp < 0 || *receipt.DLQCount < 0 {
		return nil, fmt.Errorf("peer %s returned no valid push receipt", target.ID)
	}
	if out.ReceivedEvents != nil && *out.ReceivedEvents != len(events) {
		return nil, fmt.Errorf("peer %s confirmed %d of %d pushed events", target.ID, *out.ReceivedEvents, len(events))
	}
	out.Applied, out.SkippedIdemp, out.DLQCount = *receipt.Applied, *receipt.SkippedIdemp, *receipt.DLQCount
	return &out, nil
}

// PushEdgeFromRaw pushes a pre-marshaled JSON PushRequest payload along a specific graph SyncEdge,
// avoiding double json.Marshal on byte-budgeted batches.
func (c *PeerClient) PushEdgeFromRaw(ctx context.Context, graph *topology.GraphTopology, edge *topology.SyncEdge, target, local *topology.GraphNode, payload json.RawMessage, eventCount int) (*model.PushResponse, error) {
	var receipt struct {
		model.PushResponse
		Applied      *int `json:"applied"`
		SkippedIdemp *int `json:"skipped_idempotent"`
		DLQCount     *int `json:"dlq_count"`
	}
	if err := c.doJSONGraph(ctx, graph, edge, target, local, http.MethodPost, "/api/v1/sync/push", payload, &receipt); err != nil {
		return nil, err
	}
	out := receipt.PushResponse
	if out.NodeID != target.ID || out.Error != "" || receipt.Applied == nil || receipt.SkippedIdemp == nil || receipt.DLQCount == nil ||
		*receipt.Applied < 0 || *receipt.SkippedIdemp < 0 || *receipt.DLQCount < 0 {
		return nil, fmt.Errorf("peer %s returned no valid push receipt", target.ID)
	}
	if out.ReceivedEvents != nil && *out.ReceivedEvents != eventCount {
		return nil, fmt.Errorf("peer %s confirmed %d of %d pushed events", target.ID, *out.ReceivedEvents, eventCount)
	}
	out.Applied, out.SkippedIdemp, out.DLQCount = *receipt.Applied, *receipt.SkippedIdemp, *receipt.DLQCount
	return &out, nil
}

// PushConfigGraph pushes a graph-mode ClusterConfig to any reachable graph node.
func (c *PeerClient) PushConfigGraph(ctx context.Context, graph *topology.GraphTopology, target, local *topology.GraphNode, cfg *model.ClusterConfig) (*model.ApplyConfigReceipt, error) {
	var receipt model.ApplyConfigReceipt
	if err := c.doJSONGraph(ctx, graph, nil, target, local, http.MethodPost, "/api/v1/sync/config/apply", cfg, &receipt); err != nil {
		return nil, err
	}
	return &receipt, nil
}

// HealthGraph probes a graph node's health endpoint (with optional edge bastion).
func (c *PeerClient) HealthGraph(ctx context.Context, graph *topology.GraphTopology, edge *topology.SyncEdge, target, local *topology.GraphNode) (*model.NodeRuntimeStats, error) {
	hCtx, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
	defer cancel()
	var stats model.NodeRuntimeStats
	if err := c.doJSONGraph(hCtx, graph, edge, target, local, http.MethodGet, "/api/v1/sync/health", nil, &stats); err != nil {
		return nil, err
	}
	return &stats, nil
}

// TriggerRemoteSyncGraph triggers an immediate sync pass on a remote graph node.
func (c *PeerClient) TriggerRemoteSyncGraph(ctx context.Context, graph *topology.GraphTopology, target, local *topology.GraphNode) error {
	return c.TriggerRemoteEdgeSyncGraph(ctx, graph, target, local, "")
}

// TriggerRemoteEdgeSyncGraph triggers either a full sync (edgeID == "") or one specific SyncEdge on a remote graph node.
func (c *PeerClient) TriggerRemoteEdgeSyncGraph(ctx context.Context, graph *topology.GraphTopology, target, local *topology.GraphNode, edgeID string) error {
	path := "/api/v1/sync/trigger"
	if edgeID != "" {
		path += "?edge_id=" + url.QueryEscape(edgeID)
	}
	return c.doJSONGraph(ctx, graph, nil, target, local, http.MethodPost, path, nil, nil)
}

// RemotePeerProbeRequest optionally carries draft endpoint/bastion details so ProbeEdge works on unsaved drafts.
type RemotePeerProbeRequest struct {
	TargetNodeID   string                 `json:"target_node_id"`
	TargetEndpoint string                 `json:"target_endpoint,omitempty"`
	EdgeID         string                 `json:"edge_id,omitempty"`
	TransportMode  topology.TransportMode `json:"transport_mode,omitempty"`
	ViaBastion     bool                   `json:"via_bastion,omitempty"`
}

// RemotePeerProbeResponse reports whether a remote graph node can reach another node from its own network namespace.
type RemotePeerProbeResponse struct {
	Reachable  bool   `json:"reachable"`
	ViaBastion bool   `json:"via_bastion,omitempty"`
	RTTMS      int64  `json:"rtt_ms,omitempty"`
	Error      string `json:"error,omitempty"`
}

// ProbePeerGraph asks viaNode to probe targetNodeID from viaNode's real container/host network namespace and ZonePolicy.
func (c *PeerClient) ProbePeerGraph(ctx context.Context, graph *topology.GraphTopology, viaNode, local *topology.GraphNode, targetNodeID, edgeID string, targetEndpoint string) (*RemotePeerProbeResponse, error) {
	pCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	req := RemotePeerProbeRequest{
		TargetNodeID:   targetNodeID,
		TargetEndpoint: targetEndpoint,
		EdgeID:         edgeID,
	}
	var out RemotePeerProbeResponse
	if err := c.doJSONGraph(pCtx, graph, nil, viaNode, local, http.MethodPost, "/api/v1/sync/probe-peer", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// SetEdgeCheckpointGraph updates a remote graph node's edge checkpoint (push/pull/pull_floor) after BootstrapEdge.
func (c *PeerClient) SetEdgeCheckpointGraph(ctx context.Context, graph *topology.GraphTopology, target, local *topology.GraphNode, edgeID, direction string, seq int64) error {
	req := map[string]any{
		"edge_id":   edgeID,
		"direction": direction,
		"seq":       seq,
	}
	return c.doJSONGraph(ctx, graph, nil, target, local, http.MethodPost, "/api/v1/sync/edge/checkpoint", req, nil)
}

// CompareEdgeRemote delegates CompareEdge to a reachable edge endpoint (used when Control Plane cannot directly reach one side).
func (c *PeerClient) CompareEdgeRemote(ctx context.Context, graph *topology.GraphTopology, viaNode, local *topology.GraphNode, edgeID, sourceTable string) (*model.AuditReport, error) {
	req := map[string]string{"edge_id": edgeID, "table_name": sourceTable}
	var out model.AuditReport
	if err := c.doJSONGraphLong(ctx, graph, nil, viaNode, local, http.MethodPost, "/api/v1/sync/edge/compare", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// RepairEdgeRemote delegates RepairEdge to a reachable edge endpoint (used when Control Plane cannot directly reach one side).
func (c *PeerClient) RepairEdgeRemote(ctx context.Context, graph *topology.GraphTopology, viaNode, local *topology.GraphNode, edgeID, sourceTable string, mode model.ReconcileRepairMode) (*model.AuditReport, *model.RepairBreakdown, error) {
	return c.RepairEdgeRemoteWithOptions(ctx, graph, viaNode, local, edgeID, sourceTable, mode, false, false, "")
}

// RepairEdgeRemoteWithOptions delegates RepairEdge with explicit gap-recovery, reverse-direction, and FK phase flags.
func (c *PeerClient) RepairEdgeRemoteWithOptions(ctx context.Context, graph *topology.GraphTopology, viaNode, local *topology.GraphNode, edgeID, sourceTable string, mode model.ReconcileRepairMode, gapRecovery, reverse bool, phase string) (*model.AuditReport, *model.RepairBreakdown, error) {
	req := map[string]any{
		"edge_id":      edgeID,
		"table_name":   sourceTable,
		"repair_mode":  mode,
		"gap_recovery": gapRecovery,
		"reverse":      reverse,
		"phase":        phase,
	}
	var out struct {
		Report    *model.AuditReport     `json:"report"`
		Breakdown *model.RepairBreakdown `json:"breakdown"`
	}
	if err := c.doJSONGraphLong(ctx, graph, nil, viaNode, local, http.MethodPost, "/api/v1/sync/edge/repair", req, &out); err != nil {
		return nil, nil, err
	}
	return out.Report, out.Breakdown, nil
}

// FetchRecoveryFenceGraph queries a graph node's RecoveryFence (NodeEpoch, ConfigVersion, OutboxSeq, ConfirmedPeerSeq)
// honoring edge SSH bastion tunnels, edge-scoped checkpoints, and ZonePolicy.
func (c *PeerClient) FetchRecoveryFenceGraph(ctx context.Context, graph *topology.GraphTopology, edge *topology.SyncEdge, target, local *topology.GraphNode, peerID string) (RecoveryFence, error) {
	req := RecoveryFenceRequest{PeerID: peerID}
	if edge != nil {
		req.EdgeID = edge.ID
	}
	var out RecoveryFence
	err := c.doJSONGraph(ctx, graph, edge, target, local, http.MethodPost, RecoveryFencePath, req, &out)
	return out, err
}

// FetchSchemasGraph introspects all business table schemas from a remote graph node.
func (c *PeerClient) FetchSchemasGraph(ctx context.Context, graph *topology.GraphTopology, target, local *topology.GraphNode) (*SchemaSnapshotResponse, error) {
	var out SchemaSnapshotResponse
	if err := c.doJSONGraph(ctx, graph, nil, target, local, http.MethodGet, "/api/v1/sync/schema?all=1", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}
