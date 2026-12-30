package transport

import (
	"context"
	"net/http"

	"github.com/treesync/treesync/internal/topology"
)

const RecoveryFencePath = "/api/v1/sync/recovery/fence"

type RecoveryFenceRequest struct {
	PeerID string `json:"peer_id"`
	EdgeID string `json:"edge_id,omitempty"`
}

type RecoveryFence struct {
	CapturePosition  string `json:"capture_position,omitempty"`
	NodeEpoch        string `json:"node_epoch"`
	ConfigVersion    int64  `json:"config_version"`
	OutboxSeq        int64  `json:"outbox_seq"`
	ConfirmedPeerSeq int64  `json:"confirmed_peer_seq"`
}

func (c *PeerClient) FetchRecoveryFence(ctx context.Context, topo *topology.Topology, target, local *topology.Node, peerID string) (RecoveryFence, error) {
	var out RecoveryFence
	err := c.doJSON(ctx, topo, target, local, http.MethodPost, RecoveryFencePath, RecoveryFenceRequest{PeerID: peerID}, &out)
	return out, err
}
