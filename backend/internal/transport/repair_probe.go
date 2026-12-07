package transport

import (
	"context"
	"net/http"

	"github.com/treesync/treesync/internal/topology"
)

const RepairProbePath = "/api/v1/sync/repair/probe"

type RepairProbeRequest struct {
	ScopeNodeID   string   `json:"scope_node_id,omitempty"`
	TableName     string   `json:"table_name"`
	ConfigVersion int64    `json:"config_version"`
	PKValues      []string `json:"pk_values,omitempty"`
	EventIDs      []string `json:"event_ids,omitempty"`
	HashVersion   int      `json:"hash_version,omitempty"`
}

type RepairProbeResponse struct {
	Hashes   map[string]string `json:"hashes,omitempty"`
	Statuses map[string]string `json:"statuses,omitempty"`
}

func (c *PeerClient) ProbeRepair(ctx context.Context, topo *topology.Topology, target, local *topology.Node, req RepairProbeRequest) (RepairProbeResponse, error) {
	var response RepairProbeResponse
	err := c.doJSON(ctx, topo, target, local, http.MethodPost, RepairProbePath, req, &response)
	return response, err
}
