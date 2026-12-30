package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/treesync/treesync/internal/cdc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

func (a *NodeAgent) recoveryFence(ctx context.Context, peerID string) (transport.RecoveryFence, error) {
	return a.recoveryFenceForEdge(ctx, peerID, "")
}

func (a *NodeAgent) recoveryFenceForEdge(ctx context.Context, peerID, edgeID string) (transport.RecoveryFence, error) {
	var fence transport.RecoveryFence
	ctx, leader := a.LeaderWriteContext(ctx)
	if !leader {
		return fence, storage.ErrLeaseFenced
	}
	lease := a.LeaseGuard()
	var leaseTerm int64
	if lease != nil {
		leaseTerm = lease.FencingTerm()
	}
	cfg := a.Engine.Config()
	if cfg == nil || peerID == a.Engine.NodeID() {
		return fence, fmt.Errorf("invalid recovery link")
	}
	if cfg.IsGraphMode() {
		if cfg.Graph == nil {
			return fence, fmt.Errorf("invalid recovery link")
		}
		if _, ok := cfg.Graph.GetNode(peerID); !ok {
			return fence, fmt.Errorf("unknown recovery peer %s", peerID)
		}
	} else {
		if cfg.Topology == nil {
			return fence, fmt.Errorf("invalid recovery link")
		}
		if _, ok := cfg.Topology.Get(peerID); !ok {
			return fence, fmt.Errorf("unknown recovery peer %s", peerID)
		}
	}
	if _, err := a.captureReadiness(ctx); err != nil {
		return fence, err
	}
	if _, err := a.Engine.DrainLocalChanges(ctx, 500, 100); err != nil {
		return fence, err
	}
	db := a.Engine.DB()
	// Read peer confirmation checkpoints BEFORE MaxOutboxSeq so ConfirmedPeerSeq <= OutboxSeq is invariant
	// even under concurrent replication progress! In Graph mode with an edgeID, read the edge-scoped key.
	cpKey := peerID
	if cfg.IsGraphMode() && edgeID != "" {
		cpKey = storage.EdgeCheckpointKey(edgeID)
	}
	pushed, err := db.GetCheckpoint(ctx, cpKey, "push")
	if err != nil {
		return fence, err
	}
	pulled, err := db.GetCheckpoint(ctx, cpKey, "peer_pull_ack")
	if err != nil {
		return fence, err
	}
	seq, err := db.MaxOutboxSeq(ctx)
	if err != nil {
		return fence, err
	}
	var position string
	if mysqlDB, ok := db.(*storage.MySQLAdapter); ok && a.Engine.CaptureMode() == topology.CaptureMySQLBinlog {
		position, err = cdc.RecoveryBinlogPosition(ctx, mysqlDB)
		if err != nil {
			return fence, err
		}
	}
	// Post-drain consistency checks: verify config did not change, capture stays healthy, and HA lease held.
	if a.Engine.Config() != cfg || a.Engine.PersistedConfigVersion() > cfg.Version {
		return fence, fmt.Errorf("config changed while building recovery fence")
	}
	if _, err := a.captureReadiness(ctx); err != nil {
		return fence, err
	}
	if lease != nil && (a.LeaseGuard() != lease || !lease.IsLeader() || lease.FencingTerm() != leaseTerm) {
		return fence, storage.ErrLeaseFenced
	}
	confirmed := max(pushed, pulled)
	if confirmed > seq {
		confirmed = seq
	}
	return transport.RecoveryFence{
		NodeEpoch: a.Engine.NodeEpoch(), ConfigVersion: cfg.Version, OutboxSeq: seq,
		ConfirmedPeerSeq: confirmed, CapturePosition: position,
	}, nil
}

func (a *NodeAgent) handleRecoveryFence(w http.ResponseWriter, r *http.Request) {
	body, ok := a.readVerifiedBody(w, r)
	if !ok {
		return
	}
	var req transport.RecoveryFenceRequest
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	fence, err := a.recoveryFenceForEdge(r.Context(), req.PeerID, req.EdgeID)
	if err != nil {
		switch {
		case errors.Is(err, storage.ErrLeaseFenced):
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
		case writeCaptureUnavailable(w, err):
		case writeSyncCapacityUnavailable(w, err):
		default:
			http.Error(w, err.Error(), http.StatusConflict)
		}
		return
	}
	writeJSONForReq(w, r, http.StatusOK, fence)
}

func (a *NodeAgent) RecoveryFence(ctx context.Context, node *topology.Node, peerID string) (transport.RecoveryFence, error) {
	if node.ID == a.Engine.NodeID() {
		return a.recoveryFence(ctx, peerID)
	}
	cfg := a.Engine.Config()
	if cfg == nil || cfg.Topology == nil {
		return transport.RecoveryFence{}, fmt.Errorf("recovery topology unavailable")
	}
	local, _ := cfg.Topology.Get(a.Engine.NodeID())
	return a.Client.FetchRecoveryFence(ctx, cfg.Topology, node, local, peerID)
}

func (a *NodeAgent) RecoveryFenceGraph(ctx context.Context, edge *topology.SyncEdge, node *topology.GraphNode, peerID string) (transport.RecoveryFence, error) {
	edgeID := ""
	if edge != nil {
		edgeID = edge.ID
	}
	if node == nil {
		return transport.RecoveryFence{}, fmt.Errorf("recovery graph node is nil")
	}
	if node.ID == a.Engine.NodeID() {
		return a.recoveryFenceForEdge(ctx, peerID, edgeID)
	}
	cfg := a.Engine.Config()
	if cfg == nil || cfg.Graph == nil {
		return transport.RecoveryFence{}, fmt.Errorf("recovery graph topology unavailable")
	}
	local, _ := cfg.Graph.GetNode(a.Engine.NodeID())
	return a.Client.FetchRecoveryFenceGraph(ctx, cfg.Graph, edge, node, local, peerID)
}

type recoveryAuditKey struct{}

func (a *NodeAgent) CompareRecoveryNodes(ctx context.Context, table string, source, target *topology.Node) (*model.AuditReport, error) {
	return a.CompareNodes(context.WithValue(ctx, recoveryAuditKey{}, true), table, source, target)
}

func (a *NodeAgent) CompareRecoverySummary(ctx context.Context, table string, source, target *topology.Node) (*model.AuditReport, error) {
	return a.CompareNodesWithDetails(context.WithValue(ctx, recoveryAuditKey{}, true), table, source, target, nil)
}

func (a *NodeAgent) RepairRecoveryTable(ctx context.Context, table string, source, target *topology.Node, mode model.ReconcileRepairMode, repairID string, maxPages int) (*model.AuditReport, model.RepairBreakdown, error) {
	return a.RepairRecoveryTablePhase(ctx, table, source, target, mode, repairID, maxPages, "")
}

func (a *NodeAgent) RepairRecoveryTablePhase(ctx context.Context, table string, source, target *topology.Node, mode model.ReconcileRepairMode, repairID string, maxPages int, phase string) (*model.AuditReport, model.RepairBreakdown, error) {
	ctx = context.WithValue(ctx, recoveryAuditKey{}, true)
	return a.executeRepairJob(ctx, table, source, target, mode, repairID, nil, repairJobOptions{MaxPages: maxPages, GapRecovery: true, Phase: phase})
}
