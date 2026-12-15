package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/treesync/treesync/internal/cdc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

func (a *NodeAgent) recoveryFence(ctx context.Context, peerID string) (transport.RecoveryFence, error) {
	var fence transport.RecoveryFence
	cfg := a.Engine.Config()
	if cfg == nil || cfg.Topology == nil || peerID == a.Engine.NodeID() {
		return fence, fmt.Errorf("invalid recovery link")
	}
	if _, ok := cfg.Topology.Get(peerID); !ok {
		return fence, fmt.Errorf("unknown recovery peer %s", peerID)
	}
	if _, err := a.Engine.DrainLocalChanges(ctx, 500, 100); err != nil {
		return fence, err
	}
	db := a.Engine.DB()
	seq, err := db.MaxOutboxSeq(ctx)
	if err != nil {
		return fence, err
	}
	pushed, err := db.GetCheckpoint(ctx, peerID, "push")
	if err != nil {
		return fence, err
	}
	pulled, err := db.GetCheckpoint(ctx, peerID, "peer_pull_ack")
	if err != nil {
		return fence, err
	}
	var position string
	if db, ok := db.(*storage.MySQLAdapter); ok && a.Engine.CaptureMode() == topology.CaptureMySQLBinlog {
		position, err = cdc.RecoveryBinlogPosition(ctx, db)
		if err != nil {
			return fence, err
		}
	}
	return transport.RecoveryFence{
		NodeEpoch: a.Engine.NodeEpoch(), ConfigVersion: cfg.Version, OutboxSeq: seq,
		ConfirmedPeerSeq: max(pushed, pulled), CapturePosition: position,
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
	fence, err := a.recoveryFence(r.Context(), req.PeerID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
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

type recoveryAuditKey struct{}

func (a *NodeAgent) CompareRecoveryNodes(ctx context.Context, table string, source, target *topology.Node) (*model.AuditReport, error) {
	return a.CompareNodes(context.WithValue(ctx, recoveryAuditKey{}, true), table, source, target)
}

func (a *NodeAgent) CompareRecoverySummary(ctx context.Context, table string, source, target *topology.Node) (*model.AuditReport, error) {
	return a.CompareNodesWithDetails(context.WithValue(ctx, recoveryAuditKey{}, true), table, source, target, nil)
}

func (a *NodeAgent) RepairRecoveryTable(ctx context.Context, table string, source, target *topology.Node, mode model.ReconcileRepairMode, repairID string, maxPages int) (*model.AuditReport, model.RepairBreakdown, error) {
	ctx = context.WithValue(ctx, recoveryAuditKey{}, true)
	return a.executeRepairJob(ctx, table, source, target, mode, repairID, nil, repairJobOptions{MaxPages: maxPages, GapRecovery: true})
}
