package engine

import (
	"context"
	"errors"
	"time"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/storage"
)

type SidecarWriteStatus struct {
	Failures uint64
	Active   bool
}

func (e *NodeEngine) SidecarWriteStatus() SidecarWriteStatus {
	if status := e.sidecarWrite.Load(); status != nil {
		return *status
	}
	return SidecarWriteStatus{}
}

func (e *NodeEngine) RecordSidecarCapacityError(err error) {
	if !storage.IsCapacityError(err) {
		return
	}
	for {
		current := e.sidecarWrite.Load()
		next := &SidecarWriteStatus{Active: true, Failures: 1}
		if current != nil {
			next.Failures += current.Failures
		}
		if e.sidecarWrite.CompareAndSwap(current, next) {
			return
		}
	}
}

func (e *NodeEngine) observeSidecarWrite(start *SidecarWriteStatus, committed bool, err error) {
	if err != nil {
		e.RecordSidecarCapacityError(err)
	} else if committed && start != nil && start.Active {
		// An older successful write must not clear a capacity failure from a newer write.
		e.sidecarWrite.CompareAndSwap(start, &SidecarWriteStatus{Failures: start.Failures})
	}
}

func (e *NodeEngine) SetSyncCheckpoint(ctx context.Context, peerID, direction string, seq int64) error {
	err := e.db.SetCheckpoint(ctx, peerID, direction, seq)
	e.RecordSidecarCapacityError(err)
	if err == nil && direction == "pull_floor" {
		e.setCachedPullFloor(peerID, seq)
	}
	return err
}

type OutboxBacklog struct {
	storage.OutboxStats
	SlowestPeer string
}

// outboxConfirmation uses durable push and pull acknowledgments from every configured neighbor or outgoing graph edge.
func (e *NodeEngine) outboxConfirmation(ctx context.Context, cfg *model.ClusterConfig, confirmed map[string]int64) (int64, string, error) {
	if cfg != nil && cfg.IsGraphMode() && cfg.Graph != nil {
		_, slowest, allMin, allSlowest, totalTracked, _, err := e.outboxConfirmationGraph(ctx, cfg, confirmed)
		if err != nil {
			return 0, "", err
		}
		if totalTracked == 0 {
			return 0, "", nil
		}
		if allSlowest != "" {
			return allMin, allSlowest, nil
		}
		if slowest == "" {
			return allMin, "lagging-edge", nil
		}
		return allMin, slowest, nil
	}
	if cfg == nil || cfg.Topology == nil {
		return 0, "", errors.New("missing topology for outbox confirmation")
	}
	minSeq, slowest := int64(0), ""
	for _, peer := range cfg.Topology.NeighborsOf(e.nodeID) {
		push, err := e.db.GetCheckpoint(ctx, peer.ID, "push")
		if err != nil {
			return 0, "", err
		}
		pull, err := e.db.GetCheckpoint(ctx, peer.ID, "peer_pull_ack")
		if err != nil {
			return 0, "", err
		}
		seq := max(push, pull)
		if confirmed != nil {
			confirmed[peer.ID] = seq
		}
		if slowest == "" || seq < minSeq || (seq == minSeq && peer.ID < slowest) {
			minSeq, slowest = seq, peer.ID
		}
	}
	return minSeq, slowest, nil
}

func (e *NodeEngine) UnconfirmedOutboxBacklog(ctx context.Context) (OutboxBacklog, error) {
	seq, slowest, err := e.outboxConfirmation(ctx, e.Config(), nil)
	if err != nil || slowest == "" {
		return OutboxBacklog{}, err
	}
	db, ok := e.db.(storage.OutboxStatsAdapter)
	if !ok {
		return OutboxBacklog{}, errors.New("outbox backlog measurement is unavailable for this adapter")
	}
	stats, err := db.UnconfirmedOutboxStats(ctx, seq)
	return OutboxBacklog{OutboxStats: stats, SlowestPeer: slowest}, err
}

func (backlog OutboxBacklog) OldestAge(now time.Time) time.Duration {
	if backlog.Oldest.IsZero() {
		return 0
	}
	return max(0, now.Sub(backlog.Oldest))
}
