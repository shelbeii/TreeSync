package engine

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/storage"
)

var ErrOutboxReplayBlocked = errors.New("outbox replay is blocked by an unresolved history gap")

func (e *NodeEngine) OutboxPrunedThrough(ctx context.Context) (int64, error) {
	seq, _, _, err := e.db.LoadConfig(ctx, storage.OutboxPrunedThroughKey)
	return seq, err
}

// CheckIncomingOutbox checks persisted receiver-side evidence before accepting
// additional incremental data from a source with a known history gap.
func (e *NodeEngine) CheckIncomingOutbox(ctx context.Context, fromNodeID string) error {
	return e.CheckIncomingOutboxForEdge(ctx, fromNodeID, "")
}

// CheckIncomingOutboxForEdge scopes incoming gap checks by (fromNodeID, edgeID) in Graph mode
// so a gap on one edge never blocks unrelated sibling edges between the same two nodes.
func (e *NodeEngine) CheckIncomingOutboxForEdge(ctx context.Context, fromNodeID, edgeID string) error {
	if e.openHistoryGaps.Load() == 0 {
		return nil
	}
	gaps, err := e.HistoryGaps(ctx)
	if err != nil {
		return err
	}
	for _, gap := range gaps {
		if gap.Kind == model.GapKindOutboxReplay && gap.Status == model.GapStatusOpen &&
			gap.NodeID == e.nodeID && gap.PeerID == fromNodeID {
			if edgeID != "" && gap.EdgeID != "" && gap.EdgeID != edgeID {
				continue
			}
			return ErrOutboxReplayBlocked
		}
	}
	return nil
}

// OpenHistoryGaps returns the cached count of currently open history gaps on this node (O(1) atomic load).
func (e *NodeEngine) OpenHistoryGaps() int64 {
	if e == nil {
		return 0
	}
	return e.openHistoryGaps.Load()
}

// IsOutboxForcePrunedForPeer reports whether this node currently has an OPEN OUTBOX_FORCE_PRUNED
// history gap affecting peerID or edgeID. Fast-paths to O(1) atomic load when no gaps are open,
// and fails closed (returns true) if gap metadata cannot be read so WS push cannot bypass the barrier.
func (e *NodeEngine) IsOutboxForcePrunedForPeer(ctx context.Context, peerID, edgeID string) bool {
	if e == nil || e.openHistoryGaps.Load() == 0 {
		return false
	}
	gaps, err := e.HistoryGaps(ctx)
	if err != nil {
		return true
	}
	edgeKey := ""
	if edgeID != "" {
		edgeKey = storage.EdgeCheckpointKey(edgeID)
	}
	for _, gap := range gaps {
		if gap.Kind != model.GapKindOutboxForcePruned || gap.Status != model.GapStatusOpen {
			continue
		}
		if (edgeID != "" && (gap.EdgeID == edgeID || gap.PeerID == edgeKey)) ||
			(edgeID == "" && gap.EdgeID == "" && gap.PeerID == peerID) {
			return true
		}
	}
	return false
}

// CheckOutboxReplay checks a requested pull against that peer's durable pull
// acknowledgment AND any open OUTBOX_FORCE_PRUNED gap covering sequences > afterSeq
// (catching slow/lagging Graph edges whose history was reclaimed via MaxLagRetentionHours).
// Call after reading the batch to also observe a GC commit during the read.
func (e *NodeEngine) CheckOutboxReplay(ctx context.Context, peerID string, afterSeq int64) (*model.OutboxReplayGap, error) {
	ack, err := e.db.GetCheckpoint(ctx, peerID, "peer_pull_ack")
	if err != nil {
		return nil, err
	}
	// UNCONDITIONALLY check open OUTBOX_FORCE_PRUNED gaps beyond afterSeq (even when ack > afterSeq,
	// e.g. when rows (afterSeq, ack] survived while rows (ack, RemovedThroughSeq] were force-pruned!).
	// Fail closed on DB read error so a transient error can never bypass a force-pruned gap.
	if e.openHistoryGaps.Load() > 0 {
		gaps, gErr := e.HistoryGaps(ctx)
		if gErr != nil {
			return nil, fmt.Errorf("check open force-pruned outbox gaps: %w", gErr)
		}
		for _, gap := range gaps {
			if gap.Kind != model.GapKindOutboxForcePruned || gap.Status != model.GapStatusOpen {
				continue
			}
			matchesKey := gap.PeerID == peerID || (gap.EdgeID != "" && storage.EdgeCheckpointKey(gap.EdgeID) == peerID)
			if matchesKey && gap.RemovedThroughSeq > afterSeq {
				return &model.OutboxReplayGap{
					SourceNodeID:     e.nodeID,
					SourceEpoch:      e.nodeEpoch,
					RequestedSeq:     afterSeq,
					AcknowledgedSeq:  ack,
					PrunedThroughSeq: gap.RemovedThroughSeq,
				}, nil
			}
		}
	}
	if ack <= afterSeq || ack <= 0 {
		return nil, nil
	}
	prunedThrough, err := e.OutboxPrunedThrough(ctx)
	if err != nil {
		return nil, err
	}
	unverified := prunedThrough <= afterSeq
	if unverified {
		// Older releases did not leave prune evidence. A retained ACK row
		// alone cannot prove the preceding interval is intact. With a
		// confirmed rollback, require a complete range or stop for verification.
		if proof, ok := e.db.(storage.OutboxReplayRangeAdapter); ok {
			queryCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			rows, err := proof.CountOutboxRange(queryCtx, afterSeq, ack)
			queryExpired := queryCtx.Err() != nil
			cancel()
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if err == nil && rows == ack-afterSeq {
				return nil, nil
			}
			if err != nil && !queryExpired {
				return nil, fmt.Errorf("verify acknowledged Outbox through %d: %w", ack, err)
			}
		}
		prunedThrough = ack
	}
	return &model.OutboxReplayGap{
		SourceNodeID: e.nodeID, SourceEpoch: e.nodeEpoch,
		RequestedSeq: afterSeq, AcknowledgedSeq: ack, PrunedThroughSeq: prunedThrough,
		UnverifiedRange: unverified,
	}, nil
}
