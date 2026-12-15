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
			return ErrOutboxReplayBlocked
		}
	}
	return nil
}

// CheckOutboxReplay checks a requested pull against that peer's durable pull
// acknowledgment. A push receipt can be ahead of a healthy peer's pull cursor,
// so it cannot be used as evidence that the receiver's database rolled back.
// Call after reading the batch to also observe a GC commit during the read.
func (e *NodeEngine) CheckOutboxReplay(ctx context.Context, peerID string, afterSeq int64) (*model.OutboxReplayGap, error) {
	ack, err := e.db.GetCheckpoint(ctx, peerID, "peer_pull_ack")
	if err != nil || ack <= afterSeq || ack <= 0 {
		return nil, err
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
