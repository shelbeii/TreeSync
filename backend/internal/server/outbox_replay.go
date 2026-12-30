package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

func parseOutboxReplayGap(pullErr error, peerID string, afterSeq int64) (*model.OutboxReplayGap, error) {
	var remote *transport.PeerHTTPError
	if !errors.As(pullErr, &remote) || remote.StatusCode != http.StatusConflict || remote.ErrorCode != model.GapKindOutboxReplay {
		return nil, pullErr
	}
	var proof model.OutboxReplayGap
	if err := json.Unmarshal([]byte(remote.Body), &proof); err != nil ||
		proof.SourceNodeID != peerID || proof.SourceEpoch == "" || proof.RequestedSeq != afterSeq ||
		proof.PrunedThroughSeq <= afterSeq {
		return nil, fmt.Errorf("invalid Outbox gap evidence: %w", pullErr)
	}
	return &proof, nil
}

func (a *NodeAgent) pullWithReplayCheck(ctx context.Context, topo *topology.Topology, peer, local *topology.Node,
	afterSeq int64, limit int, maxBytes int64,
) (*model.PullResponse, error) {
	resp, pullErr := a.Client.PullWithMaxBytes(ctx, topo, peer, local, afterSeq, limit, maxBytes)
	if pullErr == nil {
		if err := a.Engine.CheckIncomingOutbox(ctx, peer.ID); err != nil {
			return nil, &localDBError{err: err}
		}
		return resp, nil
	}
	proof, err := parseOutboxReplayGap(pullErr, peer.ID, afterSeq)
	if err != nil {
		return nil, err
	}
	// Rollback/unverified-range proofs require an earlier peer acknowledgment above afterSeq;
	// explicit OUTBOX_FORCE_PRUNED proofs for an offline peer at afterSeq legitimately have AcknowledgedSeq <= afterSeq.
	if proof.UnverifiedRange && proof.AcknowledgedSeq <= afterSeq {
		return nil, fmt.Errorf("Outbox gap response lacks an earlier acknowledgment: %w", pullErr)
	}

	expected := fmt.Sprintf("seq:%d", afterSeq)
	gaps, err := a.Engine.HistoryGaps(ctx)
	if err != nil {
		return nil, &localDBError{err: err}
	}
	var resolvedThrough int64
	for _, gap := range gaps {
		if gap.Kind != model.GapKindOutboxReplay || gap.NodeID != a.Engine.NodeID() ||
			gap.PeerID != peer.ID || gap.SourceEpoch != proof.SourceEpoch || gap.ExpectedPos != expected ||
			gap.RemovedThroughSeq < proof.PrunedThroughSeq {
			continue
		}
		if gap.Status == model.GapStatusOpen {
			return nil, pullErr
		}
		if gap.Status == model.GapStatusResolved {
			resolvedThrough = max(resolvedThrough, gap.RemovedThroughSeq)
		}
	}
	// Resolution is durable on the receiver and bound to this instance and cursor.
	if resolvedThrough > 0 {
		resumed, err := a.Client.PullAfterVerifiedGap(ctx, topo, peer, local, resolvedThrough, limit, maxBytes, proof.SourceEpoch)
		if err == nil {
			if resumed == nil || resumed.NodeEpoch != proof.SourceEpoch || resumed.CursorReset || resumed.LastSeqID < resolvedThrough {
				return nil, fmt.Errorf("invalid pull response after resolving Outbox gap: %w", pullErr)
			}
			if err := a.Engine.CheckIncomingOutbox(ctx, peer.ID); err != nil {
				return nil, &localDBError{err: err}
			}
			return resumed, nil
		}
		advanced, parseErr := parseOutboxReplayGap(err, peer.ID, resolvedThrough)
		if parseErr != nil || advanced.SourceEpoch != proof.SourceEpoch {
			return nil, err
		}
		if advanced.UnverifiedRange && advanced.AcknowledgedSeq <= resolvedThrough {
			return nil, fmt.Errorf("Outbox gap response lacks an earlier acknowledgment: %w", err)
		}
		// A later cleanup invalidated the resolved boundary. Reopen at the
		// receiver's still-unmoved durable cursor and preserve the new evidence.
		proof.PrunedThroughSeq = advanced.PrunedThroughSeq
		proof.UnverifiedRange = advanced.UnverifiedRange
		pullErr = err
	}

	gap := model.HistoryGapRecord{
		Kind: model.GapKindOutboxReplay, NodeID: a.Engine.NodeID(), PeerID: peer.ID, SourceEpoch: proof.SourceEpoch,
		ExpectedPos: expected, ActualPos: fmt.Sprintf("seq:%d", proof.PrunedThroughSeq), RemovedThroughSeq: proof.PrunedThroughSeq,
		Message: fmt.Sprintf("恢复游标 %d 落后于源节点 %s 的 Outbox 清理边界 %d，需核对并重建当前数据",
			afterSeq, peer.ID, proof.PrunedThroughSeq),
	}
	if proof.UnverifiedRange {
		gap.Message = fmt.Sprintf("恢复游标 %d 落后于已确认的 Outbox 位点 %d，源节点 %s 无法证明整个区间仍可重放",
			afterSeq, proof.PrunedThroughSeq, peer.ID)
	}
	if err := a.Engine.RecordHistoryGap(ctx, gap); err != nil {
		return nil, &localDBError{err: fmt.Errorf("persist Outbox replay gap: %w", err)}
	}
	return nil, pullErr
}

func (a *NodeAgent) pullEdgeWithReplayCheck(ctx context.Context, graph *topology.GraphTopology, edge *topology.SyncEdge, peer, local *topology.GraphNode,
	afterSeq int64, limit int, maxBytes int64,
) (*model.PullResponse, error) {
	edgeID := ""
	if edge != nil {
		edgeID = edge.ID
	}
	resp, pullErr := a.Client.PullEdge(ctx, graph, edge, peer, local, afterSeq, limit, maxBytes)
	if pullErr == nil {
		if err := a.Engine.CheckIncomingOutboxForEdge(ctx, peer.ID, edgeID); err != nil {
			return nil, &localDBError{err: err}
		}
		return resp, nil
	}
	proof, err := parseOutboxReplayGap(pullErr, peer.ID, afterSeq)
	if err != nil {
		return nil, err
	}
	if proof.UnverifiedRange && proof.AcknowledgedSeq <= afterSeq {
		return nil, fmt.Errorf("Outbox gap response lacks an earlier acknowledgment: %w", pullErr)
	}
	expected := fmt.Sprintf("seq:%d", afterSeq)
	gaps, err := a.Engine.HistoryGaps(ctx)
	if err != nil {
		return nil, &localDBError{err: err}
	}
	var resolvedThrough int64
	for _, gap := range gaps {
		if gap.Kind != model.GapKindOutboxReplay || gap.NodeID != a.Engine.NodeID() ||
			gap.PeerID != peer.ID || gap.SourceEpoch != proof.SourceEpoch || gap.ExpectedPos != expected ||
			gap.RemovedThroughSeq < proof.PrunedThroughSeq {
			continue
		}
		// Require exact edge match when edgeID is scoped so legacy unscoped Tree gaps cannot silently resolve Graph edge gaps.
		if edgeID != "" && gap.EdgeID != edgeID {
			continue
		}
		if gap.Status == model.GapStatusOpen {
			return nil, pullErr
		}
		if gap.Status == model.GapStatusResolved {
			resolvedThrough = max(resolvedThrough, gap.RemovedThroughSeq)
		}
	}
	if resolvedThrough > 0 {
		resumed, err := a.Client.PullEdgeAfterVerifiedGap(ctx, graph, edge, peer, local, resolvedThrough, limit, maxBytes, proof.SourceEpoch)
		if err == nil {
			if resumed == nil || resumed.NodeEpoch != proof.SourceEpoch || resumed.CursorReset || resumed.LastSeqID < resolvedThrough {
				return nil, fmt.Errorf("invalid pull response after resolving Outbox gap: %w", pullErr)
			}
			if err := a.Engine.CheckIncomingOutboxForEdge(ctx, peer.ID, edgeID); err != nil {
				return nil, &localDBError{err: err}
			}
			return resumed, nil
		}
		advanced, parseErr := parseOutboxReplayGap(err, peer.ID, resolvedThrough)
		if parseErr != nil || advanced.SourceEpoch != proof.SourceEpoch {
			return nil, err
		}
		if advanced.UnverifiedRange && advanced.AcknowledgedSeq <= resolvedThrough {
			return nil, fmt.Errorf("Outbox gap response lacks an earlier acknowledgment: %w", err)
		}
		proof.PrunedThroughSeq = advanced.PrunedThroughSeq
		proof.UnverifiedRange = advanced.UnverifiedRange
		pullErr = err
	}
	gap := model.HistoryGapRecord{
		Kind: model.GapKindOutboxReplay, NodeID: a.Engine.NodeID(), PeerID: peer.ID, EdgeID: edgeID, SourceEpoch: proof.SourceEpoch,
		ExpectedPos: expected, ActualPos: fmt.Sprintf("seq:%d", proof.PrunedThroughSeq), RemovedThroughSeq: proof.PrunedThroughSeq,
		Message: fmt.Sprintf("连线 %s 恢复游标 %d 落后于源节点 %s 的 Outbox 清理边界 %d，需核对并重建当前数据",
			edgeID, afterSeq, peer.ID, proof.PrunedThroughSeq),
	}
	if proof.UnverifiedRange {
		gap.Message = fmt.Sprintf("连线 %s 恢复游标 %d 落后于已确认的 Outbox 位点 %d，源节点 %s 无法证明整个区间仍可重放",
			edgeID, afterSeq, proof.PrunedThroughSeq, peer.ID)
	}
	if err := a.Engine.RecordHistoryGap(ctx, gap); err != nil {
		return nil, &localDBError{err: fmt.Errorf("persist Outbox replay gap: %w", err)}
	}
	return nil, pullErr
}

func writeOutboxReplayBlocked(w http.ResponseWriter, err error) bool {
	if !errors.Is(err, engine.ErrOutboxReplayBlocked) {
		return false
	}
	w.Header().Set("X-TreeSync-Error", model.GapKindOutboxReplay)
	http.Error(w, err.Error(), http.StatusConflict)
	return true
}
