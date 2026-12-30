package server

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

// EdgeRuntimeSnapshot summarizes live scheduling, circuit breaker, cursor, and cron telemetry for one SyncEdge.
type EdgeRuntimeSnapshot = model.EdgeRuntimeSnapshot

type graphEdgeSyncJob struct {
	graph *topology.GraphTopology
	edge  *topology.SyncEdge
	local *topology.GraphNode
	peer  *topology.GraphNode
}

// syncOnceGraph executes one graph-mode synchronization cycle across all enabled SyncEdges dialed by this node.
func (a *NodeAgent) syncOnceGraph(ctx context.Context, cfg *model.ClusterConfig, background bool) error {
	if cfg == nil || !cfg.IsGraphMode() || cfg.Graph == nil {
		return nil
	}
	a.ReconcileGraphTunnels(cfg)
	graph := cfg.Graph
	me, ok := graph.GetNode(a.Engine.NodeID())
	if !ok || me == nil || !me.Online {
		return nil
	}

	jobs := a.collectGraphEdgeJobs(graph, me, background)
	if len(jobs) == 0 {
		return nil
	}
	// Round-robin rotation in background mode advances past the LAST started job (not just +1),
	// preventing tail-edge starvation when len(jobs) > MaxConcurrency!
	offset := 0
	if background && len(jobs) > 1 {
		a.edgeSchedMu.Lock()
		offset = a.nextEdgeSync % len(jobs)
		a.edgeSchedMu.Unlock()
		if offset > 0 {
			rotated := make([]graphEdgeSyncJob, 0, len(jobs))
			rotated = append(rotated, jobs[offset:]...)
			rotated = append(rotated, jobs[:offset]...)
			jobs = rotated
		}
	}

	var wg sync.WaitGroup
	lastStarted := -1
	for idx, job := range jobs {
		cbKey := storage.EdgeCheckpointKey(job.edge.ID)
		if background {
			// Reserve slot & inFlight BEFORE calling cb.Allow so half-open probe tokens are never leaked!
			if !a.reservePeerSync(ctx, cbKey, false) {
				continue
			}
			if !a.tryEnterInFlight() {
				a.releasePeerSync(cbKey)
				continue
			}
			if !a.cb.Allow(cbKey) {
				a.inFlight.Done()
				a.releasePeerSync(cbKey)
				continue
			}
			lastStarted = idx
			j := job
			safeGo("edge-sync-"+j.edge.ID, func() {
				defer a.inFlight.Done()
				defer a.releasePeerSync(cbKey)
				caughtUp, err := a.runGraphEdgeJob(ctx, cfg, j)
				a.recordEdgeRunOutcome(j.edge, cbKey, caughtUp, err, false)
			})
		} else {
			if !a.reservePeerSync(ctx, cbKey, true) {
				continue
			}
			if !a.cb.Allow(cbKey) {
				a.releasePeerSync(cbKey)
				continue
			}
			wg.Add(1)
			j := job
			safeGo("edge-sync-"+j.edge.ID, func() {
				defer wg.Done()
				defer a.releasePeerSync(cbKey)
				caughtUp, err := a.runGraphEdgeJob(ctx, cfg, j)
				a.recordEdgeRunOutcome(j.edge, cbKey, caughtUp, err, false)
			})
		}
	}
	if background && len(jobs) > 1 && lastStarted >= 0 {
		a.edgeSchedMu.Lock()
		a.nextEdgeSync = (offset + lastStarted + 1) % len(jobs)
		a.edgeSchedMu.Unlock()
	}
	if !background {
		wg.Wait()
	}
	return nil
}

func (a *NodeAgent) collectGraphEdgeJobs(graph *topology.GraphTopology, me *topology.GraphNode, background bool) []graphEdgeSyncJob {
	now := time.Now()
	var jobs []graphEdgeSyncJob
	for _, edge := range graph.AllEdgesSorted() {
		if edge == nil {
			continue
		}
		cbKey := storage.EdgeCheckpointKey(edge.ID)
		if !edge.Enabled {
			a.cb.MarkForcedOffline(cbKey, true)
			continue
		}
		if !graph.ShouldNodeDialEdge(me.ID, edge) {
			continue
		}
		peerID, ok := topology.EdgePeerFor(edge, me.ID)
		if !ok {
			continue
		}
		peer, ok := graph.GetNode(peerID)
		if !ok || peer == nil || !peer.Online || peer.Endpoint == "" {
			a.cb.MarkForcedOffline(cbKey, true)
			continue
		}
		a.cb.MarkForcedOffline(cbKey, false)
		if background {
			if !a.isEdgeDueLocked(edge, now) {
				continue
			}
		} else {
			// Global SyncOnce / post-publish wave must NOT bypass explicit manual_once or cron_batch schedules;
			// operators trigger those explicitly via TriggerEdgeSync(edgeID).
			if edge.SyncMode == topology.EdgeSyncManualOnce {
				continue
			}
			if edge.SyncMode == topology.EdgeSyncCronBatch && !a.isEdgeDueLocked(edge, now) {
				continue
			}
		}
		jobs = append(jobs, graphEdgeSyncJob{
			graph: graph,
			edge:  edge,
			local: me,
			peer:  peer,
		})
	}
	return jobs
}

func (a *NodeAgent) isEdgeDueLocked(edge *topology.SyncEdge, now time.Time) bool {
	if edge == nil {
		return false
	}
	switch edge.SyncMode {
	case topology.EdgeSyncManualOnce:
		return false
	case topology.EdgeSyncIntervalPoll:
		interval := time.Duration(edge.IntervalMS) * time.Millisecond
		if interval <= 0 {
			interval = a.interval
		}
		a.edgeSchedMu.Lock()
		last := a.edgeLastRun[edge.ID]
		a.edgeSchedMu.Unlock()
		return last.IsZero() || now.Sub(last) >= interval
	case topology.EdgeSyncCronBatch:
		a.edgeSchedMu.Lock()
		if a.edgeCronExpr == nil {
			a.edgeCronExpr = make(map[string]string)
		}
		if a.edgeCronExpr[edge.ID] != edge.CronExpr {
			a.edgeCronExpr[edge.ID] = edge.CronExpr
			a.edgeCronAnchor[edge.ID] = now
			if a.edgeRetryAfter != nil {
				delete(a.edgeRetryAfter, edge.ID)
			}
			if a.edgeRetryStreak != nil {
				delete(a.edgeRetryStreak, edge.ID)
			}
			a.edgeSchedMu.Unlock()
			return false
		}
		if a.edgeRetryAfter != nil {
			if retryAt, ok := a.edgeRetryAfter[edge.ID]; ok && now.Before(retryAt) {
				a.edgeSchedMu.Unlock()
				return false
			}
		}
		anchor := a.edgeCronAnchor[edge.ID]
		if anchor.IsZero() {
			// Anchor cron edges separately from edgeLastRun so LastSyncAt is not faked on boot
			// and failed cron runs retry with exponential backoff instead of skipping 24 hours!
			a.edgeCronAnchor[edge.ID] = now
			a.edgeSchedMu.Unlock()
			return false
		}
		a.edgeSchedMu.Unlock()
		next, err := topology.NextTriggerAfter(edge.CronExpr, anchor)
		if err != nil {
			return false
		}
		return !now.Before(next)
	default: // EdgeSyncRealtimeWS
		return true
	}
}

func (a *NodeAgent) recordEdgeRunOutcome(edge *topology.SyncEdge, cbKey string, caughtUp bool, err error, manualTrigger bool) {
	if edge == nil {
		return
	}
	// Do not record a transient hot-reload config-version churn abort as an edge error or trip CB,
	// but ALWAYS release any HALF_OPEN probe slot acquired by syncOnceGraph!
	if errors.Is(err, errPeerSyncConfigChanged) {
		a.cb.ReleaseHalfOpen(cbKey)
		return
	}
	now := time.Now()
	a.edgeSchedMu.Lock()
	a.edgeLastRun[edge.ID] = now
	if err != nil {
		a.edgeLastErr[edge.ID] = err.Error()
		// Exponential backoff (5s -> 5m) on cron_batch failures prevents 1.2s spin-storms
		// when errors are exempted from circuit-breaking (CONFIG_STALE, SIDECAR_CAPACITY, 401/403, etc.).
		if !manualTrigger && edge.SyncMode == topology.EdgeSyncCronBatch {
			if a.edgeRetryAfter == nil {
				a.edgeRetryAfter = make(map[string]time.Time)
			}
			if a.edgeRetryStreak == nil {
				a.edgeRetryStreak = make(map[string]int)
			}
			streak := a.edgeRetryStreak[edge.ID]
			if streak > 6 {
				streak = 6
			}
			backoff := 5 * time.Second << uint(streak)
			if backoff > 5*time.Minute {
				backoff = 5 * time.Minute
			}
			a.edgeRetryStreak[edge.ID] = streak + 1
			a.edgeRetryAfter[edge.ID] = now.Add(backoff)
		}
	} else {
		delete(a.edgeLastErr, edge.ID)
		if a.edgeRetryAfter != nil {
			delete(a.edgeRetryAfter, edge.ID)
		}
		if a.edgeRetryStreak != nil {
			delete(a.edgeRetryStreak, edge.ID)
		}
		// Do not advance cron anchor on ad-hoc manual triggers OR when the edge hit MaxBatchesPerCycle
		// with more rows still queued (caughtUp == false), so >10k-row nightly batches drain to tail!
		if !manualTrigger && caughtUp && edge.SyncMode == topology.EdgeSyncCronBatch {
			a.edgeCronAnchor[edge.ID] = now
		}
	}
	a.edgeSchedMu.Unlock()
	a.RecordPeerProbe(cbKey, err)
}

// TriggerEdgeSync explicitly forces an immediate synchronization pass on a single SyncEdge
// (works for manual_once, cron_batch, interval_poll, and realtime_ws edges alike).
func (a *NodeAgent) TriggerEdgeSync(ctx context.Context, edgeID string) error {
	if !a.IsOnline() {
		return fmt.Errorf("node %s is offline", a.Engine.NodeID())
	}
	cfg := a.Engine.Config()
	if cfg == nil || !cfg.IsGraphMode() || cfg.Graph == nil {
		return fmt.Errorf("node %s is not in graph mode", a.Engine.NodeID())
	}
	edge, ok := cfg.Graph.GetEdge(edgeID)
	if !ok || edge == nil {
		return fmt.Errorf("edge %q not found", edgeID)
	}
	if !edge.Enabled {
		return fmt.Errorf("edge %q is disabled", edgeID)
	}
	me, ok := cfg.Graph.GetNode(a.Engine.NodeID())
	if !ok || me == nil {
		return fmt.Errorf("local node %s not found in graph", a.Engine.NodeID())
	}
	peerID, ok := topology.EdgePeerFor(edge, me.ID)
	if !ok {
		return fmt.Errorf("node %s is not an endpoint of edge %q", me.ID, edgeID)
	}
	if !cfg.Graph.ShouldNodeDialEdge(me.ID, edge) {
		return fmt.Errorf("node %s is not the dialer for edge %q (dial_direction=%s); trigger sync on peer %s instead",
			me.ID, edge.ID, edge.DialDirection, peerID)
	}
	peer, ok := cfg.Graph.GetNode(peerID)
	if !ok || peer == nil || !peer.Online {
		return fmt.Errorf("peer node %q is offline or missing", peerID)
	}

	ctx, leader := a.LeaderWriteContext(ctx)
	if !leader {
		return storage.ErrLeaseFenced
	}
	if !a.tryEnterInFlight() {
		return fmt.Errorf("node %s is shutting down", a.Engine.NodeID())
	}
	defer a.inFlight.Done()

	cbKey := storage.EdgeCheckpointKey(edge.ID)
	if !a.reservePeerSync(ctx, cbKey, true) {
		return fmt.Errorf("edge %q sync already in progress or cancelled", edgeID)
	}
	defer a.releasePeerSync(cbKey)

	if _, err := a.Engine.DrainLocalChanges(ctx, a.Tuning().BatchSize, a.Tuning().MaxBatchesPerCycle); err != nil && !errors.Is(err, engine.ErrLocalCaptureBacklog) {
		return err
	}
	job := graphEdgeSyncJob{graph: cfg.Graph, edge: edge, local: me, peer: peer}
	caughtUp, err := a.runGraphEdgeJob(ctx, cfg, job)
	a.recordEdgeRunOutcome(edge, cbKey, caughtUp, err, true)
	return err
}

// EdgeRuntimeSnapshotFor returns live edge telemetry for an incident edge on this node.
func (a *NodeAgent) EdgeRuntimeSnapshotFor(ctx context.Context, edge *topology.SyncEdge) EdgeRuntimeSnapshot {
	snap := EdgeRuntimeSnapshot{
		EdgeID: edge.ID,
		Status: "idle",
	}
	if !edge.Enabled {
		snap.Status = "paused"
		return snap
	}
	ck := storage.EdgeCheckpointKey(edge.ID)
	snap.PushCursor, _ = a.Engine.DB().GetCheckpoint(ctx, ck, "push")
	snap.PullCursor, _ = a.Engine.DB().GetCheckpoint(ctx, ck, "pull")
	if a.Tunnel != nil {
		snap.WSConnected = a.Tunnel.IsConnected(transport.EdgeTunnelKey(edge.ID))
	}
	a.edgeSchedMu.Lock()
	lastRun := a.edgeLastRun[edge.ID]
	cronAnchor := a.edgeCronAnchor[edge.ID]
	lastErr := a.edgeLastErr[edge.ID]
	a.edgeSchedMu.Unlock()
	if !lastRun.IsZero() {
		ts := lastRun
		snap.LastSyncAt = &ts
	}
	if edge.SyncMode == topology.EdgeSyncCronBatch && edge.CronExpr != "" {
		base := cronAnchor
		if base.IsZero() {
			base = time.Now()
		}
		if next, err := topology.NextTriggerAfter(edge.CronExpr, base); err == nil {
			snap.NextCronAt = &next
		}
	}
	if a.cb.IsOffline(ck) {
		snap.Status = "circuit_open"
		snap.LastError = lastErr
	} else if lastErr != "" {
		snap.Status = "error"
		snap.LastError = lastErr
	} else {
		snap.Status = "active"
	}
	return snap
}

func (a *NodeAgent) runGraphEdgeJob(ctx context.Context, cfg *model.ClusterConfig, job graphEdgeSyncJob) (bool, error) {
	if err := a.peerSyncContextErr(ctx, cfg); err != nil {
		return false, err
	}
	caughtUp, err := a.syncEdge(ctx, cfg, job.graph, job.edge, job.local, job.peer)
	if err == nil && job.edge.SyncMode == topology.EdgeSyncRealtimeWS && job.edge.TransportMode != topology.TransportSSHBastion && a.peerSyncContextErr(ctx, cfg) == nil {
		_ = a.Tunnel.DialPeerForEdge(ctx, job.edge.ID, job.peer.ID, job.peer.Endpoint)
	}
	return caughtUp, err
}

// syncEdge synchronizes one SyncEdge according to its data direction (unidirectional vs bidirectional)
// and dialer role (whether local node is SourceNodeID or TargetNodeID), returning whether both
// push and pull directions drained to tail (caughtUp).
func (a *NodeAgent) syncEdge(ctx context.Context, cfg *model.ClusterConfig, graph *topology.GraphTopology, edge *topology.SyncEdge, local, peer *topology.GraphNode) (bool, error) {
	t := a.Tuning()
	batchSize := t.BatchSize
	maxBatches := t.MaxBatchesPerCycle
	ck := storage.EdgeCheckpointKey(edge.ID)
	tunnelKey := transport.EdgeTunnelKey(edge.ID)

	// Determine required transport directions based on data-flow direction & endpoint role:
	// - If local == SourceNodeID: must PUSH outbound; if Bidirectional, also PULL inbound.
	// - If local == TargetNodeID: must PULL inbound; if Bidirectional, also PUSH outbound.
	doPush := edge.SourceNodeID == local.ID || edge.Bidirectional
	doPull := edge.TargetNodeID == local.ID || edge.Bidirectional

	blockedAtStart, wasBlockedAtStart := a.peerCapacityBlocked.Load(ck)
	var (
		wg           sync.WaitGroup
		pullErr      error
		pushErr      error
		pullCaughtUp = !doPull
		pushCaughtUp = !doPush
	)

	if doPull {
		wg.Add(1)
		safeGo("edge-pull-"+edge.ID, func() {
			defer wg.Done()
			pullCursor, cpErr := a.Engine.DB().GetCheckpoint(ctx, ck, "pull")
			if cpErr != nil {
				pullErr = &localDBError{err: cpErr}
				return
			}
			dirtyEmpty := false
			flushEmpty := func() {
				if dirtyEmpty {
					if err := a.Engine.SetSyncCheckpoint(ctx, ck, "pull", pullCursor); err != nil && pullErr == nil {
						pullErr = &localDBError{err: err}
					}
					dirtyEmpty = false
				}
			}
			defer flushEmpty()

			pullMaxBytes := a.maxBodyBytes()
			if cm := a.Client.MaxBodyBytes(); cm > 0 && cm < pullMaxBytes {
				pullMaxBytes = cm
			}
			pullLimit := batchSize
			for batch := 0; batch < maxBatches; batch++ {
				if err := a.peerSyncContextErr(ctx, cfg); err != nil {
					pullErr = err
					break
				}
				prevCursor := pullCursor
				resp, err := a.pullEdgeWithReplayCheck(ctx, graph, edge, peer, local, pullCursor, pullLimit, pullMaxBytes)
				if err != nil {
					if ov, isOv := transport.IsOversizedEventError(err); isOv {
						ovCopy := *ov
						ovCopy.NodeID = local.ID
						ovCopy.PeerID = peer.ID
						ovCopy.Direction = "pull"
						a.recordBlockedOversized("pull", ck, ovCopy)
						pullErr = err
						break
					}
					if transport.IsPayloadTooLargeError(err) {
						if hint := transport.ExtractMaxBodyHint(err); hint > 0 && hint < pullMaxBytes {
							pullMaxBytes = hint
						}
						if pullLimit > 1 {
							pullLimit = max(1, pullLimit/2)
							batch--
							continue
						}
						a.recordBlockedOversized("pull", ck, transport.OversizedEventError{
							NodeID: local.ID, PeerID: peer.ID, Direction: "pull",
							SeqID: pullCursor + 1, MaxBytes: pullMaxBytes, DetectedAt: time.Now(),
						})
					}
					pullErr = err
					break
				}
				a.clearBlockedOversized("pull", ck)
				if resp == nil {
					break
				}
				// Auto-heal remote DB rebuild via node_epoch tracking per edge
				if resp.NodeEpoch != "" {
					epKey := ck
					prevEpoch, known := a.Engine.GetPeerEpoch(ctx, epKey)
					if !known {
						if epErr := a.Engine.SetPeerEpoch(ctx, epKey, resp.NodeEpoch); epErr != nil {
							pullErr = &localDBError{err: epErr}
							break
						}
					} else if prevEpoch != resp.NodeEpoch {
						log.Printf("[TreeSync Graph] Edge %q peer %q node_epoch changed (%s -> %s); resetting pull cursor to 0",
							edge.ID, peer.ID, prevEpoch, resp.NodeEpoch)
						if cpErr := a.Engine.SetSyncCheckpoint(ctx, ck, "pull", 0); cpErr != nil {
							pullErr = &localDBError{err: cpErr}
							break
						}
						if epErr := a.Engine.SetPeerEpoch(ctx, epKey, resp.NodeEpoch); epErr != nil {
							pullErr = &localDBError{err: epErr}
							break
						}
						pullCursor = 0
						dirtyEmpty = false
						if !resp.CursorReset && prevCursor > 0 {
							continue
						}
					}
				}
				if len(resp.Events) > 0 {
					if _, applyErr := a.Engine.ApplyBatchForEdge(ctx, peer.ID, edge.ID, resp.Events); applyErr != nil {
						if transport.IsConfigStaleError(applyErr) {
							pullErr = applyErr
						} else {
							pullErr = &localDBError{err: applyErr}
						}
						break
					}
					if err := a.Engine.SetSyncCheckpoint(ctx, ck, "pull", resp.LastSeqID); err != nil {
						pullErr = &localDBError{err: err}
						break
					}
					pullCursor = resp.LastSeqID
					dirtyEmpty = false
				} else if resp.CursorReset || resp.LastSeqID > pullCursor {
					pullCursor = resp.LastSeqID
					dirtyEmpty = true
				}
				if !resp.HasMore || (!resp.CursorReset && resp.LastSeqID <= prevCursor) {
					pullCaughtUp = !resp.HasMore
					break
				}
			}
		})
	}

	var finalPushCursor int64
	if doPush {
		wg.Add(1)
		safeGo("edge-push-"+edge.ID, func() {
			defer wg.Done()
			pushCursor, cpErr := a.Engine.DB().GetCheckpoint(ctx, ck, "push")
			if cpErr != nil {
				pushErr = &localDBError{err: cpErr}
				return
			}
			// If this edge previously synced via reverse pull (DialDirection=target_to_source) or initialized
			// with pull_floor, align pushCursor monotonically with confirmed peer_pull_ack / valid pull_floor
			// so flipping DialDirection to source_to_target/mutual never wedges in ErrOutboxReplayBlocked!
			pullAck, ackErr := a.Engine.DB().GetCheckpoint(ctx, ck, "peer_pull_ack")
			pullFloor, floorErr := a.Engine.DB().GetCheckpoint(ctx, ck, "pull_floor")
			if ackErr == nil && floorErr == nil && (pullAck > pushCursor || pullFloor > pushCursor) {
				if maxSeqNow, mErr := a.Engine.DB().MaxOutboxSeq(ctx); mErr == nil {
					prunedThrough, _ := a.Engine.OutboxPrunedThrough(ctx)
					bound := max(maxSeqNow, prunedThrough)
					if pullFloor > 0 && pullFloor > bound {
						_ = a.Engine.SetSyncCheckpoint(ctx, ck, "pull_floor", 0)
						pullFloor = 0
					}
					if pullAck > bound {
						pullAck = 0
					}
					if advance := max(pullAck, pullFloor); advance > pushCursor {
						if err := a.Engine.SetSyncCheckpoint(ctx, ck, "push", advance); err != nil {
							pushErr = &localDBError{err: err}
							return
						}
						if pullFloor > 0 {
							_ = a.Engine.SetSyncCheckpoint(ctx, ck, "pull_floor", 0)
						}
						pushCursor = advance
					}
				}
			}
			defer func() { finalPushCursor = pushCursor }()
			dirtyEmpty := false
			flushEmpty := func() {
				if dirtyEmpty {
					if err := a.Engine.SetSyncCheckpoint(ctx, ck, "push", pushCursor); err != nil && pushErr == nil {
						pushErr = &localDBError{err: err}
					}
					dirtyEmpty = false
				}
			}
			defer flushEmpty()

			pushBudget := a.maxBodyBytes()
			if cm := a.Client.MaxBodyBytes(); cm > 0 && cm < pushBudget {
				pushBudget = cm
			}
			for batch := 0; batch < maxBatches; batch++ {
				if err := a.peerSyncContextErr(ctx, cfg); err != nil {
					pushErr = err
					break
				}
				prevCursor := pushCursor
				outResp, err := a.Engine.ReadPushBatchForEdge(ctx, edge.ID, peer.ID, pushCursor, batchSize)
				if err != nil {
					pushErr = &localDBError{err: err}
					break
				}
				// Check for unresolved OUTBOX_FORCE_PRUNED gap AFTER reading the batch so a concurrent
				// force-GC commit during ReadPushBatchForEdge is guaranteed to be observed before pushing!
				gap, gErr := a.Engine.CheckOutboxReplay(ctx, ck, pushCursor)
				if gErr != nil {
					pushErr = &localDBError{err: gErr}
					break
				}
				if gap != nil {
					pushErr = fmt.Errorf("%w: edge %s outbox history pruned through %d (push_cursor=%d); reconcile and resolve gap before resuming",
						engine.ErrOutboxReplayBlocked, edge.ID, gap.PrunedThroughSeq, pushCursor)
					break
				}
				if outResp == nil {
					break
				}
				toPush := outResp.Events
				if outResp.CursorReset {
					a.clearWSAckedSeqs(tunnelKey, 0)
				} else if len(toPush) > 0 {
					toPush = a.filterWSAckedEvents(tunnelKey, toPush, outResp.LastSeqID)
				}
				if len(toPush) > 0 {
					idx := 0
					chunkMaxCount := len(toPush)
					for idx < len(toPush) {
						rem := len(toPush) - idx
						if chunkMaxCount <= 0 || chunkMaxCount > rem {
							chunkMaxCount = rem
						}
						chunk, rawPayload, chunkBytes, ovErr, packErr := transport.PackPushRequestPrefixBytes(local.ID, edge.ID, toPush[idx:], chunkMaxCount, pushBudget)
						if packErr != nil {
							pushErr = &localDBError{err: packErr}
							break
						}
						if ovErr != nil {
							ovCopy := *ovErr
							ovCopy.NodeID = local.ID
							ovCopy.PeerID = peer.ID
							ovCopy.Direction = "push"
							a.recordBlockedOversized("push", ck, ovCopy)
							pushErr = ovErr
							break
						}
						_, pErr := a.Client.PushEdgeFromRaw(ctx, graph, edge, peer, local, rawPayload, len(chunk))
						if transport.IsConfigStaleError(pErr) && graph.ControlPlaneNodeID != "" && local.ID == graph.ControlPlaneNodeID {
							// Auto-heal lagging peer config ONLY from the authorized Control Plane node.
							if _, cfgErr := a.Client.PushConfigGraph(ctx, graph, peer, local, cfg); cfgErr == nil {
								_, pErr = a.Client.PushEdgeFromRaw(ctx, graph, edge, peer, local, rawPayload, len(chunk))
							}
						}
						if pErr != nil && transport.IsPayloadTooLargeError(pErr) {
							if hint := transport.ExtractMaxBodyHint(pErr); hint > 0 && hint < pushBudget {
								pushBudget = hint
							} else {
								pushBudget = max(int64(4096), pushBudget/2)
							}
							if len(chunk) > 1 {
								chunkMaxCount = max(1, len(chunk)/2)
								continue
							}
							evt := chunk[0]
							a.recordBlockedOversized("push", ck, transport.OversizedEventError{
								NodeID: local.ID, PeerID: peer.ID, Direction: "push",
								SeqID: evt.SeqID, EventID: evt.EventID, TableName: evt.TableName, PKValue: evt.PKValue,
								EventBytes: chunkBytes, MaxBytes: pushBudget, DetectedAt: time.Now(),
							})
						}
						if pErr != nil {
							pushErr = pErr
							break
						}
						a.clearBlockedOversized("push", ck)
						idx += len(chunk)
						chunkMaxCount = len(toPush) - idx
						// Persist intermediate checkpoint per confirmed chunk so a failure on chunk K+1 never re-sends chunks 1..K.
						if idx < len(toPush) {
							if lastChunkSeq := chunk[len(chunk)-1].SeqID; lastChunkSeq > pushCursor {
								if err := a.Engine.SetSyncCheckpoint(ctx, ck, "push", lastChunkSeq); err != nil {
									pushErr = &localDBError{err: err}
									break
								}
								pushCursor = lastChunkSeq
								dirtyEmpty = false
							}
						}
					}
					if pushErr != nil {
						break
					}
					if err := a.Engine.SetSyncCheckpoint(ctx, ck, "push", outResp.LastSeqID); err != nil {
						pushErr = &localDBError{err: err}
						break
					}
					pushCursor = outResp.LastSeqID
					dirtyEmpty = false
				} else if outResp.CursorReset || outResp.LastSeqID > pushCursor {
					pushCursor = outResp.LastSeqID
					dirtyEmpty = true
				}
				if !outResp.HasMore || (!outResp.CursorReset && outResp.LastSeqID <= prevCursor) {
					pushCaughtUp = !outResp.HasMore
					break
				}
			}
		})
	}

	wg.Wait()
	if pushCaughtUp && pushErr == nil && a.Tunnel != nil && a.peerSyncContextErr(ctx, cfg) == nil {
		a.Tunnel.ResumePushIfCaughtUp(tunnelKey, finalPushCursor)
	}
	if wasBlockedAtStart && pullErr == nil && pushErr == nil && pushCaughtUp {
		a.peerCapacityBlocked.CompareAndDelete(ck, blockedAtStart)
	}
	if pullErr != nil {
		return false, pullErr
	}
	if pushErr != nil {
		return false, pushErr
	}
	return pullCaughtUp && pushCaughtUp, nil
}

// PropagateGraphConfigWithReceipts broadcasts a graph-mode ClusterConfig to ALL other online nodes
// across all disconnected subgraphs in parallel (no tree-ancestor restriction!).
func (a *NodeAgent) PropagateGraphConfigWithReceipts(ctx context.Context, cfg *model.ClusterConfig) (map[string]error, map[string]*model.ApplyConfigReceipt) {
	errs := make(map[string]error)
	receipts := make(map[string]*model.ApplyConfigReceipt)
	if err := a.Engine.HotReloadConfig(ctx, cfg); err != nil {
		errs[a.Engine.NodeID()] = err
		return errs, receipts
	}
	a.ReconcileGraphTunnels(cfg)
	localDigest, localActAt := a.Engine.ConfigActivationMeta()
	var localActPtr *time.Time
	if !localActAt.IsZero() {
		ts := localActAt
		localActPtr = &ts
	}
	receipts[a.Engine.NodeID()] = &model.ApplyConfigReceipt{
		Status:           "reloaded",
		Version:          cfg.Version,
		PersistedVersion: a.Engine.PersistedConfigVersion(),
		ConfigDigest:     localDigest,
		ActivatedAt:      localActPtr,
	}
	if cfg == nil || cfg.Graph == nil {
		return errs, receipts
	}
	me, _ := cfg.Graph.GetNode(a.Engine.NodeID())
	if me == nil {
		me = &topology.GraphNode{ID: a.Engine.NodeID(), Online: true}
	}

	const perPeerTimeout = 5 * time.Second
	sem := make(chan struct{}, 16)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, n := range cfg.Graph.AllNodesSorted() {
		if n == nil || n.ID == a.Engine.NodeID() || n.Endpoint == "" {
			continue
		}
		target := n.Clone()
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			mu.Lock()
			if target.Online {
				errs[target.ID] = ctx.Err()
			}
			mu.Unlock()
			continue
		}
		wg.Add(1)
		safeGo("propagate-graph-config-"+target.ID, func() {
			defer wg.Done()
			defer func() { <-sem }()
			timeout := perPeerTimeout
			if !target.Online {
				timeout = 2 * time.Second
			}
			pushCtx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			dialTarget := target.Clone()
			dialTarget.Online = true
			rec, err := a.Client.PushConfigGraph(pushCtx, cfg.Graph, dialTarget, me, cfg)
			if err != nil {
				if target.Online {
					mu.Lock()
					errs[target.ID] = err
					mu.Unlock()
				}
				return
			}
			if rec != nil {
				mu.Lock()
				receipts[target.ID] = rec
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return errs, receipts
}
