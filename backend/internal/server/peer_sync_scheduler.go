package server

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/topology"
)

var errPeerSyncConfigChanged = errors.New("peer sync topology changed")

type peerSyncRoute uint8

const (
	peerSyncChild peerSyncRoute = iota
	peerSyncBypass
	peerSyncParent
	peerSyncRecoveryProbe
)

type peerSyncJob struct {
	topo  *topology.Topology
	peer  *topology.Node
	local *topology.Node
	route peerSyncRoute
}

func (a *NodeAgent) childSyncJobs(topo *topology.Topology, me *topology.Node) []peerSyncJob {
	children := topo.ChildrenOf(me.ID)
	jobs := make([]peerSyncJob, 0, len(children))
	for _, child := range children {
		if !child.Online {
			a.cb.MarkForcedOffline(child.ID, true)
			continue
		}
		if a.cb.IsForcedOffline(child.ID) {
			a.cb.MarkForcedOffline(child.ID, false)
		}
		jobs = append(jobs, peerSyncJob{topo, child, me, peerSyncChild})
	}
	return jobs
}

func (a *NodeAgent) failoverSyncJobs(topo *topology.Topology, me *topology.Node) (probes, bypass []peerSyncJob) {
	for _, id := range a.cb.OpenPeers() {
		desc, ok := topo.Get(id)
		if ok && desc.Online && desc.ParentID != me.ID && topo.IsAncestor(me.ID, desc.ID) {
			probes = append(probes, peerSyncJob{topo, desc, me, peerSyncRecoveryProbe})
		}
	}
	effective := a.effectiveTopology(topo)
	seen := make(map[string]bool)
	targets := effective.FailoverBypassTargets(me.ID)
	targets = append(targets, a.collectPartialPartitionBypassTargets(topo, effective, me)...)
	var ids []string
	for _, target := range targets {
		if !seen[target.ID] {
			seen[target.ID] = true
			ids = append(ids, target.ID)
			bypass = append(bypass, peerSyncJob{effective, target, me, peerSyncBypass})
		}
	}
	a.Engine.SetActiveBypassTargets(ids)
	a.Engine.SetFailoverState(len(ids) > 0, "")
	return probes, bypass
}

func parentSyncJobs(topo *topology.Topology, me *topology.Node) []peerSyncJob {
	parent := topo.ParentOf(me.ID)
	if parent != nil && parent.Online && (me.TransportMode == topology.TransportDirectPushPull ||
		(me.TransportMode == topology.TransportSSHBastion && me.Bastion.Enabled)) {
		return []peerSyncJob{{topo, parent, me, peerSyncParent}}
	}
	return nil
}

// Background ticks rotate across eligible peers without waiting for capacity or queuing duplicate turns.
func (a *NodeAgent) schedulePeerSyncJobs(ctx context.Context, cfg *model.ClusterConfig, jobs []peerSyncJob) {
	if len(jobs) == 0 {
		return
	}
	start := a.nextPeerSync % len(jobs)
	for i := range jobs {
		idx := (start + i) % len(jobs)
		if _, started := a.startPeerSyncJob(ctx, cfg, jobs[idx], false); started {
			a.nextPeerSync = idx + 1
		}
	}
}

func (a *NodeAgent) runPeerSyncJobs(ctx context.Context, cfg *model.ClusterConfig, jobs []peerSyncJob) {
	var running []<-chan struct{}
	for _, job := range jobs {
		if done, _ := a.startPeerSyncJob(ctx, cfg, job, true); done != nil {
			running = append(running, done)
		}
	}
	for _, done := range running {
		<-done
	}
}

func (a *NodeAgent) startPeerSyncJob(ctx context.Context, cfg *model.ClusterConfig, job peerSyncJob, wait bool) (<-chan struct{}, bool) {
	peerID := job.peer.ID
	if a.peerSyncContextErr(ctx, cfg) != nil || !a.reservePeerSync(ctx, peerID, wait) {
		return nil, false
	}
	wasOffline := a.cb.IsOffline(peerID)
	if (job.route == peerSyncRecoveryProbe && !wasOffline) || a.peerSyncContextErr(ctx, cfg) != nil ||
		!a.tryEnterInFlight() {
		a.releasePeerSync(peerID)
		return nil, false
	}
	if !a.cb.Allow(peerID) {
		a.releasePeerSync(peerID)
		a.inFlight.Done()
		return nil, false
	}
	probe := job.route == peerSyncRecoveryProbe || (job.route == peerSyncChild && wasOffline)
	var done chan struct{}
	if wait && !probe {
		done = make(chan struct{})
	}
	safeGo("peer-sync-"+peerID, func() {
		defer a.inFlight.Done()
		if done != nil {
			defer close(done)
		}
		defer a.releasePeerSync(peerID)
		err := a.peerSyncContextErr(ctx, cfg)
		if err == nil {
			err = a.runPeerSyncJob(ctx, cfg, job, probe)
		}
		if errors.Is(err, errPeerSyncConfigChanged) || a.Engine.Config() != cfg {
			a.cb.ReleaseHalfOpen(peerID)
			return
		}
		a.recordPeerProbe(peerID, err)
	})
	return done, true
}

func (a *NodeAgent) runPeerSyncJob(ctx context.Context, cfg *model.ClusterConfig, job peerSyncJob, probe bool) error {
	if probe {
		timeout := 3 * time.Second
		if job.route == peerSyncChild {
			timeout = 4 * time.Second
		}
		probeCtx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		_, err := a.Client.Health(probeCtx, job.topo, job.peer, job.local)
		return err
	}
	if job.route == peerSyncChild && job.peer.TransportMode == topology.TransportSSHBastion {
		st, err := a.Client.Health(ctx, job.topo, job.peer, job.local)
		if err != nil || st == nil {
			return err
		}
		if err := a.peerSyncContextErr(ctx, cfg); err != nil {
			return err
		}
		a.setChildUnreachablePeers(job.peer.ID, st.UnreachablePeers)
		if !containsPeerID(st.UnreachablePeers, job.local.ID) {
			return nil
		}
		log.Printf("[TreeSync Failover] %s reports parent %s unreachable via SSH bastion; auto-falling back to direct parent pull/push", job.peer.ID, job.local.ID)
		a.bastionFallbackTotal.Add(1)
	}
	err := a.syncWithPeer(ctx, cfg, job.topo, job.peer, job.local)
	if err == nil && job.route == peerSyncChild && job.peer.TransportMode == topology.TransportReverseWSTunnel && a.peerSyncContextErr(ctx, cfg) == nil {
		_ = a.Tunnel.DialChild(ctx, job.peer.ID, job.peer.Endpoint)
	}
	return err
}

func (a *NodeAgent) peerSyncContextErr(ctx context.Context, cfg *model.ClusterConfig) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if a.Engine.Config() != cfg || !a.online.Load() {
		return errPeerSyncConfigChanged
	}
	return nil
}

func (a *NodeAgent) reservePeerSync(ctx context.Context, id string, wait bool) bool {
	for ctx.Err() == nil && a.IsOnline() {
		a.peerSyncMu.Lock()
		_, active := a.activePeerSyncs[id]
		if !active && len(a.activePeerSyncs) < a.Tuning().MaxConcurrency {
			a.activePeerSyncs[id] = struct{}{}
			a.peerSyncMu.Unlock()
			return true
		}
		if !wait {
			a.peerSyncMu.Unlock()
			return false
		}
		if a.peerSyncWake == nil {
			a.peerSyncWake = make(chan struct{})
		}
		wake := a.peerSyncWake
		a.peerSyncMu.Unlock()
		select {
		case <-wake:
		case <-ctx.Done():
			return false
		case <-a.stopCh:
			return false
		}
	}
	return false
}

func (a *NodeAgent) releasePeerSync(id string) {
	a.peerSyncMu.Lock()
	delete(a.activePeerSyncs, id)
	a.wakePeerSyncWaiters()
	a.peerSyncMu.Unlock()
}

// wakePeerSyncWaiters is called with peerSyncMu held.
func (a *NodeAgent) wakePeerSyncWaiters() {
	if a.peerSyncWake != nil {
		close(a.peerSyncWake)
		a.peerSyncWake = nil
	}
}
