package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/transport"
)

const (
	sidecarSampleInterval = 30 * time.Second
	sidecarSampleTimeout  = 2 * time.Second
)

var ErrSidecarCapacity = errors.New("sidecar storage is under capacity pressure")

func writeSyncCapacityUnavailable(w http.ResponseWriter, err error) bool {
	if !storage.IsCapacityError(err) {
		return false
	}
	w.Header().Set("X-TreeSync-Error", transport.SidecarCapacityCode)
	http.Error(w, ErrSidecarCapacity.Error(), http.StatusServiceUnavailable)
	return true
}

type SidecarStatus struct {
	Backlog          engine.OutboxBacklog
	BacklogOK        bool
	BacklogWarning   bool
	SampledAt        time.Time
	Capacity         storage.SidecarCapacity
	CapacityProbeOK  bool
	CapacityPressure bool
	WriteFailures    uint64
}

func (a *NodeAgent) probeSidecarCapacity(ctx context.Context, tuning RuntimeTuning) (storage.SidecarCapacity, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, sidecarSampleTimeout)
	defer cancel()
	capacity, err := storage.ProbeSidecarCapacity(ctx, a.Engine.DB(), tuning.SidecarCapacityPath)
	pressure := capacity.QuotaFull || (capacity.FreeKnown && capacity.FreeBytes>>20 < uint64(tuning.SidecarMinFreeMB))
	return capacity, pressure, err
}

// RefreshSidecarStatus runs bounded DB probes independently of GC; scrapes use the cached sample.
func (a *NodeAgent) RefreshSidecarStatus(ctx context.Context) SidecarStatus {
	if !a.sidecarSampling.CompareAndSwap(false, true) {
		return a.SidecarStatus()
	}
	defer a.sidecarSampling.Store(false)
	tuning := a.Tuning()
	capacity, pressure, capacityErr := a.probeSidecarCapacity(ctx, tuning)
	queryCtx, cancel := context.WithTimeout(ctx, sidecarSampleTimeout)
	backlog, backlogErr := a.Engine.UnconfirmedOutboxBacklog(queryCtx)
	cancel()
	now := time.Now()
	ageSeconds := int64(backlog.OldestAge(now) / time.Second)
	previous := a.sidecarSample.Load()
	sample := &SidecarStatus{
		Backlog: backlog, BacklogOK: backlogErr == nil, SampledAt: now,
		BacklogWarning: backlogErr == nil && (backlog.Rows >= int64(tuning.OutboxWarnRows) || ageSeconds >= int64(tuning.OutboxWarnAgeSec)),
		Capacity:       capacity, CapacityProbeOK: capacityErr == nil, CapacityPressure: pressure,
	}
	if previous != nil {
		if backlogErr != nil {
			sample.Backlog = previous.Backlog
			sample.BacklogWarning = previous.BacklogWarning
		}
		if capacityErr != nil {
			sample.CapacityPressure = sample.CapacityPressure || previous.CapacityPressure
		}
	}
	a.sidecarSample.Store(sample)
	status := a.SidecarStatus()
	// Compare capacity transitions to the previous sampled state, including write errors.
	lastPressure := a.sidecarLoggedPressure.Swap(status.CapacityPressure)
	if status.BacklogOK && status.BacklogWarning && (previous == nil || !previous.BacklogWarning || previous.Backlog.SlowestPeer != status.Backlog.SlowestPeer) {
		log.Printf("[TreeSync Sidecar] node=%s warning: outbox unconfirmed_rows=%d oldest_seconds=%d slowest_peer=%s",
			a.Engine.NodeID(), backlog.Rows, ageSeconds, backlog.SlowestPeer)
	}
	if status.BacklogOK && !status.BacklogWarning && previous != nil && previous.BacklogWarning {
		log.Printf("[TreeSync Sidecar] node=%s outbox backlog warning cleared", a.Engine.NodeID())
	}
	if status.CapacityPressure != lastPressure {
		log.Printf("[TreeSync Sidecar] node=%s capacity_pressure=%t free_known=%t free_bytes=%d sqlite_quota_full=%t write_failures_total=%d",
			a.Engine.NodeID(), status.CapacityPressure, capacity.FreeKnown, capacity.FreeBytes, capacity.QuotaFull, status.WriteFailures)
	}
	if capacityErr != nil && ctx.Err() == nil && (previous == nil || previous.CapacityProbeOK) {
		log.Printf("[TreeSync Sidecar] node=%s capacity probe: %v", a.Engine.NodeID(), capacityErr)
	}
	if backlogErr != nil && ctx.Err() == nil && (previous == nil || previous.BacklogOK) {
		log.Printf("[TreeSync Sidecar] node=%s backlog probe: %v", a.Engine.NodeID(), backlogErr)
	}
	return status
}

func (a *NodeAgent) SidecarStatus() SidecarStatus {
	var status SidecarStatus
	if sample := a.sidecarSample.Load(); sample != nil {
		status = *sample
	}
	writes := a.Engine.SidecarWriteStatus()
	status.CapacityPressure = status.CapacityPressure || writes.Active
	status.WriteFailures = writes.Failures
	return status
}

func (a *NodeAgent) runSidecarMonitor(ctx context.Context) {
	ticker := time.NewTicker(sidecarSampleInterval)
	defer ticker.Stop()
	for {
		a.RefreshSidecarStatus(ctx)
		select {
		case <-ctx.Done():
			return
		case <-a.stopCh:
			return
		case <-ticker.C:
		}
	}
}

func (a *NodeAgent) checkRepairCapacity(ctx context.Context) error {
	_, pressure, err := a.probeSidecarCapacity(ctx, a.Tuning())
	if err != nil {
		return fmt.Errorf("check sidecar capacity before repair: %w", err)
	}
	if pressure || a.Engine.SidecarWriteStatus().Active {
		return ErrSidecarCapacity
	}
	return nil
}

func (a *NodeAgent) capacityBlockedNeighbors() int {
	cfg := a.Engine.Config()
	if cfg == nil {
		return 0
	}
	count := 0
	if cfg.IsGraphMode() && cfg.Graph != nil {
		seen := make(map[string]bool)
		for _, outView := range cfg.Graph.LogicalOutEdges(a.Engine.NodeID()) {
			if outView.Edge == nil || !outView.Edge.Enabled {
				continue
			}
			ck := storage.EdgeCheckpointKey(outView.Edge.ID)
			if seen[ck] {
				continue
			}
			seen[ck] = true
			if _, blocked := a.peerCapacityBlocked.Load(ck); blocked {
				count++
			}
		}
		return count
	}
	if cfg.Topology == nil {
		return 0
	}
	for _, peer := range cfg.Topology.NeighborsOf(a.Engine.NodeID()) {
		if _, blocked := a.peerCapacityBlocked.Load(peer.ID); blocked {
			count++
		}
	}
	return count
}

// WriteSidecarMetrics exposes the same local measurements on the node and console endpoints.
func (a *NodeAgent) WriteSidecarMetrics(w io.Writer) {
	status := a.SidecarStatus()
	node := a.Engine.NodeID()
	gauge := func(name, help string, value any) {
		fmt.Fprintf(w, "# HELP %[1]s %[2]s\n# TYPE %[1]s gauge\n%[1]s{node=%[3]q} %[4]v\n", name, help, node, value)
	}
	flag := func(name, help string, value bool) {
		n := 0
		if value {
			n = 1
		}
		gauge(name, help, n)
	}
	flag("treesync_outbox_backlog_sample_ok", "Whether the unconfirmed outbox backlog sample succeeded", status.BacklogOK)
	if status.BacklogOK {
		gauge("treesync_outbox_unconfirmed_rows", "Outbox rows above the slowest durable neighbor acknowledgment", status.Backlog.Rows)
		gauge("treesync_outbox_oldest_unconfirmed_seconds", "Age of the oldest unconfirmed outbox row", int64(status.Backlog.OldestAge(time.Now())/time.Second))
		flag("treesync_outbox_backlog_warning", "Whether unconfirmed outbox rows or oldest age reached the warning threshold", status.BacklogWarning)
	}
	flag("treesync_sidecar_capacity_probe_ok", "Whether the configured sidecar capacity probe succeeded", status.CapacityProbeOK)
	flag("treesync_sidecar_capacity_pressure", "Whether the sidecar has low free space, an exhausted SQLite page budget, or an active capacity write failure", status.CapacityPressure)
	gauge("treesync_outbox_capacity_blocked_peers", "Neighbors that reported capacity exhaustion and have yet to confirm the outbox tail", a.capacityBlockedNeighbors())
	if status.CapacityProbeOK && status.Capacity.FreeKnown {
		gauge("treesync_sidecar_free_bytes", "Available bytes on the local sidecar volume", status.Capacity.FreeBytes)
	}
	fmt.Fprintf(w, "# HELP treesync_sidecar_capacity_failures_total Sidecar operations that observed retryable storage exhaustion\n"+
		"# TYPE treesync_sidecar_capacity_failures_total counter\n"+
		"treesync_sidecar_capacity_failures_total{node=%q} %d\n", node, status.WriteFailures)
}
