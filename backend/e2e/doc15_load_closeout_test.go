//go:build dbmatrix && loadbaseline

package e2e

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

func delayLoadHTTP(t *testing.T, upstream string, delay time.Duration) string {
	t.Helper()
	target, err := url.Parse(upstream)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	wait := func(ctx context.Context) error {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	proxy.ModifyResponse = func(resp *http.Response) error {
		return wait(resp.Request.Context())
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if wait(r.Context()) == nil {
			proxy.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

type loadSnapshotOverlap struct {
	west                 loadSnapshotResult
	auditTime, pruneTime time.Duration
	during, after        int64
}

func measureCloseoutSnapshots(ctx context.Context, source, east, west *server.NodeAgent, from *topology.Node) (loadSnapshotResult, loadSnapshotOverlap) {
	ctx, cancel := context.WithCancel(ctx)
	var running sync.WaitGroup
	defer func() {
		cancel()
		running.Wait()
	}()
	ready, resume := make(chan struct{}, 2), make(chan struct{})
	opened := func() error {
		ready <- struct{}{}
		select {
		case <-resume:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	results := [2]chan loadSnapshotResult{make(chan loadSnapshotResult, 1), make(chan loadSnapshotResult, 1)}
	for i, target := range []*server.NodeAgent{east, west} {
		running.Go(func() {
			results[i] <- measureLoadSnapshotWithBoundary(ctx, target, from, "load_inventory", opened)
		})
	}
	for range results {
		select {
		case <-ready:
		case failure := <-results[0]:
			return failure, loadSnapshotOverlap{}
		case failure := <-results[1]:
			return failure, loadSnapshotOverlap{}
		case <-ctx.Done():
			return loadSnapshotResult{err: ctx.Err()}, loadSnapshotOverlap{}
		}
	}

	var checks loadSnapshotOverlap
	var auditErr, pruneErr error
	var maintenance sync.WaitGroup
	maintenance.Go(func() {
		start := time.Now()
		_, auditErr = source.CompareWithTarget(ctx, "load_orders", source.Engine.Config().Topology.Nodes["east"])
		checks.auditTime = time.Since(start)
	})
	maintenance.Go(func() {
		start := time.Now()
		report, err := source.RunSidecarGC(ctx)
		checks.during = report.OutboxDeleted
		checks.pruneTime = time.Since(start)
		pruneErr = err
	})
	maintenance.Wait()
	close(resume)
	copied := <-results[0]
	checks.west = <-results[1]
	report, err := source.RunSidecarGC(ctx)
	checks.after = report.OutboxDeleted
	copied.err = errors.Join(copied.err, checks.west.err, auditErr, pruneErr, err)
	if copied.err == nil && (checks.during != 0 || checks.after != loadWriters) {
		copied.err = fmt.Errorf("snapshot cleanup deleted %d rows during sessions and %d after close; want 0 and %d",
			checks.during, checks.after, loadWriters)
	}
	return copied, checks
}

type loadRelayProbe struct {
	west     *storage.PostgresAdapter
	markers  map[int64]int64
	seq      int64
	captured int
	acks     []loadRelayAck
}

type loadRelayAck struct {
	at  time.Time
	ack int64
}

func (p *loadRelayProbe) sample(ctx context.Context) (int64, error) {
	ack, err := p.west.GetCheckpoint(ctx, "leaf", "push")
	if err != nil {
		return 0, err
	}
	seenAt := time.Now()
	if n := len(p.acks); n > 0 && ack < p.acks[n-1].ack {
		return 0, fmt.Errorf("leaf durable acknowledgement regressed to %d", ack)
	}
	// Only scan an acknowledged window. Parallel relay transactions can commit
	// out of sequence, and reading beyond the checkpoint can skip a lower ID.
	rows, err := p.west.DB().QueryContext(ctx, "SELECT seq_id, pk_value FROM load_west_meta._sync_outbox WHERE seq_id > $1 AND seq_id <= $2 ORDER BY seq_id", p.seq, ack)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		if err := rows.Scan(&p.seq, &id); err != nil {
			return 0, err
		}
		p.captured++
		if id > loadFirstID && (id-loadFirstID)%loadBatchRows == 1 {
			if _, exists := p.markers[id]; exists {
				return 0, fmt.Errorf("west relayed duplicate marker %d", id)
			}
			p.markers[id] = p.seq
		}
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	p.acks = append(p.acks, loadRelayAck{at: seenAt, ack: ack})
	return ack, nil
}

func logLoadRelay(t *testing.T, probe loadProbe, windows []loadWindow, commits []loadCommit, checks loadSnapshotOverlap, final loadPoint) {
	t.Helper()
	for _, w := range windows {
		var latencies []time.Duration
		for _, c := range commits {
			if c.At.Before(w.Start.At) || !c.At.Before(w.End.At) {
				continue
			}
			seq := probe.relay.markers[c.ID]
			i := sort.Search(len(probe.relay.acks), func(i int) bool { return probe.relay.acks[i].ack >= seq })
			if seq == 0 || i == len(probe.relay.acks) {
				t.Fatalf("no durable leaf confirmation for marker %d", c.ID)
			}
			latencies = append(latencies, max(0, probe.relay.acks[i].at.Sub(c.At)))
		}
		emitLoadJSON(t, "load_leaf_phase", map[string]any{"name": w.Name, "ack": loadQuantiles(latencies)})
	}
	emitLoadJSON(t, "load_overlap_verified", map[string]any{
		"west_snapshot_rows": checks.west.rows, "west_fetch": loadQuantiles(checks.west.fetch), "west_apply": loadQuantiles(checks.west.apply),
		"audit_seconds": checks.auditTime.Seconds(), "cleanup_seconds": checks.pruneTime.Seconds(),
		"pruned_during_snapshots": checks.during, "pruned_after_snapshots": checks.after,
		"leaf_ack": final.LeafAck, "west_outbox_events": probe.relay.captured,
	})
}

func verifyLoadTombstones(t *testing.T, ctx context.Context, db storage.DBAdapter, peer string, deleted []int64) {
	t.Helper()
	for _, id := range deleted {
		meta, err := db.GetRowMeta(ctx, "load_orders", strconv.FormatInt(id, 10))
		if err != nil || meta == nil {
			t.Fatalf("%s tombstone %d: %v %v", peer, id, meta, err)
		}
		if _, ok := meta.ColStamps[conflict.DeletedMetaSentinel]; !ok {
			t.Fatalf("%s missing tombstone %d", peer, id)
		}
	}
}
