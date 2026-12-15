//go:build dbmatrix && loadbaseline

package e2e

import (
	"context"
	"crypto/sha512"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"runtime/metrics"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

type loadCommit struct {
	ID      int64
	At      time.Time
	Latency time.Duration
}

type loadWriterReport struct {
	Commits []loadCommit
	Deleted []int64
	Err     error
}

func measureLoadWriter(ctx context.Context, db *sql.DB, stop <-chan struct{}, interval time.Duration, worker, hotID int) (out loadWriterReport) {
	query := "INSERT INTO load_orders (id,revision,payload) VALUES " + strings.TrimSuffix(strings.Repeat("(?,1,?),", loadBatchRows), ",")
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	stride := int64(loadWriters * loadBatchRows)
	id := int64(loadFirstID + worker*loadBatchRows + 1)
	for batch := 0; ; batch++ {
		select {
		case <-stop:
			return out
		case <-ctx.Done():
			out.Err = ctx.Err()
			return out
		case <-ticker.C:
		}
		args := make([]any, 0, 2*loadBatchRows)
		for row := id; row < id+loadBatchRows; row++ {
			one := sha512.Sum512(fmt.Appendf(nil, "orders:%d:1", row))
			two := sha512.Sum512(fmt.Appendf(nil, "orders:%d:2", row))
			args = append(args, row, hex.EncodeToString(one[:])+hex.EncodeToString(two[:]))
		}
		var deleteID int64
		if batch%5 == 4 {
			// Delete a previous batch's last row. The first row remains a unique measurement marker.
			deleteID = id - stride + loadBatchRows - 1
		}
		before := time.Now()
		if err := commitLoadBatch(ctx, db, query, args, hotID, deleteID); err != nil {
			out.Err = fmt.Errorf("writer %d batch %d: %w", worker, batch, err)
			return out
		}
		at := time.Now()
		out.Commits = append(out.Commits, loadCommit{ID: id, At: at, Latency: at.Sub(before)})
		if deleteID != 0 {
			out.Deleted = append(out.Deleted, deleteID)
		}
		id += stride
	}
}

func commitLoadBatch(ctx context.Context, db *sql.DB, query string, args []any, hotID int, deleteID int64) error {
	ctx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, query, args...); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "UPDATE load_orders SET revision=revision+1 WHERE id=?", hotID); err != nil {
		return err
	}
	if deleteID != 0 {
		if _, err := tx.ExecContext(ctx, "DELETE FROM load_orders WHERE id=?", deleteID); err != nil {
			return err
		}
	}
	return tx.Commit()
}

type loadPoint struct {
	At        time.Time
	Seq       int64
	Ack       [2]int64
	Pending   [2]int
	Confirmed [2]int
	InUse     [3]int
	Waits     [3]int64
	WaitTime  [3]time.Duration
	Shards    [2]int
	HeapBytes uint64
	LeafAck   int64
}

type loadWindow struct {
	Name       string
	Start, End loadPoint
}

type loadProbe struct {
	source   *storage.MySQLAdapter
	agents   [2]*server.NodeAgent
	markers  map[int64]int64
	seqs     []int64
	points   []loadPoint
	captured int
	relay    *loadRelayProbe
}

func (p *loadProbe) sample(t *testing.T, ctx context.Context) loadPoint {
	t.Helper()
	var point loadPoint
	if len(p.seqs) > 0 {
		point.Seq = p.seqs[len(p.seqs)-1]
	}
	rows, err := p.source.DB().QueryContext(ctx, `SELECT seq_id, pk_value
		FROM treesync_meta._sync_outbox WHERE seq_id > ? ORDER BY seq_id`, point.Seq)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var key int64
		if err := rows.Scan(&point.Seq, &key); err != nil {
			t.Fatal(err)
		}
		p.seqs = append(p.seqs, point.Seq)
		if key > loadFirstID && (key-loadFirstID)%loadBatchRows == 1 {
			if _, exists := p.markers[key]; exists {
				t.Fatalf("unexpected duplicate outbox marker %d", key)
			}
			p.markers[key] = point.Seq
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	p.captured = len(p.seqs)
	for i, peer := range loadPeers {
		cp, err := p.source.GetCheckpoint(ctx, peer, "push")
		if err != nil {
			t.Fatal(err)
		}
		if len(p.points) > 0 && cp < p.points[len(p.points)-1].Ack[i] {
			t.Fatalf("%s acknowledgement regressed to %d", peer, cp)
		}
		point.Ack[i] = cp
		point.Confirmed[i] = sort.Search(len(p.seqs), func(j int) bool { return p.seqs[j] > cp })
		point.Pending[i] = len(p.seqs) - point.Confirmed[i]
		point.Shards[i] = int(p.agents[i].Engine.ApplyShardsInUse())
		point.setPool(i+1, p.agents[i].Engine.DB().(storage.DBPoolStatsAdapter).DBStats())
	}
	point.setPool(0, p.source.DBStats())
	if p.relay != nil {
		if point.LeafAck, err = p.relay.sample(ctx); err != nil {
			t.Fatal(err)
		}
	}
	mem := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(mem)
	point.HeapBytes = mem[0].Value.Uint64()
	point.At = time.Now()
	p.points = append(p.points, point)
	return point
}

func (p *loadPoint) setPool(i int, stats sql.DBStats) {
	p.InUse[i], p.Waits[i], p.WaitTime[i] = stats.InUse, stats.WaitCount, stats.WaitDuration
}

func (p *loadProbe) run(t *testing.T, ctx context.Context, deadline time.Time, ready func(loadPoint) bool) loadPoint {
	t.Helper()
	ticker := time.NewTicker(loadPollInterval)
	defer ticker.Stop()
	for {
		point := p.sample(t, ctx)
		if ready != nil && ready(point) || !point.At.Before(deadline) {
			return point
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

type loadPercentiles struct {
	Samples int     `json:"samples"`
	P50     float64 `json:"p50_ms"`
	P95     float64 `json:"p95_ms"`
	P99     float64 `json:"p99_ms"`
}

type loadSnapshotResult struct {
	rows         int
	fetch, apply []time.Duration
	err          error
}

// Time the production signed page endpoint and the same engine apply used by pull bootstrap.
func measureLoadSnapshot(ctx context.Context, target *server.NodeAgent, source *topology.Node, table string) (result loadSnapshotResult) {
	return measureLoadSnapshotWithBoundary(ctx, target, source, table, nil)
}

func measureLoadSnapshotWithBoundary(ctx context.Context, target *server.NodeAgent, source *topology.Node, table string, opened func() error) (result loadSnapshotResult) {
	topo := target.Engine.Config().Topology
	local := topo.Nodes[target.Engine.NodeID()]
	const pageSize = 200 // server's regular online snapshot page size
	var boundary *model.SnapshotPage
	var cursor, id string
	defer func() {
		if id != "" {
			closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			defer cancel()
			if err := target.Client.CloseSnapshot(closeCtx, topo, source, local, table, id); result.err == nil {
				result.err = err
			}
		}
	}()
	for {
		started := time.Now()
		page, err := target.Client.FetchOnlineSnapshotPage(ctx, topo, source, local, table, cursor, id, pageSize)
		if err != nil {
			result.err = err
			return result
		}
		result.fetch = append(result.fetch, time.Since(started))
		if page.Boundary == nil || page.Boundary.ID == "" || page.TableName != table || page.SnapshotHLC.IsZero() ||
			(boundary != nil && (*page.Boundary != *boundary.Boundary || page.SnapshotHLC != boundary.SnapshotHLC)) ||
			(page.HasMore && (page.NextPK == "" || page.NextPK == cursor)) {
			result.err = fmt.Errorf("snapshot boundary or cursor changed during load probe")
			return result
		}
		if id == "" {
			id = page.Boundary.ID
			boundary = &model.SnapshotPage{Boundary: page.Boundary, SnapshotHLC: page.SnapshotHLC}
			if opened != nil {
				if err := opened(); err != nil {
					result.err = err
					return result
				}
			}
		}
		if len(page.Rows) > 0 {
			started = time.Now()
			n, err := target.Engine.ApplySnapshotPage(ctx, page, source.ID, source.Level)
			if err != nil {
				result.err = err
				return result
			}
			result.rows += n
			result.apply = append(result.apply, time.Since(started))
		}
		if !page.HasMore {
			return result
		}
		cursor = page.NextPK
	}
}

func loadQuantiles(samples []time.Duration) loadPercentiles {
	if len(samples) == 0 {
		return loadPercentiles{}
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	q := func(fraction float64) float64 {
		return float64(samples[int(math.Ceil(float64(len(samples))*fraction))-1]) / float64(time.Millisecond)
	}
	return loadPercentiles{Samples: len(samples), P50: q(.5), P95: q(.95), P99: q(.99)}
}

func logLoadReport(t *testing.T, p loadProbe, windows []loadWindow, commits []loadCommit, reconnected time.Time, breaker server.CircuitSnapshot, catchUp loadPoint, rows, events, tombstones, snapshotRows int, lastSeq int64) {
	t.Helper()
	for _, window := range windows {
		duration := window.End.At.Sub(window.Start.At)
		var commitLatency []time.Duration
		var replication [2][]time.Duration
		for _, c := range commits {
			if c.At.Before(window.Start.At) || !c.At.Before(window.End.At) {
				continue
			}
			commitLatency = append(commitLatency, c.Latency)
			seq, ok := p.markers[c.ID]
			if !ok {
				t.Fatalf("transaction marker %d missing from the captured outbox", c.ID)
			}
			for i := range loadPeers {
				idx := sort.Search(len(p.points), func(j int) bool { return p.points[j].Ack[i] >= seq })
				if idx == len(p.points) {
					t.Fatalf("%s never acknowledged transaction marker %d at seq %d", loadPeers[i], c.ID, seq)
				}
				replication[i] = append(replication[i], max(0, p.points[idx].At.Sub(c.At)))
			}
		}
		var peakPending [2]int
		var peakShards [2]int
		var peakInUse [3]int
		var peakHeap uint64
		var maxPoll time.Duration
		previous := window.Start.At
		for _, point := range p.points {
			if point.At.Before(window.Start.At) || point.At.After(window.End.At) {
				continue
			}
			maxPoll, previous = max(maxPoll, point.At.Sub(previous)), point.At
			peakHeap = max(peakHeap, point.HeapBytes)
			for i := range loadPeers {
				peakPending[i] = max(peakPending[i], point.Pending[i])
				peakShards[i] = max(peakShards[i], point.Shards[i])
			}
			for i := range peakInUse {
				peakInUse[i] = max(peakInUse[i], point.InUse[i])
			}
		}
		var ackRate [2]float64
		for i := range ackRate {
			ackRate[i] = float64(window.End.Confirmed[i]-window.Start.Confirmed[i]) / duration.Seconds()
		}
		var waits [3]int64
		var waitMillis [3]float64
		for i := range waits {
			waits[i] = window.End.Waits[i] - window.Start.Waits[i]
			waitMillis[i] = float64(window.End.WaitTime[i]-window.Start.WaitTime[i]) / float64(time.Millisecond)
		}
		emitLoadJSON(t, "load_phase", map[string]any{
			"phase": window.Name, "seconds": duration.Seconds(), "inserted_rows_per_second": float64(len(commitLatency)*loadBatchRows) / duration.Seconds(),
			"commit": loadQuantiles(commitLatency), "east_ack": loadQuantiles(replication[0]), "west_ack": loadQuantiles(replication[1]),
			"ack_events_per_second_east_west": ackRate, "peak_pending_east_west": peakPending, "end_pending_east_west": window.End.Pending,
			"max_poll_ms": maxPoll.Milliseconds(), "peak_apply_shards_east_west": peakShards, "peak_heap_bytes": peakHeap,
			"pool_waits_source_east_west": waits, "pool_wait_ms_source_east_west": waitMillis, "peak_pool_in_use_source_east_west": peakInUse,
		})
	}
	offlineEnd := windows[1].End
	var oldest time.Duration
	for _, c := range commits {
		seq := p.markers[c.ID]
		if c.At.Before(offlineEnd.At) && seq > offlineEnd.Ack[1] && seq <= offlineEnd.Seq {
			oldest = max(oldest, offlineEnd.At.Sub(c.At))
		}
	}
	firstAck := sort.Search(len(p.points), func(i int) bool { return p.points[i].Ack[1] > offlineEnd.Ack[1] })
	if firstAck == len(p.points) {
		t.Fatal("west did not acknowledge after reconnect")
	}
	seconds := catchUp.At.Sub(reconnected).Seconds()
	emitLoadJSON(t, "load_recovery", map[string]any{
		"seconds_to_first_ack": p.points[firstAck].At.Sub(reconnected).Seconds(), "seconds_to_catch_up": seconds,
		"west_breaker_state_at_reconnect": breaker.State, "west_breaker_failures_at_reconnect": breaker.Failures,
		"seconds_to_next_scheduled_probe": max(0, breaker.NextRetryAt.Sub(reconnected)).Seconds(),
		"west_pending_at_reconnect":       offlineEnd.Pending[1], "west_pending_at_catch_up": catchUp.Pending[1],
		"oldest_sample_at_reconnect_ms":   oldest.Milliseconds(),
		"west_pending_drained_per_second": float64(offlineEnd.Pending[1]-catchUp.Pending[1]) / seconds,
	})
	emitLoadJSON(t, "load_verified", map[string]any{
		"final_rows_each_target": rows, "final_source_events": events, "tombstones_each_target": tombstones,
		"snapshot_rows_east": snapshotRows, "final_push_cursor_both": lastSeq,
	})
}

func emitLoadJSON(t *testing.T, name string, value map[string]any) {
	t.Helper()
	b, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%s=%s", name, b)
}
