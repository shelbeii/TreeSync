package engine

import (
	"sync"
	"sync/atomic"

	"github.com/treesync/treesync/internal/model"
)

const defaultOutboxRingSize = 8192 // Power of 2 for bitmask indexing

// outboxRing is a bounded, lock-protected circular cache of recently committed _sync_outbox events
// indexed by SeqID. Under high fan-out (e.g. 50 children pulling from Root), PullForPeer serves
// contiguous hot windows directly from RAM with ZERO DB outbox scans and ZERO JSON unmarshaling,
// while automatically falling back to DB on any sequence hole, cold cursor, or external outbox write.
type outboxRing struct {
	mu     sync.RWMutex
	slots  []model.SyncEvent
	mask   uint64
	maxSeq int64
	valid  bool

	hits   atomic.Int64
	misses atomic.Int64
}

func newOutboxRing(size int) *outboxRing {
	if size <= 0 {
		size = defaultOutboxRingSize
	}
	// Round up to next power of 2
	pow2 := 1
	for pow2 < size {
		pow2 <<= 1
	}
	return &outboxRing{
		slots: make([]model.SyncEvent, pow2),
		mask:  uint64(pow2 - 1),
	}
}

// Push records one or more committed outbox events (must be called ONLY after DB commit succeeds!).
func (r *outboxRing) Push(evts ...model.SyncEvent) {
	if r == nil || len(evts) == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	capN := int64(len(r.slots))
	for i := range evts {
		evt := evts[i]
		if evt.SeqID <= 0 {
			continue
		}
		if r.valid && evt.SeqID <= r.maxSeq-capN {
			// Event is older than the currently retained tail window; ignore so we never overwrite a newer slot.
			continue
		}
		r.slots[uint64(evt.SeqID)&r.mask] = cloneSyncEventForRing(evt)
		if evt.SeqID > r.maxSeq {
			r.maxSeq = evt.SeqID
		}
		r.valid = true
	}
}

// Reset clears the ring (e.g. when a DB backup restore/truncation resets outbox seq_id).
func (r *outboxRing) Reset() {
	if r == nil {
		return
	}
	r.mu.Lock()
	clear(r.slots)
	r.maxSeq = 0
	r.valid = false
	r.mu.Unlock()
}

// FetchContiguous returns all events in (afterSeq, min(dbMaxSeq, afterSeq+limit)] strictly from RAM
// IF AND ONLY IF every single integer seq_id in that window is present in the ring and r.maxSeq >= dbMaxSeq.
// Any hole (rolled-back tx, auto_increment_increment > 1, cold cursor, external DB write) returns (nil, false)
// so PullForPeer seamlessly falls back to DB FetchOutboxAfter.
func (r *outboxRing) FetchContiguous(afterSeq int64, limit int, dbMaxSeq int64) ([]model.SyncEvent, bool) {
	if r == nil || afterSeq < 0 || limit <= 0 || dbMaxSeq <= afterSeq {
		return nil, false
	}
	want := dbMaxSeq - afterSeq
	if want > int64(limit) {
		want = int64(limit)
	}
	if want > int64(len(r.slots)) {
		r.misses.Add(1)
		return nil, false
	}

	r.mu.RLock()
	if !r.valid || r.maxSeq < dbMaxSeq {
		r.mu.RUnlock()
		r.misses.Add(1)
		return nil, false
	}
	endSeq := afterSeq + want
	out := make([]model.SyncEvent, 0, int(want))
	for seq := afterSeq + 1; seq <= endSeq; seq++ {
		slot := r.slots[uint64(seq)&r.mask]
		if slot.SeqID != seq {
			r.mu.RUnlock()
			r.misses.Add(1)
			return nil, false
		}
		out = append(out, cloneSyncEventForRing(slot))
	}
	r.mu.RUnlock()
	r.hits.Add(1)
	return out, true
}

// Stats returns cumulative (hits, misses) for diagnostics and unit tests.
func (r *outboxRing) Stats() (hits, misses int64) {
	if r == nil {
		return 0, 0
	}
	return r.hits.Load(), r.misses.Load()
}

func cloneSyncEventForRing(evt model.SyncEvent) model.SyncEvent {
	cp := evt
	if len(evt.TargetNodes) > 0 {
		cp.TargetNodes = append([]string(nil), evt.TargetNodes...)
	}
	if len(evt.Hops) > 0 {
		cp.Hops = append([]string(nil), evt.Hops...)
	}
	if len(evt.ChangedCols) > 0 {
		cp.ChangedCols = append([]string(nil), evt.ChangedCols...)
	}
	if evt.BeforeData != nil {
		m := make(map[string]any, len(evt.BeforeData))
		for k, v := range evt.BeforeData {
			m[k] = v
		}
		cp.BeforeData = m
	}
	if evt.AfterData != nil {
		m := make(map[string]any, len(evt.AfterData))
		for k, v := range evt.AfterData {
			m[k] = v
		}
		cp.AfterData = m
	}
	return cp
}
