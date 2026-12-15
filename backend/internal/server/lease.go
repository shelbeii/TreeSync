package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/storage"
)

type leaseRecord struct {
	HolderID    string `json:"holder_id"`
	FencingTerm int64  `json:"fencing_term"`
	AcquiredAt  int64  `json:"acquired_at_ms"`
	ExpiresAt   int64  `json:"expires_at_ms"`
}

// LeaseGuard provides DB-backed Active-Standby High Availability leadership election for a TreeSync node.
// When two TreeSync Agent processes are deployed against the same database for HA redundancy:
//   - Only the active leader holding the unexpired lease executes sync loops, GC, and auto-reconciliation.
//   - Uses atomic single-statement DB CAS (`storage.LeaseStoreAdapter`) backed by the DB server's UTC clock
//     to eliminate multi-host NTP drift split-brain and Read-Modify-Write race windows.
//   - On graceful Stop(), Release() clears the lease immediately so a hot standby takes over in < 1s.
//   - On sudden process crash (kill -9), the standby takes over automatically once TTL expires (default 15s).
type LeaseGuard struct {
	db       storage.DBAdapter
	business storage.DBAdapter
	source   string // pinned under mu, independent of the current lease pool
	nodeID   string
	holderID string
	key      string
	bootRef  time.Time // Monotonic clock anchor for local lease self-fencing even across NTP jumps
	ttlNano  atomic.Int64
	nowFn    func() time.Time // Optional clock override for deterministic unit tests; nil in production -> DB server UTC clock!

	mu          sync.Mutex
	grant       atomic.Pointer[leaseGrant]
	fencingTerm atomic.Int64
}

type leaseGrant struct {
	db     storage.DBAdapter
	source string
	term   int64
	until  atomic.Int64
}

// NewLeaseGuard creates a DB-backed Active-Standby LeaseGuard.
func NewLeaseGuard(db storage.DBAdapter, nodeID, holderID string, ttl time.Duration) *LeaseGuard {
	if holderID == "" {
		holderID = fmt.Sprintf("%s-%s", nodeID, uuid.NewString()[:8])
	}
	if ttl <= 0 {
		ttl = 15 * time.Second
	}
	g := &LeaseGuard{
		db:       db,
		business: db,
		nodeID:   nodeID,
		holderID: holderID,
		key:      "leader_lease_" + nodeID,
		bootRef:  time.Now(),
	}
	g.ttlNano.Store(int64(ttl))
	return g
}

func (g *LeaseGuard) HolderID() string { return g.holderID }
func (g *LeaseGuard) FencingTerm() int64 {
	return g.fencingTerm.Load()
}
func (g *LeaseGuard) TTL() time.Duration {
	return time.Duration(g.ttlNano.Load())
}

// SetTTL updates the lease TTL in place without dropping current leadership or fencing term.
func (g *LeaseGuard) SetTTL(ttl time.Duration) {
	if ttl > 0 {
		g.ttlNano.Store(int64(ttl))
	}
}

// SetDB switches the underlying DBAdapter used for lease CAS and release (e.g., to a dedicated
// 2-connection HA lease pool isolated from business-DB pool saturation).
func (g *LeaseGuard) SetDB(db storage.DBAdapter) {
	if db == nil {
		return
	}
	g.mu.Lock()
	g.grant.Store(nil)
	g.db = db
	g.mu.Unlock()
}

// IsLeader reports whether this instance currently holds an unexpired leader lease.
// In production mode (nowFn == nil), enforces monotonic local self-fencing if a GC/IO pause exceeds lease TTL.
func (g *LeaseGuard) IsLeader() bool {
	return g.activeGrant() != nil
}

func (g *LeaseGuard) activeGrant() *leaseGrant {
	grant := g.grant.Load()
	if grant == nil {
		return nil
	}
	if g.nowFn == nil {
		if int64(time.Since(g.bootRef)) >= grant.until.Load() {
			return nil
		}
	}
	return grant
}

func (g *LeaseGuard) publishGrant(term int64, until time.Duration) {
	grant := g.grant.Load()
	if grant == nil || grant.term != term {
		grant = &leaseGrant{db: g.db, source: g.source, term: term}
	}
	grant.until.Store(int64(until))
	g.fencingTerm.Store(term)
	g.grant.Store(grant)
}

func (g *LeaseGuard) leaseContext(ctx context.Context) (context.Context, error) {
	business, ok := g.business.(*storage.MySQLAdapter)
	if !ok {
		return ctx, nil
	}
	if err := business.CheckHALeasePool(g.db); err != nil {
		return ctx, err
	}
	if g.source == "" {
		source, err := business.ResolveHASource(ctx)
		if err != nil {
			return ctx, err
		}
		g.source = source
	}
	return storage.WithMySQLBinlogSource(ctx, g.source), nil
}

// TryAcquireOrRenew attempts to acquire an unowned/expired lease or renew an already-owned lease.
// Returns (true, nil) if this instance is the active leader; (false, nil) if another live instance holds the lease.
func (g *LeaseGuard) TryAcquireOrRenew(ctx context.Context) (bool, error) {
	g.mu.Lock()
	defer g.mu.Unlock()

	current := g.activeGrant()
	wasLeader := current != nil
	ttl := g.TTL()
	reqStartOff := time.Since(g.bootRef)

	handleTransientErr := func(err error) (bool, error) {
		// Never strip leadership when a caller cancels its own context (e.g. aborted /sync/trigger)
		// or on a single transient DB timeout while safe monotonic lease margin remains!
		var mismatch *storage.BinlogSourceMismatch
		sourceRejected := errors.As(err, &mismatch) ||
			(errors.Is(err, storage.ErrMySQLHASourceUnverified) && !storage.IsTransientDBError(err))
		if wasLeader && !sourceRejected && g.nowFn == nil {
			validOff := current.until.Load()
			margin := ttl / 4
			if margin < time.Second {
				margin = time.Second
			}
			if errors.Is(err, context.Canceled) || (validOff > 0 && int64(time.Since(g.bootRef)+margin) < validOff) {
				log.Printf("[TreeSync HA] node=%s holder=%s transient renew error (retaining lease within safety margin): %v", g.nodeID, g.holderID, err)
				return true, err
			}
		}
		if wasLeader {
			log.Printf("[TreeSync HA] node=%s holder=%s lost leadership due to DB error: %v", g.nodeID, g.holderID, err)
		}
		g.grant.Store(nil)
		return false, err
	}
	ctx, err := g.leaseContext(ctx)
	if err != nil {
		return handleTransientErr(err)
	}

	// Fast atomic path: all production DB adapters (SQLite, MySQL, PostgreSQL) implement LeaseStoreAdapter
	// using atomic conditional UPDATE / ON CONFLICT CAS and the DB server's single UTC clock.
	if leaseDB, ok := g.db.(storage.LeaseStoreAdapter); ok {
		var nowMs int64
		if g.nowFn != nil {
			nowMs = g.nowFn().UnixMilli()
		}
		acquired, term, err := leaseDB.TryAcquireOrRenewLeaseAt(ctx, g.key, g.holderID, nowMs, ttl.Milliseconds())
		if err != nil {
			return handleTransientErr(err)
		}
		if acquired {
			g.publishGrant(term, reqStartOff+ttl)
			if !wasLeader {
				log.Printf("[TreeSync HA] node=%s holder=%s acquired leadership (fencing_term=%d ttl=%v)", g.nodeID, g.holderID, term, ttl)
			}
			return true, nil
		}
		if wasLeader {
			log.Printf("[TreeSync HA] node=%s holder=%s stepped down to warm standby (fencing_term=%d)", g.nodeID, g.holderID, term)
		}
		g.grant.Store(nil)
		return false, nil
	}

	// Fallback for custom mock DBAdapter implementations in tests
	nowFn := g.nowFn
	if nowFn == nil {
		nowFn = time.Now
	}
	nowMs := nowFn().UnixMilli()
	_, raw, found, err := g.db.LoadConfig(ctx, g.key)
	if err != nil {
		return handleTransientErr(err)
	}

	var cur leaseRecord
	if found && len(raw) > 0 {
		_ = json.Unmarshal(raw, &cur)
	}

	// Another live instance holds a valid unexpired lease -> remain in warm standby.
	if cur.HolderID != "" && cur.HolderID != g.holderID && nowMs < cur.ExpiresAt {
		g.grant.Store(nil)
		return false, nil
	}

	nextTerm := cur.FencingTerm
	acquiredAt := cur.AcquiredAt
	if cur.HolderID != g.holderID || nextTerm <= 0 {
		nextTerm++
		acquiredAt = nowMs
	}

	next := leaseRecord{
		HolderID:    g.holderID,
		FencingTerm: nextTerm,
		AcquiredAt:  acquiredAt,
		ExpiresAt:   nowMs + ttl.Milliseconds(),
	}
	payload, err := json.Marshal(next)
	if err != nil {
		g.grant.Store(nil)
		return false, err
	}
	if err := g.db.SaveConfig(ctx, g.key, nextTerm, payload); err != nil {
		return handleTransientErr(err)
	}

	// Read-back verification: confirm no concurrent standby overwrote us in the same instant.
	_, verifyRaw, verifyFound, err := g.db.LoadConfig(ctx, g.key)
	if err != nil || !verifyFound {
		if err != nil {
			return handleTransientErr(err)
		}
		g.grant.Store(nil)
		return false, nil
	}
	var verified leaseRecord
	if err := json.Unmarshal(verifyRaw, &verified); err != nil || verified.HolderID != g.holderID {
		g.grant.Store(nil)
		return false, nil
	}

	g.publishGrant(verified.FencingTerm, reqStartOff+ttl)
	return true, nil
}

// Release voluntarily relinquishes leadership on graceful shutdown so a hot standby takes over immediately.
func (g *LeaseGuard) Release(ctx context.Context) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	grant := g.grant.Swap(nil)
	if grant == nil {
		return nil
	}
	ctx = storage.WithMySQLBinlogSource(ctx, grant.source)
	if leaseDB, ok := grant.db.(storage.LeaseStoreAdapter); ok {
		err := leaseDB.ReleaseLease(ctx, g.key, g.holderID)
		log.Printf("[TreeSync HA] node=%s holder=%s released leadership cleanly (err=%v)", g.nodeID, g.holderID, err)
		return err
	}

	_, raw, found, err := grant.db.LoadConfig(ctx, g.key)
	if err != nil {
		return err
	}
	var cur leaseRecord
	if found && len(raw) > 0 {
		_ = json.Unmarshal(raw, &cur)
	}
	// Only clear if we are still the recorded holder.
	if cur.HolderID == g.holderID {
		released := leaseRecord{
			HolderID:    "",
			FencingTerm: cur.FencingTerm,
			AcquiredAt:  cur.AcquiredAt,
			ExpiresAt:   0,
		}
		if payload, mErr := json.Marshal(released); mErr == nil {
			_ = grant.db.SaveConfig(ctx, g.key, cur.FencingTerm, payload)
		}
	}
	return nil
}
