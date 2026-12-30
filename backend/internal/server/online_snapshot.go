package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/reconcile"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

const (
	maxOnlineSnapshots = 2
	snapshotPageSize   = 200
	snapshotLifetime   = 3 * time.Minute
)

var (
	errSnapshotExpired = errors.New("snapshot read view unavailable or expired; start again from the first page")
	errSnapshotBusy    = errors.New("online snapshot limit reached; retry after an existing session finishes")
	errSnapshotCursor  = errors.New("snapshot continuation requires the original snapshot ID or HLC")
	errSnapshotRule    = errors.New("snapshot requires an enabled table rule and a known target")
	errSnapshotPeer    = errors.New("snapshot source did not return a valid read boundary")
)

type onlineSnapshots struct {
	// Opening a view and choosing the retention policy must not interleave.
	gcGate sync.RWMutex
	mu     sync.Mutex
	active map[string]*onlineSnapshot
	slots  chan struct{}
}

type onlineSnapshot struct {
	boundary  model.SnapshotBoundary
	clock     hlc.Timestamp
	ctx       context.Context
	cancel    context.CancelFunc
	cfg       *model.ClusterConfig
	rule      *rules.SyncRule
	target    string
	lease     *LeaseGuard
	term      int64
	view      *storage.AuditSnapshot
	readMu    sync.Mutex
	closeOnce sync.Once
}

func (a *NodeAgent) openOnlineSnapshot(ctx context.Context, table, target string) (*onlineSnapshot, error) {
	reg := &a.snapshots
	select {
	case reg.slots <- struct{}{}:
	default:
		return nil, errSnapshotBusy
	}
	registered := false
	defer func() {
		if !registered {
			<-reg.slots
		}
	}()

	reg.gcGate.RLock()
	defer reg.gcGate.RUnlock()
	cfg, rule, digest := a.Engine.SnapshotRule(table)
	if cfg == nil || cfg.Topology == nil || rule == nil || !rule.Enabled {
		return nil, errSnapshotRule
	}
	if _, ok := cfg.Topology.Get(target); !ok || target == a.Engine.NodeID() {
		return nil, errSnapshotRule
	}
	if !a.IsOnline() {
		return nil, errSnapshotExpired
	}
	lease := a.LeaseGuard()
	var term int64
	baseCtx := context.Background()
	if lease != nil {
		leaderCtx, leader := a.LeaderWriteContext(ctx)
		if !leader {
			return nil, errSnapshotExpired
		}
		term = lease.FencingTerm()
		if term <= 0 || a.LeaseGuard() != lease || !lease.IsLeader() {
			return nil, errSnapshotExpired
		}
		// Preserve WithMySQLBinlogSource and WithLeaderFence values attached by LeaderWriteContext
		// while decoupling cancellation from the opening HTTP request!
		baseCtx = context.WithoutCancel(leaderCtx)
	}
	sessionCtx, cancel := context.WithTimeout(baseCtx, snapshotLifetime)
	stopOpening := context.AfterFunc(ctx, cancel)
	defer stopOpening()
	s := &onlineSnapshot{
		boundary: model.SnapshotBoundary{
			ID: uuid.NewString(), SourceNodeID: a.Engine.NodeID(), TargetNodeID: target, NodeEpoch: a.Engine.NodeEpoch(),
			ConfigVersion: cfg.Version, ConfigDigest: digest,
		},
		clock: a.Engine.Clock().Now(), ctx: sessionCtx, cancel: cancel,
		cfg: cfg, rule: rule, target: target, lease: lease, term: term,
	}
	defer func() {
		if !registered {
			cancel()
			if s.view != nil {
				s.view.Close()
			}
		}
	}()
	view, err := storage.OpenOnlineSnapshot(sessionCtx, a.Engine.DB(), rule)
	if err != nil {
		return nil, err
	}
	s.view = view
	// This first read establishes the repeatable-read snapshot. All table
	// pages and metadata use that same view. Regular replication owns ACKs.
	s.boundary.OutboxSeq, err = view.OutboxPosition(sessionCtx)
	if err != nil {
		return nil, err
	}
	if !stopOpening() || ctx.Err() != nil || sessionCtx.Err() != nil {
		return nil, errSnapshotExpired
	}
	reg.mu.Lock()
	defer reg.mu.Unlock()
	if err := a.checkSnapshotState(s); err != nil {
		return nil, err
	}
	reg.active[s.boundary.ID] = s
	registered = true
	context.AfterFunc(sessionCtx, func() { a.closeOnlineSnapshot(s) })
	return s, nil
}

func (a *NodeAgent) checkSnapshotState(s *onlineSnapshot) error {
	if !a.IsOnline() || s.ctx.Err() != nil {
		return errSnapshotExpired
	}
	if lease := a.LeaseGuard(); lease != s.lease || (lease != nil && (!lease.IsLeader() || lease.FencingTerm() != s.term)) {
		return errSnapshotExpired
	}
	cfg, rule, digest := a.Engine.SnapshotRule(s.rule.TableName)
	if cfg != s.cfg || rule != s.rule || digest != s.boundary.ConfigDigest || a.Engine.PersistedConfigVersion() > s.boundary.ConfigVersion {
		return engine.ErrSnapshotConfigChanged
	}
	return nil
}

func (a *NodeAgent) readOnlineSnapshot(ctx context.Context, s *onlineSnapshot, afterPK string, limit int) (*model.SnapshotPage, error) {
	s.readMu.Lock()
	defer s.readMu.Unlock()
	if err := a.checkSnapshotState(s); err != nil {
		return nil, err
	}
	readCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(s.ctx, cancel)
	defer func() { stop(); cancel() }()
	page, err := reconcile.ReadScopedSnapshotPage(readCtx, s.view, s.cfg.Topology, s.rule, s.boundary.SourceNodeID, s.target, afterPK, limit)
	if stateErr := a.checkSnapshotState(s); stateErr != nil {
		return nil, stateErr
	}
	if err != nil {
		return nil, err
	}
	page.SnapshotHLC = s.clock
	page.Boundary = &s.boundary
	return page, nil
}

func (a *NodeAgent) findOnlineSnapshot(id, timestamp, table, target string) (*onlineSnapshot, error) {
	reg := &a.snapshots
	reg.mu.Lock()
	defer reg.mu.Unlock()
	s := reg.active[id]
	if id == "" && timestamp != "" {
		// Older clients already echo the HLC returned by the first page.
		for _, candidate := range reg.active {
			if candidate.clock.String() == timestamp {
				s = candidate
				break
			}
		}
	}
	if s == nil || s.rule.TableName != table || s.target != target {
		return nil, errSnapshotExpired
	}
	return s, nil
}

func (a *NodeAgent) closeOnlineSnapshot(s *onlineSnapshot) {
	s.closeOnce.Do(func() {
		s.cancel()
		s.readMu.Lock()
		s.view.Close()
		s.readMu.Unlock()
		reg := &a.snapshots
		reg.mu.Lock()
		delete(reg.active, s.boundary.ID)
		<-reg.slots
		reg.mu.Unlock()
	})
}

func (a *NodeAgent) cancelOnlineSnapshots() {
	a.snapshots.mu.Lock()
	active := make([]*onlineSnapshot, 0, len(a.snapshots.active))
	for _, s := range a.snapshots.active {
		s.cancel()
		active = append(active, s)
	}
	a.snapshots.mu.Unlock()
	for _, s := range active {
		a.closeOnlineSnapshot(s)
	}
}

func (a *NodeAgent) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	if !a.verifyInbound(w, r, nil) {
		return
	}
	q := r.URL.Query()
	table, target := q.Get("table"), q.Get("for_node")
	if table == "" || target == "" {
		http.Error(w, "table and for_node are required", http.StatusBadRequest)
		return
	}
	if !a.authorizeInbound(w, r, target, false) {
		return
	}
	id, timestamp, after := q.Get("snapshot_id"), q.Get("snapshot_hlc"), q.Get("after_pk")
	if r.Method == http.MethodDelete {
		if s, err := a.findOnlineSnapshot(id, timestamp, table, target); err == nil {
			a.closeOnlineSnapshot(s)
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}
	limit := snapshotPageSize
	if val := q.Get("limit"); val != "" {
		parsed, err := strconv.Atoi(val)
		if err != nil || parsed < 0 {
			http.Error(w, "invalid snapshot page limit", http.StatusBadRequest)
			return
		}
		if parsed > 0 {
			limit = min(parsed, snapshotPageSize)
		}
	}
	var (
		s   *onlineSnapshot
		err error
	)
	opening := id == "" && timestamp == ""
	switch {
	case opening && after != "":
		err = errSnapshotCursor
	case opening:
		s, err = a.openOnlineSnapshot(r.Context(), table, target)
	default:
		s, err = a.findOnlineSnapshot(id, timestamp, table, target)
	}
	if err != nil {
		writeSnapshotError(w, err)
		return
	}
	budget := a.maxBodyBytes()
	if requested, err := strconv.ParseInt(q.Get("max_bytes"), 10, 64); err == nil && requested > 0 {
		budget = min(budget, requested)
	}
	for {
		page, err := a.readOnlineSnapshot(r.Context(), s, after, limit)
		if err != nil {
			if opening || errors.Is(err, errSnapshotExpired) || errors.Is(err, engine.ErrSnapshotConfigChanged) {
				a.closeOnlineSnapshot(s)
			}
			writeSnapshotError(w, err)
			return
		}
		raw, err := json.Marshal(page)
		if err != nil {
			a.closeOnlineSnapshot(s)
			writeSnapshotError(w, err)
			return
		}
		if int64(len(raw)) <= budget {
			writeErr := writeJSONBytesForReq(w, r, http.StatusOK, raw)
			if !page.HasMore || (opening && (writeErr != nil || r.Context().Err() != nil)) {
				a.closeOnlineSnapshot(s)
			}
			return
		}
		if len(page.Rows) <= 1 {
			a.closeOnlineSnapshot(s)
			w.Header().Set("X-TreeSync-Error", "SNAPSHOT_PAGE_TOO_LARGE")
			w.Header().Set("X-TreeSync-Max-Body-Bytes", strconv.FormatInt(budget, 10))
			http.Error(w, "snapshot row exceeds the peer payload budget", http.StatusRequestEntityTooLarge)
			return
		}
		limit = len(page.Rows) / 2
	}
}

// PushSnapshotToTarget sends pages from one read view over the parent-initiated link.
func (a *NodeAgent) PushSnapshotToTarget(ctx context.Context, table string, target *topology.Node) (int, error) {
	if target == nil {
		return 0, errSnapshotRule
	}
	s, err := a.openOnlineSnapshot(ctx, table, target.ID)
	if err != nil {
		return 0, err
	}
	defer a.closeOnlineSnapshot(s)
	me, okMe := s.cfg.Topology.Get(a.Engine.NodeID())
	target, okTgt := s.cfg.Topology.Get(s.boundary.TargetNodeID)
	if !okMe || me == nil || !okTgt || target == nil {
		return 0, errSnapshotRule
	}
	canPushConfig := s.cfg.Topology.IsAncestor(me.ID, target.ID)
	return copySnapshotPages(func(after string, limit int) (*model.SnapshotPage, error) {
		return a.readOnlineSnapshot(ctx, s, after, limit)
	}, func(page *model.SnapshotPage) (int, error) {
		req := transport.ApplySnapshotPageRequest{
			OriginNodeID: me.ID, OriginLevel: me.Level, Page: page,
		}
		n, err := a.Client.PushSnapshotPage(ctx, s.cfg.Topology, target, me, req)
		if !canPushConfig || !transport.IsConfigStaleError(err) {
			return n, err
		}
		canPushConfig = false
		if err := a.checkSnapshotState(s); err != nil {
			return n, err
		}
		// The recipient may have come online after configuration publication.
		// Activate this session's config and retry the exact rejected page.
		if err := a.Client.PushConfig(ctx, s.cfg.Topology, target, me, s.cfg); err != nil {
			return n, fmt.Errorf("activate snapshot configuration on %s: %w", target.ID, err)
		}
		if err := a.checkSnapshotState(s); err != nil {
			return n, err
		}
		return a.Client.PushSnapshotPage(ctx, s.cfg.Topology, target, me, req)
	})
}

// BootstrapTableSnapshot pulls and applies pages from a single source view.
func (a *NodeAgent) BootstrapTableSnapshot(ctx context.Context, table string, source *topology.Node) (int, error) {
	ctx, leader := a.LeaderWriteContext(ctx)
	if !leader {
		return 0, storage.ErrLeaseFenced
	}
	cfg := a.Engine.Config()
	if cfg == nil || cfg.Topology == nil || source == nil {
		return 0, errSnapshotRule
	}
	me, ok := cfg.Topology.Get(a.Engine.NodeID())
	if !ok {
		return 0, errSnapshotRule
	}
	var first *model.SnapshotPage
	defer func() {
		if first != nil {
			closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			defer cancel()
			_ = a.Client.CloseSnapshot(closeCtx, cfg.Topology, source, me, table, first.Boundary.ID)
		}
	}()
	return copySnapshotPages(func(after string, limit int) (*model.SnapshotPage, error) {
		var id string
		if first != nil {
			id = first.Boundary.ID
		}
		page, err := a.Client.FetchOnlineSnapshotPage(ctx, cfg.Topology, source, me, table, after, id, limit)
		if err != nil {
			return nil, err
		}
		if page.Boundary == nil || page.Boundary.ID == "" || page.Boundary.SourceNodeID != source.ID || page.Boundary.TargetNodeID != me.ID ||
			page.Boundary.NodeEpoch == "" || page.TableName != table || page.SnapshotHLC.IsZero() {
			return nil, errSnapshotPeer
		}
		if first == nil {
			first = &model.SnapshotPage{Boundary: page.Boundary, SnapshotHLC: page.SnapshotHLC}
		} else if *page.Boundary != *first.Boundary || page.SnapshotHLC != first.SnapshotHLC {
			return nil, errSnapshotPeer
		}
		return page, nil
	}, func(page *model.SnapshotPage) (int, error) {
		return a.Engine.ApplySnapshotPage(ctx, page, source.ID, source.Level)
	})
}

func copySnapshotPages(fetch func(string, int) (*model.SnapshotPage, error), apply func(*model.SnapshotPage) (int, error)) (int, error) {
	var total int
	var after string
	limit := snapshotPageSize
	for {
		page, err := fetch(after, limit)
		if err != nil {
			return total, err
		}
		if page.HasMore && (page.NextPK == "" || page.NextPK == after) {
			return total, fmt.Errorf("%w: page did not advance", errSnapshotPeer)
		}
		if len(page.Rows) > 0 {
			n, err := apply(page)
			total += n
			if err != nil {
				if n == 0 && len(page.Rows) > 1 && transport.IsPayloadTooLargeError(err) {
					limit = len(page.Rows) / 2
					continue
				}
				return total, err
			}
		}
		if !page.HasMore {
			return total, nil
		}
		after = page.NextPK
		// Restore full page size after advancing past a wide row so one large record
		// never permanently degrades multi-million-row snapshots to 1 row/RTT!
		limit = snapshotPageSize
	}
}
