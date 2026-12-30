package engine

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/singleflight"
	"github.com/treesync/treesync/internal/cdc"
	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/reconcile"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
)

type cachedTableCols struct {
	cols             []string
	colSet           map[string]struct{}
	checkedMissing   map[string]struct{} // columns already confirmed absent during missingColRecheckTTL
	missingCheckedAt time.Time
	fetchedAt        time.Time
}

const (
	schemaCacheTTL              = 30 * time.Second
	defaultMissingColRecheckTTL = 3 * time.Second
)

// outboxWriteTracker tracks in-flight transactions writing to _sync_outbox so PullForPeer
// can take pre- and post-scan snapshots (completedGen, activeWaiters), wait for any
// concurrent writers that overlapped the scan, and re-read (afterSeq, maxSeq],
// eliminating MVCC AUTO_INCREMENT visibility gaps without serializing parallel write shards.
type outboxWriteTracker struct {
	mu           sync.Mutex
	nextID       uint64
	completedGen uint64
	active       map[uint64]chan struct{}
}

func (t *outboxWriteTracker) Begin() uint64 {
	t.mu.Lock()
	t.nextID++
	id := t.nextID
	if t.active == nil {
		t.active = make(map[uint64]chan struct{})
	}
	t.active[id] = make(chan struct{})
	t.mu.Unlock()
	return id
}

func (t *outboxWriteTracker) End(id uint64) {
	t.mu.Lock()
	ch, ok := t.active[id]
	if ok {
		delete(t.active, id)
		t.completedGen++
	}
	t.mu.Unlock()
	if ok {
		close(ch)
	}
}

func (t *outboxWriteTracker) Snapshot() (uint64, []chan struct{}) {
	t.mu.Lock()
	defer t.mu.Unlock()
	gen := t.completedGen
	if len(t.active) == 0 {
		return gen, nil
	}
	out := make([]chan struct{}, 0, len(t.active))
	for _, ch := range t.active {
		out = append(out, ch)
	}
	return gen, out
}

func (t *outboxWriteTracker) ActiveWaiters() []chan struct{} {
	_, waiters := t.Snapshot()
	return waiters
}

// withOutboxWrite runs fn inside an outboxWriteTracker Begin/End pair with defer so a recovered
// panic can NEVER leak an unclosed waiter channel and permanently deadlock future PullForPeer calls.
func (e *NodeEngine) withOutboxWrite(fn func() error) error {
	tok := e.outboxWriters.Begin()
	defer e.outboxWriters.End(tok)
	return fn()
}

// NodeEngine is the self-contained TreeSync replication engine running on a single server node.
type NodeEngine struct {
	nodeID      string
	nodeEpoch   string // Persistent per-DB-instance UUID epoch preventing raw_id EventID collisions across DB rebuilds
	db          storage.DBAdapter
	haSource    string // Physical business instance resolved before standby startup.
	clockMu     sync.RWMutex
	clock       *hlc.Clock
	clockTermMu sync.Mutex
	clockTerm   int64
	capture     cdc.CapturePlugin

	// Serializes local CDC capture to guarantee strictly ordered, duplicate-free raw_capture draining,
	// with linearizable epoch coalescing so N concurrent pull/push polls collapse into 1-2 DB queries.
	captureMu      sync.Mutex
	captureReqGen  atomic.Uint64
	captureDoneGen atomic.Uint64

	// Independent mutex for periodic background schema/DDL discovery so 30s scans never block Push/Pull capture!
	schemaDiscoverMu sync.Mutex

	// Striped per-(table, pk) locks prevent concurrent ApplyBatch/ApplySnapshotPage TOCTOU overwrites
	// while preserving high multi-key parallelism across 4096 avalanche-mixed stripes orthogonal to apply shards.
	applyKeyLocks [applyKeyLockStripes]sync.Mutex

	// Dedicated per-dlqID serialization decoupled from applyKeyLocks so RetryDLQ never deadlocks
	// with DrainLocalChanges (captureMu), ApplyBatch (applyShardSem), or applySingleEvent (applyKeyLocks).
	dlqRetryMu     sync.Mutex
	dlqRetryActive map[string]chan struct{}

	// Node-wide bounded semaphore capping concurrent parallel apply shards so multi-peer push floods
	// never exhaust the DB connection pool and always leave headroom for Capture/Pull/Lease/Health.
	applyShardSemMu  sync.RWMutex
	applyShardSem    chan struct{}
	applyShardsInUse atomic.Int64

	// Tracks concurrent outbox writers for gap-free MVCC PullForPeer reads.
	outboxWriters outboxWriteTracker
	sidecarWrite  atomic.Pointer[SidecarWriteStatus]

	// Bounded in-memory ring cache of recently committed outbox events (8,192 slots)
	// eliminating N-way fan-out DB outbox scans & JSON unmarshaling under high peer concurrency.
	outboxRing *outboxRing

	// TTL-cached table column schemas to avoid per-event information_schema scans under high QPS.
	colCacheMu           sync.RWMutex
	colCache             map[string]cachedTableCols
	colCacheSF           singleflight.Group
	fkCacheSF            singleflight.Group
	appliedCountSF       singleflight.Group
	missingColRecheckTTL time.Duration

	cfgMu             sync.RWMutex
	reloadMu          sync.Mutex
	haMu              sync.Mutex // Serializes HA promotion/demotion transitions so stale promotions never outrace demotion
	cfg               *model.ClusterConfig
	ruleByTable       map[string]*rules.SyncRule
	wildcardRules     []*rules.SyncRule // Declared glob rules ("*", "biz_*") preserved for dynamic runtime discovery & incoming CREATE_TABLE DDL
	lookupTables      map[string]bool   // Dimension tables referenced by OwnerModeLookup rules (for automatic cache invalidation)
	graphOutEdgeRules map[string][]*rules.EdgeTableRule
	graphInEdgeRules  map[string][]*rules.EdgeTableRule
	graphInEdgeIDs    []string
	graphSyncDigest   string

	// In-memory cache of from_now pull_floor checkpoints (0 DB queries on steady-state edge polls).
	pullFloorMu    sync.RWMutex
	pullFloorCache map[string]int64

	// Bounded 2-generation rotating TTL cache for OwnerModeLookup dimension-table lookups
	// (eliminates 50K full-wipe latency cliffs; hot keys in prev auto-promote into curr).
	lookupCacheMu        sync.RWMutex
	lookupCacheCurr      map[string]map[string]ownerLookupCacheEntry
	lookupCachePrev      map[string]map[string]ownerLookupCacheEntry
	lookupCurrCount      int
	lookupGenCap         int
	lookupInvGen         uint64            // Global invalidation generation (full cache clear)
	lookupInvGenByBucket map[string]uint64 // Per-bucket invalidation generations preventing unrelated dimension writes from collapsing cache
	lookupSF             singleflight.Group

	// Whole-DB schema discovery state & cached FK dependency graph
	schemaMu          sync.RWMutex
	knownSchemas      map[string]*storage.TableSchema
	skippedNoPK       []string
	autoIncWarnTables []string
	fkCacheMu         sync.RWMutex
	fkDepsCache       map[string][]string
	fkDepsFetched     time.Time

	// Event hook invoked whenever new outbox events are produced (for low-latency reverse WS push!)
	onOutboxHook func(evt model.SyncEvent)

	// Node-scoped EventInterceptors (PII masking, field transformation, audit, webhook, etc.)
	interceptorMu sync.RWMutex
	interceptors  []EventInterceptor

	// Max key-partitioned parallel apply shards for multi-connection DBs (MySQL/MariaDB/PostgreSQL).
	applyShards atomic.Int32

	// Dynamically active failover/partial-partition bypass targets (kept in sync by NodeAgent),
	// enabling triangle-routing relay when a live child loses link to a grandchild.
	activeBypassMu  sync.RWMutex
	activeBypassIDs []string

	// Monotonic cache of peer_pull_ack watermarks (avoids redundant DB writes when idle).
	pullAckMu    sync.Mutex
	pullAckCache map[string]int64
	pullAckGen   map[string]uint64

	// Cached remote node_epoch values (persisted in _sync_config_store under "peer_epoch:<id>")
	// to auto-detect remote DB / sidecar rebuilds and reset stale pull cursors.
	peerEpochMu    sync.RWMutex
	peerEpochCache map[string]string

	// Runtime metrics
	lastSyncUnix        atomic.Int64
	lastPendingHealNano atomic.Int64
	persistedCfgVersion atomic.Int64
	openHistoryGaps     atomic.Int64
	configDigest        string
	configActivatedAt   time.Time
	latencyMu           sync.Mutex
	latencyBuf          [latencyWindowSize]int64
	latencyPos          int
	latencyFill         int
	latencySum          int64
	failoverFlag        atomic.Bool
	failoverViaMu       sync.RWMutex
	failoverVia         string

	// O(1) cached applied event counter (60s TTL + live atomic delta) so /health never scans _sync_applied_events!
	appliedCountMu    sync.Mutex
	appliedCountBase  int64
	appliedCountAt    time.Time
	appliedCountDelta atomic.Int64

	// Atomic pending manual conflict guard (-1 = unseeded, 0 = fast-skip ListConflicts on REPAIR/REVOKE!)
	pendingConflicts atomic.Int64

	// Release-time zero-loss diagnostics (missing target columns under IGNORE_EXTRA_COLS & raw_capture guards)
	schemaExtraColsDropped       atomic.Int64
	rawCapturePausedNoRules      atomic.Bool
	rawCaptureUnmatchedDiscarded atomic.Int64
	warnLogMu                    sync.Mutex
	lastWarnAt                   map[string]time.Time
}

// ResolveStartupConfig loads any persisted cluster_config from db and returns it
// if its version is at least fallbackCfg.Version and it still contains nodeID.
// The local node's DB.DSN and DB.Driver from fallbackCfg are always preserved.
func ResolveStartupConfig(ctx context.Context, nodeID string, db storage.DBAdapter, fallbackCfg *model.ClusterConfig) (*model.ClusterConfig, bool) {
	return resolvePersistedConfig(ctx, nodeID, db, fallbackCfg, true)
}

func resolvePersistedConfig(ctx context.Context, nodeID string, db storage.DBAdapter, fallbackCfg *model.ClusterConfig, initSysTables bool) (*model.ClusterConfig, bool) {
	if db == nil || fallbackCfg == nil || (fallbackCfg.Topology == nil && !fallbackCfg.IsGraphMode()) {
		return fallbackCfg, false
	}
	if initSysTables {
		if err := db.InitSystemTables(ctx); err != nil {
			return fallbackCfg, false
		}
	}
	savedVer, payload, found, err := db.LoadConfig(ctx, "cluster_config")
	if err != nil || !found || len(payload) == 0 {
		return fallbackCfg, false
	}
	var persisted model.ClusterConfig
	if err := json.Unmarshal(payload, &persisted); err != nil || (persisted.Topology == nil && !persisted.IsGraphMode()) {
		return fallbackCfg, false
	}
	if savedVer < fallbackCfg.Version {
		if initSysTables && !fallbackCfg.IsGraphMode() && len(fallbackCfg.Rules) == 0 && len(persisted.Rules) > 0 {
			log.Printf("[TreeSync Config] WARN: node=%s startup YAML v%d has 0 rules and supersedes persisted DB cluster_config v%d (%d rules); trigger_outbox raw capture draining will stay paused until rules are restored",
				nodeID, fallbackCfg.Version, savedVer, len(persisted.Rules))
		}
		return fallbackCfg, false
	}
	if persisted.IsGraphMode() {
		if persisted.Graph == nil || persisted.Graph.Recompute() != nil {
			return fallbackCfg, false
		}
		persistedMe, ok := persisted.Graph.GetNode(nodeID)
		if !ok {
			return fallbackCfg, false
		}
		// Preserve local DB DSN/schema/meta_db from fallback YAML
		var yamlDB topology.DBConfig
		if fallbackCfg.Graph != nil {
			if ym, ok := fallbackCfg.Graph.GetNode(nodeID); ok && ym != nil {
				yamlDB = ym.DB
			}
		} else if fallbackCfg.Topology != nil {
			if ym, ok := fallbackCfg.Topology.Get(nodeID); ok && ym != nil {
				yamlDB = ym.DB
			}
		}
		if yamlDB.DSN != "" {
			persistedMe.DB.DSN = yamlDB.DSN
		}
		if yamlDB.Schema != "" {
			persistedMe.DB.Schema = yamlDB.Schema
		}
		if yamlDB.MetaDB != "" {
			persistedMe.DB.MetaDB = yamlDB.MetaDB
		}
		if yamlDB.CaptureMode != "" {
			persistedMe.DB.CaptureMode = yamlDB.CaptureMode
		}
		if persistedMe.DB.Driver == "" {
			persistedMe.DB.Driver = yamlDB.Driver
		}
		// Preserve edge SSH bastion secrets loaded from local YAML ONLY when target identity matches
		// (supporting both native Graph YAML and legacy Tree YAML nodes upgraded to persisted Graph mode).
		if fallbackCfg.Graph != nil {
			for eid, pe := range persisted.Graph.Edges {
				if pe == nil {
					continue
				}
				if ye, ok := fallbackCfg.Graph.Edges[eid]; ok && ye != nil {
					topology.PreserveBastionSecretsIfSameTarget(&pe.Bastion, &ye.Bastion)
				}
			}
		} else if fallbackCfg.Topology != nil {
			for _, pe := range persisted.Graph.Edges {
				if pe == nil || !pe.Bastion.Enabled {
					continue
				}
				for _, endpointID := range []string{pe.SourceNodeID, pe.TargetNodeID} {
					if yn, ok := fallbackCfg.Topology.Nodes[endpointID]; ok && yn != nil {
						topology.PreserveBastionSecretsIfSameTarget(&pe.Bastion, &yn.Bastion)
					}
				}
			}
		}
		return &persisted, true
	}
	if err := persisted.Topology.Recompute(); err != nil {
		return fallbackCfg, false
	}
	persistedMe, ok := persisted.Topology.Get(nodeID)
	if !ok {
		return fallbackCfg, false
	}
	if initSysTables && savedVer == fallbackCfg.Version {
		persistedDigest := model.ComputeConfigDigest(&persisted)
		yamlDigest := model.ComputeConfigDigest(fallbackCfg)
		if persistedDigest != yamlDigest && !isInitialEndpointBootstrap(fallbackCfg, &persisted) {
			log.Printf("[TreeSync Config] WARN: node=%s startup YAML v%d differs from persisted DB cluster_config v%d (yaml_rules=%d, db_rules=%d); keeping persisted DB config (edit rules in Web Console or bump config_version intentionally)",
				nodeID, fallbackCfg.Version, savedVer, len(fallbackCfg.Rules), len(persisted.Rules))
		}
	}
	if yamlMe, ok := fallbackCfg.Topology.Get(nodeID); ok {
		persistedMe.DB.DSN = yamlMe.DB.DSN
		if yamlMe.DB.Schema != "" {
			persistedMe.DB.Schema = yamlMe.DB.Schema
		}
		if yamlMe.DB.MetaDB != "" {
			persistedMe.DB.MetaDB = yamlMe.DB.MetaDB
		}
		if persistedMe.DB.Driver == "" {
			persistedMe.DB.Driver = yamlMe.DB.Driver
		}
		// Preserve local SSH bastion secrets loaded from local YAML ONLY when target identity matches.
		topology.PreserveBastionSecretsIfSameTarget(&persistedMe.Bastion, &yamlMe.Bastion)
	}
	return &persisted, true
}

// NewNodeEngine initializes a TreeSync NodeEngine bound to a local DBAdapter.
func NewNodeEngine(ctx context.Context, nodeID string, db storage.DBAdapter, captureMode topology.CaptureMode, cfg *model.ClusterConfig) (*NodeEngine, error) {
	return NewNodeEngineWithOptions(ctx, nodeID, db, captureMode, cfg, false)
}

// NewNodeEngineWithOptions initializes a TreeSync NodeEngine with optional HA standby-start gating.
// When standbyStart is true, streaming CDC plugins (such as MySQLBinlogCapture) are put in standby mode
// BEFORE HotReloadConfig so a warm standby never opens a binlog dump or buffers stale T0 rows before promotion.
func NewNodeEngineWithOptions(ctx context.Context, nodeID string, db storage.DBAdapter, captureMode topology.CaptureMode, cfg *model.ClusterConfig, standbyStart bool) (*NodeEngine, error) {
	return newNodeEngine(ctx, nodeID, db, captureMode, cfg, standbyStart, nil, false)
}

func NewNodeEngineWithBinlogRecoveryWatermark(ctx context.Context, nodeID string, db storage.DBAdapter, cfg *model.ClusterConfig, watermark *cdc.BinlogRecoveryWatermark, gtidEventKeys bool) (*NodeEngine, error) {
	return newNodeEngine(ctx, nodeID, db, topology.CaptureMySQLBinlog, cfg, false, watermark, gtidEventKeys)
}

func newNodeEngine(ctx context.Context, nodeID string, db storage.DBAdapter, captureMode topology.CaptureMode, cfg *model.ClusterConfig, standbyStart bool, watermark *cdc.BinlogRecoveryWatermark, gtidEventKeys bool) (*NodeEngine, error) {
	var haSource string
	if mysqlDB, ok := db.(*storage.MySQLAdapter); ok && standbyStart {
		var err error
		haSource, err = mysqlDB.ResolveHASource(ctx)
		if err != nil {
			return nil, fmt.Errorf("resolve MySQL HA source on %s: %w", nodeID, err)
		}
		ctx = storage.WithMySQLBinlogSource(ctx, haSource)
	}
	if watermark != nil {
		if err := watermark.CheckCaptureDatabase(ctx, db); err != nil {
			return nil, err
		}
	}
	if err := db.InitSystemTables(ctx); err != nil {
		return nil, fmt.Errorf("init system tables on %s: %w", nodeID, err)
	}
	// Load or initialize persistent per-DB-instance epoch ID so deterministic capture EventIDs
	// stay identical across crash-restart rescans of the SAME DB while never colliding if a node DB is rebuilt!
	nodeEpoch := ""
	_, rawEpoch, found, err := db.LoadConfig(ctx, "node_epoch")
	if err != nil && watermark != nil {
		return nil, fmt.Errorf("read node epoch on %s: %w", nodeID, err)
	}
	if err == nil && found && len(rawEpoch) > 0 {
		nodeEpoch = string(rawEpoch)
	} else {
		nodeEpoch = uuid.NewString()[:12]
		if saveErr := db.SaveConfig(ctx, "node_epoch", 1, []byte(nodeEpoch)); saveErr != nil {
			if watermark != nil {
				return nil, fmt.Errorf("persist node epoch on %s: %w", nodeID, saveErr)
			}
			log.Printf("[TreeSync] WARN: failed to persist node_epoch on %s: %v", nodeID, saveErr)
		}
	}
	var capture cdc.CapturePlugin
	if watermark != nil || gtidEventKeys {
		capture = cdc.NewMySQLBinlogCaptureWithRecoveryWatermark(watermark, gtidEventKeys)
	} else {
		capture = cdc.Create(captureMode)
	}

	eng := &NodeEngine{
		nodeID:          nodeID,
		nodeEpoch:       nodeEpoch,
		db:              db,
		haSource:        haSource,
		clock:           hlc.NewClock(nodeID),
		capture:         capture,
		applyShardSem:   make(chan struct{}, defaultMaxApplyConcurrency),
		outboxRing:      newOutboxRing(defaultOutboxRingSize),
		colCache:        make(map[string]cachedTableCols),
		ruleByTable:     make(map[string]*rules.SyncRule),
		lookupTables:    make(map[string]bool),
		lookupCacheCurr: make(map[string]map[string]ownerLookupCacheEntry),
		lookupCachePrev: make(map[string]map[string]ownerLookupCacheEntry),
		lookupGenCap:    maxOwnerLookupGenItems,
		knownSchemas:    make(map[string]*storage.TableSchema),
		pullAckCache:    make(map[string]int64),
		pullAckGen:      make(map[string]uint64),
		peerEpochCache:  make(map[string]string),
	}
	eng.pendingConflicts.Store(-1)
	if standbyStart {
		if ctrl, ok := eng.capture.(cdc.HACaptureController); ok {
			ctrl.SetStandby(true)
		}
	}
	// Disable _sync_tx_marker writes when MySQL is running trigger_outbox mode (saves 1 SQL RTT + row lock per batch!).
	if markerCtrl, ok := db.(interface{ SetBinlogMarkerEnabled(bool) }); ok {
		markerCtrl.SetBinlogMarkerEnabled(captureMode == topology.CaptureMySQLBinlog)
	}
	if !standbyStart {
		if err := eng.restoreCommittedClock(ctx); err != nil {
			return nil, err
		}
	}
	if cfg != nil {
		cfg, _ = resolvePersistedConfig(ctx, nodeID, db, cfg, false)
		if err := eng.HotReloadConfig(ctx, cfg); err != nil {
			return nil, err
		}
	}
	eng.openHistoryGaps.Store(int64(storage.CountOpenHistoryGaps(ctx, db)))
	return eng, nil
}

func (e *NodeEngine) MySQLHASource() string { return e.haSource }

func buildColSet(cols []string) map[string]struct{} {
	set := make(map[string]struct{}, len(cols))
	for _, c := range cols {
		set[c] = struct{}{}
	}
	return set
}

func (e *NodeEngine) getTableColumnsAndSetCached(ctx context.Context, tableName string, forceRefresh bool) ([]string, map[string]struct{}, error) {
	if !forceRefresh {
		e.colCacheMu.RLock()
		entry, ok := e.colCache[tableName]
		e.colCacheMu.RUnlock()
		if ok && time.Since(entry.fetchedAt) < schemaCacheTTL && len(entry.cols) > 0 {
			return entry.cols, entry.colSet, nil
		}
	}
	// Coalesce concurrent schema refreshes per table across parallel apply shards so 8 shards
	// never hammer information_schema simultaneously or wipe each other's checkedMissing timestamps!
	// Detach from any single caller's tight cancellation while enforcing a bounded 5s DB query timeout.
	v, err, _ := e.colCacheSF.Do(tableName, func() (any, error) {
		qCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		cols, qErr := e.db.GetTableColumns(qCtx, tableName)
		if qErr != nil {
			return nil, qErr
		}
		set := buildColSet(cols)
		now := time.Now()
		e.colCacheMu.Lock()
		prev := e.colCache[tableName]
		var preservedMissing map[string]struct{}
		if len(prev.checkedMissing) > 0 {
			preservedMissing = make(map[string]struct{}, len(prev.checkedMissing))
			for col := range prev.checkedMissing {
				if _, nowPresent := set[col]; !nowPresent {
					preservedMissing[col] = struct{}{}
				}
			}
		}
		entry := cachedTableCols{
			cols:             cols,
			colSet:           set,
			checkedMissing:   preservedMissing,
			missingCheckedAt: now,
			fetchedAt:        now,
		}
		e.colCache[tableName] = entry
		e.colCacheMu.Unlock()
		return entry, nil
	})
	if err != nil {
		return nil, nil, err
	}
	entry := v.(cachedTableCols)
	return entry.cols, entry.colSet, nil
}

func (e *NodeEngine) getTableColumnsCached(ctx context.Context, tableName string, forceRefresh bool) ([]string, error) {
	cols, _, err := e.getTableColumnsAndSetCached(ctx, tableName, forceRefresh)
	return cols, err
}

func (e *NodeEngine) invalidateTableColumnsCache(tableName string) {
	e.colCacheMu.Lock()
	delete(e.colCache, tableName)
	e.colCacheMu.Unlock()
}

func (e *NodeEngine) hasUncheckedExtraColumn(tableName string, data, filtered map[string]any) bool {
	if len(filtered) >= len(data) {
		return false
	}
	e.colCacheMu.RLock()
	defer e.colCacheMu.RUnlock()
	entry, ok := e.colCache[tableName]
	if !ok {
		return true
	}
	recheckTTL := e.missingColRecheckTTL
	if recheckTTL <= 0 {
		recheckTTL = defaultMissingColRecheckTTL
	}
	if len(entry.checkedMissing) > 0 && !entry.missingCheckedAt.IsZero() && time.Since(entry.missingCheckedAt) >= recheckTTL {
		return true
	}
	for col := range data {
		if _, kept := filtered[col]; kept {
			continue
		}
		if _, alreadyChecked := entry.checkedMissing[col]; !alreadyChecked {
			return true
		}
	}
	return false
}

func (e *NodeEngine) hasUncheckedMissingList(tableName string, missing []string) bool {
	if len(missing) == 0 {
		return false
	}
	e.colCacheMu.RLock()
	defer e.colCacheMu.RUnlock()
	entry, ok := e.colCache[tableName]
	if !ok {
		return true
	}
	recheckTTL := e.missingColRecheckTTL
	if recheckTTL <= 0 {
		recheckTTL = defaultMissingColRecheckTTL
	}
	if len(entry.checkedMissing) > 0 && !entry.missingCheckedAt.IsZero() && time.Since(entry.missingCheckedAt) >= recheckTTL {
		return true
	}
	for _, col := range missing {
		if _, alreadyChecked := entry.checkedMissing[col]; !alreadyChecked {
			return true
		}
	}
	return false
}

func (e *NodeEngine) recordCheckedMissingList(tableName string, missing []string) {
	if len(missing) == 0 {
		return
	}
	e.colCacheMu.Lock()
	defer e.colCacheMu.Unlock()
	entry, ok := e.colCache[tableName]
	if !ok {
		return
	}
	nextMissing := make(map[string]struct{}, len(entry.checkedMissing)+len(missing))
	for col := range entry.checkedMissing {
		nextMissing[col] = struct{}{}
	}
	for _, col := range missing {
		nextMissing[col] = struct{}{}
	}
	entry.checkedMissing = nextMissing
	entry.missingCheckedAt = time.Now()
	e.colCache[tableName] = entry
}

func (e *NodeEngine) recordCheckedMissingColumns(tableName string, data, filtered map[string]any) {
	if len(filtered) >= len(data) {
		return
	}
	missing := make([]string, 0, len(data)-len(filtered))
	for col := range data {
		if _, kept := filtered[col]; !kept {
			missing = append(missing, col)
		}
	}
	e.recordCheckedMissingList(tableName, missing)
}

func (e *NodeEngine) logThrottledWarn(key string, interval time.Duration, format string, args ...any) {
	now := time.Now()
	e.warnLogMu.Lock()
	if e.lastWarnAt == nil {
		e.lastWarnAt = make(map[string]time.Time)
	}
	if prev, ok := e.lastWarnAt[key]; ok && now.Sub(prev) < interval {
		e.warnLogMu.Unlock()
		return
	}
	if len(e.lastWarnAt) > 256 {
		clear(e.lastWarnAt)
	}
	e.lastWarnAt[key] = now
	e.warnLogMu.Unlock()
	log.Printf(format, args...)
}

func (e *NodeEngine) recordExtraColsDropped(tableName string, dropped []string) {
	if len(dropped) == 0 {
		return
	}
	e.schemaExtraColsDropped.Add(int64(len(dropped)))
	cols := strings.Join(dropped, ",")
	e.logThrottledWarn("schema-drop:"+tableName+":"+cols, 30*time.Second,
		"[TreeSync Schema] WARN: node=%s table=%s ignored missing target column(s) [%s] under IGNORE_EXTRA_COLS (verify target DDL and run reconcile if unintended)",
		e.nodeID, tableName, cols)
}

func (e *NodeEngine) recordUnmatchedRawDiscarded(counts map[string]int) {
	if len(counts) == 0 {
		return
	}
	tables := make([]string, 0, len(counts))
	total := int64(0)
	for tbl, n := range counts {
		if n > 0 {
			tables = append(tables, tbl)
			total += int64(n)
		}
	}
	if total == 0 {
		return
	}
	sort.Strings(tables)
	e.rawCaptureUnmatchedDiscarded.Add(total)
	parts := make([]string, 0, len(tables))
	for _, tbl := range tables {
		parts = append(parts, fmt.Sprintf("%s(%d)", tbl, counts[tbl]))
	}
	e.logThrottledWarn("raw-unmatched:"+strings.Join(tables, ","), 30*time.Second,
		"[TreeSync CDC] WARN: node=%s discarded %d raw capture row(s) for table(s) without any configured rule: %s (check for missing sync rules or orphan triggers)",
		e.nodeID, total, strings.Join(parts, ", "))
}

// SchemaExtraColsDroppedTotal returns cumulative missing target columns stripped under IGNORE_EXTRA_COLS.
func (e *NodeEngine) SchemaExtraColsDroppedTotal() int64 {
	return e.schemaExtraColsDropped.Load()
}

// RawCapturePausedNoRules reports whether trigger_outbox raw capture draining is paused because no rules are configured.
func (e *NodeEngine) RawCapturePausedNoRules() bool {
	return e.rawCapturePausedNoRules.Load()
}

// RawCaptureUnmatchedDiscardedTotal returns cumulative raw capture rows discarded for tables absent from active rules.
func (e *NodeEngine) RawCaptureUnmatchedDiscardedTotal() int64 {
	return e.rawCaptureUnmatchedDiscarded.Load()
}

func (e *NodeEngine) hasNoConfiguredRules() bool {
	e.cfgMu.RLock()
	defer e.cfgMu.RUnlock()
	if e.cfg != nil && e.cfg.IsGraphMode() && len(e.graphInEdgeRules) > 0 {
		// Pure-sink Graph nodes legitimately have incoming edges and 0 outgoing capture rules.
		return false
	}
	return len(e.ruleByTable) == 0 && len(e.wildcardRules) == 0
}

// InvalidateSchemaCache clears cached table column metadata and FK dependency graph (e.g., after DDL or config reload).
func (e *NodeEngine) InvalidateSchemaCache() {
	e.colCacheMu.Lock()
	e.colCache = make(map[string]cachedTableCols)
	e.colCacheMu.Unlock()
	e.fkCacheMu.Lock()
	e.fkDepsCache = nil
	e.fkDepsFetched = time.Time{}
	e.fkCacheMu.Unlock()
}

func (e *NodeEngine) NodeID() string                    { return e.nodeID }
func (e *NodeEngine) CaptureMode() topology.CaptureMode { return e.capture.Mode() }

func (e *NodeEngine) CaptureReadiness() (model.CaptureStatus, string) {
	if capture, ok := e.capture.(*cdc.MySQLBinlogCapture); ok {
		return capture.Readiness()
	}
	return model.CaptureStatus{Ready: true, State: "ready"}, ""
}

func (e *NodeEngine) NodeEpoch() string     { return e.nodeEpoch }
func (e *NodeEngine) DB() storage.DBAdapter { return e.db }

// OutboxRingStats returns cumulative (hits, misses) for the in-memory hot outbox ring cache.
func (e *NodeEngine) OutboxRingStats() (hits, misses int64) {
	return e.outboxRing.Stats()
}

// ApplyShardsInUse returns the live count of concurrently executing parallel DB apply shards.
func (e *NodeEngine) ApplyShardsInUse() int64 {
	return e.applyShardsInUse.Load()
}

// ShouldRouteEventToPeer checks in O(1) with zero heap allocations whether evt should be routed from this node to peerID.
func (e *NodeEngine) ShouldRouteEventToPeer(topo *topology.Topology, peerID string, evt model.SyncEvent) bool {
	if topo == nil {
		return false
	}
	var rule *rules.SyncRule
	if len(evt.TargetNodes) == 0 && evt.Op != model.OpDDL {
		rule, _ = e.GetRule(evt.TableName)
	}
	return rules.ShouldRouteEventToNeighbor(topo, rule, e.nodeID, peerID, evt.Op, evt.OwnerNodeID, evt.OriginNodeID, evt.ReceivedFrom, evt.TargetNodes, evt.Hops)
}
func (e *NodeEngine) Clock() *hlc.Clock {
	e.clockMu.RLock()
	defer e.clockMu.RUnlock()
	return e.clock
}

func (e *NodeEngine) restoreCommittedClock(ctx context.Context) error {
	floor, err := e.db.LoadClockFloor(ctx)
	if err != nil {
		return fmt.Errorf("restore committed HLC on %s: %w", e.nodeID, err)
	}
	e.Clock().Restore(floor)
	return nil
}

// EnsureLeaderClock restores the active writer's clock before admitting work in a new lease term.
func (e *NodeEngine) EnsureLeaderClock(ctx context.Context, term int64) error {
	e.clockTermMu.Lock()
	defer e.clockTermMu.Unlock()
	if term <= e.clockTerm {
		return nil
	}
	if err := e.restoreCommittedClock(ctx); err != nil {
		return err
	}
	e.clockTerm = term
	return nil
}
func (e *NodeEngine) SetClock(c *hlc.Clock) {
	if c == nil {
		return
	}
	e.clockMu.Lock()
	e.clock = c
	e.clockMu.Unlock()
}

const applyKeyLockStripes = 4096

// lockApplyKeys acquires striped locks for a set of (table, pk) keys in strictly ascending stripe order
// so concurrent ApplyBatch / ApplySnapshotPage calls on the same row serialize cleanly without deadlock.
func (e *NodeEngine) lockApplyKeys(keys []string) func() {
	if len(keys) == 0 {
		return func() {}
	}
	if len(keys) == 1 {
		idx := int(fnvKeyStripe(keys[0]))
		e.applyKeyLocks[idx].Lock()
		return func() { e.applyKeyLocks[idx].Unlock() }
	}
	seen := make(map[int]struct{}, len(keys))
	stripes := make([]int, 0, len(keys))
	for _, k := range keys {
		idx := int(fnvKeyStripe(k))
		if _, ok := seen[idx]; !ok {
			seen[idx] = struct{}{}
			stripes = append(stripes, idx)
		}
	}
	sort.Ints(stripes)
	for _, idx := range stripes {
		e.applyKeyLocks[idx].Lock()
	}
	return func() {
		for i := len(stripes) - 1; i >= 0; i-- {
			e.applyKeyLocks[stripes[i]].Unlock()
		}
	}
}

// fnvKeyStripe maps a (table, pk) key to [0, 4095] using an independent seed and Murmur3 32-bit
// avalanche finalizer so lock stripes are statistically orthogonal to shardKeyHash % applyShards.
func fnvKeyStripe(k string) uint32 {
	var h uint32 = 0x9e3779b9
	for i := 0; i < len(k); i++ {
		h ^= uint32(k[i])
		h *= 16777619
	}
	h ^= h >> 16
	h *= 0x85ebca6b
	h ^= h >> 13
	h *= 0xc2b2ae35
	h ^= h >> 16
	return h & (applyKeyLockStripes - 1)
}

// Close gracefully stops any background capture stream (such as MySQLBinlogCapture).
func (e *NodeEngine) Close() error {
	if closer, ok := e.capture.(io.Closer); ok {
		return closer.Close()
	}
	return nil
}

// SetOnOutboxHook registers a callback fired whenever an event is appended to local outbox.
func (e *NodeEngine) SetOnOutboxHook(fn func(evt model.SyncEvent)) {
	e.cfgMu.Lock()
	defer e.cfgMu.Unlock()
	e.onOutboxHook = fn
}

// SetFailoverState marks whether this node is currently being synced via direct failover bypass.
func (e *NodeEngine) SetFailoverState(active bool, via string) {
	e.failoverFlag.Store(active)
	e.failoverViaMu.Lock()
	e.failoverVia = via
	e.failoverViaMu.Unlock()
}

// SetActiveBypassTargets updates the live set of descendant node IDs currently served via direct failover
// or partial-partition bypass so needsRelay routes triangle-bypassed events cleanly.
func (e *NodeEngine) SetActiveBypassTargets(ids []string) {
	cp := make([]string, len(ids))
	copy(cp, ids)
	e.activeBypassMu.Lock()
	e.activeBypassIDs = cp
	e.activeBypassMu.Unlock()
}

// ActiveBypassTargets returns a snapshot of descendant node IDs currently served via direct failover
// or partial-partition bypass on this engine.
func (e *NodeEngine) ActiveBypassTargets() []string {
	return e.activeBypassTargets()
}

func (e *NodeEngine) activeBypassTargets() []string {
	e.activeBypassMu.RLock()
	defer e.activeBypassMu.RUnlock()
	if len(e.activeBypassIDs) == 0 {
		return nil
	}
	cp := make([]string, len(e.activeBypassIDs))
	copy(cp, e.activeBypassIDs)
	return cp
}

// RecordPeerPullAck monotonically persists the outbox seq_id already confirmed pulled by peerID
// (used by pull-driven peers such as ssh_bastion branches so PruneHistorySafe can safely reclaim outbox rows).
// Performs DB I/O outside pullAckMu so high fan-out concurrent pulls never serialize on one global lock,
// while tracking per-peer generations to stay race-free with ResetPeerPullAck.
func (e *NodeEngine) RecordPeerPullAck(ctx context.Context, peerID string, afterSeq int64) bool {
	if peerID == "" || afterSeq <= 0 {
		return false
	}
	e.pullAckMu.Lock()
	cur, cached := e.pullAckCache[peerID]
	gen := e.pullAckGen[peerID]
	e.pullAckMu.Unlock()

	if cached && afterSeq <= cur {
		return false
	}
	if !cached {
		// Seed a cold cache from DB so a restart cannot regress the durable watermark.
		existing, err := e.db.GetCheckpoint(ctx, peerID, "peer_pull_ack")
		if err != nil {
			e.RecordSidecarCapacityError(err)
			return false
		}
		e.pullAckMu.Lock()
		if e.pullAckGen[peerID] != gen {
			e.pullAckMu.Unlock()
			return false
		}
		if prev, ok := e.pullAckCache[peerID]; !ok || existing > prev {
			e.pullAckCache[peerID] = existing
		}
		cur = e.pullAckCache[peerID]
		e.pullAckMu.Unlock()
		if afterSeq <= cur {
			return false
		}
	}
	if err := e.SetSyncCheckpoint(ctx, peerID, "peer_pull_ack", afterSeq); err != nil {
		return false
	}
	e.pullAckMu.Lock()
	if e.pullAckGen[peerID] == gen && afterSeq > e.pullAckCache[peerID] {
		e.pullAckCache[peerID] = afterSeq
	}
	e.pullAckMu.Unlock()
	return true
}

// ResetPeerPullAck forcibly rewinds a peer's pull acknowledgment watermark (used when
// a stale peer cursor exceeds local max outbox seq_id after DB/sidecar rebuild).
func (e *NodeEngine) ResetPeerPullAck(ctx context.Context, peerID string, seq int64) {
	if peerID == "" || seq < 0 {
		return
	}
	e.pullAckMu.Lock()
	defer e.pullAckMu.Unlock()
	if err := e.SetSyncCheckpoint(ctx, peerID, "peer_pull_ack", seq); err != nil {
		log.Printf("[TreeSync] WARN: failed to reset peer_pull_ack for %q to %d on %s: %v", peerID, seq, e.nodeID, err)
		return
	}
	e.pullAckGen[peerID]++
	e.pullAckCache[peerID] = seq
}

// GetPeerEpoch returns the last persisted remote node_epoch observed for peerID.
func (e *NodeEngine) GetPeerEpoch(ctx context.Context, peerID string) (string, bool) {
	if peerID == "" {
		return "", false
	}
	e.peerEpochMu.RLock()
	if ep, ok := e.peerEpochCache[peerID]; ok && ep != "" {
		e.peerEpochMu.RUnlock()
		return ep, true
	}
	e.peerEpochMu.RUnlock()

	_, raw, found, err := e.db.LoadConfig(ctx, "peer_epoch:"+peerID)
	if err != nil || !found || len(raw) == 0 {
		return "", false
	}
	ep := string(raw)
	e.peerEpochMu.Lock()
	e.peerEpochCache[peerID] = ep
	e.peerEpochMu.Unlock()
	return ep, true
}

// SetPeerEpoch persists the latest remote node_epoch observed for peerID.
func (e *NodeEngine) SetPeerEpoch(ctx context.Context, peerID, epoch string) error {
	if peerID == "" || epoch == "" {
		return nil
	}
	if err := e.db.SaveConfig(ctx, "peer_epoch:"+peerID, 1, []byte(epoch)); err != nil {
		return err
	}
	e.peerEpochMu.Lock()
	e.peerEpochCache[peerID] = epoch
	e.peerEpochMu.Unlock()
	return nil
}

// Config returns a safe read-only pointer to the current cluster config.
func (e *NodeEngine) Config() *model.ClusterConfig {
	e.cfgMu.RLock()
	defer e.cfgMu.RUnlock()
	return e.cfg
}

// GetRule returns the active SyncRule for a table.
func (e *NodeEngine) GetRule(tableName string) (*rules.SyncRule, bool) {
	e.cfgMu.RLock()
	defer e.cfgMu.RUnlock()
	r, ok := e.ruleByTable[tableName]
	return r, ok
}

// SnapshotRule reads the configuration and concrete table rule under one lock.
func (e *NodeEngine) SnapshotRule(tableName string) (*model.ClusterConfig, *rules.SyncRule, string) {
	e.cfgMu.RLock()
	defer e.cfgMu.RUnlock()
	return e.cfg, e.ruleByTable[tableName], e.configDigest
}

func (e *NodeEngine) syncBinlogMarkerMode() {
	if markerCtrl, ok := e.db.(interface{ SetBinlogMarkerEnabled(bool) }); ok {
		markerCtrl.SetBinlogMarkerEnabled(e.capture.Mode() == topology.CaptureMySQLBinlog)
	}
}

// OnHALeaderChange synchronizes engine runtime state and streaming CDC plugins with Active-Standby
// HA lease transitions (strictly serialized under haMu so an older slow promotion can never outrace a newer demotion):
//   - On demotion (!isLeader): pauses streaming CDC (e.g. MySQLBinlogCapture) and discards buffered T0 events.
//   - On promotion (isLeader): flushes potentially stale in-memory caches (outboxRing, lookup, schema, peerEpoch,
//     appliedCount, pendingConflicts, pullAck), advances HLC past any events written by the previous leader,
//     reloads any newer persisted cluster_config without DDL InitSystemTables, re-seeds knownSchemas, and resumes CDC.
func (e *NodeEngine) OnHALeaderChange(ctx context.Context, isLeader bool) {
	e.haMu.Lock()
	defer e.haMu.Unlock()

	if !isLeader {
		if ctrl, ok := e.capture.(cdc.HACaptureController); ok {
			if err := ctrl.PauseForStandby(); err != nil {
				log.Printf("[TreeSync HA] WARN: failed to pause capture on demotion (%s): %v", e.nodeID, err)
			}
		}
		return
	}

	// 1. Discard in-memory caches that could be stale after serving as warm standby.
	e.outboxRing.Reset()
	e.ClearOwnerLookupCache("")
	e.InvalidateSchemaCache()
	e.appliedCountMu.Lock()
	e.appliedCountAt = time.Time{}
	e.appliedCountDelta.Store(0)
	e.appliedCountMu.Unlock()
	e.pendingConflicts.Store(-1)
	e.pullAckMu.Lock()
	e.pullAckCache = make(map[string]int64)
	e.pullAckMu.Unlock()
	e.clearPullFloorCache()
	e.peerEpochMu.Lock()
	e.peerEpochCache = make(map[string]string)
	e.peerEpochMu.Unlock()

	// 2. Reload any newer cluster_config persisted in the shared metadata DB by the previous leader
	// WITHOUT re-running InitSystemTables DDL (safe under minimal runtime privileges & zero MDL locks).
	reloaded := false
	curCfg := e.Config()
	if curCfg != nil {
		if newerCfg, loaded := resolvePersistedConfig(ctx, e.nodeID, e.db, curCfg, false); loaded && newerCfg != nil {
			if err := e.HotReloadConfig(ctx, newerCfg); err != nil {
				log.Printf("[TreeSync HA] WARN: failed to reload persisted config v%d on promotion (%s): %v", newerCfg.Version, e.nodeID, err)
			} else {
				reloaded = true
				log.Printf("[TreeSync HA] Promoted leader %s reloaded newer cluster_config v%d from DB", e.nodeID, newerCfg.Version)
			}
		}
	}
	// Re-seed knownSchemas cleanly (clearing stale standby cache first so DDL performed during the previous leader's
	// term never triggers a duplicate OpDDL broadcast storm on promotion), and refresh openHistoryGaps unconditionally!
	e.openHistoryGaps.Store(int64(storage.CountOpenHistoryGaps(ctx, e.db)))
	if !reloaded {
		e.schemaMu.Lock()
		e.knownSchemas = make(map[string]*storage.TableSchema)
		e.schemaMu.Unlock()
		e.seedKnownSchemas(ctx, e.ActiveRules(ctx))
	}

	// 3. Resume streaming CDC cleanly from the latest persisted checkpoint (e.g. binlog_checkpoint).
	if ctrl, ok := e.capture.(cdc.HACaptureController); ok {
		if err := ctrl.ResumeAsLeader(ctx, e.db, e.ActiveRules(ctx)); err != nil {
			log.Printf("[TreeSync HA] WARN: failed to resume capture on promotion (%s): %v", e.nodeID, err)
		}
	}
	e.syncBinlogMarkerMode()
}

// NodeLevel returns this node's depth level in the current topology (or LegacyLevel in migrated Graph mode).
func (e *NodeEngine) NodeLevel() int {
	cfg := e.Config()
	if cfg == nil {
		return 0
	}
	if cfg.IsGraphMode() && cfg.Graph != nil {
		if gn, ok := cfg.Graph.GetNode(e.nodeID); ok && gn != nil {
			return gn.LegacyLevel
		}
		return 0
	}
	if cfg.Topology == nil {
		return 0
	}
	if n, ok := cfg.Topology.Get(e.nodeID); ok {
		return n.Level
	}
	return 0
}

// HotReloadConfig atomically replaces topology and sync rules, persists them, and reconfigures CDC triggers without downtime.
// Enforces monotonic config version protection to prevent out-of-order stale config rollbacks.
func (e *NodeEngine) HotReloadConfig(ctx context.Context, newCfg *model.ClusterConfig) error {
	if newCfg != nil && newCfg.IsGraphMode() {
		return e.hotReloadGraphConfig(ctx, newCfg)
	}
	if newCfg == nil || newCfg.Topology == nil {
		return errors.New("config and topology cannot be nil")
	}
	e.reloadMu.Lock()
	defer e.reloadMu.Unlock()

	e.cfgMu.RLock()
	curCfg := e.cfg
	e.cfgMu.RUnlock()
	if newCfg.Version <= 0 {
		return fmt.Errorf("invalid config version %d", newCfg.Version)
	}
	if curCfg != nil && curCfg.Version > 0 && newCfg.Version > 0 && newCfg.Version < curCfg.Version {
		return fmt.Errorf("rejected stale config version v%d (current active version is v%d)", newCfg.Version, curCfg.Version)
	}
	topoCopy := newCfg.Topology.Clone()
	if err := topoCopy.Recompute(); err != nil {
		return fmt.Errorf("invalid topology: %w", err)
	}

	declaredRules := make([]*rules.SyncRule, 0, len(newCfg.Rules))
	for _, r := range newCfg.Rules {
		if r == nil {
			continue
		}
		cp := r.DeepCopy()
		cp.Normalize()
		declaredRules = append(declaredRules, cp)
	}

	// Preserve declared rules (including wildcard patterns like "*") in ClusterConfig so config propagation
	// to peers keeps whole-DB rules intact, while expanding them locally against this node's DB!
	cfgCopy := &model.ClusterConfig{
		Version:  newCfg.Version,
		Topology: topoCopy,
		Rules:    declaredRules,
	}

	// Preserve local DB DSN/driver and local SSH bastion secrets in memory (remote config pushes omit secrets!)
	e.cfgMu.RLock()
	var prevLocalDB topology.DBConfig
	var prevLocalBastion topology.BastionConfig
	if e.cfg != nil && e.cfg.Topology != nil {
		if prevMe, ok := e.cfg.Topology.Get(e.nodeID); ok {
			prevLocalDB = prevMe.DB
			prevLocalBastion = prevMe.Bastion
		}
	}
	e.cfgMu.RUnlock()
	if curMe, ok := cfgCopy.Topology.Get(e.nodeID); ok {
		if curMe.DB.CaptureMode == "" && prevLocalDB.CaptureMode != "" {
			curMe.DB.CaptureMode = prevLocalDB.CaptureMode
		}
		if curCfg != nil && curMe.DB.CaptureMode != "" {
			currentMode := prevLocalDB.CaptureMode
			if currentMode == "" {
				currentMode = e.capture.Mode()
			}
			if curMe.DB.CaptureMode != currentMode {
				return fmt.Errorf("changing capture_mode from %s to %s on %s requires updating the node startup configuration and restarting", currentMode, curMe.DB.CaptureMode, e.nodeID)
			}
		}
		if curMe.DB.DSN == "" && prevLocalDB.DSN != "" {
			curMe.DB.DSN = prevLocalDB.DSN
		}
		if curMe.DB.Schema == "" && prevLocalDB.Schema != "" {
			curMe.DB.Schema = prevLocalDB.Schema
		}
		if curMe.DB.MetaDB == "" && prevLocalDB.MetaDB != "" {
			curMe.DB.MetaDB = prevLocalDB.MetaDB
		}
		if curMe.DB.Driver == "" && prevLocalDB.Driver != "" {
			curMe.DB.Driver = prevLocalDB.Driver
		}
		topology.PreserveBastionSecretsIfSameTarget(&curMe.Bastion, &prevLocalBastion)
	}

	ruleMap, concreteRules, wildcards, skippedNoPK, autoIncWarn := e.expandRulesForLocalDB(ctx, newCfg.Rules)

	newDigest := model.ComputeConfigDigest(cfgCopy)
	if curCfg != nil && e.persistedCfgVersion.Load() > curCfg.Version {
		pending := e.persistedCfgVersion.Load()
		if cfgCopy.Version < pending {
			return fmt.Errorf("rejected stale config version v%d (v%d is persisted pending activation)", cfgCopy.Version, pending)
		}
		if cfgCopy.Version == pending {
			version, raw, found, err := e.db.LoadConfig(ctx, "cluster_config")
			if err != nil {
				return fmt.Errorf("load pending cluster config v%d: %w", pending, err)
			}
			var saved model.ClusterConfig
			if !found || version != pending || json.Unmarshal(raw, &saved) != nil || saved.Topology == nil || saved.Version != pending {
				return fmt.Errorf("pending cluster config v%d is invalid", pending)
			}
			if persistedDigest := model.ComputeConfigDigest(&saved); persistedDigest != newDigest {
				return &model.ConfigConflictError{NodeID: e.nodeID, Version: pending, ExistingDigest: persistedDigest, IncomingDigest: newDigest}
			}
		}
	}
	if curCfg != nil && curCfg.Version > 0 && cfgCopy.Version == curCfg.Version {
		curDigest := model.ComputeConfigDigest(curCfg)
		if curDigest == newDigest && e.persistedCfgVersion.Load() >= cfgCopy.Version {
			// Idempotent re-delivery of the exact same version + canonical digest: skip redundant persist & trigger churn.
			return nil
		}
		if curDigest != newDigest && !isInitialEndpointBootstrap(curCfg, cfgCopy) {
			return &model.ConfigConflictError{
				NodeID:         e.nodeID,
				Version:        cfgCopy.Version,
				ExistingDigest: curDigest,
				IncomingDigest: newDigest,
			}
		}
	}

	transition, err := e.loadScopeTransition(ctx, curCfg, cfgCopy, newDigest)
	if err != nil {
		return err
	}
	// Persist pending cluster_config BEFORE installing capture rules or switching in-memory routing (fail-closed!).
	// Guarantees a node never reports a config version active in memory that would silently revert on restart,
	// and allows crash-recovery to finish activating a persisted version cleanly.
	raw, marshalErr := json.Marshal(cfgCopy)
	if marshalErr != nil {
		return fmt.Errorf("marshal cluster_config v%d on %s: %w", cfgCopy.Version, e.nodeID, marshalErr)
	}
	if saveErr := e.db.SaveConfig(ctx, "cluster_config", cfgCopy.Version, raw); saveErr != nil {
		return fmt.Errorf("persist cluster_config v%d on %s: %w", cfgCopy.Version, e.nodeID, saveErr)
	}
	e.captureMu.Lock()
	defer e.captureMu.Unlock()
	e.persistedCfgVersion.Store(cfgCopy.Version)

	if err := e.capture.Configure(ctx, e.db, concreteRules); err != nil {
		return fmt.Errorf("reconfigure capture plugin on %s: %w", e.nodeID, err)
	}
	e.syncBinlogMarkerMode()
	if err := e.queueScopeTransition(ctx, transition, cfgCopy, concreteRules); err != nil {
		return fmt.Errorf("queue scope transition for v%d: %w", cfgCopy.Version, err)
	}
	activatedAt, err := e.persistConfigActivation(ctx, cfgCopy, newDigest)
	if err != nil {
		return err
	}

	lookupTbls := make(map[string]bool)
	for _, r := range ruleMap {
		if r != nil && r.Enabled && r.EffectiveOwnerMode() == rules.OwnerModeLookup && r.OwnerLookup != nil && r.OwnerLookup.Table != "" {
			lookupTbls[r.OwnerLookup.Table] = true
		}
	}
	for _, r := range wildcards {
		if r != nil && r.Enabled && r.EffectiveOwnerMode() == rules.OwnerModeLookup && r.OwnerLookup != nil && r.OwnerLookup.Table != "" {
			lookupTbls[r.OwnerLookup.Table] = true
		}
	}

	// Re-check monotonic version under lock to eliminate TOCTOU race between concurrent HotReloadConfig calls.
	e.cfgMu.Lock()
	if e.cfg != nil && e.cfg.Version > 0 && cfgCopy.Version > 0 && cfgCopy.Version < e.cfg.Version {
		curV := e.cfg.Version
		e.cfgMu.Unlock()
		return fmt.Errorf("rejected stale config version v%d (current active version is v%d)", cfgCopy.Version, curV)
	}
	e.cfg = cfgCopy
	e.ruleByTable = ruleMap
	e.wildcardRules = wildcards
	e.lookupTables = lookupTbls
	e.graphOutEdgeRules = nil
	e.graphInEdgeRules = nil
	e.graphSyncDigest = ""
	e.configDigest = newDigest
	e.configActivatedAt = activatedAt
	e.cfgMu.Unlock()
	if len(ruleMap) > 0 || len(wildcards) > 0 {
		e.rawCapturePausedNoRules.Store(false)
	} else if e.capture != nil && e.capture.Mode() == topology.CaptureTriggerOutbox {
		e.rawCapturePausedNoRules.Store(true)
	}
	e.ClearOwnerLookupCache("")

	e.schemaMu.Lock()
	e.skippedNoPK = skippedNoPK
	e.autoIncWarnTables = autoIncWarn
	e.schemaMu.Unlock()
	e.seedKnownSchemas(ctx, concreteRules)

	e.InvalidateSchemaCache()
	e.openHistoryGaps.Store(int64(storage.CountOpenHistoryGaps(ctx, e.db)))
	return nil
}

// ConfigActivationMeta returns the active config canonical digest and activation timestamp.
func (e *NodeEngine) ConfigActivationMeta() (digest string, activatedAt time.Time) {
	e.cfgMu.RLock()
	digest = e.configDigest
	activatedAt = e.configActivatedAt
	e.cfgMu.RUnlock()
	return digest, activatedAt
}

// isInitialEndpointBootstrap reports whether next differs from cur SOLELY by populating
// previously empty Endpoint strings on nodes during local startup bootstrap.
func isInitialEndpointBootstrap(cur, next *model.ClusterConfig) bool {
	if cur == nil || next == nil || cur.Topology == nil || next.Topology == nil {
		return false
	}
	if len(cur.Topology.Nodes) != len(next.Topology.Nodes) {
		return false
	}
	hadEmpty := false
	nextMasked := &model.ClusterConfig{
		Version:  next.Version,
		Topology: next.Topology.Clone(),
		Rules:    next.Rules,
	}
	for id, cn := range cur.Topology.Nodes {
		nn, ok := nextMasked.Topology.Nodes[id]
		if !ok || cn == nil || nn == nil {
			return false
		}
		if cn.Endpoint == "" && nn.Endpoint != "" {
			nn.Endpoint = ""
			hadEmpty = true
		}
	}
	if !hadEmpty {
		return false
	}
	return model.ComputeConfigDigest(cur) == model.ComputeConfigDigest(nextMasked)
}

// HistoryGaps returns all durable history gap records stored on this node (stamping local NodeID if unset).
func (e *NodeEngine) HistoryGaps(ctx context.Context) ([]model.HistoryGapRecord, error) {
	gaps, err := storage.LoadHistoryGaps(ctx, e.db)
	if err != nil {
		return nil, err
	}
	open := 0
	for i := range gaps {
		if gaps[i].NodeID == "" {
			gaps[i].NodeID = e.nodeID
		}
		if gaps[i].Status == model.GapStatusOpen {
			open++
		}
	}
	e.openHistoryGaps.Store(int64(open))
	return gaps, nil
}

// RecordHistoryGap durably persists an OPEN history gap record on this node and updates the O(1) gauge.
func (e *NodeEngine) RecordHistoryGap(ctx context.Context, rec model.HistoryGapRecord) error {
	if rec.NodeID == "" {
		rec.NodeID = e.nodeID
	}
	if err := storage.RecordHistoryGap(ctx, e.db, rec); err != nil {
		return err
	}
	e.openHistoryGaps.Store(int64(storage.CountOpenHistoryGaps(ctx, e.db)))
	return nil
}

// ResolveHistoryGap marks gapID as RESOLVED on this node and updates the O(1) gauge.
func (e *NodeEngine) ResolveHistoryGap(ctx context.Context, gapID string) (bool, error) {
	return e.ResolveHistoryGapWithNote(ctx, gapID, "", nil)
}

// ResolveHistoryGapWithNote marks gapID as RESOLVED with an audit note and history completeness conclusion.
func (e *NodeEngine) ResolveHistoryGapWithNote(ctx context.Context, gapID, note string, historyComplete *bool, expectedRevision ...*int64) (bool, error) {
	ok, err := storage.ResolveHistoryGapWithNote(ctx, e.db, gapID, note, historyComplete, expectedRevision...)
	if err != nil {
		return false, err
	}
	e.openHistoryGaps.Store(int64(storage.CountOpenHistoryGaps(ctx, e.db)))
	return ok, nil
}

func hasRepairCondition(evt model.SyncEvent) bool {
	return (evt.Op == model.OpRepairUpsert || evt.Op == model.OpRevokeDelete) &&
		(evt.ExpectedAbsent || evt.ExpectedTargetHash != "")
}

func checkRepairCASCondition(rule *rules.SyncRule, evt model.SyncEvent, liveRow map[string]any, colTypes map[string]storage.LogicalType) bool {
	if evt.ExpectedAbsent {
		return liveRow == nil
	}
	if evt.ExpectedTargetHash != "" {
		if liveRow == nil {
			return false
		}
		var projected map[string]any
		if evt.EdgeID != "" {
			ref := evt.AfterData
			if evt.Op == model.OpRevokeDelete && len(evt.BeforeData) > 0 {
				ref = evt.BeforeData
			}
			if len(ref) > 0 {
				projected = make(map[string]any, len(ref))
				for k := range ref {
					if v, ok := liveRow[k]; ok {
						projected[k] = v
					}
				}
			}
		}
		if projected == nil {
			projected = rule.ProjectColumns(liveRow)
		}
		actual := reconcile.HashProjectedRowVersioned(projected, evt.ExpectedHashVersion, colTypes)
		return actual == evt.ExpectedTargetHash
	}
	return true
}

// PersistedConfigVersion returns the highest cluster_config version durably persisted to this node's sidecar store.
func (e *NodeEngine) PersistedConfigVersion() int64 {
	if v := e.persistedCfgVersion.Load(); v > 0 {
		return v
	}
	if cfg := e.Config(); cfg != nil {
		return cfg.Version
	}
	return 0
}

// ErrLocalCaptureBacklog indicates that the caller's drain budget was exhausted.
var ErrLocalCaptureBacklog = errors.New("local CDC backlog has not drained")

// DrainLocalChanges bounds the work while reporting whether capture reached its tail.
func (e *NodeEngine) DrainLocalChanges(ctx context.Context, batchSize, maxBatches int) (int, error) {
	if batchSize <= 0 {
		batchSize = 500
	}
	if maxBatches <= 0 {
		maxBatches = 20
	}
	total := 0
	for i := 0; i < maxBatches; i++ {
		n, caughtUp, err := e.captureLocalChanges(ctx, batchSize)
		total += n
		if err != nil {
			return total, err
		}
		if caughtUp {
			return total, nil
		}
	}
	return total, ErrLocalCaptureBacklog
}

func (e *NodeEngine) hasDeterministicCaptureID(rc model.RawChange) bool {
	return rc.SourceEventKey != "" || (e.capture.Mode() == topology.CaptureTriggerOutbox && rc.RawID > 0)
}

func (e *NodeEngine) captureEventID(rc model.RawChange, suffix string) string {
	if rc.GTIDEventKey {
		digest := sha256.Sum256(fmt.Appendf(nil, "%q:%q:%q:%q", e.nodeID, e.nodeEpoch, rc.SourceEventKey, suffix))
		return fmt.Sprintf("cap-gtid-%x", digest)
	}
	// For streaming/polling plugins providing a deterministic SourceEventKey (e.g. mysql_binlog
	// "<binlog_file>:<log_pos>:<row_idx>" or watermark_poll "wm:<hash>"), build a crash-replay-idempotent EventID
	// so restarts between Outbox commit and checkpoint Ack NEVER emit duplicate downstream changes!
	if rc.SourceEventKey != "" {
		prefix := "cap-binlog"
		if e.capture.Mode() == topology.CaptureWatermarkPoll {
			prefix = "cap-wm"
		}
		if suffix != "" {
			return fmt.Sprintf("%s-%s-%s-%s-%s", prefix, e.nodeID, e.nodeEpoch, rc.SourceEventKey, suffix)
		}
		return fmt.Sprintf("%s-%s-%s-%s", prefix, e.nodeID, e.nodeEpoch, rc.SourceEventKey)
	}
	// For trigger_outbox, (nodeEpoch, raw_id) uniquely identifies a durable local capture row:
	// - Same DB crash-restart rescan -> identical EventID -> strictly duplicate-free & zero phantom conflicts.
	// - Rebuilt/fresh DB on same nodeID -> brand-new nodeEpoch -> zero collision with historical _sync_applied_events!
	if e.capture.Mode() == topology.CaptureTriggerOutbox && rc.RawID > 0 {
		if suffix != "" {
			return fmt.Sprintf("cap-%s-%s-%d-%s", e.nodeID, e.nodeEpoch, rc.RawID, suffix)
		}
		return fmt.Sprintf("cap-%s-%s-%d", e.nodeID, e.nodeEpoch, rc.RawID)
	}
	return uuid.NewString()
}

// CaptureLocalChanges polls local raw CDC records, enriches them with HLC, diffed columns,
// routing metadata, ownership-migration / filter-exit revocations, and appends them to _sync_outbox.
// Serialized by captureMu with linearizable epoch coalescing so concurrent pull/push polls collapse
// without ever skipping writes that happened-before the caller entered CaptureLocalChanges.
func (e *NodeEngine) CaptureLocalChanges(ctx context.Context, limit int) (int, error) {
	emitted, _, err := e.captureLocalChanges(ctx, limit)
	return emitted, err
}

func (e *NodeEngine) captureLocalChanges(ctx context.Context, limit int) (emitted int, caughtUp bool, err error) {
	if limit <= 0 {
		limit = 500
	}
	myReqGen := e.captureReqGen.Add(1)

	e.captureMu.Lock()
	defer e.captureMu.Unlock()
	writeStart := e.sidecarWrite.Load()
	defer func() { e.observeSidecarWrite(writeStart, emitted > 0, err) }()

	if e.captureDoneGen.Load() >= myReqGen {
		return 0, true, nil
	}
	startGen := e.captureReqGen.Load()
	cfg := e.Config()
	if cfg == nil || (cfg.Topology == nil && !cfg.IsGraphMode()) {
		return 0, true, nil
	}
	if pending := e.persistedCfgVersion.Load(); pending > cfg.Version {
		return 0, false, &model.ConfigStaleError{NodeID: e.nodeID, LocalVersion: cfg.Version, RequiredVersion: pending}
	}
	// Release zero-loss guard: never drain & delete _sync_raw_capture when a trigger_outbox node
	// currently has zero configured rules (e.g. a rules:[] node booting before config push or after
	// sidecar reset), preserving trigger-captured writes until rules are delivered.
	if e.capture != nil && e.capture.Mode() == topology.CaptureTriggerOutbox && e.hasNoConfiguredRules() {
		e.rawCapturePausedNoRules.Store(true)
		e.logThrottledWarn("no-rules-pause", 30*time.Second,
			"[TreeSync CDC] WARN: node=%s has no configured sync rules; pausing _sync_raw_capture draining to preserve trigger-captured writes until cluster rules arrive",
			e.nodeID)
		e.captureDoneGen.Store(startGen)
		return 0, true, nil
	}
	e.rawCapturePausedNoRules.Store(false)

	if capture, ok := e.capture.(*cdc.MySQLBinlogCapture); ok {
		ctx = capture.SourceWriteContext(ctx)
	}
	rawChanges, scanErr := e.capture.Poll(ctx, e.db, limit)
	var partialScan *cdc.WatermarkScanError
	if scanErr != nil && (len(rawChanges) == 0 || !errors.As(scanErr, &partialScan)) {
		return 0, false, scanErr
	}
	if len(rawChanges) == 0 {
		e.captureDoneGen.Store(startGen)
		return 0, true, nil
	}

	// Normalize composite PK encodings from trigger SQL payloads using unambiguous v2 codec
	// whenever any composite PK column contains '|' or the 'ts2:' prefix.
	for i := range rawChanges {
		rule, ok := e.GetRule(rawChanges[i].TableName)
		if !ok || len(rule.PrimaryKeyColumns()) <= 1 {
			continue
		}
		srcRow := rawChanges[i].AfterData
		if srcRow == nil {
			srcRow = rawChanges[i].BeforeData
		}
		if srcRow != nil {
			if normPK := reconcile.ExtractPKValue(srcRow, rule.PrimaryKey); normPK != "" {
				rawChanges[i].PKValue = normPK
			}
		}
	}

	if batchDB, ok := e.db.(storage.BatchCapableAdapter); ok {
		emitted, err = e.captureLocalChangesBatch(ctx, batchDB, cfg, rawChanges)
	} else {
		emitted, err = e.captureLocalChangesLegacy(ctx, cfg, rawChanges)
	}
	caughtUp = scanErr == nil && err == nil && len(rawChanges) < limit
	if caughtUp {
		e.captureDoneGen.Store(startGen)
	}
	return emitted, caughtUp, errors.Join(err, scanErr)
}

func (e *NodeEngine) captureLocalChangesLegacy(ctx context.Context, cfg *model.ClusterConfig, rawChanges []model.RawChange) (int, error) {

	myLevel := e.NodeLevel()
	myPriority := e.NodePriority()

	var maxRawID int64
	emitted := 0
	var unmatchedByTable map[string]int

	// If any local mutation touched a dimension lookup table (e.g. tnl_site), invalidate only affected key(s) immediately.
	for _, rc := range rawChanges {
		if e.isLookupTable(rc.TableName) {
			e.InvalidateOwnerLookupRow(rc.TableName, rc.PKValue, rc.BeforeData, rc.AfterData)
		}
	}

	for _, rc := range rawChanges {
		if rc.RawID > maxRawID {
			maxRawID = rc.RawID
		}
		rule, ok := e.GetRule(rc.TableName)
		if !ok {
			if unmatchedByTable == nil {
				unmatchedByTable = make(map[string]int)
			}
			unmatchedByTable[rc.TableName]++
			continue
		}
		if !rule.Enabled {
			continue
		}

		// Crash-recovery idempotency guard: if this durable raw_id / binlog coordinate was already emitted before a crash,
		// skip re-emitting so row_meta and outbox remain strictly duplicate-free.
		primaryEventID := e.captureEventID(rc, "")
		if e.hasDeterministicCaptureID(rc) {
			if alreadyEmitted, chkErr := e.db.IsEventApplied(ctx, primaryEventID); chkErr == nil && alreadyEmitted {
				continue
			}
		}

		lockKeys := []string{rc.TableName + "\x00" + rc.PKValue}
		var oldPK string
		if rc.Op == model.OpUpdate && rc.BeforeData != nil {
			if cand := reconcile.ExtractPKValue(rc.BeforeData, rule.PrimaryKey); cand != "" && cand != rc.PKValue {
				oldPK = cand
				lockKeys = append(lockKeys, rc.TableName+"\x00"+oldPK)
			}
		}
		unlockRow := e.lockApplyKeys(lockKeys)

		meta, metaErr := e.db.GetRowMeta(ctx, rc.TableName, rc.PKValue)
		if metaErr != nil {
			unlockRow()
			return emitted, metaErr
		}
		var baseHLC hlc.Timestamp
		if meta != nil {
			baseHLC = meta.LastHLC
		}

		var luPrefetch map[string]string
		if rule.EffectiveOwnerMode() == rules.OwnerModeLookup && rule.OwnerLookup != nil {
			var luKeys []string
			if k := rule.ExtractOwnerKey(rc.BeforeData); k != "" {
				luKeys = append(luKeys, k)
			}
			if k := rule.ExtractOwnerKey(rc.AfterData); k != "" {
				luKeys = append(luKeys, k)
			}
			var luErr error
			luPrefetch, luErr = e.lookupOwnerCodesBatchErr(ctx, rule.OwnerLookup, luKeys)
			if luErr != nil {
				unlockRow()
				return emitted, luErr
			}
		}

		beforeMatched := rc.BeforeData != nil && rule.MatchesRow(rc.BeforeData)
		afterMatched := rc.AfterData != nil && rule.MatchesRow(rc.AfterData)

		// Case 0: Primary Key column(s) were UPDATEd (OLD.pk != NEW.pk) -> emit OpDelete(oldPK) + OpInsert(newPK)
		if oldPK != "" {
			oldMeta, oldMetaErr := e.db.GetRowMeta(ctx, rc.TableName, oldPK)
			if oldMetaErr != nil {
				unlockRow()
				return emitted, oldMetaErr
			}
			var oldBaseHLC hlc.Timestamp
			if oldMeta != nil {
				oldBaseHLC = oldMeta.LastHLC
			}
			oldOwner, newOwner := e.resolveCaptureOwners(ctx, rule, rc, oldMeta, luPrefetch)
			floor := baseHLC
			if hlc.Compare(oldBaseHLC, floor) > 0 {
				floor = oldBaseHLC
			}
			ts := e.Clock().NowAfter(floor)
			if beforeMatched {
				delID := e.captureEventID(rc, "pkdel")
				delAlready := false
				if e.hasDeterministicCaptureID(rc) {
					var chkErr error
					delAlready, chkErr = e.db.IsEventApplied(ctx, delID)
					if chkErr != nil {
						unlockRow()
						return emitted, chkErr
					}
				}
				if !delAlready {
					delEvt := model.SyncEvent{
						EventID:        delID,
						TableName:      rc.TableName,
						Op:             model.OpDelete,
						PKColumn:       rule.PrimaryKey,
						PKValue:        oldPK,
						OwnerNodeID:    oldOwner,
						OriginNodeID:   e.nodeID,
						OriginLevel:    myLevel,
						OriginPriority: myPriority,
						Hops:           []string{e.nodeID},
						HLC:            ts,
						BaseHLC:        oldBaseHLC,
						BeforeData:     rule.ProjectColumns(rc.BeforeData),
						ConfigVersion:  cfg.Version,
						CreatedAt:      time.Now(),
					}
					if err := e.emitLocalEvent(ctx, &delEvt, oldMeta, nil); err != nil {
						unlockRow()
						return emitted, err
					}
					emitted++
					ts = e.Clock().Now()
				}
			}
			if afterMatched {
				projAfter := rule.ProjectColumns(rc.AfterData)
				insEvt := model.SyncEvent{
					EventID:        primaryEventID,
					TableName:      rc.TableName,
					Op:             model.OpInsert,
					PKColumn:       rule.PrimaryKey,
					PKValue:        rc.PKValue,
					OwnerNodeID:    newOwner,
					OldOwnerNodeID: oldOwner,
					OriginNodeID:   e.nodeID,
					OriginLevel:    myLevel,
					OriginPriority: myPriority,
					Hops:           []string{e.nodeID},
					HLC:            ts,
					BaseHLC:        baseHLC,
					AfterData:      projAfter,
					ChangedCols:    allKeys(projAfter),
					ConfigVersion:  cfg.Version,
					CreatedAt:      time.Now(),
				}
				if err := e.emitLocalEvent(ctx, &insEvt, meta, projAfter); err != nil {
					unlockRow()
					return emitted, err
				}
				emitted++
			}
			unlockRow()
			continue
		}

		oldOwner, newOwner := e.resolveCaptureOwners(ctx, rule, rc, meta, luPrefetch)

		ts := e.Clock().NowAfter(baseHLC)

		// Case 1: DELETE
		if rc.Op == model.OpDelete {
			if !beforeMatched {
				unlockRow()
				continue
			}
			evt := model.SyncEvent{
				EventID:        primaryEventID,
				TableName:      rc.TableName,
				Op:             model.OpDelete,
				PKColumn:       rule.PrimaryKey,
				PKValue:        rc.PKValue,
				OwnerNodeID:    oldOwner,
				OriginNodeID:   e.nodeID,
				OriginLevel:    myLevel,
				OriginPriority: myPriority,
				Hops:           []string{e.nodeID},
				HLC:            ts,
				BaseHLC:        baseHLC,
				BeforeData:     rule.ProjectColumns(rc.BeforeData),
				ConfigVersion:  cfg.Version,
				CreatedAt:      time.Now(),
			}
			if err := e.emitLocalEvent(ctx, &evt, meta, nil); err != nil {
				unlockRow()
				return emitted, err
			}
			emitted++
			unlockRow()
			continue
		}

		// Case 2: UPDATE that caused a previously synced row to EXIT the row filter -> send REVOKE_DELETE!
		if rc.Op == model.OpUpdate && beforeMatched && !afterMatched {
			oldScope := rule.EffectiveTargetScope(cfg.Topology, oldOwner, e.nodeID)
			var revokeTargets []string
			for nid := range oldScope {
				if nid != e.nodeID {
					revokeTargets = append(revokeTargets, nid)
				}
			}
			sort.Strings(revokeTargets)
			if len(revokeTargets) > 0 {
				evt := model.SyncEvent{
					EventID:        primaryEventID,
					TableName:      rc.TableName,
					Op:             model.OpRevokeDelete,
					PKColumn:       rule.PrimaryKey,
					PKValue:        rc.PKValue,
					OwnerNodeID:    oldOwner,
					TargetNodes:    revokeTargets,
					OriginNodeID:   e.nodeID,
					OriginLevel:    myLevel,
					OriginPriority: myPriority,
					Hops:           []string{e.nodeID},
					HLC:            ts,
					BaseHLC:        baseHLC,
					BeforeData:     rule.ProjectColumns(rc.BeforeData),
					ConfigVersion:  cfg.Version,
					CreatedAt:      time.Now(),
				}
				if err := e.emitLocalEvent(ctx, &evt, meta, nil); err != nil {
					unlockRow()
					return emitted, err
				}
				emitted++
			}
			unlockRow()
			continue
		}

		// Row does not match rule filters -> skip syncing
		if !afterMatched {
			unlockRow()
			continue
		}

		projBefore := rule.ProjectColumns(rc.BeforeData)
		projAfter := rule.ProjectColumns(rc.AfterData)
		changedCols := diffColumns(projBefore, projAfter)

		// If UPDATE only touched excluded columns (and didn't newly enter filter), skip no-op sync
		if rc.Op == model.OpUpdate && beforeMatched && len(changedCols) == 0 {
			unlockRow()
			continue
		}
		projAfter = e.mergeLiveUntouchedColumns(ctx, rule, rc, meta, projAfter, changedCols)

		// Case 3: Ownership migration (owner_column changed between nodes, including clearing to NULL/empty!)
		if rc.Op == model.OpUpdate && rule.ScopeType == rules.ScopeSubtreeRouted && oldOwner != "" && oldOwner != newOwner {
			mig := rule.ComputeOwnershipMigration(cfg.Topology, oldOwner, newOwner)
			var revokeTargets []string
			for nid := range mig.RevokeNodes {
				if nid != e.nodeID {
					revokeTargets = append(revokeTargets, nid)
				}
			}
			sort.Strings(revokeTargets)
			if len(revokeTargets) > 0 {
				revokeEvt := model.SyncEvent{
					EventID:        e.captureEventID(rc, "revoke"),
					TableName:      rc.TableName,
					Op:             model.OpRevokeDelete,
					PKColumn:       rule.PrimaryKey,
					PKValue:        rc.PKValue,
					OwnerNodeID:    newOwner,
					OldOwnerNodeID: oldOwner,
					TargetNodes:    revokeTargets,
					OriginNodeID:   e.nodeID,
					OriginLevel:    myLevel,
					OriginPriority: myPriority,
					Hops:           []string{e.nodeID},
					HLC:            ts,
					BaseHLC:        baseHLC,
					BeforeData:     projBefore,
					ConfigVersion:  cfg.Version,
					CreatedAt:      time.Now(),
				}
				proceedRev, err := e.runBeforeEmit(ctx, &revokeEvt)
				if err != nil {
					unlockRow()
					return emitted, err
				}
				if proceedRev {
					if err := e.withOutboxWrite(func() error {
						if _, aErr := e.db.AppendOutbox(ctx, &revokeEvt); aErr != nil {
							return aErr
						}
						e.outboxRing.Push(revokeEvt)
						return nil
					}); err != nil {
						unlockRow()
						return emitted, err
					}
					e.fireOutboxHook(revokeEvt)
					emitted++
					ts = e.Clock().Now()
				}
			}
		}

		// Standard INSERT or UPDATE event
		op := rc.Op
		if rc.Op == model.OpUpdate && len(rule.RowFilters) > 0 && !beforeMatched {
			// Row freshly entered the filter predicate -> send as INSERT/UPSERT with all columns
			op = model.OpInsert
			changedCols = allKeys(projAfter)
		}

		evt := model.SyncEvent{
			EventID:        primaryEventID,
			TableName:      rc.TableName,
			Op:             op,
			PKColumn:       rule.PrimaryKey,
			PKValue:        rc.PKValue,
			OwnerNodeID:    newOwner,
			OldOwnerNodeID: oldOwner,
			OriginNodeID:   e.nodeID,
			OriginLevel:    myLevel,
			OriginPriority: myPriority,
			Hops:           []string{e.nodeID},
			HLC:            ts,
			BaseHLC:        baseHLC,
			BeforeData:     projBefore,
			AfterData:      projAfter,
			ChangedCols:    changedCols,
			ConfigVersion:  cfg.Version,
			CreatedAt:      time.Now(),
		}
		if err := e.emitLocalEvent(ctx, &evt, meta, projAfter); err != nil {
			unlockRow()
			return emitted, err
		}
		emitted++
		unlockRow()
	}

	if maxRawID > 0 {
		if err := e.capture.Ack(ctx, e.db, maxRawID); err != nil {
			return emitted, err
		}
	}
	e.recordUnmatchedRawDiscarded(unmatchedByTable)
	return emitted, nil
}

// mergeLiveUntouchedColumns prevents a delayed local UPDATE capture (e.g. async MySQL binlog
// or queued trigger capture drained AFTER a concurrent remote FIELD_MERGE updated untouched
// columns on this row) from emitting stale pre-merge values in untouched columns of AfterData.
// Downstream row-level edges (SOURCE_WINS / HLC_LWW fan-out) would otherwise revert untouched
// columns back to pre-merge values. Zero extra DB reads on normal single-writer traffic.
func (e *NodeEngine) mergeLiveUntouchedColumns(ctx context.Context, rule *rules.SyncRule, rc model.RawChange, meta *conflict.RowMeta, projAfter map[string]any, changedCols []string) map[string]any {
	if rc.Op != model.OpUpdate || meta == nil || meta.LastHLC.IsZero() || meta.LastOriginNode == "" || meta.LastOriginNode == e.nodeID || len(changedCols) == 0 || len(projAfter) == 0 {
		return projAfter
	}
	liveRow, err := e.db.GetRowByPK(ctx, rc.TableName, rule.PrimaryKey, rc.PKValue)
	if err != nil || len(liveRow) == 0 {
		return projAfter
	}
	projLive := rule.ProjectColumns(liveRow)
	if len(projLive) == 0 {
		return projAfter
	}
	touched := make(map[string]bool, len(changedCols))
	for _, c := range changedCols {
		touched[c] = true
	}
	merged := make(map[string]any, len(projAfter))
	for k, v := range projAfter {
		if !touched[k] {
			if liveVal, ok := projLive[k]; ok {
				merged[k] = liveVal
				continue
			}
		}
		merged[k] = v
	}
	return merged
}

func (e *NodeEngine) emitLocalEvent(ctx context.Context, evt *model.SyncEvent, prevMeta *conflict.RowMeta, afterData map[string]any) error {
	proceed, err := e.runBeforeEmit(ctx, evt)
	if err != nil {
		return err
	}
	if !proceed {
		return nil
	}
	rule, _ := e.GetRule(evt.TableName)
	newMeta := buildLocalRowMetaForRule(e.nodeID, rule, evt, prevMeta, afterData)
	if err := e.db.UpsertRowMeta(ctx, newMeta); err != nil {
		return err
	}
	if err := e.withOutboxWrite(func() error {
		if _, aErr := e.db.AppendOutbox(ctx, evt); aErr != nil {
			return aErr
		}
		e.outboxRing.Push(*evt)
		return nil
	}); err != nil {
		return err
	}
	// Also record in applied_events so a bounced event from failover bypass (or crash recovery re-scan)
	// can never re-apply or re-emit on its own origin!
	if err := e.db.MarkEventApplied(ctx, *evt, "ORIGIN"); err != nil {
		return err
	}
	e.appliedCountDelta.Add(1)
	e.fireOutboxHook(*evt)
	return nil
}

func (e *NodeEngine) fireOutboxHook(evt model.SyncEvent) {
	e.cfgMu.RLock()
	fn := e.onOutboxHook
	e.cfgMu.RUnlock()
	if fn != nil {
		fn(evt)
	}
}

// ComputeEventTargetScope resolves the target replica set for an event.
func (e *NodeEngine) ComputeEventTargetScope(evt model.SyncEvent) map[string]bool {
	cfg := e.Config()
	if cfg == nil || cfg.Topology == nil {
		return nil
	}
	if len(evt.TargetNodes) > 0 {
		m := make(map[string]bool, len(evt.TargetNodes))
		for _, id := range evt.TargetNodes {
			m[id] = true
		}
		return m
	}
	if evt.Op == model.OpDDL {
		// Schema DDL broadcasts to every node in the tree so all tiers evolve tables consistently.
		all := make(map[string]bool, len(cfg.Topology.Nodes))
		for id := range cfg.Topology.Nodes {
			all[id] = true
		}
		return all
	}
	rule, ok := e.GetRule(evt.TableName)
	if !ok || !rule.Enabled {
		return nil
	}
	return rule.EffectiveTargetScope(cfg.Topology, evt.OwnerNodeID, evt.OriginNodeID)
}

// PullForPeer scans local outbox after afterSeq and returns ONLY events routed to peerNodeID
// according to the N-level loop-free tree routing theorem.
func (e *NodeEngine) PullForPeer(ctx context.Context, peerNodeID string, afterSeq int64, limit int) (*model.PullResponse, error) {
	// Ensure latest local writes are captured before serving peer
	if _, err := e.CaptureLocalChanges(ctx, 500); err != nil && e.CaptureMode() == topology.CaptureMySQLBinlog {
		return nil, err
	}
	return e.readOutboxForPeer(ctx, peerNodeID, afterSeq, limit)
}

// ReadPushBatch drains committed trigger events ahead of polling for more local writes.
// Native Binlog retains its source validation before serving any batch.
func (e *NodeEngine) ReadPushBatch(ctx context.Context, peerNodeID string, afterSeq int64, limit int) (*model.PullResponse, error) {
	cfg := e.Config()
	if e.CaptureMode() == topology.CaptureTriggerOutbox && cfg != nil && e.PersistedConfigVersion() <= cfg.Version {
		batch, err := e.readOutboxForPeer(ctx, peerNodeID, afterSeq, limit)
		if err != nil {
			return batch, err
		}
		if (batch.CursorReset || batch.LastSeqID != afterSeq) && e.Config() == cfg && e.PersistedConfigVersion() <= cfg.Version {
			return batch, nil
		}
	}
	return e.PullForPeer(ctx, peerNodeID, afterSeq, limit)
}

func (e *NodeEngine) readOutboxForPeer(ctx context.Context, peerNodeID string, afterSeq int64, limit int) (*model.PullResponse, error) {
	if limit <= 0 {
		limit = 200
	}
	cfg := e.Config()
	if cfg == nil || cfg.Topology == nil {
		return &model.PullResponse{FromNodeID: e.nodeID, NodeEpoch: e.nodeEpoch, LastSeqID: afterSeq}, nil
	}

	// Take a pre-read outbox writer snapshot BEFORE querying MaxOutboxSeq/FetchOutboxAfter so
	// writers that commit between FetchOutboxAfter and the post-read snapshot are NEVER missed!
	genBeforeMax, waitersBeforeMax := e.outboxWriters.Snapshot()
	maxSeq, maxErr := e.db.MaxOutboxSeq(ctx)
	effectiveAfterSeq := afterSeq
	cursorReset := false
	// If the caller's cursor is strictly ahead of our highest outbox seq_id (with non-empty outbox),
	// our outbox was reset/rebuilt/restored to an older backup. Auto-rewind to 0 so no events are skipped;
	// downstream Exactly-Once idempotency (_sync_applied_events) safely filters any already-applied events.
	if maxErr == nil && afterSeq > 0 && maxSeq > 0 && afterSeq > maxSeq {
		log.Printf("[TreeSync] Detected stale cursor for peer %q on %s (after_seq=%d > local max_outbox_seq=%d, epoch=%s); auto-rewinding to 0",
			peerNodeID, e.nodeID, afterSeq, maxSeq, e.nodeEpoch)
		effectiveAfterSeq = 0
		cursorReset = true
		e.outboxRing.Reset()
	}

	// Zero-scan idle short-circuit: if cursor already sits at maxSeq and zero writers were active or
	// completed during the check, no newer committed outbox row can exist.
	if maxErr == nil && !cursorReset && effectiveAfterSeq == maxSeq && len(waitersBeforeMax) == 0 {
		genAfterMax, waitersAfterMax := e.outboxWriters.Snapshot()
		if len(waitersAfterMax) == 0 && genAfterMax == genBeforeMax {
			return &model.PullResponse{
				FromNodeID:   e.nodeID,
				NodeEpoch:    e.nodeEpoch,
				LastSeqID:    effectiveAfterSeq,
				MaxOutboxSeq: maxSeq,
			}, nil
		}
	}

	var (
		rawEvents []model.SyncEvent
		err       error
		ringHit   bool
	)
	genBefore, waitersBefore := e.outboxWriters.Snapshot()
	// Detect outbox truncation/restore even when afterSeq <= maxSeq (e.g. afterSeq=0 after TRUNCATE reset seq_id):
	// if ring.MaxSeq() > maxSeq with zero overlapping writers, invalidate the stale ring before serving!
	if maxErr == nil && len(waitersBefore) == 0 && e.outboxRing.MaxSeq() > maxSeq {
		genCheck, wCheck := e.outboxWriters.Snapshot()
		if len(wCheck) == 0 && genCheck == genBefore {
			e.outboxRing.Reset()
		}
	}
	// Hot Outbox Ring fast-path: serve contiguous recent windows directly from RAM with ZERO DB scans
	// and ZERO JSON unmarshaling whenever no concurrent outbox writer overlaps this read!
	if maxErr == nil && !cursorReset && len(waitersBefore) == 0 && maxSeq > effectiveAfterSeq {
		if cached, ok := e.outboxRing.FetchContiguous(effectiveAfterSeq, limit, maxSeq); ok {
			genAfterRing, waitersAfterRing := e.outboxWriters.Snapshot()
			if len(waitersAfterRing) == 0 && genAfterRing == genBefore {
				rawEvents = cached
				ringHit = true
			}
		}
	}
	if !ringHit {
		rawEvents, err = e.db.FetchOutboxAfter(ctx, effectiveAfterSeq, limit)
		if err != nil {
			return nil, err
		}
		genAfter, waitersAfter := e.outboxWriters.Snapshot()

		// MVCC AUTO_INCREMENT gap-free guard: if ANY concurrent outbox writer was active before/after
		// FetchOutboxAfter OR committed during the scan (genAfter != genBefore), wait for all overlapping
		// writers and re-read the closed window (effectiveAfterSeq, maxSeenSeq] so no lower uncommitted
		// seq_id can EVER be skipped! Re-read errors are strictly propagated (never falling back to gapped rows).
		if len(rawEvents) > 0 && (len(waitersBefore) > 0 || len(waitersAfter) > 0 || genAfter != genBefore) {
			maxSeenSeq := rawEvents[len(rawEvents)-1].SeqID
			seenWaiter := make(map[chan struct{}]struct{}, len(waitersBefore)+len(waitersAfter))
			for _, list := range [][]chan struct{}{waitersBefore, waitersAfter} {
				for _, ch := range list {
					if _, dup := seenWaiter[ch]; dup {
						continue
					}
					seenWaiter[ch] = struct{}{}
					select {
					case <-ch:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
			}
			if rangeDB, ok := e.db.(storage.OutboxRangeAdapter); ok {
				reRead, rErr := rangeDB.FetchOutboxRange(ctx, effectiveAfterSeq, maxSeenSeq)
				if rErr != nil {
					return nil, fmt.Errorf("mvcc gap-free outbox re-read (%d, %d]: %w", effectiveAfterSeq, maxSeenSeq, rErr)
				}
				if len(reRead) > limit {
					reRead = reRead[:limit]
				}
				rawEvents = reRead
			}
		}
	}
	lastSeq := effectiveAfterSeq
	filtered := make([]model.SyncEvent, 0, len(rawEvents))
	stoppedEarly := false
	for _, evt := range rawEvents {
		// A pending configuration can queue migration events before activation.
		if evt.ConfigVersion > cfg.Version {
			stoppedEarly = true
			break
		}
		if evt.SeqID > lastSeq {
			lastSeq = evt.SeqID
		}
		var rule *rules.SyncRule
		if evt.Op != model.OpDDL {
			rule, _ = e.GetRule(evt.TableName)
		}
		effEvt, allowed, oldRevokeTargets := e.reEvaluateEventUnderActiveRule(ctx, cfg, rule, evt)
		if !allowed {
			continue
		}
		if rules.ShouldRouteEventToNeighbor(cfg.Topology, rule, e.nodeID, peerNodeID, effEvt.Op, effEvt.OwnerNodeID, effEvt.OriginNodeID, effEvt.ReceivedFrom, effEvt.TargetNodes, effEvt.Hops) {
			filtered = append(filtered, effEvt)
			continue
		}
		if len(oldRevokeTargets) > 0 {
			revokeEvt := buildCrossVersionScopeRevoke(cfg.Version, e.nodeID, effEvt, oldRevokeTargets)
			if rules.ShouldRouteEventToNeighbor(cfg.Topology, rule, e.nodeID, peerNodeID, revokeEvt.Op, revokeEvt.OwnerNodeID, revokeEvt.OriginNodeID, revokeEvt.ReceivedFrom, revokeEvt.TargetNodes, revokeEvt.Hops) {
				filtered = append(filtered, revokeEvt)
			}
		}
	}

	return &model.PullResponse{
		FromNodeID:   e.nodeID,
		NodeEpoch:    e.nodeEpoch,
		Events:       filtered,
		LastSeqID:    lastSeq,
		MaxOutboxSeq: maxSeq,
		CursorReset:  cursorReset,
		HasMore:      !stoppedEarly && len(rawEvents) >= limit,
	}, nil
}

// ApplyBatch processes a batch of remote SyncEvents from fromNodeID:
//  1. Advances local HLC
//  2. Enforces Exactly-Once idempotency
//  3. Runs conflict detection & pluggable resolution
//  4. Applies atomically with loop-prevention guard (or quarantines poison records into DLQ)
//  5. Enqueues into local outbox with ReceivedFrom=fromNodeID for multi-hop tree relay!
func (e *NodeEngine) ApplyBatch(ctx context.Context, fromNodeID string, events []model.SyncEvent) (resp *model.PushResponse, err error) {
	resp = &model.PushResponse{NodeID: e.nodeID}
	inEdgeID := incomingEdgeFromContext(ctx)
	if inEdgeID == "" && len(events) > 0 {
		inEdgeID = events[0].EdgeID
	}
	if e.openHistoryGaps.Load() > 0 && slices.ContainsFunc(events, func(event model.SyncEvent) bool {
		return event.Op != model.OpRepairUpsert && (event.Op != model.OpRevokeDelete || event.ExpectedTargetHash == "")
	}) {
		if err := e.CheckIncomingOutboxForEdge(ctx, fromNodeID, inEdgeID); err != nil {
			return resp, err
		}
	}
	// Drain pending local CDC writes BEFORE applying remote events ONLY when at least one incoming event
	cfg := e.Config()
	if cfg == nil || (cfg.Topology == nil && !cfg.IsGraphMode()) {
		return resp, errors.New("node engine has no active config")
	}

	// Version-gated receipt BEFORE DrainLocalChanges so local capture backlog never masks ConfigStaleError
	// (which lets senders push the newer config automatically instead of tripping the peer circuit breaker!).
	if cfg.Version > 0 {
		for _, evt := range events {
			if evt.ConfigVersion > cfg.Version {
				return resp, &model.ConfigStaleError{
					NodeID:          e.nodeID,
					LocalVersion:    cfg.Version,
					RequiredVersion: evt.ConfigVersion,
					TableName:       evt.TableName,
				}
			}
		}
	}

	// targets a table that has an active local capture rule (avoids head-of-line blocking pure-sink tables!).
	needLocalDrain := false
	for i := range events {
		if events[i].Op == model.OpDDL {
			needLocalDrain = true
			break
		}
		if r, ok := e.GetRule(events[i].TableName); ok && r != nil && r.Enabled {
			needLocalDrain = true
			break
		}
	}
	if needLocalDrain {
		if _, err := e.DrainLocalChanges(ctx, 500, 100); err != nil {
			return resp, fmt.Errorf("drain local changes before apply: %w", err)
		}
	}
	writeStart := e.sidecarWrite.Load()
	defer func() { e.observeSidecarWrite(writeStart, resp != nil && (resp.Applied > 0 || resp.Relayed > 0), err) }()

	// Re-read cfg after DrainLocalChanges in case a hot reload raced in, and re-verify ConfigStaleError.
	cfg = e.Config()
	if cfg == nil || (cfg.Topology == nil && !cfg.IsGraphMode()) {
		return resp, errors.New("node engine has no active config")
	}
	if cfg.Version > 0 {
		for _, evt := range events {
			if evt.ConfigVersion > cfg.Version {
				return resp, &model.ConfigStaleError{
					NodeID:          e.nodeID,
					LocalVersion:    cfg.Version,
					RequiredVersion: evt.ConfigVersion,
					TableName:       evt.TableName,
				}
			}
		}
	}

	events, err = e.normalizeIncomingKeys(ctx, fromNodeID, events, resp)
	if err != nil {
		return resp, err
	}
	if batchDB, ok := e.db.(storage.BatchCapableAdapter); ok {
		applied, err := e.applyBatchFast(ctx, batchDB, cfg, fromNodeID, events)
		mergePushResponse(resp, applied)
		return resp, err
	}

	clk := e.Clock()
	for _, evt := range events {
		if evt.Op == model.OpDDL {
			if clk.ExceedsMaxDrift(evt.HLC) {
				dlqPayload := evt
				dlqPayload.ReceivedFrom = fromNodeID
				dlqRec := model.DLQRecord{
					DLQID:      e.dlqRecordID(evt.EventID),
					EventID:    evt.EventID,
					TableName:  evt.TableName,
					PKValue:    evt.PKValue,
					Payload:    dlqPayload,
					ErrorMsg:   fmt.Sprintf("rejected runaway future HLC %s on DDL from node %s: exceeds local max clock drift", evt.HLC.String(), evt.OriginNodeID),
					RetryCount: 0,
					Status:     "PENDING",
					CreatedAt:  time.Now(),
				}
				if dlqErr := e.db.SaveDLQ(ctx, dlqRec); dlqErr != nil {
					return resp, fmt.Errorf("persist HLC-drift DDL DLQ record for %s failed: %w", evt.EventID, dlqErr)
				}
				if markErr := e.db.MarkEventApplied(ctx, evt, "DLQ"); markErr != nil {
					return resp, fmt.Errorf("mark HLC-drift DDL DLQ event %s applied failed: %w", evt.EventID, markErr)
				}
				resp.DLQCount++
				continue
			}
			if err := e.applyDDLEvent(ctx, cfg, fromNodeID, evt, resp); err != nil {
				return resp, err
			}
			continue
		}

		// Idempotency fast-path
		applied, err := e.db.IsEventApplied(ctx, evt.EventID)
		if err != nil {
			return resp, err
		}
		if applied {
			resp.SkippedIdemp++
			continue
		}

		if clk.ExceedsMaxDrift(evt.HLC) {
			dlqPayload := evt
			dlqPayload.ReceivedFrom = fromNodeID
			dlqRec := model.DLQRecord{
				DLQID:      e.dlqRecordID(evt.EventID),
				EventID:    evt.EventID,
				TableName:  evt.TableName,
				PKValue:    evt.PKValue,
				Payload:    dlqPayload,
				ErrorMsg:   fmt.Sprintf("rejected runaway future HLC %s from node %s: exceeds local max clock drift", evt.HLC.String(), evt.OriginNodeID),
				RetryCount: 0,
				Status:     "PENDING",
				CreatedAt:  time.Now(),
			}
			if dlqErr := e.db.SaveDLQ(ctx, dlqRec); dlqErr != nil {
				return resp, fmt.Errorf("persist HLC-drift DLQ record for %s failed: %w", evt.EventID, dlqErr)
			}
			if markErr := e.db.MarkEventApplied(ctx, evt, "DLQ"); markErr != nil {
				return resp, fmt.Errorf("mark HLC-drift DLQ event %s applied failed: %w", evt.EventID, markErr)
			}
			resp.DLQCount++
			continue
		}

		clk.Update(evt.HLC)

		// Track recent end-to-end real-time sync lag in a bounded sliding window (ignores >60s catch-up / clock-skew outliers)
		if !evt.CreatedAt.IsZero() {
			e.recordLatencySample(time.Since(evt.CreatedAt).Milliseconds())
		}

		rule, ok := e.resolveApplyRule(ctx, cfg, evt)
		if !ok || !rule.Enabled {
			_ = e.db.MarkEventApplied(ctx, evt, "RULE_DISABLED")
			resp.SkippedIdemp++
			continue
		}
		var crossVersionRelaySource *model.SyncEvent
		if !cfg.IsGraphMode() {
			effEvt, allowed, oldRevokeTargets := e.reEvaluateEventUnderActiveRule(ctx, cfg, rule, evt)
			if !allowed {
				_ = e.db.MarkEventApplied(ctx, evt, "SCOPE_FILTERED")
				resp.SkippedIdemp++
				continue
			}
			evt = effEvt
			if len(oldRevokeTargets) > 0 && containsString(oldRevokeTargets, e.nodeID) {
				origCopy := effEvt
				crossVersionRelaySource = &origCopy
				evt = buildCrossVersionScopeRevoke(cfg.Version, e.nodeID, effEvt, oldRevokeTargets)
				evt.EventID = effEvt.EventID
			}
		}

		proceed, intErr := e.runBeforeApply(ctx, &evt)
		if intErr != nil {
			if storage.IsTransientDBError(intErr) {
				return resp, fmt.Errorf("transient interceptor error on %s: %w", evt.EventID, intErr)
			}
			dlqPayload := evt
			dlqPayload.ReceivedFrom = fromNodeID
			dlqRec := model.DLQRecord{
				DLQID: e.dlqRecordID(evt.EventID), EventID: evt.EventID, TableName: evt.TableName, PKValue: evt.PKValue,
				Payload: dlqPayload, ErrorMsg: intErr.Error(), Status: "PENDING", CreatedAt: time.Now(),
			}
			if dlqErr := e.db.SaveDLQ(ctx, dlqRec); dlqErr != nil {
				return resp, fmt.Errorf("persist DLQ record for %s failed: %w", evt.EventID, dlqErr)
			}
			if markErr := e.db.MarkEventApplied(ctx, evt, "DLQ"); markErr != nil {
				return resp, fmt.Errorf("mark DLQ event %s applied failed: %w", evt.EventID, markErr)
			}
			resp.DLQCount++
			continue
		}
		if !proceed {
			_ = e.db.MarkEventApplied(ctx, evt, "INTERCEPTED")
			resp.SkippedIdemp++
			continue
		}

		shouldApplyHere := true
		if !cfg.IsGraphMode() {
			shouldApplyHere = rules.NodeInEventScope(cfg.Topology, rule, e.nodeID, evt.Op, evt.OwnerNodeID, evt.OriginNodeID, evt.TargetNodes)
		}

		prevQueued := resp.ConflictsQueued
		prevKept := resp.KeptLocal
		var mergedAfter map[string]any
		if evt.OriginNodeID == e.nodeID {
			// Origin-side repair relay seed: this node already holds the winning row state.
			// Skip business DML (zero side effects on excluded columns), mark ORIGIN idempotency,
			// and relay onward to all other relevant branches in targetScope.
			if err := e.db.MarkEventApplied(ctx, evt, "ORIGIN"); err != nil {
				return resp, fmt.Errorf("mark origin relay event %s failed: %w", evt.EventID, err)
			}
		} else if shouldApplyHere {
			prevConcurrent := resp.ConcurrentSkipped
			var applyErr error
			mergedAfter, applyErr = e.applySingleEvent(ctx, rule, evt, resp)
			if applyErr != nil {
				// CRITICAL ZERO-LOSS GUARD:
				// Transient DB/network errors (deadlock, lock timeout, connection drop) MUST NOT be
				// quarantined into DLQ — abort batch and return error so sender retries without advancing checkpoint!
				if storage.IsTransientDBError(applyErr) {
					return resp, fmt.Errorf("transient DB error applying %s (%s/%s): %w", evt.EventID, evt.TableName, evt.PKValue, applyErr)
				}
				// Deterministic business/schema poison record -> persist into DLQ atomically BEFORE marking applied.
				dlqPayload := evt
				dlqPayload.ReceivedFrom = fromNodeID
				dlqRec := model.DLQRecord{
					DLQID:      e.dlqRecordID(evt.EventID),
					EventID:    evt.EventID,
					TableName:  evt.TableName,
					PKValue:    evt.PKValue,
					Payload:    dlqPayload,
					ErrorMsg:   applyErr.Error(),
					RetryCount: 0,
					Status:     "PENDING",
					CreatedAt:  time.Now(),
				}
				if dlqErr := e.db.SaveDLQ(ctx, dlqRec); dlqErr != nil {
					return resp, fmt.Errorf("persist DLQ record for %s failed: %w", evt.EventID, dlqErr)
				}
				if markErr := e.db.MarkEventApplied(ctx, evt, "DLQ"); markErr != nil {
					return resp, fmt.Errorf("mark DLQ event %s applied failed: %w", evt.EventID, markErr)
				}
				resp.DLQCount++
				continue
			}
			if resp.ConcurrentSkipped > prevConcurrent {
				// Repair CAS check rejected due to concurrent business write: do NOT relay stale repair!
				continue
			}
		} else {
			// Intermediate pass-through relay only (e.g., targeted REVOKE_DELETE)
			if err := e.db.MarkEventApplied(ctx, evt, "RELAY_ONLY"); err != nil {
				return resp, fmt.Errorf("mark relay-only event %s failed: %w", evt.EventID, err)
			}
		}

		// Suppress relay for queued manual conflicts or rejected KeepLocal writes in Graph / TARGET_WINS mode.
		suppressRelay := resp.ConflictsQueued > prevQueued ||
			(resp.KeptLocal > prevKept && (cfg.IsGraphMode() || rule.ConflictStrategy == rules.ConflictTargetWins))
		if suppressRelay {
			continue
		}

		// Relay onward through the tree/graph if any OTHER neighbor/edge needs this event.
		// ZERO-LOSS GUARANTEE: never swallow relay outbox append errors; propagate so upstream retries!
		relaySource := evt
		if crossVersionRelaySource != nil {
			relaySource = *crossVersionRelaySource
		} else if mergedAfter != nil {
			relaySource.AfterData = mergedAfter
		}
		inEdgeID := incomingEdgeFromContext(ctx)
		if inEdgeID == "" {
			inEdgeID = relaySource.EdgeID
		}
		needRelay := false
		if cfg.IsGraphMode() {
			needRelay = e.needsRelayForGraph(cfg, inEdgeID, fromNodeID, relaySource)
		} else if cfg.Topology != nil {
			needRelay = e.needsRelayEvent(cfg.Topology, fromNodeID, rule, relaySource)
		}
		if needRelay {
			relayed := relaySource
			relayed.SeqID = 0
			relayed.ReceivedFrom = fromNodeID
			if cfg.IsGraphMode() {
				relayed.SourceEdgeID = inEdgeID
				relayed.EdgeID = ""
			}
			relayed.Hops = append(append([]string(nil), relaySource.Hops...), e.nodeID)
			relayed.ExpectedTargetHash = ""
			relayed.ExpectedAbsent = false
			relayed.ExpectedHashVersion = 0
			if outErr := e.withOutboxWrite(func() error {
				if _, aErr := e.db.AppendOutbox(ctx, &relayed); aErr != nil {
					return aErr
				}
				e.outboxRing.Push(relayed)
				return nil
			}); outErr != nil {
				return resp, fmt.Errorf("relay append outbox failed for %s: %w", evt.EventID, outErr)
			}
			resp.Relayed++
			e.fireOutboxHook(relayed)
		}
	}

	e.lastSyncUnix.Store(time.Now().UnixMilli())
	return resp, nil
}

// reEvaluateEventUnderActiveRule re-checks an event generated under an older ClusterConfig version
// against the node's currently active rule (cfg.Version > evt.ConfigVersion).
// This prevents offline backlog events from violating tightened row_filters or re-creating copies
// on branches whose ownership/scope was narrowed while offline.
func (e *NodeEngine) reEvaluateEventUnderActiveRule(
	ctx context.Context,
	cfg *model.ClusterConfig,
	rule *rules.SyncRule,
	evt model.SyncEvent,
) (effective model.SyncEvent, allowed bool, oldRevokeTargets []string) {
	if evt.Op == model.OpDDL || evt.ConfigVersion <= 0 || cfg == nil || cfg.Topology == nil || cfg.Version <= evt.ConfigVersion {
		return evt, true, nil
	}
	if rule == nil || !rule.Enabled {
		return evt, false, nil
	}
	if evt.Op == model.OpDelete || evt.Op == model.OpRevokeDelete {
		return evt, true, nil
	}
	if evt.AfterData == nil {
		return evt, true, nil
	}
	if !rule.MatchesRow(evt.AfterData) {
		return evt, false, nil
	}
	if rule.ScopeType == rules.ScopeSubtreeRouted {
		mode := rule.EffectiveOwnerMode()
		var newOwner string
		switch mode {
		case rules.OwnerModeColumn:
			newOwner = rule.ResolveOwnerNodeWithTopo(evt.AfterData, cfg.Topology)
		case rules.OwnerModeLookup:
			// Preserve existing evt.OwnerNodeID on dimension-table lookup miss or transient DB error so
			// missing lookup rows NEVER fall back to e.nodeID (e.g. HQ) and wrongly revoke branch/station data!
			if rule.OwnerLookup != nil {
				if key := rule.ExtractOwnerKey(evt.AfterData); key != "" {
					if code := e.lookupOwnerCodeSingle(ctx, rule.OwnerLookup, key); code != "" {
						if mapped := rule.ResolveOwnerCode(code, cfg.Topology); mapped != "" {
							newOwner = mapped
						}
					}
				}
			}
		}
		if newOwner != "" && newOwner != evt.OwnerNodeID {
			oldOwner := evt.OwnerNodeID
			effective = evt
			effective.OldOwnerNodeID = oldOwner
			effective.OwnerNodeID = newOwner
			effective.TargetNodes = nil

			newScope := rule.ComputeTargetScope(cfg.Topology, newOwner)
			if oldOwner != "" {
				oldScope := rule.ComputeTargetScope(cfg.Topology, oldOwner)
				for id := range oldScope {
					if !newScope[id] {
						oldRevokeTargets = append(oldRevokeTargets, id)
					}
				}
			} else {
				// Rule tightened from BROADCAST -> SUBTREE_ROUTED: revoke all nodes outside newScope!
				for id := range cfg.Topology.Nodes {
					if !newScope[id] {
						oldRevokeTargets = append(oldRevokeTargets, id)
					}
				}
			}
			sort.Strings(oldRevokeTargets)
			return effective, true, oldRevokeTargets
		}
	}
	return evt, true, nil
}

func buildCrossVersionScopeRevoke(cfgVersion int64, issuerNodeID string, effEvt model.SyncEvent, revokeTargets []string) model.SyncEvent {
	rev := effEvt
	rev.EventID = fmt.Sprintf("scope-revoke-v%d-%s", cfgVersion, effEvt.EventID)
	rev.Op = model.OpRevokeDelete
	rev.BeforeData = primaryKeyImage(rev.PKColumn, effEvt.AfterData)
	rev.AfterData = nil
	rev.TargetNodes = append([]string(nil), revokeTargets...)
	rev.ConfigVersion = cfgVersion
	baseTS := effEvt.HLC
	if baseTS.PhysicalMS == 0 {
		baseTS.PhysicalMS = time.Now().UnixMilli()
	}
	rev.HLC = hlc.NextTimestamp(baseTS, issuerNodeID)
	return rev
}

func containsString(list []string, target string) bool {
	for _, s := range list {
		if s == target {
			return true
		}
	}
	return false
}

func (e *NodeEngine) needsRelayEvent(topo *topology.Topology, fromNodeID string, rule *rules.SyncRule, evt model.SyncEvent) bool {
	for _, neighbor := range topo.NeighborsOf(e.nodeID) {
		if rules.ShouldRouteEventToNeighbor(topo, rule, e.nodeID, neighbor.ID, evt.Op, evt.OwnerNodeID, evt.OriginNodeID, fromNodeID, evt.TargetNodes, evt.Hops) {
			return true
		}
	}
	// Also check static failover bypass targets (topology-marked offline children)
	for _, bypass := range topo.FailoverBypassTargets(e.nodeID) {
		if rules.ShouldRouteEventToNeighbor(topo, rule, e.nodeID, bypass.ID, evt.Op, evt.OwnerNodeID, evt.OriginNodeID, fromNodeID, evt.TargetNodes, evt.Hops) {
			return true
		}
	}
	// Also check dynamically active bypass targets (real crashes & partial-partition per-edge bypass)
	for _, bypassID := range e.activeBypassTargets() {
		if rules.ShouldRouteEventToNeighbor(topo, rule, e.nodeID, bypassID, evt.Op, evt.OwnerNodeID, evt.OriginNodeID, fromNodeID, evt.TargetNodes, evt.Hops) {
			return true
		}
	}
	return false
}

func (e *NodeEngine) applySingleEvent(ctx context.Context, rule *rules.SyncRule, evt model.SyncEvent, resp *model.PushResponse) (map[string]any, error) {
	unlock := e.lockApplyKeys([]string{evt.TableName + "\x00" + evt.PKValue})
	defer unlock()

	// Schema evolution adaptation for INSERT/UPDATE/REPAIR (uses TTL schema cache + instant refresh on mismatch)
	preparedAfter := evt.AfterData
	if evt.Op != model.OpDelete && evt.Op != model.OpRevokeDelete && preparedAfter != nil {
		filtered, err := e.filterTargetSchema(ctx, rule, evt.TableName, preparedAfter)
		if err != nil {
			return nil, err
		}
		preparedAfter = filtered
	}

	localMeta, err := e.db.GetRowMeta(ctx, evt.TableName, evt.PKValue)
	if err != nil {
		return nil, err
	}
	if !canApplyScopeRevoke(evt, localMeta) {
		resp.SkippedIdemp++
		return nil, e.db.MarkEventApplied(ctx, evt, "SCOPE_FILTERED")
	}
	var topo *topology.Topology
	if curCfg := e.Config(); curCfg != nil {
		topo = curCfg.Topology
	}

	// REPAIR_UPSERT & REVOKE_DELETE bypass manual conflict queues for deterministic convergence,
	// while enforcing optional CAS guards, TARGET_WINS local-edit protection, and HLC monotonicity!
	if evt.Op == model.OpRepairUpsert || evt.Op == model.OpRevokeDelete {
		if hasRepairCondition(evt) {
			return nil, fmt.Errorf("adapter %s does not support transactional repair conditions", e.db.DriverName())
		}
		// Under TARGET_WINS, protect locally modified/owned target rows from unguarded OpRevokeDelete.
		if evt.Op == model.OpRevokeDelete && rule.ConflictStrategy == rules.ConflictTargetWins {
			localRow, rErr := e.db.GetRowByPK(ctx, evt.TableName, evt.PKColumn, evt.PKValue)
			if rErr != nil {
				return nil, fmt.Errorf("read local row %s/%s for TARGET_WINS revoke guard: %w", evt.TableName, evt.PKValue, rErr)
			}
			if localRow != nil {
				res := conflict.Get(rules.ConflictTargetWins).Resolve(localRow, localMeta, conflict.IncomingEvent{
					EventID:        evt.EventID,
					Op:             model.OpDelete,
					HLC:            evt.HLC,
					BaseHLC:        evt.BaseHLC,
					OriginNode:     evt.OriginNodeID,
					OriginLevel:    evt.OriginLevel,
					OriginPriority: evt.OriginPriority,
					BeforeData:     evt.BeforeData,
				})
				if res.Action == conflict.ActionKeepLocal {
					already, err := e.db.ApplyRemoteEventTx(ctx, evt, string(conflict.ActionKeepLocal), nil, localMeta)
					if err != nil {
						return nil, err
					}
					if already {
						resp.SkippedIdemp++
					} else {
						resp.Applied++
						resp.KeptLocal++
					}
					return nil, nil
				}
			}
		}
		authoritativeRevoke := evt.Op == model.OpRevokeDelete &&
			localMeta != nil && !localMeta.LastHLC.IsZero() && !evt.HLC.IsZero() && hlc.Compare(evt.HLC, localMeta.LastHLC) < 0 &&
			evt.OriginNodeID != localMeta.LastOriginNode &&
			(rule.ConflictStrategy == rules.ConflictSourceWins ||
				(rule.ConflictStrategy == rules.ConflictNodePriorityWins && evt.OriginPriority > localMeta.LastOriginPriority) ||
				(rule.ConflictStrategy == rules.ConflictHigherLevelWins && evt.OriginLevel < localMeta.LastOriginLevel) ||
				(rule.ConflictStrategy == rules.ConflictLowerLevelWins && evt.OriginLevel > localMeta.LastOriginLevel))
		if !authoritativeRevoke && localMeta != nil && !localMeta.LastHLC.IsZero() && !evt.HLC.IsZero() && hlc.Compare(evt.HLC, localMeta.LastHLC) < 0 {
			already, err := e.db.ApplyRemoteEventTx(ctx, evt, string(conflict.ActionKeepLocal), nil, localMeta)
			if err != nil {
				return nil, err
			}
			if already {
				resp.SkippedIdemp++
			} else {
				resp.Applied++
				resp.KeptLocal++
			}
			return nil, nil
		}
		var stamps map[string]conflict.ColStamp
		if rule.ConflictStrategy == rules.ConflictFieldMerge {
			stamps = buildColStamps(preparedAfter, evt.HLC, evt.OriginNodeID, evt.OriginLevel)
		}
		if evt.Op == model.OpRevokeDelete {
			if stamps == nil {
				stamps = make(map[string]conflict.ColStamp, 1)
			}
			stamps[conflict.DeletedMetaSentinel] = conflict.ColStamp{HLC: evt.HLC, OriginNode: evt.OriginNodeID, OriginLevel: evt.OriginLevel}
		}
		newMeta := &conflict.RowMeta{
			TableName:          evt.TableName,
			PKValue:            evt.PKValue,
			LastHLC:            evt.HLC,
			LastOriginNode:     evt.OriginNodeID,
			LastOriginLevel:    evt.OriginLevel,
			LastOriginPriority: evt.OriginPriority,
			LastEventID:        evt.EventID,
			ColStamps:          stamps,
			OwnerNodeID:        e.resolveAppliedOwner(rule, topo, evt, localMeta, conflict.ActionApplyRemote, evt.OriginNodeID),
		}
		already, err := e.db.ApplyRemoteEventTx(ctx, evt, string(conflict.ActionApplyRemote), preparedAfter, newMeta)
		if err != nil {
			return nil, err
		}
		if already {
			resp.SkippedIdemp++
		} else {
			resp.Applied++
			e.appliedCountDelta.Add(1)
			if e.isLookupTable(evt.TableName) {
				e.InvalidateOwnerLookupRow(evt.TableName, evt.PKValue, evt.BeforeData, preparedAfter)
			}
			// Automatically close any local PENDING manual conflicts on the same (table, pk) once authoritative repair converges!
			if e.hasPendingConflicts(ctx) {
				if pending, listErr := e.db.ListConflicts(ctx, "PENDING", 1000); listErr == nil {
					for _, c := range pending {
						if c.TableName == evt.TableName && c.PKValue == evt.PKValue {
							if uErr := e.db.UpdateConflictResolution(ctx, c.ConflictID, "RESOLVED", "CONVERGED_BY_"+evt.OriginNodeID, preparedAfter); uErr == nil {
								e.decPendingConflicts()
							}
						}
					}
				}
			}
		}
		return nil, nil
	}

	localRow, rowErr := e.db.GetRowByPK(ctx, evt.TableName, evt.PKColumn, evt.PKValue)
	if rowErr != nil {
		return nil, fmt.Errorf("read local row %s/%s: %w", evt.TableName, evt.PKValue, rowErr)
	}

	resolver := conflict.Get(rule.ConflictStrategy)
	res := resolver.Resolve(localRow, localMeta, conflict.IncomingEvent{
		EventID:        evt.EventID,
		Op:             evt.Op,
		HLC:            evt.HLC,
		BaseHLC:        evt.BaseHLC,
		OriginNode:     evt.OriginNodeID,
		OriginLevel:    evt.OriginLevel,
		OriginPriority: evt.OriginPriority,
		BeforeData:     evt.BeforeData,
		AfterData:      preparedAfter,
		ChangedCols:    evt.ChangedCols,
	})

	if res.Action == conflict.ActionQueueManual {
		localHLC := ""
		localNode := e.nodeID
		if localMeta != nil {
			localHLC = localMeta.LastHLC.String()
			localNode = localMeta.LastOriginNode
		}
		rec := model.ConflictRecord{
			ConflictID:  e.manualConflictID(evt.EventID),
			EventID:     evt.EventID,
			TableName:   evt.TableName,
			PKColumn:    evt.PKColumn,
			PKValue:     evt.PKValue,
			RemoteOp:    evt.Op,
			OwnerNodeID: evt.OwnerNodeID,
			Strategy:    rule.ConflictStrategy,
			Status:      "PENDING",
			LocalData:   localRow,
			RemoteData:  preparedAfter,
			LocalHLC:    localHLC,
			RemoteHLC:   evt.HLC.String(),
			LocalNode:   localNode,
			RemoteNode:  evt.OriginNodeID,
			RemoteLevel: evt.OriginLevel,
			Summary:     res.Summary,
			CreatedAt:   time.Now(),
		}
		queued, err := e.db.QueueManualConflict(ctx, evt, rec)
		if err != nil {
			return nil, err
		}
		if queued {
			e.pendingConflicts.Store(-1)
			e.appliedCountDelta.Add(1)
			resp.ConflictsQueued++
		}
		return nil, nil
	}

	newMeta := &conflict.RowMeta{
		TableName:          evt.TableName,
		PKValue:            evt.PKValue,
		LastHLC:            res.WinnerHLC,
		LastOriginNode:     res.WinnerOrigin,
		LastOriginLevel:    res.WinnerLevel,
		LastOriginPriority: res.WinnerPriority,
		LastEventID:        evt.EventID,
		ColStamps:          res.UpdatedColStamps,
		OwnerNodeID:        e.resolveAppliedOwner(rule, topo, evt, localMeta, res.Action, res.WinnerOrigin),
	}

	already, err := e.db.ApplyRemoteEventTx(ctx, evt, string(res.Action), res.FinalData, newMeta)
	if err != nil {
		return nil, err
	}
	if already {
		resp.SkippedIdemp++
		return nil, nil
	}
	resp.Applied++
	if res.Action == conflict.ActionKeepLocal {
		resp.KeptLocal++
	}
	e.appliedCountDelta.Add(1)
	if e.isLookupTable(evt.TableName) {
		e.InvalidateOwnerLookupRow(evt.TableName, evt.PKValue, evt.BeforeData, res.FinalData)
	}

	if res.ConflictDetected {
		resp.ConflictsAuto++
		localHLC := ""
		localNode := e.nodeID
		if localMeta != nil {
			localHLC = localMeta.LastHLC.String()
			localNode = localMeta.LastOriginNode
		}
		now := time.Now()
		_ = e.db.SaveConflict(ctx, model.ConflictRecord{
			ConflictID:  uuid.NewString(),
			EventID:     evt.EventID,
			TableName:   evt.TableName,
			PKColumn:    evt.PKColumn,
			PKValue:     evt.PKValue,
			OwnerNodeID: evt.OwnerNodeID,
			Strategy:    rule.ConflictStrategy,
			Status:      "AUTO_RESOLVED",
			LocalData:   localRow,
			RemoteData:  preparedAfter,
			MergedData:  res.FinalData,
			LocalHLC:    localHLC,
			RemoteHLC:   evt.HLC.String(),
			LocalNode:   localNode,
			RemoteNode:  evt.OriginNodeID,
			RemoteLevel: evt.OriginLevel,
			Resolution:  string(res.Action),
			Summary:     res.Summary,
			CreatedAt:   now,
			ResolvedAt:  &now,
		})
	}
	if res.Action == conflict.ActionApplyMerged && res.FinalData != nil {
		return maps.Clone(res.FinalData), nil
	}
	return nil, nil
}

func (e *NodeEngine) manualConflictID(eventID string) string {
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte("treesync/manual-conflict\x00"+e.nodeID+"\x00"+eventID)).String()
}

func (e *NodeEngine) dlqRecordID(eventID string) string {
	if eventID == "" {
		return uuid.NewString()
	}
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte("treesync/dlq\x00"+e.nodeID+"\x00"+eventID)).String()
}

func (e *NodeEngine) lockDLQRetry(dlqID string) func() {
	for {
		e.dlqRetryMu.Lock()
		if e.dlqRetryActive == nil {
			e.dlqRetryActive = make(map[string]chan struct{})
		}
		wait, busy := e.dlqRetryActive[dlqID]
		if !busy {
			done := make(chan struct{})
			e.dlqRetryActive[dlqID] = done
			e.dlqRetryMu.Unlock()
			return func() {
				e.dlqRetryMu.Lock()
				delete(e.dlqRetryActive, dlqID)
				e.dlqRetryMu.Unlock()
				close(done)
			}
		}
		e.dlqRetryMu.Unlock()
		<-wait
	}
}

// ResolveManualConflict resolves a PENDING manual conflict by choosing KEEP_LOCAL, ACCEPT_REMOTE, or CUSTOM_MERGE,
// updates the local DB, and emits a brand-new authoritative higher-HLC SyncEvent to converge the entire tree!
func (e *NodeEngine) ResolveManualConflict(ctx context.Context, conflictID, choice string, customData map[string]any) (*model.SyncEvent, error) {
	rec, err := e.db.GetConflict(ctx, conflictID)
	if err != nil {
		return nil, err
	}
	if rec == nil {
		return nil, fmt.Errorf("conflict %q not found", conflictID)
	}

	unlock := e.lockApplyKeys([]string{rec.TableName + "\x00" + rec.PKValue})
	var evt model.SyncEvent
	err = func() error {
		defer unlock()

		// Re-read conflict under per-(table, pk) lock to eliminate concurrent double-resolution TOCTOU!
		rec, err = e.db.GetConflict(ctx, conflictID)
		if err != nil {
			return err
		}
		if rec == nil {
			return fmt.Errorf("conflict %q not found", conflictID)
		}
		if rec.Status != "PENDING" {
			return fmt.Errorf("conflict %q is already %s", conflictID, rec.Status)
		}
		liveRow, err := e.db.GetRowByPK(ctx, rec.TableName, rec.PKColumn, rec.PKValue)
		if err != nil {
			return err
		}
		prevMeta, err := e.db.GetRowMeta(ctx, rec.TableName, rec.PKValue)
		if err != nil {
			return err
		}
		colTypes := reconcile.ColumnTypeMap(ctx, e.db, rec.TableName)
		rowHash := func(row map[string]any) string {
			return reconcile.HashProjectedRowVersioned(row, reconcile.HashVersion2, colTypes)
		}
		baseline := rowHash(liveRow)
		checkLiveRow := func(current map[string]any) bool {
			return (current == nil) == (liveRow == nil) && rowHash(current) == baseline
		}

		var chosen map[string]any
		action := string(conflict.ActionApplyRemote)
		switch choice {
		case "KEEP_LOCAL":
			chosen = liveRow
			action = string(conflict.ActionKeepLocal)
		case "ACCEPT_REMOTE":
			chosen = rec.RemoteData
		case "CUSTOM_MERGE":
			if len(customData) == 0 {
				return errors.New("custom_data required for CUSTOM_MERGE")
			}
			if rec.PKColumn != "" {
				gotPK := reconcile.ExtractPKValue(customData, rec.PKColumn)
				if gotPK != "" && gotPK != rec.PKValue {
					return fmt.Errorf("custom_data primary key %q does not match conflict primary key %q", gotPK, rec.PKValue)
				}
			}
			chosen = customData
		default:
			return fmt.Errorf("unknown resolution choice: %q", choice)
		}
		if choice != "KEEP_LOCAL" && !checkLiveRow(rec.LocalData) {
			rec.LocalData = liveRow
			if prevMeta != nil {
				rec.LocalHLC = prevMeta.LastHLC.String()
				rec.LocalNode = prevMeta.LastOriginNode
			}
			if err := e.db.SaveConflict(ctx, *rec); err != nil {
				return err
			}
			return fmt.Errorf("local row for conflict %q changed; review the refreshed conflict before resolving", conflictID)
		}

		// Advance HLC beyond BOTH local and remote timestamps so every node in the tree accepts this resolution cleanly!
		clk := e.Clock()
		if remTS, pErr := hlc.Parse(rec.RemoteHLC); pErr == nil {
			clk.Update(remTS)
		}
		if locTS, pErr := hlc.Parse(rec.LocalHLC); pErr == nil {
			clk.Update(locTS)
		}
		if prevMeta != nil {
			clk.Update(prevMeta.LastHLC)
		}
		ts := clk.Now()

		cfg := e.Config()
		cfgVer := int64(0)
		if cfg != nil {
			cfgVer = cfg.Version
		}

		rule, _ := e.GetRule(rec.TableName)
		owner := rec.OwnerNodeID
		if rule != nil && owner == "" {
			owner = e.ResolveRowOwner(ctx, rule, chosen, prevMeta, false)
		}

		evtOp := model.OpRepairUpsert
		isDeleteResolution := (choice == "ACCEPT_REMOTE" && (rec.RemoteOp == model.OpDelete || rec.RemoteOp == model.OpRevokeDelete || len(chosen) == 0)) ||
			(choice == "KEEP_LOCAL" && len(chosen) == 0)
		if isDeleteResolution {
			evtOp = model.OpRevokeDelete
			chosen = nil
		}

		var resolveTargets []string
		if cfg != nil && !cfg.IsGraphMode() && cfg.Topology != nil && rule != nil && rule.Direction != rules.DirectionBidirectional {
			scope := rule.ComputeTargetScope(cfg.Topology, owner)
			for nid := range scope {
				if nid != e.nodeID {
					resolveTargets = append(resolveTargets, nid)
				}
			}
			sort.Strings(resolveTargets)
		}

		evt = model.SyncEvent{
			EventID:        uuid.NewString(),
			TableName:      rec.TableName,
			Op:             evtOp,
			PKColumn:       rec.PKColumn,
			PKValue:        rec.PKValue,
			OwnerNodeID:    owner,
			TargetNodes:    resolveTargets,
			OriginNodeID:   e.nodeID,
			OriginLevel:    e.NodeLevel(),
			OriginPriority: e.NodePriority(),
			Hops:           []string{e.nodeID},
			HLC:            ts,
			AfterData:      chosen,
			ChangedCols:    allKeys(chosen),
			ConfigVersion:  cfgVer,
			CreatedAt:      time.Now(),
		}
		if isDeleteResolution {
			evt.BeforeData = primaryKeyImage(rec.PKColumn, rec.LocalData)
			if len(evt.BeforeData) == 0 && len(rec.RemoteData) > 0 {
				evt.BeforeData = primaryKeyImage(rec.PKColumn, rec.RemoteData)
			}
			if len(evt.BeforeData) == 0 && rec.PKColumn != "" && rec.PKValue != "" {
				pkCols := splitTrimmedCSV(rec.PKColumn)
				if vals, sErr := storage.SplitPKValue(rec.PKValue, pkCols); sErr == nil && len(vals) == len(pkCols) {
					pkImg := make(map[string]any, len(pkCols))
					for i, c := range pkCols {
						pkImg[c] = vals[i]
					}
					evt.BeforeData = pkImg
				}
			}
		}
		normalized, err := normalizeEventKey(evt)
		if err != nil {
			return err
		}
		evt = normalized

		stamps := buildColStamps(chosen, ts, e.nodeID, e.NodeLevel())
		if isDeleteResolution {
			stamps[conflict.DeletedMetaSentinel] = conflict.ColStamp{HLC: ts, OriginNode: e.nodeID, OriginLevel: e.NodeLevel()}
		}
		newMeta := &conflict.RowMeta{
			TableName:          evt.TableName,
			PKValue:            evt.PKValue,
			LastHLC:            ts,
			LastOriginNode:     e.nodeID,
			LastOriginLevel:    e.NodeLevel(),
			LastOriginPriority: e.NodePriority(),
			LastEventID:        evt.EventID,
			ColStamps:          stamps,
			OwnerNodeID:        owner,
		}

		if commitErr := e.withOutboxWrite(func() error {
			if batchDB, ok := e.db.(storage.BatchCapableAdapter); ok {
				// Commit local resolution + broadcast outbox atomically in ONE transaction (zero crash window!).
				guarded := evt
				guarded.ExpectedAbsent = liveRow == nil
				res, bErr := batchDB.ApplyRemoteBatchTx(ctx, []storage.BatchApplyItem{{
					Event:                  guarded,
					Action:                 action,
					ApplyStatus:            action,
					FinalData:              chosen,
					NewMeta:                newMeta,
					CheckTarget:            checkLiveRow,
					RelayEvent:             &evt,
					ResolveConflictID:      conflictID,
					ResolveConflictEventID: rec.EventID,
					ResolutionChoice:       choice,
				}})
				if bErr != nil {
					return bErr
				}
				if res.ConcurrentSkipped > 0 {
					return fmt.Errorf("local row for conflict %q changed during resolution; retry after refreshing", conflictID)
				}
				e.outboxRing.Push(evt)
				e.pendingConflicts.Store(-1)
				return nil
			}
			if _, aErr := e.db.ApplyRemoteEventTx(ctx, evt, action, chosen, newMeta); aErr != nil {
				return aErr
			}
			if _, oErr := e.db.AppendOutbox(ctx, &evt); oErr != nil {
				return oErr
			}
			e.outboxRing.Push(evt)
			if err := e.db.UpdateConflictResolution(ctx, conflictID, "RESOLVED", choice, chosen); err != nil {
				return err
			}
			e.pendingConflicts.Store(-1)
			return nil
		}); commitErr != nil {
			return commitErr
		}
		return nil
	}()
	if err != nil {
		return nil, err
	}
	e.fireOutboxHook(evt)
	return &evt, nil
}

// RetryDLQ re-attempts applying a quarantined DLQ event (DML or OpDDL, e.g., after schema DDL is fixed)
// and propagates it onward through the tree if other neighbors require relay!
func (e *NodeEngine) RetryDLQ(ctx context.Context, dlqID string) error {
	rec, err := e.db.GetDLQ(ctx, dlqID)
	if err != nil {
		return err
	}
	if rec == nil {
		return fmt.Errorf("dlq record %q not found", dlqID)
	}
	// Serialize concurrent retries of the same DLQ record on a dedicated lock (NEVER applyKeyLocks,
	// which would self-deadlock or AB-BA deadlock with captureMu, applyShardSem, and applySingleEvent!).
	unlockDLQ := e.lockDLQRetry(dlqID)
	defer unlockDLQ()
	rec, err = e.db.GetDLQ(ctx, dlqID)
	if err != nil {
		return err
	}
	if rec == nil {
		return fmt.Errorf("dlq record %q not found", dlqID)
	}
	if rec.Status != "PENDING" {
		return fmt.Errorf("dlq record %q is already %s", dlqID, rec.Status)
	}
	// Always drop cached column schema before explicit DLQ retry so newly applied ALTER TABLE ADD COLUMN
	// changes are observed immediately without waiting for missingColRecheckTTL (3s).
	if rec.TableName != "" {
		e.invalidateTableColumnsCache(rec.TableName)
	}

	// Re-apply with a fresh retry event ID so idempotency allows execution while keeping original lineage.
	retryEvt, err := normalizeEventKey(rec.Payload)
	if err != nil {
		return err
	}
	cfg := e.Config()
	if cfg == nil || (cfg.Topology == nil && !cfg.IsGraphMode()) {
		return fmt.Errorf("node engine has no active config to retry event %s", dlqID)
	}
	if retryEvt.ConfigVersion > cfg.Version {
		return &model.ConfigStaleError{NodeID: e.nodeID, LocalVersion: cfg.Version, RequiredVersion: retryEvt.ConfigVersion, TableName: rec.TableName}
	}
	if e.Clock().ExceedsMaxDrift(retryEvt.HLC) {
		return fmt.Errorf("event %s still exceeds the maximum allowed clock drift", rec.EventID)
	}
	retryEvt.EventID = uuid.NewString()
	resp := &model.PushResponse{NodeID: e.nodeID}

	if retryEvt.Op == model.OpDDL {
		if err := e.applyDDLEventNoQuarantine(ctx, cfg, retryEvt.ReceivedFrom, retryEvt, resp); err != nil {
			_ = e.db.UpdateDLQStatus(ctx, dlqID, "PENDING", rec.RetryCount+1, err.Error())
			return err
		}
		return e.db.UpdateDLQStatus(ctx, dlqID, "RETRIED", rec.RetryCount+1, "")
	}

	rule, ok := e.resolveApplyRule(ctx, cfg, retryEvt)
	if !ok || !rule.Enabled {
		return fmt.Errorf("no enabled rule for table %s", rec.TableName)
	}
	var crossVersionRelaySource *model.SyncEvent
	if !cfg.IsGraphMode() {
		effective, allowed, oldRevokeTargets := e.reEvaluateEventUnderActiveRule(ctx, cfg, rule, retryEvt)
		if !allowed {
			return fmt.Errorf("event %s is excluded by the active rule", rec.EventID)
		}
		retryEvt = effective
		if containsString(oldRevokeTargets, e.nodeID) {
			origCopy := effective
			crossVersionRelaySource = &origCopy
			retryEvt = buildCrossVersionScopeRevoke(cfg.Version, e.nodeID, effective, oldRevokeTargets)
			retryEvt.EventID = effective.EventID
		}
		if !rules.NodeInEventScope(cfg.Topology, rule, e.nodeID, retryEvt.Op, retryEvt.OwnerNodeID, retryEvt.OriginNodeID, retryEvt.TargetNodes) {
			return fmt.Errorf("event %s is outside this node's active replication scope", rec.EventID)
		}
	}
	if _, err := e.DrainLocalChanges(ctx, 500, 100); err != nil {
		return fmt.Errorf("drain local changes before retry: %w", err)
	}
	proceed, err := e.runBeforeApply(ctx, &retryEvt)
	if err != nil {
		return err
	}
	if !proceed {
		return fmt.Errorf("event %s was rejected by an apply interceptor", rec.EventID)
	}
	e.Clock().Update(retryEvt.HLC)

	if hasRepairCondition(retryEvt) {
		batchDB, ok := e.db.(storage.BatchCapableAdapter)
		if !ok {
			return fmt.Errorf("adapter %s does not support transactional repair conditions", e.db.DriverName())
		}
		if err := e.retryRepairConditionAtomically(ctx, batchDB, cfg, rule, rec, dlqID, retryEvt, crossVersionRelaySource); err != nil {
			_ = e.db.UpdateDLQStatus(ctx, dlqID, "PENDING", rec.RetryCount+1, err.Error())
			return err
		}
		return e.db.UpdateDLQStatus(ctx, dlqID, "RETRIED", rec.RetryCount+1, "")
	}

	mergedAfter, err := e.applySingleEvent(ctx, rule, retryEvt, resp)
	if err != nil {
		if isUnknownColumnSQLError(err) && rule.SchemaMismatchPolicy == rules.SchemaIgnoreExtraCols {
			e.invalidateTableColumnsCache(retryEvt.TableName)
			mergedAfter, err = e.applySingleEvent(ctx, rule, retryEvt, resp)
		}
		if err != nil {
			_ = e.db.UpdateDLQStatus(ctx, dlqID, "PENDING", rec.RetryCount+1, err.Error())
			return err
		}
	}

	// Suppress downstream relay if retry hit MANUAL_REVIEW or was rejected via ActionKeepLocal in Graph/TARGET_WINS mode!
	suppressRelay := resp.ConflictsQueued > 0 ||
		(resp.KeptLocal > 0 && ((cfg != nil && cfg.IsGraphMode()) || rule.ConflictStrategy == rules.ConflictTargetWins))

	relaySource := retryEvt
	if crossVersionRelaySource != nil {
		relaySource = *crossVersionRelaySource
	} else if mergedAfter != nil {
		relaySource.AfterData = mergedAfter
	}

	// Preserve full-tree/graph convergence: relay retried event onward if neighbors/out-edges need it!
	shouldRelayRetry := false
	if !suppressRelay {
		if cfg != nil && cfg.IsGraphMode() {
			shouldRelayRetry = e.needsRelayForGraph(cfg, relaySource.EdgeID, relaySource.ReceivedFrom, relaySource)
		} else if cfg != nil && cfg.Topology != nil {
			shouldRelayRetry = e.needsRelayEvent(cfg.Topology, relaySource.ReceivedFrom, rule, relaySource)
		}
	}
	if shouldRelayRetry {
		relayed := relaySource
		if rec.EventID != "" {
			// Preserve original EventID on downstream relay so Diamond Merges and 3-hop cycles deduplicate cleanly!
			relayed.EventID = rec.EventID
		}
		relayed.SeqID = 0
		if cfg != nil && cfg.IsGraphMode() {
			relayed.SourceEdgeID = relaySource.EdgeID
			relayed.EdgeID = ""
		}
		relayed.Hops = append(append([]string(nil), relaySource.Hops...), e.nodeID)
		if outErr := e.withOutboxWrite(func() error {
			if _, aErr := e.db.AppendOutbox(ctx, &relayed); aErr != nil {
				return aErr
			}
			e.outboxRing.Push(relayed)
			return nil
		}); outErr != nil {
			_ = e.db.UpdateDLQStatus(ctx, dlqID, "PENDING", rec.RetryCount+1, fmt.Sprintf("applied locally but relay failed: %v", outErr))
			return outErr
		}
		e.fireOutboxHook(relayed)
	}
	return e.db.UpdateDLQStatus(ctx, dlqID, "RETRIED", rec.RetryCount+1, "")
}

// retryRepairConditionAtomically retries a DLQ record carrying a repair CAS condition in one
// atomic ApplyRemoteBatchTx transaction without cloning duplicate DLQ rows on failure and
// preserving the original EventID on downstream relay.
func (e *NodeEngine) retryRepairConditionAtomically(
	ctx context.Context,
	batchDB storage.BatchCapableAdapter,
	cfg *model.ClusterConfig,
	rule *rules.SyncRule,
	rec *model.DLQRecord,
	dlqID string,
	retryEvt model.SyncEvent,
	crossVersionRelaySource *model.SyncEvent,
) error {
	unlock := e.lockApplyKeys([]string{retryEvt.TableName + "\x00" + retryEvt.PKValue})
	defer unlock()

	preparedAfter := retryEvt.AfterData
	if retryEvt.Op != model.OpDelete && retryEvt.Op != model.OpRevokeDelete && preparedAfter != nil {
		var err error
		preparedAfter, err = e.filterTargetSchema(ctx, rule, retryEvt.TableName, preparedAfter)
		if err != nil {
			return err
		}
	}
	liveRow, err := e.db.GetRowByPK(ctx, retryEvt.TableName, rule.PrimaryKey, retryEvt.PKValue)
	if err != nil {
		return err
	}
	var colTypes map[string]storage.LogicalType
	if retryEvt.ExpectedHashVersion >= reconcile.HashVersion2 {
		colTypes = reconcile.ColumnTypeMap(ctx, e.db, retryEvt.TableName)
	}
	checkTarget := func(row map[string]any) bool {
		return checkRepairCASCondition(rule, retryEvt, row, colTypes)
	}
	if !checkTarget(liveRow) {
		return fmt.Errorf("repair condition did not allow retry for %s", retryEvt.PKValue)
	}
	localMeta, err := e.db.GetRowMeta(ctx, retryEvt.TableName, retryEvt.PKValue)
	if err != nil {
		return err
	}
	bumpedHLC := false
	if localMeta != nil && hlc.Compare(retryEvt.HLC, localMeta.LastHLC) < 0 {
		e.Clock().Update(localMeta.LastHLC)
		retryEvt.HLC = e.Clock().Now()
		bumpedHLC = true
	}
	var stamps map[string]conflict.ColStamp
	if rule.ConflictStrategy == rules.ConflictFieldMerge {
		stamps = buildColStamps(preparedAfter, retryEvt.HLC, retryEvt.OriginNodeID, retryEvt.OriginLevel)
	}
	if retryEvt.Op == model.OpRevokeDelete {
		if stamps == nil {
			stamps = make(map[string]conflict.ColStamp, 1)
		}
		stamps[conflict.DeletedMetaSentinel] = conflict.ColStamp{HLC: retryEvt.HLC, OriginNode: retryEvt.OriginNodeID, OriginLevel: retryEvt.OriginLevel}
	}
	metaOrigin := retryEvt.OriginNodeID
	metaLevel := retryEvt.OriginLevel
	metaPriority := retryEvt.OriginPriority
	if bumpedHLC {
		metaOrigin = e.nodeID
		metaLevel = e.NodeLevel()
		metaPriority = e.NodePriority()
	}
	newMeta := &conflict.RowMeta{
		TableName:          retryEvt.TableName,
		PKValue:            retryEvt.PKValue,
		LastHLC:            retryEvt.HLC,
		LastOriginNode:     metaOrigin,
		LastOriginLevel:    metaLevel,
		LastOriginPriority: metaPriority,
		LastEventID:        retryEvt.EventID,
		ColStamps:          stamps,
		OwnerNodeID:        e.resolveAppliedOwner(rule, cfg.Topology, retryEvt, localMeta, conflict.ActionApplyRemote, retryEvt.OriginNodeID),
	}

	var relayEvt *model.SyncEvent
	relaySrc := retryEvt
	if crossVersionRelaySource != nil {
		relaySrc = *crossVersionRelaySource
	}
	needRelay := false
	if cfg != nil && cfg.IsGraphMode() {
		needRelay = e.needsRelayForGraph(cfg, relaySrc.EdgeID, relaySrc.ReceivedFrom, relaySrc)
	} else if cfg != nil && cfg.Topology != nil {
		needRelay = e.needsRelayEvent(cfg.Topology, relaySrc.ReceivedFrom, rule, relaySrc)
	}
	if needRelay {
		r := relaySrc
		if rec.EventID != "" {
			r.EventID = rec.EventID
		}
		r.HLC = retryEvt.HLC
		r.SeqID = 0
		if cfg != nil && cfg.IsGraphMode() {
			r.SourceEdgeID = relaySrc.EdgeID
			r.EdgeID = ""
		}
		r.Hops = append(append([]string(nil), relaySrc.Hops...), e.nodeID)
		r.ExpectedTargetHash = ""
		r.ExpectedAbsent = false
		r.ExpectedHashVersion = 0
		relayEvt = &r
	}

	item := storage.BatchApplyItem{
		Event:       retryEvt,
		Action:      string(conflict.ActionApplyRemote),
		ApplyStatus: string(conflict.ActionApplyRemote),
		FinalData:   preparedAfter,
		NewMeta:     newMeta,
		CheckTarget: checkTarget,
		RelayEvent:  relayEvt,
	}
	var res storage.BatchApplyResult
	err = e.withOutboxWrite(func() error {
		var txErr error
		res, txErr = batchDB.ApplyRemoteBatchTx(ctx, []storage.BatchApplyItem{item})
		if txErr == nil && item.RelayEvent != nil && item.RelayEvent.SeqID > 0 {
			e.outboxRing.Push(*item.RelayEvent)
		}
		return txErr
	})
	if err != nil {
		return err
	}
	if res.Applied == 0 || res.ConcurrentSkipped > 0 {
		return fmt.Errorf("repair condition did not allow retry for %s", retryEvt.PKValue)
	}
	if item.RelayEvent != nil && item.RelayEvent.SeqID > 0 {
		e.fireOutboxHook(*item.RelayEvent)
	}
	return nil
}

// DismissDLQ marks a DLQ record as intentionally skipped by operator.
func (e *NodeEngine) DismissDLQ(ctx context.Context, dlqID string) error {
	rec, err := e.db.GetDLQ(ctx, dlqID)
	if err != nil || rec == nil {
		return fmt.Errorf("dlq record %q not found", dlqID)
	}
	return e.db.UpdateDLQStatus(ctx, dlqID, "DISMISSED", rec.RetryCount, rec.ErrorMsg)
}

// snapshotFloorHLC returns the safe baseline HLC stamped on bootstrapped snapshot rows:
// prefers page.SnapshotHLC if supplied by source, otherwise uses a minimal floor timestamp (PhysicalMS=1)
// instead of target's clock.Now() so concurrent in-flight source increments (T > 1) are NEVER dropped as stale!
func snapshotFloorHLC(page *model.SnapshotPage, originNodeID string) hlc.Timestamp {
	if page != nil && !page.SnapshotHLC.IsZero() {
		return page.SnapshotHLC
	}
	return hlc.Timestamp{PhysicalMS: 1, Logical: 0, NodeID: originNodeID}
}

var ErrSnapshotConfigChanged = errors.New("snapshot configuration changed")

func snapshotRowVersion(page *model.SnapshotPage, pk, origin string, level int, legacyFloor hlc.Timestamp) model.SnapshotRowVersion {
	if page.Boundary == nil {
		return model.SnapshotRowVersion{HLC: legacyFloor, OriginNode: origin, OriginLevel: level}
	}
	if version, ok := page.RowVersions[pk]; ok && !version.HLC.IsZero() {
		if version.OriginNode == "" {
			version.OriginNode, version.OriginLevel = origin, level
		}
		return version
	}
	// An untracked row has no synchronization version yet. Its next real
	// event must be able to win even if it originated on a different node.
	return model.SnapshotRowVersion{HLC: snapshotFloorHLC(nil, origin), OriginNode: origin, OriginLevel: level}
}

func snapshotEventID(page *model.SnapshotPage, pk string) string {
	if page.Boundary != nil {
		return "snap-" + uuid.NewSHA1(uuid.NameSpaceOID, []byte(page.Boundary.ID+"\x00"+page.TableName+"\x00"+pk)).String()
	}
	return "snap-" + uuid.NewString()
}

func snapshotColumnStamps(rule *rules.SyncRule, row map[string]any, version model.SnapshotRowVersion) map[string]conflict.ColStamp {
	if rule.ConflictStrategy != rules.ConflictFieldMerge {
		return nil
	}
	stamps := buildColStamps(row, version.HLC, version.OriginNode, version.OriginLevel)
	for col := range row {
		if stamp, ok := version.ColStamps[col]; ok {
			stamps[col] = stamp
		}
	}
	return stamps
}

// SnapshotClockDriftError reports that a snapshot page carries a future HLC timestamp
// exceeding the receiver's maximum allowed clock drift, so applying it would poison
// persisted _sync_row_meta versions and block subsequent normal incremental writes.
type SnapshotClockDriftError struct {
	SourceNodeID string
	TableName    string
	SnapshotHLC  hlc.Timestamp
	Drift        time.Duration
	MaxDrift     time.Duration
}

func (e *SnapshotClockDriftError) Error() string {
	src := e.SourceNodeID
	if src == "" && e.SnapshotHLC.NodeID != "" {
		src = e.SnapshotHLC.NodeID
	}
	return fmt.Sprintf(
		"snapshot initialization rejected: source node %q clock is ahead by %s (exceeds max drift %s, table=%s, snapshot_hlc=%s); synchronize host clocks and retry",
		src, e.Drift.Truncate(time.Second), e.MaxDrift.Truncate(time.Second), e.TableName, e.SnapshotHLC.String(),
	)
}

func (e *NodeEngine) validateSnapshotHLC(page *model.SnapshotPage, originNodeID string) (hlc.Timestamp, error) {
	snapTS := snapshotFloorHLC(page, originNodeID)
	for _, version := range page.RowVersions {
		if hlc.Compare(version.HLC, snapTS) > 0 {
			snapTS = version.HLC
		}
		for _, stamp := range version.ColStamps {
			if hlc.Compare(stamp.HLC, snapTS) > 0 {
				snapTS = stamp.HLC
			}
		}
	}
	if !snapTS.IsZero() {
		if exceeds, drift, maxDrift := e.Clock().CheckFutureDrift(snapTS); exceeds {
			tableName := ""
			if page != nil {
				tableName = page.TableName
			}
			return hlc.Timestamp{}, &SnapshotClockDriftError{
				SourceNodeID: originNodeID,
				TableName:    tableName,
				SnapshotHLC:  snapTS,
				Drift:        drift,
				MaxDrift:     maxDrift,
			}
		}
	}
	return snapTS, nil
}

// ApplySnapshotPage idempotently loads a snapshot page into the local DB (used during initial bootstrap).
func (e *NodeEngine) ApplySnapshotPage(ctx context.Context, page *model.SnapshotPage, originNodeID string, originLevel int) (committed int, err error) {
	writeStart := e.sidecarWrite.Load()
	defer func() { e.observeSidecarWrite(writeStart, committed > 0, err) }()
	if page == nil {
		return 0, nil
	}
	if page.Boundary != nil {
		if page.Boundary.SourceNodeID != originNodeID || page.Boundary.TargetNodeID != e.nodeID || page.Boundary.ID == "" || page.Boundary.NodeEpoch == "" {
			return 0, fmt.Errorf("invalid snapshot source boundary")
		}
		e.reloadMu.Lock()
		defer e.reloadMu.Unlock()
		cfg, rule, digest := e.SnapshotRule(page.TableName)
		if cfg != nil && cfg.IsGraphMode() && (rule == nil || !rule.Enabled) {
			if r, ok := e.resolveApplyRule(ctx, cfg, model.SyncEvent{TableName: page.TableName, PKColumn: page.PKColumn}); ok {
				rule = r
			}
		}
		if cfg != nil && cfg.Version < page.Boundary.ConfigVersion && e.PersistedConfigVersion() <= page.Boundary.ConfigVersion {
			return 0, &model.ConfigStaleError{NodeID: e.nodeID, TableName: page.TableName, LocalVersion: cfg.Version, RequiredVersion: page.Boundary.ConfigVersion}
		}
		if cfg == nil || rule == nil || !rule.Enabled || rule.PrimaryKey != page.PKColumn ||
			cfg.Version != page.Boundary.ConfigVersion || digest != page.Boundary.ConfigDigest ||
			e.PersistedConfigVersion() > cfg.Version {
			return 0, fmt.Errorf("%w for %s on %s", ErrSnapshotConfigChanged, page.TableName, e.nodeID)
		}
	}
	// Reject runaway future snapshot HLC BEFORE touching any business row, _sync_row_meta, or local clock.
	snapTS, err := e.validateSnapshotHLC(page, originNodeID)
	if err != nil {
		return 0, err
	}
	if len(page.Rows) == 0 {
		return 0, nil
	}
	cfgNow := e.Config()
	rule, ok := e.resolveApplyRule(ctx, cfgNow, model.SyncEvent{TableName: page.TableName, PKColumn: page.PKColumn})
	if !ok {
		return 0, fmt.Errorf("no rule for snapshot table %s", page.TableName)
	}
	if batchDB, ok := e.db.(storage.BatchCapableAdapter); ok {
		return e.applySnapshotPageBatch(ctx, batchDB, rule, page, originNodeID, originLevel, snapTS)
	}
	applied := 0
	if !snapTS.IsZero() {
		e.Clock().Update(snapTS)
	}
	for _, row := range page.Rows {
		pkVal := reconcile.ExtractPKValue(row, page.PKColumn)
		unlock := e.lockApplyKeys([]string{page.TableName + "\x00" + pkVal})
		existingMeta, err := e.db.GetRowMeta(ctx, page.TableName, pkVal)
		if err != nil {
			unlock()
			return applied, err
		}
		// Never let an initial snapshot overwrite a row that already has a newer incremental HLC!
		if existingMeta != nil && !existingMeta.LastHLC.IsZero() {
			unlock()
			continue
		}
		liveRow, err := e.db.GetRowByPK(ctx, page.TableName, page.PKColumn, pkVal)
		if err != nil {
			unlock()
			return applied, err
		}
		if liveRow != nil {
			unlock()
			continue
		}
		rowOwner := ""
		if page.RowOwners != nil {
			rowOwner = page.RowOwners[pkVal]
		}
		if rowOwner == "" && rule.ScopeType == rules.ScopeSubtreeRouted {
			rowOwner = e.ResolveRowOwner(ctx, rule, row, existingMeta, false)
		}
		version := snapshotRowVersion(page, pkVal, originNodeID, originLevel, snapTS)
		if version.OriginPriority == 0 && cfgNow != nil && cfgNow.IsGraphMode() && cfgNow.Graph != nil {
			if srcNode, ok := cfgNow.Graph.GetNode(version.OriginNode); ok && srcNode != nil {
				version.OriginPriority = srcNode.Priority
			}
		}
		evt := model.SyncEvent{
			EventID:        snapshotEventID(page, pkVal),
			TableName:      page.TableName,
			Op:             model.OpRepairUpsert,
			PKColumn:       page.PKColumn,
			PKValue:        pkVal,
			OwnerNodeID:    rowOwner,
			OriginNodeID:   originNodeID,
			OriginLevel:    originLevel,
			OriginPriority: version.OriginPriority,
			HLC:            version.HLC,
			AfterData:      row,
			ExpectedAbsent: true,
			CreatedAt:      time.Now(),
		}
		filtered, err := e.filterTargetSchema(ctx, rule, page.TableName, row)
		if err != nil {
			unlock()
			return applied, fmt.Errorf("snapshot schema mismatch on %s pk=%s: %w", page.TableName, pkVal, err)
		}
		meta := &conflict.RowMeta{
			TableName:          page.TableName,
			PKValue:            pkVal,
			LastHLC:            version.HLC,
			LastOriginNode:     version.OriginNode,
			LastOriginLevel:    version.OriginLevel,
			LastOriginPriority: version.OriginPriority,
			LastEventID:        evt.EventID,
			ColStamps:          snapshotColumnStamps(rule, filtered, version),
			OwnerNodeID:        rowOwner,
		}
		already, err := e.db.ApplyRemoteEventTx(ctx, evt, string(conflict.ActionApplyRemote), filtered, meta)
		unlock()
		if err != nil {
			return applied, err
		}
		if !already {
			applied++
			e.appliedCountDelta.Add(1)
		}
	}
	if applied > 0 && e.isLookupTable(page.TableName) {
		e.ClearOwnerLookupCache(page.TableName)
	}
	return applied, nil
}

// SidecarRetentionConfig configures bounded-growth chunked GC windows across all 5 prunable sidecar tables.
// Zero durations skip pruning that specific table; OutboxMaxRetention == 0 preserves strict zero-loss guarantees.
type SidecarRetentionConfig struct {
	OutboxRetention       time.Duration
	OutboxMaxRetention    time.Duration
	AppliedRetention      time.Duration
	ConflictRetention     time.Duration
	DLQRetention          time.Duration
	TombstoneRetention    time.Duration
	ChunkSize             int
	ReclaimSpace          bool
	SkipOutbox            bool
	AllowForceOutboxPrune func() bool
}

// PruneSidecarSafe executes watermark-bounded, chunked anti-lock cleanup across all prunable sidecar tables:
// _sync_outbox, _sync_applied_events, _sync_conflicts (AUTO_RESOLVED/RESOLVED only),
// _sync_dlq (RETRIED/DISMISSED only), and _sync_row_meta (deleted-row tombstones only).
// Strict ZERO DATA LOSS: no outbox event above the minimum confirmed watermark (max(push, peer_pull_ack))
// across all configured neighbors (including offline and ssh_bastion pull-driven peers) is deleted unless
// OutboxMaxRetention > 0 is explicitly configured as a zombie-peer hard cap.
func (e *NodeEngine) PruneSidecarSafe(ctx context.Context, retention SidecarRetentionConfig) (report storage.SidecarPruneReport, pruneErr error) {
	defer func() { e.RecordSidecarCapacityError(pruneErr) }()
	cfg := e.Config()
	var safeMaxOutboxSeq int64
	var zombieGuardSeq int64
	var graphLagCutoff time.Time
	var graphLagMaxSeq int64
	var graphHasNonLagEdge bool
	peerConfirmed := make(map[string]int64)
	// Compute peer confirmation watermarks whenever we prune outbox OR need zombieGuardSeq for applied/tombstone GC.
	// When SkipOutbox==true, safeMaxOutboxSeq stays 0 and OutboxBefore stays zero, while zombieGuardSeq still reflects
	// real peer confirmations instead of defaulting to 0 (which caused full _sync_outbox scans & blocked applied/tombstone GC!).
	needConfirmation := !retention.SkipOutbox || retention.AppliedRetention > 0 || retention.TombstoneRetention > 0
	if needConfirmation {
		if cfg != nil && cfg.IsGraphMode() && cfg.Graph != nil {
			nonLagMin, slowest, allMin, _, totalTracked, lagCutoff, err := e.outboxConfirmationGraph(ctx, cfg, peerConfirmed)
			if err != nil {
				return report, err
			}
			if totalTracked == 0 {
				// True pure-sink node (0 outgoing edges): all expired outbox rows are safe to prune.
				seq, err := e.db.MaxOutboxSeq(ctx)
				if err != nil {
					return report, err
				}
				zombieGuardSeq = max(0, seq)
				if !retention.SkipOutbox {
					safeMaxOutboxSeq = zombieGuardSeq
				}
			} else {
				// CRITICAL ZERO-LOSS INVARIANT:
				// Normal non-force GC MUST ALWAYS be bounded by allMin (minimum across ALL tracked edges, including lagging ones),
				// so lagging edges NEVER lose events silently without OUTBOX_FORCE_PRUNED gap evidence!
				zombieGuardSeq = max(0, allMin)
				if !retention.SkipOutbox {
					safeMaxOutboxSeq = zombieGuardSeq
					graphHasNonLagEdge = slowest != ""
					if !lagCutoff.IsZero() {
						graphLagCutoff = lagCutoff
						// Per-edge lag force pruning is strictly bounded by nonLagMin when ANY healthy / strict-zero-loss
						// sibling edge exists (slowest != ""), and is unbounded ONLY when EVERY tracked edge exceeded its
						// MaxLagRetentionHours bound (!graphHasNonLagEdge).
						if graphHasNonLagEdge {
							graphLagMaxSeq = max(0, nonLagMin)
						}
					}
				}
			}
		} else if cfg != nil && cfg.Topology != nil {
			seq, slowest, err := e.outboxConfirmation(ctx, cfg, peerConfirmed)
			if err == nil && slowest == "" {
				seq, err = e.db.MaxOutboxSeq(ctx)
			}
			if err != nil {
				return report, err
			}
			zombieGuardSeq = max(0, seq)
			if !retention.SkipOutbox {
				safeMaxOutboxSeq = zombieGuardSeq
			}
		}
	}

	now := time.Now()
	policy := storage.SidecarPrunePolicy{
		MaxOutboxSeq: safeMaxOutboxSeq,
		ChunkSize:    retention.ChunkSize,
		ReclaimSpace: retention.ReclaimSpace,
	}
	if !retention.SkipOutbox && retention.OutboxRetention > 0 {
		policy.OutboxBefore = now.Add(-retention.OutboxRetention)
	}
	allowForce := func() bool {
		return !e.SidecarWriteStatus().Active && (retention.AllowForceOutboxPrune == nil || retention.AllowForceOutboxPrune())
	}
	buildGaps := func(removed []model.SyncEvent) []model.HistoryGapRecord {
		gaps := e.forcePrunedOutboxGaps(cfg, peerConfirmed, removed)
		if len(gaps) > 0 {
			// Immediately mark openHistoryGaps > 0 and clear outboxRing BEFORE the chunk commits
			// so concurrent /pull requests during multi-chunk force-GC cannot miss the new gap!
			e.openHistoryGaps.Add(int64(len(gaps)))
			e.outboxRing.Reset()
		}
		return gaps
	}
	var globalForceCutoff time.Time
	if !retention.SkipOutbox && retention.OutboxMaxRetention > 0 {
		globalForceCutoff = now.Add(-retention.OutboxMaxRetention)
	}
	// Decide force-prune passes while strictly distinguishing:
	// - hasNonLagEdge && graphLagMaxSeq == 0 -> FORBID per-edge force prune (a strict zero-loss / healthy edge is still at seq=0!)
	// - !hasNonLagEdge -> all tracked edges exceeded MaxLagRetentionHours -> unbounded force prune at graphLagCutoff
	// - hasNonLagEdge && graphLagMaxSeq > 0 -> bounded force prune at (graphLagCutoff, seq <= graphLagMaxSeq)
	lagForceEligible := !retention.SkipOutbox && !graphLagCutoff.IsZero() && (!graphHasNonLagEdge || graphLagMaxSeq > 0)
	var prePassPolicy *storage.SidecarPrunePolicy
	var forceCutoff time.Time
	var forceMaxSeq int64
	switch {
	case globalForceCutoff.IsZero() && lagForceEligible:
		forceCutoff = graphLagCutoff
		forceMaxSeq = graphLagMaxSeq
	case !globalForceCutoff.IsZero() && !lagForceEligible:
		forceCutoff = globalForceCutoff
		forceMaxSeq = 0
	case !globalForceCutoff.IsZero() && lagForceEligible:
		if !graphHasNonLagEdge {
			// Both unbounded -> take the more recent (stricter retention) cutoff.
			forceCutoff = globalForceCutoff
			if graphLagCutoff.After(forceCutoff) {
				forceCutoff = graphLagCutoff
			}
			forceMaxSeq = 0
		} else if graphLagCutoff.After(globalForceCutoff) {
			// Bounded per-edge lag cutoff is stricter than global cap: run a bounded pre-pass up to graphLagMaxSeq
			// so healthy/zero-loss sibling edges are protected, then run global OutboxMaxRetention pass!
			prePassPolicy = &storage.SidecarPrunePolicy{
				ForceOutboxBefore:     graphLagCutoff,
				ForceMaxOutboxSeq:     graphLagMaxSeq,
				AllowForceOutboxPrune: allowForce,
				BuildOutboxGaps:       buildGaps,
				ChunkSize:             retention.ChunkSize,
			}
			forceCutoff = globalForceCutoff
			forceMaxSeq = 0
		} else {
			forceCutoff = globalForceCutoff
			forceMaxSeq = 0
		}
	}
	if !forceCutoff.IsZero() && allowForce() {
		policy.ForceOutboxBefore = forceCutoff
		policy.ForceMaxOutboxSeq = forceMaxSeq
		policy.AllowForceOutboxPrune = allowForce
		policy.BuildOutboxGaps = buildGaps
	}
	if retention.AppliedRetention > 0 {
		policy.AppliedBefore = now.Add(-retention.AppliedRetention)
	}
	if retention.ConflictRetention > 0 {
		policy.ConflictBefore = now.Add(-retention.ConflictRetention)
	}
	if retention.DLQRetention > 0 {
		policy.DLQBefore = now.Add(-retention.DLQRetention)
	}
	if retention.TombstoneRetention > 0 {
		policy.TombstoneBefore = now.Add(-retention.TombstoneRetention)
	}

	// 30-day offline zombie-resurrection guard (fail closed on DB error!):
	// Never prune _sync_applied_events or _sync_row_meta tombstones newer than the oldest unconfirmed
	// outbox event still retained for a lagging/offline peer. Prefer timezone-immune OutboxStatsAdapter
	// (UNIX_TIMESTAMP(MIN(created_at))) over raw FetchOutboxAfter TIMESTAMP scans so non-UTC MySQL
	// @@session.time_zone vs UTC DSN never shifts unconfirmedFloor into the future!
	var unconfirmedFloor time.Time
	if statsDB, ok := e.db.(storage.OutboxStatsAdapter); ok {
		stats, stErr := statsDB.UnconfirmedOutboxStats(ctx, zombieGuardSeq)
		if stErr != nil {
			return storage.SidecarPruneReport{}, fmt.Errorf("check oldest unconfirmed outbox event for GC guard: %w", stErr)
		}
		if stats.Rows > 0 && !stats.Oldest.IsZero() {
			unconfirmedFloor = stats.Oldest
		}
	} else {
		unconfirmed, uncErr := e.db.FetchOutboxAfter(ctx, zombieGuardSeq, 1)
		if uncErr != nil {
			return storage.SidecarPruneReport{}, fmt.Errorf("check oldest unconfirmed outbox event for GC guard: %w", uncErr)
		}
		if len(unconfirmed) > 0 && !unconfirmed[0].CreatedAt.IsZero() {
			unconfirmedFloor = unconfirmed[0].CreatedAt
		}
	}
	if !unconfirmedFloor.IsZero() {
		if !policy.AppliedBefore.IsZero() && policy.AppliedBefore.After(unconfirmedFloor) {
			policy.AppliedBefore = unconfirmedFloor
		}
		if !policy.TombstoneBefore.IsZero() && policy.TombstoneBefore.After(unconfirmedFloor) {
			policy.TombstoneBefore = unconfirmedFloor
		}
	}

	if ext, ok := e.db.(storage.ExtendedPruneAdapter); ok {
		var preOutboxDeleted int64
		if prePassPolicy != nil && allowForce() {
			preRep, preErr := ext.PruneSidecar(ctx, *prePassPolicy)
			preOutboxDeleted = preRep.OutboxDeleted
			if preOutboxDeleted > 0 {
				e.outboxRing.Reset()
				e.openHistoryGaps.Store(int64(storage.CountOpenHistoryGaps(ctx, e.db)))
			}
			if preErr != nil {
				return preRep, preErr
			}
		}
		rep, err := ext.PruneSidecar(ctx, policy)
		rep.OutboxDeleted += preOutboxDeleted
		if rep.OutboxDeleted > 0 {
			// Invalidate RAM outboxRing so pruned rows can never be resurrected from cache!
			e.outboxRing.Reset()
		}
		if rep.AppliedDeleted > 0 {
			e.invalidateAppliedCountCache()
		}
		if (!policy.ForceOutboxBefore.IsZero() || prePassPolicy != nil) && rep.OutboxDeleted > 0 {
			e.openHistoryGaps.Store(int64(storage.CountOpenHistoryGaps(ctx, e.db)))
		}
		return rep, err
	}
	outDel, appDel, err := e.db.PruneHistory(ctx, policy.MaxOutboxSeq, policy.OutboxBefore, policy.AppliedBefore)
	if outDel > 0 {
		e.outboxRing.Reset()
	}
	if appDel > 0 {
		e.invalidateAppliedCountCache()
	}
	return storage.SidecarPruneReport{
		OutboxDeleted:  outDel,
		AppliedDeleted: appDel,
	}, err
}

func (e *NodeEngine) forcePrunedOutboxGaps(cfg *model.ClusterConfig, peerConfirmed map[string]int64, removed []model.SyncEvent) []model.HistoryGapRecord {
	var gaps []model.HistoryGapRecord
	if cfg != nil && cfg.IsGraphMode() && cfg.Graph != nil {
		outByKey := make(map[string]topology.DirectedEdgeView)
		for _, ov := range cfg.Graph.LogicalOutEdges(e.nodeID) {
			if ov.Edge != nil {
				outByKey[storage.EdgeCheckpointKey(ov.Edge.ID)] = ov
			}
		}
		keys := make([]string, 0, len(peerConfirmed))
		for k := range peerConfirmed {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, ck := range keys {
			confirmed := peerConfirmed[ck]
			ov, ok := outByKey[ck]
			if !ok || ov.Edge == nil {
				continue
			}
			var first, last int64
			tables := make(map[string]bool)
			for _, evt := range removed {
				if evt.SeqID <= confirmed {
					continue
				}
				// Preserve cross-version events conservatively; test current-version routability via projectEventForEdge
				// with allowDisabled=true so paused edges that already synced still record OUTBOX_FORCE_PRUNED gaps!
				if evt.ConfigVersion == cfg.Version {
					if _, routable := e.projectEventForEdge(cfg, ov.Edge.ID, ov.ToNodeID, evt, true); !routable {
						continue
					}
				}
				if first == 0 {
					first = evt.SeqID
				}
				last = evt.SeqID
				tables[evt.TableName] = true
			}
			if last == 0 {
				continue
			}
			affected := make([]string, 0, len(tables))
			for table := range tables {
				affected = append(affected, table)
			}
			sort.Strings(affected)
			gaps = append(gaps, model.HistoryGapRecord{
				NodeID: e.nodeID, SourceEpoch: e.nodeEpoch, PeerID: ov.ToNodeID, EdgeID: ov.Edge.ID,
				Kind: model.GapKindOutboxForcePruned, Status: model.GapStatusOpen,
				ExpectedPos: fmt.Sprintf("seq:%d", confirmed), ActualPos: fmt.Sprintf("seq:%d", last),
				RemovedFromSeq: first, RemovedThroughSeq: last, AffectedTables: affected,
				Message: fmt.Sprintf("Outbox 强制清理删除了连线 %s（目标 %s）未确认的事件，首尾删除序号为 %d 和 %d", ov.Edge.ID, ov.ToNodeID, first, last),
			})
		}
		return gaps
	}
	for peerID, confirmed := range peerConfirmed {
		var first, last int64
		tables := make(map[string]bool)
		for _, evt := range removed {
			if evt.SeqID <= confirmed {
				continue
			}
			rule, _ := e.GetRule(evt.TableName)
			// A cross-version event can produce a new route or a revoke. Keep its evidence
			// even when the original route differs from the current rule.
			if rule != nil && evt.ConfigVersion == cfg.Version &&
				!rules.ShouldRouteEventToNeighbor(cfg.Topology, rule, e.nodeID, peerID, evt.Op,
					evt.OwnerNodeID, evt.OriginNodeID, evt.ReceivedFrom, evt.TargetNodes, evt.Hops) {
				continue
			}
			if first == 0 {
				first = evt.SeqID
			}
			last = evt.SeqID
			tables[evt.TableName] = true
		}
		if last == 0 {
			continue
		}
		affected := make([]string, 0, len(tables))
		for table := range tables {
			affected = append(affected, table)
		}
		sort.Strings(affected)
		gaps = append(gaps, model.HistoryGapRecord{
			NodeID: e.nodeID, SourceEpoch: e.nodeEpoch, PeerID: peerID,
			Kind: model.GapKindOutboxForcePruned, Status: model.GapStatusOpen,
			ExpectedPos: fmt.Sprintf("seq:%d", confirmed), ActualPos: fmt.Sprintf("seq:%d", last),
			RemovedFromSeq: first, RemovedThroughSeq: last, AffectedTables: affected,
			Message: fmt.Sprintf("Outbox 强制清理删除了对端 %s 未确认的事件，首尾删除序号为 %d 和 %d", peerID, first, last),
		})
	}
	return gaps
}
func (e *NodeEngine) invalidateAppliedCountCache() {
	e.appliedCountMu.Lock()
	e.appliedCountAt = time.Time{}
	e.appliedCountMu.Unlock()
}

func (e *NodeEngine) getAppliedCountCached(ctx context.Context) int64 {
	const appliedCountTTL = 60 * time.Second
	e.appliedCountMu.Lock()
	if !e.appliedCountAt.IsZero() && time.Since(e.appliedCountAt) < appliedCountTTL {
		v := e.appliedCountBase + e.appliedCountDelta.Load()
		e.appliedCountMu.Unlock()
		if v < 0 {
			return 0
		}
		return v
	}
	fallback := e.appliedCountBase + e.appliedCountDelta.Load()
	e.appliedCountMu.Unlock()

	// Run CountAppliedEvents outside appliedCountMu via singleflight so slow COUNT(*) queries on
	// large _sync_applied_events tables never stall concurrent /health or /metrics scrapes!
	val, err, _ := e.appliedCountSF.Do("applied_count", func() (any, error) {
		qCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		cnt, qErr := e.db.CountAppliedEvents(qCtx)
		if qErr != nil {
			return int64(0), qErr
		}
		e.appliedCountMu.Lock()
		e.appliedCountBase = cnt
		e.appliedCountDelta.Store(0)
		e.appliedCountAt = time.Now()
		e.appliedCountMu.Unlock()
		return cnt, nil
	})
	if err != nil {
		if fallback < 0 {
			return 0
		}
		return fallback
	}
	return val.(int64)
}

func (e *NodeEngine) decPendingConflicts() {
	for {
		cur := e.pendingConflicts.Load()
		if cur <= 0 {
			return
		}
		if e.pendingConflicts.CompareAndSwap(cur, cur-1) {
			return
		}
	}
}

func (e *NodeEngine) hasPendingConflicts(ctx context.Context) bool {
	if cur := e.pendingConflicts.Load(); cur >= 0 {
		return cur > 0
	}
	cnt, err := e.db.CountPendingConflicts(ctx)
	if err != nil {
		return true
	}
	e.pendingConflicts.Store(cnt)
	return cnt > 0
}

// PruneHistorySafe deletes expired _sync_outbox & _sync_applied_events rows while strictly guaranteeing
// ZERO DATA LOSS: no outbox event above the minimum confirmed watermark (max(push, peer_pull_ack))
// across all configured neighbors (including offline and ssh_bastion pull-driven peers!) is ever deleted.
func (e *NodeEngine) PruneHistorySafe(ctx context.Context, outboxRetention, appliedRetention time.Duration) (int64, int64, error) {
	rep, err := e.PruneSidecarSafe(ctx, SidecarRetentionConfig{
		OutboxRetention:  outboxRetention,
		AppliedRetention: appliedRetention,
	})
	return rep.OutboxDeleted, rep.AppliedDeleted, err
}

// RuntimeStats collects live health and performance metrics for this node.
func (e *NodeEngine) RuntimeStats(ctx context.Context) model.NodeRuntimeStats {
	cfg := e.Config()
	stats := model.NodeRuntimeStats{
		NodeID:         e.nodeID,
		Driver:         e.db.DriverName(),
		CaptureMode:    string(e.capture.Mode()),
		FailoverActive: e.failoverFlag.Load(),
		HLC:            e.Clock().Current().String(),
	}
	capture, _ := e.CaptureReadiness()
	stats.Capture = &capture
	e.failoverViaMu.RLock()
	stats.FailoverVia = e.failoverVia
	e.failoverViaMu.RUnlock()

	if cfg != nil {
		stats.ConfigVersion = cfg.Version
		if dig, actAt := e.ConfigActivationMeta(); dig != "" || !actAt.IsZero() {
			stats.ConfigDigest = dig
			if !actAt.IsZero() {
				ts := actAt
				stats.ConfigActivatedAt = &ts
			}
		}
		if cfg.IsGraphMode() && cfg.Graph != nil {
			if gn, ok := cfg.Graph.GetNode(e.nodeID); ok && gn != nil {
				stats.Name = gn.Name
				stats.Role = gn.Role
				stats.Level = gn.LegacyLevel
				stats.Priority = gn.Priority
				stats.NetworkZone = gn.NetworkZone
				stats.GroupID = gn.GroupID
				pos := gn.Position
				stats.Position = &pos
				stats.ParentID = gn.LegacyParentID
				stats.Endpoint = gn.Endpoint
				stats.Online = gn.Online
				stats.ConfiguredOnline = gn.Online
				stats.Reachable = true
				if gn.Online {
					stats.Status = model.NodeStatusOnline
				} else {
					stats.Status = model.NodeStatusPaused
				}
			}
		} else if cfg.Topology != nil {
			if n, ok := cfg.Topology.Get(e.nodeID); ok {
				stats.Name = n.Name
				stats.Role = n.Role
				stats.Level = n.Level
				stats.ParentID = n.ParentID
				stats.Path = n.Path
				stats.Endpoint = n.Endpoint
				stats.TransportMode = string(n.TransportMode)
				stats.Online = n.Online
				stats.ConfiguredOnline = n.Online
				stats.Reachable = true
				if n.Online {
					stats.Status = model.NodeStatusOnline
				} else {
					stats.Status = model.NodeStatusPaused
				}
			}
		}
	}
	stats.OutboxSeq, _ = e.db.MaxOutboxSeq(ctx)
	stats.AppliedCount = e.getAppliedCountCached(ctx)
	if pendC, err := e.db.CountPendingConflicts(ctx); err == nil {
		stats.PendingConflicts = pendC
		e.pendingConflicts.Store(pendC)
	}
	stats.PendingDLQ, _ = e.db.CountPendingDLQ(ctx)
	stats.OpenHistoryGaps = int(e.openHistoryGaps.Load())
	stats.SchemaExtraColsDroppedTotal = e.SchemaExtraColsDroppedTotal()
	stats.RawCapturePausedNoRules = e.RawCapturePausedNoRules()
	stats.RawCaptureUnmatchedDiscarded = e.RawCaptureUnmatchedDiscardedTotal()
	stats.AvgLatencyMS, stats.LatencySamples = e.latencySnapshot()
	if ts := e.lastSyncUnix.Load(); ts > 0 {
		stats.LastSyncAt = time.UnixMilli(ts)
	}
	return stats
}

const (
	// latencyWindowSize caps the sliding average to the most recent live events so historical catch-up spikes decay naturally.
	latencyWindowSize = 64
	// maxRealtimeLatencyMS filters out >60s offline backlog replays and severe cross-machine NTP clock skew from live lag.
	maxRealtimeLatencyMS = 60_000
)

func (e *NodeEngine) recordLatencySample(latMS int64) {
	if latMS < 0 || latMS > maxRealtimeLatencyMS {
		return
	}
	e.latencyMu.Lock()
	if e.latencyFill == latencyWindowSize {
		e.latencySum -= e.latencyBuf[e.latencyPos]
	} else {
		e.latencyFill++
	}
	e.latencyBuf[e.latencyPos] = latMS
	e.latencySum += latMS
	e.latencyPos = (e.latencyPos + 1) % latencyWindowSize
	e.latencyMu.Unlock()
}

func (e *NodeEngine) recordLatencySamples(samples []int64) {
	if len(samples) == 0 {
		return
	}
	e.latencyMu.Lock()
	for _, latMS := range samples {
		if latMS < 0 || latMS > maxRealtimeLatencyMS {
			continue
		}
		if e.latencyFill == latencyWindowSize {
			e.latencySum -= e.latencyBuf[e.latencyPos]
		} else {
			e.latencyFill++
		}
		e.latencyBuf[e.latencyPos] = latMS
		e.latencySum += latMS
		e.latencyPos = (e.latencyPos + 1) % latencyWindowSize
	}
	e.latencyMu.Unlock()
}

func (e *NodeEngine) latencySnapshot() (avgMS int64, samples int64) {
	e.latencyMu.Lock()
	fill := e.latencyFill
	sum := e.latencySum
	e.latencyMu.Unlock()
	if fill <= 0 {
		return 0, 0
	}
	return sum / int64(fill), int64(fill)
}

func diffColumns(before, after map[string]any) []string {
	if before == nil {
		return allKeys(after)
	}
	var changed []string
	for k, av := range after {
		bv, exists := before[k]
		if !exists {
			changed = append(changed, k)
			continue
		}
		if (bv == nil) != (av == nil) {
			changed = append(changed, k)
			continue
		}
		if bv == nil && av == nil {
			continue
		}
		if bs, okB := bv.(string); okB {
			if as, okA := av.(string); okA {
				if bs != as {
					changed = append(changed, k)
				}
				continue
			}
		}
		if bb, okB := bv.([]byte); okB {
			if ab, okA := av.([]byte); okA {
				if string(bb) != string(ab) {
					changed = append(changed, k)
				}
				continue
			}
		}
		if reconcile.CanonicalValue(bv) != reconcile.CanonicalValue(av) {
			changed = append(changed, k)
		}
	}
	sort.Strings(changed)
	return changed
}

func allKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func buildColStamps(data map[string]any, ts hlc.Timestamp, origin string, level int) map[string]conflict.ColStamp {
	stamps := make(map[string]conflict.ColStamp, len(data))
	for k := range data {
		stamps[k] = conflict.ColStamp{HLC: ts, OriginNode: origin, OriginLevel: level}
	}
	return stamps
}
