package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/singleflight"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

// DemoBusinessTablesDDL defines realistic enterprise business tables used in both the live demo and integration tests.
var DemoBusinessTablesDDL = []string{
	`CREATE TABLE IF NOT EXISTS biz_work_orders (
		order_id TEXT PRIMARY KEY,
		station_id TEXT NOT NULL,
		title TEXT NOT NULL,
		status TEXT NOT NULL,
		amount REAL NOT NULL DEFAULT 0,
		notes TEXT NOT NULL DEFAULT '',
		local_cache_tag TEXT NOT NULL DEFAULT '',
		updated_by TEXT NOT NULL DEFAULT ''
	);`,
	`CREATE TABLE IF NOT EXISTS biz_device_telemetry (
		device_id TEXT PRIMARY KEY,
		station_id TEXT NOT NULL,
		metric_name TEXT NOT NULL,
		metric_value REAL NOT NULL DEFAULT 0,
		health_status TEXT NOT NULL DEFAULT 'OK',
		updated_by TEXT NOT NULL DEFAULT ''
	);`,
	`CREATE TABLE IF NOT EXISTS biz_pricing_policy (
		policy_id TEXT PRIMARY KEY,
		org_id TEXT NOT NULL,
		product_name TEXT NOT NULL,
		unit_price REAL NOT NULL DEFAULT 0,
		effective_date TEXT NOT NULL DEFAULT ''
	);`,
	`CREATE TABLE IF NOT EXISTS sys_dict (
		dict_key TEXT PRIMARY KEY,
		dict_group TEXT NOT NULL,
		dict_value TEXT NOT NULL,
		remark TEXT NOT NULL DEFAULT ''
	);`,
	`CREATE TABLE IF NOT EXISTS biz_finance_audit (
		audit_id TEXT PRIMARY KEY,
		station_id TEXT NOT NULL,
		subject TEXT NOT NULL,
		amount REAL NOT NULL DEFAULT 0,
		approval_state TEXT NOT NULL DEFAULT 'PENDING',
		remark TEXT NOT NULL DEFAULT ''
	);`,
	`CREATE TABLE IF NOT EXISTS local_audit_logs (
		log_id TEXT PRIMARY KEY,
		node_id TEXT NOT NULL,
		message TEXT NOT NULL
	);`,
}

// DefaultDemoRules returns a comprehensive rule set demonstrating every TreeSync capability.
func DefaultDemoRules() []*rules.SyncRule {
	return []*rules.SyncRule{
		{
			ID:                   "rule-work-orders",
			Name:                 "工单双向选择同步（字段合并 + 过滤草稿 + 排除本地缓存列）",
			TableName:            "biz_work_orders",
			Enabled:              true,
			PrimaryKey:           "order_id",
			ScopeType:            rules.ScopeSubtreeRouted,
			OwnerColumn:          "station_id",
			CascadeToDescendants: false,
			Direction:            rules.DirectionBidirectional,
			ExcludeColumns:       []string{"local_cache_tag"},
			RowFilters: []rules.FilterCondition{
				{Column: "status", Op: "!=", Value: "LOCAL_DRAFT"},
			},
			ConflictStrategy:     rules.ConflictFieldMerge,
			SchemaMismatchPolicy: rules.SchemaIgnoreExtraCols,
			Description:          "按 station_id 精准路由至归属站级、所属分公司及集团；过滤 LOCAL_DRAFT 本地草稿；排除 local_cache_tag 列；并发编辑采用字段级无损合并",
		},
		{
			ID:                   "rule-device-telemetry",
			Name:                 "设备台账与状态（现场/站级优先）",
			TableName:            "biz_device_telemetry",
			Enabled:              true,
			PrimaryKey:           "device_id",
			ScopeType:            rules.ScopeSubtreeRouted,
			OwnerColumn:          "station_id",
			CascadeToDescendants: false,
			Direction:            rules.DirectionBidirectional,
			ConflictStrategy:     rules.ConflictLowerLevelWins,
			SchemaMismatchPolicy: rules.SchemaIgnoreExtraCols,
			Description:          "站级现场设备状态优先于上级修改，并自动汇聚至对应分公司和集团",
		},
		{
			ID:                   "rule-pricing-policy",
			Name:                 "价格策略分级下发（级联下属子树 + 上级优先）",
			TableName:            "biz_pricing_policy",
			Enabled:              true,
			PrimaryKey:           "policy_id",
			ScopeType:            rules.ScopeSubtreeRouted,
			OwnerColumn:          "org_id",
			CascadeToDescendants: true,
			Direction:            rules.DirectionBidirectional,
			ConflictStrategy:     rules.ConflictHigherLevelWins,
			SchemaMismatchPolicy: rules.SchemaIgnoreExtraCols,
			Description:          "按 org_id 归属并向下级联，分公司策略下发其下属全部站级并上报集团，集团策略覆盖全网，冲突时上级优先",
		},
		{
			ID:                   "rule-sys-dict",
			Name:                 "系统数据字典（全局广播表）",
			TableName:            "sys_dict",
			Enabled:              true,
			PrimaryKey:           "dict_key",
			ScopeType:            rules.ScopeBroadcast,
			Direction:            rules.DirectionBidirectional,
			ConflictStrategy:     rules.ConflictHigherLevelWins,
			SchemaMismatchPolicy: rules.SchemaIgnoreExtraCols,
			Description:          "全网所有层级节点共享的标准基础字典表，任意修改自动广播全树，冲突时集团/上级优先",
		},
		{
			ID:                   "rule-finance-audit",
			Name:                 "财务核销单（高敏人工冲突仲裁）",
			TableName:            "biz_finance_audit",
			Enabled:              true,
			PrimaryKey:           "audit_id",
			ScopeType:            rules.ScopeSubtreeRouted,
			OwnerColumn:          "station_id",
			CascadeToDescendants: false,
			Direction:            rules.DirectionBidirectional,
			ConflictStrategy:     rules.ConflictManualReview,
			SchemaMismatchPolicy: rules.SchemaIgnoreExtraCols,
			Description:          "高敏感金额单据，并发冲突自动进入人工仲裁队列，由管理员比对 Diff 后一键裁决并全网同步",
		},
		{
			ID:                   "rule-local-logs",
			Name:                 "节点本地日志（未启用同步 — 演示选择性不同步）",
			TableName:            "local_audit_logs",
			Enabled:              false,
			PrimaryKey:           "log_id",
			ScopeType:            rules.ScopeSubtreeRouted,
			OwnerColumn:          "node_id",
			Direction:            rules.DirectionUpOnly,
			ConflictStrategy:     rules.ConflictHLCLWW,
			SchemaMismatchPolicy: rules.SchemaIgnoreExtraCols,
			Description:          "默认禁用同步，用于验证不同步表的数据严格停留在本地服务器",
		},
	}
}

type nodeProbeSnapshot struct {
	ConfiguredOnline bool
	Reachable        bool
	Online           bool
	Status           string
	ProbeError       string
	ProbedAt         time.Time
}

// TopologyNodeView enriches a configured topology.Node with live probe reachability so
// node management tables and pickers accurately distinguish online, paused, and unreachable nodes.
type TopologyNodeView struct {
	ID                  string                 `json:"id"`
	Name                string                 `json:"name"`
	Role                string                 `json:"role"`
	ParentID            string                 `json:"parent_id"`
	Level               int                    `json:"level"`
	Path                string                 `json:"path"`
	Endpoint            string                 `json:"endpoint"`
	TransportMode       topology.TransportMode `json:"transport_mode"`
	Bastion             topology.BastionConfig `json:"bastion"`
	AllowDirectFailover bool                   `json:"allow_direct_failover"`
	DB                  topology.DBConfig      `json:"db"`
	Online              bool                   `json:"online"`
	ConfiguredOnline    bool                   `json:"configured_online"`
	Reachable           bool                   `json:"reachable"`
	Status              string                 `json:"status"`
	ProbeError          string                 `json:"probe_error,omitempty"`
	Tags                []string               `json:"tags,omitempty"`
	BizCodes            []string               `json:"biz_codes,omitempty"`
}

// NodeToggleResult reports both the persisted pause/enable flag and live reachability after toggling a node.
type NodeToggleResult struct {
	NodeID           string            `json:"node_id"`
	Online           bool              `json:"online"`
	ConfiguredOnline bool              `json:"configured_online"`
	Reachable        bool              `json:"reachable"`
	Status           string            `json:"status"`
	ProbeError       string            `json:"probe_error,omitempty"`
	ConfigVersion    int64             `json:"config_version"`
	PropagateErrors  map[string]string `json:"propagate_errors,omitempty"`
}

// NodeProbeResult reports live reachability and on-demand config propagation for a single node.
type NodeProbeResult struct {
	NodeID           string `json:"node_id"`
	Online           bool   `json:"online"`
	ConfiguredOnline bool   `json:"configured_online"`
	Reachable        bool   `json:"reachable"`
	Status           string `json:"status"`
	ProbeError       string `json:"probe_error,omitempty"`
	ConfigSynced     bool   `json:"config_synced"`
	ConfigVersion    int64  `json:"config_version"`
}

// Manager orchestrates either a full multi-node local cluster (demo/sandbox/test)
// or a single standalone production node connected to remote peers.
type Manager struct {
	gapRebuildMu    sync.Mutex
	publishOpMu     sync.Mutex
	mu              sync.RWMutex
	dataDir         string
	secret          string
	enforceFirewall bool
	syncInterval    time.Duration
	agents          map[string]*server.NodeAgent
	rootID          string
	cfg             *model.ClusterConfig
	ctx             context.Context
	cancel          context.CancelFunc
	bgWG            sync.WaitGroup

	probeMu    sync.RWMutex
	probeCache map[string]nodeProbeSnapshot

	ovCacheMu      sync.Mutex
	ovCacheAt      time.Time
	ovCache        *ClusterOverview
	graphOvCacheAt time.Time
	graphOvCache   *GraphOverview
	ovSF           singleflight.Group

	// In-memory store for newly entered SSH Bastion credentials in unpublished Graph drafts
	// (so BastionConfig.MarshalJSON redaction on DB persistence never wipes operator-supplied secrets).
	draftBastionSecrets map[string]topology.BastionConfig

	publishMu   sync.RWMutex
	lastPublish *model.ConfigPublishResult
}

// NewDemoClusterManager launches a live 6-node hierarchical cluster (Group -> 2 Branches -> 3 Stations),
// each with its own independent SQLite database and real HTTP/WS server, enforcing the exact asymmetric network firewall!
func NewDemoClusterManager(dataDir, secret string, syncInterval time.Duration) (*Manager, error) {
	if dataDir == "" {
		dir, err := os.MkdirTemp("", "treesync-demo-*")
		if err != nil {
			return nil, err
		}
		dataDir = dir
	} else {
		if err := os.MkdirAll(dataDir, 0o755); err != nil {
			return nil, err
		}
	}
	if secret == "" {
		secret = "treesync-cluster-secret-2026"
	}
	if syncInterval <= 0 {
		syncInterval = 800 * time.Millisecond
	}

	ctx, cancel := context.WithCancel(context.Background())
	m := &Manager{
		dataDir:         dataDir,
		secret:          secret,
		enforceFirewall: true,
		syncInterval:    syncInterval,
		agents:          make(map[string]*server.NodeAgent),
		rootID:          "group-hq",
		ctx:             ctx,
		cancel:          cancel,
		probeCache:      make(map[string]nodeProbeSnapshot),
	}

	nodes := []*topology.Node{
		{
			ID: "group-hq", Name: "集团总部 (Group HQ)", Role: "group", ParentID: "",
			TransportMode: "", AllowDirectFailover: false, Online: true,
			DB: topology.DBConfig{Driver: "sqlite", DSN: filepath.Join(dataDir, "group-hq.db"), CaptureMode: topology.CaptureTriggerOutbox},
		},
		{
			ID: "branch-east", Name: "华东分公司 (Branch East)", Role: "branch", ParentID: "group-hq",
			TransportMode: topology.TransportParentPullPush, AllowDirectFailover: false, Online: true,
			DB: topology.DBConfig{Driver: "sqlite", DSN: filepath.Join(dataDir, "branch-east.db"), CaptureMode: topology.CaptureTriggerOutbox},
		},
		{
			ID: "branch-west", Name: "华西分公司 (Branch West)", Role: "branch", ParentID: "group-hq",
			TransportMode: topology.TransportReverseWSTunnel, AllowDirectFailover: false, Online: true,
			DB: topology.DBConfig{Driver: "sqlite", DSN: filepath.Join(dataDir, "branch-west.db"), CaptureMode: topology.CaptureTriggerOutbox},
		},
		{
			ID: "station-e1", Name: "上海一号站 (Station E1)", Role: "station", ParentID: "branch-east",
			TransportMode: topology.TransportDirectPushPull, AllowDirectFailover: true, Online: true,
			DB: topology.DBConfig{Driver: "sqlite", DSN: filepath.Join(dataDir, "station-e1.db"), CaptureMode: topology.CaptureTriggerOutbox},
		},
		{
			ID: "station-e2", Name: "杭州二号站 (Station E2)", Role: "station", ParentID: "branch-east",
			TransportMode: topology.TransportDirectPushPull, AllowDirectFailover: true, Online: true,
			DB: topology.DBConfig{Driver: "sqlite", DSN: filepath.Join(dataDir, "station-e2.db"), CaptureMode: topology.CaptureTriggerOutbox},
		},
		{
			ID: "station-w1", Name: "成都一号站 (Station W1)", Role: "station", ParentID: "branch-west",
			TransportMode: topology.TransportDirectPushPull, AllowDirectFailover: true, Online: true,
			DB: topology.DBConfig{Driver: "sqlite", DSN: filepath.Join(dataDir, "station-w1.db"), CaptureMode: topology.CaptureTriggerOutbox},
		},
	}

	topo, err := topology.NewTopology(1, nodes)
	if err != nil {
		cancel()
		return nil, err
	}
	m.cfg = &model.ClusterConfig{
		Version:  1,
		Topology: topo,
		Rules:    DefaultDemoRules(),
	}

	// Spin up every node's independent DB and HTTP/WS server
	for _, n := range topo.AllSorted() {
		if err := m.spawnLocalAgentLocked(n, true); err != nil {
			m.Close()
			return nil, err
		}
	}

	// Advance m.cfg.Version past the highest persisted version so restarting `treesync demo --mode tree --data-dir ...`
	// cleanly activates the newly bound ephemeral endpoints without tripping ConfigConflictError!
	var maxPersisted int64
	needBump := false
	targetDigest := model.ComputeConfigDigest(m.cfg)
	for _, agent := range m.agents {
		pv := agent.Engine.PersistedConfigVersion()
		if pv > maxPersisted {
			maxPersisted = pv
		}
		if pv > m.cfg.Version {
			needBump = true
		} else if pv == m.cfg.Version {
			if curDigest, _ := agent.Engine.ConfigActivationMeta(); curDigest != "" && curDigest != targetDigest {
				needBump = true
			}
		}
	}
	if needBump {
		m.cfg.Version = maxPersisted + 1
		if m.cfg.Topology != nil {
			m.cfg.Topology.Version = m.cfg.Version
		}
	}

	// Reload final config (with bound real endpoints) across all agents
	for _, agent := range m.agents {
		if err := agent.Engine.HotReloadConfig(ctx, m.cfg); err != nil {
			m.Close()
			return nil, err
		}
	}

	// Seed realistic demo records on Station/Branch/Group and trigger initial convergence!
	if err := m.seedDemoData(ctx); err != nil {
		m.Close()
		return nil, err
	}

	// Start background sync loops on every agent
	for _, agent := range m.agents {
		agent.StartBackgroundLoop(ctx)
	}

	return m, nil
}

// NewStandaloneManager wraps a single production NodeAgent (e.g., running against MySQL 8.0).
func NewStandaloneManager(agent *server.NodeAgent, cfg *model.ClusterConfig) *Manager {
	ctx, cancel := context.WithCancel(context.Background())
	m := &Manager{
		agents:     map[string]*server.NodeAgent{agent.Engine.NodeID(): agent},
		rootID:     agent.Engine.NodeID(),
		cfg:        cfg,
		ctx:        ctx,
		cancel:     cancel,
		probeCache: make(map[string]nodeProbeSnapshot),
	}
	if cfg != nil && cfg.IsGraphMode() && cfg.Graph != nil {
		m.applySavedLayoutLocked(ctx, cfg.Graph)
	}
	agent.StartBackgroundLoop(ctx)
	return m
}

func lookupLegacyNodePair(cfg *model.ClusterConfig, rootID, targetID string) (*topology.Topology, *topology.Node, *topology.Node, bool) {
	if cfg == nil {
		return nil, nil, nil, false
	}
	if cfg.IsGraphMode() && cfg.Graph != nil {
		tgt, ok := cfg.Graph.GetNode(targetID)
		if !ok || tgt == nil {
			return nil, nil, nil, false
		}
		var me *topology.Node
		if rn, ok := cfg.Graph.GetNode(rootID); ok && rn != nil {
			me = rn.ToLegacyNode()
		}
		return nil, tgt.ToLegacyNode(), me, true
	}
	if cfg.Topology == nil {
		return nil, nil, nil, false
	}
	tgt, ok := cfg.Topology.Get(targetID)
	if !ok {
		return nil, nil, nil, false
	}
	me, _ := cfg.Topology.Get(rootID)
	return cfg.Topology, tgt, me, true
}

func (m *Manager) spawnLocalAgentLocked(n *topology.Node, createDemoTables bool) error {
	db, err := storage.OpenAdapterWithOptions(n.DB.Driver, n.DB.DSN, n.DB.MetaDB)
	if err != nil {
		return fmt.Errorf("open db for %s: %w", n.ID, err)
	}
	if createDemoTables {
		for _, ddl := range DemoBusinessTablesDDL {
			if err := db.ExecDDL(m.ctx, ddl); err != nil {
				_ = db.Close()
				return fmt.Errorf("init demo table on %s: %w", n.ID, err)
			}
		}
	}
	eng, err := engine.NewNodeEngine(m.ctx, n.ID, db, n.DB.CaptureMode, m.cfg)
	if err != nil {
		_ = db.Close()
		return err
	}
	agent := server.NewNodeAgent(eng, m.secret, m.enforceFirewall, m.syncInterval)
	endpoint, err := agent.ListenAndServe("127.0.0.1:0")
	if err != nil {
		_ = db.Close()
		return err
	}
	n.Endpoint = endpoint
	m.agents[n.ID] = agent
	return nil
}

func (m *Manager) seedDemoData(ctx context.Context) error {
	// Only seed if group-hq has no work orders yet (idempotent across restarts with persistent dataDir!)
	if existing, err := m.agents["group-hq"].Engine.DB().QueryRows(ctx, "biz_work_orders", "order_id", "", 1); err == nil && len(existing) > 0 {
		return nil
	}

	// 1. Group inserts global dictionary items (BROADCAST -> should sync to ALL 6 nodes!)
	gDB := m.agents["group-hq"].Engine.DB()
	_ = gDB.DirectUpsertRow(ctx, "sys_dict", "dict_key", map[string]any{
		"dict_key": "ORDER_STATUS_OPEN", "dict_group": "ORDER_STATUS", "dict_value": "待处理", "remark": "集团统一字典",
	})
	_ = gDB.DirectUpsertRow(ctx, "sys_dict", "dict_key", map[string]any{
		"dict_key": "ORDER_STATUS_DONE", "dict_group": "ORDER_STATUS", "dict_value": "已完工", "remark": "集团统一字典",
	})

	// 2. Branch-East inserts a regional pricing policy (CascadeToDescendants -> Branch-East, Group, Station-E1, Station-E2 ONLY!)
	beDB := m.agents["branch-east"].Engine.DB()
	_ = beDB.DirectUpsertRow(ctx, "biz_pricing_policy", "policy_id", map[string]any{
		"policy_id": "POL-EAST-01", "org_id": "branch-east", "product_name": "华东峰谷电价方案", "unit_price": 0.86, "effective_date": "2026-12-01",
	})

	// 3. Station-E1 inserts an active work order + a LOCAL_DRAFT (draft must NOT sync!) + local log (table disabled!)
	se1DB := m.agents["station-e1"].Engine.DB()
	_ = se1DB.DirectUpsertRow(ctx, "biz_work_orders", "order_id", map[string]any{
		"order_id": "WO-E1-1001", "station_id": "station-e1", "title": "上海一号站主变巡检",
		"status": "OPEN", "amount": 4800.0, "notes": "站点一线创建", "local_cache_tag": "SH-LOCAL-ONLY", "updated_by": "station-e1",
	})
	_ = se1DB.DirectUpsertRow(ctx, "biz_work_orders", "order_id", map[string]any{
		"order_id": "WO-E1-DRAFT", "station_id": "station-e1", "title": "未提交本地草稿(不同步)",
		"status": "LOCAL_DRAFT", "amount": 0.0, "notes": "行过滤规则拦截", "local_cache_tag": "DRAFT", "updated_by": "station-e1",
	})
	_ = se1DB.DirectUpsertRow(ctx, "biz_device_telemetry", "device_id", map[string]any{
		"device_id": "DEV-E1-01", "station_id": "station-e1", "metric_name": "油温(℃)", "metric_value": 54.2, "health_status": "NORMAL", "updated_by": "station-e1",
	})
	_ = se1DB.DirectUpsertRow(ctx, "biz_finance_audit", "audit_id", map[string]any{
		"audit_id": "FIN-E1-01", "station_id": "station-e1", "subject": "备件采购核销", "amount": 12500.0, "approval_state": "PENDING", "remark": "等待审核",
	})
	_ = se1DB.DirectUpsertRow(ctx, "local_audit_logs", "log_id", map[string]any{
		"log_id": "LOG-E1-01", "node_id": "station-e1", "message": "本地调试日志(未启用同步表，仅本站可见)",
	})

	// 4. Station-E2 & Station-W1 insert their own scoped orders
	se2DB := m.agents["station-e2"].Engine.DB()
	_ = se2DB.DirectUpsertRow(ctx, "biz_work_orders", "order_id", map[string]any{
		"order_id": "WO-E2-2001", "station_id": "station-e2", "title": "杭州二号站开关柜维护",
		"status": "OPEN", "amount": 3200.0, "notes": "杭州站发起", "local_cache_tag": "HZ-ONLY", "updated_by": "station-e2",
	})
	sw1DB := m.agents["station-w1"].Engine.DB()
	_ = sw1DB.DirectUpsertRow(ctx, "biz_work_orders", "order_id", map[string]any{
		"order_id": "WO-W1-3001", "station_id": "station-w1", "title": "成都一号站线路抢修",
		"status": "IN_PROGRESS", "amount": 9600.0, "notes": "华西站点实时上报", "local_cache_tag": "CD-ONLY", "updated_by": "station-w1",
	})
	_ = sw1DB.DirectUpsertRow(ctx, "biz_device_telemetry", "device_id", map[string]any{
		"device_id": "DEV-W1-01", "station_id": "station-w1", "metric_name": "负载率(%)", "metric_value": 78.5, "health_status": "WARN", "updated_by": "station-w1",
	})

	// Run 3 deterministic convergence waves so initial demo state is cleanly synced on startup
	m.TriggerFullSync(ctx, 3)
	return nil
}

// Close gracefully drains all managed node agents before cancelling the shared manager context
// and closing database handles, preserving NodeAgent.Stop()'s in-flight commit and HA lease release window.
func (m *Manager) Close() {
	m.mu.Lock()
	agents := make([]*server.NodeAgent, 0, len(m.agents))
	for _, a := range m.agents {
		if a != nil {
			agents = append(agents, a)
		}
	}
	m.mu.Unlock()

	var wg sync.WaitGroup
	for _, a := range agents {
		wg.Add(1)
		go func(agent *server.NodeAgent) {
			defer wg.Done()
			agent.Stop()
		}(a)
	}
	wg.Wait()

	m.cancel()
	m.bgWG.Wait()
	for _, a := range agents {
		if a.Engine != nil {
			_ = a.Engine.Close()
			if a.Engine.DB() != nil {
				_ = a.Engine.DB().Close()
			}
		}
	}
}

// effectiveCfgLocked returns the authoritative ClusterConfig. In standalone production mode (m.dataDir == ""),
// if the root agent received a newer config via parent PushConfig (/api/v1/sync/config/apply), we adopt it
// so Control Plane APIs never drift from the live Data Plane Engine config!
func (m *Manager) effectiveCfgLocked() *model.ClusterConfig {
	if m.dataDir == "" {
		if root, ok := m.agents[m.rootID]; ok && root != nil && root.Engine != nil {
			if live := root.Engine.Config(); live != nil && (m.cfg == nil || live.Version > m.cfg.Version) {
				return live
			}
		}
	}
	return m.cfg
}

func cloneClusterConfig(src *model.ClusterConfig) *model.ClusterConfig {
	if src == nil {
		return nil
	}
	rulesCopy := make([]*rules.SyncRule, len(src.Rules))
	for i, r := range src.Rules {
		if r != nil {
			rulesCopy[i] = r.DeepCopy()
		}
	}
	var topoCopy *topology.Topology
	if src.Topology != nil {
		topoCopy = src.Topology.Clone()
	}
	var graphCopy *topology.GraphTopology
	if src.Graph != nil {
		graphCopy = src.Graph.Clone()
	}
	var tplCopy []*rules.RuleTemplate
	if len(src.RuleTemplates) > 0 {
		tplCopy = make([]*rules.RuleTemplate, len(src.RuleTemplates))
		for i, t := range src.RuleTemplates {
			if t != nil {
				tplCopy[i] = t.DeepCopy()
			}
		}
	}
	var bindCopy map[string]*rules.EdgeRuleBinding
	if len(src.EdgeBindings) > 0 {
		bindCopy = make(map[string]*rules.EdgeRuleBinding, len(src.EdgeBindings))
		for k, b := range src.EdgeBindings {
			if b != nil {
				bindCopy[k] = b.DeepCopy()
			}
		}
	}
	return &model.ClusterConfig{
		Version:       src.Version,
		Mode:          src.Mode,
		Topology:      topoCopy,
		Rules:         rulesCopy,
		Graph:         graphCopy,
		RuleTemplates: tplCopy,
		EdgeBindings:  bindCopy,
	}
}

func (m *Manager) syncCfgFromRootWriteLocked() {
	if m.dataDir == "" {
		if root, ok := m.agents[m.rootID]; ok && root != nil && root.Engine != nil {
			if live := root.Engine.Config(); live != nil && (m.cfg == nil || live.Version > m.cfg.Version) {
				// Always clone so Manager mutations can NEVER alias or race with the Data Plane's live ClusterConfig!
				m.cfg = cloneClusterConfig(live)
			}
		}
	}
}

func (m *Manager) invalidateOverviewCache() {
	m.ovCacheMu.Lock()
	m.ovCache = nil
	m.ovCacheAt = time.Time{}
	m.graphOvCache = nil
	m.graphOvCacheAt = time.Time{}
	m.ovCacheMu.Unlock()
}

// Config returns a deep copy of the current authoritative cluster configuration.
func (m *Manager) Config() *model.ClusterConfig {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.cloneConfigLocked()
}

// GetAgent returns a managed local NodeAgent by ID.
func (m *Manager) GetAgent(nodeID string) (*server.NodeAgent, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	a, ok := m.agents[nodeID]
	return a, ok
}

// RootAgent returns the primary / group-hq agent.
func (m *Manager) RootAgent() *server.NodeAgent {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.agents[m.rootID]
}

// IsLocalLeader reports whether the local root agent currently holds active HA leadership
// (always true when HA lease mode is disabled or when no local root agent is attached).
func (m *Manager) IsLocalLeader() bool {
	root := m.RootAgent()
	if root == nil {
		return true
	}
	return root.IsLeader()
}

func (m *Manager) cloneConfigLocked() *model.ClusterConfig {
	return cloneClusterConfig(m.effectiveCfgLocked())
}

func (m *Manager) setProbeSnapshot(nodeID string, snap nodeProbeSnapshot) {
	m.probeMu.Lock()
	if m.probeCache == nil {
		m.probeCache = make(map[string]nodeProbeSnapshot)
	}
	m.probeCache[nodeID] = snap
	m.probeMu.Unlock()
}

func (m *Manager) getProbeSnapshot(nodeID string) (nodeProbeSnapshot, bool) {
	m.probeMu.RLock()
	snap, ok := m.probeCache[nodeID]
	m.probeMu.RUnlock()
	return snap, ok
}

func (m *Manager) deleteProbeSnapshot(nodeID string) {
	m.probeMu.Lock()
	delete(m.probeCache, nodeID)
	m.probeMu.Unlock()
}

func makeTopologyNodeView(n *topology.Node, snap nodeProbeSnapshot) TopologyNodeView {
	return TopologyNodeView{
		ID:                  n.ID,
		Name:                n.Name,
		Role:                n.Role,
		ParentID:            n.ParentID,
		Level:               n.Level,
		Path:                n.Path,
		Endpoint:            n.Endpoint,
		TransportMode:       n.TransportMode,
		Bastion:             n.Bastion,
		AllowDirectFailover: n.AllowDirectFailover,
		DB:                  n.DB,
		Online:              snap.Online,
		ConfiguredOnline:    snap.ConfiguredOnline,
		Reachable:           snap.Reachable,
		Status:              snap.Status,
		ProbeError:          snap.ProbeError,
		Tags:                append([]string(nil), n.Tags...),
		BizCodes:            append([]string(nil), n.BizCodes...),
	}
}

func (m *Manager) probeRemoteStats(ctx context.Context, root *server.NodeAgent, topo *topology.Topology, target, rootNode *topology.Node) model.NodeRuntimeStats {
	st, _ := m.probeRemoteStatsWithErr(ctx, root, topo, target, rootNode)
	return st
}

func (m *Manager) probeRemoteStatsWithErr(ctx context.Context, root *server.NodeAgent, topo *topology.Topology, target, rootNode *topology.Node) (model.NodeRuntimeStats, error) {
	if !target.Online {
		return model.NodeRuntimeStats{
			NodeID:           target.ID,
			Name:             target.Name,
			Role:             target.Role,
			Level:            target.Level,
			ParentID:         target.ParentID,
			Path:             target.Path,
			Endpoint:         target.Endpoint,
			Driver:           target.DB.Driver,
			CaptureMode:      string(target.DB.CaptureMode),
			TransportMode:    string(target.TransportMode),
			Online:           false,
			ConfiguredOnline: false,
			Reachable:        false,
			Status:           model.NodeStatusPaused,
		}, nil
	}
	probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	probeStart := time.Now()
	st, err := root.Client.Health(probeCtx, topo, target, rootNode)
	probeRTT := time.Since(probeStart).Milliseconds()
	if probeRTT < 1 {
		probeRTT = 1
	}
	if err == nil && st != nil {
		st.Online = true
		st.ConfiguredOnline = true
		st.Reachable = true
		st.Status = model.NodeStatusOnline
		st.ProbeError = ""
		st.ProbeRTTMS = probeRTT
		return *st, nil
	}
	errMsg := "empty health response"
	if err != nil {
		errMsg = err.Error()
	} else {
		err = fmt.Errorf("empty health response")
	}
	status := model.NodeStatusUnreachable
	if _, blocked := transport.IsPolicyBlockedError(err); blocked {
		status = model.NodeStatusPolicyRestricted
	}
	return model.NodeRuntimeStats{
		NodeID:           target.ID,
		Name:             target.Name,
		Role:             target.Role,
		Level:            target.Level,
		ParentID:         target.ParentID,
		Path:             target.Path,
		Endpoint:         target.Endpoint,
		Driver:           target.DB.Driver,
		CaptureMode:      string(target.DB.CaptureMode),
		TransportMode:    string(target.TransportMode),
		Online:           false,
		ConfiguredOnline: true,
		Reachable:        false,
		Status:           status,
		ProbeError:       errMsg,
	}, err
}

// TriggerFullSync runs `rounds` ordered waves of SyncOnce across all online agents (local AND remote containers!).
func (m *Manager) TriggerFullSync(ctx context.Context, rounds int) {
	_ = m.TriggerFullSyncReport(ctx, rounds)
}

// TriggerFullSyncReport runs ordered sync waves and returns the unresolved node errors.
// Any remote peer that fails once during the invocation is skipped on subsequent passes/rounds so dead or
// firewalled endpoints do not stall the request with repeated dial timeouts.
func (m *Manager) TriggerFullSyncReport(ctx context.Context, rounds int) map[string]string {
	if rounds <= 0 {
		rounds = 2
	}
	syncErrors := make(map[string]string)
	const perRemoteTimeout = 4 * time.Second

	triggerRemote := func(root *server.NodeAgent, topo *topology.Topology, target, rootNode *topology.Node) {
		if _, alreadyFailed := syncErrors[target.ID]; alreadyFailed {
			return
		}
		reqCtx := ctx
		var cancel context.CancelFunc
		if dl, hasDL := ctx.Deadline(); !hasDL || time.Until(dl) > perRemoteTimeout {
			reqCtx, cancel = context.WithTimeout(ctx, perRemoteTimeout)
			defer cancel()
		}
		if err := root.Client.TriggerRemoteSync(reqCtx, topo, target, rootNode); err != nil {
			syncErrors[target.ID] = err.Error()
			root.RecordPeerProbe(target.ID, err)
			if transport.IsCaptureUnavailableResponse(err) {
				return
			}
			status := model.NodeStatusUnreachable
			if _, blocked := transport.IsPolicyBlockedError(err); blocked {
				status = model.NodeStatusPolicyRestricted
			}
			m.setProbeSnapshot(target.ID, nodeProbeSnapshot{
				ConfiguredOnline: target.Online,
				Reachable:        false,
				Online:           false,
				Status:           status,
				ProbeError:       err.Error(),
				ProbedAt:         time.Now(),
			})
		}
	}
	syncLocal := func(a *server.NodeAgent, nodeID string) {
		if a.IsOnline() {
			if err := a.SyncOnce(ctx); err != nil {
				syncErrors[nodeID] = err.Error()
			} else {
				delete(syncErrors, nodeID)
			}
		}
	}

	for r := 0; r < rounds; r++ {
		m.mu.RLock()
		effCfg := m.effectiveCfgLocked()
		isGraph := effCfg != nil && effCfg.IsGraphMode() && effCfg.Graph != nil
		var topo *topology.Topology
		var graph *topology.GraphTopology
		if isGraph {
			graph = effCfg.Graph.Clone()
		} else if effCfg != nil && effCfg.Topology != nil {
			topo = effCfg.Topology.Clone()
		}
		agents := make(map[string]*server.NodeAgent, len(m.agents))
		for k, v := range m.agents {
			agents[k] = v
		}
		root := m.agents[m.rootID]
		m.mu.RUnlock()

		if isGraph {
			gNodes := graph.AllNodesSorted()
			var rootGNode *topology.GraphNode
			if root != nil {
				rootGNode, _ = graph.GetNode(root.Engine.NodeID())
			}
			for _, gn := range gNodes {
				if a, ok := agents[gn.ID]; ok && a.IsOnline() {
					_, _ = a.Engine.CaptureLocalChanges(ctx, 500)
				}
			}
			for _, gn := range gNodes {
				if a, ok := agents[gn.ID]; ok {
					syncLocal(a, gn.ID)
				} else if root != nil && rootGNode != nil && gn.Online && gn.Endpoint != "" {
					if _, failed := syncErrors[gn.ID]; !failed {
						reqCtx, cancel := context.WithTimeout(ctx, perRemoteTimeout)
						err := root.Client.TriggerRemoteSyncGraph(reqCtx, graph, gn, rootGNode)
						cancel()
						if err != nil {
							syncErrors[gn.ID] = err.Error()
						}
					}
				}
			}
			continue
		}
		if topo == nil {
			continue
		}
		nodes := topo.AllSorted()
		var rootNode *topology.Node
		if root != nil {
			rootNode, _ = topo.Get(root.Engine.NodeID())
		}

		// Capture local changes on every local node first
		for _, n := range nodes {
			if a, ok := agents[n.ID]; ok && a.IsOnline() {
				_, _ = a.Engine.CaptureLocalChanges(ctx, 500)
			}
		}
		// Bottom-up pass (Station -> Branch -> Group)
		for i := len(nodes) - 1; i >= 0; i-- {
			n := nodes[i]
			if a, ok := agents[n.ID]; ok {
				syncLocal(a, n.ID)
			} else if root != nil && rootNode != nil && n.Online && n.Endpoint != "" {
				triggerRemote(root, topo, n, rootNode)
			}
		}
		// Top-down pass (Group -> Branch -> Station)
		for _, n := range nodes {
			if a, ok := agents[n.ID]; ok {
				syncLocal(a, n.ID)
			} else if root != nil && rootNode != nil && n.Online && n.Endpoint != "" {
				triggerRemote(root, topo, n, rootNode)
			}
		}
	}
	m.invalidateOverviewCache()
	return syncErrors
}

// AddNode dynamically adds a new node at ANY level (including Level 3+ sub-stations!) to the topology,
// spawns a live local DB & HTTP agent in demo mode, propagates config, and optionally bootstraps snapshot!
func (m *Manager) AddNode(ctx context.Context, node *topology.Node) (*topology.Node, error) {
	view, _, err := m.AddNodeWithStatus(ctx, node)
	if err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if cur, ok := m.cfg.Topology.Get(view.ID); ok {
		cp := *cur
		return &cp, nil
	}
	return nil, fmt.Errorf("node %q not found after add", view.ID)
}

// AddNodeWithReport mounts a new node, propagates config outside the manager lock, records
// per-node publish receipts, and reports immediate reachability for the new node.
func (m *Manager) AddNodeWithReport(ctx context.Context, node *topology.Node) (*TopologyNodeView, *model.ConfigPublishResult, error) {
	m.publishOpMu.Lock()
	defer m.publishOpMu.Unlock()
	m.mu.Lock()
	m.syncCfgFromRootWriteLocked()
	if m.cfg == nil || m.cfg.IsGraphMode() || m.cfg.Topology == nil {
		m.mu.Unlock()
		return nil, nil, fmt.Errorf("legacy tree node add is not supported in graph mode; edit nodes in GraphSync Studio")
	}

	node.ID = strings.TrimSpace(node.ID)
	node.Name = strings.TrimSpace(node.Name)
	node.Role = strings.TrimSpace(node.Role)
	node.ParentID = strings.TrimSpace(node.ParentID)
	node.Endpoint = strings.TrimRight(strings.TrimSpace(node.Endpoint), "/")
	node.BizCodes = topology.NormalizeBizCodes(node.BizCodes)

	if err := topology.ValidateNodeID(node.ID); err != nil {
		m.mu.Unlock()
		return nil, nil, err
	}
	if _, exists := m.cfg.Topology.Get(node.ID); exists {
		m.mu.Unlock()
		return nil, nil, fmt.Errorf("node %q already exists", node.ID)
	}
	if node.ParentID == "" {
		m.mu.Unlock()
		return nil, nil, fmt.Errorf("parent_id is required for non-root nodes")
	}
	if _, ok := m.cfg.Topology.Get(node.ParentID); !ok {
		m.mu.Unlock()
		return nil, nil, fmt.Errorf("parent node %q does not exist", node.ParentID)
	}
	// In standalone production mode (m.dataDir == ""), remote nodes must specify an HTTP(S) endpoint.
	if m.dataDir == "" {
		if node.Endpoint == "" {
			m.mu.Unlock()
			return nil, nil, fmt.Errorf("endpoint is required for remote nodes (e.g. http://10.10.2.21:27310)")
		}
		if !strings.HasPrefix(node.Endpoint, "http://") && !strings.HasPrefix(node.Endpoint, "https://") {
			m.mu.Unlock()
			return nil, nil, fmt.Errorf("endpoint %q must start with http:// or https://", node.Endpoint)
		}
	}
	node.Online = true
	if node.TransportMode == "" {
		node.TransportMode = topology.TransportDirectPushPull
	}
	if node.DB.Driver == "" {
		if m.dataDir == "" {
			node.DB.Driver = "mysql"
		} else {
			node.DB.Driver = "sqlite"
		}
	}
	if node.DB.DSN == "" && m.dataDir != "" {
		node.DB.DSN = filepath.Join(m.dataDir, node.ID+".db")
	}
	if node.DB.CaptureMode == "" {
		node.DB.CaptureMode = topology.CaptureTriggerOutbox
	}
	if sc := strings.TrimSpace(node.DB.Schema); sc != "" {
		if err := storage.ValidateIdentifier(sc); err != nil {
			m.mu.Unlock()
			return nil, nil, fmt.Errorf("invalid db.schema %q: %w", sc, err)
		}
		node.DB.Schema = sc
	}
	if md := strings.TrimSpace(node.DB.MetaDB); md != "" {
		if err := storage.ValidateIdentifier(md); err != nil {
			m.mu.Unlock()
			return nil, nil, fmt.Errorf("invalid db.meta_db %q: %w", md, err)
		}
		node.DB.MetaDB = md
	}

	nextCfg := m.cloneConfigLocked()
	nextCfg.Version++
	nextCfg.Topology.Version = nextCfg.Version
	nextCfg.Topology.Nodes[node.ID] = node
	if err := nextCfg.Topology.Recompute(); err != nil {
		m.mu.Unlock()
		return nil, nil, err
	}

	// In demo/local multi-node mode, spin up a live runtime agent automatically!
	spawnedLocal := false
	if m.dataDir != "" && node.Endpoint == "" {
		prevCfg := m.cfg
		m.cfg = nextCfg
		if err := m.spawnLocalAgentLocked(nextCfg.Topology.Nodes[node.ID], true); err != nil {
			m.cfg = prevCfg
			m.mu.Unlock()
			return nil, nil, err
		}
		m.cfg = prevCfg
		spawnedLocal = true
	}

	// Hot-reload across all local agents; rollback cleanly (including any newly spawned agent) on failure!
	for _, a := range m.agents {
		if err := a.Engine.HotReloadConfig(ctx, nextCfg); err != nil {
			if spawnedLocal {
				if spawned, ok := m.agents[node.ID]; ok {
					spawned.Stop()
					if spawned.Engine != nil {
						_ = spawned.Engine.Close()
						if spawned.Engine.DB() != nil {
							_ = spawned.Engine.DB().Close()
						}
					}
					delete(m.agents, node.ID)
				}
			}
			m.mu.Unlock()
			return nil, nil, fmt.Errorf("hot-reload node %s failed: %w", a.Engine.NodeID(), err)
		}
	}
	m.cfg = nextCfg
	if spawnedLocal {
		m.agents[node.ID].StartBackgroundLoop(m.ctx)
	}
	m.invalidateOverviewCache()

	createdCopy := *nextCfg.Topology.Nodes[node.ID]
	cfgSnap := m.cloneConfigLocked()
	root := m.agents[m.rootID]
	newAgent, isLocal := m.agents[node.ID]
	localAgents := make(map[string]*server.NodeAgent, len(m.agents))
	for k, v := range m.agents {
		localAgents[k] = v
	}
	var parentNodeCopy *topology.Node
	if p, ok := nextCfg.Topology.Get(createdCopy.ParentID); ok {
		cp := *p
		parentNodeCopy = &cp
	}
	m.mu.Unlock()

	pub := m.propagateAndBuildPublishResult(ctx, root, cfgSnap, localAgents)
	// Bootstrap global broadcast & applicable tables from parent into the new local agent
	if isLocal && newAgent != nil && parentNodeCopy != nil {
		for _, rule := range cfgSnap.Rules {
			if rule.Enabled {
				_, _ = newAgent.BootstrapTableSnapshot(ctx, rule.TableName, parentNodeCopy)
			}
		}
	}

	snap := nodeProbeSnapshot{
		ConfiguredOnline: true,
		Reachable:        true,
		Online:           true,
		Status:           model.NodeStatusOnline,
		ProbedAt:         time.Now(),
	}
	if !isLocal && root != nil && createdCopy.Endpoint != "" {
		rootNode, _ := cfgSnap.Topology.Get(root.Engine.NodeID())
		stats := m.probeRemoteStats(ctx, root, cfgSnap.Topology, &createdCopy, rootNode)
		snap.Reachable = stats.Reachable
		snap.Online = stats.Online
		snap.Status = stats.Status
		snap.ProbeError = stats.ProbeError
	}
	m.setProbeSnapshot(createdCopy.ID, snap)
	view := makeTopologyNodeView(&createdCopy, snap)
	return &view, pub, nil
}

// AddNodeWithStatus mounts a new node, propagates config outside the manager lock, and reports
// immediate reachability so callers know whether the newly mounted remote node actually responded.
func (m *Manager) AddNodeWithStatus(ctx context.Context, node *topology.Node) (*TopologyNodeView, map[string]string, error) {
	view, pub, err := m.AddNodeWithReport(ctx, node)
	if err != nil {
		return nil, nil, err
	}
	propErrs := make(map[string]string)
	if pub != nil {
		for nid, errMsg := range pub.PropagateErrors {
			propErrs[nid] = errMsg
		}
	}
	return view, propErrs, nil
}

// NodeUpdateMask controls which non-pointer fields (booleans/structs/optional DB fields whose zero values are valid)
// were explicitly supplied in a partial UpdateNode request so omitted fields are never clobbered.
type NodeUpdateMask struct {
	HasAllowDirectFailover bool
	HasBastion             bool
	HasDBSchema            bool
	HasDBMetaDB            bool
}

// UpdateNode updates an existing node's settings (name, transport mode, bastion config, failover flag, biz_codes) and hot-reloads cluster.
func (m *Manager) UpdateNode(ctx context.Context, nodeID string, patch *topology.Node) (*topology.Node, error) {
	return m.UpdateNodeMasked(ctx, nodeID, patch, NodeUpdateMask{
		HasAllowDirectFailover: true,
		HasBastion:             true,
		HasDBSchema:            patch != nil && patch.DB.Schema != "",
		HasDBMetaDB:            patch != nil && patch.DB.MetaDB != "",
	})
}

// UpdateNodeMasked applies a partial or full node update according to mask so omitting "bastion" or
// "allow_direct_failover" in JSON (e.g. updating only biz_codes or name) never wipes existing bastion settings.
func (m *Manager) UpdateNodeMasked(ctx context.Context, nodeID string, patch *topology.Node, mask NodeUpdateMask) (*topology.Node, error) {
	updated, _, err := m.UpdateNodeMaskedWithReport(ctx, nodeID, patch, mask)
	return updated, err
}

// UpdateNodeMaskedWithReport applies a node update, hot-reloads local agents, propagates the new config
// version to all surviving remote nodes, and returns the persisted per-node ConfigPublishResult.
func (m *Manager) UpdateNodeMaskedWithReport(ctx context.Context, nodeID string, patch *topology.Node, mask NodeUpdateMask) (*topology.Node, *model.ConfigPublishResult, error) {
	m.publishOpMu.Lock()
	defer m.publishOpMu.Unlock()
	m.mu.Lock()
	m.syncCfgFromRootWriteLocked()
	if m.cfg == nil || m.cfg.IsGraphMode() || m.cfg.Topology == nil {
		m.mu.Unlock()
		return nil, nil, fmt.Errorf("legacy tree node update is not supported in graph mode; edit nodes in GraphSync Studio")
	}

	nextCfg := m.cloneConfigLocked()
	cur, ok := nextCfg.Topology.Get(nodeID)
	if !ok {
		m.mu.Unlock()
		return nil, nil, fmt.Errorf("node %q not found", nodeID)
	}

	if patch.Name != "" {
		cur.Name = patch.Name
	}
	if patch.Role != "" {
		cur.Role = patch.Role
	}
	if patch.TransportMode != "" {
		cur.TransportMode = patch.TransportMode
	}
	if patch.Endpoint != "" {
		ep := strings.TrimRight(strings.TrimSpace(patch.Endpoint), "/")
		if !strings.HasPrefix(ep, "http://") && !strings.HasPrefix(ep, "https://") {
			m.mu.Unlock()
			return nil, nil, fmt.Errorf("endpoint %q must start with http:// or https://", ep)
		}
		cur.Endpoint = ep
	}
	if mask.HasAllowDirectFailover {
		cur.AllowDirectFailover = patch.AllowDirectFailover
	}
	if mask.HasBastion {
		// Preserve existing redacted Bastion secrets ONLY when the jump-host target identity is unchanged
		// (prevents confused-deputy exfiltration via host/port/username swap).
		prevBastion := cur.Bastion
		nextBastion := patch.Bastion
		topology.PreserveBastionSecretsIfSameTarget(&nextBastion, &prevBastion)
		cur.Bastion = nextBastion
	}
	if patch.DB.Driver != "" {
		cur.DB.Driver = strings.TrimSpace(patch.DB.Driver)
	}
	if patch.DB.CaptureMode != "" && patch.DB.CaptureMode != cur.DB.CaptureMode &&
		!(cur.DB.CaptureMode == "" && patch.DB.CaptureMode == topology.CaptureTriggerOutbox) {
		m.mu.Unlock()
		return nil, nil, fmt.Errorf("capture_mode on %s is a startup setting; update the node configuration and restart to change it", nodeID)
	}
	if mask.HasDBSchema {
		sc := strings.TrimSpace(patch.DB.Schema)
		if sc != "" {
			if err := storage.ValidateIdentifier(sc); err != nil {
				m.mu.Unlock()
				return nil, nil, fmt.Errorf("invalid db.schema %q: %w", sc, err)
			}
		}
		cur.DB.Schema = sc
	}
	if mask.HasDBMetaDB {
		md := strings.TrimSpace(patch.DB.MetaDB)
		if md != "" {
			if err := storage.ValidateIdentifier(md); err != nil {
				m.mu.Unlock()
				return nil, nil, fmt.Errorf("invalid db.meta_db %q: %w", md, err)
			}
		}
		cur.DB.MetaDB = md
	}
	if patch.BizCodes != nil {
		cur.BizCodes = topology.NormalizeBizCodes(patch.BizCodes)
	}

	nextCfg.Version++
	nextCfg.Topology.Version = nextCfg.Version
	if err := nextCfg.Topology.Recompute(); err != nil {
		m.mu.Unlock()
		return nil, nil, err
	}

	// Hot-reload across all local agents on immutable candidate config before swapping m.cfg!
	for _, a := range m.agents {
		if err := a.Engine.HotReloadConfig(ctx, nextCfg); err != nil {
			m.mu.Unlock()
			return nil, nil, fmt.Errorf("hot-reload node %s failed: %w", a.Engine.NodeID(), err)
		}
	}
	m.cfg = nextCfg
	m.invalidateOverviewCache()
	updatedCopy := *cur
	cfgSnap := m.cloneConfigLocked()
	root := m.agents[m.rootID]
	localAgents := make(map[string]*server.NodeAgent, len(m.agents))
	for k, v := range m.agents {
		localAgents[k] = v
	}
	m.mu.Unlock()

	pub := m.propagateAndBuildPublishResult(ctx, root, cfgSnap, localAgents)
	m.deleteProbeSnapshot(nodeID)
	return &updatedCopy, pub, nil
}

// DeleteNode removes a leaf node from topology.
func (m *Manager) DeleteNode(ctx context.Context, nodeID string) error {
	_, err := m.DeleteNodeWithReport(ctx, nodeID)
	return err
}

// DeleteNodeWithReport removes a leaf node from topology, propagates the updated config to all
// surviving nodes, and returns the persisted per-node ConfigPublishResult.
func (m *Manager) DeleteNodeWithReport(ctx context.Context, nodeID string) (*model.ConfigPublishResult, error) {
	m.publishOpMu.Lock()
	defer m.publishOpMu.Unlock()
	m.mu.Lock()
	m.syncCfgFromRootWriteLocked()
	if m.cfg == nil || m.cfg.IsGraphMode() || m.cfg.Topology == nil {
		m.mu.Unlock()
		return nil, fmt.Errorf("legacy tree node delete is not supported in graph mode; edit nodes in GraphSync Studio")
	}

	if nodeID == m.rootID {
		m.mu.Unlock()
		return nil, fmt.Errorf("cannot delete root node")
	}
	if len(m.cfg.Topology.ChildrenOf(nodeID)) > 0 {
		m.mu.Unlock()
		return nil, fmt.Errorf("cannot delete node %q with active child nodes; remove children first", nodeID)
	}
	if _, ok := m.cfg.Topology.Get(nodeID); !ok {
		m.mu.Unlock()
		return nil, fmt.Errorf("node %q not found", nodeID)
	}
	nextCfg := m.cloneConfigLocked()
	delete(nextCfg.Topology.Nodes, nodeID)
	nextCfg.Version++
	nextCfg.Topology.Version = nextCfg.Version
	if err := nextCfg.Topology.Recompute(); err != nil {
		m.mu.Unlock()
		return nil, err
	}

	// Reload surviving local agents BEFORE stopping the deleted local agent so a reload error never leaves a dead agent!
	for id, a := range m.agents {
		if id == nodeID {
			continue
		}
		if err := a.Engine.HotReloadConfig(ctx, nextCfg); err != nil {
			m.mu.Unlock()
			return nil, fmt.Errorf("hot-reload node %s failed: %w", a.Engine.NodeID(), err)
		}
	}
	var removedAgent *server.NodeAgent
	if agent, ok := m.agents[nodeID]; ok {
		removedAgent = agent
		delete(m.agents, nodeID)
	}
	m.cfg = nextCfg
	m.invalidateOverviewCache()
	cfgSnap := m.cloneConfigLocked()
	root := m.agents[m.rootID]
	localAgents := make(map[string]*server.NodeAgent, len(m.agents))
	for k, v := range m.agents {
		localAgents[k] = v
	}
	m.mu.Unlock()

	if removedAgent != nil {
		removedAgent.Stop()
		_ = removedAgent.Engine.DB().Close()
	}

	m.deleteProbeSnapshot(nodeID)
	pub := m.propagateAndBuildPublishResult(ctx, root, cfgSnap, localAgents)
	return pub, nil
}

// ToggleNodeOnline toggles a node's paused/enabled state, triggering direct failover bypass or recovery.
func (m *Manager) ToggleNodeOnline(ctx context.Context, nodeID string, online bool) error {
	_, err := m.ToggleNodeOnlineWithReport(ctx, nodeID, online)
	return err
}

// ToggleNodeOnlineWithReport toggles a node's configured online flag, propagates config in parallel
// outside the manager lock, and verifies live reachability so callers never report false online success.
func (m *Manager) ToggleNodeOnlineWithReport(ctx context.Context, nodeID string, online bool) (*NodeToggleResult, error) {
	m.publishOpMu.Lock()
	defer m.publishOpMu.Unlock()
	m.mu.Lock()
	m.syncCfgFromRootWriteLocked()

	nextCfg := m.cloneConfigLocked()
	if nextCfg != nil && nextCfg.IsGraphMode() && nextCfg.Graph != nil {
		gn, ok := nextCfg.Graph.GetNode(nodeID)
		if !ok {
			m.mu.Unlock()
			return nil, fmt.Errorf("node %q not found", nodeID)
		}
		gn.Online = online
		nextCfg.Version++
		nextCfg.Graph.Version = nextCfg.Version
		agent, isLocal := m.agents[nodeID]
		if isLocal {
			agent.SetOnline(online)
		}
		for _, a := range m.agents {
			if err := a.Engine.HotReloadConfig(ctx, nextCfg); err != nil {
				if isLocal {
					agent.SetOnline(!online)
				}
				m.mu.Unlock()
				return nil, fmt.Errorf("hot-reload node %s failed: %w", a.Engine.NodeID(), err)
			}
		}
		m.cfg = nextCfg
		m.invalidateOverviewCache()
		cfgSnap := m.cloneConfigLocked()
		root := m.agents[m.rootID]
		localAgents := make(map[string]*server.NodeAgent, len(m.agents))
		for k, v := range m.agents {
			localAgents[k] = v
		}
		m.mu.Unlock()
		for _, a := range localAgents {
			a.ReconcileGraphTunnels(cfgSnap)
			for _, inc := range cfgSnap.Graph.IncidentEdges(nodeID) {
				if inc != nil {
					a.CircuitBreaker().MarkForcedOffline(storage.EdgeCheckpointKey(inc.ID), !online)
				}
			}
		}
		pub := m.propagateAndBuildPublishResult(ctx, root, cfgSnap, localAgents)
		status := model.NodeStatusPaused
		reachable := false
		probeErr := ""
		if online {
			if isLocal {
				reachable = agent.IsOnline()
				if reachable {
					status = model.NodeStatusOnline
				} else {
					status = model.NodeStatusUnreachable
				}
			} else if root != nil && gn.Endpoint != "" {
				me, _ := cfgSnap.Graph.GetNode(root.Engine.NodeID())
				if _, hErr := root.Client.HealthGraph(ctx, cfgSnap.Graph, nil, gn, me); hErr != nil {
					if _, blocked := transport.IsPolicyBlockedError(hErr); blocked {
						status = model.NodeStatusPolicyRestricted
					} else {
						status = model.NodeStatusUnreachable
					}
					probeErr = hErr.Error()
				} else {
					reachable = true
					status = model.NodeStatusOnline
				}
			} else {
				status = model.NodeStatusUnreachable
				probeErr = "endpoint 未配置"
			}
		}
		return &NodeToggleResult{
			NodeID:           nodeID,
			Online:           online && reachable,
			ConfiguredOnline: online,
			Reachable:        reachable,
			Status:           status,
			ProbeError:       probeErr,
			ConfigVersion:    cfgSnap.Version,
			PropagateErrors:  pub.PropagateErrors,
		}, nil
	}
	n, ok := nextCfg.Topology.Get(nodeID)
	if !ok {
		m.mu.Unlock()
		return nil, fmt.Errorf("node %q not found", nodeID)
	}
	n.Online = online
	nextCfg.Version++
	nextCfg.Topology.Version = nextCfg.Version

	agent, isLocal := m.agents[nodeID]
	if isLocal {
		agent.SetOnline(online)
	}
	for _, a := range m.agents {
		if err := a.Engine.HotReloadConfig(ctx, nextCfg); err != nil {
			if isLocal {
				agent.SetOnline(!online)
			}
			m.mu.Unlock()
			return nil, fmt.Errorf("hot-reload node %s failed: %w", a.Engine.NodeID(), err)
		}
	}
	m.cfg = nextCfg
	m.invalidateOverviewCache()

	// Update failover indicator flags on affected local descendants
	bypass := m.cfg.Topology.FailoverBypassTargets(m.rootID)
	bypassSet := map[string]bool{}
	for _, b := range bypass {
		bypassSet[b.ID] = true
	}
	for id, a := range m.agents {
		if bypassSet[id] {
			a.Engine.SetFailoverState(true, m.rootID)
		} else if id != m.rootID {
			a.Engine.SetFailoverState(false, "")
		}
	}

	targetCopy := *n
	cfgSnap := m.cloneConfigLocked()
	localAgents := make(map[string]*server.NodeAgent, len(m.agents))
	for id, a := range m.agents {
		localAgents[id] = a
	}
	root := m.agents[m.rootID]
	m.mu.Unlock()

	if root != nil {
		root.CircuitBreaker().MarkForcedOffline(nodeID, !online)
	}

	propErrs := make(map[string]string)
	var rawPropErrs map[string]error
	if root != nil {
		var pub *model.ConfigPublishResult
		pub, rawPropErrs = m.propagateAndBuildPublishResultWithRaw(ctx, root, cfgSnap, localAgents)
		for nid, errStr := range pub.PropagateErrors {
			propErrs[nid] = errStr
		}
	}

	res := &NodeToggleResult{
		NodeID:           nodeID,
		ConfiguredOnline: online,
		ConfigVersion:    cfgSnap.Version,
	}
	if len(propErrs) > 0 {
		res.PropagateErrors = propErrs
	}

	now := time.Now()
	switch {
	case !online:
		res.Online = false
		res.Reachable = false
		res.Status = model.NodeStatusPaused
	case isLocal:
		live := agent.IsOnline()
		res.Online = live
		res.Reachable = live
		if live {
			res.Status = model.NodeStatusOnline
		} else {
			res.Status = model.NodeStatusUnreachable
			res.ProbeError = "本地节点实例未运行"
		}
	case root == nil || targetCopy.Endpoint == "":
		res.Online = true
		res.Reachable = true
		res.Status = model.NodeStatusOnline
	default:
		// If PushConfig already failed for this target during PropagateConfigDown, report unreachable immediately
		// without burning an extra dial timeout!
		if errMsg, failed := propErrs[nodeID]; failed {
			res.Online = false
			res.Reachable = false
			rawErr := rawPropErrs[nodeID]
			if _, blocked := transport.IsPolicyBlockedError(rawErr); blocked {
				res.Status = model.NodeStatusPolicyRestricted
			} else {
				res.Status = model.NodeStatusUnreachable
			}
			res.ProbeError = errMsg
			if rawErr != nil {
				root.RecordPeerProbe(nodeID, rawErr)
			}
		} else {
			rootNode, _ := cfgSnap.Topology.Get(root.Engine.NodeID())
			st, probeErr := m.probeRemoteStatsWithErr(ctx, root, cfgSnap.Topology, &targetCopy, rootNode)
			res.Online = st.Online
			res.Reachable = st.Reachable
			res.Status = st.Status
			res.ProbeError = st.ProbeError
			if st.Reachable {
				root.CircuitBreaker().RecordSuccess(nodeID)
			} else if probeErr != nil {
				root.RecordPeerProbe(nodeID, probeErr)
			}
		}
	}

	m.setProbeSnapshot(nodeID, nodeProbeSnapshot{
		ConfiguredOnline: res.ConfiguredOnline,
		Reachable:        res.Reachable,
		Online:           res.Online,
		Status:           res.Status,
		ProbeError:       res.ProbeError,
		ProbedAt:         now,
	})
	return res, nil
}

// ListNodesWithStatus returns all configured nodes enriched with live reachability status.
// Reuses recent probe results (<= 3s old) when available and probes stale/missing enabled remote nodes in parallel.
func (m *Manager) ListNodesWithStatus(ctx context.Context) (int64, []TopologyNodeView) {
	m.mu.RLock()
	effCfg := m.effectiveCfgLocked()
	if effCfg != nil && effCfg.IsGraphMode() && effCfg.Graph != nil {
		m.mu.RUnlock()
		gov := m.GraphOverview(ctx)
		cfg := m.Config()
		out := make([]TopologyNodeView, 0, len(gov.Nodes))
		for _, st := range gov.Nodes {
			var gn *topology.GraphNode
			if cfg != nil && cfg.Graph != nil {
				gn, _ = cfg.Graph.GetNode(st.NodeID)
			}
			var dbCfg topology.DBConfig
			var tags, bizCodes []string
			if gn != nil {
				dbCfg = gn.DB
				tags = append([]string(nil), gn.Tags...)
				bizCodes = append([]string(nil), gn.BizCodes...)
			}
			out = append(out, TopologyNodeView{
				ID:               st.NodeID,
				Name:             st.Name,
				Role:             st.Role,
				Path:             "/" + st.NodeID,
				Endpoint:         st.Endpoint,
				DB:               dbCfg,
				Online:           st.Online,
				ConfiguredOnline: st.ConfiguredOnline,
				Reachable:        st.Reachable,
				Status:           st.Status,
				ProbeError:       st.ProbeError,
				Tags:             tags,
				BizCodes:         bizCodes,
			})
		}
		return gov.ConfigVersion, out
	}
	topo := effCfg.Topology.Clone()
	ver := effCfg.Version
	agents := make(map[string]*server.NodeAgent, len(m.agents))
	for k, v := range m.agents {
		agents[k] = v
	}
	root := m.agents[m.rootID]
	m.mu.RUnlock()

	var rootNode *topology.Node
	if root != nil {
		rootNode, _ = topo.Get(root.Engine.NodeID())
	}

	const cacheTTL = 3 * time.Second
	now := time.Now()
	allNodes := topo.AllSorted()
	snapshots := make(map[string]nodeProbeSnapshot, len(allNodes))
	var toProbe []*topology.Node

	for _, n := range allNodes {
		if a, isLocal := agents[n.ID]; isLocal {
			snap := nodeProbeSnapshot{ConfiguredOnline: n.Online, ProbedAt: now}
			if !n.Online {
				snap.Status = model.NodeStatusPaused
			} else if a.IsOnline() {
				snap.Reachable = true
				snap.Online = true
				snap.Status = model.NodeStatusOnline
			} else {
				snap.Status = model.NodeStatusUnreachable
				snap.ProbeError = "本地节点实例未运行"
			}
			snapshots[n.ID] = snap
			continue
		}
		if !n.Online {
			snapshots[n.ID] = nodeProbeSnapshot{
				ConfiguredOnline: false,
				Reachable:        false,
				Online:           false,
				Status:           model.NodeStatusPaused,
				ProbedAt:         now,
			}
			continue
		}
		if cached, ok := m.getProbeSnapshot(n.ID); ok && cached.ConfiguredOnline == n.Online && now.Sub(cached.ProbedAt) <= cacheTTL {
			snapshots[n.ID] = cached
			continue
		}
		if root != nil && rootNode != nil && n.Endpoint != "" {
			toProbe = append(toProbe, n)
		} else {
			snapshots[n.ID] = nodeProbeSnapshot{
				ConfiguredOnline: n.Online,
				Reachable:        n.Online,
				Online:           n.Online,
				Status:           model.NodeStatusOnline,
				ProbedAt:         now,
			}
		}
	}

	if len(toProbe) > 0 {
		for _, target := range toProbe {
			snapshots[target.ID] = nodeProbeSnapshot{
				ConfiguredOnline: target.Online,
				Reachable:        false,
				Online:           false,
				Status:           model.NodeStatusUnreachable,
				ProbeError:       "probe cancelled before completion",
			}
		}
		var rmu sync.Mutex
		var wg sync.WaitGroup
		sem := make(chan struct{}, 16)
	probeLoop:
		for _, target := range toProbe {
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				break probeLoop
			}
			if ctx.Err() != nil {
				<-sem
				break probeLoop
			}
			wg.Add(1)
			go func(t *topology.Node) {
				defer wg.Done()
				defer func() { <-sem }()
				st := m.probeRemoteStats(ctx, root, topo, t, rootNode)
				snap := nodeProbeSnapshot{
					ConfiguredOnline: st.ConfiguredOnline,
					Reachable:        st.Reachable,
					Online:           st.Online,
					Status:           st.Status,
					ProbeError:       st.ProbeError,
					ProbedAt:         time.Now(),
				}
				// Never poison shared probeCache with transient caller cancellation!
				if ctx.Err() == nil {
					m.setProbeSnapshot(t.ID, snap)
				}
				rmu.Lock()
				snapshots[t.ID] = snap
				rmu.Unlock()
			}(target)
		}
		wg.Wait()
	}

	out := make([]TopologyNodeView, 0, len(allNodes))
	for _, n := range allNodes {
		out = append(out, makeTopologyNodeView(n, snapshots[n.ID]))
	}
	return ver, out
}

// ProbeNode performs an immediate live health check against a single node.
// If an enabled remote node becomes reachable, it resets circuit-breaker backoff, pushes the latest cluster config,
// and triggers an immediate sync pass so newly unblocked nodes converge right away.
func (m *Manager) ProbeNode(ctx context.Context, nodeID string) (*NodeProbeResult, error) {
	m.mu.RLock()
	cfgSnap := m.cloneConfigLocked()
	agent, isLocal := m.agents[nodeID]
	root := m.agents[m.rootID]
	m.mu.RUnlock()

	if cfgSnap == nil {
		return nil, fmt.Errorf("cluster config unavailable")
	}
	if cfgSnap.IsGraphMode() && cfgSnap.Graph != nil {
		gn, ok := cfgSnap.Graph.GetNode(nodeID)
		if !ok {
			return nil, fmt.Errorf("node %q not found", nodeID)
		}
		res := &NodeProbeResult{
			NodeID:           nodeID,
			ConfiguredOnline: gn.Online,
			ConfigVersion:    cfgSnap.Version,
		}
		if !gn.Online {
			res.Status = model.NodeStatusPaused
			return res, nil
		}
		if isLocal {
			live := agent.IsOnline()
			res.Online = live
			res.Reachable = live
			res.ConfigSynced = live
			if live {
				res.Status = model.NodeStatusOnline
			} else {
				res.Status = model.NodeStatusUnreachable
			}
			return res, nil
		}
		if root == nil || gn.Endpoint == "" {
			res.Status = model.NodeStatusUnreachable
			res.ProbeError = "endpoint 未配置"
			return res, nil
		}
		me, _ := cfgSnap.Graph.GetNode(root.Engine.NodeID())
		if _, err := root.Client.HealthGraph(ctx, cfgSnap.Graph, nil, gn, me); err != nil {
			if _, blocked := transport.IsPolicyBlockedError(err); blocked {
				res.Status = model.NodeStatusPolicyRestricted
			} else {
				res.Status = model.NodeStatusUnreachable
			}
			res.ProbeError = err.Error()
			return res, nil
		}
		res.Online = true
		res.Reachable = true
		res.Status = model.NodeStatusOnline
		for _, inc := range cfgSnap.Graph.IncidentEdges(nodeID) {
			if inc != nil {
				root.CircuitBreaker().RecordSuccess(storage.EdgeCheckpointKey(inc.ID))
			}
		}
		if _, err := root.Client.PushConfigGraph(ctx, cfgSnap.Graph, gn, me, cfgSnap); err == nil {
			res.ConfigSynced = true
		}
		_ = root.Client.TriggerRemoteSyncGraph(ctx, cfgSnap.Graph, gn, me)
		return res, nil
	}
	if cfgSnap.Topology == nil {
		return nil, fmt.Errorf("cluster config unavailable")
	}
	target, ok := cfgSnap.Topology.Get(nodeID)
	if !ok {
		return nil, fmt.Errorf("node %q not found", nodeID)
	}

	res := &NodeProbeResult{
		NodeID:           nodeID,
		ConfiguredOnline: target.Online,
		ConfigVersion:    cfgSnap.Version,
	}

	if !target.Online {
		res.Status = model.NodeStatusPaused
		m.setProbeSnapshot(nodeID, nodeProbeSnapshot{
			ConfiguredOnline: false,
			Reachable:        false,
			Online:           false,
			Status:           model.NodeStatusPaused,
			ProbedAt:         time.Now(),
		})
		return res, nil
	}

	if isLocal {
		live := agent.IsOnline()
		res.Online = live
		res.Reachable = live
		res.ConfigSynced = live
		if live {
			res.Status = model.NodeStatusOnline
		} else {
			res.Status = model.NodeStatusUnreachable
			res.ProbeError = "本地节点实例未运行"
		}
		m.setProbeSnapshot(nodeID, nodeProbeSnapshot{
			ConfiguredOnline: true,
			Reachable:        live,
			Online:           live,
			Status:           res.Status,
			ProbeError:       res.ProbeError,
			ProbedAt:         time.Now(),
		})
		return res, nil
	}

	if root == nil || target.Endpoint == "" {
		res.Online = true
		res.Reachable = true
		res.Status = model.NodeStatusOnline
		return res, nil
	}

	rootNode, _ := cfgSnap.Topology.Get(root.Engine.NodeID())
	st, probeErr := m.probeRemoteStatsWithErr(ctx, root, cfgSnap.Topology, target, rootNode)
	res.Online = st.Online
	res.Reachable = st.Reachable
	res.Status = st.Status
	res.ProbeError = st.ProbeError

	m.setProbeSnapshot(nodeID, nodeProbeSnapshot{
		ConfiguredOnline: true,
		Reachable:        st.Reachable,
		Online:           st.Online,
		Status:           st.Status,
		ProbeError:       st.ProbeError,
		ProbedAt:         time.Now(),
	})

	if !st.Reachable {
		if probeErr != nil {
			root.RecordPeerProbe(nodeID, probeErr)
		}
		return res, nil
	}

	root.CircuitBreaker().RecordSuccess(nodeID)
	pushCtx, pushCancel := context.WithTimeout(ctx, 5*time.Second)
	defer pushCancel()
	if err := root.Client.PushConfig(pushCtx, cfgSnap.Topology, target, rootNode, cfgSnap); err == nil {
		res.ConfigSynced = true
	} else {
		res.ProbeError = err.Error()
	}

	syncCtx, syncCancel := context.WithTimeout(ctx, 5*time.Second)
	defer syncCancel()
	_ = root.SyncOnce(syncCtx)
	_ = root.Client.TriggerRemoteSync(syncCtx, cfgSnap.Topology, target, rootNode)
	return res, nil
}

const lastConfigPublishKey = "last_config_publish"

// computeConfigDigest computes a short deterministic digest over topology + rules with node credentials stripped.
func computeConfigDigest(cfg *model.ClusterConfig) string {
	return model.ComputeConfigDigest(cfg)
}

// LatestPublishReport returns a copy of the most recent cluster-wide config publish report,
// loading or refreshing the persisted copy from root's _sync_config_store after restarts or HA failovers.
func (m *Manager) LatestPublishReport() *model.ConfigPublishResult {
	var activeVer int64
	if cfg := m.Config(); cfg != nil {
		activeVer = cfg.Version
	}
	m.publishMu.RLock()
	lp := m.lastPublish
	m.publishMu.RUnlock()
	if lp == nil || (activeVer > 0 && lp.ConfigVersion < activeVer) {
		if root := m.RootAgent(); root != nil && root.Engine != nil && root.Engine.DB() != nil {
			loadCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, raw, found, err := root.Engine.DB().LoadConfig(loadCtx, lastConfigPublishKey)
			cancel()
			if err == nil && found && len(raw) > 0 {
				var loaded model.ConfigPublishResult
				if json.Unmarshal(raw, &loaded) == nil && loaded.ConfigVersion > 0 {
					m.publishMu.Lock()
					if m.lastPublish == nil || loaded.ConfigVersion > m.lastPublish.ConfigVersion {
						m.lastPublish = &loaded
					}
					lp = m.lastPublish
					m.publishMu.Unlock()
				}
			}
		}
	}
	if lp == nil {
		return nil
	}
	cp := *lp
	if len(lp.Nodes) > 0 {
		cp.Nodes = append([]model.NodePublishStatus(nil), lp.Nodes...)
	}
	if len(lp.PropagateErrors) > 0 {
		cp.PropagateErrors = make(map[string]string, len(lp.PropagateErrors))
		for k, v := range lp.PropagateErrors {
			cp.PropagateErrors[k] = v
		}
	}
	return &cp
}

func (m *Manager) recordPublishReport(ctx context.Context, res *model.ConfigPublishResult) {
	if res == nil {
		return
	}
	m.publishMu.RLock()
	stale := m.lastPublish != nil && m.lastPublish.ConfigVersion > res.ConfigVersion
	m.publishMu.RUnlock()
	if stale {
		return
	}
	// Perform DB persistence OUTSIDE publishMu so slow/stalled DB writes never block concurrent readers!
	root := m.RootAgent()
	if root != nil && root.Engine != nil && root.Engine.DB() != nil {
		raw, err := json.Marshal(res)
		if err == nil {
			baseCtx := ctx
			if baseCtx == nil {
				baseCtx = context.Background()
			}
			writeCtx, cancel := context.WithTimeout(context.WithoutCancel(baseCtx), 5*time.Second)
			if fencedCtx, isLeader := root.LeaderWriteContext(writeCtx); !isLeader {
				err = fmt.Errorf("local node is standby (HA leader lease not held)")
			} else {
				err = root.Engine.DB().SaveConfig(fencedCtx, lastConfigPublishKey, res.ConfigVersion, raw)
			}
			cancel()
		}
		if err != nil {
			res.PersistError = err.Error()
		}
	}
	m.publishMu.Lock()
	if m.lastPublish == nil || m.lastPublish.ConfigVersion <= res.ConfigVersion {
		m.lastPublish = res
	}
	m.publishMu.Unlock()
}

func (m *Manager) propagateAndBuildPublishResult(ctx context.Context, root *server.NodeAgent, cfg *model.ClusterConfig, localAgents map[string]*server.NodeAgent) *model.ConfigPublishResult {
	res, _ := m.propagateAndBuildPublishResultWithRaw(ctx, root, cfg, localAgents)
	return res
}

func (m *Manager) propagateAndBuildPublishResultWithRaw(ctx context.Context, root *server.NodeAgent, cfg *model.ClusterConfig, localAgents map[string]*server.NodeAgent) (*model.ConfigPublishResult, map[string]error) {
	res := &model.ConfigPublishResult{
		ConfigVersion:   0,
		ConfigDigest:    computeConfigDigest(cfg),
		PublishedAt:     time.Now(),
		PropagateErrors: make(map[string]string),
	}
	if cfg == nil {
		return res, nil
	}
	if cfg.IsGraphMode() && cfg.Graph != nil {
		res.ConfigVersion = cfg.Version
		var rawErrs map[string]error
		var receipts map[string]*model.ApplyConfigReceipt
		if root != nil {
			rawErrs, receipts = root.PropagateGraphConfigWithReceipts(ctx, cfg)
		}
		for nid, err := range rawErrs {
			if err != nil {
				res.PropagateErrors[nid] = err.Error()
			}
		}
		allNodes := cfg.Graph.AllNodesSorted()
		res.TotalNodes = len(allNodes)
		res.Nodes = make([]model.NodePublishStatus, 0, len(allNodes))
		for _, gn := range allNodes {
			st := model.NodePublishStatus{NodeID: gn.ID, NodeName: gn.Name}
			rec := receipts[gn.ID]
			if a := localAgents[gn.ID]; a != nil {
				if active := a.Engine.Config(); active != nil {
					st.ActiveVersion = active.Version
				}
				st.PersistedVersion = a.Engine.PersistedConfigVersion()
				digest, activatedAt := a.Engine.ConfigActivationMeta()
				st.ConfigDigest = digest
				if !activatedAt.IsZero() {
					st.ActivatedAt = &activatedAt
				}
			} else if rec != nil {
				st.ActiveVersion = rec.Version
				st.PersistedVersion = rec.PersistedVersion
				st.ConfigDigest = rec.ConfigDigest
				st.ActivatedAt = rec.ActivatedAt
			}
			switch {
			case res.PropagateErrors[gn.ID] != "":
				st.Status = "failed"
				st.Error = res.PropagateErrors[gn.ID]
				res.FailedNodes++
			case st.ActiveVersion == cfg.Version && st.PersistedVersion == cfg.Version &&
				st.ConfigDigest == res.ConfigDigest && st.ActivatedAt != nil:
				st.Status = "applied"
				res.AppliedNodes++
			case !gn.Online || (gn.Endpoint == "" && localAgents[gn.ID] == nil):
				st.Status = "offline"
				st.Error = "节点已暂停或未配置访问地址，等待恢复后确认"
			default:
				st.Status = "pending"
				st.Error = "尚未收到与本次发布匹配的生效回执"
			}
			res.Nodes = append(res.Nodes, st)
		}
		if len(res.PropagateErrors) == 0 {
			res.PropagateErrors = nil
		}
		m.recordPublishReport(ctx, res)
		return res, rawErrs
	}
	if cfg.Topology == nil {
		return res, nil
	}
	res.ConfigVersion = cfg.Version

	var rawErrs map[string]error
	var receipts map[string]*model.ApplyConfigReceipt
	if root != nil {
		rawErrs, receipts = root.PropagateConfigDownWithReceipts(ctx, cfg)
	}
	for nid, err := range rawErrs {
		if err != nil {
			res.PropagateErrors[nid] = err.Error()
		}
	}

	allNodes := cfg.Topology.AllSorted()
	res.TotalNodes = len(allNodes)
	res.Nodes = make([]model.NodePublishStatus, 0, len(allNodes))
	for _, n := range allNodes {
		st := model.NodePublishStatus{
			NodeID:   n.ID,
			NodeName: n.Name,
		}
		rec := receipts[n.ID]
		if a := localAgents[n.ID]; a != nil {
			if active := a.Engine.Config(); active != nil {
				st.ActiveVersion = active.Version
			}
			st.PersistedVersion = a.Engine.PersistedConfigVersion()
			digest, activatedAt := a.Engine.ConfigActivationMeta()
			st.ConfigDigest = digest
			if !activatedAt.IsZero() {
				st.ActivatedAt = &activatedAt
			}
		} else if rec != nil {
			st.ActiveVersion = rec.Version
			st.PersistedVersion = rec.PersistedVersion
			st.ConfigDigest = rec.ConfigDigest
			st.ActivatedAt = rec.ActivatedAt
		}
		switch {
		case res.PropagateErrors[n.ID] != "":
			st.Status = "failed"
			st.Error = res.PropagateErrors[n.ID]
			res.FailedNodes++
		case st.ActiveVersion == cfg.Version && st.PersistedVersion == cfg.Version &&
			st.ConfigDigest == res.ConfigDigest && st.ActivatedAt != nil:
			st.Status = "applied"
			res.AppliedNodes++
		case !n.Online || n.Endpoint == "" && localAgents[n.ID] == nil:
			st.Status = "offline"
			st.Error = "节点已暂停或未配置访问地址，等待恢复后确认"
		default:
			st.Status = "pending"
			st.Error = "尚未收到与本次发布匹配的生效回执"
		}
		res.Nodes = append(res.Nodes, st)
	}
	if len(res.PropagateErrors) == 0 {
		res.PropagateErrors = nil
	}
	m.recordPublishReport(ctx, res)
	return res, rawErrs
}

// PropagateConfigWithReport pushes the current cluster configuration down to all reachable descendants
// and returns a detailed per-node publish report.
func (m *Manager) PropagateConfigWithReport(ctx context.Context) *model.ConfigPublishResult {
	m.mu.RLock()
	cfg := m.cloneConfigLocked()
	root := m.agents[m.rootID]
	localAgents := make(map[string]*server.NodeAgent, len(m.agents))
	for k, v := range m.agents {
		localAgents[k] = v
	}
	m.mu.RUnlock()

	if cfg == nil {
		return &model.ConfigPublishResult{PublishedAt: time.Now()}
	}
	return m.propagateAndBuildPublishResult(ctx, root, cfg, localAgents)
}

func (m *Manager) PropagateConfig(ctx context.Context) (int64, map[string]string) {
	pub := m.PropagateConfigWithReport(ctx)
	errMap := make(map[string]string)
	for k, v := range pub.PropagateErrors {
		errMap[k] = v
	}
	return pub.ConfigVersion, errMap
}

// UpsertRule creates or updates a SyncRule and hot-reloads it across the entire tree without downtime!
func (m *Manager) UpsertRule(ctx context.Context, rule *rules.SyncRule) (*rules.SyncRule, error) {
	saved, _, err := m.UpsertRuleWithReport(ctx, rule)
	return saved, err
}

// UpsertRuleWithReport creates or updates a SyncRule and returns the per-node config rollout report.
func (m *Manager) UpsertRuleWithReport(ctx context.Context, rule *rules.SyncRule) (*rules.SyncRule, *model.ConfigPublishResult, error) {
	return m.UpsertRuleAtVersion(ctx, rule, 0)
}

// UpsertRuleAtVersion applies a draft only if the authoritative configuration still has the previewed version.
func (m *Manager) UpsertRuleAtVersion(ctx context.Context, rule *rules.SyncRule, expectedVersion int64) (*rules.SyncRule, *model.ConfigPublishResult, error) {
	m.publishOpMu.Lock()
	defer m.publishOpMu.Unlock()
	m.mu.Lock()
	m.syncCfgFromRootWriteLocked()
	if m.cfg == nil || m.cfg.IsGraphMode() || m.cfg.Topology == nil {
		m.mu.Unlock()
		return nil, nil, fmt.Errorf("legacy global rule upsert is not supported in graph mode; configure edge rules or templates in GraphSync Studio")
	}
	nextCfg := m.cloneConfigLocked()
	if expectedVersion > 0 && nextCfg.Version != expectedVersion {
		m.mu.Unlock()
		return nil, nil, &RuleVersionMismatchError{Expected: expectedVersion, Current: nextCfg.Version}
	}
	if err := normalizeRuleDraft(rule); err != nil {
		m.mu.Unlock()
		return nil, nil, err
	}
	stagedRules, _, err := stageRuleDraft(nextCfg.Rules, rule)
	if err != nil {
		m.mu.Unlock()
		return nil, nil, err
	}
	nextCfg.Rules = stagedRules
	nextCfg.Version++

	root := m.agents[m.rootID]
	if root == nil {
		m.mu.Unlock()
		return nil, nil, fmt.Errorf("root agent unavailable")
	}
	if err := root.Engine.HotReloadConfig(ctx, nextCfg); err != nil {
		m.mu.Unlock()
		return nil, nil, err
	}
	m.cfg = nextCfg
	m.invalidateOverviewCache()
	cfgSnap := m.cloneConfigLocked()
	localAgents := make(map[string]*server.NodeAgent, len(m.agents))
	for k, v := range m.agents {
		localAgents[k] = v
	}
	m.mu.Unlock()

	pub := m.propagateAndBuildPublishResult(ctx, root, cfgSnap, localAgents)
	return rule, pub, nil
}

// DeleteRule removes a SyncRule by ID and drops its triggers cleanly across nodes.
func (m *Manager) DeleteRule(ctx context.Context, ruleID string) error {
	_, err := m.DeleteRuleWithReport(ctx, ruleID)
	return err
}

// DeleteRuleWithReport removes a SyncRule by ID and returns the per-node config rollout report.
func (m *Manager) DeleteRuleWithReport(ctx context.Context, ruleID string) (*model.ConfigPublishResult, error) {
	m.publishOpMu.Lock()
	defer m.publishOpMu.Unlock()
	m.mu.Lock()
	m.syncCfgFromRootWriteLocked()
	if m.cfg == nil || m.cfg.IsGraphMode() || m.cfg.Topology == nil {
		m.mu.Unlock()
		return nil, fmt.Errorf("legacy global rule delete is not supported in graph mode; edit edge rules or templates in GraphSync Studio")
	}

	nextCfg := m.cloneConfigLocked()
	next := make([]*rules.SyncRule, 0, len(nextCfg.Rules))
	found := false
	for _, r := range nextCfg.Rules {
		if r.ID == ruleID {
			found = true
			continue
		}
		next = append(next, r)
	}
	if !found {
		m.mu.Unlock()
		return nil, fmt.Errorf("rule %q not found", ruleID)
	}
	nextCfg.Rules = next
	nextCfg.Version++

	root := m.agents[m.rootID]
	if root == nil {
		m.mu.Unlock()
		return nil, fmt.Errorf("root agent unavailable")
	}
	if err := root.Engine.HotReloadConfig(ctx, nextCfg); err != nil {
		m.mu.Unlock()
		return nil, err
	}
	m.cfg = nextCfg
	m.invalidateOverviewCache()
	cfgSnap := m.cloneConfigLocked()
	localAgents := make(map[string]*server.NodeAgent, len(m.agents))
	for k, v := range m.agents {
		localAgents[k] = v
	}
	m.mu.Unlock()

	pub := m.propagateAndBuildPublishResult(ctx, root, cfgSnap, localAgents)
	return pub, nil
}

// ClusterOverview aggregates real-time status, links, and KPIs across all nodes
// from the observing console node's network perspective.
type ClusterOverview struct {
	Mode                  string                   `json:"mode,omitempty"`
	ConfigVersion         int64                    `json:"config_version"`
	ObserverNodeID        string                   `json:"observer_node_id,omitempty"`
	ObserverNodeName      string                   `json:"observer_node_name,omitempty"`
	ObserverLevel         int                      `json:"observer_level"`
	Nodes                 []model.NodeRuntimeStats `json:"nodes"`
	Links                 []TopologyLink           `json:"links"`
	TotalOutbox           int64                    `json:"total_outbox"`
	TotalApplied          int64                    `json:"total_applied"`
	PendingConflicts      int64                    `json:"pending_conflicts"`
	PendingDLQ            int64                    `json:"pending_dlq"`
	OpenHistoryGaps       int                      `json:"open_history_gaps,omitempty"`
	OnlineNodes           int                      `json:"online_nodes"`
	TotalNodes            int                      `json:"total_nodes"`
	ObservableNodes       int                      `json:"observable_nodes"`
	PolicyRestrictedNodes int                      `json:"policy_restricted_nodes,omitempty"`
	PausedNodes           int                      `json:"paused_nodes,omitempty"`
	UnreachableNodes      int                      `json:"unreachable_nodes,omitempty"`
	FailoverActive        bool                     `json:"failover_active"`
}

type TopologyLink struct {
	FromID        string `json:"from_id"`
	ToID          string `json:"to_id"`
	TransportMode string `json:"transport_mode"`
	DialDirection string `json:"dial_direction"` // "parent_to_child" | "bidirectional" | "bastion_to_parent" | "failover_bypass"
	Active        bool   `json:"active"`
	Status        string `json:"status"`
	IsFailover    bool   `json:"is_failover"`
	PolicyNote    string `json:"policy_note"`
}

func (m *Manager) Overview(ctx context.Context) ClusterOverview {
	m.mu.RLock()
	effCfg := m.effectiveCfgLocked()
	if effCfg != nil && effCfg.IsGraphMode() && effCfg.Graph != nil {
		m.mu.RUnlock()
		gov := m.GraphOverview(ctx)
		ov := ClusterOverview{
			Mode:             "graph",
			ConfigVersion:    gov.ConfigVersion,
			Nodes:            gov.Nodes,
			TotalOutbox:      gov.TotalOutbox,
			TotalApplied:     gov.TotalApplied,
			PendingConflicts: gov.PendingConflicts,
			PendingDLQ:       gov.PendingDLQ,
			OpenHistoryGaps:  gov.OpenHistoryGaps,
			OnlineNodes:      gov.OnlineNodes,
			TotalNodes:       gov.TotalNodes,
			ObservableNodes:  gov.TotalNodes,
			PausedNodes:      gov.PausedNodes,
			UnreachableNodes: gov.UnreachableNodes,
		}
		for _, ev := range gov.Edges {
			if ev.Edge == nil {
				continue
			}
			ov.Links = append(ov.Links, TopologyLink{
				FromID:        ev.Edge.SourceNodeID,
				ToID:          ev.Edge.TargetNodeID,
				TransportMode: string(ev.Edge.TransportMode),
				DialDirection: string(ev.Edge.DialDirection),
				Active:        ev.Status == "active",
				Status:        ev.Status,
				PolicyNote:    ev.Edge.Name,
			})
		}
		return ov
	}
	topo := effCfg.Topology.Clone()
	ver := effCfg.Version
	agents := make(map[string]*server.NodeAgent, len(m.agents))
	for k, v := range m.agents {
		agents[k] = v
	}
	m.mu.RUnlock()

	// Brief 1.5s cache + singleflight coalescing for multi-node deployments so concurrent /metrics scrapes
	// and UI polls never trigger redundant cluster-wide remote health probe storms or poison cache on caller cancel!
	useCache := m.dataDir == "" && len(topo.Nodes) > len(agents)
	if useCache {
		m.ovCacheMu.Lock()
		if m.ovCache != nil && m.ovCache.ConfigVersion == ver && time.Since(m.ovCacheAt) < 1500*time.Millisecond {
			cached := cloneClusterOverview(*m.ovCache)
			m.ovCacheMu.Unlock()
			return cached
		}
		m.ovCacheMu.Unlock()

		sfKey := fmt.Sprintf("tree-ov:%d", ver)
		ch := m.ovSF.DoChan(sfKey, func() (any, error) {
			m.ovCacheMu.Lock()
			if m.ovCache != nil && m.ovCache.ConfigVersion == ver && time.Since(m.ovCacheAt) < 1500*time.Millisecond {
				cached := cloneClusterOverview(*m.ovCache)
				m.ovCacheMu.Unlock()
				return cached, nil
			}
			m.ovCacheMu.Unlock()

			baseCtx := m.ctx
			if baseCtx == nil {
				baseCtx = context.Background()
			}
			probeCtx, cancel := context.WithTimeout(baseCtx, 4*time.Second)
			defer cancel()
			ov := m.buildTreeOverview(probeCtx, topo, ver, agents)
			if probeCtx.Err() == nil {
				m.ovCacheMu.Lock()
				cp := cloneClusterOverview(ov)
				m.ovCache = &cp
				m.ovCacheAt = time.Now()
				m.ovCacheMu.Unlock()
			}
			return ov, nil
		})
		select {
		case res := <-ch:
			return cloneClusterOverview(res.Val.(ClusterOverview))
		case <-ctx.Done():
			return ClusterOverview{Mode: "tree", ConfigVersion: ver, TotalNodes: len(topo.Nodes)}
		}
	}
	return m.buildTreeOverview(ctx, topo, ver, agents)
}

func cloneClusterOverview(ov ClusterOverview) ClusterOverview {
	cp := ov
	if len(ov.Nodes) > 0 {
		cp.Nodes = append([]model.NodeRuntimeStats(nil), ov.Nodes...)
	}
	if len(ov.Links) > 0 {
		cp.Links = append([]TopologyLink(nil), ov.Links...)
	}
	return cp
}

func (m *Manager) buildTreeOverview(ctx context.Context, topo *topology.Topology, ver int64, agents map[string]*server.NodeAgent) ClusterOverview {

	ov := ClusterOverview{
		Mode:          "tree",
		ConfigVersion: ver,
		TotalNodes:    len(topo.Nodes),
	}

	root := agents[m.rootID]
	var rootNode *topology.Node
	if root != nil {
		rootNode, _ = topo.Get(root.Engine.NodeID())
		if rootNode != nil {
			ov.ObserverNodeID = rootNode.ID
			ov.ObserverNodeName = rootNode.Name
			ov.ObserverLevel = rootNode.Level
		}
	}

	// Probe enabled remote nodes in parallel so multi-node deployments report live health & auto-failover!
	// Collect online remote targets first and write parallel probe results into disjoint slice slots,
	// then merge into remoteStats on the single caller goroutine (zero concurrent map access).
	remoteStats := make(map[string]model.NodeRuntimeStats)
	var toProbe []*topology.Node
	for _, n := range topo.AllSorted() {
		if _, isLocal := agents[n.ID]; isLocal || root == nil || rootNode == nil || n.Endpoint == "" {
			continue
		}
		if !n.Online {
			remoteStats[n.ID] = m.probeRemoteStats(ctx, root, topo, n, rootNode)
			continue
		}
		toProbe = append(toProbe, n)
	}
	inToProbe := make(map[string]bool, len(toProbe))
	for _, target := range toProbe {
		inToProbe[target.ID] = true
	}
	if len(toProbe) > 0 {
		probed := make([]model.NodeRuntimeStats, len(toProbe))
		probedDone := make([]bool, len(toProbe))
		var wg sync.WaitGroup
		sem := make(chan struct{}, 16)
	treeProbeLoop:
		for i, target := range toProbe {
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				break treeProbeLoop
			}
			if ctx.Err() != nil {
				<-sem
				break treeProbeLoop
			}
			wg.Add(1)
			go func(idx int, t *topology.Node) {
				defer wg.Done()
				defer func() { <-sem }()
				probed[idx] = m.probeRemoteStats(ctx, root, topo, t, rootNode)
				probedDone[idx] = true
			}(i, target)
		}
		wg.Wait()
		for i, target := range toProbe {
			if probedDone[i] {
				remoteStats[target.ID] = probed[i]
			}
		}
	}

	// Build effective live topology reflecting real container crashes vs manual pauses
	now := time.Now()
	liveTopo := topo.Clone()
	nodeStatus := make(map[string]string, len(topo.Nodes))
	reportedDown := make(map[[2]string]bool)
	for _, n := range topo.AllSorted() {
		var st model.NodeRuntimeStats
		wasProbed := false
		if a, ok := agents[n.ID]; ok {
			wasProbed = true
			st = a.Engine.RuntimeStats(ctx)
			st.ConfiguredOnline = n.Online
			st.LeaderActive = a.IsLeader()
			st.UnreachablePeers = a.CircuitBreaker().OpenPeers()
			if !n.Online {
				st.Online = false
				st.Reachable = false
				st.Status = model.NodeStatusPaused
				st.ProbeError = ""
			} else if a.IsOnline() {
				st.Online = true
				st.Reachable = true
				st.Status = model.NodeStatusOnline
				st.ProbeError = ""
			} else {
				st.Online = false
				st.Reachable = false
				st.Status = model.NodeStatusUnreachable
				st.ProbeError = "本地节点实例未运行"
			}
		} else if rs, ok := remoteStats[n.ID]; ok {
			wasProbed = true
			st = rs
		} else if inToProbe[n.ID] {
			// Probe budget/context expired before this remote node could be polled:
			// NEVER fabricate "online" or poison probeCache!
			errMsg := "probe timed out before reaching node"
			if ctx.Err() != nil {
				errMsg = ctx.Err().Error()
			}
			st = model.NodeRuntimeStats{
				NodeID:           n.ID,
				Name:             n.Name,
				Role:             n.Role,
				Level:            n.Level,
				ParentID:         n.ParentID,
				Path:             n.Path,
				Endpoint:         n.Endpoint,
				Driver:           n.DB.Driver,
				CaptureMode:      string(n.DB.CaptureMode),
				TransportMode:    string(n.TransportMode),
				Online:           false,
				ConfiguredOnline: n.Online,
				Reachable:        false,
				Status:           model.NodeStatusUnreachable,
				ProbeError:       errMsg,
			}
		} else {
			wasProbed = true
			status := model.NodeStatusPaused
			if n.Online {
				status = model.NodeStatusOnline
			}
			st = model.NodeRuntimeStats{
				NodeID:           n.ID,
				Name:             n.Name,
				Role:             n.Role,
				Level:            n.Level,
				ParentID:         n.ParentID,
				Path:             n.Path,
				Endpoint:         n.Endpoint,
				Driver:           n.DB.Driver,
				CaptureMode:      string(n.DB.CaptureMode),
				TransportMode:    string(n.TransportMode),
				Online:           n.Online,
				ConfiguredOnline: n.Online,
				Reachable:        n.Online,
				Status:           status,
			}
		}
		if wasProbed && ctx.Err() == nil {
			m.setProbeSnapshot(n.ID, nodeProbeSnapshot{
				ConfiguredOnline: st.ConfiguredOnline,
				Reachable:        st.Reachable,
				Online:           st.Online,
				Status:           st.Status,
				ProbeError:       st.ProbeError,
				ProbedAt:         now,
			})
		}
		if ln, ok := liveTopo.Nodes[n.ID]; ok {
			ln.Online = st.Online
		}
		ov.Nodes = append(ov.Nodes, st)
		nodeStatus[n.ID] = st.Status
		for _, peerID := range st.UnreachablePeers {
			reportedDown[[2]string{n.ID, peerID}] = true
		}
		switch st.Status {
		case model.NodeStatusOnline:
			ov.OnlineNodes++
		case model.NodeStatusPolicyRestricted:
			ov.PolicyRestrictedNodes++
		case model.NodeStatusPaused:
			ov.PausedNodes++
		case model.NodeStatusUnreachable:
			ov.UnreachableNodes++
		default:
			if st.Online {
				ov.OnlineNodes++
			}
		}
		ov.TotalOutbox += st.OutboxSeq
		ov.TotalApplied += st.AppliedCount
		ov.PendingConflicts += st.PendingConflicts
		ov.PendingDLQ += st.PendingDLQ
		ov.OpenHistoryGaps += st.OpenHistoryGaps
	}
	ov.ObservableNodes = ov.TotalNodes - ov.PolicyRestrictedNodes
	if ov.ObservableNodes < 0 {
		ov.ObservableNodes = 0
	}

	// Evaluate primary links independently of whether a bypass is available.
	for _, n := range liveTopo.AllSorted() {
		if n.ParentID == "" {
			continue
		}
		parent, _ := liveTopo.Get(n.ParentID)
		dialDir := "parent_to_child"
		note := "上级主动拉推（穿透单向防火墙，免跳板机）"
		switch n.TransportMode {
		case topology.TransportReverseWSTunnel:
			dialDir = "parent_to_child"
			note = "上级发起反向全双工 WS 隧道（亚秒实时双向推流）"
		case topology.TransportDirectPushPull:
			dialDir = "bidirectional"
			note = "上下级直连双向实时同步"
		case topology.TransportSSHBastion:
			dialDir = "bastion_to_parent"
			note = "经 SSH 跳板机加密隧道主动上报"
		}
		fromStatus, toStatus := nodeStatus[n.ParentID], nodeStatus[n.ID]
		var status string
		switch {
		case parent == nil || reportedDown[[2]string{n.ParentID, n.ID}] || reportedDown[[2]string{n.ID, n.ParentID}],
			fromStatus == model.NodeStatusUnreachable || toStatus == model.NodeStatusUnreachable,
			fromStatus == model.NodeStatusPaused || toStatus == model.NodeStatusPaused:
			status = "inactive"
		case fromStatus == model.NodeStatusPolicyRestricted || toStatus == model.NodeStatusPolicyRestricted:
			status = "policy_restricted"
		default:
			status = "active"
		}
		ov.Links = append(ov.Links, TopologyLink{
			FromID:        n.ParentID,
			ToID:          n.ID,
			TransportMode: string(n.TransportMode),
			DialDirection: dialDir,
			Active:        status == "active",
			Status:        status,
			IsFailover:    false,
			PolicyNote:    note,
		})
	}

	// Add active direct failover bypass links (covers BOTH whole-branch outages AND partial-partition per-edge bypasses!)
	// Only compute global root failover bypass arcs when observing from root (Level 0) or an in-process demo cluster;
	// a non-root observer cannot probe cross-branch/upper nodes due to asymmetric firewall policy and must not fabricate failover arcs.
	if rootLive := liveTopo.Root(); rootLive != nil && rootLive.Online && (rootNode == nil || rootNode.Level == 0) {
		bypassAdded := make(map[string]bool)
		appendBypassLink := func(targetID, note string) {
			if targetID == "" || targetID == rootLive.ID || bypassAdded[targetID] {
				return
			}
			tNode, ok := liveTopo.Get(targetID)
			if !ok || !tNode.Online {
				return
			}
			bypassAdded[targetID] = true
			ov.FailoverActive = true
			ov.Links = append(ov.Links, TopologyLink{
				FromID:        rootLive.ID,
				ToID:          targetID,
				TransportMode: "failover_direct",
				DialDirection: "failover_bypass",
				Active:        true,
				Status:        "active",
				IsFailover:    true,
				PolicyNote:    note,
			})
		}

		for _, target := range liveTopo.FailoverBypassTargets(rootLive.ID) {
			appendBypassLink(target.ID, "中间层离线！集团已自动激活直连站级容灾旁路")
		}
		if root != nil {
			for _, targetID := range root.Engine.ActiveBypassTargets() {
				appendBypassLink(targetID, "检测到局部链路分区！集团已激活直连站级三角容灾旁路")
			}
		}

		// Align bypass badges with the reported active routes.
		if len(bypassAdded) > 0 {
			for i := range ov.Nodes {
				if ov.Nodes[i].NodeID == rootLive.ID || bypassAdded[ov.Nodes[i].NodeID] {
					ov.Nodes[i].FailoverActive = true
				}
			}
		} else {
			// No reachable bypass link is active right now: clear stale root failover badge so Overview never shows an orphan failover flag.
			for i := range ov.Nodes {
				if ov.Nodes[i].NodeID == rootLive.ID {
					ov.Nodes[i].FailoverActive = false
				}
			}
		}
	}

	return ov
}

// ClusterConflictItem binds a ConflictRecord to the node where it was observed.
type ClusterConflictItem struct {
	NodeID string `json:"node_id"`
	model.ConflictRecord
}

// UnmarshalJSON ensures both the outer node_id and embedded ConflictRecord (with 64-bit number preservation) decode cleanly.
func (c *ClusterConflictItem) UnmarshalJSON(data []byte) error {
	if err := c.ConflictRecord.UnmarshalJSON(data); err != nil {
		return err
	}
	var meta struct {
		NodeID string `json:"node_id"`
	}
	if err := json.Unmarshal(data, &meta); err != nil {
		return err
	}
	c.NodeID = meta.NodeID
	return nil
}

// ClusterDLQItem binds a DLQRecord to the node where it was quarantined.
type ClusterDLQItem struct {
	NodeID string `json:"node_id"`
	model.DLQRecord
}

// ClusterEventItem binds a SyncEvent to the node outbox where it was observed.
type ClusterEventItem struct {
	ObservedOn string `json:"observed_on"`
	model.SyncEvent
}

// UnmarshalJSON ensures both the outer observed_on and embedded SyncEvent (with 64-bit number preservation) decode cleanly.
func (e *ClusterEventItem) UnmarshalJSON(data []byte) error {
	if err := e.SyncEvent.UnmarshalJSON(data); err != nil {
		return err
	}
	var meta struct {
		ObservedOn string `json:"observed_on"`
	}
	if err := json.Unmarshal(data, &meta); err != nil {
		return err
	}
	e.ObservedOn = meta.ObservedOn
	return nil
}

// NodeQueryStatus constants describe per-node execution outcomes for federated cluster queries.
const (
	NodeQueryOK               = "ok"
	NodeQueryOffline          = "offline"
	NodeQueryTimeout          = "timeout"
	NodeQueryPolicyRestricted = "policy_restricted"
	NodeQueryFailed           = "failed"

	CountScopeAllRequested = "all_requested_nodes"
	CountScopeReachable    = "reachable_nodes_only"
	CountScopeNone         = "no_reachable_nodes"
)

// NodeQueryStatus records the query outcome for a single requested node in a cluster query.
type NodeQueryStatus struct {
	NodeID   string `json:"node_id"`
	NodeName string `json:"node_name,omitempty"`
	Status   string `json:"status"` // ok | offline | timeout | failed
	Error    string `json:"error,omitempty"`
}

// QueryCoverage reports exact node coverage and count scope for federated cluster queries
// so operators never mistake partial/unreachable results for zero cluster-wide backlog.
type QueryCoverage struct {
	Scope          string            `json:"scope"`           // "all" | "single"
	RequestedNodes int               `json:"requested_nodes"` // Total nodes in requested query scope
	QueriedNodes   int               `json:"queried_nodes"`   // Nodes successfully queried
	MissingNodes   []string          `json:"missing_nodes,omitempty"`
	Complete       bool              `json:"complete"`    // QueriedNodes == RequestedNodes && RequestedNodes > 0
	CountScope     string            `json:"count_scope"` // all_requested_nodes | reachable_nodes_only | no_reachable_nodes
	Nodes          []NodeQueryStatus `json:"nodes"`
}

// ClusterConflictPage is a paginated cluster-wide conflict query result.
type ClusterConflictPage struct {
	Conflicts    []ClusterConflictItem `json:"conflicts"`
	Total        int64                 `json:"total"`
	PendingTotal int64                 `json:"pending_total"`
	Page         int                   `json:"page"`
	PageSize     int                   `json:"page_size"`
	HasMore      bool                  `json:"has_more"`
	Coverage     QueryCoverage         `json:"coverage"`
}

// ClusterDLQPage is a paginated cluster-wide DLQ query result.
type ClusterDLQPage struct {
	Items        []ClusterDLQItem `json:"items"`
	Total        int64            `json:"total"`
	PendingTotal int64            `json:"pending_total"`
	Page         int              `json:"page"`
	PageSize     int              `json:"page_size"`
	HasMore      bool             `json:"has_more"`
	Coverage     QueryCoverage    `json:"coverage"`
}

// ClusterEventPage is a paginated cluster-wide sync event ledger query result.
type ClusterEventPage struct {
	Events   []ClusterEventItem `json:"events"`
	Total    int64              `json:"total"`
	Page     int                `json:"page"`
	PageSize int                `json:"page_size"`
	HasMore  bool               `json:"has_more"`
	Coverage QueryCoverage      `json:"coverage"`
}

func normalizeClusterPage(page, pageSize, defaultSize, maxSize int) (int, int) {
	if page <= 0 {
		page = 1
	}
	if pageSize <= 0 {
		pageSize = defaultSize
	} else if pageSize > maxSize {
		pageSize = maxSize
	}
	// Overflow-safe upper bound on page so (page - 1) * pageSize can NEVER wrap signed int negative and panic!
	maxPage := storage.MaxAuditOffset/pageSize + 1
	if page > maxPage {
		page = maxPage
	}
	return page, pageSize
}

func classifyNodeQueryError(err error) string {
	if err == nil {
		return NodeQueryOK
	}
	if _, blocked := transport.IsPolicyBlockedError(err); blocked {
		return NodeQueryPolicyRestricted
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return NodeQueryTimeout
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return NodeQueryTimeout
	}
	var httpErr *transport.PeerHTTPError
	if errors.As(err, &httpErr) && httpErr.StatusCode == http.StatusServiceUnavailable {
		if strings.Contains(strings.ToLower(httpErr.Body), "offline") {
			return NodeQueryOffline
		}
	}
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "deadline exceeded") || strings.Contains(msg, "i/o timeout") || strings.Contains(msg, "timeout") {
		return NodeQueryTimeout
	}
	if strings.Contains(msg, "connection refused") ||
		strings.Contains(msg, "actively refused") ||
		strings.Contains(msg, "no such host") ||
		strings.Contains(msg, "network is unreachable") ||
		strings.Contains(msg, "host is unreachable") ||
		strings.Contains(msg, "node offline") ||
		strings.Contains(msg, "is offline") {
		return NodeQueryOffline
	}
	return NodeQueryFailed
}

func finalizeQueryCoverage(scope string, statuses []NodeQueryStatus) QueryCoverage {
	cov := QueryCoverage{
		Scope:          scope,
		RequestedNodes: len(statuses),
		Nodes:          statuses,
	}
	for _, st := range statuses {
		if st.Status == NodeQueryOK {
			cov.QueriedNodes++
		} else {
			cov.MissingNodes = append(cov.MissingNodes, st.NodeID)
		}
	}
	cov.Complete = cov.RequestedNodes > 0 && cov.QueriedNodes == cov.RequestedNodes
	switch {
	case cov.Complete:
		cov.CountScope = CountScopeAllRequested
	case cov.QueriedNodes > 0:
		cov.CountScope = CountScopeReachable
	default:
		cov.CountScope = CountScopeNone
	}
	return cov
}

func (m *Manager) snapshotQueryTargets(nodeID string) (
	*topology.Topology,
	map[string]*server.NodeAgent,
	*server.NodeAgent,
	*topology.Node,
	[]*topology.Node,
	string,
	string,
) {
	m.mu.RLock()
	effCfg := m.effectiveCfgLocked()
	agents := make(map[string]*server.NodeAgent, len(m.agents))
	for k, v := range m.agents {
		agents[k] = v
	}
	root := m.agents[m.rootID]
	rootID := m.rootID
	if effCfg != nil && effCfg.IsGraphMode() && effCfg.Graph != nil {
		gNodes := effCfg.Graph.AllNodesSorted()
		m.mu.RUnlock()
		legacyNodes := make([]*topology.Node, 0, len(gNodes))
		var rootNode *topology.Node
		for _, gn := range gNodes {
			ln := gn.ToLegacyNode()
			legacyNodes = append(legacyNodes, ln)
			if root != nil && gn.ID == root.Engine.NodeID() {
				rootNode = ln
			}
		}
		filterNode := strings.TrimSpace(nodeID)
		scope := "all"
		if filterNode != "" && !strings.EqualFold(filterNode, "ALL") {
			scope = "single"
		}
		var requested []*topology.Node
		for _, n := range legacyNodes {
			if scope == "single" && n.ID != filterNode {
				continue
			}
			requested = append(requested, n)
		}
		return nil, agents, root, rootNode, requested, scope, rootID
	}
	topo := effCfg.Topology.Clone()
	m.mu.RUnlock()

	var rootNode *topology.Node
	if root != nil {
		rootNode, _ = topo.Get(root.Engine.NodeID())
	}

	filterNode := strings.TrimSpace(nodeID)
	scope := "all"
	if filterNode != "" && !strings.EqualFold(filterNode, "ALL") {
		scope = "single"
	}

	var requested []*topology.Node
	for _, n := range topo.AllSorted() {
		if scope == "single" && n.ID != filterNode {
			continue
		}
		requested = append(requested, n)
	}
	return topo, agents, root, rootNode, requested, scope, rootID
}

// QueryConflictsPaged returns a server-side filtered & paginated page of conflicts across one or all requested nodes,
// together with exact per-node coverage status (ok / offline / timeout / failed) and count scope.
func (m *Manager) QueryConflictsPaged(ctx context.Context, nodeID, status, search string, page, pageSize int) ClusterConflictPage {
	page, pageSize = normalizeClusterPage(page, pageSize, storage.DefaultAuditPageSize, storage.MaxAuditPageSize)
	offset := (page - 1) * pageSize

	topo, agents, root, rootNode, requested, scope, rootID := m.snapshotQueryTargets(nodeID)
	if scope == "single" && len(requested) == 0 {
		cov := finalizeQueryCoverage(scope, []NodeQueryStatus{{
			NodeID: strings.TrimSpace(nodeID),
			Status: NodeQueryFailed,
			Error:  "node not found in topology",
		}})
		return ClusterConflictPage{
			Conflicts: []ClusterConflictItem{},
			Page:      page,
			PageSize:  pageSize,
			Coverage:  cov,
		}
	}

	directSingle := scope == "single" && len(requested) == 1
	if !directSingle && offset >= storage.MaxAuditQueryWindow {
		statuses := make([]NodeQueryStatus, 0, len(requested))
		for _, n := range requested {
			statuses = append(statuses, NodeQueryStatus{NodeID: n.ID, NodeName: n.Name, Status: NodeQueryOK})
		}
		return ClusterConflictPage{
			Conflicts: []ClusterConflictItem{},
			Page:      page,
			PageSize:  pageSize,
			Coverage:  finalizeQueryCoverage(scope, statuses),
		}
	}

	nodeLimit := pageSize
	nodeOffset := offset
	if !directSingle {
		nodeOffset = 0
		nodeLimit = offset + pageSize
		if nodeLimit > storage.MaxAuditQueryWindow {
			nodeLimit = storage.MaxAuditQueryWindow
		}
	}

	all := make([]ClusterConflictItem, 0)
	var total, pendingTotal int64
	statuses := make([]NodeQueryStatus, len(requested))
	var mu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, 16)

	for idx, node := range requested {
		i := idx
		n := node
		statuses[i] = NodeQueryStatus{NodeID: n.ID, NodeName: n.Name}
		q := storage.ConflictQuery{
			Status: status,
			Search: search,
			Limit:  nodeLimit,
			Offset: nodeOffset,
		}
		if a, ok := agents[n.ID]; ok {
			if n.ID != rootID && (!n.Online || !a.IsOnline()) {
				statuses[i].Status = NodeQueryOffline
				statuses[i].Error = "node is offline or paused"
				continue
			}
			p, err := storage.QueryConflictsPaged(ctx, a.Engine.DB(), q)
			if err != nil {
				statuses[i].Status = classifyNodeQueryError(err)
				statuses[i].Error = err.Error()
				continue
			}
			statuses[i].Status = NodeQueryOK
			if p != nil {
				mu.Lock()
				total += p.Total
				pendingTotal += p.PendingTotal
				for _, rec := range p.Items {
					all = append(all, ClusterConflictItem{NodeID: n.ID, ConflictRecord: rec})
				}
				mu.Unlock()
			}
			continue
		}
		if !n.Online {
			statuses[i].Status = NodeQueryOffline
			statuses[i].Error = "node is configured offline/paused"
			continue
		}
		if root == nil || rootNode == nil || n.Endpoint == "" {
			statuses[i].Status = NodeQueryFailed
			statuses[i].Error = "node endpoint or root proxy unavailable"
			continue
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			statuses[i].Status = classifyNodeQueryError(ctx.Err())
			statuses[i].Error = ctx.Err().Error()
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			rCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			p, err := root.Client.FetchConflictsPaged(rCtx, topo, n, rootNode, q)
			if err != nil {
				statuses[i].Status = classifyNodeQueryError(err)
				statuses[i].Error = err.Error()
				return
			}
			root.RecordPeerProbe(n.ID, nil)
			statuses[i].Status = NodeQueryOK
			if p == nil {
				return
			}
			mu.Lock()
			total += p.Total
			pendingTotal += p.PendingTotal
			for _, rec := range p.Items {
				all = append(all, ClusterConflictItem{NodeID: n.ID, ConflictRecord: rec})
			}
			mu.Unlock()
		}()
	}
	wg.Wait()

	cov := finalizeQueryCoverage(scope, statuses)
	if directSingle {
		return ClusterConflictPage{
			Conflicts:    all,
			Total:        total,
			PendingTotal: pendingTotal,
			Page:         page,
			PageSize:     pageSize,
			HasMore:      int64(offset+len(all)) < total,
			Coverage:     cov,
		}
	}

	sort.Slice(all, func(i, j int) bool {
		if !all[i].CreatedAt.Equal(all[j].CreatedAt) {
			return all[i].CreatedAt.After(all[j].CreatedAt)
		}
		return all[i].ConflictID > all[j].ConflictID
	})

	sliced := []ClusterConflictItem{}
	if offset < len(all) {
		end := offset + pageSize
		if end > len(all) {
			end = len(all)
		}
		sliced = all[offset:end]
	}
	hasMore := int64(offset+len(sliced)) < total && offset+len(sliced) < storage.MaxAuditQueryWindow
	return ClusterConflictPage{
		Conflicts:    sliced,
		Total:        total,
		PendingTotal: pendingTotal,
		Page:         page,
		PageSize:     pageSize,
		HasMore:      hasMore,
		Coverage:     cov,
	}
}

// ListAllConflicts aggregates conflict records concurrently across all local AND reachable remote nodes.
func (m *Manager) ListAllConflicts(ctx context.Context, status string) []ClusterConflictItem {
	return m.QueryConflictsPaged(ctx, "", status, "", 1, 100).Conflicts
}

// QueryDLQPaged returns a server-side filtered & paginated page of dead-letter records across one or all requested nodes,
// together with exact per-node coverage status (ok / offline / timeout / failed) and count scope.
func (m *Manager) QueryDLQPaged(ctx context.Context, nodeID, status, search string, page, pageSize int, includePayload bool) ClusterDLQPage {
	page, pageSize = normalizeClusterPage(page, pageSize, storage.DefaultAuditPageSize, storage.MaxAuditPageSize)
	offset := (page - 1) * pageSize

	topo, agents, root, rootNode, requested, scope, rootID := m.snapshotQueryTargets(nodeID)
	if scope == "single" && len(requested) == 0 {
		cov := finalizeQueryCoverage(scope, []NodeQueryStatus{{
			NodeID: strings.TrimSpace(nodeID),
			Status: NodeQueryFailed,
			Error:  "node not found in topology",
		}})
		return ClusterDLQPage{
			Items:    []ClusterDLQItem{},
			Page:     page,
			PageSize: pageSize,
			Coverage: cov,
		}
	}

	directSingle := scope == "single" && len(requested) == 1
	if !directSingle && offset >= storage.MaxAuditQueryWindow {
		statuses := make([]NodeQueryStatus, 0, len(requested))
		for _, n := range requested {
			statuses = append(statuses, NodeQueryStatus{NodeID: n.ID, NodeName: n.Name, Status: NodeQueryOK})
		}
		return ClusterDLQPage{
			Items:    []ClusterDLQItem{},
			Page:     page,
			PageSize: pageSize,
			Coverage: finalizeQueryCoverage(scope, statuses),
		}
	}

	nodeLimit := pageSize
	nodeOffset := offset
	if !directSingle {
		nodeOffset = 0
		nodeLimit = offset + pageSize
		if nodeLimit > storage.MaxAuditQueryWindow {
			nodeLimit = storage.MaxAuditQueryWindow
		}
	}

	all := make([]ClusterDLQItem, 0)
	var total, pendingTotal int64
	statuses := make([]NodeQueryStatus, len(requested))
	var mu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, 16)

	for idx, node := range requested {
		i := idx
		n := node
		statuses[i] = NodeQueryStatus{NodeID: n.ID, NodeName: n.Name}
		q := storage.DLQQuery{
			Status:         status,
			Search:         search,
			Limit:          nodeLimit,
			Offset:         nodeOffset,
			IncludePayload: includePayload,
		}
		if a, ok := agents[n.ID]; ok {
			if n.ID != rootID && (!n.Online || !a.IsOnline()) {
				statuses[i].Status = NodeQueryOffline
				statuses[i].Error = "node is offline or paused"
				continue
			}
			p, err := storage.QueryDLQPaged(ctx, a.Engine.DB(), q)
			if err != nil {
				statuses[i].Status = classifyNodeQueryError(err)
				statuses[i].Error = err.Error()
				continue
			}
			statuses[i].Status = NodeQueryOK
			if p != nil {
				mu.Lock()
				total += p.Total
				pendingTotal += p.PendingTotal
				for _, rec := range p.Items {
					all = append(all, ClusterDLQItem{NodeID: n.ID, DLQRecord: rec})
				}
				mu.Unlock()
			}
			continue
		}
		if !n.Online {
			statuses[i].Status = NodeQueryOffline
			statuses[i].Error = "node is configured offline/paused"
			continue
		}
		if root == nil || rootNode == nil || n.Endpoint == "" {
			statuses[i].Status = NodeQueryFailed
			statuses[i].Error = "node endpoint or root proxy unavailable"
			continue
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			statuses[i].Status = classifyNodeQueryError(ctx.Err())
			statuses[i].Error = ctx.Err().Error()
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			rCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			p, err := root.Client.FetchDLQPaged(rCtx, topo, n, rootNode, q)
			if err != nil {
				statuses[i].Status = classifyNodeQueryError(err)
				statuses[i].Error = err.Error()
				return
			}
			root.RecordPeerProbe(n.ID, nil)
			statuses[i].Status = NodeQueryOK
			if p == nil {
				return
			}
			mu.Lock()
			total += p.Total
			pendingTotal += p.PendingTotal
			for _, rec := range p.Items {
				all = append(all, ClusterDLQItem{NodeID: n.ID, DLQRecord: rec})
			}
			mu.Unlock()
		}()
	}
	wg.Wait()

	cov := finalizeQueryCoverage(scope, statuses)
	if directSingle {
		return ClusterDLQPage{
			Items:        all,
			Total:        total,
			PendingTotal: pendingTotal,
			Page:         page,
			PageSize:     pageSize,
			HasMore:      int64(offset+len(all)) < total,
			Coverage:     cov,
		}
	}

	sort.Slice(all, func(i, j int) bool {
		if !all[i].CreatedAt.Equal(all[j].CreatedAt) {
			return all[i].CreatedAt.After(all[j].CreatedAt)
		}
		return all[i].DLQID > all[j].DLQID
	})

	sliced := []ClusterDLQItem{}
	if offset < len(all) {
		end := offset + pageSize
		if end > len(all) {
			end = len(all)
		}
		sliced = all[offset:end]
	}
	hasMore := int64(offset+len(sliced)) < total && offset+len(sliced) < storage.MaxAuditQueryWindow
	return ClusterDLQPage{
		Items:        sliced,
		Total:        total,
		PendingTotal: pendingTotal,
		Page:         page,
		PageSize:     pageSize,
		HasMore:      hasMore,
		Coverage:     cov,
	}
}

// GetDLQDetail retrieves a single full DLQ record (including full event payload) from a local or remote node.
func (m *Manager) GetDLQDetail(ctx context.Context, nodeID, dlqID string) (*ClusterDLQItem, error) {
	if a, ok := m.GetAgent(nodeID); ok {
		rec, err := a.Engine.DB().GetDLQ(ctx, dlqID)
		if err != nil {
			return nil, err
		}
		if rec == nil {
			return nil, nil
		}
		return &ClusterDLQItem{NodeID: nodeID, DLQRecord: *rec}, nil
	}
	root := m.RootAgent()
	cfg := m.Config()
	if root == nil || cfg == nil {
		return nil, fmt.Errorf("root agent unavailable")
	}
	topo, tgt, localNode, ok := lookupLegacyNodePair(cfg, root.Engine.NodeID(), nodeID)
	if !ok {
		return nil, fmt.Errorf("node %q not found", nodeID)
	}
	rec, err := root.Client.FetchDLQDetail(ctx, topo, tgt, localNode, dlqID)
	if err != nil {
		return nil, err
	}
	if rec == nil {
		return nil, nil
	}
	return &ClusterDLQItem{NodeID: nodeID, DLQRecord: *rec}, nil
}

// ListAllDLQ aggregates dead-letter records concurrently across all local AND reachable remote nodes.
func (m *Manager) ListAllDLQ(ctx context.Context, status string) []ClusterDLQItem {
	return m.QueryDLQPaged(ctx, "", status, "", 1, 100, true).Items
}

// QueryEventsPaged returns a server-side filtered & paginated page of outbox sync events across one or all requested nodes,
// together with exact per-node coverage status (ok / offline / timeout / failed) and count scope.
func (m *Manager) QueryEventsPaged(ctx context.Context, nodeID, op, search string, page, pageSize int, includePayload bool) ClusterEventPage {
	page, pageSize = normalizeClusterPage(page, pageSize, storage.DefaultAuditPageSize, 500)
	offset := (page - 1) * pageSize

	topo, agents, root, rootNode, requested, scope, rootID := m.snapshotQueryTargets(nodeID)
	if scope == "single" && len(requested) == 0 {
		cov := finalizeQueryCoverage(scope, []NodeQueryStatus{{
			NodeID: strings.TrimSpace(nodeID),
			Status: NodeQueryFailed,
			Error:  "node not found in topology",
		}})
		return ClusterEventPage{
			Events:   []ClusterEventItem{},
			Page:     page,
			PageSize: pageSize,
			Coverage: cov,
		}
	}

	directSingle := scope == "single" && len(requested) == 1
	if !directSingle && offset >= storage.MaxAuditQueryWindow {
		statuses := make([]NodeQueryStatus, 0, len(requested))
		for _, n := range requested {
			statuses = append(statuses, NodeQueryStatus{NodeID: n.ID, NodeName: n.Name, Status: NodeQueryOK})
		}
		return ClusterEventPage{
			Events:   []ClusterEventItem{},
			Page:     page,
			PageSize: pageSize,
			Coverage: finalizeQueryCoverage(scope, statuses),
		}
	}

	nodeLimit := pageSize
	nodeOffset := offset
	if !directSingle {
		nodeOffset = 0
		nodeLimit = offset + pageSize
		if nodeLimit > storage.MaxAuditQueryWindow {
			nodeLimit = storage.MaxAuditQueryWindow
		}
	}

	out := make([]ClusterEventItem, 0)
	var total int64
	statuses := make([]NodeQueryStatus, len(requested))
	var mu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, 16)

	for idx, node := range requested {
		i := idx
		n := node
		statuses[i] = NodeQueryStatus{NodeID: n.ID, NodeName: n.Name}
		q := storage.EventQuery{
			Op:             op,
			Search:         search,
			Limit:          nodeLimit,
			Offset:         nodeOffset,
			IncludePayload: includePayload,
		}
		if a, ok := agents[n.ID]; ok {
			if n.ID != rootID && (!n.Online || !a.IsOnline()) {
				statuses[i].Status = NodeQueryOffline
				statuses[i].Error = "node is offline or paused"
				continue
			}
			p, err := storage.QueryEventsPaged(ctx, a.Engine.DB(), q)
			if err != nil {
				statuses[i].Status = classifyNodeQueryError(err)
				statuses[i].Error = err.Error()
				continue
			}
			statuses[i].Status = NodeQueryOK
			if p != nil {
				mu.Lock()
				total += p.Total
				for _, e := range p.Events {
					out = append(out, ClusterEventItem{ObservedOn: n.ID, SyncEvent: e})
				}
				mu.Unlock()
			}
			continue
		}
		if !n.Online {
			statuses[i].Status = NodeQueryOffline
			statuses[i].Error = "node is configured offline/paused"
			continue
		}
		if root == nil || rootNode == nil || n.Endpoint == "" {
			statuses[i].Status = NodeQueryFailed
			statuses[i].Error = "node endpoint or root proxy unavailable"
			continue
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			statuses[i].Status = classifyNodeQueryError(ctx.Err())
			statuses[i].Error = ctx.Err().Error()
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			rCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			p, err := root.Client.FetchEventsPaged(rCtx, topo, n, rootNode, q)
			if err != nil {
				statuses[i].Status = classifyNodeQueryError(err)
				statuses[i].Error = err.Error()
				return
			}
			root.RecordPeerProbe(n.ID, nil)
			statuses[i].Status = NodeQueryOK
			if p == nil {
				return
			}
			mu.Lock()
			total += p.Total
			for _, e := range p.Events {
				out = append(out, ClusterEventItem{ObservedOn: n.ID, SyncEvent: e})
			}
			mu.Unlock()
		}()
	}
	wg.Wait()

	cov := finalizeQueryCoverage(scope, statuses)
	if directSingle {
		return ClusterEventPage{
			Events:   out,
			Total:    total,
			Page:     page,
			PageSize: pageSize,
			HasMore:  int64(offset+len(out)) < total,
			Coverage: cov,
		}
	}

	sort.Slice(out, func(i, j int) bool {
		if out[i].HLC.PhysicalMS != out[j].HLC.PhysicalMS {
			return out[i].HLC.PhysicalMS > out[j].HLC.PhysicalMS
		}
		if out[i].HLC.Logical != out[j].HLC.Logical {
			return out[i].HLC.Logical > out[j].HLC.Logical
		}
		if out[i].SeqID != out[j].SeqID {
			return out[i].SeqID > out[j].SeqID
		}
		return out[i].EventID > out[j].EventID
	})

	sliced := []ClusterEventItem{}
	if offset < len(out) {
		end := offset + pageSize
		if end > len(out) {
			end = len(out)
		}
		sliced = out[offset:end]
	}
	hasMore := int64(offset+len(sliced)) < total && offset+len(sliced) < storage.MaxAuditQueryWindow
	return ClusterEventPage{
		Events:   sliced,
		Total:    total,
		Page:     page,
		PageSize: pageSize,
		HasMore:  hasMore,
		Coverage: cov,
	}
}

// GetEventDetail retrieves a single full outbox event (including before_data/after_data) from a local or remote node.
func (m *Manager) GetEventDetail(ctx context.Context, nodeID, eventID string) (*ClusterEventItem, error) {
	if a, ok := m.GetAgent(nodeID); ok {
		evt, err := storage.GetEventByID(ctx, a.Engine.DB(), eventID)
		if err != nil {
			return nil, err
		}
		if evt == nil {
			return nil, nil
		}
		return &ClusterEventItem{ObservedOn: nodeID, SyncEvent: *evt}, nil
	}
	root := m.RootAgent()
	cfg := m.Config()
	if root == nil || cfg == nil {
		return nil, fmt.Errorf("root agent unavailable")
	}
	topo, tgt, localNode, ok := lookupLegacyNodePair(cfg, root.Engine.NodeID(), nodeID)
	if !ok {
		return nil, fmt.Errorf("node %q not found", nodeID)
	}
	evt, err := root.Client.FetchEventDetail(ctx, topo, tgt, localNode, eventID)
	if err != nil {
		return nil, err
	}
	if evt == nil {
		return nil, nil
	}
	return &ClusterEventItem{ObservedOn: nodeID, SyncEvent: *evt}, nil
}

// ListAllEvents returns recent sync events concurrently across local AND reachable remote nodes.
func (m *Manager) ListAllEvents(ctx context.Context, nodeID string, limit int) []ClusterEventItem {
	if limit <= 0 {
		limit = 100
	} else if limit > 500 {
		limit = 500
	}
	return m.QueryEventsPaged(ctx, nodeID, "", "", 1, limit, true).Events
}

// ResolveConflict resolves a manual conflict on either a local or remote node.
func (m *Manager) ResolveConflict(ctx context.Context, nodeID, conflictID, choice string, customData map[string]any) (*model.SyncEvent, error) {
	if a, ok := m.GetAgent(nodeID); ok {
		return a.Engine.ResolveManualConflict(ctx, conflictID, choice, customData)
	}
	root := m.RootAgent()
	cfg := m.Config()
	if root == nil || cfg == nil {
		return nil, fmt.Errorf("root agent unavailable")
	}
	topo, tgt, me, ok := lookupLegacyNodePair(cfg, root.Engine.NodeID(), nodeID)
	if !ok {
		return nil, fmt.Errorf("node %q not found", nodeID)
	}
	return root.Client.ResolveRemoteConflict(ctx, topo, tgt, me, conflictID, choice, customData)
}

// RetryDLQ retries a quarantined DLQ event on either a local or remote node.
func (m *Manager) RetryDLQ(ctx context.Context, nodeID, dlqID string) error {
	if a, ok := m.GetAgent(nodeID); ok {
		return a.Engine.RetryDLQ(ctx, dlqID)
	}
	root := m.RootAgent()
	cfg := m.Config()
	if root == nil || cfg == nil {
		return fmt.Errorf("root agent unavailable")
	}
	topo, tgt, me, ok := lookupLegacyNodePair(cfg, root.Engine.NodeID(), nodeID)
	if !ok {
		return fmt.Errorf("node %q not found", nodeID)
	}
	return root.Client.RetryRemoteDLQ(ctx, topo, tgt, me, dlqID)
}

// DismissDLQ dismisses a DLQ event on either a local or remote node.
func (m *Manager) DismissDLQ(ctx context.Context, nodeID, dlqID string) error {
	if a, ok := m.GetAgent(nodeID); ok {
		return a.Engine.DismissDLQ(ctx, dlqID)
	}
	root := m.RootAgent()
	cfg := m.Config()
	if root == nil || cfg == nil {
		return fmt.Errorf("root agent unavailable")
	}
	topo, tgt, me, ok := lookupLegacyNodePair(cfg, root.Engine.NodeID(), nodeID)
	if !ok {
		return fmt.Errorf("node %q not found", nodeID)
	}
	return root.Client.DismissRemoteDLQ(ctx, topo, tgt, me, dlqID)
}

// BootstrapSnapshot runs scoped snapshot bootstrap using firewall-compliant top-down push whenever
// sourceNodeID is locally managed (e.g., Group HQ pushing down to Branch/Station/L3 Sub-Station).
func (m *Manager) BootstrapSnapshot(ctx context.Context, tableName, sourceNodeID, targetNodeID string) (int, error) {
	cfg := m.Config()
	if cfg == nil || cfg.IsGraphMode() || cfg.Topology == nil {
		return 0, fmt.Errorf("tree snapshot bootstrap is not supported in graph mode; use POST /api/v1/graph/edges/{edgeId}/bootstrap")
	}
	tgtNode, ok := cfg.Topology.Get(targetNodeID)
	if !ok {
		return 0, fmt.Errorf("target node %q not found", targetNodeID)
	}
	if srcAgent, ok := m.GetAgent(sourceNodeID); ok {
		return srcAgent.PushSnapshotToTarget(ctx, tableName, tgtNode)
	}
	srcNode, ok := cfg.Topology.Get(sourceNodeID)
	if !ok {
		return 0, fmt.Errorf("source node %q not found", sourceNodeID)
	}
	if tgtAgent, ok := m.GetAgent(targetNodeID); ok {
		return tgtAgent.BootstrapTableSnapshot(ctx, tableName, srcNode)
	}
	root := m.RootAgent()
	if root == nil || root.Engine == nil {
		return 0, fmt.Errorf("cluster manager has no active root agent")
	}
	me, _ := cfg.Topology.Get(root.Engine.NodeID())
	return root.Client.TriggerRemoteSnapshot(ctx, cfg.Topology, tgtNode, me, tableName, sourceNodeID)
}

// AssignRowOwner transfers ownership of a SUBTREE_ROUTED row entirely inside TreeSync's sidecar
// metadata (_sync_row_meta.owner_node_id) on nodeID (defaulting to root/Group HQ) without touching
// any business table columns. Returns the authoritative event ID emitted for convergence.
func (m *Manager) AssignRowOwner(ctx context.Context, nodeID, tableName, pkVal, newOwnerNodeID string) (string, string, error) {
	nodeID = strings.TrimSpace(nodeID)
	if nodeID == "" {
		m.mu.RLock()
		nodeID = m.rootID
		m.mu.RUnlock()
	}
	if a, ok := m.GetAgent(nodeID); ok {
		evt, err := a.Engine.AssignRowOwner(ctx, tableName, pkVal, newOwnerNodeID)
		if err != nil {
			return nodeID, "", err
		}
		return nodeID, evt.EventID, nil
	}
	root := m.RootAgent()
	cfg := m.Config()
	if root == nil || cfg == nil || cfg.Topology == nil {
		return nodeID, "", fmt.Errorf("cluster manager has no active root agent")
	}
	tgt, ok := cfg.Topology.Get(nodeID)
	if !ok {
		return nodeID, "", fmt.Errorf("node %q not found", nodeID)
	}
	me, _ := cfg.Topology.Get(root.Engine.NodeID())
	resp, err := root.Client.AssignRemoteOwner(ctx, cfg.Topology, tgt, me, transport.AssignOwnerRequest{
		TableName:   tableName,
		PKValue:     pkVal,
		OwnerNodeID: newOwnerNodeID,
	})
	if err != nil {
		return nodeID, "", err
	}
	return nodeID, resp.EventID, nil
}

// ListHistoryGaps aggregates durable history gap records (BINLOG_PURGED, OUTBOX_FORCE_PRUNED)
// across all locally managed and reachable remote nodes. OPEN gaps are sorted first, then newest first.
func (m *Manager) ListHistoryGaps(ctx context.Context, nodeID string) []model.HistoryGapRecord {
	topo, agents, root, rootNode, targets, _, _ := m.snapshotQueryTargets(nodeID)
	out := make([]model.HistoryGapRecord, 0)
	var mu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, 16)

	for _, node := range targets {
		n := node
		if a, ok := agents[n.ID]; ok {
			gaps, err := a.Engine.HistoryGaps(ctx)
			if err == nil && len(gaps) > 0 {
				mu.Lock()
				out = append(out, gaps...)
				mu.Unlock()
			}
			continue
		}
		if root == nil || rootNode == nil || n.Endpoint == "" || !n.Online || (topo != nil && root.CircuitBreaker().IsOffline(n.ID)) {
			continue
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			rCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			gaps, err := root.Client.FetchHistoryGaps(rCtx, topo, n, rootNode)
			if err != nil || len(gaps) == 0 {
				return
			}
			for i := range gaps {
				if gaps[i].NodeID == "" {
					gaps[i].NodeID = n.ID
				}
			}
			mu.Lock()
			out = append(out, gaps...)
			mu.Unlock()
		}()
	}
	wg.Wait()

	sort.Slice(out, func(i, j int) bool {
		openI := out[i].Status == model.GapStatusOpen
		openJ := out[j].Status == model.GapStatusOpen
		if openI != openJ {
			return openI
		}
		if !out[i].DetectedAt.Equal(out[j].DetectedAt) {
			return out[i].DetectedAt.After(out[j].DetectedAt)
		}
		return out[i].GapID > out[j].GapID
	})
	return out
}

// ResolveHistoryGap marks a durable history gap record as RESOLVED on a local or remote node
// (typically after running Merkle audit/repair or full snapshot rebuild) and invalidates overview cache.
func (m *Manager) ResolveHistoryGap(ctx context.Context, nodeID, gapID string) error {
	return m.ResolveHistoryGapWithNote(ctx, nodeID, gapID, "", nil)
}

// ResolveHistoryGapWithNote marks a durable history gap record as RESOLVED with an audit note and
// explicit history completeness flag, then invalidates overview cache.
func (m *Manager) ResolveHistoryGapWithNote(ctx context.Context, nodeID, gapID, note string, historyComplete *bool, expectedRevision ...*int64) error {
	nodeID = strings.TrimSpace(nodeID)
	gapID = strings.TrimSpace(gapID)
	if nodeID == "" || gapID == "" {
		return fmt.Errorf("node_id and gap_id are required")
	}
	if a, ok := m.GetAgent(nodeID); ok {
		writeCtx, isLeader := a.LeaderWriteContext(ctx)
		if !isLeader {
			return storage.ErrLeaseFenced
		}
		resolved, err := a.Engine.ResolveHistoryGapWithNote(writeCtx, gapID, note, historyComplete, expectedRevision...)
		if err != nil {
			return err
		}
		if !resolved {
			return fmt.Errorf("history gap %q not found on node %q", gapID, nodeID)
		}
		m.invalidateOverviewCache()
		return nil
	}
	root := m.RootAgent()
	cfg := m.Config()
	if root == nil || cfg == nil {
		return fmt.Errorf("root agent unavailable")
	}
	topo, tgt, me, ok := lookupLegacyNodePair(cfg, root.Engine.NodeID(), nodeID)
	if !ok {
		return fmt.Errorf("node %q not found", nodeID)
	}
	if err := root.Client.ResolveHistoryGapWithNote(ctx, topo, tgt, me, gapID, note, historyComplete, expectedRevision...); err != nil {
		return err
	}
	m.invalidateOverviewCache()
	return nil
}

// GapRebuildOptions configures a resumable checkpointed history-gap rebuild job.
type GapRebuildOptions struct {
	MaxPagesPerRun  int                       `json:"max_pages_per_run,omitempty"`
	SourceNodeID    string                    `json:"source_node_id,omitempty"`
	TargetNodeID    string                    `json:"target_node_id,omitempty"`
	RepairMode      model.ReconcileRepairMode `json:"repair_mode,omitempty"`
	MaxTablesPerRun int                       `json:"max_tables_per_run,omitempty"` // Optional bounded step budget (0 = all remaining tables)
}

// ListGapRecoveryJobs returns persisted resumable history-gap recovery jobs from root's sidecar store.
func (m *Manager) ListGapRecoveryJobs(ctx context.Context) []model.GapRecoveryJob {
	root := m.RootAgent()
	if root == nil || root.Engine == nil || root.Engine.DB() == nil {
		return []model.GapRecoveryJob{}
	}
	jobs, err := storage.LoadGapRecoveryJobs(ctx, root.Engine.DB())
	if err != nil || jobs == nil {
		return []model.GapRecoveryJob{}
	}
	return jobs
}

// RebuildHistoryGap executes (or resumes from persisted checkpoint) a multi-table Merkle v2 rebuild
// for a durable HistoryGapRecord (BINLOG_PURGED or OUTBOX_FORCE_PRUNED), persists progress after every
// verified table so process restarts resume cleanly, preserves delete tombstones, and ONLY auto-resolves
// the gap once current state is 100% verified (recording honest dual conclusion: state verified, history incomplete).
func (m *Manager) RebuildHistoryGap(ctx context.Context, nodeID, gapID string, opts GapRebuildOptions) (*model.GapRecoveryJob, error) {
	m.gapRebuildMu.Lock()
	defer m.gapRebuildMu.Unlock()
	root := m.RootAgent()
	cfg := m.Config()
	if root == nil || root.Engine == nil || cfg == nil {
		return nil, fmt.Errorf("root agent or cluster config unavailable")
	}
	if cfg.IsGraphMode() && cfg.Graph != nil {
		return m.rebuildGraphHistoryGapLocked(ctx, root, cfg, nodeID, gapID, opts)
	}
	if cfg.Topology == nil {
		return nil, fmt.Errorf("root agent or cluster config unavailable")
	}
	nodeID = strings.TrimSpace(nodeID)
	gapID = strings.TrimSpace(gapID)
	if nodeID == "" || gapID == "" {
		return nil, fmt.Errorf("node_id and gap_id are required")
	}
	mode, err := server.ValidateRepairMode(opts.RepairMode)
	if err != nil {
		return nil, err
	}

	// Locate target gap record across local or remote nodes
	gaps := m.ListHistoryGaps(ctx, nodeID)
	var targetGap *model.HistoryGapRecord
	for i := range gaps {
		if gaps[i].GapID == gapID {
			cp := gaps[i]
			targetGap = &cp
			break
		}
	}
	if targetGap == nil {
		return nil, fmt.Errorf("history gap %q not found on node %q", gapID, nodeID)
	}
	srcID, tgtID, err := gapRecoveryLink(cfg.Topology, targetGap)
	if err != nil {
		return nil, err
	}
	if requested := strings.TrimSpace(opts.SourceNodeID); requested != "" && requested != srcID {
		return nil, fmt.Errorf("history gap %s belongs to source %q, got %q", gapID, srcID, requested)
	}
	if requested := strings.TrimSpace(opts.TargetNodeID); requested != "" && requested != tgtID {
		return nil, fmt.Errorf("history gap %s affects peer %q, got %q", gapID, tgtID, requested)
	}

	// Load existing resumable job checkpoint if present
	storeDB := root.Engine.DB()
	existing, err := storage.GetGapRecoveryJobByGapID(ctx, storeDB, nodeID, gapID)
	if err != nil {
		return nil, err
	}
	if existing != nil && (existing.SourceNodeID != srcID || existing.TargetNodeID != tgtID) {
		// A checkpoint from an older release may have verified a different link.
		existing = nil
	}
	var job model.GapRecoveryJob
	if existing != nil && existing.Status == model.GapJobVerified && existing.ConfigVersion > 0 && targetGap.Status == model.GapStatusResolved {
		return existing, nil
	}
	if existing != nil {
		job = *existing
		if opts.RepairMode != "" && mode != job.RepairMode {
			job.RepairMode = mode
			job.CompletedTables = nil
			job.JobID = uuid.NewString()
			job.Checkpoints = nil
		}
	} else {
		// Determine ordered affected tables (preserving FK topological order from ActiveSyncedTables)
		activeTables := root.Engine.ActiveSyncedTables(ctx)
		var tables []string
		if len(targetGap.AffectedTables) > 0 {
			affSet := make(map[string]bool, len(targetGap.AffectedTables))
			for _, t := range targetGap.AffectedTables {
				affSet[t] = true
			}
			for _, t := range activeTables {
				if affSet[t] {
					tables = append(tables, t)
				}
			}
			for _, table := range targetGap.AffectedTables {
				if !slices.Contains(tables, table) {
					tables = append(tables, table)
				}
			}
		} else {
			tables = append([]string(nil), activeTables...)
		}
		job = model.GapRecoveryJob{
			JobID:           uuid.NewString(),
			GapID:           gapID,
			NodeID:          nodeID,
			PeerID:          targetGap.PeerID,
			SourceNodeID:    srcID,
			TargetNodeID:    tgtID,
			RepairMode:      mode,
			Tables:          tables,
			Status:          model.GapJobRunning,
			HistoryComplete: false, // Point-in-time rebuild verifies current state; purged history log remains incomplete
			StartedAt:       time.Now(),
		}
	}

	srcNode, ok := cfg.Topology.Get(job.SourceNodeID)
	if !ok {
		return nil, fmt.Errorf("source node %q not found", job.SourceNodeID)
	}
	tgtNode, ok := cfg.Topology.Get(job.TargetNodeID)
	if !ok {
		return nil, fmt.Errorf("target node %q not found", job.TargetNodeID)
	}

	if len(job.Tables) == 0 {
		return nil, fmt.Errorf("recovery job has no affected tables to verify")
	}
	sourceFence, err := root.RecoveryFence(ctx, srcNode, tgtNode.ID)
	if err != nil {
		return &job, err
	}
	targetFence, err := root.RecoveryFence(ctx, tgtNode, srcNode.ID)
	if err != nil {
		return &job, err
	}
	if sourceFence.ConfigVersion != cfg.Version || targetFence.ConfigVersion != cfg.Version {
		return &job, fmt.Errorf("both recovery nodes must activate v%d", cfg.Version)
	}
	if targetGap.SourceEpoch != "" && sourceFence.NodeEpoch != targetGap.SourceEpoch {
		return &job, fmt.Errorf("database instance for %s differs from the recorded gap", srcNode.ID)
	}
	if job.SourceEpoch != sourceFence.NodeEpoch || job.TargetEpoch != targetFence.NodeEpoch || job.ConfigVersion != cfg.Version {
		job.CompletedTables = nil
		job.Checkpoints = nil
		job.JobID = uuid.NewString()
	}
	job.SourceEpoch, job.TargetEpoch, job.ConfigVersion = sourceFence.NodeEpoch, targetFence.NodeEpoch, cfg.Version
	job.SourceWatermark, job.PeerConfirmedWatermark = sourceFence.OutboxSeq, sourceFence.ConfirmedPeerSeq
	job.SourceCapturePosition = sourceFence.CapturePosition
	if job.Checkpoints == nil {
		job.Checkpoints = make(map[string]int)
	}
	for _, table := range targetGap.AffectedTables {
		if !slices.Contains(job.Tables, table) {
			job.Tables = append(job.Tables, table)
		}
	}
	completedSet := make(map[string]bool, len(job.CompletedTables))
	for _, t := range job.CompletedTables {
		completedSet[t] = true
	}

	writeCtx, isLeader := root.LeaderWriteContext(ctx)
	if !isLeader {
		return nil, storage.ErrLeaseFenced
	}
	job.Status = model.GapJobRunning
	job.Error = ""
	job.CurrentStateVerified = false
	if err := storage.SaveGapRecoveryJob(writeCtx, storeDB, job); err != nil {
		return &job, err
	}

	// When repairing multiple tables with SOURCE_WINS in an unbounded pass, execute FK-safe 2-phase
	// ordering (Phase 1 Parent->Child upserts, Phase 2 Child->Parent deletes) if any inter-table FK
	// exists among pending tables, preventing MySQL 1451 / PG 23503 parent-before-child delete failures!
	if job.RepairMode == model.RepairModeSourceWins && len(job.Tables) > 1 && opts.MaxTablesPerRun == 0 && opts.MaxPagesPerRun == 0 {
		var pending []string
		pendingSet := make(map[string]bool)
		for _, tbl := range job.Tables {
			if !completedSet[tbl] {
				pending = append(pending, tbl)
				pendingSet[tbl] = true
			}
		}
		hasInterFK := false
		if len(pending) > 1 {
			if intro, ok := root.Engine.DB().(storage.SchemaIntrospectAdapter); ok {
				if deps, dErr := intro.GetForeignKeyDeps(ctx); dErr == nil {
					for _, tbl := range pending {
						for _, ref := range deps[tbl] {
							if ref != tbl && pendingSet[ref] {
								hasInterFK = true
								break
							}
						}
						if hasInterFK {
							break
						}
					}
					if hasInterFK {
						pending, _ = storage.SortTablesByFKDeps(pending, deps)
					}
				}
			}
		}
		if hasInterFK {
			for _, phase := range []string{"upserts", "deletes"} {
				for i := range pending {
					tbl := pending[i]
					if phase == "deletes" {
						tbl = pending[len(pending)-1-i]
					}
					phaseID := fmt.Sprintf("gap-%s-%s-%s-%d", job.JobID, phase, tbl, job.Checkpoints[tbl])
					_, bd, rErr := root.RepairRecoveryTablePhase(ctx, tbl, srcNode, tgtNode, job.RepairMode, phaseID, 0, phase)
					if rErr != nil {
						job.Status = model.GapJobPaused
						job.CurrentTable = tbl
						job.Error = fmt.Sprintf("table %s (%s): %v", tbl, phase, rErr)
						saveCtx, cancel := context.WithTimeout(context.WithoutCancel(writeCtx), 3*time.Second)
						_ = storage.SaveGapRecoveryJob(saveCtx, storeDB, job)
						cancel()
						return &job, rErr
					}
					job.RowsRepaired += bd.AppliedCount
					job.RowsConcurrentSkipped += bd.ConcurrentSkippedCount
					job.RowsTombstoneProtected += bd.TombstoneProtectedCount
				}
			}
		}
	}

	processedThisRun := 0
	pagesRemaining := opts.MaxPagesPerRun
	for _, tbl := range job.Tables {
		if completedSet[tbl] {
			continue
		}
		if ctx.Err() != nil {
			job.Status = model.GapJobPaused
			job.CurrentTable = tbl
			job.Error = ctx.Err().Error()
			saveCtx, cancel := context.WithTimeout(context.WithoutCancel(writeCtx), 3*time.Second)
			defer cancel()
			if err := storage.SaveGapRecoveryJob(saveCtx, storeDB, job); err != nil {
				return &job, err
			}
			return &job, ctx.Err()
		}
		if opts.MaxTablesPerRun > 0 && processedThisRun >= opts.MaxTablesPerRun || opts.MaxPagesPerRun > 0 && pagesRemaining <= 0 {
			job.Status = model.GapJobPaused
			job.CurrentTable = tbl
			if err := storage.SaveGapRecoveryJob(writeCtx, storeDB, job); err != nil {
				return &job, err
			}
			return &job, nil
		}

		job.CurrentTable = tbl
		if err := storage.SaveGapRecoveryJob(writeCtx, storeDB, job); err != nil {
			return &job, err
		}

		repairID := fmt.Sprintf("gap-%s-%s-%d", job.JobID, tbl, job.Checkpoints[tbl])
		afterRep, bd, rErr := root.RepairRecoveryTable(ctx, tbl, srcNode, tgtNode, job.RepairMode, repairID, pagesRemaining)
		if rErr != nil {
			job.Status = model.GapJobPaused
			job.Error = fmt.Sprintf("table %s: %v", tbl, rErr)
			saveCtx, cancel := context.WithTimeout(context.WithoutCancel(writeCtx), 3*time.Second)
			defer cancel()
			if err := storage.SaveGapRecoveryJob(saveCtx, storeDB, job); err != nil {
				return &job, err
			}
			return &job, rErr
		}
		pagesRemaining -= bd.PagesProcessed
		job.TableAppliedRows, job.TablePendingRows = bd.AppliedCount, bd.PendingCount
		if bd.PendingCount > 0 {
			job.Status = model.GapJobPaused
			if err := storage.SaveGapRecoveryJob(writeCtx, storeDB, job); err != nil {
				return &job, err
			}
			return &job, nil
		}
		if bd.Verified && afterRep != nil && !afterRep.Consistent {
			// A resumed plan can finish while newer rows are still in the retained outbox.
			m.catchUpRecovery(ctx)
			if refreshed, err := root.CompareRecoverySummary(ctx, tbl, srcNode, tgtNode); err == nil {
				afterRep = refreshed
			}
		}
		if bd.Verified {
			job.RowsRepaired += bd.AppliedCount
			job.RowsConcurrentSkipped += bd.ConcurrentSkippedCount
			job.RowsTombstoneProtected += bd.TombstoneProtectedCount
			job.TableAppliedRows, job.TablePendingRows = 0, 0
		}
		processedThisRun++

		if !bd.Verified || afterRep == nil || !afterRep.Consistent {
			if bd.Verified {
				job.Checkpoints[tbl]++
			}
			job.Status = model.GapJobPaused
			job.CurrentStateVerified = false
			if !bd.Verified {
				job.Error = fmt.Sprintf("table %s 已投递修复但复核异常：%s", tbl, bd.VerifyError)
			} else if bd.TombstoneProtectedCount > 0 {
				job.Error = fmt.Sprintf("表 %s 有 %d 条仅存在于目标的行等待归属或删除裁决（当前模式 %s）", tbl, bd.TombstoneProtectedCount, job.RepairMode)
			} else if bd.ConcurrentSkippedCount > 0 {
				job.Error = fmt.Sprintf("table %s 存在 %d 条并发业务直写保护跳过行，请再次续跑重建复核", tbl, bd.ConcurrentSkippedCount)
			} else {
				job.Error = fmt.Sprintf("table %s 复核仍有差异，请续跑重试", tbl)
			}
			if err := storage.SaveGapRecoveryJob(writeCtx, storeDB, job); err != nil {
				return &job, err
			}
			return &job, nil
		}

		completedSet[tbl] = true
		job.CompletedTables = append(job.CompletedTables, tbl)
		job.CurrentTable = ""
		if err := storage.SaveGapRecoveryJob(writeCtx, storeDB, job); err != nil {
			return &job, err
		}
	}

	// Bring the link forward, then verify every table again under a stable pair of positions.
	// A page or table checkpoint only means that work was executed.
	m.catchUpRecovery(ctx)
	if err := m.verifyGapRecovery(ctx, root, srcNode, tgtNode, targetGap, &job); err != nil {
		job.Status = model.GapJobPaused
		job.Error = err.Error()
		if saveErr := storage.SaveGapRecoveryJob(writeCtx, storeDB, job); saveErr != nil {
			return &job, errors.Join(err, saveErr)
		}
		return &job, nil
	}
	histComplete := false
	note := fmt.Sprintf("重建任务 %s 已核对当前状态，源端 Outbox 位点 %d，历史区间仍不完整", job.JobID[:8], job.SourceWatermark)
	if err := m.ResolveHistoryGapWithNote(ctx, nodeID, gapID, note, &histComplete, &targetGap.Revision); err != nil {
		job.Status, job.CurrentStateVerified, job.CompletedAt = model.GapJobPaused, false, nil
		job.Error = err.Error()
		if saveErr := storage.SaveGapRecoveryJob(writeCtx, storeDB, job); saveErr != nil {
			return &job, errors.Join(err, saveErr)
		}
		return &job, err
	}
	now := time.Now()
	job.Status, job.CurrentTable, job.Error = model.GapJobVerified, "", ""
	job.CurrentStateVerified, job.HistoryComplete, job.CompletedAt = true, false, &now
	if err := storage.SaveGapRecoveryJob(writeCtx, storeDB, job); err != nil {
		return &job, err
	}
	return &job, nil
}
