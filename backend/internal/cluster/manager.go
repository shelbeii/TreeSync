package cluster

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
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

// Manager orchestrates either a full multi-node local cluster (demo/sandbox/test)
// or a single standalone production node connected to remote peers.
type Manager struct {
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
		agents: map[string]*server.NodeAgent{agent.Engine.NodeID(): agent},
		rootID: agent.Engine.NodeID(),
		cfg:    cfg,
		ctx:    ctx,
		cancel: cancel,
	}
	agent.StartBackgroundLoop(ctx)
	return m
}

func (m *Manager) spawnLocalAgentLocked(n *topology.Node, createDemoTables bool) error {
	db, err := storage.OpenAdapter(n.DB.Driver, n.DB.DSN)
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

// Close shuts down all managed node agents and databases.
func (m *Manager) Close() {
	m.cancel()
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, a := range m.agents {
		a.Stop()
		_ = a.Engine.DB().Close()
	}
}

// Config returns a copy of the current cluster configuration.
func (m *Manager) Config() *model.ClusterConfig {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return &model.ClusterConfig{
		Version:  m.cfg.Version,
		Topology: m.cfg.Topology.Clone(),
		Rules:    append([]*rules.SyncRule(nil), m.cfg.Rules...),
	}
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

// TriggerFullSync runs `rounds` ordered waves of SyncOnce across all online agents (local AND remote containers!)
func (m *Manager) TriggerFullSync(ctx context.Context, rounds int) {
	if rounds <= 0 {
		rounds = 2
	}
	for r := 0; r < rounds; r++ {
		m.mu.RLock()
		topo := m.cfg.Topology.Clone()
		nodes := topo.AllSorted()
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
				if a.IsOnline() {
					_ = a.SyncOnce(ctx)
				}
			} else if root != nil && rootNode != nil && n.Online && n.Endpoint != "" {
				_ = root.Client.TriggerRemoteSync(ctx, topo, n, rootNode)
			}
		}
		// Top-down pass (Group -> Branch -> Station)
		for _, n := range nodes {
			if a, ok := agents[n.ID]; ok {
				if a.IsOnline() {
					_ = a.SyncOnce(ctx)
				}
			} else if root != nil && rootNode != nil && n.Online && n.Endpoint != "" {
				_ = root.Client.TriggerRemoteSync(ctx, topo, n, rootNode)
			}
		}
	}
}

// AddNode dynamically adds a new node at ANY level (including Level 3+ sub-stations!) to the topology,
// spawns a live local DB & HTTP agent in demo mode, propagates config, and optionally bootstraps snapshot!
func (m *Manager) AddNode(ctx context.Context, node *topology.Node) (*topology.Node, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	node.ID = strings.TrimSpace(node.ID)
	node.Name = strings.TrimSpace(node.Name)
	node.Role = strings.TrimSpace(node.Role)
	node.ParentID = strings.TrimSpace(node.ParentID)
	node.Endpoint = strings.TrimRight(strings.TrimSpace(node.Endpoint), "/")

	if node.ID == "" {
		return nil, fmt.Errorf("node id is required")
	}
	if _, exists := m.cfg.Topology.Get(node.ID); exists {
		return nil, fmt.Errorf("node %q already exists", node.ID)
	}
	if node.ParentID == "" {
		return nil, fmt.Errorf("parent_id is required for non-root nodes")
	}
	if _, ok := m.cfg.Topology.Get(node.ParentID); !ok {
		return nil, fmt.Errorf("parent node %q does not exist", node.ParentID)
	}
	// In standalone production mode (m.dataDir == ""), remote nodes must specify an HTTP(S) endpoint.
	if m.dataDir == "" {
		if node.Endpoint == "" {
			return nil, fmt.Errorf("endpoint is required for remote nodes (e.g. http://10.10.2.21:27310)")
		}
		if !strings.HasPrefix(node.Endpoint, "http://") && !strings.HasPrefix(node.Endpoint, "https://") {
			return nil, fmt.Errorf("endpoint %q must start with http:// or https://", node.Endpoint)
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

	nextTopo := m.cfg.Topology.Clone()
	nextTopo.Version++
	nextTopo.Nodes[node.ID] = node
	if err := nextTopo.Recompute(); err != nil {
		return nil, err
	}

	m.cfg.Version++
	m.cfg.Topology = nextTopo

	// In demo/local multi-node mode, spin up a live runtime agent automatically!
	if m.dataDir != "" && node.Endpoint == "" {
		if err := m.spawnLocalAgentLocked(nextTopo.Nodes[node.ID], true); err != nil {
			return nil, err
		}
		m.agents[node.ID].StartBackgroundLoop(m.ctx)
	}

	// Hot-reload across all managed agents
	for _, a := range m.agents {
		_ = a.Engine.HotReloadConfig(ctx, m.cfg)
	}
	if root := m.agents[m.rootID]; root != nil {
		root.PropagateConfigDown(ctx, m.cfg)
	}

	// Bootstrap global broadcast & applicable tables from parent into the new node
	if newAgent, ok := m.agents[node.ID]; ok {
		if parentNode, ok := m.cfg.Topology.Get(node.ParentID); ok {
			for _, rule := range m.cfg.Rules {
				if rule.Enabled {
					_, _ = newAgent.BootstrapTableSnapshot(ctx, rule.TableName, parentNode)
				}
			}
		}
	}

	return nextTopo.Nodes[node.ID], nil
}

// UpdateNode updates an existing node's settings (name, transport mode, bastion config, failover flag) and hot-reloads cluster.
func (m *Manager) UpdateNode(ctx context.Context, nodeID string, patch *topology.Node) (*topology.Node, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	cur, ok := m.cfg.Topology.Get(nodeID)
	if !ok {
		return nil, fmt.Errorf("node %q not found", nodeID)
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
			return nil, fmt.Errorf("endpoint %q must start with http:// or https://", ep)
		}
		cur.Endpoint = ep
	}
	cur.AllowDirectFailover = patch.AllowDirectFailover
	cur.Bastion = patch.Bastion
	if patch.DB.Driver != "" {
		cur.DB.Driver = strings.TrimSpace(patch.DB.Driver)
	}
	if patch.DB.CaptureMode != "" {
		cur.DB.CaptureMode = patch.DB.CaptureMode
	}

	m.cfg.Version++
	m.cfg.Topology.Version = m.cfg.Version
	_ = m.cfg.Topology.Recompute()

	// Hot-reload across all local AND remote agents
	for _, a := range m.agents {
		_ = a.Engine.HotReloadConfig(ctx, m.cfg)
	}
	if root := m.agents[m.rootID]; root != nil {
		root.PropagateConfigDown(ctx, m.cfg)
	}
	return cur, nil
}

// DeleteNode removes a leaf node from topology.
func (m *Manager) DeleteNode(ctx context.Context, nodeID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if nodeID == m.rootID {
		return fmt.Errorf("cannot delete root node")
	}
	if len(m.cfg.Topology.ChildrenOf(nodeID)) > 0 {
		return fmt.Errorf("cannot delete node %q with active child nodes; remove children first", nodeID)
	}
	if _, ok := m.cfg.Topology.Get(nodeID); !ok {
		return fmt.Errorf("node %q not found", nodeID)
	}
	if agent, ok := m.agents[nodeID]; ok {
		agent.Stop()
		_ = agent.Engine.DB().Close()
		delete(m.agents, nodeID)
	}
	delete(m.cfg.Topology.Nodes, nodeID)
	m.cfg.Version++
	m.cfg.Topology.Version = m.cfg.Version
	_ = m.cfg.Topology.Recompute()

	for _, a := range m.agents {
		_ = a.Engine.HotReloadConfig(ctx, m.cfg)
	}
	if root := m.agents[m.rootID]; root != nil {
		root.PropagateConfigDown(ctx, m.cfg)
	}
	return nil
}

// ToggleNodeOnline simulates a node going offline or coming back online, triggering direct failover bypass & recovery!
func (m *Manager) ToggleNodeOnline(ctx context.Context, nodeID string, online bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	n, ok := m.cfg.Topology.Get(nodeID)
	if !ok {
		return fmt.Errorf("node %q not found", nodeID)
	}
	n.Online = online
	m.cfg.Version++
	m.cfg.Topology.Version = m.cfg.Version

	if agent, ok := m.agents[nodeID]; ok {
		agent.SetOnline(online)
	}
	for _, a := range m.agents {
		_ = a.Engine.HotReloadConfig(ctx, m.cfg)
	}
	if root := m.agents[m.rootID]; root != nil {
		root.PropagateConfigDown(ctx, m.cfg)
	}

	// Update failover indicator flags on affected descendants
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
	return nil
}

// PropagateConfig pushes the current ClusterConfig down to all reachable descendants
// and returns a map of nodeID -> error message for any node that failed to receive the update.
func (m *Manager) PropagateConfig(ctx context.Context) (int64, map[string]string) {
	m.mu.RLock()
	cfg := m.cfg
	root := m.agents[m.rootID]
	m.mu.RUnlock()

	errMap := make(map[string]string)
	if cfg == nil {
		return 0, errMap
	}
	if root != nil {
		for nodeID, err := range root.PropagateConfigDown(ctx, cfg) {
			if err != nil {
				errMap[nodeID] = err.Error()
			}
		}
	}
	return cfg.Version, errMap
}

// UpsertRule creates or updates a SyncRule and hot-reloads it across the entire tree without downtime!
func (m *Manager) UpsertRule(ctx context.Context, rule *rules.SyncRule) (*rules.SyncRule, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if rule.TableName == "" {
		return nil, fmt.Errorf("table_name is required")
	}
	if rule.ID == "" {
		rule.ID = "rule-" + rule.TableName
	}
	rule.Normalize()

	replaced := false
	for i, existing := range m.cfg.Rules {
		if existing.ID == rule.ID || existing.TableName == rule.TableName {
			m.cfg.Rules[i] = rule
			replaced = true
			break
		}
	}
	if !replaced {
		m.cfg.Rules = append(m.cfg.Rules, rule)
	}
	m.cfg.Version++

	for _, a := range m.agents {
		if err := a.Engine.HotReloadConfig(ctx, m.cfg); err != nil {
			return nil, err
		}
	}
	if root := m.agents[m.rootID]; root != nil {
		root.PropagateConfigDown(ctx, m.cfg)
	}
	return rule, nil
}

// DeleteRule removes a SyncRule by ID and drops its triggers cleanly across nodes.
func (m *Manager) DeleteRule(ctx context.Context, ruleID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	next := make([]*rules.SyncRule, 0, len(m.cfg.Rules))
	found := false
	for _, r := range m.cfg.Rules {
		if r.ID == ruleID {
			found = true
			continue
		}
		next = append(next, r)
	}
	if !found {
		return fmt.Errorf("rule %q not found", ruleID)
	}
	m.cfg.Rules = next
	m.cfg.Version++

	for _, a := range m.agents {
		_ = a.Engine.HotReloadConfig(ctx, m.cfg)
	}
	if root := m.agents[m.rootID]; root != nil {
		root.PropagateConfigDown(ctx, m.cfg)
	}
	return nil
}

// ClusterOverview aggregates real-time status, links, and KPIs across all nodes.
type ClusterOverview struct {
	ConfigVersion    int64                    `json:"config_version"`
	Nodes            []model.NodeRuntimeStats `json:"nodes"`
	Links            []TopologyLink           `json:"links"`
	TotalOutbox      int64                    `json:"total_outbox"`
	TotalApplied     int64                    `json:"total_applied"`
	PendingConflicts int64                    `json:"pending_conflicts"`
	PendingDLQ       int64                    `json:"pending_dlq"`
	OnlineNodes      int                      `json:"online_nodes"`
	TotalNodes       int                      `json:"total_nodes"`
	FailoverActive   bool                     `json:"failover_active"`
}

type TopologyLink struct {
	FromID        string `json:"from_id"`
	ToID          string `json:"to_id"`
	TransportMode string `json:"transport_mode"`
	DialDirection string `json:"dial_direction"` // "parent_to_child" | "bidirectional" | "bastion_to_parent" | "failover_bypass"
	Active        bool   `json:"active"`
	IsFailover    bool   `json:"is_failover"`
	PolicyNote    string `json:"policy_note"`
}

func (m *Manager) Overview(ctx context.Context) ClusterOverview {
	m.mu.RLock()
	topo := m.cfg.Topology.Clone()
	ver := m.cfg.Version
	agents := make(map[string]*server.NodeAgent, len(m.agents))
	for k, v := range m.agents {
		agents[k] = v
	}
	m.mu.RUnlock()

	ov := ClusterOverview{
		ConfigVersion: ver,
		TotalNodes:    len(topo.Nodes),
	}

	root := agents[m.rootID]
	var rootNode *topology.Node
	if root != nil {
		rootNode, _ = topo.Get(root.Engine.NodeID())
	}

	// Probe remote nodes in parallel so multi-container production deployments report live health & auto-failover!
	remoteStats := make(map[string]model.NodeRuntimeStats)
	var rmu sync.Mutex
	var wg sync.WaitGroup
	for _, n := range topo.AllSorted() {
		if _, isLocal := agents[n.ID]; isLocal || root == nil || rootNode == nil || n.Endpoint == "" {
			continue
		}
		wg.Add(1)
		go func(target *topology.Node) {
			defer wg.Done()
			probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			st, err := root.Client.Health(probeCtx, topo, target, rootNode)
			rmu.Lock()
			if err == nil && st != nil {
				st.Online = true
				remoteStats[target.ID] = *st
			} else {
				remoteStats[target.ID] = model.NodeRuntimeStats{
					NodeID:        target.ID,
					Name:          target.Name,
					Role:          target.Role,
					Level:         target.Level,
					ParentID:      target.ParentID,
					Path:          target.Path,
					Endpoint:      target.Endpoint,
					Driver:        target.DB.Driver,
					CaptureMode:   string(target.DB.CaptureMode),
					TransportMode: string(target.TransportMode),
					Online:        false,
				}
			}
			rmu.Unlock()
		}(n)
	}
	wg.Wait()

	// Build effective live topology reflecting real container crashes
	liveTopo := topo.Clone()
	for _, n := range topo.AllSorted() {
		var st model.NodeRuntimeStats
		if a, ok := agents[n.ID]; ok {
			st = a.Engine.RuntimeStats(ctx)
			st.Online = a.IsOnline()
		} else if rs, ok := remoteStats[n.ID]; ok {
			st = rs
		} else {
			st = model.NodeRuntimeStats{
				NodeID:        n.ID,
				Name:          n.Name,
				Role:          n.Role,
				Level:         n.Level,
				ParentID:      n.ParentID,
				Path:          n.Path,
				Endpoint:      n.Endpoint,
				Driver:        n.DB.Driver,
				CaptureMode:   string(n.DB.CaptureMode),
				TransportMode: string(n.TransportMode),
				Online:        n.Online,
			}
		}
		if ln, ok := liveTopo.Nodes[n.ID]; ok {
			ln.Online = st.Online
		}
		ov.Nodes = append(ov.Nodes, st)
		if st.Online {
			ov.OnlineNodes++
		}
		ov.TotalOutbox += st.OutboxSeq
		ov.TotalApplied += st.AppliedCount
		ov.PendingConflicts += st.PendingConflicts
		ov.PendingDLQ += st.PendingDLQ
	}

	// Build primary tree links using liveTopo status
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
		ov.Links = append(ov.Links, TopologyLink{
			FromID:        n.ParentID,
			ToID:          n.ID,
			TransportMode: string(n.TransportMode),
			DialDirection: dialDir,
			Active:        parent != nil && parent.Online && n.Online,
			IsFailover:    false,
			PolicyNote:    note,
		})
	}

	// Add active direct failover bypass links (works for BOTH demo toggles AND real container stops!)
	if rootLive := liveTopo.Root(); rootLive != nil && rootLive.Online {
		for _, target := range liveTopo.FailoverBypassTargets(rootLive.ID) {
			ov.FailoverActive = true
			ov.Links = append(ov.Links, TopologyLink{
				FromID:        rootLive.ID,
				ToID:          target.ID,
				TransportMode: "failover_direct",
				DialDirection: "failover_bypass",
				Active:        true,
				IsFailover:    true,
				PolicyNote:    "中间层离线！集团已自动激活直连站级容灾旁路",
			})
		}
	}

	return ov
}

// ClusterConflictItem binds a ConflictRecord to the node where it was observed.
type ClusterConflictItem struct {
	NodeID string `json:"node_id"`
	model.ConflictRecord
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

// ListAllConflicts aggregates conflict records across all local AND remote nodes.
func (m *Manager) ListAllConflicts(ctx context.Context, status string) []ClusterConflictItem {
	m.mu.RLock()
	topo := m.cfg.Topology.Clone()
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

	all := make([]ClusterConflictItem, 0)
	for _, n := range topo.AllSorted() {
		var list []model.ConflictRecord
		var err error
		if a, ok := agents[n.ID]; ok {
			list, err = a.Engine.DB().ListConflicts(ctx, status, 100)
		} else if root != nil && rootNode != nil && n.Endpoint != "" {
			list, err = root.Client.FetchConflicts(ctx, topo, n, rootNode, status)
		}
		if err != nil {
			continue
		}
		for _, rec := range list {
			all = append(all, ClusterConflictItem{NodeID: n.ID, ConflictRecord: rec})
		}
	}
	sort.Slice(all, func(i, j int) bool {
		return all[i].CreatedAt.After(all[j].CreatedAt)
	})
	return all
}

// ListAllDLQ aggregates dead-letter records across all local AND remote nodes.
func (m *Manager) ListAllDLQ(ctx context.Context, status string) []ClusterDLQItem {
	m.mu.RLock()
	topo := m.cfg.Topology.Clone()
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

	all := make([]ClusterDLQItem, 0)
	for _, n := range topo.AllSorted() {
		var list []model.DLQRecord
		var err error
		if a, ok := agents[n.ID]; ok {
			list, err = a.Engine.DB().ListDLQ(ctx, status, 100)
		} else if root != nil && rootNode != nil && n.Endpoint != "" {
			list, err = root.Client.FetchDLQ(ctx, topo, n, rootNode, status)
		}
		if err != nil {
			continue
		}
		for _, rec := range list {
			all = append(all, ClusterDLQItem{NodeID: n.ID, DLQRecord: rec})
		}
	}
	sort.Slice(all, func(i, j int) bool {
		return all[i].CreatedAt.After(all[j].CreatedAt)
	})
	return all
}

// ListAllEvents returns recent sync events across local AND remote nodes.
func (m *Manager) ListAllEvents(ctx context.Context, nodeID string, limit int) []ClusterEventItem {
	if limit <= 0 {
		limit = 100
	}
	m.mu.RLock()
	topo := m.cfg.Topology.Clone()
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

	out := make([]ClusterEventItem, 0)
	for _, n := range topo.AllSorted() {
		if nodeID != "" && nodeID != "ALL" && n.ID != nodeID {
			continue
		}
		var evts []model.SyncEvent
		var err error
		if a, ok := agents[n.ID]; ok {
			evts, err = a.Engine.DB().FetchRecentOutbox(ctx, limit)
		} else if root != nil && rootNode != nil && n.Endpoint != "" {
			evts, err = root.Client.FetchEvents(ctx, topo, n, rootNode, limit)
		}
		if err != nil {
			continue
		}
		for _, e := range evts {
			out = append(out, ClusterEventItem{ObservedOn: n.ID, SyncEvent: e})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].HLC.PhysicalMS != out[j].HLC.PhysicalMS {
			return out[i].HLC.PhysicalMS > out[j].HLC.PhysicalMS
		}
		return out[i].SeqID > out[j].SeqID
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out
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
	tgt, ok := cfg.Topology.Get(nodeID)
	if !ok {
		return nil, fmt.Errorf("node %q not found", nodeID)
	}
	me, _ := cfg.Topology.Get(root.Engine.NodeID())
	return root.Client.ResolveRemoteConflict(ctx, cfg.Topology, tgt, me, conflictID, choice, customData)
}

// RetryDLQ retries a quarantined DLQ event on either a local or remote node.
func (m *Manager) RetryDLQ(ctx context.Context, nodeID, dlqID string) error {
	if a, ok := m.GetAgent(nodeID); ok {
		return a.Engine.RetryDLQ(ctx, dlqID)
	}
	root := m.RootAgent()
	cfg := m.Config()
	tgt, ok := cfg.Topology.Get(nodeID)
	if !ok {
		return fmt.Errorf("node %q not found", nodeID)
	}
	me, _ := cfg.Topology.Get(root.Engine.NodeID())
	return root.Client.RetryRemoteDLQ(ctx, cfg.Topology, tgt, me, dlqID)
}

// DismissDLQ dismisses a DLQ event on either a local or remote node.
func (m *Manager) DismissDLQ(ctx context.Context, nodeID, dlqID string) error {
	if a, ok := m.GetAgent(nodeID); ok {
		return a.Engine.DismissDLQ(ctx, dlqID)
	}
	root := m.RootAgent()
	cfg := m.Config()
	tgt, ok := cfg.Topology.Get(nodeID)
	if !ok {
		return fmt.Errorf("node %q not found", nodeID)
	}
	me, _ := cfg.Topology.Get(root.Engine.NodeID())
	return root.Client.DismissRemoteDLQ(ctx, cfg.Topology, tgt, me, dlqID)
}

// BootstrapSnapshot runs scoped snapshot bootstrap using firewall-compliant top-down push whenever
// sourceNodeID is locally managed (e.g., Group HQ pushing down to Branch/Station/L3 Sub-Station).
func (m *Manager) BootstrapSnapshot(ctx context.Context, tableName, sourceNodeID, targetNodeID string) (int, error) {
	cfg := m.Config()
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
	me, _ := cfg.Topology.Get(root.Engine.NodeID())
	return root.Client.TriggerRemoteSnapshot(ctx, cfg.Topology, tgtNode, me, tableName, sourceNodeID)
}
