package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/treesync/treesync/internal/engine"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/server"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"github.com/treesync/treesync/internal/transport"
)

const (
	graphDraftConfigKey  = "graph_draft"
	graphLayoutConfigKey = "graph_layout"
)

type persistedGraphLayout struct {
	Positions map[string]topology.NodePosition   `json:"positions"`
	Groups    map[string]*topology.SubgraphGroup `json:"groups,omitempty"`
	HasGroups bool                               `json:"has_groups,omitempty"`
	UpdatedAt time.Time                          `json:"updated_at"`
}

// GraphDemoBusinessTablesDDL defines business + transformed target tables available on Graph Demo nodes
// so users can dynamically add nodes, drag any edge (direct, bidirectional, masked, renamed, Fan-In), and test live sync immediately!
var GraphDemoBusinessTablesDDL = append(append([]string(nil), DemoBusinessTablesDDL...),
	`CREATE TABLE IF NOT EXISTS biz_orders (
		order_id TEXT PRIMARY KEY,
		customer_name TEXT NOT NULL DEFAULT '',
		phone TEXT NOT NULL DEFAULT '',
		email TEXT NOT NULL DEFAULT '',
		status TEXT NOT NULL DEFAULT 'PAID',
		amount REAL NOT NULL DEFAULT 0,
		secret_cost REAL NOT NULL DEFAULT 0,
		notes TEXT NOT NULL DEFAULT ''
	);`,
	`CREATE TABLE IF NOT EXISTS ods_orders (
		_src_node TEXT NOT NULL DEFAULT '',
		order_id TEXT NOT NULL,
		customer_name TEXT NOT NULL DEFAULT '',
		phone TEXT NOT NULL DEFAULT '',
		email TEXT NOT NULL DEFAULT '',
		status TEXT NOT NULL DEFAULT 'PAID',
		amount REAL NOT NULL DEFAULT 0,
		notes TEXT NOT NULL DEFAULT '',
		PRIMARY KEY (_src_node, order_id)
	);`,
)

// DefaultGraphRuleTemplates returns 4 production-ready reusable edge rule templates.
func DefaultGraphRuleTemplates() []*rules.RuleTemplate {
	return []*rules.RuleTemplate{
		{
			ID:          "tpl-realtime-bidi",
			Name:        "核心业务双向实时（字段合并）",
			Description: "适合双活主主或树形双向链路：订单/工单采用 FIELD_MERGE 无损合并，字典采用 HLC_LWW",
			TableRules: []*rules.EdgeTableRule{
				{
					ID: "tr-orders", Name: "订单表双向合并", Enabled: true,
					SourceTable: "biz_orders", PrimaryKey: "order_id",
					ConflictStrategy: rules.ConflictFieldMerge, SchemaMismatchPolicy: rules.SchemaIgnoreExtraCols,
				},
				{
					ID: "tr-work-orders", Name: "工单表双向合并", Enabled: true,
					SourceTable: "biz_work_orders", PrimaryKey: "order_id",
					RowFilters:       []rules.FilterCondition{{Column: "status", Op: "!=", Value: "LOCAL_DRAFT"}},
					ConflictStrategy: rules.ConflictFieldMerge, SchemaMismatchPolicy: rules.SchemaIgnoreExtraCols,
				},
				{
					ID: "tr-sys-dict", Name: "公共字典表", Enabled: true,
					SourceTable: "sys_dict", PrimaryKey: "dict_key",
					ConflictStrategy: rules.ConflictNodePriorityWins, SchemaMismatchPolicy: rules.SchemaIgnoreExtraCols,
				},
			},
		},
		{
			ID:          "tpl-masked-fanin",
			Name:        "多源脱敏汇聚数仓（防主键冲突）",
			Description: "适合多业务库单向汇聚到数仓：过滤草稿、剔除成本列、手机号/邮箱脱敏、注入 _src_node 联合主键并写入 ods_orders",
			TableRules: []*rules.EdgeTableRule{
				{
					ID: "tr-fanin-orders", Name: "订单脱敏汇总至 ods_orders", Enabled: true,
					SourceTable: "biz_orders", TargetTable: "ods_orders",
					PrimaryKey: "order_id", TargetPrimaryKey: "_src_node,order_id",
					ExcludeColumns: []string{"secret_cost"},
					ColumnTransforms: []rules.ColumnTransform{
						{Column: "phone", Type: rules.TransformMaskPhone},
						{Column: "email", Type: rules.TransformMaskEmail},
						{Column: "_src_node", Type: rules.TransformSourceNodeTag},
					},
					RowFilters:       []rules.FilterCondition{{Column: "status", Op: "!=", Value: "DRAFT"}},
					ConflictStrategy: rules.ConflictSourceWins, SchemaMismatchPolicy: rules.SchemaIgnoreExtraCols,
				},
			},
		},
		{
			ID:          "tpl-readonly-dist",
			Name:        "只读脱敏分发（客服/报表库）",
			Description: "适合一源多发：单向同步并自动对敏感手机号与成本字段脱敏裁剪",
			TableRules: []*rules.EdgeTableRule{
				{
					ID: "tr-dist-orders", Name: "订单脱敏只读副本", Enabled: true,
					SourceTable: "biz_orders", PrimaryKey: "order_id",
					ExcludeColumns: []string{"secret_cost"},
					ColumnTransforms: []rules.ColumnTransform{
						{Column: "phone", Type: rules.TransformMaskPhone},
						{Column: "email", Type: rules.TransformMaskEmail},
					},
					RowFilters:       []rules.FilterCondition{{Column: "status", Op: "=", Value: "PAID"}},
					ConflictStrategy: rules.ConflictSourceWins, SchemaMismatchPolicy: rules.SchemaIgnoreExtraCols,
				},
			},
		},
		{
			ID:          "tpl-archive-ods",
			Name:        "数仓归档同步（定时批量）",
			Description: "将数仓 ods_orders 与系统字典定时归档至冷备库",
			TableRules: []*rules.EdgeTableRule{
				{
					ID: "tr-archive-ods", Name: "归档 ods_orders", Enabled: true,
					SourceTable: "ods_orders", PrimaryKey: "_src_node,order_id",
					ConflictStrategy: rules.ConflictSourceWins, SchemaMismatchPolicy: rules.SchemaIgnoreExtraCols,
				},
				{
					ID: "tr-archive-dict", Name: "归档字典", Enabled: true,
					SourceTable: "sys_dict", PrimaryKey: "dict_key",
					ConflictStrategy: rules.ConflictSourceWins, SchemaMismatchPolicy: rules.SchemaIgnoreExtraCols,
				},
			},
		},
	}
}

// GraphDraftPayload is the editable draft representation persisted on the control plane before atomic publish.
type GraphDraftPayload struct {
	BaseVersion   int64                             `json:"base_version"`
	Graph         *topology.GraphTopology           `json:"graph"`
	RuleTemplates []*rules.RuleTemplate             `json:"rule_templates"`
	EdgeBindings  map[string]*rules.EdgeRuleBinding `json:"edge_bindings"`
	UpdatedAt     time.Time                         `json:"updated_at"`
}

// GraphDiff summarizes structural changes between the currently published graph and an edited draft.
type GraphDiff struct {
	HasChanges     bool     `json:"has_changes"`
	AddedNodes     []string `json:"added_nodes,omitempty"`
	UpdatedNodes   []string `json:"updated_nodes,omitempty"`
	RemovedNodes   []string `json:"removed_nodes,omitempty"`
	AddedEdges     []string `json:"added_edges,omitempty"`
	UpdatedEdges   []string `json:"updated_edges,omitempty"`
	RemovedEdges   []string `json:"removed_edges,omitempty"`
	TemplateChange bool     `json:"template_change,omitempty"`
	LayoutOnly     bool     `json:"layout_only,omitempty"`
}

// GraphStateResponse bundles live config, pending draft, diff, and validation for the frontend studio.
type GraphStateResponse struct {
	Mode              string                       `json:"mode"` // "tree" | "graph"
	ConfigVersion     int64                        `json:"config_version"`
	DemoMode          bool                         `json:"demo_mode"`
	CanConvertFromTree bool                        `json:"can_convert_from_tree"`
	Live              *GraphDraftPayload           `json:"live"`
	Draft             *GraphDraftPayload           `json:"draft,omitempty"`
	Diff              GraphDiff                    `json:"diff"`
	Validation        *rules.GraphValidationReport `json:"validation"`
}

// GraphEdgeStatusView combines a SyncEdge declaration with live runtime telemetry from its dialer/endpoints.
type GraphEdgeStatusView struct {
	Edge             *topology.SyncEdge      `json:"edge"`
	EffectiveRules   []*rules.EdgeTableRule  `json:"effective_rules"`
	Status           string                  `json:"status"` // "active" | "paused" | "circuit_open" | "error" | "idle"
	LastSyncAt       *time.Time              `json:"last_sync_at,omitempty"`
	NextCronAt       *time.Time              `json:"next_cron_at,omitempty"`
	LastError        string                  `json:"last_error,omitempty"`
	PushCursor       int64                   `json:"push_cursor"`
	PullCursor       int64                   `json:"pull_cursor"`
	WSConnected      bool                    `json:"ws_connected"`
	HasLossyTransform bool                   `json:"has_lossy_transform"`
}

// GraphOverview is the live operational snapshot returned by GET /api/v1/graph/overview.
type GraphOverview struct {
	Mode             string                        `json:"mode"`
	ConfigVersion    int64                         `json:"config_version"`
	DemoMode         bool                          `json:"demo_mode"`
	HasPendingDraft  bool                          `json:"has_pending_draft"`
	TotalNodes       int                           `json:"total_nodes"`
	OnlineNodes      int                           `json:"online_nodes"`
	PausedNodes      int                           `json:"paused_nodes"`
	UnreachableNodes int                           `json:"unreachable_nodes"`
	TotalEdges       int                           `json:"total_edges"`
	ActiveEdges      int                           `json:"active_edges"`
	TotalSubgraphs   int                           `json:"total_subgraphs"`
	TotalOutbox      int64                         `json:"total_outbox"`
	TotalApplied     int64                         `json:"total_applied"`
	PendingConflicts int64                         `json:"pending_conflicts"`
	PendingDLQ       int64                         `json:"pending_dlq"`
	OpenHistoryGaps  int                           `json:"open_history_gaps"`
	Nodes            []model.NodeRuntimeStats      `json:"nodes"`
	Edges            []GraphEdgeStatusView         `json:"edges"`
	Groups           []*topology.SubgraphGroup     `json:"groups"`
	Subgraphs        []rules.SubgraphSummary       `json:"subgraphs"`
	Validation       *rules.GraphValidationReport  `json:"validation"`
}

// GraphPublishPreview summarizes the impact of publishing a draft before execution.
type GraphPublishPreview struct {
	CurrentVersion        int64                        `json:"current_version"`
	NextVersion           int64                        `json:"next_version"`
	Diff                  GraphDiff                    `json:"diff"`
	Validation            *rules.GraphValidationReport `json:"validation"`
	BootstrapRecommended  []string                     `json:"bootstrap_recommended,omitempty"`
	AffectedNodeIDs       []string                     `json:"affected_node_ids,omitempty"`
}

// EdgeProbeResult reports bidirectional network reachability between an edge's two endpoints
// along with an automatic DialDirection and TransportMode recommendation.
type EdgeProbeResult struct {
	EdgeID                string                 `json:"edge_id"`
	SourceNodeID          string                 `json:"source_node_id"`
	TargetNodeID          string                 `json:"target_node_id"`
	SourceToTargetOK      bool                   `json:"source_to_target_ok"`
	SourceToTargetRTTMS   int64                  `json:"source_to_target_rtt_ms,omitempty"`
	SourceToTargetError   string                 `json:"source_to_target_error,omitempty"`
	TargetToSourceOK      bool                   `json:"target_to_source_ok"`
	TargetToSourceRTTMS   int64                  `json:"target_to_source_rtt_ms,omitempty"`
	TargetToSourceError   string                 `json:"target_to_source_error,omitempty"`
	RecommendedDial       topology.DialDirection `json:"recommended_dial"`
	RecommendedTransport  topology.TransportMode `json:"recommended_transport"`
	RecommendationSummary string                 `json:"recommendation_summary"`
}

// NewGraphDemoClusterManager boots a live 9-node, 3-subgraph multi-topology GraphSync demo cluster:
//   - Subgraph 1 (Classic 3-Tier Org Tree): hq-main <-> branch-east <-> station-sh
//   - Subgraph 2 (Active-Active Peer Pair): dc-beijing <-> dc-shenzhen (no central root, FIELD_MERGE)
//   - Subgraph 3 (Multi-Source Fan-In + Masked Analytics DAG): shop-alpha & shop-beta -> bi-warehouse -> archive-cold (Cron)
func NewGraphDemoClusterManager(dataDir, secret string, syncInterval time.Duration) (*Manager, error) {
	if dataDir == "" {
		dir, err := os.MkdirTemp("", "treesync-graph-demo-*")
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
		syncInterval = 900 * time.Millisecond
	}

	ctx, cancel := context.WithCancel(context.Background())
	m := &Manager{
		dataDir:         dataDir,
		secret:          secret,
		enforceFirewall: true,
		syncInterval:    syncInterval,
		agents:          make(map[string]*server.NodeAgent),
		rootID:          "hq-main",
		ctx:             ctx,
		cancel:          cancel,
		probeCache:      make(map[string]nodeProbeSnapshot),
	}

	groups := []*topology.SubgraphGroup{
		{ID: "sg-org-tree", Name: "子图 1 · 经典三级组织树", Color: "#38bdf8", Description: "完全兼容集团→分公司→站级层次同步"},
		{ID: "sg-active-active", Name: "子图 2 · 双活对等主主", Color: "#a78bfa", Description: "无中心根节点的跨地域平等双向实时同步"},
		{ID: "sg-analytics-dag", Name: "子图 3 · 多源脱敏汇聚 DAG", Color: "#34d399", Description: "多业务库 Fan-In 防主键冲突汇聚 + 手机号脱敏 + 夜间定时归档"},
	}

	nodes := []*topology.GraphNode{
		// Subgraph 1: 3-tier tree (staggered 2D geometry so every hop & arrow is unmistakable)
		{
			ID: "hq-main", Name: "集团总部库", Role: "group", Priority: 100, NetworkZone: "corp-hq",
			GroupID: "sg-org-tree", Online: true, Position: topology.NodePosition{X: 190, Y: 60},
			DB: topology.DBConfig{Driver: "sqlite", DSN: filepath.Join(dataDir, "hq-main.db"), CaptureMode: topology.CaptureTriggerOutbox},
		},
		{
			ID: "branch-east", Name: "华东分公司库", Role: "branch", Priority: 80, NetworkZone: "corp-branch",
			GroupID: "sg-org-tree", Online: true, Position: topology.NodePosition{X: 80, Y: 300},
			DB: topology.DBConfig{Driver: "sqlite", DSN: filepath.Join(dataDir, "branch-east.db"), CaptureMode: topology.CaptureTriggerOutbox},
		},
		{
			ID: "station-sh", Name: "上海一号站", Role: "station", Priority: 60, NetworkZone: "corp-edge",
			GroupID: "sg-org-tree", Online: true, Position: topology.NodePosition{X: 280, Y: 540},
			DB: topology.DBConfig{Driver: "sqlite", DSN: filepath.Join(dataDir, "station-sh.db"), CaptureMode: topology.CaptureTriggerOutbox},
		},
		// Subgraph 2: Active-Active peer pair (diagonal peer layout)
		{
			ID: "dc-beijing", Name: "北京双活中心", Role: "primary", Priority: 90, NetworkZone: "dc-north",
			GroupID: "sg-active-active", Online: true, Position: topology.NodePosition{X: 650, Y: 120},
			DB: topology.DBConfig{Driver: "sqlite", DSN: filepath.Join(dataDir, "dc-beijing.db"), CaptureMode: topology.CaptureTriggerOutbox},
		},
		{
			ID: "dc-shenzhen", Name: "深圳双活中心", Role: "primary", Priority: 90, NetworkZone: "dc-south",
			GroupID: "sg-active-active", Online: true, Position: topology.NodePosition{X: 770, Y: 420},
			DB: topology.DBConfig{Driver: "sqlite", DSN: filepath.Join(dataDir, "dc-shenzhen.db"), CaptureMode: topology.CaptureTriggerOutbox},
		},
		// Subgraph 3: Multi-source Fan-In + Cron Archive DAG (staggered multi-angle Fan-In)
		{
			ID: "shop-alpha", Name: "华东电商交易库", Role: "source", Priority: 70, NetworkZone: "biz-east",
			GroupID: "sg-analytics-dag", Online: true, Position: topology.NodePosition{X: 1120, Y: 60},
			DB: topology.DBConfig{Driver: "sqlite", DSN: filepath.Join(dataDir, "shop-alpha.db"), CaptureMode: topology.CaptureTriggerOutbox},
		},
		{
			ID: "shop-beta", Name: "华南电商交易库", Role: "source", Priority: 70, NetworkZone: "biz-south",
			GroupID: "sg-analytics-dag", Online: true, Position: topology.NodePosition{X: 1470, Y: 110},
			DB: topology.DBConfig{Driver: "sqlite", DSN: filepath.Join(dataDir, "shop-beta.db"), CaptureMode: topology.CaptureTriggerOutbox},
		},
		{
			ID: "bi-warehouse", Name: "集团 BI 分析数仓", Role: "warehouse", Priority: 50, NetworkZone: "bi-core",
			GroupID: "sg-analytics-dag", Online: true, Position: topology.NodePosition{X: 1250, Y: 330},
			DB: topology.DBConfig{Driver: "sqlite", DSN: filepath.Join(dataDir, "bi-warehouse.db"), CaptureMode: topology.CaptureTriggerOutbox},
		},
		{
			ID: "archive-cold", Name: "历史归档冷库", Role: "archive", Priority: 20, NetworkZone: "archive",
			GroupID: "sg-analytics-dag", Online: true, Position: topology.NodePosition{X: 1410, Y: 560},
			DB: topology.DBConfig{Driver: "sqlite", DSN: filepath.Join(dataDir, "archive-cold.db"), CaptureMode: topology.CaptureTriggerOutbox},
		},
	}

	edges := []*topology.SyncEdge{
		{
			ID: "edge-hq-branch", Name: "总部 ⇄ 华东", SourceNodeID: "hq-main", TargetNodeID: "branch-east",
			Bidirectional: true, Enabled: true, DialDirection: topology.DialSourceToTarget,
			TransportMode: topology.TransportReverseWSTunnel, SyncMode: topology.EdgeSyncRealtimeWS,
			RelayPolicy: topology.RelayAll, TemplateID: "tpl-realtime-bidi",
		},
		{
			ID: "edge-branch-sh", Name: "华东 ⇄ 上海站", SourceNodeID: "branch-east", TargetNodeID: "station-sh",
			Bidirectional: true, Enabled: true, DialDirection: topology.DialMutual,
			TransportMode: topology.TransportDirectPushPull, SyncMode: topology.EdgeSyncIntervalPoll, IntervalMS: 1200,
			RelayPolicy: topology.RelayAll, TemplateID: "tpl-realtime-bidi",
		},
		{
			ID: "edge-bj-sz", Name: "京深双活实时通道", SourceNodeID: "dc-beijing", TargetNodeID: "dc-shenzhen",
			Bidirectional: true, Enabled: true, DialDirection: topology.DialSourceToTarget,
			TransportMode: topology.TransportReverseWSTunnel, SyncMode: topology.EdgeSyncRealtimeWS,
			RelayPolicy: topology.RelayAll, TemplateID: "tpl-realtime-bidi",
		},
		{
			ID: "edge-alpha-bi", Name: "华东订单脱敏汇聚", SourceNodeID: "shop-alpha", TargetNodeID: "bi-warehouse",
			Bidirectional: false, Enabled: true, DialDirection: topology.DialSourceToTarget,
			TransportMode: topology.TransportDirectPushPull, SyncMode: topology.EdgeSyncIntervalPoll, IntervalMS: 1500,
			RelayPolicy: topology.RelayAll, TemplateID: "tpl-masked-fanin",
		},
		{
			ID: "edge-beta-bi", Name: "华南订单脱敏汇聚", SourceNodeID: "shop-beta", TargetNodeID: "bi-warehouse",
			Bidirectional: false, Enabled: true, DialDirection: topology.DialTargetToSource, // Demonstrates target-initiated pull firewall traversal!
			TransportMode: topology.TransportParentPullPush, SyncMode: topology.EdgeSyncIntervalPoll, IntervalMS: 1500,
			RelayPolicy: topology.RelayAll, TemplateID: "tpl-masked-fanin",
		},
		{
			ID: "edge-bi-archive", Name: "夜间定时归档(02:00)", SourceNodeID: "bi-warehouse", TargetNodeID: "archive-cold",
			Bidirectional: false, Enabled: true, DialDirection: topology.DialSourceToTarget,
			TransportMode: topology.TransportDirectPushPull, SyncMode: topology.EdgeSyncCronBatch, CronExpr: "0 2 * * *",
			RelayPolicy: topology.RelayAll, TemplateID: "tpl-archive-ods", MaxLagRetentionHours: 168,
		},
	}

	graph, err := topology.NewGraphTopology(1, nodes, edges, groups, nil)
	if err != nil {
		cancel()
		return nil, err
	}
	graph.ControlPlaneNodeID = m.rootID

	tpls := DefaultGraphRuleTemplates()
	bindings := make(map[string]*rules.EdgeRuleBinding, len(edges))
	for _, e := range edges {
		bindings[e.ID] = &rules.EdgeRuleBinding{EdgeID: e.ID, TemplateID: e.TemplateID}
	}

	m.cfg = &model.ClusterConfig{
		Version:       1,
		Mode:          "graph",
		Graph:         graph,
		RuleTemplates: tpls,
		EdgeBindings:  bindings,
	}

	for _, gn := range graph.AllNodesSorted() {
		if err := m.spawnLocalGraphAgentLocked(gn); err != nil {
			m.Close()
			return nil, err
		}
	}
	// Restore any previously persisted canvas coordinates from _sync_config_store("graph_layout")
	m.applySavedLayoutLocked(ctx, m.cfg.Graph)
	// When restarting demo mode against an existing --data-dir, each local node binds a fresh ephemeral
	// localhost port (so the config digest changes relative to the prior run's persisted v1/vN config).
	// Advance m.cfg.Version past the highest persisted version so HotReloadConfig cleanly activates the
	// newly bound endpoints while preserving all saved coordinates and DB state!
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
		if m.cfg.Graph != nil {
			m.cfg.Graph.Version = m.cfg.Version
		}
	}
	for _, agent := range m.agents {
		if err := agent.Engine.HotReloadConfig(ctx, m.cfg); err != nil {
			m.Close()
			return nil, err
		}
	}

	m.seedGraphDemoData(ctx)

	for _, agent := range m.agents {
		agent.StartBackgroundLoop(ctx)
	}
	return m, nil
}

func (m *Manager) spawnLocalGraphAgentLocked(gn *topology.GraphNode) error {
	if gn.DB.Driver == "" {
		gn.DB.Driver = "sqlite"
	}
	if gn.DB.DSN == "" && m.dataDir != "" {
		gn.DB.DSN = filepath.Join(m.dataDir, gn.ID+".db")
	}
	if gn.DB.CaptureMode == "" {
		gn.DB.CaptureMode = topology.CaptureTriggerOutbox
	}
	db, err := storage.OpenAdapterWithOptions(gn.DB.Driver, gn.DB.DSN, gn.DB.MetaDB)
	if err != nil {
		return fmt.Errorf("open graph db for %s: %w", gn.ID, err)
	}
	for _, ddl := range GraphDemoBusinessTablesDDL {
		if err := db.ExecDDL(m.ctx, ddl); err != nil {
			_ = db.Close()
			return fmt.Errorf("init graph demo table on %s: %w", gn.ID, err)
		}
	}
	eng, err := engine.NewNodeEngine(m.ctx, gn.ID, db, gn.DB.CaptureMode, m.cfg)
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
	gn.Endpoint = endpoint
	m.agents[gn.ID] = agent
	return nil
}

func (m *Manager) seedGraphDemoData(ctx context.Context) {
	if a, ok := m.agents["hq-main"]; ok {
		if existing, err := a.Engine.DB().QueryRows(ctx, "biz_orders", "order_id", "", 1); err == nil && len(existing) > 0 {
			return
		}
		_ = a.Engine.DB().DirectUpsertRow(ctx, "sys_dict", "dict_key", map[string]any{
			"dict_key": "PAY_STATUS_PAID", "dict_group": "ORDER", "dict_value": "已支付", "remark": "全网字典",
		})
	}
	if a, ok := m.agents["station-sh"]; ok {
		_ = a.Engine.DB().DirectUpsertRow(ctx, "biz_work_orders", "order_id", map[string]any{
			"order_id": "WO-SH-101", "station_id": "station-sh", "title": "上海站配电巡检",
			"status": "OPEN", "amount": 4200.0, "notes": "子图1树形上行同步", "local_cache_tag": "SH", "updated_by": "station-sh",
		})
	}
	if a, ok := m.agents["dc-beijing"]; ok {
		_ = a.Engine.DB().DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{
			"order_id": "AA-1001", "customer_name": "张三", "phone": "13811112222", "email": "zhangsan@corp.cn",
			"status": "PAID", "amount": 1880.0, "secret_cost": 920.0, "notes": "北京双活写入",
		})
	}
	if a, ok := m.agents["dc-shenzhen"]; ok {
		_ = a.Engine.DB().DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{
			"order_id": "AA-2001", "customer_name": "李四", "phone": "13933334444", "email": "lisi@corp.cn",
			"status": "PAID", "amount": 2560.0, "secret_cost": 1100.0, "notes": "深圳双活写入",
		})
	}
	// Fan-In: both shop-alpha and shop-beta insert the SAME order_id "ORD-001" -> zero collision in bi-warehouse.ods_orders!
	if a, ok := m.agents["shop-alpha"]; ok {
		_ = a.Engine.DB().DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{
			"order_id": "ORD-001", "customer_name": "王五(华东)", "phone": "13812345678", "email": "wangwu@east.cn",
			"status": "PAID", "amount": 599.0, "secret_cost": 210.0, "notes": "华东商城订单(同主键测试)",
		})
		_ = a.Engine.DB().DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{
			"order_id": "ORD-DRAFT", "customer_name": "测试草稿", "phone": "13000000000", "email": "draft@east.cn",
			"status": "DRAFT", "amount": 0.0, "secret_cost": 0.0, "notes": "草稿将被边过滤拦截",
		})
	}
	if a, ok := m.agents["shop-beta"]; ok {
		_ = a.Engine.DB().DirectUpsertRow(ctx, "biz_orders", "order_id", map[string]any{
			"order_id": "ORD-001", "customer_name": "赵六(华南)", "phone": "13987654321", "email": "zhaoliu@south.cn",
			"status": "PAID", "amount": 899.0, "secret_cost": 350.0, "notes": "华南商城订单(同主键测试)",
		})
	}
	m.TriggerFullSync(ctx, 3)
}

func (m *Manager) loadGraphLayoutLocked(ctx context.Context) *persistedGraphLayout {
	root := m.agents[m.rootID]
	if root == nil || root.Engine == nil || root.Engine.DB() == nil {
		return nil
	}
	_, raw, found, err := root.Engine.DB().LoadConfig(ctx, graphLayoutConfigKey)
	if err != nil || !found || len(raw) == 0 {
		return nil
	}
	var lay persistedGraphLayout
	if err := json.Unmarshal(raw, &lay); err != nil {
		return nil
	}
	return &lay
}

func (m *Manager) saveGraphLayoutLocked(ctx context.Context, positions map[string]topology.NodePosition, groups map[string]*topology.SubgraphGroup) error {
	root := m.agents[m.rootID]
	if root == nil || root.Engine == nil || root.Engine.DB() == nil {
		return fmt.Errorf("control plane storage unavailable")
	}
	// Merge with existing saved positions and preserve existing groups when groups == nil
	merged := make(map[string]topology.NodePosition)
	mergedGroups := groups
	hasGroups := groups != nil
	if prev := m.loadGraphLayoutLocked(ctx); prev != nil {
		for k, v := range prev.Positions {
			merged[k] = v
		}
		if !hasGroups && (prev.HasGroups || len(prev.Groups) > 0) {
			mergedGroups = prev.Groups
			hasGroups = true
		}
	}
	for k, v := range positions {
		merged[k] = v
	}
	payload := persistedGraphLayout{
		Positions: merged,
		Groups:    mergedGroups,
		HasGroups: hasGroups,
		UpdatedAt: time.Now(),
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return root.Engine.DB().SaveConfig(ctx, graphLayoutConfigKey, 1, raw)
}

func (m *Manager) applySavedLayoutLocked(ctx context.Context, g *topology.GraphTopology) {
	if g == nil {
		return
	}
	lay := m.loadGraphLayoutLocked(ctx)
	if lay == nil {
		return
	}
	for nid, pos := range lay.Positions {
		if gn, ok := g.Nodes[nid]; ok && gn != nil {
			gn.Position = pos
		}
	}
	if lay.HasGroups {
		g.Groups = make(map[string]*topology.SubgraphGroup, len(lay.Groups))
		for gid, grp := range lay.Groups {
			if grp != nil {
				gc := *grp
				g.Groups[gid] = &gc
			}
		}
	} else if len(lay.Groups) > 0 {
		if g.Groups == nil {
			g.Groups = make(map[string]*topology.SubgraphGroup, len(lay.Groups))
		}
		for gid, grp := range lay.Groups {
			if grp != nil {
				gc := *grp
				g.Groups[gid] = &gc
			}
		}
	}
}

func (m *Manager) loadGraphDraftLocked(ctx context.Context) *GraphDraftPayload {
	root := m.agents[m.rootID]
	if root == nil || root.Engine == nil || root.Engine.DB() == nil {
		return nil
	}
	_, raw, found, err := root.Engine.DB().LoadConfig(ctx, graphDraftConfigKey)
	if err != nil || !found || len(raw) == 0 {
		return nil
	}
	var draft GraphDraftPayload
	if err := json.Unmarshal(raw, &draft); err != nil || draft.Graph == nil {
		return nil
	}
	_ = draft.Graph.Recompute()
	return &draft
}

func (m *Manager) saveGraphDraftLocked(ctx context.Context, draft *GraphDraftPayload) error {
	root := m.agents[m.rootID]
	if root == nil || root.Engine == nil || root.Engine.DB() == nil {
		return fmt.Errorf("control plane storage unavailable")
	}
	if draft == nil {
		return root.Engine.DB().SaveConfig(ctx, graphDraftConfigKey, 0, []byte{})
	}
	draft.UpdatedAt = time.Now()
	raw, err := json.Marshal(draft)
	if err != nil {
		return err
	}
	return root.Engine.DB().SaveConfig(ctx, graphDraftConfigKey, draft.BaseVersion, raw)
}

func (m *Manager) liveGraphPayloadLocked() *GraphDraftPayload {
	eff := m.effectiveCfgLocked()
	if eff == nil {
		return &GraphDraftPayload{
			Graph: &topology.GraphTopology{Version: 1, Nodes: map[string]*topology.GraphNode{}, Edges: map[string]*topology.SyncEdge{}, Groups: map[string]*topology.SubgraphGroup{}},
		}
	}
	if eff.IsGraphMode() && eff.Graph != nil {
		tpls := make([]*rules.RuleTemplate, 0, len(eff.RuleTemplates))
		for _, t := range eff.RuleTemplates {
			if t != nil {
				tpls = append(tpls, t.DeepCopy())
			}
		}
		bindings := make(map[string]*rules.EdgeRuleBinding, len(eff.EdgeBindings))
		for k, b := range eff.EdgeBindings {
			if b != nil {
				bindings[k] = b.DeepCopy()
			}
		}
		gClone := eff.Graph.Clone()
		m.applySavedLayoutLocked(context.Background(), gClone)
		return &GraphDraftPayload{
			BaseVersion:   eff.Version,
			Graph:         gClone,
			RuleTemplates: tpls,
			EdgeBindings:  bindings,
		}
	}
	// Tree mode: generate a lossless preview graph
	g, tpls, bindings := rules.ConvertTreeConfigToGraph(eff.Topology, eff.Rules)
	return &GraphDraftPayload{
		BaseVersion:   eff.Version,
		Graph:         g,
		RuleTemplates: tpls,
		EdgeBindings:  bindings,
	}
}

func (m *Manager) collectValidationOptions(ctx context.Context) rules.GraphValidationOptions {
	opts := rules.GraphValidationOptions{
		AutoIncTablesByNode: make(map[string]map[string]bool),
		KnownTablesByNode:   make(map[string][]string),
	}
	m.mu.RLock()
	agents := make(map[string]*server.NodeAgent, len(m.agents))
	for k, v := range m.agents {
		agents[k] = v
	}
	m.mu.RUnlock()

	for nid, a := range agents {
		if a == nil || a.Engine == nil {
			continue
		}
		// Fast O(1) batched catalog summary query (2 SQL queries instead of 1+4N per Graph Studio request!)
		if batcher, ok := a.Engine.DB().(storage.BatchTableSummaryAdapter); ok {
			if summaries, sErr := batcher.ListTableSummaries(ctx); sErr == nil {
				tbls := make([]string, 0, len(summaries))
				aiMap := make(map[string]bool)
				for _, ts := range summaries {
					tbls = append(tbls, ts.Name)
					if ts.HasAutoIncPK {
						aiMap[ts.Name] = true
					}
				}
				opts.KnownTablesByNode[nid] = tbls
				if len(aiMap) > 0 {
					opts.AutoIncTablesByNode[nid] = aiMap
				}
				continue
			}
		}
		if tbls, err := a.Engine.DB().ListTables(ctx); err == nil {
			opts.KnownTablesByNode[nid] = tbls
			if intro, ok := a.Engine.DB().(storage.SchemaIntrospectAdapter); ok {
				aiMap := make(map[string]bool)
				for _, tbl := range tbls {
					if sch, err := intro.GetTableSchema(ctx, tbl); err == nil && sch != nil && sch.HasAutoIncPK {
						aiMap[tbl] = true
					}
				}
				if len(aiMap) > 0 {
					opts.AutoIncTablesByNode[nid] = aiMap
				}
			}
		}
	}
	return opts
}

// ComputeGraphDiff calculates structural node/edge/template differences between live and draft graph payloads.
func ComputeGraphDiff(live, draft *GraphDraftPayload) GraphDiff {
	var diff GraphDiff
	if live == nil || draft == nil || live.Graph == nil || draft.Graph == nil {
		return diff
	}
	for id, dn := range draft.Graph.Nodes {
		ln, exists := live.Graph.Nodes[id]
		if !exists {
			diff.AddedNodes = append(diff.AddedNodes, id)
		} else {
			lRaw, _ := json.Marshal(ln)
			dRaw, _ := json.Marshal(dn)
			if string(lRaw) != string(dRaw) {
				diff.UpdatedNodes = append(diff.UpdatedNodes, id)
			}
		}
	}
	for id := range live.Graph.Nodes {
		if _, exists := draft.Graph.Nodes[id]; !exists {
			diff.RemovedNodes = append(diff.RemovedNodes, id)
		}
	}
	for id, de := range draft.Graph.Edges {
		le, exists := live.Graph.Edges[id]
		if !exists {
			diff.AddedEdges = append(diff.AddedEdges, id)
		} else {
			leRaw, _ := json.Marshal(le)
			deRaw, _ := json.Marshal(de)
			lbRaw, _ := json.Marshal(live.EdgeBindings[id])
			dbRaw, _ := json.Marshal(draft.EdgeBindings[id])
			if string(leRaw) != string(deRaw) || string(lbRaw) != string(dbRaw) {
				diff.UpdatedEdges = append(diff.UpdatedEdges, id)
			}
		}
	}
	for id := range live.Graph.Edges {
		if _, exists := draft.Graph.Edges[id]; !exists {
			diff.RemovedEdges = append(diff.RemovedEdges, id)
		}
	}
	ltRaw, _ := json.Marshal(live.RuleTemplates)
	dtRaw, _ := json.Marshal(draft.RuleTemplates)
	diff.TemplateChange = string(ltRaw) != string(dtRaw)

	sort.Strings(diff.AddedNodes)
	sort.Strings(diff.UpdatedNodes)
	sort.Strings(diff.RemovedNodes)
	sort.Strings(diff.AddedEdges)
	sort.Strings(diff.UpdatedEdges)
	sort.Strings(diff.RemovedEdges)

	liveSync := model.ComputeGraphSyncDigest(&model.ClusterConfig{
		Mode: "graph", Graph: live.Graph, RuleTemplates: live.RuleTemplates, EdgeBindings: live.EdgeBindings,
	})
	draftSync := model.ComputeGraphSyncDigest(&model.ClusterConfig{
		Mode: "graph", Graph: draft.Graph, RuleTemplates: draft.RuleTemplates, EdgeBindings: draft.EdgeBindings,
	})
	liveFull := model.ComputeConfigDigest(&model.ClusterConfig{
		Version: 1, Mode: "graph", Graph: live.Graph, RuleTemplates: live.RuleTemplates, EdgeBindings: live.EdgeBindings,
	})
	draftFull := model.ComputeConfigDigest(&model.ClusterConfig{
		Version: 1, Mode: "graph", Graph: draft.Graph, RuleTemplates: draft.RuleTemplates, EdgeBindings: draft.EdgeBindings,
	})
	diff.HasChanges = liveFull != draftFull
	diff.LayoutOnly = diff.HasChanges && liveSync == draftSync
	return diff
}

// GetGraphState returns the published graph, pending draft (if any), diff, and static validation report.
func (m *Manager) GetGraphState(ctx context.Context) *GraphStateResponse {
	m.mu.RLock()
	eff := m.effectiveCfgLocked()
	mode := "tree"
	if eff != nil && eff.IsGraphMode() {
		mode = "graph"
	}
	ver := int64(1)
	if eff != nil {
		ver = eff.Version
	}
	demoMode := m.dataDir != ""
	live := m.liveGraphPayloadLocked()
	root := m.agents[m.rootID]
	m.mu.RUnlock()

	// Load draft outside m.mu.RLock() so slow sidecar DB reads never block topology writers!
	var draft *GraphDraftPayload
	if root != nil && root.Engine != nil {
		if _, raw, found, err := root.Engine.DB().LoadConfig(ctx, graphDraftConfigKey); err == nil && found && len(raw) > 0 {
			var parsed GraphDraftPayload
			if json.Unmarshal(raw, &parsed) == nil && parsed.Graph != nil {
				_ = parsed.Graph.Recompute()
				draft = &parsed
			}
		}
	}

	target := live
	var diff GraphDiff
	if draft != nil {
		target = draft
		diff = ComputeGraphDiff(live, draft)
	}
	opts := m.collectValidationOptions(ctx)
	vrep := rules.ValidateGraph(target.Graph, target.RuleTemplates, target.EdgeBindings, opts)

	return &GraphStateResponse{
		Mode:               mode,
		ConfigVersion:      ver,
		DemoMode:           demoMode,
		CanConvertFromTree: mode == "tree",
		Live:               live,
		Draft:              draft,
		Diff:               diff,
		Validation:         vrep,
	}
}

// ValidateGraphDraft runs full graph-theoretic validation without mutating live config or draft storage.
func (m *Manager) ValidateGraphDraft(ctx context.Context, draft *GraphDraftPayload) *rules.GraphValidationReport {
	if draft == nil || draft.Graph == nil {
		return rules.ValidateGraph(nil, nil, nil, rules.GraphValidationOptions{})
	}
	_ = draft.Graph.Recompute()
	opts := m.collectValidationOptions(ctx)
	return rules.ValidateGraph(draft.Graph, draft.RuleTemplates, draft.EdgeBindings, opts)
}

// SaveGraphDraft persists an edited canvas draft without affecting live data-plane sync.
func (m *Manager) SaveGraphDraft(ctx context.Context, draft *GraphDraftPayload) (*GraphStateResponse, error) {
	return m.SaveGraphDraftWithExpectedVersion(ctx, draft, 0)
}

// SaveGraphDraftWithExpectedVersion serializes draft saves with publishOpMu and validates
// optional expectedVersion atomically under m.mu to prevent TOCTOU races with concurrent publishes.
func (m *Manager) SaveGraphDraftWithExpectedVersion(ctx context.Context, draft *GraphDraftPayload, expectedVersion int64) (*GraphStateResponse, error) {
	if draft == nil || draft.Graph == nil {
		return nil, fmt.Errorf("draft graph payload is required")
	}
	m.publishOpMu.Lock()
	err := m.saveGraphDraftOpLocked(ctx, draft, expectedVersion)
	m.publishOpMu.Unlock()
	if err != nil {
		return nil, err
	}
	m.invalidateOverviewCache()
	return m.GetGraphState(ctx), nil
}

// saveGraphDraftOpLocked persists draft and checks optional expectedVersion.
// Caller MUST hold m.publishOpMu (and must NOT hold m.mu).
func (m *Manager) saveGraphDraftOpLocked(ctx context.Context, draft *GraphDraftPayload, expectedVersion int64) error {
	if draft == nil || draft.Graph == nil {
		return fmt.Errorf("draft graph payload is required")
	}
	m.mu.Lock()
	m.syncCfgFromRootWriteLocked()
	eff := m.effectiveCfgLocked()
	if expectedVersion > 0 && eff != nil && eff.Version != expectedVersion {
		curVer := eff.Version
		m.mu.Unlock()
		return &RuleVersionMismatchError{Expected: expectedVersion, Current: curVer}
	}
	if eff != nil {
		draft.BaseVersion = eff.Version
	}
	if draft.Graph.ControlPlaneNodeID == "" {
		draft.Graph.ControlPlaneNodeID = m.rootID
	}
	// Preserve redacted Bastion secrets: apply prior draft secrets BEFORE live secrets so newly rotated
	// draft credentials are NEVER reverted to old live secrets on re-save or inline publish!
	// Stage into nextDraftSecrets and commit into m.draftBastionSecrets ONLY after saveGraphDraftLocked succeeds.
	nextDraftSecrets := make(map[string]topology.BastionConfig, len(draft.Graph.Edges))
	for eid, de := range draft.Graph.Edges {
		if de == nil {
			continue
		}
		if prevDraftSec, ok := m.draftBastionSecrets[eid]; ok {
			topology.PreserveBastionSecretsIfSameTarget(&de.Bastion, &prevDraftSec)
		}
		if eff != nil && eff.Graph != nil {
			if le, ok := eff.Graph.Edges[eid]; ok && le != nil {
				topology.PreserveBastionSecretsIfSameTarget(&de.Bastion, &le.Bastion)
			}
		}
		if de.Bastion.Enabled && (de.Bastion.Password != "" || de.Bastion.PrivateKeyPEM != "" || de.Bastion.PrivateKeyPath != "" || de.Bastion.KnownHostsPath != "") {
			nextDraftSecrets[eid] = de.Bastion
		}
	}
	err := m.saveGraphDraftLocked(ctx, draft)
	if err == nil {
		m.draftBastionSecrets = nextDraftSecrets
	}
	m.mu.Unlock()
	return err
}

// DiscardGraphDraft drops any unpublished draft and reverts the editor back to live config.
func (m *Manager) DiscardGraphDraft(ctx context.Context) error {
	m.publishOpMu.Lock()
	defer m.publishOpMu.Unlock()
	m.mu.Lock()
	m.draftBastionSecrets = nil
	err := m.saveGraphDraftLocked(ctx, nil)
	m.mu.Unlock()
	m.invalidateOverviewCache()
	return err
}

// ErrTemplateInUse indicates a RuleTemplate cannot be deleted because at least one SyncEdge or EdgeRuleBinding references it.
type ErrTemplateInUse struct {
	TemplateID string
	EdgeID     string
}

func (e *ErrTemplateInUse) Error() string {
	return fmt.Sprintf("template %q is still referenced by edge %s", e.TemplateID, e.EdgeID)
}

// UpsertGraphTemplate atomically inserts or replaces a RuleTemplate in the active draft.
func (m *Manager) UpsertGraphTemplate(ctx context.Context, tpl *rules.RuleTemplate) (*GraphStateResponse, error) {
	if tpl == nil || strings.TrimSpace(tpl.ID) == "" {
		return nil, fmt.Errorf("template id is required")
	}
	m.publishOpMu.Lock()
	m.mu.Lock()
	base := m.loadGraphDraftLocked(ctx)
	if base == nil {
		base = m.liveGraphPayloadLocked()
	}
	replaced := false
	for i, existing := range base.RuleTemplates {
		if existing != nil && existing.ID == tpl.ID {
			base.RuleTemplates[i] = tpl.DeepCopy()
			replaced = true
			break
		}
	}
	if !replaced {
		base.RuleTemplates = append(base.RuleTemplates, tpl.DeepCopy())
	}
	if err := m.saveGraphDraftLocked(ctx, base); err != nil {
		m.mu.Unlock()
		m.publishOpMu.Unlock()
		return nil, err
	}
	m.mu.Unlock()
	m.publishOpMu.Unlock()
	m.invalidateOverviewCache()
	return m.GetGraphState(ctx), nil
}

// ErrTemplateNotFound indicates the requested RuleTemplate ID does not exist in the active draft/config.
type ErrTemplateNotFound struct {
	TemplateID string
}

func (e *ErrTemplateNotFound) Error() string {
	return fmt.Sprintf("template %q not found", e.TemplateID)
}

// DeleteGraphTemplate atomically removes a RuleTemplate if it exists and no edge or edge binding references it.
func (m *Manager) DeleteGraphTemplate(ctx context.Context, id string) (*GraphStateResponse, error) {
	m.publishOpMu.Lock()
	m.mu.Lock()
	base := m.loadGraphDraftLocked(ctx)
	if base == nil {
		base = m.liveGraphPayloadLocked()
	}
	if base.Graph != nil {
		for _, e := range base.Graph.Edges {
			if e != nil && e.TemplateID == id {
				m.mu.Unlock()
				m.publishOpMu.Unlock()
				return nil, &ErrTemplateInUse{TemplateID: id, EdgeID: e.ID}
			}
		}
	}
	for eid, b := range base.EdgeBindings {
		if b != nil && b.TemplateID == id {
			m.mu.Unlock()
			m.publishOpMu.Unlock()
			return nil, &ErrTemplateInUse{TemplateID: id, EdgeID: eid}
		}
	}
	found := false
	filtered := make([]*rules.RuleTemplate, 0, len(base.RuleTemplates))
	for _, t := range base.RuleTemplates {
		if t != nil && t.ID == id {
			found = true
			continue
		}
		if t != nil {
			filtered = append(filtered, t)
		}
	}
	if !found {
		m.mu.Unlock()
		m.publishOpMu.Unlock()
		return nil, &ErrTemplateNotFound{TemplateID: id}
	}
	base.RuleTemplates = filtered
	if err := m.saveGraphDraftLocked(ctx, base); err != nil {
		m.mu.Unlock()
		m.publishOpMu.Unlock()
		return nil, err
	}
	m.mu.Unlock()
	m.publishOpMu.Unlock()
	m.invalidateOverviewCache()
	return m.GetGraphState(ctx), nil
}

// ConvertTreeToGraph creates a persisted graph draft strictly converted from the active Tree topology.
func (m *Manager) ConvertTreeToGraph(ctx context.Context, publishNow bool) (*GraphStateResponse, *model.ConfigPublishResult, error) {
	m.publishOpMu.Lock()
	m.mu.Lock()
	m.syncCfgFromRootWriteLocked()
	eff := m.effectiveCfgLocked()
	if eff == nil || eff.Topology == nil {
		m.mu.Unlock()
		m.publishOpMu.Unlock()
		return nil, nil, fmt.Errorf("active tree topology is unavailable for conversion")
	}
	g, tpls, bindings, _, err := rules.ConvertTreeConfigToGraphChecked(eff.Topology, eff.Rules)
	if err != nil {
		m.mu.Unlock()
		m.publishOpMu.Unlock()
		return nil, nil, err
	}
	draft := &GraphDraftPayload{
		BaseVersion:   eff.Version,
		Graph:         g,
		RuleTemplates: tpls,
		EdgeBindings:  bindings,
	}
	nextDraftSecrets := make(map[string]topology.BastionConfig)
	for eid, ge := range g.Edges {
		if ge != nil && ge.Bastion.Enabled && (ge.Bastion.Password != "" || ge.Bastion.PrivateKeyPEM != "" || ge.Bastion.PrivateKeyPath != "" || ge.Bastion.KnownHostsPath != "") {
			nextDraftSecrets[eid] = ge.Bastion
		}
	}
	if err := m.saveGraphDraftLocked(ctx, draft); err != nil {
		m.mu.Unlock()
		m.publishOpMu.Unlock()
		return nil, nil, err
	}
	m.draftBastionSecrets = nextDraftSecrets
	baseVer := draft.BaseVersion
	m.mu.Unlock()
	m.invalidateOverviewCache()

	if !publishNow {
		m.publishOpMu.Unlock()
		return m.GetGraphState(ctx), nil, nil
	}
	pub, err := m.publishGraphDraftOpLocked(ctx, baseVer, nil)
	m.publishOpMu.Unlock()
	return m.GetGraphState(ctx), pub, err
}

// PreviewGraphPublish computes diff, validation, and bootstrap recommendations prior to atomic publish.
func (m *Manager) PreviewGraphPublish(ctx context.Context, draft *GraphDraftPayload) (*GraphPublishPreview, error) {
	m.mu.RLock()
	live := m.liveGraphPayloadLocked()
	curVer := live.BaseVersion
	root := m.agents[m.rootID]
	m.mu.RUnlock()

	if draft == nil && root != nil && root.Engine != nil {
		if _, raw, found, err := root.Engine.DB().LoadConfig(ctx, graphDraftConfigKey); err == nil && found && len(raw) > 0 {
			var parsed GraphDraftPayload
			if json.Unmarshal(raw, &parsed) == nil && parsed.Graph != nil {
				_ = parsed.Graph.Recompute()
				draft = &parsed
			}
		}
	}

	if draft == nil || draft.Graph == nil {
		return nil, fmt.Errorf("no draft available to preview")
	}
	_ = draft.Graph.Recompute()
	diff := ComputeGraphDiff(live, draft)
	vrep := rules.ValidateGraph(draft.Graph, draft.RuleTemplates, draft.EdgeBindings, m.collectValidationOptions(ctx))

	var bootRec []string
	affected := make(map[string]bool)
	for _, eid := range diff.AddedEdges {
		if e := draft.Graph.Edges[eid]; e != nil {
			affected[e.SourceNodeID] = true
			affected[e.TargetNodeID] = true
			if e.InitMode == topology.EdgeInitSnapshotAndCDC || e.Enabled {
				bootRec = append(bootRec, eid)
			}
		}
	}
	for _, eid := range diff.UpdatedEdges {
		if e := draft.Graph.Edges[eid]; e != nil {
			affected[e.SourceNodeID] = true
			affected[e.TargetNodeID] = true
		}
	}
	for _, nid := range diff.AddedNodes {
		affected[nid] = true
	}
	for _, nid := range diff.UpdatedNodes {
		affected[nid] = true
	}
	affList := make([]string, 0, len(affected))
	for nid := range affected {
		affList = append(affList, nid)
	}
	sort.Strings(affList)

	return &GraphPublishPreview{
		CurrentVersion:       curVer,
		NextVersion:          curVer + 1,
		Diff:                 diff,
		Validation:           vrep,
		BootstrapRecommended: bootRec,
		AffectedNodeIDs:      affList,
	}, nil
}

// SaveGraphLayout persists ONLY canvas Node.Position and SubgraphGroup metadata into _sync_config_store("graph_layout")
// with ZERO ClusterConfig.Version churn, ZERO CDC trigger reload, and ZERO remote CONFIG_STALE noise!
func (m *Manager) SaveGraphLayout(ctx context.Context, positions map[string]topology.NodePosition, groups map[string]*topology.SubgraphGroup) error {
	// Serialize with draft/publish mutations so layout saves never race PublishGraphDraft/SaveGraphDraft!
	m.publishOpMu.Lock()
	defer m.publishOpMu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.syncCfgFromRootWriteLocked()
	eff := m.effectiveCfgLocked()
	if eff == nil || !eff.IsGraphMode() || eff.Graph == nil {
		return fmt.Errorf("graph mode is not active")
	}
	// Persist in dedicated sidecar key so positions survive page refresh AND process restart
	if err := m.saveGraphLayoutLocked(ctx, positions, groups); err != nil {
		return err
	}
	// Clone m.cfg & m.cfg.Graph before updating coordinates (copy-on-write eliminates concurrent reader data races!)
	if m.cfg != nil && m.cfg.Graph != nil {
		cfgClone := *m.cfg
		gClone := m.cfg.Graph.Clone()
		for nid, pos := range positions {
			if gn, ok := gClone.Nodes[nid]; ok && gn != nil {
				gn.Position = pos
			}
		}
		if groups != nil {
			gClone.Groups = make(map[string]*topology.SubgraphGroup, len(groups))
			for gid, grp := range groups {
				if grp != nil {
					gc := *grp
					gClone.Groups[gid] = &gc
				}
			}
		}
		cfgClone.Graph = gClone
		m.cfg = &cfgClone
	}
	// Also synchronize positions & groups into any pending graph draft so switching to Edit mode preserves them
	if draft := m.loadGraphDraftLocked(ctx); draft != nil && draft.Graph != nil {
		draftUpdated := false
		for nid, pos := range positions {
			if gn, ok := draft.Graph.Nodes[nid]; ok && gn != nil {
				gn.Position = pos
				draftUpdated = true
			}
		}
		if groups != nil {
			draft.Graph.Groups = make(map[string]*topology.SubgraphGroup, len(groups))
			for gid, grp := range groups {
				if grp != nil {
					gc := *grp
					draft.Graph.Groups[gid] = &gc
				}
			}
			draftUpdated = true
		}
		if draftUpdated {
			_ = m.saveGraphDraftLocked(ctx, draft)
		}
	}
	m.invalidateOverviewCache()
	return nil
}

// PublishGraphDraft validates and atomically publishes the persisted graph draft across all nodes.
// In demo mode, newly added GraphNodes are dynamically spawned as real SQLite + HTTP/WS NodeAgents!
func (m *Manager) PublishGraphDraft(ctx context.Context, expectedVersion int64) (*model.ConfigPublishResult, error) {
	return m.PublishGraphDraftWithInline(ctx, expectedVersion, nil)
}

// PublishGraphDraftWithInline atomically validates and publishes either inlineDraft (if non-nil)
// or the persisted graph draft, serialized by publishOpMu with optimistic version verification.
func (m *Manager) PublishGraphDraftWithInline(ctx context.Context, expectedVersion int64, inlineDraft *GraphDraftPayload) (*model.ConfigPublishResult, error) {
	m.publishOpMu.Lock()
	defer m.publishOpMu.Unlock()
	return m.publishGraphDraftOpLocked(ctx, expectedVersion, inlineDraft)
}

// publishGraphDraftOpLocked executes draft validation, atomic local reload, remote propagation,
// and draft cleanup. Caller MUST hold m.publishOpMu (and must NOT hold m.mu).
func (m *Manager) publishGraphDraftOpLocked(ctx context.Context, expectedVersion int64, inlineDraft *GraphDraftPayload) (*model.ConfigPublishResult, error) {
	if inlineDraft != nil {
		if err := m.saveGraphDraftOpLocked(ctx, inlineDraft, expectedVersion); err != nil {
			return nil, err
		}
		m.invalidateOverviewCache()
	}

	m.mu.Lock()
	m.syncCfgFromRootWriteLocked()
	eff := m.effectiveCfgLocked()
	curVer := int64(1)
	if eff != nil {
		curVer = eff.Version
	}
	if expectedVersion > 0 && expectedVersion != curVer {
		m.mu.Unlock()
		return nil, &RuleVersionMismatchError{Expected: expectedVersion, Current: curVer}
	}
	draft := m.loadGraphDraftLocked(ctx)
	if draft == nil || draft.Graph == nil {
		m.mu.Unlock()
		return nil, fmt.Errorf("no graph draft pending publication")
	}
	live := m.liveGraphPayloadLocked()
	diff := ComputeGraphDiff(live, draft)
	rootID := m.rootID
	m.mu.Unlock()

	if err := draft.Graph.Recompute(); err != nil {
		return nil, fmt.Errorf("invalid graph topology: %w", err)
	}
	// Protect Control Plane identity: forbid removing m.rootID or hijacking ControlPlaneNodeID!
	if rootID != "" {
		if _, exists := draft.Graph.Nodes[rootID]; !exists {
			return nil, fmt.Errorf("cannot remove control plane node %q from graph topology", rootID)
		}
		if cp := strings.TrimSpace(draft.Graph.ControlPlaneNodeID); cp != "" && cp != rootID {
			return nil, fmt.Errorf("cannot reassign control_plane_node_id from %q to %q via draft publish", rootID, cp)
		}
	}
	vrep := rules.ValidateGraph(draft.Graph, draft.RuleTemplates, draft.EdgeBindings, m.collectValidationOptions(ctx))
	if !vrep.Valid {
		return nil, fmt.Errorf("graph validation failed (%d errors): %s", len(vrep.Errors), vrep.Errors[0].Message)
	}

	m.mu.Lock()
	m.syncCfgFromRootWriteLocked()
	eff = m.effectiveCfgLocked()
	latestVer := int64(1)
	if eff != nil {
		latestVer = eff.Version
	}
	if latestVer != curVer {
		m.mu.Unlock()
		return nil, &RuleVersionMismatchError{Expected: curVer, Current: latestVer}
	}
	nextVer := curVer + 1
	nextGraph := draft.Graph.Clone()
	nextGraph.Version = nextVer
	nextGraph.ControlPlaneNodeID = m.rootID
	// Hydrate newly supplied SSH Bastion secrets stored in memory during draft editing ONLY for matching target identity.
	if len(m.draftBastionSecrets) > 0 {
		for eid, ge := range nextGraph.Edges {
			if ge == nil {
				continue
			}
			if sec, ok := m.draftBastionSecrets[eid]; ok {
				topology.PreserveBastionSecretsIfSameTarget(&ge.Bastion, &sec)
			}
		}
	}
	// Preserve live DB credentials for existing nodes & SSH bastion secrets for unchanged bastion targets.
	if eff != nil && eff.Graph != nil {
		for nid, gn := range nextGraph.Nodes {
			if prev, ok := eff.Graph.Nodes[nid]; ok && prev != nil {
				if gn.DB.DSN == "" {
					gn.DB.DSN = prev.DB.DSN
				}
				if gn.Endpoint == "" && prev.Endpoint != "" {
					gn.Endpoint = prev.Endpoint
				}
			}
		}
		for eid, ge := range nextGraph.Edges {
			if prevE, ok := eff.Graph.Edges[eid]; ok && prevE != nil && ge != nil {
				topology.PreserveBastionSecretsIfSameTarget(&ge.Bastion, &prevE.Bastion)
			}
		}
	} else if eff != nil && eff.Topology != nil {
		for nid, gn := range nextGraph.Nodes {
			if prev, ok := eff.Topology.Nodes[nid]; ok && prev != nil {
				if gn.DB.DSN == "" {
					gn.DB.DSN = prev.DB.DSN
				}
				if gn.Endpoint == "" && prev.Endpoint != "" {
					gn.Endpoint = prev.Endpoint
				}
			}
		}
		// Preserve legacy Tree-mode SSH Bastion secrets onto converted Graph edges when target identity matches.
		for _, ge := range nextGraph.Edges {
			if ge == nil || !ge.Bastion.Enabled {
				continue
			}
			for _, endpointID := range []string{ge.SourceNodeID, ge.TargetNodeID} {
				if prevN, ok := eff.Topology.Nodes[endpointID]; ok && prevN != nil {
					topology.PreserveBastionSecretsIfSameTarget(&ge.Bastion, &prevN.Bastion)
				}
			}
		}
	}

	nextCfg := &model.ClusterConfig{
		Version:       nextVer,
		Mode:          "graph",
		Graph:         nextGraph,
		RuleTemplates: draft.RuleTemplates,
		EdgeBindings:  draft.EdgeBindings,
	}

	// Demo mode dynamic node lifecycle: spawn live local agents for newly added nodes (rollback cleanly on failure!).
	prevCfg := m.cfg
	var newlySpawned []*server.NodeAgent
	var newlySpawnedIDs []string
	var removedIDs []string
	if m.dataDir != "" {
		m.cfg = nextCfg
		for _, nid := range diff.AddedNodes {
			gn := nextGraph.Nodes[nid]
			if gn == nil {
				continue
			}
			if _, exists := m.agents[nid]; !exists {
				if err := m.spawnLocalGraphAgentLocked(gn); err != nil {
					for _, sid := range newlySpawnedIDs {
						if sa := m.agents[sid]; sa != nil {
							delete(m.agents, sid)
							sa.Stop()
							if sa.Engine != nil {
								_ = sa.Engine.Close()
								if sa.Engine.DB() != nil {
									_ = sa.Engine.DB().Close()
								}
							}
						}
					}
					m.cfg = prevCfg
					m.mu.Unlock()
					return nil, fmt.Errorf("spawn new local graph node %s: %w", nid, err)
				}
				newlySpawned = append(newlySpawned, m.agents[nid])
				newlySpawnedIDs = append(newlySpawnedIDs, nid)
			}
		}
		for _, nid := range diff.RemovedNodes {
			if nid == m.rootID {
				continue
			}
			if _, ok := m.agents[nid]; ok {
				removedIDs = append(removedIDs, nid)
			}
		}
		m.cfg = prevCfg // Do NOT commit m.cfg until local HotReloadConfig succeeds!
	}

	removedSet := make(map[string]bool, len(removedIDs))
	for _, nid := range removedIDs {
		removedSet[nid] = true
	}
	localAgents := make(map[string]*server.NodeAgent, len(m.agents))
	for k, v := range m.agents {
		if !removedSet[k] {
			localAgents[k] = v
		}
	}
	root := m.agents[m.rootID]
	m.mu.Unlock()

	// Hot-reload non-root local agents BEFORE root so a non-root reload failure never splits root to v+1!
	orderedIDs := make([]string, 0, len(localAgents))
	for id := range localAgents {
		if id != m.rootID {
			orderedIDs = append(orderedIDs, id)
		}
	}
	sort.Strings(orderedIDs)
	if _, hasRoot := localAgents[m.rootID]; hasRoot {
		orderedIDs = append(orderedIDs, m.rootID)
	}
	for _, id := range orderedIDs {
		a := localAgents[id]
		if a != nil && a.Engine != nil {
			if err := a.Engine.HotReloadConfig(ctx, nextCfg); err != nil {
				// Clean up newly spawned local agents on failure
				m.mu.Lock()
				for _, sid := range newlySpawnedIDs {
					if sa := m.agents[sid]; sa != nil {
						delete(m.agents, sid)
						sa.Stop()
						if sa.Engine != nil {
							_ = sa.Engine.Close()
							if sa.Engine.DB() != nil {
								_ = sa.Engine.DB().Close()
							}
						}
					}
				}
				m.mu.Unlock()
				return nil, fmt.Errorf("reload local node %s: %w", a.Engine.NodeID(), err)
			}
			a.ReconcileGraphTunnels(nextCfg)
		}
	}

	// Commit m.cfg and detach removed agents atomically now that all local reloads succeeded!
	m.mu.Lock()
	m.cfg = nextCfg
	var removedAgents []*server.NodeAgent
	for _, nid := range removedIDs {
		if a, ok := m.agents[nid]; ok {
			removedAgents = append(removedAgents, a)
			delete(m.agents, nid)
		}
	}
	m.mu.Unlock()

	for _, a := range removedAgents {
		a.Stop()
		if a.Engine != nil && a.Engine.DB() != nil {
			_ = a.Engine.DB().Close()
		}
	}
	for _, a := range newlySpawned {
		a.StartBackgroundLoop(m.ctx)
	}

	// Note: newly added `from_now` edges are already anchored atomically inside each node's
	// HotReloadConfig (before e.cfg = cfgCopy) so we must NOT overwrite `push` after reload
	// and risk skipping post-reload mutations!

	// Propagate config across all remote graph nodes (all subgraphs!)
	res := m.propagateAndBuildPublishResult(ctx, root, nextCfg, localAgents)

	// Clear persisted draft and sync authoritative published positions into graph_layout
	pubPositions := make(map[string]topology.NodePosition, len(nextGraph.Nodes))
	for nid, gn := range nextGraph.Nodes {
		if gn != nil {
			pubPositions[nid] = gn.Position
		}
	}
	m.mu.Lock()
	m.draftBastionSecrets = nil
	_ = m.saveGraphLayoutLocked(ctx, pubPositions, nextGraph.Groups)
	_ = m.saveGraphDraftLocked(ctx, nil)
	m.mu.Unlock()
	m.invalidateOverviewCache()

	// Kick off an immediate sync wave tracked by bgWG so Manager.Close() waits before closing DBs!
	m.bgWG.Add(1)
	go func() {
		defer m.bgWG.Done()
		baseCtx := m.ctx
		if baseCtx == nil {
			baseCtx = context.Background()
		}
		syncCtx, cancel := context.WithTimeout(baseCtx, 5*time.Second)
		defer cancel()
		m.TriggerFullSync(syncCtx, 1)
	}()

	return res, nil
}

// GraphOverview builds the live multi-subgraph operational snapshot (nodes, edges, subgraphs, telemetry).
func (m *Manager) GraphOverview(ctx context.Context) *GraphOverview {
	m.mu.RLock()
	eff := m.effectiveCfgLocked()
	live := m.liveGraphPayloadLocked()
	demoMode := m.dataDir != ""
	mode := "tree"
	if eff != nil && eff.IsGraphMode() {
		mode = "graph"
	}
	agents := make(map[string]*server.NodeAgent, len(m.agents))
	for k, v := range m.agents {
		agents[k] = v
	}
	root := m.agents[m.rootID]
	m.mu.RUnlock()

	// Brief 1.5s cache + singleflight coalescing for distributed multi-node graph deployments so concurrent
	// /metrics & UI polls never trigger probe storms and canceled callers never poison shared cache!
	if m.dataDir == "" && live.Graph != nil && len(live.Graph.Nodes) > len(agents) {
		m.ovCacheMu.Lock()
		if m.graphOvCache != nil && m.graphOvCache.ConfigVersion == live.BaseVersion &&
			time.Since(m.graphOvCacheAt) < 1500*time.Millisecond {
			cached := cloneGraphOverview(m.graphOvCache)
			m.ovCacheMu.Unlock()
			return cached
		}
		m.ovCacheMu.Unlock()

		sfKey := fmt.Sprintf("graph-ov:%d", live.BaseVersion)
		ch := m.ovSF.DoChan(sfKey, func() (any, error) {
			m.ovCacheMu.Lock()
			if m.graphOvCache != nil && m.graphOvCache.ConfigVersion == live.BaseVersion &&
				time.Since(m.graphOvCacheAt) < 1500*time.Millisecond {
				cached := cloneGraphOverview(m.graphOvCache)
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
			hasDraft := false
			if root != nil && root.Engine != nil {
				if _, raw, found, err := root.Engine.DB().LoadConfig(probeCtx, graphDraftConfigKey); err == nil && found && len(raw) > 0 {
					hasDraft = true
				}
			}
			ov := m.buildGraphOverview(probeCtx, mode, demoMode, hasDraft, live, agents, root)
			if probeCtx.Err() == nil {
				m.ovCacheMu.Lock()
				m.graphOvCache = cloneGraphOverview(ov)
				m.graphOvCacheAt = time.Now()
				m.ovCacheMu.Unlock()
			}
			return ov, nil
		})
		select {
		case res := <-ch:
			return cloneGraphOverview(res.Val.(*GraphOverview))
		case <-ctx.Done():
			return &GraphOverview{Mode: mode, ConfigVersion: live.BaseVersion, DemoMode: demoMode}
		}
	}

	// Check pending draft outside m.mu.RLock() so slow sidecar DB reads never stall concurrent writers!
	hasDraft := false
	if root != nil && root.Engine != nil {
		if _, raw, found, err := root.Engine.DB().LoadConfig(ctx, graphDraftConfigKey); err == nil && found && len(raw) > 0 {
			hasDraft = true
		}
	}
	return m.buildGraphOverview(ctx, mode, demoMode, hasDraft, live, agents, root)
}

func cloneGraphOverview(ov *GraphOverview) *GraphOverview {
	if ov == nil {
		return nil
	}
	cp := *ov
	if len(ov.Nodes) > 0 {
		cp.Nodes = append([]model.NodeRuntimeStats(nil), ov.Nodes...)
	}
	if len(ov.Edges) > 0 {
		cp.Edges = append([]GraphEdgeStatusView(nil), ov.Edges...)
	}
	if len(ov.Groups) > 0 {
		cp.Groups = append([]*topology.SubgraphGroup(nil), ov.Groups...)
	}
	if len(ov.Subgraphs) > 0 {
		cp.Subgraphs = append([]rules.SubgraphSummary(nil), ov.Subgraphs...)
	}
	return &cp
}

func (m *Manager) buildGraphOverview(
	ctx context.Context,
	mode string,
	demoMode bool,
	hasDraft bool,
	live *GraphDraftPayload,
	agents map[string]*server.NodeAgent,
	root *server.NodeAgent,
) *GraphOverview {

	graph := live.Graph
	var rootGraphNode *topology.GraphNode
	if root != nil && graph != nil {
		rootGraphNode, _ = graph.GetNode(root.Engine.NodeID())
	}

	ov := &GraphOverview{
		Mode:            mode,
		ConfigVersion:   live.BaseVersion,
		DemoMode:        demoMode,
		HasPendingDraft: hasDraft,
	}
	if graph == nil {
		return ov
	}

	// Probe remote nodes in parallel (bounded concurrency cap 16 to avoid goroutine/FD storms on large clusters)
	allNodes := graph.AllNodesSorted()
	ov.TotalNodes = len(allNodes)
	nodeStats := make([]model.NodeRuntimeStats, len(allNodes))
	probeSem := make(chan struct{}, 16)
	var wg sync.WaitGroup
	for i, gn := range allNodes {
		if a, isLocal := agents[gn.ID]; isLocal {
			st := a.Engine.RuntimeStats(ctx)
			st.Name = gn.Name
			st.Role = gn.Role
			st.Priority = gn.Priority
			st.NetworkZone = gn.NetworkZone
			st.GroupID = gn.GroupID
			pos := gn.Position
			st.Position = &pos
			st.ConfiguredOnline = gn.Online
			st.LeaderActive = a.IsLeader()
			st.UnreachablePeers = a.CircuitBreaker().OpenPeers()
			if !gn.Online {
				st.Online = false
				st.Reachable = false
				st.Status = model.NodeStatusPaused
			} else if a.IsOnline() {
				st.Online = true
				st.Reachable = true
				st.Status = model.NodeStatusOnline
			} else {
				st.Online = false
				st.Reachable = false
				st.Status = model.NodeStatusUnreachable
			}
			nodeStats[i] = st
			continue
		}
		select {
		case probeSem <- struct{}{}:
		case <-ctx.Done():
			pos := gn.Position
			nodeStats[i] = model.NodeRuntimeStats{
				NodeID: gn.ID, Name: gn.Name, Role: gn.Role, Priority: gn.Priority,
				NetworkZone: gn.NetworkZone, GroupID: gn.GroupID, Position: &pos,
				Endpoint: gn.Endpoint, Driver: gn.DB.Driver, CaptureMode: string(gn.DB.CaptureMode),
				ConfiguredOnline: gn.Online, Status: model.NodeStatusUnreachable, ProbeError: ctx.Err().Error(),
			}
			continue
		}
		wg.Add(1)
		go func(idx int, target *topology.GraphNode) {
			defer wg.Done()
			defer func() { <-probeSem }()
			pos := target.Position
			base := model.NodeRuntimeStats{
				NodeID: target.ID, Name: target.Name, Role: target.Role,
				Priority: target.Priority, NetworkZone: target.NetworkZone,
				GroupID: target.GroupID, Position: &pos, Endpoint: target.Endpoint,
				Driver: target.DB.Driver, CaptureMode: string(target.DB.CaptureMode),
				ConfiguredOnline: target.Online,
			}
			if !target.Online {
				base.Status = model.NodeStatusPaused
				nodeStats[idx] = base
				return
			}
			if root == nil || target.Endpoint == "" {
				base.Status = model.NodeStatusUnreachable
				base.ProbeError = "endpoint 未配置"
				nodeStats[idx] = base
				return
			}
			start := time.Now()
			st, err := root.Client.HealthGraph(ctx, graph, nil, target, rootGraphNode)
			rtt := max(int64(1), time.Since(start).Milliseconds())
			if err != nil || st == nil {
				if _, blocked := transport.IsPolicyBlockedError(err); blocked {
					base.Status = model.NodeStatusPolicyRestricted
				} else {
					base.Status = model.NodeStatusUnreachable
				}
				if err != nil {
					base.ProbeError = err.Error()
				}
				nodeStats[idx] = base
				return
			}
			st.Name = target.Name
			st.Role = target.Role
			st.Priority = target.Priority
			st.NetworkZone = target.NetworkZone
			st.GroupID = target.GroupID
			st.Position = &pos
			st.Online = true
			st.ConfiguredOnline = true
			st.Reachable = true
			st.Status = model.NodeStatusOnline
			st.ProbeRTTMS = rtt
			nodeStats[idx] = *st
		}(i, gn)
	}
	wg.Wait()

	type edgeSnapKey struct {
		nodeID string
		edgeID string
	}
	nodeStatusByID := make(map[string]string, len(nodeStats))
	remoteEdgeSnaps := make(map[edgeSnapKey]model.EdgeRuntimeSnapshot)
	for _, st := range nodeStats {
		ov.Nodes = append(ov.Nodes, st)
		nodeStatusByID[st.NodeID] = st.Status
		for _, es := range st.EdgeSnapshots {
			if es.EdgeID != "" {
				remoteEdgeSnaps[edgeSnapKey{nodeID: st.NodeID, edgeID: es.EdgeID}] = es
			}
		}
		switch st.Status {
		case model.NodeStatusOnline:
			ov.OnlineNodes++
		case model.NodeStatusPaused:
			ov.PausedNodes++
		case model.NodeStatusPolicyRestricted:
			// Policy-restricted nodes are firewall-isolated from this control plane, NOT unreachable outages!
		default:
			ov.UnreachableNodes++
		}
		ov.TotalOutbox += st.OutboxSeq
		ov.TotalApplied += st.AppliedCount
		ov.PendingConflicts += st.PendingConflicts
		ov.PendingDLQ += st.PendingDLQ
		ov.OpenHistoryGaps += st.OpenHistoryGaps
	}

	// Build edge status views (combining local dialer telemetry AND remote dialer EdgeSnapshots keyed by dialer nodeID!)
	allEdges := graph.AllEdgesSorted()
	ov.TotalEdges = len(allEdges)
	for _, e := range allEdges {
		effRules := rules.ResolveEffectiveEdgeRules(e, live.RuleTemplates, live.EdgeBindings)
		hasLossy := false
		for _, r := range effRules {
			if r.Enabled && r.IsMutatingOrLossy() {
				hasLossy = true
				break
			}
		}
		ev := GraphEdgeStatusView{
			Edge:              e,
			EffectiveRules:    effRules,
			Status:            "idle",
			HasLossyTransform: hasLossy,
		}
		if !e.Enabled {
			ev.Status = "paused"
		} else {
			ov.ActiveEdges++
			dialerID := graph.DialerNodeID(e)
			if a := agents[dialerID]; a != nil {
				snap := a.EdgeRuntimeSnapshotFor(ctx, e)
				ev.Status = snap.Status
				ev.LastSyncAt = snap.LastSyncAt
				ev.NextCronAt = snap.NextCronAt
				ev.LastError = snap.LastError
				ev.PushCursor = snap.PushCursor
				ev.PullCursor = snap.PullCursor
				ev.WSConnected = snap.WSConnected
			} else if snap, ok := remoteEdgeSnaps[edgeSnapKey{nodeID: dialerID, edgeID: e.ID}]; ok {
				ev.Status = snap.Status
				ev.LastSyncAt = snap.LastSyncAt
				ev.NextCronAt = snap.NextCronAt
				ev.LastError = snap.LastError
				ev.PushCursor = snap.PushCursor
				ev.PullCursor = snap.PullCursor
				ev.WSConnected = snap.WSConnected
			} else if ds := nodeStatusByID[dialerID]; ds == model.NodeStatusPaused {
				ev.Status = "paused"
			} else if ds == model.NodeStatusUnreachable {
				ev.Status = "error"
				ev.LastError = fmt.Sprintf("拨号节点 %s 不可达", dialerID)
			} else {
				ev.Status = "active"
			}
		}
		ov.Edges = append(ov.Edges, ev)
	}

	// Groups & validation / WCC subgraphs
	gids := make([]string, 0, len(graph.Groups))
	for gid := range graph.Groups {
		gids = append(gids, gid)
	}
	sort.Strings(gids)
	for _, gid := range gids {
		if grp := graph.Groups[gid]; grp != nil {
			ov.Groups = append(ov.Groups, grp)
		}
	}
	vrep := rules.ValidateGraph(graph, live.RuleTemplates, live.EdgeBindings, rules.GraphValidationOptions{})
	ov.Validation = vrep
	ov.Subgraphs = vrep.Subgraphs
	ov.TotalSubgraphs = len(vrep.Subgraphs)
	return ov
}

// TriggerEdgeSync runs an immediate sync cycle on a single graph SyncEdge.
func (m *Manager) TriggerEdgeSync(ctx context.Context, edgeID string) error {
	m.mu.RLock()
	eff := m.effectiveCfgLocked()
	if eff == nil || !eff.IsGraphMode() || eff.Graph == nil {
		m.mu.RUnlock()
		return fmt.Errorf("graph mode is not active")
	}
	edge, ok := eff.Graph.GetEdge(edgeID)
	if !ok || edge == nil {
		m.mu.RUnlock()
		return fmt.Errorf("edge %q not found", edgeID)
	}
	dialerID := eff.Graph.DialerNodeID(edge)
	dialerAgent := m.agents[dialerID]
	root := m.agents[m.rootID]
	graph := eff.Graph.Clone()
	m.mu.RUnlock()

	if dialerAgent != nil {
		return dialerAgent.TriggerEdgeSync(ctx, edgeID)
	}
	// Remote dialer node: trigger THIS specific edge remotely without disturbing unrelated manual/cron edges
	if root != nil {
		if target, ok := graph.GetNode(dialerID); ok {
			me, _ := graph.GetNode(root.Engine.NodeID())
			return root.Client.TriggerRemoteEdgeSyncGraph(ctx, graph, target, me, edgeID)
		}
	}
	return fmt.Errorf("dialer agent %q is unavailable", dialerID)
}

// ProbeEdge tests bidirectional network reachability between an edge's Source and Target nodes
// and recommends the optimal DialDirection and TransportMode.
func (m *Manager) ProbeEdge(ctx context.Context, edgeID string) (*EdgeProbeResult, error) {
	m.mu.RLock()
	eff := m.effectiveCfgLocked()
	live := m.liveGraphPayloadLocked()
	agents := make(map[string]*server.NodeAgent, len(m.agents))
	for k, v := range m.agents {
		agents[k] = v
	}
	root := m.agents[m.rootID]
	m.mu.RUnlock()

	// Load persisted draft outside m.mu.RLock so slow sidecar DB reads never stall topology writers.
	var draft *GraphDraftPayload
	if root != nil && root.Engine != nil && root.Engine.DB() != nil {
		if _, raw, found, err := root.Engine.DB().LoadConfig(ctx, graphDraftConfigKey); err == nil && found && len(raw) > 0 {
			var parsed GraphDraftPayload
			if json.Unmarshal(raw, &parsed) == nil && parsed.Graph != nil {
				_ = parsed.Graph.Recompute()
				draft = &parsed
			}
		}
	}

	g := live.Graph
	if draft != nil && draft.Graph != nil {
		if _, ok := draft.Graph.GetEdge(edgeID); ok {
			g = draft.Graph
		}
	}
	if eff != nil && eff.Graph != nil && g == nil {
		g = eff.Graph
	}
	if g == nil {
		return nil, fmt.Errorf("graph topology unavailable")
	}
	edge, ok := g.GetEdge(edgeID)
	if !ok || edge == nil {
		return nil, fmt.Errorf("edge %q not found", edgeID)
	}
	srcNode, okS := g.GetNode(edge.SourceNodeID)
	tgtNode, okT := g.GetNode(edge.TargetNodeID)
	if !okS || !okT {
		return nil, fmt.Errorf("edge endpoints missing")
	}

	res := &EdgeProbeResult{
		EdgeID:       edge.ID,
		SourceNodeID: srcNode.ID,
		TargetNodeID: tgtNode.ID,
	}

	probeDir := func(from, to *topology.GraphNode) (okOut bool, rttOut int64, viaBastion bool, errOut string) {
		if !from.Online {
			return false, 0, false, fmt.Sprintf("源探测节点 %s 已暂停（configured offline）", from.ID)
		}
		if !to.Online {
			return false, 0, false, fmt.Sprintf("目标节点 %s 已暂停（configured offline）", to.ID)
		}
		dec := g.CheckZonePolicy(from.ID, to.ID)
		if !dec.Allowed {
			return false, 0, false, dec.Reason
		}
		usesBastion := dec.RequireBastion || (edge.TransportMode == topology.TransportSSHBastion && edge.Bastion.Enabled)
		if to.Endpoint == "" {
			if agents[to.ID] != nil {
				return true, 1, usesBastion, ""
			}
			return false, 0, false, "目标节点未配置 Endpoint"
		}
		if localFrom := agents[from.ID]; localFrom != nil {
			start := time.Now()
			_, err := localFrom.Client.HealthGraph(ctx, g, edge, to, from)
			rtt := max(int64(1), time.Since(start).Milliseconds())
			if err != nil {
				return false, rtt, usesBastion, err.Error()
			}
			return true, rtt, usesBastion, ""
		}
		// Distributed mode: strictly probe from `from`'s own real network namespace (never falsely fall back to CP namespace!).
		if root != nil && from.Endpoint != "" {
			rootGNode, _ := g.GetNode(root.Engine.NodeID())
			probeRes, err := root.Client.ProbePeerGraph(ctx, g, from, rootGNode, to.ID, edge.ID, to.Endpoint)
			if err != nil {
				return false, 0, false, fmt.Sprintf("无法通过控制面调度节点 %s 发起探活：%v", from.ID, err)
			}
			if probeRes != nil {
				return probeRes.Reachable, probeRes.RTTMS, probeRes.ViaBastion || usesBastion, probeRes.Error
			}
		}
		return false, 0, false, "无可用探测代理（节点未配置 Endpoint）"
	}

	var s2tBastion, t2sBastion bool
	res.SourceToTargetOK, res.SourceToTargetRTTMS, s2tBastion, res.SourceToTargetError = probeDir(srcNode, tgtNode)
	res.TargetToSourceOK, res.TargetToSourceRTTMS, t2sBastion, res.TargetToSourceError = probeDir(tgtNode, srcNode)

	switch {
	case res.SourceToTargetOK && res.TargetToSourceOK:
		res.RecommendedDial = topology.DialMutual
		if s2tBastion && t2sBastion {
			res.RecommendedTransport = topology.TransportSSHBastion
			res.RecommendationSummary = "双向均需经 SSH 跳板机可达，建议保持 SSH 跳板机隧道模式"
		} else {
			res.RecommendedTransport = topology.TransportReverseWSTunnel
			res.RecommendationSummary = "双向直连互通，推荐使用反向 WebSocket 实时隧道或双向直连"
		}
	case res.SourceToTargetOK && !res.TargetToSourceOK:
		res.RecommendedDial = topology.DialSourceToTarget
		if s2tBastion {
			res.RecommendedTransport = topology.TransportSSHBastion
			res.RecommendationSummary = fmt.Sprintf("仅 %s → %s 经 SSH 跳板机可达，建议保持源端经跳板机拨号", srcNode.ID, tgtNode.ID)
		} else {
			res.RecommendedTransport = topology.TransportReverseWSTunnel
			res.RecommendationSummary = fmt.Sprintf("仅 %s → %s 可达，建议由源端主动发起建连（穿透单向防火墙）", srcNode.ID, tgtNode.ID)
		}
	case !res.SourceToTargetOK && res.TargetToSourceOK:
		res.RecommendedDial = topology.DialTargetToSource
		if t2sBastion {
			res.RecommendedTransport = topology.TransportSSHBastion
			res.RecommendationSummary = fmt.Sprintf("仅 %s → %s 经 SSH 跳板机可达，建议目标端经跳板机主动拉取", tgtNode.ID, srcNode.ID)
		} else {
			res.RecommendedTransport = topology.TransportParentPullPush
			res.RecommendationSummary = fmt.Sprintf("仅 %s → %s 可达，建议将拨号方向设为“目标端主动拉取”以穿透单向防火墙", tgtNode.ID, srcNode.ID)
		}
	default:
		res.RecommendedDial = topology.DialSourceToTarget
		res.RecommendedTransport = topology.TransportSSHBastion
		res.RecommendationSummary = "双向直连均受阻，建议为该边配置独立 SSH 跳板机隧道"
	}
	return res, nil
}

// CompareEdge runs Edge-Scoped 16-bucket Merkle v2 audit along edgeID for sourceTable (or all tables on that edge).
func (m *Manager) CompareEdge(ctx context.Context, edgeID, sourceTable string) ([]*model.AuditReport, error) {
	m.mu.RLock()
	eff := m.effectiveCfgLocked()
	root := m.agents[m.rootID]
	agents := make(map[string]*server.NodeAgent, len(m.agents))
	for k, v := range m.agents {
		agents[k] = v
	}
	m.mu.RUnlock()

	if eff == nil || !eff.IsGraphMode() || eff.Graph == nil {
		return nil, fmt.Errorf("graph mode is not active")
	}
	edge, ok := eff.Graph.GetEdge(edgeID)
	if !ok || edge == nil {
		return nil, fmt.Errorf("edge %q not found", edgeID)
	}
	dialerID := eff.Graph.DialerNodeID(edge)
	runner := agents[dialerID]
	if runner == nil {
		runner = agents[edge.SourceNodeID]
	}
	if runner == nil {
		runner = agents[edge.TargetNodeID]
	}
	if runner == nil {
		runner = root
	}
	if runner == nil {
		return nil, fmt.Errorf("no agent available to audit edge %q", edgeID)
	}

	tables := []string{}
	if strings.TrimSpace(sourceTable) != "" {
		tables = append(tables, strings.TrimSpace(sourceTable))
	} else {
		effRules := rules.ResolveEffectiveEdgeRules(edge, eff.RuleTemplates, eff.EdgeBindings)
		seen := make(map[string]bool)
		var catalog []string
		if srcA := agents[edge.SourceNodeID]; srcA != nil {
			catalog, _ = srcA.Engine.DB().ListTables(ctx)
		} else if items, cErr := m.ListNodeTableCatalog(ctx, edge.SourceNodeID); cErr == nil {
			for _, it := range items {
				if name, ok := it["name"].(string); ok && name != "" {
					catalog = append(catalog, name)
				}
			}
		}
		for _, r := range effRules {
			if !r.Enabled {
				continue
			}
			if !r.IsWildcard() {
				if !seen[r.SourceTable] {
					seen[r.SourceTable] = true
					tables = append(tables, r.SourceTable)
				}
			} else {
				for _, tbl := range catalog {
					if r.MatchesSourceTable(tbl) && !seen[tbl] {
						seen[tbl] = true
						tables = append(tables, tbl)
					}
				}
			}
		}
	}
	if len(tables) == 0 {
		return nil, fmt.Errorf("edge %q has no active synced tables to audit", edgeID)
	}
	reports := make([]*model.AuditReport, 0, len(tables))
	for _, tbl := range tables {
		rep, err := runner.CompareEdge(ctx, edgeID, tbl)
		if err != nil && runner == root && root != nil && edge.SourceNodeID != root.Engine.NodeID() && edge.TargetNodeID != root.Engine.NodeID() {
			// Fallback: delegate CompareEdge to the edge's dialer node when Control Plane cannot directly reach one side!
			dialerID := eff.Graph.DialerNodeID(edge)
			if dialerNode, ok := eff.Graph.GetNode(dialerID); ok && dialerNode != nil {
				me, _ := eff.Graph.GetNode(root.Engine.NodeID())
				if dRep, dErr := root.Client.CompareEdgeRemote(ctx, eff.Graph, dialerNode, me, edgeID, tbl); dErr == nil && dRep != nil {
					rep, err = dRep, nil
				}
			}
		}
		if err != nil {
			return nil, err
		}
		reports = append(reports, rep)
	}
	return reports, nil
}

// RepairEdge repairs drift detected along edgeID for sourceTable.
func (m *Manager) RepairEdge(ctx context.Context, edgeID, sourceTable string, mode model.ReconcileRepairMode) (*model.AuditReport, *model.RepairBreakdown, error) {
	return m.repairEdgeInternal(ctx, edgeID, sourceTable, mode, server.EdgeRepairOptions{})
}

func (m *Manager) RepairEdgeForGap(ctx context.Context, edgeID, sourceTable string, mode model.ReconcileRepairMode) (*model.AuditReport, *model.RepairBreakdown, error) {
	return m.repairEdgeInternal(ctx, edgeID, sourceTable, mode, server.EdgeRepairOptions{GapRecovery: true})
}

func (m *Manager) repairEdgeInternal(ctx context.Context, edgeID, sourceTable string, mode model.ReconcileRepairMode, opts server.EdgeRepairOptions) (*model.AuditReport, *model.RepairBreakdown, error) {
	m.mu.RLock()
	eff := m.effectiveCfgLocked()
	root := m.agents[m.rootID]
	agents := make(map[string]*server.NodeAgent, len(m.agents))
	for k, v := range m.agents {
		agents[k] = v
	}
	m.mu.RUnlock()

	if eff == nil || !eff.IsGraphMode() || eff.Graph == nil {
		return nil, nil, fmt.Errorf("graph mode is not active")
	}
	edge, ok := eff.Graph.GetEdge(edgeID)
	if !ok || edge == nil {
		return nil, nil, fmt.Errorf("edge %q not found", edgeID)
	}
	dialerID := eff.Graph.DialerNodeID(edge)
	runner := agents[dialerID]
	if runner == nil {
		runner = agents[edge.SourceNodeID]
	}
	if runner == nil {
		runner = agents[edge.TargetNodeID]
	}
	if runner == nil {
		runner = root
	}
	if runner == nil {
		return nil, nil, fmt.Errorf("no agent available to repair edge %q", edgeID)
	}
	rep, bd, err := runner.RepairEdgeWithOptions(ctx, edgeID, sourceTable, mode, opts)
	// Only fall back to remote delegation when local execution failed BEFORE applying any rows
	// due to policy or network reachability (never re-run non-idempotently after partial writes or quota/capacity errors!).
	canDelegate := err != nil && runner == root && root != nil &&
		edge.SourceNodeID != root.Engine.NodeID() && edge.TargetNodeID != root.Engine.NodeID() &&
		(bd == nil || bd.AppliedCount == 0) &&
		!errors.Is(err, storage.ErrRepairQuota) &&
		!errors.Is(err, server.ErrSidecarCapacity) &&
		!storage.IsCapacityError(err) &&
		!errors.Is(err, storage.ErrLeaseFenced)
	if canDelegate {
		if dialerNode, ok := eff.Graph.GetNode(dialerID); ok && dialerNode != nil {
			me, _ := eff.Graph.GetNode(root.Engine.NodeID())
			if dRep, dBD, dErr := root.Client.RepairEdgeRemoteWithOptions(ctx, eff.Graph, dialerNode, me, edgeID, sourceTable, mode, opts.GapRecovery, opts.Reverse, opts.Phase); dErr == nil && dRep != nil {
				return dRep, dBD, nil
			}
		}
	}
	return rep, bd, err
}

// BootstrapEdge initializes target tables for an edge by capturing the source Outbox watermark BEFORE scanning
// (so concurrent writes during bootstrap are never missed!), running single-pass SOURCE_WINS repair per table,
// and advancing both local and remote edge push/pull cursors seamlessly to the pre-scan watermark.
func (m *Manager) BootstrapEdge(ctx context.Context, edgeID string) (map[string]any, error) {
	m.mu.RLock()
	eff := m.effectiveCfgLocked()
	root := m.agents[m.rootID]
	agents := make(map[string]*server.NodeAgent, len(m.agents))
	for k, v := range m.agents {
		agents[k] = v
	}
	m.mu.RUnlock()

	if eff == nil || !eff.IsGraphMode() || eff.Graph == nil {
		return nil, fmt.Errorf("graph mode is not active")
	}
	edge, ok := eff.Graph.GetEdge(edgeID)
	if !ok || edge == nil {
		return nil, fmt.Errorf("edge %q not found", edgeID)
	}
	if !edge.Enabled {
		return nil, fmt.Errorf("edge %q is disabled", edgeID)
	}
	srcNode, _ := eff.Graph.GetNode(edge.SourceNodeID)
	tgtNode, _ := eff.Graph.GetNode(edge.TargetNodeID)
	var rootGNode *topology.GraphNode
	if root != nil {
		rootGNode, _ = eff.Graph.GetNode(root.Engine.NodeID())
	}

	// Step 1: Capture source outbox watermark BEFORE scanning tables so mutations occurring during bootstrap
	// will still be replayed incrementally after bootstrap completes (ZERO data loss window!).
	// Drain ALL pending local captures (not a single 500-row batch) and fail closed on errors!
	var preScanWatermark int64
	if srcA := agents[edge.SourceNodeID]; srcA != nil {
		if _, dErr := srcA.Engine.DrainLocalChanges(ctx, 500, 100); dErr != nil {
			return nil, fmt.Errorf("drain source local captures for edge %s: %w", edge.ID, dErr)
		}
		var wErr error
		preScanWatermark, wErr = srcA.Engine.DB().MaxOutboxSeq(ctx)
		if wErr != nil {
			return nil, fmt.Errorf("read source outbox watermark for edge %s: %w", edge.ID, wErr)
		}
	} else if root != nil && srcNode != nil {
		if fence, fErr := root.Client.FetchRecoveryFenceGraph(ctx, eff.Graph, edge, srcNode, rootGNode, edge.TargetNodeID); fErr == nil {
			preScanWatermark = fence.OutboxSeq
		} else {
			st, hErr := root.Client.HealthGraph(ctx, eff.Graph, edge, srcNode, rootGNode)
			if hErr != nil || st == nil {
				return nil, fmt.Errorf("read remote source watermark for edge %s: %w", edge.ID, hErr)
			}
			preScanWatermark = st.OutboxSeq
		}
	}
	// For bidirectional edges, snapshot Target's pre-bootstrap outbox watermark AFTER draining captures
	// and fail closed on error so stale pre-bootstrap Target outbox events cannot overwrite authoritative Source!
	var targetPreScanWatermark int64
	if edge.Bidirectional {
		if tgtA := agents[edge.TargetNodeID]; tgtA != nil {
			if _, dErr := tgtA.Engine.DrainLocalChanges(ctx, 500, 100); dErr != nil {
				return nil, fmt.Errorf("drain target local captures for bidirectional edge %s: %w", edge.ID, dErr)
			}
			tw, tErr := tgtA.Engine.DB().MaxOutboxSeq(ctx)
			if tErr != nil {
				return nil, fmt.Errorf("read target outbox watermark for bidirectional edge %s: %w", edge.ID, tErr)
			}
			targetPreScanWatermark = tw
		} else if root != nil && tgtNode != nil {
			fence, fErr := root.Client.FetchRecoveryFenceGraph(ctx, eff.Graph, edge, tgtNode, rootGNode, edge.SourceNodeID)
			if fErr != nil {
				st, hErr := root.Client.HealthGraph(ctx, eff.Graph, edge, tgtNode, rootGNode)
				if hErr != nil || st == nil {
					return nil, fmt.Errorf("read remote target watermark for bidirectional edge %s: %w", edge.ID, fErr)
				}
				targetPreScanWatermark = st.OutboxSeq
			} else {
				targetPreScanWatermark = fence.OutboxSeq
			}
		}
	}

	// Step 2: Resolve concrete active table list and order by FK parent->child dependencies!
	effRules := rules.ResolveEffectiveEdgeRules(edge, eff.RuleTemplates, eff.EdgeBindings)
	seen := make(map[string]bool)
	var tables []string
	var catalog []string
	var remoteFKDeps map[string][]string
	if srcA := agents[edge.SourceNodeID]; srcA != nil {
		catalog, _ = srcA.Engine.DB().ListTables(ctx)
	} else if root != nil && srcNode != nil {
		if snap, sErr := root.Client.FetchSchemasGraph(ctx, eff.Graph, srcNode, rootGNode); sErr == nil && snap != nil {
			remoteFKDeps = make(map[string][]string, len(snap.Schemas))
			for _, sch := range snap.Schemas {
				if sch.TableName != "" {
					catalog = append(catalog, sch.TableName)
					for _, fk := range sch.ForeignKeys {
						if fk.RefTable != "" {
							remoteFKDeps[sch.TableName] = append(remoteFKDeps[sch.TableName], fk.RefTable)
						}
					}
				}
			}
		} else if items, cErr := m.ListNodeTableCatalog(ctx, edge.SourceNodeID); cErr == nil {
			for _, it := range items {
				if name, ok := it["name"].(string); ok && name != "" {
					catalog = append(catalog, name)
				}
			}
		}
	}
	for _, r := range effRules {
		if !r.Enabled {
			continue
		}
		if !r.IsWildcard() {
			if !seen[r.SourceTable] {
				seen[r.SourceTable] = true
				tables = append(tables, r.SourceTable)
			}
		} else {
			for _, tbl := range catalog {
				if r.MatchesSourceTable(tbl) && !seen[tbl] {
					seen[tbl] = true
					tables = append(tables, tbl)
				}
			}
		}
	}
	if len(tables) == 0 {
		return nil, fmt.Errorf("edge %q has no active synced tables to bootstrap", edgeID)
	}
	if len(tables) > 1 {
		if srcA := agents[edge.SourceNodeID]; srcA != nil {
			if intro, ok := srcA.Engine.DB().(storage.SchemaIntrospectAdapter); ok {
				if deps, dErr := intro.GetForeignKeyDeps(ctx); dErr == nil && len(deps) > 0 {
					tables, _ = storage.SortTablesByFKDeps(tables, deps)
				}
			}
		} else if len(remoteFKDeps) > 0 {
			tables, _ = storage.SortTablesByFKDeps(tables, remoteFKDeps)
		}
	}

	// Step 3: Run FK-safe 2-phase SOURCE_WINS repair (Phase 1 Parent->Child upserts, Phase 2 Child->Parent deletes)
	// when len(tables) > 1 so deleting parent rows never trips FK 1451/23503 before child rows are removed!
	// Retry up to 3 attempts when concurrent live writes trip CAS guards (ConcurrentSkippedCount > 0).
	// Do NOT advance durable edge checkpoints until EVERY table finishes consistent with 0 DLQ!
	totalApplied := 0
	appliedByTable := make(map[string]int, len(tables))
	if len(tables) > 1 {
		for _, phase := range []string{"upserts", "deletes"} {
			for i := range tables {
				tbl := tables[i]
				if phase == "deletes" {
					tbl = tables[len(tables)-1-i]
				}
				_, bd, rErr := m.repairEdgeInternal(ctx, edgeID, tbl, model.RepairModeSourceWins, server.EdgeRepairOptions{Phase: phase})
				if rErr != nil {
					return nil, rErr
				}
				if bd != nil {
					appliedByTable[tbl] += bd.AppliedCount
					totalApplied += bd.AppliedCount
					if bd.DLQCount > 0 {
						return nil, fmt.Errorf("bootstrap edge %s table %s (%s) quarantined %d rows to DLQ", edgeID, tbl, phase, bd.DLQCount)
					}
				}
			}
		}
	}
	var tableResults []map[string]any
	for _, tbl := range tables {
		var afterRep *model.AuditReport
		var bd *model.RepairBreakdown
		var rErr error
		tableApplied := appliedByTable[tbl]
		for attempt := 0; attempt < 3; attempt++ {
			afterRep, bd, rErr = m.RepairEdge(ctx, edgeID, tbl, model.RepairModeSourceWins)
			if rErr != nil {
				return nil, rErr
			}
			if bd != nil {
				tableApplied += bd.AppliedCount
				totalApplied += bd.AppliedCount
				if bd.DLQCount > 0 {
					return nil, fmt.Errorf("bootstrap edge %s table %s quarantined %d rows to DLQ", edgeID, tbl, bd.DLQCount)
				}
			}
			if afterRep != nil && afterRep.Consistent {
				break
			}
			if bd == nil || bd.ConcurrentSkippedCount == 0 || attempt == 2 {
				break
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(150 * time.Millisecond):
			}
		}
		if afterRep == nil || !afterRep.Consistent {
			return nil, fmt.Errorf("bootstrap edge %s table %s did not converge consistently", edgeID, tbl)
		}
		tableResults = append(tableResults, map[string]any{
			"table":        tbl,
			"applied_rows": tableApplied,
			"consistent":   afterRep.Consistent,
			"source_rows":  afterRep.SourceRowCount,
			"target_rows":  afterRep.TargetRowCount,
		})
	}

	// Step 4: Advance local OR remote edge watermark monotonically to preScanWatermark ONLY AFTER all tables
	// succeeded (preserving RPO=0 on mid-bootstrap failure while keeping post-preScanWatermark writes queued).
	ck := storage.EdgeCheckpointKey(edge.ID)
	advanceLocalMonotonic := func(a *server.NodeAgent, dir string, targetSeq int64) error {
		if a == nil || a.Engine == nil || targetSeq <= 0 {
			return nil
		}
		cur, err := a.Engine.DB().GetCheckpoint(ctx, ck, dir)
		if err != nil {
			return fmt.Errorf("read local checkpoint %s/%s: %w", ck, dir, err)
		}
		if targetSeq > cur {
			if err := a.Engine.SetSyncCheckpoint(ctx, ck, dir, targetSeq); err != nil {
				return fmt.Errorf("advance local checkpoint %s/%s to %d: %w", ck, dir, targetSeq, err)
			}
		}
		return nil
	}
	advanceNodeCursor := func(nodeID string, gn *topology.GraphNode, dir string, targetSeq int64) error {
		if targetSeq <= 0 {
			return nil
		}
		if a := agents[nodeID]; a != nil {
			return advanceLocalMonotonic(a, dir, targetSeq)
		}
		if root != nil && gn != nil {
			return root.Client.SetEdgeCheckpointGraph(ctx, eff.Graph, gn, rootGNode, edge.ID, dir, targetSeq)
		}
		return nil
	}
	if preScanWatermark > 0 {
		if edge.DialDirection == topology.DialTargetToSource {
			// Target dials Source to pull: advance target's "pull" cursor AND source's "pull_floor"
			if err := advanceNodeCursor(edge.TargetNodeID, tgtNode, "pull", preScanWatermark); err != nil {
				return nil, fmt.Errorf("advance target pull checkpoint for edge %s: %w", edge.ID, err)
			}
			if err := advanceNodeCursor(edge.SourceNodeID, srcNode, "pull_floor", preScanWatermark); err != nil {
				return nil, fmt.Errorf("advance source pull_floor checkpoint for edge %s: %w", edge.ID, err)
			}
		} else {
			// Source dials Target (DialSourceToTarget or DialMutual): advance source's "push" cursor
			if err := advanceNodeCursor(edge.SourceNodeID, srcNode, "push", preScanWatermark); err != nil {
				return nil, fmt.Errorf("advance source push checkpoint for edge %s: %w", edge.ID, err)
			}
		}
	}
	// Bidirectional edges also replicate Target -> Source: advance the reverse direction cursor to
	// targetPreScanWatermark so stale pre-bootstrap Target outbox events cannot overwrite authoritative Source rows!
	if edge.Bidirectional && targetPreScanWatermark > 0 {
		if edge.DialDirection == topology.DialTargetToSource {
			// Target pushes to Source: advance target's "push" cursor
			if err := advanceNodeCursor(edge.TargetNodeID, tgtNode, "push", targetPreScanWatermark); err != nil {
				return nil, fmt.Errorf("advance reverse target push checkpoint for edge %s: %w", edge.ID, err)
			}
		} else {
			// Source pulls from Target: advance source's "pull" cursor AND target's "pull_floor"
			if err := advanceNodeCursor(edge.SourceNodeID, srcNode, "pull", targetPreScanWatermark); err != nil {
				return nil, fmt.Errorf("advance reverse source pull checkpoint for edge %s: %w", edge.ID, err)
			}
			if err := advanceNodeCursor(edge.TargetNodeID, tgtNode, "pull_floor", targetPreScanWatermark); err != nil {
				return nil, fmt.Errorf("advance reverse target pull_floor checkpoint for edge %s: %w", edge.ID, err)
			}
		}
	}

	return map[string]any{
		"edge_id":       edgeID,
		"tables_synced": len(tableResults),
		"applied_rows":  totalApplied,
		"watermark_seq": preScanWatermark,
		"tables":        tableResults,
	}, nil
}

// ListNodeTableCatalog returns table names, columns, and PKs for a specific graph node (for the EdgeRuleDrawer).
func (m *Manager) ListNodeTableCatalog(ctx context.Context, nodeID string) ([]map[string]any, error) {
	m.mu.RLock()
	a := m.agents[nodeID]
	root := m.agents[m.rootID]
	eff := m.effectiveCfgLocked()
	m.mu.RUnlock()

	if a != nil && a.Engine != nil {
		// Fast O(1) batched catalog summary query when supported (eliminates 1+2N N+1 queries on large DBs!)
		if batcher, ok := a.Engine.DB().(storage.BatchTableSummaryAdapter); ok {
			if summaries, sErr := batcher.ListTableSummaries(ctx); sErr == nil {
				out := make([]map[string]any, 0, len(summaries))
				for _, ts := range summaries {
					out = append(out, map[string]any{
						"name":            ts.Name,
						"columns":         ts.Columns,
						"primary_keys":    ts.PrimaryKeys,
						"has_auto_inc_pk": ts.HasAutoIncPK,
					})
				}
				return out, nil
			}
		}
		tables, err := a.Engine.DB().ListTables(ctx)
		if err != nil {
			return nil, err
		}
		sort.Strings(tables)
		intro, hasIntro := a.Engine.DB().(storage.SchemaIntrospectAdapter)
		out := make([]map[string]any, 0, len(tables))
		for _, tbl := range tables {
			cols, _ := a.Engine.DB().GetTableColumns(ctx, tbl)
			var pks []string
			hasAutoInc := false
			if hasIntro {
				if sch, sErr := intro.GetTableSchema(ctx, tbl); sErr == nil && sch != nil {
					pks = sch.PrimaryKeys
					hasAutoInc = sch.HasAutoIncPK
				}
			}
			out = append(out, map[string]any{
				"name":            tbl,
				"columns":         cols,
				"primary_keys":    pks,
				"has_auto_inc_pk": hasAutoInc,
			})
		}
		return out, nil
	}
	if root != nil && eff != nil && eff.IsGraphMode() && eff.Graph != nil {
		if target, ok := eff.Graph.GetNode(nodeID); ok && target != nil {
			me, _ := eff.Graph.GetNode(root.Engine.NodeID())
			snap, err := root.Client.FetchSchemasGraph(ctx, eff.Graph, target, me)
			if err != nil {
				return nil, err
			}
			out := make([]map[string]any, 0, len(snap.Schemas))
			for _, sch := range snap.Schemas {
				cols := make([]string, 0, len(sch.Columns))
				for _, c := range sch.Columns {
					cols = append(cols, c.Name)
				}
				out = append(out, map[string]any{
					"name":            sch.TableName,
					"columns":         cols,
					"primary_keys":    sch.PrimaryKeys,
					"has_auto_inc_pk": sch.HasAutoIncPK,
				})
			}
			return out, nil
		}
	}
	return nil, fmt.Errorf("node %q catalog unavailable", nodeID)
}

// rebuildGraphHistoryGapLocked executes (or resumes) a checkpointed multi-table Merkle v2 rebuild
// for a HistoryGapRecord in Graph mode, repairing the affected SyncEdge tables and resolving the gap
// only once every table verifies 100% consistent.
func (m *Manager) rebuildGraphHistoryGapLocked(ctx context.Context, root *server.NodeAgent, cfg *model.ClusterConfig, nodeID, gapID string, opts GapRebuildOptions) (*model.GapRecoveryJob, error) {
	nodeID = strings.TrimSpace(nodeID)
	gapID = strings.TrimSpace(gapID)
	if nodeID == "" || gapID == "" {
		return nil, fmt.Errorf("node_id and gap_id are required")
	}
	var mode model.ReconcileRepairMode
	if opts.RepairMode != "" {
		validated, err := server.ValidateRepairMode(opts.RepairMode)
		if err != nil {
			return nil, err
		}
		mode = validated
	}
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

	// Resolve affected SyncEdge from gap.EdgeID, gap.PeerID ("edge:<id>" or peer node ID), or explicit source/target opts.
	var edge *topology.SyncEdge
	if eid := strings.TrimSpace(targetGap.EdgeID); eid != "" {
		edge, _ = cfg.Graph.GetEdge(eid)
	}
	if edge == nil && strings.HasPrefix(targetGap.PeerID, "edge:") {
		eid := strings.TrimPrefix(targetGap.PeerID, "edge:")
		edge, _ = cfg.Graph.GetEdge(eid)
	}
	if edge == nil {
		reqSrc := strings.TrimSpace(opts.SourceNodeID)
		reqTgt := strings.TrimSpace(opts.TargetNodeID)
		var candidates []*topology.SyncEdge
		for _, e := range cfg.Graph.IncidentEdges(nodeID) {
			if e == nil || !e.Enabled {
				continue
			}
			if reqSrc != "" && e.SourceNodeID != reqSrc {
				continue
			}
			if reqTgt != "" && e.TargetNodeID != reqTgt {
				continue
			}
			if targetGap.PeerID != "" && !strings.HasPrefix(targetGap.PeerID, "edge:") {
				if e.SourceNodeID != targetGap.PeerID && e.TargetNodeID != targetGap.PeerID {
					continue
				}
			}
			candidates = append(candidates, e)
		}
		if len(candidates) == 1 {
			edge = candidates[0]
		} else if len(candidates) > 1 {
			return nil, fmt.Errorf("history gap %q matches %d graph edges; specify source_node_id and target_node_id", gapID, len(candidates))
		}
	}
	if edge == nil {
		return nil, fmt.Errorf("no matching active graph edge found for history gap %q on node %q", gapID, nodeID)
	}
	// Derive actual recovery direction (gapSrc -> gapTgt) from gap.Kind/NodeID/PeerID so reverse-direction
	// gaps on bidirectional edges (e.g. target's outbox/binlog purged) never invert source/target or fail epoch checks!
	gapSrc, gapTgt := edge.SourceNodeID, edge.TargetNodeID
	peerSide := strings.TrimSpace(targetGap.PeerID)
	if strings.HasPrefix(peerSide, "edge:") {
		peerSide = ""
	}
	if peerSide == "" {
		if other, ok := topology.EdgePeerFor(edge, targetGap.NodeID); ok {
			peerSide = other
		}
	}
	if targetGap.Kind == model.GapKindOutboxReplay {
		if peerSide != "" && targetGap.NodeID != "" {
			gapSrc, gapTgt = peerSide, targetGap.NodeID
		}
	} else if targetGap.NodeID != "" && peerSide != "" {
		gapSrc, gapTgt = targetGap.NodeID, peerSide
	}
	reverse := false
	if gapSrc == edge.TargetNodeID && gapTgt == edge.SourceNodeID {
		if !edge.Bidirectional {
			return nil, fmt.Errorf("history gap %s points reverse (%s -> %s) on unidirectional edge %q", gapID, gapSrc, gapTgt, edge.ID)
		}
		reverse = true
	} else if !(gapSrc == edge.SourceNodeID && gapTgt == edge.TargetNodeID) {
		gapSrc, gapTgt = edge.SourceNodeID, edge.TargetNodeID
	}
	if reqSrc := strings.TrimSpace(opts.SourceNodeID); reqSrc != "" && reqSrc != gapSrc {
		return nil, fmt.Errorf("history gap %s belongs to recovery source %q, got %q", gapID, gapSrc, reqSrc)
	}
	if reqTgt := strings.TrimSpace(opts.TargetNodeID); reqTgt != "" && reqTgt != gapTgt {
		return nil, fmt.Errorf("history gap %s belongs to recovery target %q, got %q", gapID, gapTgt, reqTgt)
	}

	storeDB := root.Engine.DB()
	existing, err := storage.GetGapRecoveryJobByGapID(ctx, storeDB, nodeID, gapID)
	if err != nil {
		return nil, err
	}
	if existing != nil && existing.Status == model.GapJobVerified && existing.ConfigVersion == cfg.Version && targetGap.Status == model.GapStatusResolved {
		return existing, nil
	}

	sortTablesFK := func(tbls []string) []string {
		if len(tbls) <= 1 {
			return tbls
		}
		if srcA, ok := m.GetAgent(gapSrc); ok && srcA != nil {
			if intro, ok := srcA.Engine.DB().(storage.SchemaIntrospectAdapter); ok {
				if deps, dErr := intro.GetForeignKeyDeps(ctx); dErr == nil && len(deps) > 0 {
					sorted, _ := storage.SortTablesByFKDeps(tbls, deps)
					return sorted
				}
			}
		} else if srcGN, ok := cfg.Graph.GetNode(gapSrc); ok && srcGN != nil {
			rootGN, _ := cfg.Graph.GetNode(root.Engine.NodeID())
			if snap, sErr := root.Client.FetchSchemasGraph(ctx, cfg.Graph, srcGN, rootGN); sErr == nil && snap != nil {
				deps := make(map[string][]string, len(snap.Schemas))
				for _, sch := range snap.Schemas {
					for _, fk := range sch.ForeignKeys {
						if fk.RefTable != "" {
							deps[sch.TableName] = append(deps[sch.TableName], fk.RefTable)
						}
					}
				}
				if len(deps) > 0 {
					sorted, _ := storage.SortTablesByFKDeps(tbls, deps)
					return sorted
				}
			}
		}
		return tbls
	}

	// Resolve active tables for this edge
	resolveEdgeTables := func() []string {
		effRules := rules.ResolveEffectiveEdgeRules(edge, cfg.RuleTemplates, cfg.EdgeBindings)
		seen := make(map[string]bool)
		var out []string
		var catalog []string
		if srcA, ok := m.GetAgent(edge.SourceNodeID); ok && srcA != nil {
			catalog, _ = srcA.Engine.DB().ListTables(ctx)
		} else if items, cErr := m.ListNodeTableCatalog(ctx, edge.SourceNodeID); cErr == nil {
			for _, it := range items {
				if name, ok := it["name"].(string); ok && name != "" {
					catalog = append(catalog, name)
				}
			}
		}
		for _, r := range effRules {
			if r == nil || !r.Enabled {
				continue
			}
			if !r.IsWildcard() {
				if !seen[r.SourceTable] {
					seen[r.SourceTable] = true
					out = append(out, r.SourceTable)
				}
			} else {
				for _, tbl := range catalog {
					if r.MatchesSourceTable(tbl) && !seen[tbl] {
						seen[tbl] = true
						out = append(out, tbl)
					}
				}
			}
		}
		sort.Strings(out)
		return sortTablesFK(out)
	}

	probeNodeFence := func(nid, peerID string) (transport.RecoveryFence, error) {
		gn, _ := cfg.Graph.GetNode(nid)
		if a, ok := m.GetAgent(nid); ok && a != nil && a.Engine != nil {
			if gn == nil {
				gn = &topology.GraphNode{ID: nid, Online: true}
			}
			return a.RecoveryFenceGraph(ctx, edge, gn, peerID)
		}
		if gn != nil {
			rootGN, _ := cfg.Graph.GetNode(root.Engine.NodeID())
			fence, err := root.Client.FetchRecoveryFenceGraph(ctx, cfg.Graph, edge, gn, rootGN, peerID)
			if err != nil {
				return transport.RecoveryFence{}, fmt.Errorf("probe recovery fence of node %s: %w", nid, err)
			}
			return fence, nil
		}
		return transport.RecoveryFence{}, fmt.Errorf("node %s not found in graph", nid)
	}
	srcFenceInit, fenceErr := probeNodeFence(gapSrc, gapTgt)
	if fenceErr != nil {
		return nil, fenceErr
	}
	srcEpochBefore := srcFenceInit.NodeEpoch
	if targetGap.SourceEpoch != "" && srcEpochBefore != "" && srcEpochBefore != targetGap.SourceEpoch {
		return nil, fmt.Errorf("source node %s epoch changed (%s -> %s); inspect and reopen gap recovery", gapSrc, targetGap.SourceEpoch, srcEpochBefore)
	}

	var job model.GapRecoveryJob
	if existing != nil && existing.SourceNodeID == gapSrc && existing.TargetNodeID == gapTgt && existing.ConfigVersion == cfg.Version {
		job = *existing
		if opts.RepairMode != "" && mode != job.RepairMode {
			job.RepairMode = mode
			job.CompletedTables = nil
			job.JobID = uuid.NewString()
		}
		// Merge any newly affected tables recorded on the gap while paused (matching Tree mode).
		for _, t := range targetGap.AffectedTables {
			if t != "" && !slices.Contains(job.Tables, t) {
				job.Tables = append(job.Tables, t)
			}
		}
		job.Tables = sortTablesFK(job.Tables)
	} else {
		var tables []string
		if len(targetGap.AffectedTables) > 0 {
			for _, t := range targetGap.AffectedTables {
				if t != "" && !slices.Contains(tables, t) {
					tables = append(tables, t)
				}
			}
			tables = sortTablesFK(tables)
		} else {
			tables = resolveEdgeTables()
		}
		job = model.GapRecoveryJob{
			JobID:           uuid.NewString(),
			GapID:           gapID,
			NodeID:          nodeID,
			PeerID:          targetGap.PeerID,
			SourceNodeID:    gapSrc,
			TargetNodeID:    gapTgt,
			SourceEpoch:     srcEpochBefore,
			ConfigVersion:   cfg.Version,
			RepairMode:      mode,
			Tables:          tables,
			Status:          model.GapJobRunning,
			HistoryComplete: false,
			StartedAt:       time.Now(),
		}
	}
	if len(job.Tables) == 0 {
		return nil, fmt.Errorf("graph recovery job has no affected tables to verify on edge %q", edge.ID)
	}
	completedSet := make(map[string]bool, len(job.CompletedTables))
	for _, t := range job.CompletedTables {
		completedSet[t] = true
	}

	writeCtx, isLeader := root.LeaderWriteContext(ctx)
	if !isLeader {
		return nil, fmt.Errorf("local node is standby (HA leader lease not held): %w", storage.ErrLeaseFenced)
	}
	job.Status = model.GapJobRunning
	job.Error = ""
	job.CurrentStateVerified = false
	if err := storage.SaveGapRecoveryJob(writeCtx, storeDB, job); err != nil {
		return &job, err
	}

	// For multi-table SOURCE_WINS recovery, run an FK-safe 2-phase pass (Phase 1 Parent->Child upserts,
	// Phase 2 Child->Parent deletes) before per-table verification so parent deletes never trip FK 1451/23503!
	if job.RepairMode == model.RepairModeSourceWins && len(job.Tables) > 1 && opts.MaxTablesPerRun == 0 {
		var pendingTables []string
		for _, tbl := range job.Tables {
			if !completedSet[tbl] {
				pendingTables = append(pendingTables, tbl)
			}
		}
		if len(pendingTables) > 1 {
			for _, phase := range []string{"upserts", "deletes"} {
				for i := range pendingTables {
					tbl := pendingTables[i]
					if phase == "deletes" {
						tbl = pendingTables[len(pendingTables)-1-i]
					}
					_, bd, rErr := m.repairEdgeInternal(ctx, edge.ID, tbl, job.RepairMode, server.EdgeRepairOptions{
						GapRecovery: true,
						Reverse:     reverse,
						Phase:       phase,
					})
					if rErr != nil {
						job.Status = model.GapJobPaused
						job.CurrentTable = tbl
						job.Error = fmt.Sprintf("edge %s table %s (%s): %v", edge.ID, tbl, phase, rErr)
						saveCtx, cancel := context.WithTimeout(context.WithoutCancel(writeCtx), 3*time.Second)
						_ = storage.SaveGapRecoveryJob(saveCtx, storeDB, job)
						cancel()
						return &job, rErr
					}
					if bd != nil {
						job.RowsRepaired += bd.AppliedCount
						job.RowsConcurrentSkipped += bd.ConcurrentSkippedCount
						job.RowsTombstoneProtected += bd.TombstoneProtectedCount
					}
				}
			}
		}
	}

	processedThisRun := 0
	for _, tbl := range job.Tables {
		if completedSet[tbl] {
			continue
		}
		if ctx.Err() != nil {
			job.Status = model.GapJobPaused
			job.CurrentTable = tbl
			job.Error = ctx.Err().Error()
			saveCtx, cancel := context.WithTimeout(context.WithoutCancel(writeCtx), 3*time.Second)
			_ = storage.SaveGapRecoveryJob(saveCtx, storeDB, job)
			cancel()
			return &job, ctx.Err()
		}
		if opts.MaxTablesPerRun > 0 && processedThisRun >= opts.MaxTablesPerRun {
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

		afterRep, bd, rErr := m.repairEdgeInternal(ctx, edge.ID, tbl, job.RepairMode, server.EdgeRepairOptions{
			GapRecovery: true,
			Reverse:     reverse,
		})
		if rErr != nil {
			job.Status = model.GapJobPaused
			job.Error = fmt.Sprintf("edge %s table %s: %v", edge.ID, tbl, rErr)
			saveCtx, cancel := context.WithTimeout(context.WithoutCancel(writeCtx), 3*time.Second)
			_ = storage.SaveGapRecoveryJob(saveCtx, storeDB, job)
			cancel()
			return &job, rErr
		}
		if bd != nil {
			job.RowsRepaired += bd.AppliedCount
			job.RowsConcurrentSkipped += bd.ConcurrentSkippedCount
			job.RowsTombstoneProtected += bd.TombstoneProtectedCount
		}
		processedThisRun++
		if afterRep == nil || !afterRep.Consistent || (bd != nil && !bd.Verified) {
			job.Status = model.GapJobPaused
			job.CurrentStateVerified = false
			if bd != nil && !bd.Verified {
				job.Error = fmt.Sprintf("edge %s table %s 修复复核异常：%s", edge.ID, tbl, bd.VerifyError)
			} else {
				job.Error = fmt.Sprintf("edge %s table %s 复核仍有差异，请续跑重试", edge.ID, tbl)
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

	// Best-effort edge catch-up sync before final fenced verification sweep
	syncCtx, syncCancel := context.WithTimeout(ctx, 5*time.Second)
	_ = m.TriggerEdgeSync(syncCtx, edge.ID)
	syncCancel()

	// Capture before-sweep RecoveryFences on BOTH gapSrc and gapTgt so concurrent mutations or epoch resets
	// during the multi-table final CompareEdge sweep can never silently slip past verification!
	beforeSrcFence, bsErr := probeNodeFence(gapSrc, gapTgt)
	if bsErr != nil {
		job.Status, job.CurrentStateVerified, job.CompletedAt = model.GapJobPaused, false, nil
		job.Error = fmt.Sprintf("最终复核前获取源节点 %s 围栏失败: %v", gapSrc, bsErr)
		_ = storage.SaveGapRecoveryJob(writeCtx, storeDB, job)
		return &job, bsErr
	}
	beforeTgtFence, btErr := probeNodeFence(gapTgt, gapSrc)
	if btErr != nil {
		job.Status, job.CurrentStateVerified, job.CompletedAt = model.GapJobPaused, false, nil
		job.Error = fmt.Sprintf("最终复核前获取目标节点 %s 围栏失败: %v", gapTgt, btErr)
		_ = storage.SaveGapRecoveryJob(writeCtx, storeDB, job)
		return &job, btErr
	}
	if srcEpochBefore != "" && beforeSrcFence.NodeEpoch != srcEpochBefore {
		job.Status, job.CurrentStateVerified, job.CompletedAt = model.GapJobPaused, false, nil
		job.Error = fmt.Sprintf("复核期间源节点 %s 实例代际发生变化，请重试核对", gapSrc)
		_ = storage.SaveGapRecoveryJob(writeCtx, storeDB, job)
		return &job, fmt.Errorf("%s", job.Error)
	}

	// Final verification sweep across all affected tables on this edge before resolving the gap
	for _, tbl := range job.Tables {
		reps, cErr := m.CompareEdge(ctx, edge.ID, tbl)
		allConsistent := cErr == nil && len(reps) > 0
		for _, r := range reps {
			if r == nil || !r.Consistent {
				allConsistent = false
				break
			}
		}
		if !allConsistent {
			// Remove tbl from CompletedTables so the next resume actually re-repairs it instead of livelocking in PAUSED!
			job.CompletedTables = slices.DeleteFunc(job.CompletedTables, func(t string) bool { return t == tbl })
			job.CurrentTable = tbl
			job.Status = model.GapJobPaused
			job.CurrentStateVerified = false
			if cErr != nil {
				job.Error = fmt.Sprintf("最终复核 edge %s table %s 失败: %v", edge.ID, tbl, cErr)
			} else {
				job.Error = fmt.Sprintf("最终复核 edge %s table %s 仍有差异，请续跑重试", edge.ID, tbl)
			}
			if saveErr := storage.SaveGapRecoveryJob(writeCtx, storeDB, job); saveErr != nil {
				return &job, saveErr
			}
			return &job, nil
		}
	}

	// Re-probe BOTH RecoveryFences after the final sweep and require exact stability (matching Tree verifyGapRecovery).
	afterSrcFence, asErr := probeNodeFence(gapSrc, gapTgt)
	afterTgtFence, atErr := probeNodeFence(gapTgt, gapSrc)
	if asErr != nil || atErr != nil || afterSrcFence != beforeSrcFence || afterTgtFence != beforeTgtFence {
		job.Status, job.CurrentStateVerified, job.CompletedAt = model.GapJobPaused, false, nil
		job.Error = fmt.Sprintf("最终复核期间链路 %s -> %s 位点或实例代际发生变化，请重试核对", gapSrc, gapTgt)
		if saveErr := storage.SaveGapRecoveryJob(writeCtx, storeDB, job); saveErr != nil {
			return &job, errors.Join(fmt.Errorf("%s", job.Error), saveErr)
		}
		return &job, fmt.Errorf("%s", job.Error)
	}
	job.SourceWatermark = afterSrcFence.OutboxSeq
	job.PeerConfirmedWatermark = afterSrcFence.ConfirmedPeerSeq
	job.SourceCapturePosition = afterSrcFence.CapturePosition

	// Guard against concurrent topology/rule publish mid-rebuild before resolving the history gap!
	if curCfg := m.Config(); curCfg == nil || curCfg.Version != cfg.Version {
		job.Status, job.CurrentStateVerified, job.CompletedAt = model.GapJobPaused, false, nil
		job.Error = fmt.Sprintf("集群配置版本已变更（v%d -> 当前配置），请重试重建任务以按最新规则复核", cfg.Version)
		if saveErr := storage.SaveGapRecoveryJob(writeCtx, storeDB, job); saveErr != nil {
			return &job, errors.Join(fmt.Errorf("%s", job.Error), saveErr)
		}
		return &job, fmt.Errorf("%s", job.Error)
	}

	// For OUTBOX_FORCE_PRUNED / OUTBOX_REPLAY_BLOCKED gaps, monotonically advance stale edge cursors
	// to the verified fence watermark so pre-repair retained/relayed outbox entries do not replay onto repaired state!
	if targetGap.Kind == model.GapKindOutboxForcePruned || targetGap.Kind == model.GapKindOutboxReplay {
		advSeq := max(targetGap.RemovedThroughSeq, afterSrcFence.OutboxSeq)
		if advSeq > 0 {
			ck := storage.EdgeCheckpointKey(edge.ID)
			rootGN, _ := cfg.Graph.GetNode(root.Engine.NodeID())
			advanceCursor := func(nid, dir string) {
				if a, ok := m.GetAgent(nid); ok && a != nil && a.Engine != nil {
					if cur, err := a.Engine.DB().GetCheckpoint(ctx, ck, dir); err == nil && advSeq > cur {
						_ = a.Engine.SetSyncCheckpoint(ctx, ck, dir, advSeq)
					}
					return
				}
				if gn, ok := cfg.Graph.GetNode(nid); ok && gn != nil {
					_ = root.Client.SetEdgeCheckpointGraph(ctx, cfg.Graph, gn, rootGN, edge.ID, dir, advSeq)
				}
			}
			srcPushes := (!reverse && edge.DialDirection != topology.DialTargetToSource) ||
				(reverse && edge.DialDirection == topology.DialTargetToSource)
			if srcPushes {
				advanceCursor(gapSrc, "push")
			} else {
				advanceCursor(gapTgt, "pull")
				advanceCursor(gapSrc, "pull_floor")
			}
		}
	}

	histComplete := false
	note := fmt.Sprintf("图拓扑重建任务 %s（边 %s）已核对当前状态一致，历史区间仍不完整", job.JobID[:8], edge.ID)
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
