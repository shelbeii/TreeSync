# TreeSync 定向节点同步（场景 A）与跨分支点对点直连通道（场景 B）详细设计与实现方案

> **文档编号**：TS-DOC-09  
> **目标版本**：v1.4.0（历史规划设计稿）  
> **状态**：**已由 [TS-DOC-18（GraphSync 自由多子图拓扑与边级数据同步架构设计）](./18-graph-topology-architecture-design.md) 架构演进超集替代（Superseded）**——原场景 A（定向节点集合）与场景 B（跨分支任意点对点直连）诉求已统一落地为 GraphSync `mode: "graph"` 的自由节点与 `SyncEdge` 边级契约（代码中仅保留事件级 `TargetNodes` 用于定向撤回/修复，未落地旧提案中的 `ScopeNodeList` / `peer_links`）。  
> **适用范围**：历史设计归档，现行实现请以 [TS-DOC-07](./07-implementation-guide.md) 与 [TS-DOC-18](./18-graph-topology-architecture-design.md) 为准。

---

## 1. 业务背景与问题定义

### 1.1 现状边界

在 TreeSync v1.3.4 中，数据同步模型基于两项强约束：

1. **规则作用域仅有两种**（`backend/internal/rules/rules.go`）：
   - `BROADCAST`（全树广播）：整张表同步到拓扑中的**全部节点**；
   - `SUBTREE_ROUTED`（按归属子树路由）：依赖业务表中的归属列 `owner_column`，每行数据路由至「归属节点 + 全部上级祖先（+ 可选下级后代）」，因此**集团根节点必然落库一份**，且无法脱离归属列按节点白名单筛选。
2. **网络通信仅沿树边展开**（`backend/internal/topology/topology.go`、`backend/internal/server/node_server.go`）：
   - 每个节点仅与父节点、直接子节点（及中间层宕机时的容灾旁路后代）建立同步连接；
   - `CheckAsymmetricNetworkPolicy` 默认阻断跨分支横向直连（如分公司 A ↔ 分公司 B、站点 A ↔ 站点 B），强制经共同祖先中继。

### 1.2 目标场景

| 场景 | 典型业务诉求 | 网络前提 | 期望效果 |
| --- | --- | --- | --- |
| **场景 A：规则级指定节点集合定向同步（复用树形中继）** | ① 某张配置/业务表只需在 `[集团, 郑州分公司]` 同步，三门峡不落库；<br>② 某张共享表只需在 `[三门峡分公司, 郑州分公司]` 同步，**集团业务库不建表、不落库**；<br>③ 某张本地表只在 `[三门峡分公司, 三门峡正式站]` 同步，完全不上传集团。 | 复用现有树形非对称网络（无需新增跨分支防火墙策略，跨分支时共同祖先在线中继）。 | 在规则中直接勾选目标节点；非目标节点不装触发器、不建表、不落库（必要时仅作为 `RELAY_ONLY` 纯透传中继）。 |
| **场景 B：拓扑外点对点直连通道（绕开上级直连同步）** | ① `三门峡分公司` 与 `郑州分公司` 之间网络可互通或**单向通**，希望两节点直接同步某张表，**不经过集团中继**（即使集团宕机或隔离仍可持续同步）；<br>② 两个同级站点或跨级特定节点有专线/内网单向通，希望按指定表走点对点直连。 | 指定两节点之间网络**双向互通**或**单向通**（只要任意一方能连另一方的 `27310` 数据面端口即可）。 | 显式声明点对点直连通道（`peer_links`）并指定拨号方；单向建连实现双向同步，支持“严格仅直连（不走树）”与“优先直连、断线自动回退树中继”两种策略。 |

---

## 2. 总体架构与核心设计原则

### 2.1 四大架构不变量（设计铁律）

1. **严格无环路（Loop-Freedom Invariant）**：
   - 树形拓扑天生无环；引入跨分支 `peer_links` 后物理拓扑变为**带环图**。
   - 本设计通过 **「规则级路由模式隔离 + 单跳直连禁止二次树泛洪 + `AppliedEvents` 幂等兜底」** 从机制上彻底消除环路风暴（详见 §4.3 证明）。
2. **数据面与控制面解耦、连接方向与数据方向解耦**：
   - 只要 `A -> B:27310` 单向 TCP 可达，由 `A` 作为拨号方（`dialer`）发起 `reverse_ws_tunnel` 或 `pull_push`，即可同时完成 `A -> B` 推送与 `B -> A` 拉取，实现**单向建连、双向同步**。
3. **非目标节点零业务侵入（`RELAY_ONLY`）**：
   - 不在规则 `target_nodes` 内的中间中继节点，**绝不**为该表安装触发器、**绝不**执行 `CREATE TABLE` / `ALTER TABLE`、**绝不**写入业务数据；仅在 `_sync_applied_events` 记 `RELAY_ONLY` 并将事件转发到 `_sync_outbox`。
4. **100% 向后兼容**：
   - 现有 `BROADCAST`、`SUBTREE_ROUTED` 配置、YAML 文件及 `_sync_*` 边车表结构**无需任何迁移**；不配置 `target_nodes` 与 `peer_links` 时行为与 v1.3.4 完全一致。

### 2.2 总体分层架构图

```mermaid
flowchart TB
    subgraph CFG["配置与控制面 (ClusterConfig + Console API)"]
        R1["SyncRule 扩展<br/>scope_type: BROADCAST / SUBTREE_ROUTED / NODE_LIST<br/>target_nodes / write_nodes / routing_mode"]
        P1["Topology 扩展<br/>peer_links: 显式点对点直连边<br/>(node_a, node_b, dialer, transport_mode, fallback_to_tree)"]
    end

    subgraph ROUTE["路由与防环决策层 (internal/rules + internal/topology)"]
        T1["目标节点集计算<br/>ComputeTargetScope + TargetScopeForSchema"]
        T2["网络策略判定<br/>CheckAsymmetricNetworkPolicy (优先命中 PeerLink)"]
        T3["混合路径路由判定<br/>树中继 ShouldRouteToNeighbor vs 单跳直连 ShouldRouteViaPeerLink"]
    end

    subgraph ENGINE["引擎与捕获隔离层 (internal/engine)"]
        E1["规则双视图分离<br/>ruleByTable(全网路由/中继) vs localCaptureRules(仅本机参与落库)"]
        E2["非目标中间节点<br/>RELAY_ONLY 透传 (DML + OpDDL 均不落库)"]
        E3["有界 GC 水位<br/>Tree Neighbors ∪ Active PeerLinks 最小确认游标"]
    end

    subgraph XPORT["调度与传输层 (internal/server + internal/transport)"]
        X1["SyncOnce 阶段 1~3: 树边同步与容灾旁路 (已有)"]
        X2["SyncOnce 阶段 4: PeerLink 直连扇出 (dialer 主动拨号)"]
        X3["对账 / 快照 / 工作台<br/>按交集作用域与 PeerLink 放行策略适配"]
    end

    CFG --> ROUTE --> ENGINE --> XPORT
```

---

## 3. 场景 A 详细设计：规则级指定节点集合定向同步（`NODE_LIST` / `target_nodes`）

### 3.1 数据模型变更（`backend/internal/rules/rules.go`）

#### 3.1.1 新增作用域与路由模式常量

```go
const (
	// ScopeBroadcast 全树所有节点同步
	ScopeBroadcast ScopeType = "BROADCAST"
	// ScopeSubtreeRouted 按行内 owner_column 路由至归属节点 + 祖先（+ 可选后代）
	ScopeSubtreeRouted ScopeType = "SUBTREE_ROUTED"
	// ScopeNodeList 表级/规则级定向同步：仅在 TargetNodes 指定的节点集合间同步
	ScopeNodeList ScopeType = "NODE_LIST"
)

// RoutingMode 控制事件在树边与自定义直连边（PeerLink）之间的传输策略
type RoutingMode string

const (
	// RoutingTreeDefault 默认走拓扑树中继（兼容场景 A 所有跨分支场景）
	RoutingTreeDefault RoutingMode = "tree_default"
	// RoutingPeerDirectOnly 仅走显式 PeerLink 单跳直连，绝不经过树形中继（场景 B 强隔离模式）
	RoutingPeerDirectOnly RoutingMode = "peer_direct_only"
	// RoutingPeerPreferFallback 优先走健康 PeerLink 直连，直连断线时自动回退树中继（场景 B 高可用模式）
	RoutingPeerPreferFallback RoutingMode = "peer_prefer_tree_fallback"
)
```

#### 3.1.2 `SyncRule` 新增字段

```go
type SyncRule struct {
	// ... 保留现有全部字段 ...

	// TargetNodes 指定参与本规则同步落库的节点 ID 白名单。
	// - 当 ScopeType == NODE_LIST 时必填（至少 2 个有效节点）；
	// - 当 ScopeType == SUBTREE_ROUTED 时可选：若非空，则与子树路由结果取交集，
	//   实现「既按行归属隔离，又额外限制仅在指定节点集合落库」（例如排除集团或其他分支）。
	TargetNodes []string `json:"target_nodes,omitempty" yaml:"target_nodes,omitempty"`

	// WriteNodes 可选：限制允许向其他节点传播变更的源节点白名单（空 = TargetNodes 内全部节点均可双向写入）。
	// 解决同级节点定向单向同步需求（例如同为 L1 的 branch-smx 单向同步至 branch-zz，
	// 此时基于层级高低的 UP_ONLY / DOWN_ONLY 无法表达方向，配 write_nodes: ["branch-smx"] 即可）。
	WriteNodes []string `json:"write_nodes,omitempty" yaml:"write_nodes,omitempty"`

	// RoutingMode 控制本规则的传输路径策略（默认 "tree_default"）。
	RoutingMode RoutingMode `json:"routing_mode,omitempty" yaml:"routing_mode,omitempty"`
}
```

#### 3.1.3 核心判定方法（`rules.go`）

1. **`AppliesToNode(nodeID string) bool`**（判断某节点是否需要对该表**落库、装触发器、执行 DDL**）：
   - `ScopeBroadcast`：始终返回 `true`；
   - `ScopeNodeList`：当且仅当 `nodeID ∈ TargetNodes` 返回 `true`；
   - `ScopeSubtreeRouted`：若 `len(TargetNodes) == 0` 返回 `true`；若 `len(TargetNodes) > 0` 则当且仅当 `nodeID ∈ TargetNodes` 返回 `true`。
2. **`ComputeTargetScope(topo, ownerNodeID) map[string]bool`**：
   - `ScopeNodeList`：遍历 `r.TargetNodes`，将在 `topo.Nodes` 中存在的节点全部加入 `scope`；
   - `ScopeSubtreeRouted`：先按原逻辑算出 `ownerNode + ancestors (+ descendants)`；若 `len(r.TargetNodes) > 0`，再与 `r.TargetNodes` **取交集**。
3. **`AllowDirection(topo, originNodeID, targetNodeID) bool`**：
   - 首先校验 `WriteNodes`：若 `len(r.WriteNodes) > 0` 且 `originNodeID ∉ r.WriteNodes`，则直接返回 `false`（非授权写入节点的本地修改不向外扩散）；
   - 其次执行现有 `BIDIRECTIONAL` / `UP_ONLY` / `DOWN_ONLY` 校验（注意：`ScopeNodeList` 跨分支同级互传默认采用 `BIDIRECTIONAL`，如需单向则配合 `WriteNodes`）。
4. **`TargetScopeForSchema(topo) map[string]bool`**（专用于 `OpDDL` 建表/加列广播）：
   - `ScopeBroadcast` 或 `len(r.TargetNodes) == 0`：返回全拓扑节点；
   - `ScopeNodeList` 或设置了 `TargetNodes` 白名单：仅返回 `r.TargetNodes` 中的有效节点！

### 3.2 路由示例与 `RELAY_ONLY` 透传机制

以当前实际拓扑为例：

```mermaid
flowchart TD
    G["group-hq (L0 集团)"]
    SMX["branch-smx (L1 三门峡分公司)"]
    ZZ["branch-zz (L1 郑州分公司)"]
    S1["station-smx-formal (L2 三门峡正式站)"]
    S2["station-smx-temp (L2 三门峡临时站)"]

    G --- SMX
    G --- ZZ
    SMX --- S1
    SMX --- S2

    style SMX fill:#ede9fe,stroke:#7c3aed,stroke-width:2px
    style ZZ fill:#ede9fe,stroke:#7c3aed,stroke-width:2px
    style G fill:#f8fafc,stroke:#94a3b8,stroke-dasharray: 5 5
```

- **例 1：规则配置 `scope_type: NODE_LIST`, `target_nodes: ["branch-smx", "branch-zz"]`**
  1. `branch-smx` 写入一行 → 触发器捕获 → `targetScope = {branch-smx, branch-zz}`。
  2. `ShouldRouteToNeighbor(topo, "branch-smx", "group-hq", ...)`：因为 `branch-zz` 不在 `Subtree(branch-smx)` 内，返回 `true` → 经反拨隧道发往 `group-hq`；同时对 `S1`/`S2` 判定交集为空，返回 `false`（**绝不发给站级**）。
  3. `group-hq` 收到事件：判定 `shouldApplyHere = targetScope["group-hq"] == false` → 走 **`RELAY_ONLY`**（不写集团业务表、不建表），仅在 `_sync_applied_events` 登记 `RELAY_ONLY` 并写入 `_sync_outbox`。
  4. `group-hq` 执行 `PullForPeer("branch-zz")`：`ShouldRouteToNeighbor` 发现 `branch-zz ∈ Subtree(branch-zz)` → 推送至 `branch-zz` 落库。
- **例 2：规则配置 `scope_type: NODE_LIST`, `target_nodes: ["branch-smx", "station-smx-formal"]`**
  1. `station-smx-formal` 写入 → 传给 `branch-smx` 落库。
  2. `branch-smx` 判定 `targetScope` 全部落在 `Subtree(branch-smx)` 内 → **不会转发给 `group-hq`，也不会转发给 `station-smx-temp`**！集团和兄弟站零流量、零落库。

### 3.3 引擎层必须修复的关键细节（规则双视图隔离）

检查现有 `backend/internal/engine/engine.go` 与 `whole_db.go`，发现以下 4 处必须联动改造，否则 `RELAY_ONLY` 节点会报错或误建表：

1. **双视图规则索引（`engine.go:HotReloadConfig` + `whole_db.go:expandRulesForLocalDB`）**：
   - **现状缺陷**：`e.ruleByTable` 既用于本机装触发器，又用于 `ApplyBatch` 中 `e.GetRule(evt.TableName)` 查规则。如果非目标节点跳过该规则，`ApplyBatch` 会误判为 `RULE_DISABLED` 而丢弃待中继事件！
   - **改造方案**：拆分两个映射：
     - `e.routingRuleByTable`（或 `e.GetRoutingRule(table)`）：保留全网所有已启用规则模板（含本机不在 `TargetNodes` 的规则），供 `ComputeEventTargetScope`、`ApplyBatch`、`applyDDLEvent` 计算 `targetScope` 与执行 `RELAY_ONLY`；
     - `e.localRuleByTable`（以及传入 `e.capture.Configure` 的 `concreteRules`、`ActiveSyncedTables`、`seedKnownSchemas`）：**仅保留 `rule.AppliesToNode(e.nodeID) == true` 的规则**。
   - **效果**：`group-hq` 不在 `target_nodes` 中时，本机不装触发器、不扫本地表结构、不因表不存在报错，但能丝滑中继该表的 DML 与 DDL！
2. **`OpDDL` 按目标节点集精准下发（`engine.go:685` & `whole_db.go:622`）**：
   - `ComputeEventTargetScope` 处理 `OpDDL` 时不再写死全拓扑，而是查找对应规则并调用 `rule.TargetScopeForSchema(cfg.Topology)`。
   - `applyDDLEvent` 中增加 `shouldApplyHere := targetScope[e.nodeID]`：若为 `false`，跳过 `ApplyRemoteTableSchema`，标记 `RELAY_ONLY` 并调用 `needsRelay` 继续转发给下游目标节点！
3. **规则热变更时的触发器清理与存量处理**：
   - 当管理员将节点 `X` 从 `target_nodes` 中移除后，`HotReloadConfig` 下推至 `X` 时，`X` 的 `capture.Configure` 会自动卸载该表触发器（已有卸载逻辑：对比旧触发器集合，删除不再激活的表触发器；不删除 `X` 库中已有历史业务数据，保证安全）。
   - 当管理员向 `target_nodes` 新增节点 `Y` 时，热推配置后 `Y` 自动装触发器，前端提示用户可一键执行「快照初始化」向 `Y` 补齐存量数据。
4. **冲突策略对同级节点的行为**：
   - `FIELD_MERGE` / `HLC_LWW` / `MANUAL_REVIEW` 在任意节点集合下均完全一致；
   - `HIGHER_LEVEL_WINS` / `LOWER_LEVEL_WINS` 在同级节点（如两个 L1 分公司）并发改同一字段时，按既有 HLC + `OriginNodeID` 确定性决胜（无需改动）。

---

## 4. 场景 B 详细设计：拓扑外点对点直连通道（`PeerLinks`）

### 4.1 核心概念：用「显式直连边 + 拨号方」适配互通与单向通

在真实企业网络中，任意两节点 `A` 和 `B` 之间只有 4 种物理网络关系：

| 物理连通性 | `PeerLink` 配置 | 建连与同步机制 | 端口要求 |
| --- | --- | --- | --- |
| **A、B 双向互通** | `dialer: "both"`（或指定一方） | 双方均可主动拉推，或由一方建 `reverse_ws_tunnel` | 两端（或被拨号端）放行 `27310/tcp` |
| **单向通：仅 A → B 可达** | `dialer: "A"`，`transport_mode: "reverse_ws_tunnel"` 或 `"parent_pull_push"` | **仅 A 主动连 B**；连接建立后双向收发事件（拉 B 的 Outbox + 推 A 的 Outbox / 全双工 WS） | **仅 B 放行 A 访问 `27310/tcp`**，A 无需任何入站端口 |
| **单向通：仅 B → A 可达** | `dialer: "B"`，`transport_mode: "reverse_ws_tunnel"` 或 `"parent_pull_push"` | **仅 B 主动连 A**；单向建连实现双向同步 | **仅 A 放行 B 访问 `27310/tcp`**，B 无需任何入站端口 |
| **经 SSH 跳板机可达** | `dialer: "A"`，`transport_mode: "ssh_bastion"` + `bastion: {...}` | 复用 `BastionDialer` 经跳板机连 B 的 `27310/tcp` | 仅需跳板机可达 |

> **关键设计亮点**：完全复用 TreeSync 现有的 `PeerClient`（HMAC-SHA256 双向鉴权 + GZIP）、`TunnelHub`（反向全双工 WebSocket 微批隧道）、`PeerCircuitBreaker`（熔断与 `HALF_OPEN` 单探针探活）以及 `_sync_checkpoints`（按 `peer_id` 隔离的 `pull`/`push`/`peer_pull_ack` 游标），**不引入任何新通信协议或新端口**！

### 4.2 数据模型变更（`backend/internal/topology/topology.go`）

```go
// PeerLink 声明拓扑树之外的显式点对点直连通道，支持跨分支横向直连或跨级快捷通道。
type PeerLink struct {
	ID             string        `json:"id" yaml:"id"`
	Name           string        `json:"name,omitempty" yaml:"name,omitempty"`
	NodeA          string        `json:"node_a" yaml:"node_a"`
	NodeB          string        `json:"node_b" yaml:"node_b"`
	// Dialer 指定由哪一端主动发起 TCP/HTTP/WS 建连（适配单向防火墙）：
	//   - 填 NodeA 的 ID：仅 NodeA 主动连 NodeB（NodeA 无需开放入站端口）
	//   - 填 NodeB 的 ID：仅 NodeB 主动连 NodeA（NodeB 无需开放入站端口）
	//   - 填 "both"：两端互通，均可发起连接
	Dialer         string        `json:"dialer" yaml:"dialer"`
	TransportMode  TransportMode `json:"transport_mode" yaml:"transport_mode"` // reverse_ws_tunnel / parent_pull_push / direct_push_pull / ssh_bastion
	Bastion        BastionConfig `json:"bastion,omitempty" yaml:"bastion,omitempty"`
	Enabled        bool          `json:"enabled" yaml:"enabled"`
	FallbackToTree bool          `json:"fallback_to_tree" yaml:"fallback_to_tree"` // 仅对 peer_prefer_tree_fallback 规则生效
	Description    string        `json:"description,omitempty" yaml:"description,omitempty"`
}

// Topology 结构体扩展：
type Topology struct {
	Version   int64            `json:"version" yaml:"version"`
	Nodes     map[string]*Node `json:"nodes" yaml:"nodes"`
	PeerLinks []*PeerLink      `json:"peer_links,omitempty" yaml:"peer_links,omitempty"`
}
```

#### 校验规则（`Topology.Recompute()` 中强校验）：
1. `NodeA != NodeB`，且 `NodeA`、`NodeB` 均必须存在于 `t.Nodes`；
2. `Dialer` 必须为 `NodeA`、`NodeB` 或 `"both"`（留空时若 `TransportMode == direct_push_pull` 默认 `"both"`，否则默认 `NodeA`）；
3. 同一无序节点对 `{NodeA, NodeB}` 不允许重复定义多条启用的 `PeerLink`；
4. 若某节点已存在直接树边（即 `NodeA` 是 `NodeB` 的直接父/子节点），禁止再重复建立冗余 `PeerLink`（直接走已有树边即可，避免双边竞争）；
5. 删除节点（`DeleteNode`）时：若该节点仍被某条 `PeerLink` 引用，提示先移除或级联清理对应 `PeerLink`。

#### 策略与邻居查询扩展（`topology.go`）：
- `FindPeerLink(a, b string) (*PeerLink, bool)`：按无序对查找启用的直连边。
- `DirectPeerLinksOf(nodeID string) []*PeerLink`：返回所有关联 `nodeID` 的启用直连边。
- `DirectPeersOf(nodeID string) []*Node`：返回所有通过启用 `PeerLink` 与 `nodeID` 直连的对端节点。
- **`CheckAsymmetricNetworkPolicy(fromID, toID string)` 更新**：
  - 在既有树形策略判定之前，**优先检查 `FindPeerLink(fromID, toID)`**：
    - 若存在启用 `PeerLink` 且 `link.Dialer == fromID || link.Dialer == "both"`：
      - 若 `link.TransportMode == TransportSSHBastion` → 返回 `{Allowed: true, RequireBastion: true, Reason: "explicit peer link via SSH bastion"}`；
      - 否则 → 返回 `{Allowed: true, RequireBastion: false, Reason: "explicit peer link direct reachability"}`。
  - 否则沿用原树形非对称网络策略，保证未显式放行的跨分支访问依然严格阻断！

### 4.3 混合图无环路由算法与严格证明（核心）

这是场景 B 最关键的工程设计。考虑下图中同时存在「树边」和「横向直连边 `link-smx-zz`」的闭环场景：

```mermaid
flowchart LR
    G["group-hq (L0)"]
    SMX["branch-smx (L1)"]
    ZZ["branch-zz (L1)"]

    G <==>|"树边 (反拨隧道)"| SMX
    G <==>|"树边 (反拨隧道)"| ZZ
    SMX -.->|"PeerLink (单向拨号: branch-smx → branch-zz:27310)<br/>单向建连·双向拉推/WS"| ZZ

    style SMX fill:#ede9fe,stroke:#7c3aed,stroke-width:2px
    style ZZ fill:#ede9fe,stroke:#7c3aed,stroke-width:2px
```

若不加约束，`SMX → ZZ` 发出的事件再被 `ZZ → G → SMX` 转发，就会形成环路。通过下面**两条确定性路由法则**彻底消灭环路：

#### 规则扩展事件元数据（`backend/internal/model/events.go`）

```go
type SyncEvent struct {
	// ... 保留现有全部字段 ...

	// DeliveryChannel 标识该事件由哪类通道送达（""/"tree" = 树通道, "peer_direct" = 点对点直连通道）。
	// 凡经 "peer_direct" 送达的事件严格禁止二次中继泛洪（单跳直达）。
	DeliveryChannel string `json:"delivery_channel,omitempty"`
}
```

#### 三种 `RoutingMode` 的精确路由表

设当前节点为 `C`，待发事件 `evt` 的源节点为 `O = evt.OriginNodeID`，接收来源为 `R = evt.ReceivedFrom`，目标落库集合为 `S = ComputeEventTargetScope(evt)`，候选发送邻居为 `P`：

| `rule.RoutingMode` | 树邻居 `P`（父/子/容灾旁路）能否转发？ | `PeerLink` 直连对端 `P` 能否发送？ | 收到方 `P` 落库后是否继续中继？ |
| --- | --- | --- | --- |
| **`tree_default`**（默认，场景 A） | 按现有 `ShouldRouteToNeighbor`（与今日 100% 相同） | **否**（`PeerLink` 不传输此规则事件） | 按树规则正常多跳中继 |
| **`peer_direct_only`**（场景 B 严格直连） | **否**（绝不走树，不经过集团！） | **当且仅当**：① `C == O`（仅源节点发起单跳，不二次转发）；② `P ∈ S`；③ `FindPeerLink(C, P)` 已启用 | **否**（收到时标记 `DeliveryChannel="peer_direct"`，单跳终结，绝不入中继 Outbox） |
| **`peer_prefer_tree_fallback`**（场景 B 混合高可用） | 对每个目标 `T ∈ S`：若 `C == O` 且存在健康直连 `PeerLink(C, T)`（熔断器未 `OPEN`），则把 `T` 从**树中继目标集 `S_tree`** 中剔除；其余未覆盖目标仍走树中继！ | **当且仅当**：① `C == O`；② `P ∈ S`；③ `FindPeerLink(C, P)` 已启用且允许发送（发送副本携带 `TargetNodes=[P], DeliveryChannel="peer_direct"`） | 经 `PeerLink` 收到的单跳副本**不中继**；经树收到的（仅在直连断线回退时）按 `S_tree` 正常树中继 |

#### 无环性与零丢数证明

1. **`peer_direct_only` 无环性**：事件只在源节点 `O` 沿启用的 `PeerLink(O, P)` 发送 1 跳（`C == O` 且 `DeliveryChannel == "peer_direct"`），接收方 `P` 永不中继，最大跳数严格等于 `1`，不可能成环。
2. **`peer_prefer_tree_fallback` 无环性**：
   - 直连通道发出的副本携带 `DeliveryChannel = "peer_direct"` 与 `TargetNodes = [P]`，`P` 收到后仅本地应用、不触发 `needsRelay`；
   - 树通道仍运行在原树形拓扑（无环子图）上，走 `ShouldRouteToNeighbor`；
   - 即使在“直连刚刚恢复/刚刚断开”的瞬间切换窗口内，某事件同时经直连和树到达 `P`，两份副本拥有**完全相同的确定性 `EventID`**（`(node_epoch, raw_id)`），第二份会被 `P` 的 `_sync_applied_events` 幂等跳过（`SkippedIdemp++`），实现 **Exactly-Once 无重复、无环路**！
3. **3 个及以上节点全直连（无树参与）时的网络拓扑约束**：
   - 若某规则配置 `target_nodes: [A, B, C]` 且 `routing_mode: peer_direct_only`，则 `A`、`B`、`C` 两两之间均应配置 `PeerLink`（构成全连接子图，例如 `A-B`, `B-C`, `A-C`，每条边只需单向通即可），控制面保存规则时自动校验并给出缺失直连边的清晰告警提示！
   - 若只连成星型（如 `A-B`、`A-C`，`B` 与 `C` 不通），则推荐使用 `routing_mode: tree_default`（若 `A` 是 `B/C` 共同祖先）或 `peer_prefer_tree_fallback`（直连能直达的直达，不通的经树中继）。

### 4.4 `NodeAgent.SyncOnce` 调度与单向拨号实现（`backend/internal/server/node_server.go`）

在 `SyncOnce` 现有的 3 个阶段（1. 父→子、2. 容灾旁路、3. 子→父）之后，增加 **阶段 4：显式 `PeerLink` 直连通道并行扇出**：

```go
// 4. Explicit PeerLink Direct Channels (Bounded Parallel Fan-Out; supports one-way dial!)
var peerWG sync.WaitGroup
for _, link := range topo.DirectPeerLinksOf(me.ID) {
    // 只有当前节点被指定为该通道的拨号方（或 both）时才主动发起连接！
    if link.Dialer != me.ID && link.Dialer != "both" {
        continue
    }
    peerID := link.OtherEnd(me.ID)
    peerNode, exists := topo.Get(peerID)
    if !exists || !peerNode.Online {
        a.cb.MarkForcedOffline(peerID, true)
        continue
    }
    if !a.cb.Allow(peerID) {
        continue
    }
    peerWG.Add(1)
    sem <- struct{}{}
    go func(l *topology.PeerLink, p *topology.Node) {
        defer peerWG.Done()
        defer func() { <-sem }()
        err := a.syncWithPeerLink(ctx, topo, l, p, me)
        a.recordPeerProbe(p.ID, err)
    }(link, peerNode)
}
peerWG.Wait()
```

其中 `syncWithPeerLink`：
- 若 `link.TransportMode == TransportReverseWSTunnel`：先执行 `a.syncWithPeer(ctx, topo, peer, me)`（cursor 双向 Pull + Push），成功后拨号 `a.Tunnel.DialChild(ctx, peer.ID, peer.Endpoint)` 建立全双工低延迟推送通道！
- 若 `link.TransportMode == TransportParentPullPush / TransportDirectPushPull / TransportSSHBastion`：直接执行 `a.syncWithPeer(ctx, topo, peer, me)`（`PeerClient.clientFor` 自动根据 `PeerLink` 放行策略与可选跳板机路由）。
- **单向通保证**：假设仅 `branch-smx` 能连 `branch-zz:27310`，配置 `dialer: "branch-smx"` 后：
  - `branch-zz` 在阶段 4 中跳过拨号，**绝不尝试反连 `branch-smx`**；
  - `branch-smx` 主动发起 `Pull(from branch-zz)` + `Push(to branch-zz)`，并在 `reverse_ws_tunnel` 模式下保持长连接，让 `branch-zz` 的本地写入通过反向 WS 帧亚秒级推回 `branch-smx`！

### 4.5 传输层与配置下发联动

1. **`PeerClient.clientFor`（`backend/internal/transport/client.go`）**：
   - 除了检查 `localNode.TransportMode == TransportSSHBastion`，额外检查 `topo.FindPeerLink(c.localNodeID, target.ID)`：若该 `PeerLink` 启用了 `TransportSSHBastion` 且配置了 `link.Bastion.Enabled`，则使用该 `PeerLink` 的跳板机拨号器。
2. **反向 WS 隧道回推过滤（`node_server.go` `onOutboxHook`）**：
   - 当本地产生新事件触发 WS 实时推流时，除了推送给树邻居，也按相同路由函数检查已建立 WS 隧道的 `PeerLink` 对端，将匹配的事件装入对应微批通道实时推送（单跳事件标记 `DeliveryChannel: "peer_direct"`）。
3. **跨节点 Outbox GC 安全水位（`backend/internal/engine/engine.go:1290-1320`）**：
   - `PruneSidecarSafe` 计算 `safeMaxOutboxSeq` 时，邻居集合由 `topo.NeighborsOf(e.nodeID)` 扩展为 **`topo.NeighborsOf(e.nodeID) ∪ topo.DirectPeersOf(e.nodeID)`**（去重），确保任何 `PeerLink` 对端断网期间，其尚未拉取/确认的 Outbox 事件绝不被 GC 误删！
   - 配套逻辑：即使某 `PeerLink` 只传单张表，`PullForPeer` 在跳过无关事件时依然递增 `LastSeqID`，因此在线直连对端的 `push` / `peer_pull_ack` 游标会持续推进，不会拖累其他表的 Outbox 回收。

---

## 5. 对账、整库初始化、工作台与控制面 API 适配

### 5.1 16 分桶 Merkle 对账与修复（`reconcile.go` + `node_server.go`）

- **现状局限**：`sharedAuditScopeNodeID(source, target)` 仅取较深节点的单一 ID，无法处理两个同级兄弟节点（如 `branch-smx` L1 与 `branch-zz` L1）之间的对账。
- **改造方案**：
  - 将 `AuditBucketsRequest` 扩展为支持可选字段 `PeerScopeNodeID string`（保留 `ScopeNodeID` 向后兼容）：
    - 当同时存在 `ScopeNodeID`（源节点）与 `PeerScopeNodeID`（目标节点）时，对每行数据计算 `scope := rule.ComputeTargetScope(topo, owner)`，仅纳入 **`scope[sourceID] && scope[targetID]`** 的共享可见行！
    - 这对原有父子对账数学等价（因为父子关系下子集即较深节点可见集），同时**天然支持任意两同级/跨分支节点之间的精准双向对账与 `MERGE_KEEP_SOURCE`/`MERGE_KEEP_TARGET` 零误删修复**！
  - `CompareNodes` / `RepairNodes` 前置校验：若 `!rule.AppliesToNode(source.ID) || !rule.AppliesToNode(target.ID)`，返回明确提示“该规则未包含所选节点，无需对账”。
  - 若从 `branch-smx` 控制台直接与 `branch-zz` 对账，因 `CheckAsymmetricNetworkPolicy` 已放行启用的 `PeerLink(branch-smx -> branch-zz)`，**分公司控制台可直接跨分支发起对账与修复**！

### 5.2 快照初始化与整库初始化（`whole_db_ops.go`）

- `PushWholeDatabaseToTarget` / `BootstrapTableSnapshot` 遍历规则时，自动跳过 `!rule.AppliesToNode(targetNode.ID)` 的表，绝不把定向表误灌入无关节点。
- 允许从 `target_nodes` 中任意可拨号至目标节点的源节点发起快照推送（包括沿 `PeerLink` 直接推送）。

### 5.3 控制面 REST API 变更（`backend/internal/console/console_api.go`）

| 端点 | 方法 | 变更类型 | 说明 |
| --- | --- | --- | --- |
| `/api/v1/topology/peer-links` | `GET` | **新增** | 查询所有自定义直连通道及实时连通探测状态（复用探活机制与熔断状态） |
| `/api/v1/topology/peer-links` | `POST` | **新增** | 创建点对点直连通道，自动校验节点存在性、拨号方合法性并热下推全网 |
| `/api/v1/topology/peer-links/{id}` | `PUT` | **新增** | 修改直连通道的拨号方、传输模式、跳板机、启停或回退策略并热下推 |
| `/api/v1/topology/peer-links/{id}` | `DELETE` | **新增** | 删除直连通道并热下推全网 |
| `/api/v1/topology/peer-links/{id}/probe` | `POST` | **新增** | 触发由 `dialer` 节点向对端发起的真实连通性探测（若控制面不在 `dialer` 上，经数据面代理 `dialer` 实测，验证**单向通是否真通**！） |
| `/api/v1/rules` | `POST` | **扩展** | 支持 `scope_type: "NODE_LIST"`、`target_nodes`、`write_nodes`、`routing_mode`；保存时执行拓扑路径可达性校验并返回 `warnings`（如 `peer_direct_only` 缺少某对 `PeerLink`） |
| `/api/v1/cluster/overview` | `GET` | **扩展** | `links` 数组中追加 `is_peer_link: true`、`peer_link_id`、`dialer_id` 边，用于在拓扑图渲染自定义直连通道 |
| `/api/v1/topology/network-matrix` | `GET` | **扩展** | 矩阵单元格展示已配置 `PeerLink` 的放行原因（如「直连通道 · 单向拨号」） |

> **特别设计——代理探测 `POST /api/v1/topology/peer-links/{id}/probe`**：
> 集团节点能连通 `branch-zz`，不代表 `branch-smx` 就能连通 `branch-zz`！因此新增数据面只读接口 `POST /api/v1/sync/peer-probe`（由控制面通知 `dialer` 节点在本机执行一次 2.5s `Health` 拨号测试并返回延迟与错误详情），让管理员在集团大屏上就能真实验证“三门峡到郑州单向通到底通没通”！

### 5.4 YAML 配置示例（100% 兼容现有 `node.yaml`）

```yaml
# 1. 节点拓扑中新增 peer_links（可选）
peer_links:
  - id: "link-smx-to-zz"
    name: "三门峡 → 郑州单向拨号直连"
    node_a: "branch-smx"
    node_b: "branch-zz"
    dialer: "branch-smx"                 # 仅三门峡主动连郑州:27310，郑州无需反连三门峡
    transport_mode: "reverse_ws_tunnel"  # 单向建连，全双工亚秒级双向同步
    enabled: true
    fallback_to_tree: false              # 严格不经过集团

# 2. 同步规则中配置场景 A 与场景 B
rules:
  # 场景 A 示例：仅在「集团 + 郑州」同步，三门峡不落库、不装触发器
  - id: "rule-zz-special"
    name: "郑州专属上报表"
    table_name: "biz_zz_report"
    enabled: true
    primary_key: "id"
    scope_type: "NODE_LIST"
    target_nodes: ["group-hq", "branch-zz"]
    routing_mode: "tree_default"
    direction: "BIDIRECTIONAL"
    conflict_strategy: "FIELD_MERGE"

  # 场景 A 跨分支示例：仅在「三门峡分公司 + 郑州分公司」同步，集团纯透传(RELAY_ONLY)不落库
  - id: "rule-branch-share-relay"
    name: "分公司间共享表（集团透传不落库）"
    table_name: "biz_branch_collab"
    enabled: true
    primary_key: "id"
    scope_type: "NODE_LIST"
    target_nodes: ["branch-smx", "branch-zz"]
    routing_mode: "tree_default"
    direction: "BIDIRECTIONAL"
    conflict_strategy: "FIELD_MERGE"

  # 场景 B 示例：三门峡单向直连郑州同步（不经过集团，即便集团宕机仍可双向同步）
  - id: "rule-smx-zz-direct"
    name: "三门峡 ↔ 郑州点对点直连表"
    table_name: "biz_inter_branch_direct"
    enabled: true
    primary_key: "id"
    scope_type: "NODE_LIST"
    target_nodes: ["branch-smx", "branch-zz"]
    write_nodes: []                      # 留空=双向均可写；填 ["branch-smx"] 则为三门峡单向同步给郑州
    routing_mode: "peer_direct_only"     # 严格单跳直连，彻底绕开集团
    conflict_strategy: "HLC_LWW"
```

---

## 6. Web 控制台前端交互设计（`frontend/src/`）

### 6.1 拓扑与监控大屏（`TopologyGraph.tsx` & `OverviewPage.tsx`）
- **图例与连线**：新增「自定义直连通道（青色实线/弧线 `#0d9488`）」图例，在同级或跨级节点之间绘制平滑贝塞尔弧线，标明拨号方向（如 `直连 (三门峡→郑州)`），连通为青色流动虚线、断开为灰色并提示不可达。
- **连通性策略矩阵**：放行单元格区分绿色「树默认直连」与青色「自定义直连通道」。

### 6.2 节点与网络配置页（`NodesPage.tsx`）
- 在「已接入节点清单」下方新增 **「点对点直连通道（Peer Links）」卡片**：
  - 展示每条直连边的两端节点、拨号方（标注“仅 A 需能连 B 的 27310 端口”）、传输方式、断线是否回退树中继、实时连通状态（通过代理探测）；
  - 操作按钮：**「实测连通」**（调用 `/peer-links/{id}/probe`，实时弹出延迟 ms 或防火墙错误诊断）、**「编辑」**、**「停用/启用」**、**「移除」**；
  - 新增/编辑抽屉提供直观向导，选择节点 A / 节点 B 后自动提示网络端口放行清单（例如：“只需在节点 B 放行来自节点 A 访问 27310/tcp 的入站规则”）。

### 6.3 同步规则管理页（`RulesPage.tsx`）
- 作用域下拉新增 **「指定节点集合（定向同步 `NODE_LIST`）」**；
- 选中 `NODE_LIST` 或展开「高级节点白名单」时，显示**树形层级节点勾选列表**（支持全选分支、单选任意节点），同时提供可选「授权写入源节点（留空即双向）」；
- 当选中节点间存在已配置的 `PeerLink` 或用户需要绕开上级时，展示 **路由模式单选**：
  - `默认沿拓扑树同步（非目标中间节点自动纯透传不落库）`
  - `仅走点对点直连通道（单跳直达，不经过上级节点）`
  - `优先点对点直连，断线时自动回退拓扑树中继`
- **实时路径预检条**：勾选完节点与路由模式后，前端即时计算并展示同步拓扑摘要（如：“参与落库 2 台；将经集团节点纯透传转发” 或 “缺少 `branch-smx ↔ branch-zz` 直连通道，点此去创建”）。

### 6.4 多节点数据工作台与对账页（`WorkbenchPage.tsx` & `ReconcilePage.tsx`）
- **工作台**：切换到 `NODE_LIST` 定向表时，节点筛选栏自动高亮并默认仅勾选 `target_nodes` 中的在线节点，非目标节点标灰「未参与此表同步」。
- **对账页**：选择定向表后，源/目标节点下拉自动限定或标注 `target_nodes`，支持同级节点互选并一键双向对账修复。

---

## 7. 分阶段实施路线与代码改动清单

为确保每阶段都可独立验收上线、零回归风险，建议分 **3 个独立阶段**实施：

### 阶段一：场景 A（规则级 `NODE_LIST` + `target_nodes` + `RELAY_ONLY` 全链路）
**预计工作量**：中（无传输层/防环复杂度，收益最高）

| 模块文件 | 核心改动 |
| --- | --- |
| `backend/internal/rules/rules.go` | 新增 `ScopeNodeList`、`TargetNodes`、`WriteNodes`、`RoutingMode`、`AppliesToNode`、`TargetScopeForSchema`；更新 `ComputeTargetScope`、`AllowDirection`、`Normalize` |
| `backend/internal/engine/engine.go` & `whole_db.go` | 拆分 `routingRuleByTable` 与 `localRuleByTable`；非目标节点不装触发器、不入 `ActiveSyncedTables`；`OpDDL` 按 `TargetScopeForSchema` 路由且支持 `RELAY_ONLY` |
| `backend/internal/reconcile/reconcile.go` & `server/node_server.go` | 支持双节点交集可见作用域（`ComputeSharedScopedBuckets`），允许同级目标节点互相对账修复；快照与整库初始化跳过非目标节点 |
| `backend/internal/console/console_api.go` | `UpsertRule` 校验 `NODE_LIST` 合法性（至少 2 个有效节点） |
| `frontend/src/api/client.ts` & `RulesPage.tsx` & `WorkbenchPage.tsx` & `ReconcilePage.tsx` | 规则编辑器新增节点多选、写入源节点限制、定向路径预检；工作台与对账页适配 `target_nodes` |

### 阶段二：场景 B 核心（`PeerLink` 单跳直连 + 单向拨号 + 代理探测 + GC 水位）
**预计工作量**：中高

| 模块文件 | 核心改动 |
| --- | --- |
| `backend/internal/topology/topology.go` | 新增 `PeerLink` 结构体与 `Topology.PeerLinks`、`FindPeerLink`、`DirectPeerLinksOf`、`DirectPeersOf`；更新 `Clone`/`Recompute`/`CheckAsymmetricNetworkPolicy` |
| `backend/internal/model/events.go` | `SyncEvent` 新增 `DeliveryChannel` 字段 |
| `backend/internal/rules/rules.go` & `engine/engine.go` & `engine/batch_engine.go` | 实现 `peer_direct_only` 单跳路由（仅 `C == O` 沿 `PeerLink` 发送，接收方 `DeliveryChannel == "peer_direct"` 严格不中继）；`PruneSidecarSafe` 纳入 `DirectPeersOf` 水位 |
| `backend/internal/transport/client.go` & `server/node_server.go` | `clientFor` 适配 `PeerLink` 跳板机；`SyncOnce` 新增阶段 4 `PeerLink` 并发扇出（仅 `dialer` 拨号）；`onOutboxHook` 实时 WS 推送支持直连对端；新增 `/api/v1/sync/peer-probe` 代理探测端点 |
| `backend/internal/server/config_loader.go` & `cluster/manager.go` & `console/console_api.go` | YAML 加载 `peer_links`；新增 `Add/Update/Delete/ProbePeerLink` 及 REST 接口；`Overview` 与 `NetworkMatrix` 输出 `PeerLink` 状态 |
| `frontend/src/components/TopologyGraph.tsx` & `NodesPage.tsx` & `RulesPage.tsx` | 拓扑图绘制自定义直连弧线；节点页新增「点对点直连通道」管理与代理实测；规则页开放 `peer_direct_only` 选择与缺失边校验 |

### 阶段三：场景 B 高级增强（`peer_prefer_tree_fallback` 混合回退 + 混沌压测）
**预计工作量**：中

| 模块文件 | 核心改动 |
| --- | --- |
| `backend/internal/engine/engine.go` & `server/node_server.go` | `PullForPeer` 注入活跃健康直连对端集合：健康直连覆盖的目标从树中继 `S_tree` 剔除，熔断 `OPEN` 且 `FallbackToTree=true` 时自动回退树中继；补充直连↔树无缝切换混沌测试 |

---

## 8. 自动化测试与验收矩阵（规划）

实现时须补齐以下单元、集群仿真与真机容器测试，纳入 `go test ./...` 与 Docker E2E 回归套件：

| 用例编号 | 类别 | 测试场景与核心断言 |
| --- | --- | --- |
| **REG-19** | 场景 A 单元测试 | `NODE_LIST: [group-hq, branch-west]`：仅两者装触发器与落库，`branch-east` 与所有站级零触发器、零数据、零事件流量 |
| **REG-20** | 场景 A 跨分支透传 | `NODE_LIST: [branch-east, branch-west]`（不含集团）：`branch-east` 写入经 `group-hq` 走 `RELAY_ONLY` 到达 `branch-west`；集团业务表无记录、不建表、`_sync_applied_events` 状态为 `RELAY_ONLY` |
| **REG-21** | 场景 A 局部父子隔离 | `NODE_LIST: [branch-east, station-e1]`：数据仅在两者双向同步，绝不上传至 `group-hq`，绝不泄露至 `station-e2` |
| **REG-22** | 场景 A 定向单向写入 | `NODE_LIST: [branch-east, branch-west]` + `write_nodes: ["branch-east"]`：`branch-east` 写入同步到 `branch-west`，`branch-west` 本地写入绝不反向覆盖 `branch-east` |
| **REG-23** | 场景 A `OpDDL` 定向隔离 | 在 `branch-east` 新增列并开启 `sync_ddl: true`：`branch-west` 自动加列，`group-hq` 走 `RELAY_ONLY` 透传且本机不建表/不加列 |
| **REG-24** | 场景 A 同级双向对账 | `CompareNodes` / `RepairNodes` 在 `branch-east` 与 `branch-west` 之间执行 `MERGE_KEEP_SOURCE`，准确检出并双向补齐差异且零误删 |
| **REG-25** | 场景 B 单向拨号直连 | 配置 `PeerLink(branch-east -> branch-west, dialer="branch-east", reverse_ws_tunnel)` + `peer_direct_only`：**停止 `group-hq`（集团完全宕机）**，验证 `branch-east` 与 `branch-west` 依然实现双向实时同步与冲突合并，且 `branch-west` 零反向拨号尝试 |
| **REG-26** | 场景 B 严格防环测试 | 在 `group-hq`、`branch-east`、`branch-west` 全部在线的三角闭环中高频双写 500 行，验证无环路放大、`_sync_outbox` 无循环增长、三方数据最终 100% 一致 |
| **REG-27** | 场景 B 直连断线回退树中继 | `routing_mode: peer_prefer_tree_fallback` + `fallback_to_tree: true`：阻断 `PeerLink` 端口后触发熔断，数据自动经 `group-hq` 树中继收敛；恢复 `PeerLink` 后自动切回直连，全程零丢数零重复 |
| **REG-28** | 场景 B Outbox GC 水位保护 | 断开 `PeerLink` 对端 `branch-west` 后写入数据并触发 `PruneSidecarSafe`，断言直连对端未确认的 Outbox 绝不被清理；对端恢复后完整补齐且随后 GC 正常回收 |
| **REG-29** | 控制面代理探测 API | `POST /api/v1/topology/peer-links/{id}/probe` 在对端端口被拦截时返回超时诊断，放行后返回 `reachable=true` 与真实延迟 |

---

## 9. 风险评估与注意事项

1. **网络配置误判风险**：用户可能误以为两台跨分支服务器互通，实际被机房防火墙拦截。因此阶段二必须同步交付 **代理连通探测（`/peer-links/{id}/probe`）**，由真正的 `dialer` 节点现网实测连通性。
2. **中继节点离线影响（仅场景 A 跨分支）**：使用场景 A 跨分支透传（如三门峡 ↔ 郑州经集团透传）时，若集团离线，两分公司暂存变更于本地 `_sync_outbox`，待集团恢复后自动断点续传；若业务要求“集团宕机也不能中断两分公司同步”，应启用场景 B（`PeerLink`）。
3. **规则变更后历史存量边界**：将节点移出 `target_nodes` 仅停止后续增量同步并卸载触发器，**不会自动清空该节点已有业务表数据**（避免误删生产数据）；如需清理须由 DBA 手动确认。
4. **文档同步要求**：未来开始分阶段落地实现时，须遵循仓库 `AGENTS.md` 约定，在每个阶段完成后同步更新 `docs/07-implementation-guide.md`、`docs/website/implementation.html`、`docs/04-operations-manual.md`、`docs/website/index.html` 及 `frontend/public/docs/` 静态副本。
