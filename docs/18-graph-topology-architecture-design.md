# TreeSync → GraphSync 自由多子图拓扑与边级数据同步架构设计文档

> **文档编号**：TS-DOC-18  
> **适用版本**：v1.4.5（GraphSync 双模演进）  
> **兼容性**：100% 向下兼容经典 N 级树形模式（`mode: "tree"`），支持单机/生产无缝一键无损转换至自由多子图模式（`mode: "graph"`）。

---

## 1. 演进背景与核心能力

传统树形模型强制每个非根节点绑定唯一 `parent_id` 与层级 `level`，难以直接表达**无中心双活主主（Active-Active）**、**一源多发异构脱敏（Fan-Out）**、**多业务库防冲突汇聚数仓（Fan-In）**、**多跳链式分发（A→B→C）**或**单画布并行运行多个互不相连的独立业务子图（类似 Neo4j 视图）**。

GraphSync 将核心抽象升级为 **有向多重图（Directed Multigraph）`G = (V, E)`**：

- **独立自由节点 `GraphNode`**：不再强制 `parent_id` 或层级 `level`，通过 `Priority` 权重支持对等冲突仲裁，通过 `NetworkZone` 支持跨网隔离区策略，通过 `GroupID` 与 `Position{X, Y}` 支持多子图视觉分组与坐标持久化。
- **边级契约 `SyncEdge`**：任意两节点之间可自由拖拽建立一条或多条并行同步边，每条边独立拥有：
  - **流向模式**：单向 (`A → B`) 或双向 (`A ⇄ B`)；
  - **网络建连方向 `DialDirection`**：与数据流向完全解耦（`source_to_target` / `target_to_source` / `mutual`），单向防火墙下可让目标端主动反拨拉取源端数据；
  - **独立传输与跳板机**：`reverse_ws_tunnel` / `direct_push_pull` / `parent_pull_push` / `ssh_bastion`（边级独立 `BastionConfig`）；
  - **4 种同步调度策略**：实时 WS 隧道 (`realtime_ws`)、周期轮询 (`interval_poll`)、内置纯 Go 5 段 Cron 定时批量 (`cron_batch`)、手动触发 (`manual_once`)；
  - **多跳级联中继 `RelayPolicy`**：`relay_all` / `local_only` / `relay_from_edges`；
  - **边级表规则与数据转换 `EdgeTableRule` + `RuleTemplate`**：复用规则模板 + 单边覆写、表改名（`TargetTable`）、联合主键改写（`TargetPrimaryKey`）、列裁剪/映射、行级过滤（退出条件自动合成 `REVOKE_DELETE`）、内置确定性脱敏与标记（`MASK_PHONE` / `MASK_IDCARD` / `MASK_EMAIL` / `SHA256` / `CONST_VALUE` / `SOURCE_NODE_TAG`）。
- **单画布多子图自治**：通过弱连通分量（WCC）自动聚簇展示多个独立子图，互不干扰；前端提供 Neo4j 风格的 React Flow（`@xyflow/react` + `elkjs`）深色液态玻璃 / 高对比度浅色白板双主题编排画布。

---

## 2. 理论安全保证与静态图校验器（`internal/rules/graph_validator.go`）

任意拓扑自由连线最核心的工程风险是**环路死循环（无限回声风暴）**、**脱敏数据反向污染源库**、**不收敛冲突振荡**和**多源汇聚自增主键踩踏**。GraphSync 通过**编译期静态阻断 + 运行期四重防环**彻底消除风险：

### 2.1 编译期 Tarjan SCC 静态校验（草稿保存/发布前强制拦截）
1. **结构校验**：拦截自环、悬空端点、非法 Cron 表达式、非法 `NetworkZone` 跨区连线。
2. **有损/改名边禁入环路**：对每张业务表构建有向传播子图并运行 **Tarjan 强连通分量（SCC）**，凡位于双向边或 ≥2 节点强连通环路中的边，**严格禁止**开启 `ColumnTransforms`（脱敏/转换）、`TargetTable` 改名、`TargetPrimaryKey` 主键改写或 `ColumnMapping` 列名改写（`IsMutatingOrLossy()`），防止变形/脱敏数据回流污染源库引发死循环；`IncludeColumns`/`ExcludeColumns` 与 `RowFilters` 在环路/双向边中按规则投影过滤运行（并在菱形多路径投影不一致时触发 `DIAMOND_DIVERGENT_PROJECTION` 警告）。
3. **跨表改名成环阻断**：检测 `T1 → T2 → ... → T1` 级联改名环并直接阻断。
4. **环路冲突策略收敛公理**：环路与双向边内仅允许满足全序收敛的策略（`HLC_LWW` / `NODE_PRIORITY_WINS` / `FIELD_MERGE` / `MANUAL_REVIEW`，以及兼容 Tree→Graph 转换的 `HIGHER_LEVEL_WINS` / `LOWER_LEVEL_WINS`），严禁 `SOURCE_WINS` / `TARGET_WINS`。
5. **菱形汇聚与 Fan-In 风险提示**：
   - 检测 `A → B → D` 与 `A → C → D` 菱形多路径；若两条路径对同一表施加了不同投影/脱敏，发出强警告。
   - 检测多源 Fan-In 写入同一目标表；凡未配置 `SOURCE_NODE_TAG` 并纳入目标联合主键（`HasSourceNodeTagPKProtection()`）均触发 `FAN_IN_PK_COLLISION_RISK` 预警（探测到源/目标自增主键时升级为高危主键冲突提示），并在 `GraphLintBar` 提供文本修复指引与画布点击定位。

### 2.2 运行期四重零风暴防环
1. **数据库层回放抑制**（`@treesync_applying` / `_sync_tx_marker` / `treesync.applying` / `_sync_session_guard`）；
2. **事务内 `event_id` 严格幂等去重**（无损直通边透传原 `EventID`，有损转换边派生确定性 `EventID` 保证 Fan-Out 隔离且重试幂等）；
3. **全链路 `Hops` + `OriginNodeID` + `SourceEdgeID` 守卫**（绝不回传发起节点、绝不折返已访问节点、绝不沿原边倒灌）；
4. **HLC + 节点权重确定性收敛**（支持新增 `NODE_PRIORITY_WINS` / `SOURCE_WINS` / `TARGET_WINS`）。

---

## 3. 核心架构与存储扩展

- **最小化边车扩展（零主键变动）**：
  - `_sync_checkpoints` 复用以 `peer_node_id = "edge:<edgeID>"` 作为独立边级游标（天然隔离并行边与不同步速边）；
  - `_sync_outbox` 新增 `source_edge_id` 与 `origin_priority`；`_sync_row_meta` 新增 `last_origin_priority`（Graph 字段于 SQLite v4 / MySQL v5 / PostgreSQL v4 引入，现最新自动迁移版本已演进至 SQLite v5 / MySQL v6 / PostgreSQL v5，同步至 `deploy/sql/init-sidecar-{mysql,postgres}.sql` 与 `frontend/public/sql/`）。
- **无损并集采集 + 边级按需投影（`internal/engine/graph_engine.go`）**：
  - 节点本地 CDC 仅针对**出边并集表**执行一次无损原始全列采集；
  - 发送或拉取特定边 `edgeID` 时，由 `ProjectEventForEdge` 实时执行 `RelayPolicy`、行过滤（退出合成 `REVOKE_DELETE` / 迁入升格 `INSERT`）、列裁剪/映射、脱敏转换与表改名；
  - 纯画布坐标与子图分组修改使用 `ComputeGraphSyncDigest` 校验，**零触发器重建抖动**。
- **边级调度与慢边隔离（`internal/server/edge_sync_scheduler.go`）**：
  - 按 `ShouldNodeDialEdge` 确定唯一主动拨号侧，支持双向全双工、反向 WS 隧道（`?edge_id=` 复用 `TunnelHub`）与 Cron 批调度；
  - Outbox 安全水位 GC 结合每条边的 `MaxLagRetentionHours` 隔离慢边/Cron 边，避免慢边无限阻塞快边磁盘回收。
- **边级 Merkle v2 一致性对账（`internal/server/edge_reconcile.go`）**：
  - 源端实时应用边级过滤、列裁剪、脱敏、改名和 `SOURCE_NODE_TAG` 后计算 16 分桶 SHA-256 v2 摘要；
  - 目标端在多源 Fan-In 场景自动按规则中 `SOURCE_NODE_TAG` 转换列（含经 `ColumnMapping` 映射后的目标列名，如示例 `_src_node`）`== sourceNodeID` 精准筛选本边切片再对账，实现**脱敏/裁剪/改名/多源汇聚边 100% 零误报对账与精准修复**。

---

## 4. 控制面 API 与多子图沙箱

- **18 个 `/api/v1/graph/*` 控制面端点**（复用既有三角色 RBAC：`viewer` 只读 GET、`operator`/`admin` 可编辑与发布）：
  - 状态与草稿：`GET /api/v1/graph/overview`、`GET /api/v1/graph/state`、`PUT /api/v1/graph/draft`、`DELETE /api/v1/graph/draft`、`POST /api/v1/graph/validate`、`POST /api/v1/graph/publish/preview`、`POST /api/v1/graph/publish`、`PUT /api/v1/graph/layout`、`POST /api/v1/graph/convert-from-tree`；
  - 节点与边运维：`GET /api/v1/graph/nodes/{nodeId}/tables`、`POST /api/v1/graph/edges/{edgeId}/{trigger,probe,compare,repair,bootstrap}`；
  - 规则模板：`GET/POST /api/v1/graph/templates`、`DELETE /api/v1/graph/templates/{id}`。
- **内置 9 节点 / 3 子图沙箱**：`treesync demo --port 8080` 默认启动 `--mode graph`（传入 `--mode tree` 可回退经典 6 节点树），单画布同时演示三级组织树、北京⇄深圳双活主主、华东/华南多源脱敏反拨汇聚数仓→夜间 Cron 归档冷库，且支持在 UI 动态新增节点实时拉起独立 SQLite/HTTP 实例并自由拖线验证；配合 `--data-dir` 重启时自动顺延配置版本，无缝保留已拖拽节点坐标与业务库状态。

## 5. 全面安全、可靠性与体验加固要点

- **数据面零信任鉴权与边隔离**：控制面特权接口强制先校验 `ControlPlaneNodeID`（空配置默认 fail-closed，严禁凭 `?edge_id=` 越权）；`Push`/`Pull` 强校验 `edge_id`、边启用态、单向流向、调用方身份与逐事件 `EdgeID`；接收端 `resolveApplyRule` 在显式 `edgeID` 下仅匹配该边入向规则，杜绝跨子图越权注入；全部控制面联邦调用统一经 `PeerClient` + `clientForGraph` 执行 `ZonePolicy` 与 SSH 跳板机复用。
- **静态校验、冲突收敛与引擎零丢数**：Tarjan SCC 静态校验完整覆盖 2 节点单向环（`A→B`+`B→A`）有损转换与不收敛策略、非中继截断边内嵌双节点互写子环（如 `A⇄B` 与 `RelayLocalOnly` 混合）、表改名流水线零误报及通配符特异性排序；`TARGET_WINS` 保护本地存量行且与 `MANUAL_REVIEW` 一并抑制未生效中继；纯接收节点原生支持入站 `OpDDL` 与 `MySQLBinlogCapture` 热增边预采样；`CompareEdge`/`RepairEdge` 统一采用 `reconcile.HashProjectedRowVersioned` 执行 CAS 并发保护与 `MERGE_*` 墓碑防复活；Graph 模式下边车 Outbox 强清理写入持久化 `OUTBOX_FORCE_PRUNED` 缺口；边停用或切换调度模式时 `ReconcileGraphTunnels` 即时拆链回收资源。
- **GraphSync Studio 与全控制台多页一致性**：监控态严格呈现已发布 `live` 拓扑（草稿仅提示入口，编排态拖拽绝不污染线上坐标）；支持反向并行边规范分离与标签错位、全功能共享表规则编辑器（含列映射/白名单/通配排除/DDL/一元判空过滤）、子图分组与跨区防火墙策略管理弹窗、全屏 `z-index`/`Esc` 守卫、深色液态玻璃 / 高对比度浅色白板切换与只读角色全站 RBAC 隔离；节点、规则、多节点数据台（含节点详情深链直达改名表）、一致性对账、冲突仲裁与同步流水页面均原生适配 GraphSync 模式，且所有旧 Tree 专属拓扑/规则/快照/整库初始化/对账写入端点均返回规范 HTTP 400（节点启停 `toggle` 与通用运维端点保持双模兼容）。
