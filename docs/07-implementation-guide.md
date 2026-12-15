# TreeSync 实现原理与技术细节文档（Living Implementation Guide）

> **文档编号**：TS-DOC-07  
> **当前同步版本**：v1.4.5<br>
> **文档性质**：**活文档（Living Document）** —— 本文档随代码演进持续同步更新。每次新增核心特性、修改核心算法、调整表结构/协议或增减技术依赖时，必须同步更新对应章节及文末《演进变更同步日志》。

---

## 1. 总体定位与设计哲学

TreeSync 是一款面向 **“集团 → 分公司 → 站级 → 任意 N 级子级”** 多级独立数据库架构的轻量级分布式双向同步引擎。整体工程设计围绕 4 条核心原则展开：

1. **零外部中间件与零 CGO**：不依赖 Kafka / ZooKeeper / etcd / Redis，也不依赖本地 C 动态库（`CGO_ENABLED=0`），编译为单个静态二进制（约 20MB，常驻内存 < 30MB），在边缘站级服务器上开箱即用。
2. **数据面与控制面分离、连接方向与数据方向解耦**：各节点运行独立的 Data Plane 代理进行点对点增量推拉与反向隧道；管理控制台采用纯 API 后端 + 独立 React 前端静态部署，不侵入业务应用代码。
3. **事务级零丢失与严格幂等**：通过“本地捕获与清理单事务”、“远端应用+幂等+RowMeta+中继 Outbox 四合一单事务”、“瞬时故障拒推游标”和“安全水位 GC”保证极端断电/断网场景数据绝不丢失。
4. **开放封闭的插件体系**：数据库驱动、采集器（CDC）、传输通道、冲突仲裁器、事件拦截器均通过 Go 接口与注册表解耦，支持平滑扩展国产库与自定义协议。

---

## 2. 技术栈与核心依赖选型

### 2.1 后端技术栈（Go 1.27.5，纯 Go 零 CGO）

| 依赖 / 技术 | 版本 | 用途与选型原因 |
| --- | --- | --- |
| **Go 标准库 (`net/http`, `database/sql`, `compress/gzip`, `crypto/hmac`)** | Go 1.27.5 | 零框架开销实现 HTTP/2 复用、路由分发（Go 1.22+ 增强 `ServeMux`）、HMAC-SHA256 鉴权、GZIP `sync.Pool` 压缩池化与 `context` 级联取消 |
| **`github.com/go-sql-driver/mysql`** | v1.9.2 | MySQL 5.6 ~ 9.x / Percona / MariaDB 10.2+/11.x 驱动，支持连接池与参数化批处理 |
| **`github.com/go-mysql-org/go-mysql`** | v1.17.0 | 原生 MySQL / MariaDB ROW 格式 Binlog 流协议解析（零触发器 CDC 模式，含 MySQL 8.0.20+ `TransactionPayloadEvent` 压缩事务与 `UseDecimal` 精确小数解析） |
| **`github.com/pingcap/tidb/pkg/parser`** | 随 `go.mod` 固定 | 解析 Binlog 中的 MySQL DDL，按日志顺序更新历史列定义。复用已有间接依赖的版本。 |
| **`github.com/jackc/pgx/v5`** | v5.13.0 | 高性能 PostgreSQL 10 ~ 17+ 原生驱动（通过 `stdlib` 接入 `database/sql`），支持事务级 GUC 与 `ON CONFLICT` |
| **`modernc.org/sqlite`** | v1.36.0 | **纯 Go 编译的 SQLite 3.x（零 CGO）**，支撑 10 秒 6 节点沙箱演练与本地进程内全量集成测试，免去交叉编译 C 工具链烦恼 |
| **`github.com/gorilla/websocket`** | v1.5.4-0.20240701034025-d67f41855da4 | 实现集团向分公司反拨的**全双工反向 WebSocket 隧道**（`reverse_ws_tunnel`），内置 Ping/Pong 心跳、微批字节/条数双阈值分帧与解耦消费协程 |
| **`golang.org/x/crypto`** | v0.60.0 | 内置原生 RFC 4254 SSH 客户端与跳板机服务端（`ssh`，支持 `known_hosts`/`host_key_fingerprint` 与 `--allow-targets` 白名单），以及控制面账号密码加盐哈希（`bcrypt`） |
| **`golang.org/x/sys`** | v0.50.0 | 复用原锁定版本读取本地边车文件系统的可用空间，支持 Windows、Linux、macOS 和 FreeBSD |
| **`gopkg.in/yaml.v3`** | v3.0.1 | 节点 YAML 配置文件解析与 `${ENV_VAR}` 环境变量展开 |
| **`github.com/google/uuid`** | v1.6.0 | 节点实例纪元 `node_epoch`、冲突 ID、死信 ID 及修复/DDL 事件 ID 生成 |

### 2.2 前端与交付技术栈

| 依赖 / 技术 | 版本 | 用途说明 |
| --- | --- | --- |
| **React 19 + TypeScript 5.8 + Vite 6** | React 19.1 / TS 5.8 / Vite 6.3 | 独立部署的 Dark Liquid Glass 深色液态玻璃 Web 管理控制台（含分屏视差登录页、首次强制改密页、用户与权限管理页、拓扑大屏、规则管理、实时演练台、冲突 Diff 仲裁、Merkle 对账、事件与死信观测），通过运行时 `config.js` 或同源反向代理对接纯 API 控制面 |
| **`lucide-react`** | v0.511 | 轻量矢量图标库 |
| **Docker Compose（双 E2E 矩阵）** | Alpine 3.22 + 7 数据库官方镜像 | 自动化端到端验证：7 数据库多版本矩阵（MySQL 5.6/5.7/8.0/8.4/9.x + MariaDB 11.4 + PG 17）与 3 隔离 Linux 子网真 MySQL 8.4 + SSH 跳板机混沌测试 |

---

## 3. 系统分层架构与源码模块全景

```mermaid
flowchart TB
    subgraph UI["控制面与观测层"]
        FE["独立前端 (React 19 + Vite, frontend/)"]
        API["Control Plane REST API & /metrics /readyz (internal/console)"]
    end

    subgraph AGENT["调度、容灾与高可用层 (internal/server)"]
        SCHED["NodeAgent 按邻居调度（默认 16 并发、全双工 Pull/Push）"]
        CB["PeerCircuitBreaker (HALF_OPEN 单探针 + 非阻塞探活 + 跳板机降级/半分区三角旁路)"]
        HA["LeaseGuard (DB 租约 Active-Standby + Fencing Term)"]
        BG["后台守护协程 (5 表分批 GC / 自动模式发现 / Merkle 巡检自愈)"]
    end

    subgraph NET["安全传输与穿透层 (internal/transport)"]
        AUTH["HMAC-SHA256 防重放鉴权 + 32MB GZIP sync.Pool"]
        T1["HTTP/2 Client (瞬态 502/503/504 重试 + 2.5s Health 上限)"]
        T2["TunnelHub (反向 WS 全双工 + 200条/10ms 微批聚合)"]
        T3["BastionDialer (原生 SSH 隧道 + ctx/3s Keepalive 熔断)"]
    end

    subgraph CORE["复制引擎与算法核心 (internal/engine, rules, hlc, conflict, reconcile)"]
        ENG["NodeEngine (捕获/批应用/8分片并发/外键分层/O(log N)二分隔离/OpDDL屏障)"]
        RUL["SyncRule (通配符展开/列裁剪/行过滤/树路由定理/归属迁移)"]
        HLC["HLC 混合逻辑时钟 + 5 种确定性 ConflictResolver (含 CRDT FIELD_MERGE)"]
        REC["16 分桶 SHA-256 Merkle 对账 + 跨库小数尾零归一化"]
    end

    subgraph DATA["多库采集与存储适配层 (internal/cdc, internal/storage)"]
        CDC["CapturePlugin (TriggerOutbox / MySQL ROW Binlog / WatermarkPoll)"]
        STG["DBAdapter + BatchCapableAdapter + ExtendedPruneAdapter + SchemaIntrospectAdapter"]
        DBS["MySQL 5.6~9.x / MariaDB 10.2+/11.x / PostgreSQL 10~17+ / SQLite 3.x"]
    end

    FE --> API --> AGENT
    AGENT <--> NET
    AGENT --> CORE --> DATA --> DBS
```

### 核心代码包职责索引

| 包路径 | 核心文件 | 职责说明 |
| --- | --- | --- |
| `backend/cmd/treesync` | `main.go`、`binlog_handoff.go` | CLI 入口，包括 `serve`、`demo`、`init-db`、`bastion`、`version` 和 MySQL 受控换源 `binlog-handoff` |
| `backend/internal/topology` | `topology.go` | N 级树建模、物化路径计算、节点业务编码 `BizCodes` O(1) 索引、祖先/后代查询、非对称防火墙策略校验、容灾旁路目标计算 |
| `backend/internal/rules` | `rules.go` | 表/列/行同步规则、通配符 `*`/`biz_*` 与黑名单匹配、3 模式零侵入归属（`AUTO_ORIGIN`/`LOOKUP`/`COLUMN`）、O(1) 零分配树形路由（`ShouldRouteEventToNeighbor`/`NodeInEventScope`/`IsNodeInRawScope`）、跨分支归属迁移计算 |
| `backend/internal/hlc` | `hlc.go` | 混合逻辑时钟（PhysicalMS + Logical + NodeID）实现与字典序可比编码 |
| `backend/internal/conflict` | `conflict.go` | 并发冲突检测、5 种确定性冲突策略、边车 `RowMeta.OwnerNodeID` 与 `$treesync_deleted` 删除墓碑哨兵管理及插件注册表 |
| `backend/internal/cdc` | `capture.go`、`mysql_binlog.go`、`binlog_stream.go`、`binlog_schema.go`、`binlog_handoff_commit.go` | 触发器采集、MySQL/MariaDB ROW Binlog、源身份校验与续流、受控换源的协调与回执、水位轮询 |
| MySQL 租约授权与接管 | `storage/mysql_ha_source.go`、`storage/mysql_ha_handoff.go` | 核验租约来源，共享授权发布、任期围栏和接管检查点校验 |
| `backend/internal/storage` | `adapter.go`, `auth_store.go`, `batch.go`, `gc.go`, `page_query.go`, `audit_query*.go`, `owner_lookup.go`, `resilience.go`, `schema_introspect.go`, `mysql*.go`, `postgres*.go`, `sqlite*.go` | 数据库方言适配、版本探测、控制面账号/会话边车存储（`_sync_users` / `_sync_sessions` 原子默认管理员初始化、最后管理员防删与会话吊销）、Multi-Row 批事务（含单主键 `DELETE IN(...)` 批删、2MB 字节上限、PK 升序防死锁、`SeqID` 回填）、`BatchRowLookupAdapter` 批量查行、`SnapshotBatchAdapter` 批量检查快照缺失主键、`_sync_row_meta.owner_node_id` 自动迁移、维度表批量查表 `OwnerLookupAdapter`、5 表分块防锁表 GC、大表主键游标分页、冲突/死信/流水服务端分页、中立表结构内省与跨库 DDL 翻译、动态驱动注册表 |
| `backend/internal/engine` | `engine.go`, `batch_engine.go`, `outbox_ring.go`, `ownership.go`, `whole_db.go`, `interceptor.go` | 复制核心状态机：单事务捕获（可线性化并发合并）、四合一批应用与中继、4096 槽位正交行锁与节点级并发分片信号量、8192 槽位内存热点 `outboxRing`、3 模式零侵入归属与双代轮转维度查表缓存（逐键精准失效 + 短负缓存）、在线边车归属调拨 `AssignRowOwner`、8 分片并行、外键分层回放、二分毒丸隔离、独立 `schemaDiscoverMu` 表结构发现与 `OpDDL` 屏障、O(1) `/health` 应用计数缓存与业务拦截器链 |
| `backend/internal/transport` | `auth.go`, `client.go`, `audit_rows.go`, `tunnel.go`, `bastion.go`, `bastion_server.go` | HMAC-SHA256 鉴权、GZIP 池化与炸弹限流、HTTP 瞬态重试、对账明细分帧、反向 WS 微批隧道、SSH 跳板机拨号与服务端、自定义拨号器注册表 |
| `backend/internal/server` | `node_server.go`、`sidecar_monitor.go`、`audit_rows.go`、`audit_compare.go`、`audit_details.go`、`peer_sync_scheduler.go`、`circuit_breaker.go`、`lease.go`、`config_loader.go` | `NodeAgent` 生命周期、按邻居调度全双工同步、容量和未确认积压采样、熔断与容灾旁路、Active-Standby 租约、整库初始化、对账磁盘匹配与分页明细 |
| `backend/internal/reconcile` | `reconcile.go` | O(1) 内存流式 16 分桶 256 位模加多重集合 Merkle 对账（Phase 1 零行哈希驻留）、分页作用域快照、跨库小数尾零归一化 |
| `backend/internal/console` & `cluster` | `console_api.go`, `auth_api.go`, `users_api.go`, `audit_reports.go`, `manager.go` | 控制面 REST API、边车库账号登录与会话鉴权、三角色 RBAC 与用户管理、临时对账报告生命周期、`/healthz`、`/readyz`、`/metrics` 指标暴露、多节点联邦管理与 6 节点沙箱集群 |
| 规则发布预览与初始化界面 | `cluster/rule_preview.go`、`engine/rule_preview.go`、`BootstrapDialog.tsx`、`RulePublishReview.tsx`、`utils/navigation.ts` | 草稿表覆盖预览、配置版本校验、共用初始化窗口、节点与表上下文跳转 |
| 同步可靠性 | `engine/scope_transition.go`、`engine/event_key.go`、`storage/repair_guard.go`、`storage/repair_configs.go`、`storage/audit_snapshot.go`、`storage/outbox_gc.go`、`server/repair_job.go`、`server/repair_plan_store.go`、`cluster/gap_verification.go` | 配置激活与存量迁移、历史键消歧、事务内条件修复、持久分页计划、快照审计、删除证据与断点复核 |

---

## 4. 核心实现原理与技术细节

### 4.1 通用 N 级树拓扑与零回环路由定理

- **物化路径建模（Materialized Path）**：`topology.Topology.Recompute()` 从根节点 BFS 计算每个节点的深度 `Level` 与路径 `Path`（例如 `/group-hq/branch-east/station-e1`），同时检测环路与多根非法拓扑。判断祖先/后代关系只需前缀匹配，天然支持任意深度扩展，代码无任何层级硬编码。
- **数据作用域与零侵入 3 模式归属托管（`internal/engine/ownership.go`）**：
  - `BROADCAST`：目标集合 `TargetScope` 为全树所有节点。
  - `SUBTREE_ROUTED`：彻底告别向业务表新增同步专用列，目标集合为归属节点 `Owner` + 全部祖先链路（可选 `cascade_to_descendants` 覆盖后代），提供 3 种由 TreeSync 统一管理的归属识别模式（`EffectiveOwnerMode()` 向下兼容旧规则）：
    1. **`AUTO_ORIGIN`（边车自动归属 · 默认推荐，100% 零侵入）**：在三库边车表 `_sync_row_meta` 新增索引列 `owner_node_id`（通过自动迁移幂等补齐，MySQL 5.6 自动适配 `table_name(95), owner_node_id(95)` 767B 索引限制）。本地 `INSERT` 自动绑定创建节点，上级 `UPDATE`/`DELETE` 严格沿袭边车 `owner_node_id` 仅回推原归属子树，彻底隔离兄弟分支；对账（`ComputeScopedBucketsWithResolver`）与快照灌数（`FetchScopedSnapshotPageWithResolver` + `SnapshotPage.RowOwners`）全链路透传边车归属；支持控制面 `POST /api/v1/ownership/assign` 在线调拨归属（零改业务表，原子发出旧子树 `REVOKE_DELETE` + 新子树 `REPAIR_UPSERT`）。
    2. **`LOOKUP`（维度表动态查表路由 · 解决万级高基数外键）**：配置 `owner_lookup { table, key_column, value_column, cache_ttl_sec }`（如 `wt_plan.site_id → tnl_site.id → dept_id`），批量捕获与对账均通过 `storage.OwnerLookupAdapter`（400 键分块 + 列类型强绑 + **25K×2 双代轮转 TTL 缓存**，热键命中自动晋升消除 5 万阈值全清抖动，叠加 5 秒短负缓存防未命中孤儿键穿透）合并查表；维度表变更通过 `InvalidateOwnerLookupRow` 精准逐键失效；未命中/为 `NULL` 时自动安全兜底为边车 `owner_node_id`（有子节点的祖先开启 `cascade_to_descendants` 时拒绝兜底防兄弟分支泄露）。
    3. **`COLUMN`（业务表直连列路由）**：直接读取业务表已有组织/节点列，按 `rule.OwnerMapping`（单表覆写）→ `Topology.ResolveNodeByBizCode`（节点级 `BizCodes` 一次绑定全库复用）→ 原始节点 ID 顺序解析。
- **O(1) 零分配逐跳零回环路由定理（`rules.ShouldRouteEventToNeighbor`）**：
  - 利用树中 `rawScope` 的**上闭性定理**与物化路径前缀匹配（`IsAncestor` / `IsInSubtree`），在 O(1) 时间、**0 堆分配**下直接判定任意邻居 `M`（含直连边与容灾旁路边）是否需要接收事件，彻底消除高频 `PullForPeer`、`needsRelay`、`onOutboxHook` 与 Merkle 扫描中的 `targetScope` Map 分配与后代遍历排序；同时执行 `M != OriginNodeID`、`M != ReceivedFrom` 及 `Hops` 环路与 TTL 守卫。
  - **跨分支归属迁移**：当某行 `UPDATE` 导致 `oldOwner != newOwner` 时，计算 `oldScope` 与 `newScope` 的集合差：对仅在 `oldScope \ newScope` 的节点自动发送带显式 `TargetNodes` 的 `REVOKE_DELETE` 撤回，对 `newScope` 节点发送 `UPSERT` 补齐。
  - **行过滤退出撤回**：若 `UPDATE` 前匹配 `RowFilters` 而更新后不再匹配，同样生成 `REVOKE_DELETE` 清理下游不再可见的副本。

### 4.2 数据变更捕获（CDC）与三重防循环机制

#### 1）三种可插拔采集模式
- **`trigger_outbox`（默认，全库通用）**：为每张启用的业务表自动生成 `AFTER INSERT / UPDATE / DELETE` 触发器，在业务写入的**同一数据库事务内**将前后镜像 JSON 写入 `_sync_raw_capture`：
  - MySQL 5.7.8+ / MariaDB 10.2.3+ 使用原生 `JSON_OBJECT(...)`；MySQL 5.6 自动降级为类型感知的安全 `CONCAT(...)`（对字符串做反斜杠/双引号/换行转义，数字列裸拼）；
  - PostgreSQL 使用原生 `row_to_json(NEW)::text` / `row_to_json(OLD)::text` 触发器函数；
  - SQLite 使用内置 `json_object(...)`。
- **`mysql_binlog`（零触发器，MySQL 5.6~9.x & MariaDB 10.2+/11.x）**：
  - 基于 `go-mysql` 伪装从库拉取 ROW 格式 Binlog 流，按 `BEGIN / MariadbGTIDEvent` → `RowsEvent` → `XIDEvent / COMMIT` 组装事务级 `RawChange`；
  - 自动适配 MySQL 8.4 移除 `SHOW MASTER STATUS` 后的 `SHOW BINARY LOG STATUS`；
  - `sync.Cond` 控制默认 10,000 行的缓冲水位。`_sync_config_store(binlog_checkpoint)` 保存源身份、文件、偏移和对应的历史列顺序，供同源重启续流。
- **`watermark_poll`**：按更新时间戳列轮询采集，供禁止任何触发器与 Binlog 权限的受限库兜底。持久化待确认行镜像和已确认游标。

#### 2）三重防回环（Echo Loop Prevention）
1. **第一重（数据库会话/事务层抑制）**：
   - MySQL 触发器：回放事务内先执行 `SET @treesync_applying = 1`，触发器首行检查 `IF COALESCE(@treesync_applying, 0) = 1 THEN LEAVE ...`，事务结束必清 `0`；
   - MySQL/MariaDB Binlog：回放事务内更新 `_sync_tx_marker`（32 条带槽位之一），`binlogTxProcessor` 只要在同一事务中观测到对 `_sync_tx_marker` 的写操作，即丢弃该事务内全部业务 `RowsEvent`；
   - PostgreSQL：回放事务内执行 `SELECT set_config('treesync.applying', '1', true)`（**事务级本地 GUC**，事务提交或回滚时 PG 内核自动清除，连接池复用零状态泄漏）；
   - SQLite：受单连接互斥锁保护的 `_sync_session_guard(applying=1)` 标志位。
2. **第二重（事务内幂等去重）**：事件回放与写入 `_sync_applied_events(event_id PRIMARY KEY)` 在同一 ACID 事务中执行，重复到达的事件直接跳过。
3. **第三重（树路由来源抑制）**：`ReceivedFrom` 与 `Hops` 链记录事件来源，绝不沿来路折返。

### 4.3 高并发零丢失核心流水线

```mermaid
sequenceDiagram
    participant Biz as 业务写入 / 上游节点
    participant Eng as NodeEngine (captureMu / applyBatchFast)
    participant DB as 本地数据库 (MySQL / PG / SQLite)

    Note over Eng,DB: 本地捕获单事务（零丢失、零重复）
    Biz->>DB: 业务 DML (触发器写入 _sync_raw_capture)
    Eng->>DB: Poll raw_capture (确定性 ID = cap-nodeID-nodeEpoch-rawID)
    Eng->>DB: CommitLocalCaptureBatchTx [单事务: 更新RowMeta + 写Outbox + 登记ORIGIN幂等 + 删除raw_capture]

    Note over Eng,DB: 远端批应用与中继（四合一单事务 + 8分片 + 外键分层）
    Biz->>Eng: Push / Pull 批次 Events (<= 500 条)
    Eng->>DB: BatchCheckApplied (单次 IN 批量预检)
    Eng->>Eng: OpDDL 屏障切分 → 外键 DAG 分层 (父先插/子先删) → 按 FNV-32a(table,pk) 分 8 片
    par 8 个并发分片 (32 槽位条带化 _sync_tx_marker 无热点锁)
        Eng->>DB: BatchGetRowMeta (按表单次 IN 预读; 无冲突 0 次 GetRowByPK)
        Eng->>DB: ApplyRemoteBatchTx [单事务: Multi-Row UPSERT/DELETE + 幂等表 + RowMeta + 中继Outbox]
    end
    alt 发生瞬时 DB 错误 (死锁/锁超时/断连)
        Eng-->>Biz: 回滚事务 & 直接报错（绝不入 DLQ，拒绝推进游标）
    else 发生确定性业务/约束毒丸错误
        Eng->>Eng: O(log N) 二分分裂提交健康子批，仅单条毒丸持久化至 _sync_dlq
    end
```

关键工程细节：
- **跨重建库防撞幂等 ID**：每个数据库实例首次启动在 `_sync_config_store` 持久化唯一 `node_epoch`；`trigger_outbox` 事件 ID 生成为 `cap-<nodeID>-<nodeEpoch>-<rawID>`，确保**同库崩溃重扫 ID 完全一致（严格幂等）**，且**节点删库重建后生成新 `node_epoch`（永不与历史已应用事件撞键）**。
- **4096 槽位正交行锁、节点级并发限流与锁外后置钩子**：`applyKeyLocks` 扩容至 4096 槽位并采用独立种子 + Murmur3 32 位雪崩混合哈希，与 `shardKeyHash % 8` 完全正交，根除旧 256 槽位 1/8 同余碰撞；`applyDMLParallelShards` 受节点级 `applyShardSem`（按 `DBMaxOpenConns×60%` 自动限流）约束，多节点并发推洪下始终为采集/拉取/租约/健康检查留出连接池余量；WS 中继钩子、自动冲突入库、查表缓存失效与待仲裁关闭全部移至 `unlockKeys()` 之后执行；`ResolveManualConflict` 改为先加行锁再重读 `PENDING` 状态防并发双裁决；`DiscoverAndSyncLocalSchema` / `HealPendingCaptureTablesIfDue` 改用独立 `schemaDiscoverMu`，彻底不再阻塞 30s 周期内的本地采集与拉推。
- **可线性化 `CaptureLocalChanges` 合并与热点内存 `outboxRing`**：`CaptureLocalChanges` 通过 `captureReqGen`/`captureDoneGen` 实现严格可线性化并发合并，将多邻居并发拉取触发的重复轮询折叠为 1~2 次查询且零漏读；三库批量写 `_sync_outbox` 精准回填 `SeqID`（SQLite `RowsAffected` 守卫、PG `RETURNING event_id, seq_id`、MySQL `LastInsertId + @@auto_increment_increment`）并在提交后写入 8,192 槽位 `outboxRing`，`PullForPeer` 在无并发写重叠且序列连续时直接从内存 O(1) 命中（遇到空洞/外部直写自动无损回落数据库）。
- **按模式条件化 `_sync_tx_marker` 与防 InnoDB/PG 死锁全序写**：MySQL 仅在 `mysql_binlog` 模式写入 32 槽位 `_sync_tx_marker` 且下沉至 `tx.Commit()` 前微秒级持锁（`trigger_outbox` 零开销）；MySQL/PG 批事务统一按 `_sync_applied_events → _sync_row_meta（按 (table, pk) 升序）→ _sync_outbox` 固定锁序，业务 Multi-Row UPSERT 与单主键批删 `DELETE ... WHERE pk IN (...)` 均按数据库 B-Tree 数值/字典序升序排序去重并受 2MB 单语句字节上限保护，同时移除 `_sync_raw_capture` 冗余二级索引。
- **批量查行 `BatchGetRowsByPK`、精简 `ColStamps` 与 O(1) 健康计数**：三库实现 `BatchRowLookupAdapter`，`FIELD_MERGE` 与并发冲突路径单条 `WHERE pk IN (...)` 批量预取业务行消除 N+1；非 `FIELD_MERGE` 行级策略跳过宽表 `ColStamps` JSON 序列化（仅保留墓碑哨兵，切换至 `FIELD_MERGE` 时自动兜底 `LastHLC`）削减 ~95% 元数据写放大；`RuntimeStats` 的 `AppliedCount` 改用 60s TTL + 实时原子增量缓存、`pendingConflicts` 原子守卫跳过空队列 `ListConflicts` 扫描。
- **全双工 Pull/Push 游标合并 + WS 压缩与 `SetOnAckBatch` 消双发**：`syncWithPeer` 将 Pull/Push 游标读取提升至循环外并合并连续空窗口写回，`RecordPeerPullAck` 缓存热命中省去冗余读库；GZIP 切换至 `BestSpeed` 并池化解压缓冲、JSON 规范化跳过未变标量写回；`TunnelHub` 开启 RFC 7692 帧压缩并引入带会话代际 `connGen` 的 `SetOnAckBatch` 精确追踪已确认 `SeqID`，双向消除 `reverse_ws_tunnel` 模式下周期 HTTP 重复发包（断线重连自动作废保证零丢失）。

### 4.4 混合逻辑时钟（HLC）与 5 种确定性冲突仲裁

- **HLC 算法（`internal/hlc`）**：按 `(PhysicalMS, Logical, NodeID)` 排序。本地版本高于已知行版本，物理时钟回拨时由逻辑计数推进。批量采集、快照和远端应用在提交事务内推进 `_sync_config_store` 的 `hlc_commit_floor`。启动及新租约任期先恢复上界。旧边车首次启动时从现有行版本和 Outbox 最大 HLC 回填。
- **冲突检测**：每行在 `_sync_row_meta` 记录 `last_hlc` 和列级时间戳 `col_stamps_json`。当远端事件携带的 `BaseHLC < localMeta.LastHLC`（双方未见到对方最新写入即并行编辑同一行），判定为并发冲突并交由对应表的 `ConflictResolver`：
  1. `HLC_LWW`：全序 HLC 较大者整行胜出（满足交换律与结合律，乱序到达必然收敛）；
  2. `HIGHER_LEVEL_WINS`：拓扑 `Level` 更小（层级更高，如集团 L0 > 分公司 L1 > 站级 L2）胜出，同级按 HLC 决胜；
  3. `LOWER_LEVEL_WINS`：拓扑 `Level` 更大（现场/站级优先）胜出；
  4. `FIELD_MERGE`：**列级 LWW-Element-Map CRDT 无损合并** —— 逐列比对 `ColStamps[col]`，保留每一列 HLC 更大的值（例如集团改 `status`、站级改 `notes` 并发执行，双方字段均被无损保留）；
  5. `MANUAL_REVIEW`：同一事务内领取事件幂等记录、创建待仲裁项并写入所需中继。管理员裁决与业务行、行版本和 Outbox 一同提交，并关闭同一事件的历史重复项。

### 4.5 整库同步、外键拓扑保序与异构安全 DDL 引擎

1. **中立逻辑类型模型与同构保真（`SchemaIntrospectAdapter` / `SchemaModifyAdapter` / `SourceAwareSchemaDDLAdapter`）**：
   - 将 MySQL（`information_schema`）、PostgreSQL（`information_schema` + `pg_index` + `pg_constraint` + `pg_description`）、SQLite（`PRAGMA table_info / foreign_key_list / index_list`）的物理结构统一抽象为包含 11 种 `LogicalType`、`SourceDriver`、单列/复合主键、外键依赖与索引（含 MySQL `SUB_PART` 前缀长度、`INDEX_TYPE` 及函数索引容错）的 `TableSchema`，并在列查询与 DDL 生成中自动识别/过滤 `VIRTUAL/STORED GENERATED` 生成列；
   - 当源与目标同属 MySQL/MariaDB 时，通过白名单词法校验 `sanitizeMySQLNativeType` 无损保留 `TINYTEXT/TEXT/MEDIUMTEXT/LONGTEXT`、`UNSIGNED`、`DATETIME/TIMESTAMP/TIME(0-6)`、`ON UPDATE CURRENT_TIMESTAMP`、`BINARY/VARBINARY`、`ENUM/SET` 等原生类型（MySQL 5.6 仍自动降级 `JSON→LONGTEXT` 与 767B 索引限长），并对缺前缀的 `TEXT/BLOB` 二级索引自动补安全前缀长度防 `Error 1170`；
   - 默认值清洗器 `NormalizeSafeDefault` 仅保留跨库可移植标量默认值（含 `CURRENT_TIMESTAMP(0-6)`），自动剔除方言专属表达式（如 PG `nextval(...)`），并在 `ALTER TABLE ADD COLUMN` 新增非空列时自动补齐安全零值（MySQL `TEXT/JSON/BLOB` 列禁默认值则安全回退可空）。
2. **通配符展开与优先级**：`HotReloadConfig` 将显式表规则优先注册，再对 `"*"` / `"biz_*"` 通配符扫描 `ListTables()`，过滤 `_sync_*`、`sqlite_*` 与 `exclude_tables`，自动探测单列或复合主键；**无主键表安全跳过并登记 `skipped_no_pk_tables`**。
3. **`OpDDL` 有序屏障、安全扩宽与全场景触发器自愈**：
   - `DiscoverAndSyncLocalSchema` 对比实时结构与 `knownSchemas` 快照：发现新表发射 `OpDDL(CREATE_TABLE)`，发现新增列发射 `OpDDL(ADD_COLUMNS)`，发现严格无损扩宽（`IsSafeColumnWidening`，如 `VARCHAR` 变长、`INT→BIGINT`、`TEXT→LONGTEXT`、`DECIMAL` 增位宽、`NOT NULL→NULL`）发射 `OpDDL(MODIFY_COLUMNS)`；并统一在释放 `schemaDiscoverMu` 后再触发 `fireOutboxHook`；
   - **本地触发器全场景自愈（含关闭 `SyncDDL`）**：无论本地发生 `ADD/DROP/MODIFY/RENAME COLUMN` 或主键变化，均刷新 `knownSchemas`、失效缓存并重建本地触发器（消除 MySQL/SQLite 删列后的 `Error 1054`）；通过 `TriggerCoverageInspector.ListManagedTriggerTables`（O(1) 单条元数据查询）检测 `DROP TABLE` 后快速重建或外部误删触发器的表并自动重装；`schema-watch-loop` 通过 `NeedsLocalSchemaWatch()` 对所有 `trigger_outbox` 节点开启本地触发器巡检自愈；
   - 接收端 `applyBatchFast` 将 `OpDDL` 作为**有序屏障**切分批次：先提交前置 DML → `applyDDLEvent`、`ApplyRemoteTableSchemaDetailed`、`ApplyRemoteAddedColumns` 与 `ApplyRemoteModifiedColumns` 统一通过 `schemaDiscoverMu` 与后台扫描串行互斥，消除双通道并发执行同表 DDL 引发的 `Duplicate column name` 竞态及半途误发现广播；`ADD_COLUMNS` / `CREATE_TABLE` 通过 `IsDuplicateColumnError`（MySQL 1060 / PG 42701 / SQLite）与 `IsTableAlreadyExistsError` 二次复核幂等放行，`MODIFY_COLUMNS` 基于目标实时列二次验证 `IsSafeColumnWidening` 防止并发乱序缩窄（SQLite 与旧版节点安全跳过不报错），`RetryDLQ` 使用 `applyDDLEventNoQuarantine` 避免失败重试克隆重复死信 → 再应用同批后续 DML；
   - **安全铁律**：`DiffTableSchema` 显式区分安全增量/扩宽与破坏性变更，**绝不自动执行 `DROP TABLE`、`DROP COLUMN`、改主键、缩窄类型或 `NULL → NOT NULL`**。
4. **无特权外键分层回放（`applyDMLSegment`）**：
   - 利用 Kahn 算法（`SortTablesByFKDeps` / `ComputeFKLevels`）对业务表计算外键深度层级（遇到外键环路按字典序安全破环）；
   - 当批内存在跨表外键依赖时，**UPSERT 按 `level 0 → maxLevel`（父先于子）执行，DELETE 按 `maxLevel → 0`（子先于父）执行**，同层级内保持多连接分片并行；无跨表外键时走零额外开销的 8 分片直通路径。

### 4.6 非对称网络穿透、多节点容灾与 Active-Standby 高可用

- **安全、密钥轮换、mTLS 身份校验与限流**：所有数据面请求强制携带 `X-TreeSync-Node`、`X-TreeSync-Timestamp`（防重放窗口）、`X-TreeSync-Signature`（HMAC-SHA256）；支持 `previous_cluster_secret` 双密钥常量时间并行验证（`VerifyRequestWithSecrets`）实现跨节点零停机滚动轮换；mTLS 下支持可选 `tls.verify_peer_identity: true`（`VerifyPeerCertIdentity`），强制将已校验客户端证书的 CN / DNS SAN / URI SAN 与 `X-TreeSync-Node` 绑定防节点身份冒充；HTTP 解压强制受 `ReadMaybeGzipLimited`（默认 32MB）保护防 GZIP Bomb OOM；WS 单帧限流 16MB，且 `TunnelHub` 在队列满丢事件后自动置 `pausedUntilSync` 暂停后续 WS 推流直至 HTTP 游标追平后 `ResumePush`，彻底杜绝外键/后 DDL 乱序误入 DLQ。
- **逐邻居熔断与节点级并发上限**。`PeerCircuitBreaker.Allow()` 在健康和退避等待状态读取快速路径，指数退避使用 `[0.80, 1.00] × backoff` 抖动。鉴权、配置和请求取消错误不计入网络故障。按配置版本清理已移除节点的熔断记录。调度与停机规则见 4.31。
- **全场景多节点容灾矩阵与跳板机加固**：
  - **分公司宕机**：集团检测后自动穿透直连开启 `allow_direct_failover` 的下属站级接管同步，分公司恢复后自动切回并幂等追平；
  - **4 级以上连环宕机**：对 `cb.OpenPeers()` 中所有离线非直接后代执行后台 `HALF_OPEN` 探活，确保 L1+L2 同时宕机后 L2 先恢复时秒级重新纳管；
  - **SSH 跳板机宕机与高吞吐加固**：`BastionDialer` 全链路 `ctx`+3s Keepalive 超时防挂死，并引入 5s `lastAliveAt` Keepalive 节流消除高 TPS 下每次拨号多余 SSH RTT；`ServeSSHBastionWithOptions` 追踪活跃转发隧道并在收到停机信号时给予 3s 优雅排空；分公司存活但通过 `Health` 上报父节点在 `unreachable_peers` 时，集团自动无缝降级为直连 `ParentPullPush`，跳板机恢复自动切回；
  - **局部半分区（分公司↔站点断线）**：分公司通过 `PullResponse` 上报不可达下级，集团精准按边开启直连旁路并注入 `SetActiveBypassTargets`，自动形成 **分公司 ↔ 集团 ↔ 站点双向三角中继**。
- **边车重建与过期游标自动自愈（`node_epoch` + `CursorReset`）**：
  - `PullResponse` 透传远端实例 `node_epoch`、`max_outbox_seq` 与 `cursor_reset` 标志；当远端数据库/边车库曾被清空重建导致 `_sync_outbox.seq_id` 从 `1` 重新自增时，双层自愈机制自动生效：
    1. **服务端游标越界自愈（`PullForPeer`）**：若 `after_seq > 0 && max_outbox_seq > 0 && after_seq > max_outbox_seq`（仅在 Outbox 重置或旧备份回滚时出现，严格排除正常 GC 清空空表），自动将有效游标回拨至 `0` 并置 `cursor_reset=true` 返回真实 `last_seq_id`，同时 `handlePull` 仅在 `after_seq <= max_outbox_seq` 时登记 `peer_pull_ack`（并在 `cursor_reset=true` 时主动清除被污染的旧水位 `ResetPeerPullAck`）；
    2. **客户端代际变更检测（`syncWithPeer`）**：拉取端通过 `_sync_config_store(peer_epoch:<peerID>)` 持久化远端 `node_epoch`（内存缓存零热路径开销）；若发现远端 `node_epoch` 变化，即使新 `max_outbox_seq` 已超过旧游标，也会先将本地 `pull` 游标归零再持久化新 `epoch` 并立刻从 `0` 重拉（依赖 `_sync_applied_events` 幂等跳过已应用事件），彻底消除容灾旁路直连或隧道回退拉取时因历史过期游标导致的静默漏同步。
- **节点三态健康模型与快速失败控制面（`internal/cluster` / `internal/console` / `internal/server`）**：
  - 统一区分 **`online`（在线运行）**、**`paused`（手动暂停，`configured_online=false`）** 与 **`unreachable`（网络不可达，`configured_online=true` 但健康探活失败并附带 `probe_error`）** 三态；`GET /api/v1/cluster/overview` 与 `GET /api/v1/topology/nodes` 共享带 3s TTL 的实时探活缓存（`ListNodesWithStatus`），消除配置开关与实时连通态展示割裂；
  - `PropagateConfigDown` 改为 16 并发受限扇出并在释放 `Manager.mu` 锁后执行，`ReverseWSTunnel` 先执行 `syncWithPeer` 成功后再拨号 WS 隧道（避免丢包端口叠加 8s 握手超时），`TriggerFullSyncReport` 在单次调用内记录失败远端并跳过重复拨号；
  - `POST /api/v1/topology/nodes/{id}/toggle` 返回真实探测结果（含 `reachable`/`status`/`probe_error`/`propagate_errors`），恢复不可达节点时直接快速返回不误报成功；新增 `POST /api/v1/topology/nodes/{id}/probe` 支持单节点即时探测并在连通后自动下发最新配置与触发同步。
- **主键索引友好分页与生产大表工作台（`internal/storage/page_query.go` / `server` / `console` / `WorkbenchPage`）**：
  - `MySQLAdapter` / `PostgresAdapter` / `SQLiteAdapter` 的 `QueryRows` 与 `QueryTablePage` 全部改用原生主键列排序（`ORDER BY pk ASC`）与单列/复合主键元组游标（`WHERE (c1, c2) > (?, ?)`）并按列 `LogicalType` 强类型转换参数，彻底消除 `ORDER BY CAST(pk AS CHAR)` 触发的全表扫描与 `Using filesort`（同步惠及工作台浏览、全量快照与 Merkle 对账）；
  - 数据面 `/api/v1/sync/table/rows` 与控制面 `/api/v1/workbench/{nodeId}/tables/{table}/rows` 统一支持 `limit`（默认 50、上限 200）、`after_pk` 游标分页、`pk` O(log N) 主键精查、`q` 服务端转义关键字检索（含 5s 防慢查询超时熔断）、`max_cell_len` 512 字符预览截断及 `has_more` / `next_after_pk` / `total_approx`（O(1) 估算，绝不执行 `COUNT(*)`）；
  - 新增单行全量读取接口 `GET /api/v1/workbench/{nodeId}/tables/{table}/rows/{pk}`（及 `?pk=...&full=1`），前端查看 JSON 或编辑含长文本截断行时自动拉取完整原值，避免截断预览覆盖真实库数据。
- **冲突/死信/流水服务端分页、轻量化列表投影与全站大规模渲染治理（`internal/storage/audit_query*.go` / `cluster` / `console` / `frontend`）**：
  - SQLite / MySQL / PostgreSQL 统一实现可选接口 `AuditQueryAdapter`（`QueryConflictsPaged` / `QueryDLQPaged` / `QueryEventsPaged` / `GetEventByID`），基于时间/状态联合索引与转义 `LIKE`/`ILIKE` 执行服务端过滤与 `LIMIT/OFFSET` 分页（含 5s 搜索熔断）；列表查询支持 `include_payload=0` 轻量投影（在 SQL 层直接跳过 `payload_json`、`before_json`、`after_json` 大字段反序列化），点击详情时按需调用 `GET /api/v1/dlq/{nodeId}/{dlqId}` 与 `GET /api/v1/events/{nodeId}/{eventId}` 拉取完整 JSON；
  - 控制面多节点联邦查询在指定单节点 `node_id` 时走零扇出直达 SQL 无限翻页，在汇总全网 `ALL` 模式时按 16 并发扇出各节点精准求和 `total`/`pending_total` 并在 1,000 条联邦窗口内全局归并排序切片（完全兼容不传 `page`/`page_size` 的旧调用方）；同时为 `ClusterConflictItem`/`ClusterEventItem` 补齐显式 `UnmarshalJSON`，消除嵌入结构方法晋升导致反序列化丢失外层 `node_id`/`observed_on` 的隐患；
  - 前端提取通用 `<Pagination />` 组件覆盖全部高基数视图：**冲突仲裁中心**服务端分页 + 已结案卡片默认折叠，**同步流水与异常队列**双区块各自独立服务端分页与按需载荷，**一致性对账**单表差异行与整库表清单均支持筛选/搜索/分页，**同步规则**清单与表纳管面板支持搜索/过滤/限高滚动，**节点清单**支持状态过滤与分页，**拓扑大屏** $N\times N$ 连通性矩阵在超过 12 节点时默认折叠并支持发起方搜索与分页。
  - **配置发布一致性、`CONFIG_STALE` / `CONFIG_CONFLICT` 守卫与跨版本规则收紧保护（`model` / `engine` / `transport` / `server` / `cluster` / `console` / `RulesPage`）**：
    - `NodeEngine.HotReloadConfig` 改为**先持久化 `_sync_config_store`（fail-closed）→ 再安装采集规则 → 最后切换内存路由与规则**并记录生效时间 `config_activated_at` 与规范化摘要 `model.ComputeConfigDigest`；同版本同摘要幂等跳过（零触发器抖动），**同版本不同摘要返回 HTTP `409 CONFIG_CONFLICT`（`ConfigConflictError`，豁免熔断器）**；
    - `ApplyBatch` 在写入任何 `RULE_DISABLED` 幂等记录或推进游标前强制校验 `evt.ConfigVersion <= localCfg.Version`，版本落后时返回 `*model.ConfigStaleError`（HTTP `409 Conflict` + `X-TreeSync-Error: CONFIG_STALE`，WS 隧道拒发 `ack`）；`transport.IsAuthOrConfigError` 豁免 `CONFIG_STALE`/`CONFIG_CONFLICT` 防误熔断，`syncWithPeer` 捕获后代 `CONFIG_STALE` 时自动补推最新 `ClusterConfig` 并立即重试；
    - **离线规则收紧跨版本积压重算（`reEvaluateEventUnderActiveRule`）**：在 `PullForPeer` 与 `ApplyBatch`/`applyShard` 中，对 `evt.ConfigVersion < cfg.Version` 的跨版本积压事件按当前生效规则重新校验 `MatchesRow` 行过滤与 `SUBTREE_ROUTED` 归属映射：被过滤或禁用表积压记为 `SCOPE_FILTERED` 绝不回放；归属迁移或广播收紧为子树路由时自动向新归属分支送达更新并向退出作用域的旧分支合成确定性 `OpRevokeDelete`（`scope-revoke-v<ver>-<eventID>`）清理离线前旧副本；
    - `Manager.UpsertRuleWithReport` / `DeleteRuleWithReport` / `PropagateConfigWithReport` 返回并持久化（`_sync_config_store(last_config_publish)`）含 `config_digest` 与逐节点 `activated_at`、`persisted_version`、状态的 `ConfigPublishResult`，提供 `GET /api/v1/topology/config/publish-status` 与前端一键重推。
  - **对账修复真实执行计数、显式复核状态与确定性幂等 `repair_id`（`server` / `console` / `ReconcilePage`）**：
    - `deliverRepairEvents` 返回真实 `*model.PushResponse`（含 `KeptLocal` 计数），`RepairNodesWithID` 与 `RepairWholeDatabaseBetweenWithID` 分别统计 `planned_count`、`applied_count`、`skipped_count`、`dlq_count`；
    - 修复后 `CompareNodes` 复核超时或异常时不再静默返回修复前旧报告，改为显式返回 `verified: false`、`verify_status: "VERIFY_FAILED"` 与 `verify_error`（UI 提示「已投递 · 待复核」）；
    - 基于 `repair_id` 生成确定性 `EventID`（`repair-<id>-<sha256>`），保证网络超时重试天然幂等、绝不重复应用。
- **子树感知交互式 SVG 拓扑可视化（`frontend/src/components/TopologyGraph.tsx` / `OverviewPage.tsx`）**：
  - 布局算法由“按层级等宽平铺”升级为 **DFS 后序子树宽度分配（Tidy Tree）**，确保任意多级父节点居中落于自身子树上方、彻底消除跨分支连线交叉；容灾直连旁路（`failover_direct`）基于被绕过中间层节点坐标进行左右对称弧线避让与三次贝塞尔中点代数求解，避免多旁路胶囊重叠；
  - 节点卡片解耦视觉语义（顶部渐变条编码层级、脉冲光点编码三态健康、外发光焦点环编码选中态），自动剥离节点名中重复的 `(IP)` 后缀并与 `endpoint` 主机端口独立排版，新增单机探活 RTT（`probe_rtt_ms`，免疫跨机 NTP 时钟偏差）、最近 64 条滑动窗口同步延迟（`avg_latency_ms` / `latency_samples`，自动剔除 >60s 历史补数与负时钟差离群值，零样本显示 `--` / 最近同步时间而非误标 `<1ms`）、DB/CDC 微徽章、`Leader` 标识、配置版本漂移与局部熔断等“正常静默、异常显性”浮标；
  - `OverviewPage` 默认选中并高亮本控制台对应的节点。依次使用 `config.js` 的 `localNodeId`、与访问地址主机名唯一匹配的节点、`/api/v1/cluster/runtime` 的 `node_id`，最后回退到列表首项。图卡和详情共用选中节点，手动选择优先于轮询更新。
  - 控制面 `Manager.Overview()` 在输出容灾旁路连线时同时覆盖整机离线（`FailoverBypassTargets`）与局部半分区三角旁路（`root.Engine.ActiveBypassTargets()`），并同步将受阻主链路标记为 `active=false` 与对齐节点 `failover_active` 状态，消除无旁路连线时的孤立容灾浮标；
  - 拓扑大屏根据活跃旁路列出接管双方，并结合目标的直接上级状态与主链路状态显示原因。上级在线、主链路中断时提示具体链路。上级不可达或暂停时显示对应节点状态。
  - 链路层支持按传输模式分色箭头、三次贝塞尔 S 曲线、`<animateMotion>` 双向流光粒子（>24 条链路或开启减少动效时自动降级）、动态图例筛选、节点上下游血缘路径高亮、拖拽平移 / `Ctrl+滚轮` 缩放 / 全屏大屏及「深色大屏 / 浅色清透」双主题切换。
- **DB 原子租约主备高可用（`LeaseGuard` + 独立租约连接池 + 控制面热备门控 + 升主热重载）**：在独立边车表 `_sync_leader_lease` 上通过三库原子 CAS + **数据库服务端 UTC 时钟**计算租约；MySQL/PG 开启 HA 时自动开辟**独立 2 连接 `leaseDB` 池**专供租约心跳与 `/readyz` 探活，彻底隔离业务连接池打满引发的假失权；启动时若开启 HA 则以 `standbyStart=true` 启动 `NodeEngine`（`MySQLBinlogCapture` 通过 `HACaptureController` 在备机期严禁拉流缓存 T0 事件，降备即清空内存缓冲），`ha-lease-loop` 启动瞬间发起首轮选主；升主回调 `OnHALeaderChange(ctx, true)` 自动刷新 `outboxRing`/查找缓存/统计缓存、从持久化上界恢复 HLC、重载共享库中更新的 `cluster_config` 并从最新 `binlog_checkpoint` 续传；控制面新增 `withLeaderGuard`（热备拒绝 `/api/v1/*` 写操作返回 `503`）与 `withAuditLog` 结构化审计日志。
- **MySQL ROW Binlog 续传与去重。** `binlogTxProcessor` 统一表名大小写，`HandleEventErr` 在无法确认列顺序时暂停推进。`TransactionPayloadEvent` 中已删除表的处理保留同一压缩事务内其他表的行。行事件用 `<file>:<effPos>:<evSeq>:<rowIdx>` 生成确定性键，支持重启重放。采集确认与进程内退备互斥，持久化事务仍校验数据库租约。
- **多页快照与 Schema 校验**：推送和拉取使用同一源端数据库读取视图。按主键分页，业务行、归属和行版本都来自该视图。接收端按规则检查目标列，遇到严格 Schema 不匹配时报告对应的表和主键。
- **全链路 64 位雪花 ID 精度保真与在线 DDL 零丢列刷新**：在 `internal/model/json_numbers.go` 为 `SyncEvent` / `RawChange` / `ConflictRecord` / `SnapshotPage` / `AuditRowDiff` 及 `transport` 响应模型统一实现 `UseNumber()` + `int64` 精确归一化反序列化，杜绝跨 HTTP / WS / DLQ / 工作台传输时 IEEE-754 `float64` 截断 `> 2^53` 的 64 位 `BIGINT` 主键或序列号；引擎 `filterTargetSchema` 在 `IGNORE_EXTRA_COLS` 下首次遇到缓存外新列名时自动触发一次目标表结构刷新并记录已核验缺失列，消除目标库刚执行 `ALTER TABLE ADD COLUMN` 后 30s 缓存窗口内静默丢列问题。
- **账号体系、三角色权限与 TLS/mTLS 安全加固**：控制面全面切换为基于边车库（`_sync_users` / `_sync_sessions`）的正式账号密码登录与 Bearer 会话认证（三角色 RBAC：`admin`、`operator`、`viewer`；首次默认管理员 `admin` / `Admin@123` 强制改密，旧 `console_token` / `console_readonly_token` 已废弃忽略），保留最小权限 `console_metrics_token` 专供 Prometheus 请求头抓取 `GET/HEAD /metrics`；生产 `serve` 模式默认关闭 `inject-drift`/`simulate-conflict` 演练接口、本地/远端工作台统一强校验规则白名单并禁止访问 `_sync_*` 元数据表；支持可选 `cors_allowed_origins` 与 `tls:` 一键启用数据面（含 `wss://`）与控制面 HTTPS/mTLS；配置解析仅展开显式 `${VAR}` / `${VAR:-default}`，保留密码中的字面 `$` 并对缺失变量启动即报错。

### 4.7 两阶段 16 分桶 Merkle 对账与跨库数值归一化

- **两阶段 16 分桶 Merkle 对账**按 `FNV-1a(pkVal) % 16` 分桶，使用 256 位模加多重集合累加器 `multisetBucketAcc` 计算与扫描顺序无关的摘要。一阶段只返回摘要。二阶段流式读取差异桶，见 4.36。两个节点以较深层级节点为共享作用域。`MERGE_KEEP_SOURCE`、`MERGE_KEEP_TARGET` 执行双向回补，`SOURCE_WINS` 执行整库修复时按外键正序写入、逆序删除。
- **Merkle v2 类型感知行哈希与滚动升级协议协商**：`CompareNodes` 优先协商 `HashVersion=2`（`HashProjectedRowV2` + `ColumnTypeMap`），依据列 `LogicalType` 区分数值列与文本列：仅对 `DECIMAL`/`FLOAT`/`INT`/`BIGINT` 归一化尾零（`"100.50" == "100.5"`、`"-0.00" == "0"`），对 `VARCHAR`/`TEXT` 原样保留精度（精确检出 `"1.10"` 与 `"1.1"` 漂移），使用前缀标签与长度定界彻底隔离 `SQL NULL` 与字面量 `"<NULL>"` 并消除 `|`/`=` 边界碰撞；遇到旧版本远端节点时自动回落 `HashVersion=1` 兼容对比。
- **修复目标侧条件写（CAS）与双向回补删除墓碑防复活**：`RepairFromReportWithID` / `repairTableUpsertsOnly` 为每条修复事件附加目标行基线期望（缺失行 `ExpectedAbsent=true`，不一致/删除行 `ExpectedTargetHash` + `ExpectedHashVersion`）；接收端在 `applyShard` / `applySingleEvent` 持行锁校验实时行态，若比对后目标发生并发直写则保留实时业务行、计入 `concurrent_skipped`、不落 `_sync_applied_events` 幂等表且不中继脏修复；多跳中继（`makeRelay` / `filterOriginRelaySeeds`）自动剥离 CAS 字段确保下游兄弟/子孙节点正常收敛。双向 `MERGE_KEEP_*` 在回补 `ExtraOnTarget` 前批量查询源端 `_sync_row_meta`（`POST /api/v1/sync/row-meta/batch`），若源端存在 `$treesync_deleted` 删除墓碑则跳过回补并计入 `tombstone_protected_count`，杜绝已删行借对账复活。
- **复合主键分隔符安全 v2 编解码（`storage.EncodePKValues` / `SplitPKValue`）**：普通复合键保持与历史完全一致的 `a|b` 格式（100% 兼容存量 `_sync_row_meta`、`_sync_outbox` 与快照游标）；当任意主键值包含字面 `|` 或 `ts2:` 前缀时自动切换无歧义长度前缀编码 `ts2:<len>:<val>|<len>:<val>`，彻底消除 `("a|b","c")` 与 `("a","b|c")` 的碰撞并统一覆盖触发器归一化、Binlog、Watermark、分页查询与 Merkle 对账。
- **可断点续跑的历史缺口重建与双结论诚信核销（`storage/gap_store.go` / `cluster/manager.go`）**：将 `GapRecoveryJob` 进度持久化于 `_sync_config_store(gap_recovery_jobs)`，`Manager.RebuildHistoryGap` 按外键拓扑顺序逐表执行 Merkle v2 + CAS + 墓碑保护修复并在每表验证通过后落盘检查点（支持 `MaxTablesPerRun` 分批与进程重启无缝续跑）；仅在全部受影响表复核 100% 一致后才自动核销缺口，并显式保留双结论（`current_state_verified: true`、`history_complete: false`）供审计追踪。
- **任意两节点对账修复的全树自动收敛（`PushFrom` + 源端零副作用中继种子 `ORIGIN`）**：当集团控制面代理执行任意两节点（如站级↔分公司、分公司↔集团、集团↔站级等全部 6 种组合）修复时，`deliverRepairEvents` 通过 `PeerClient.PushFrom` 保留真实逻辑来源 `fromNodeID`（防止远端将代理者集团误判为 `receivedFrom` 而拦截向上中继），`OpRepairUpsert` 与 `OpRevokeDelete` 统一沿规则可见作用域（而非锁定单节点）广播，并对源节点其余分支下发 `ORIGIN` 中继种子（零业务 DML 副作用、保护本地 `exclude_columns`），修复完成后立即触发有界全树同步波次，确保树中所有相关祖先、中间层、后代及广播节点自动收敛一致。

### 4.8 13 张 `_sync_*` 边车表与全量有界存储 GC

| 边车表 | 用途 | 增长属性与治理机制 |
| --- | --- | --- |
| `_sync_tx_marker` | 32 槽位回放事务防环标记 | **恒定 32 行** |
| `_sync_session_guard` | SQLite 会话防环守卫 | **恒定 1 行** |
| `_sync_checkpoints` | 邻居 `pull` / `push` / `peer_pull_ack` 游标 | **`O(邻居数)` 覆盖更新** |
| `_sync_config_store` | 集群配置、`node_epoch`、Binlog 位点、持久化历史缺口（`history_gaps`） | **`O(1)` 覆盖更新**（保留全量 `OPEN` 缺口与最近 200 条历史，零新增 DDL 迁移） |
| `_sync_raw_capture` | 触发器暂存队列 | **消费单事务即清空** |
| `_sync_outbox` | 同步事件发件箱账本 | **分块 GC + 持久化缺口登记**：严守 `min(max(push, peer_pull_ack))` 水位 + 可选 `outbox_max_retention_days` 僵尸硬上限（强清理落后对端未确认区间时持久化 `OUTBOX_FORCE_PRUNED` 缺口，与 Binlog 过期 `BINLOG_PURGED` 统一经 `/api/v1/cluster/gaps` 与 `treesync_open_history_gaps` 暴露告警） |
| `_sync_applied_events` | 已应用事件幂等去重表 | **分块 GC + 30 天防复活守卫**：按 `applied_retention_days`（默认 30 天）清理，且**严禁超过最早未确认 Outbox 事件的 `created_at`**，杜绝超 30 天离线节点恢复时的重复回放 |
| `_sync_conflicts` | 冲突审计与待仲裁队列 | **分块 GC**：仅清理过期 `AUTO_RESOLVED`/`RESOLVED`，**永久保留 `PENDING`** |
| `_sync_dlq` | 异常毒丸死信队列 | **分块 GC**：仅清理过期 `RETRIED`/`DISMISSED`，**永久保留 `PENDING`** |
| `_sync_row_meta` | 行/列级 HLC 版本元数据 | **分块 GC + 30 天防复活守卫**：通过自动迁移维护索引列 `is_deleted` 与联合索引 `idx_row_meta_deleted_updated(is_deleted, updated_at)`，分块精准回收过期墓碑（同样受最早未确认 Outbox 时间封顶防僵尸复活），**零扫描活跃行** |
| `_sync_schema_migrations` / `_sync_leader_lease` | 边车自迁移账本与原子主备租约 | **自动幂等迁移**（升级零人工 DDL）；租约表 **`O(1)` 原子 CAS 更新** |
| `_sync_users` / `_sync_sessions` | 控制面用户账号（bcrypt 哈希、三角色、锁定期、强制改密标记）与服务端持久化会话（SHA-256 令牌哈希） | **`O(账号数/活跃会话)`**；按 `expires_at` 定期清理过期会话，禁用/降权/改密/删号即时级联吊销会话 |

- **防锁表分块实现**：MySQL 使用 `DELETE ... LIMIT ?` 循环 + `RetryTransient`；PostgreSQL 使用 `WHERE ctid IN (SELECT ctid ... LIMIT $N)`；SQLite 使用 `WHERE rowid IN (SELECT rowid ... LIMIT ?)` 且块间释放写锁，配合新建库前置 `PRAGMA auto_vacuum = INCREMENTAL` 与 GC 后 `PRAGMA incremental_vacuum(256)` 归还物理磁盘页；5 张表均建有时间/状态联合索引（兼容 MySQL 5.6 767B 限长）。

### 4.9 五大插件扩展接口

| 扩展点 | 注册函数 | 典型扩展场景 |
| --- | --- | --- |
| **数据库驱动** | `storage.RegisterDriver(name, factory)` | 零侵入接入达梦 DM8、人大金仓、Oracle 等数据库 |
| **传输拨号器** | `transport.RegisterDialer(mode, factory)` | 自定义 mTLS、专线代理、gRPC 或内网穿透通道 |
| **变更采集器** | `cdc.Register(mode, factory)` | 扩展 PostgreSQL `pgoutput` 逻辑复制槽等零触发器采集 |
| **冲突仲裁器** | `conflict.Register(resolver)` | 注入自定义业务规则（如按状态机优先级或金额较大胜出） |
| **事件拦截器** | `engine.RegisterInterceptor` / `AddInterceptor` | `BeforeEmit` / `BeforeApply` 切面实现 PII 敏感字段脱敏、动态过滤、字段映射与外部审计 Webhook |

---

### 4.10 配置发布、历史缺口与修复任务

- **配置发布。** 节点持久化配置和激活时间。控制面仅凭实际版本、摘要和生效时间登记成功，缺少回执时显示待确认。已启用规则的归属或行过滤变更按主键分页检查本节点产生的存量行。业务行已改变、CDC 尚未采集时，使用最近一次采集记录的归属推导撤回候选。接收端只对记录了同一来源的副本执行此类撤回，并继续检查 HLC。迁入和撤回按确定性事件 ID 写入 Outbox，在新版本激活后下发。配置和迁移进度跨重启保留。
- **配置摘要。** 跳板机凭据及用于显示凭据存在的派生标记不参与摘要，保证配置跨持久化和重启后摘要一致。读到兼容的旧摘要时迁移配置激活与撤回检查点，保留原激活时间。
- **缺口证据。** MySQL 发现保存的 Binlog 文件已被清理时，缺口登记成功后才启用新起点。Outbox 按实际删除行与各对端确认游标登记缺口，删除和证据同事务提交。证据携带节点实例标识、受影响表以及首尾删除序号。核销检查证据修订号，避免覆盖复核期间登记的新缺口。
- **缺口重建。** 任务绑定缺口的源节点和受影响对端，创建、续跑和核销均校验链路。无对端的 Binlog 缺口仅在拓扑能确定唯一邻居时支持自动重建。在数据库读事务内按主键分页读取一致视图，每 100 行保存修复结果。重建继续同步保留的 Outbox，核对目标确认游标与源端水位，并在稳定的源、目标位点上再次核对所有受影响表。MySQL 原生采集另比较服务器当前 Binlog 位点。任务保留 `history_complete=false`，逐事件历史依赖归档。
- **修复条件与重试。** 修复任务存储来源、目标、配置版本和逐行操作，执行前重新读取来源证据。目标在写事务内检查摘要或行是否存在，再提交业务变更和操作结果。MySQL InnoDB 使用锁定读，对缺行直接插入，对已有记录按主键更新。唯一键冲突进入死信，正常行可继续提交。PostgreSQL 对预期不存在使用表级写互斥，SQLite 在取得写事务后读取。相同 `repair_id` 可恢复已提交结果。单表与整库的 `NOOP` 结果也会持久化，重试时返回原结果。
- **主键兼容。** 审计主键与分页游标保留文本原样。旧复合键事件有完整行镜像时按实际各列恢复边界。缺少证据的歧义删除进入死信，原有无歧义键继续兼容。

### 4.11 发布候选验证

- 门禁检验候选镜像本身。常规节点、跳板、主备和临时 TLS 节点共用候选镜像。集群启动和测试结束时核对镜像 ID。前端锁定依赖构建，保留压缩包和 SHA-256。报告记录源码版本和工作区状态。
- 集群和数据库矩阵采集 Go JSON 测试事件，必跑项缺失、跳过或失败均阻止验证通过。各次运行使用独立 Compose 项目。矩阵账号仅指向当次创建的本机实例，Trigger 与原生 Binlog 夹具使用独立边车。
- 全局巡检验证接口状态、响应结构与待处理数量，并直接查询各节点边车。失败时先保存容器日志和状态，再清理测试资源。

### 4.12 生产就绪度专项加固（TS-DOC-11）

- **MySQL 主键限定写入**：正常同步与直接写入始终按主键更新。InnoDB 批量先执行多行严格 `INSERT`，遇 1062 才逐主键锁定读、插入或更新。业务写入的安全性独立于元数据缓存，因此外部在线增加二级唯一索引后，冲突事件仍由二分拆批隔离到死信，同行批次继续提交。
- **触发器切换与故障恢复**：按表串行执行切换，定义未变化时跳过 DDL。旧版服务器如在元数据中改写转义，使用 `SHOW CREATE TRIGGER` 复核原始定义。支持多触发器的 MySQL 先创建带接管条件的新一代触发器，最后一个前代删除后才开始写原始队列。中途重启可清理前代并完成切换，采集不依赖批内去猜重复。MariaDB 10.6+ 可原子替换单一在位触发器，PostgreSQL 与 SQLite 使用事务替换。仅支持单触发器且缺少原子替换能力的版本保留原触发器，变更定义时需停写维护。
- **水位批次持久化**：`WatermarkPollCapture` 在返回变化前把行镜像、游标和序列写入 `watermark_poll_pending`。重启按 `watermark_poll_checkpoint` 的已确认序列过滤待处理批次，重放使用原镜像与稳定事件 ID。新事件 ID 含递增采集序列，已确认的 A→B→A→B 各自产生事件。显式 `Ack` 在 Outbox 提交后推进确认水位。水位轮询的观察粒度为轮询间隔。
- **MySQL 时态值与跨库缩窄**：文本列按原值保存。带时区的 `DATETIME` 和 `DATE` 按 DSN `loc` 生成壁钟值，`TIMESTAMP` 保持实际时刻。MySQL 8.0.19+ 绑定显式 UTC 偏移，旧版 MySQL 与 MariaDB 先验证会话内的纪元往返。字段缩窄通过 `DiffTableSchema` 在快照写入前检测。
- **按规则初始化**：显式表和通配展开按声明规则 ID 精确归属。预览与执行共享表范围，可通过 `config_version` 拦截旧结果。实际执行逐表重新检查目标结构，预检查失败即阻止该表的 DDL 与数据写入。已检测到的缩窄才可由 `allow_narrowing` 放行。部分失败报告保留已写数据计数和可重试表。
- **HTTP 字节预算**：Pull/Push 按未压缩 JSON 信封计算字节预算。Push 收到没有有效大小提示的 413 时按记录数缩批，并实际测试单条请求。真实的单条超限保留原游标，诊断中未知上限以 `max_bytes: 0` 表示，调整代理或节点上限后续传。
- **联邦查询覆盖与发布门禁**：冲突、死信与流水只将返回有效分页结果的节点计入 `queried_nodes`，空响应和字段缺失归类为 `failed`。发布门禁执行 DOC-11 的 HTTP/重启回归、真库二级唯一索引变更、触发器切换、时态值与跨库缩窄测试。

### 4.13 上线风险整改与验收（TS-DOC-13）

- 生产控制面启动时验证 Bearer 令牌。数据面先认证节点，再按生效拓扑限制管理调用、推送来源与读取范围。
- 推送在验证结构化应用回执后推进游标。配置发布同时检查活跃和待激活版本。采集模式由启动配置决定。
- HA 写入携带操作开始时的持有者和任期，三库在提交时校验数据库租约。MySQL 隐式提交 DDL 在独立连接持有租约共享锁期间执行。
- MySQL 触发器发出的 TIMESTAMP 使用 UTC 与微秒。水位轮询轮转扫描起点，记录分表错误并保留健康表的已提交变化。
- 门禁固定输入快照、记录逐文件摘要、扫描候选二进制，并保留证据用于复验。详见 [上线风险记录](13-production-release-remediation.md)。

### 4.14 控制台规则发布与存量初始化

- 规则预览在控制节点读取一次本地表目录，用实际的显式规则优先级、通配展开、排除项和主键发现比较草稿前后的有效规则。节点列表按拓扑与同步方向估算接收范围。实际应用还取决于归属、行过滤和各节点的本地表。预览只读取配置与数据库结构。
- 控制台保存时提交原草稿及预览版本。控制面在管理器写锁内校验权威配置版本，冲突返回 `409`。预览和发布共用规则归一化、校验和替换逻辑。无版本参数的 API 调用仍支持直接发布。
- 节点和规则入口先请求引擎解析表范围。统一窗口传入源配置版本、规则标识及预检通过的表清单，按目标保留执行结果。逐表预检携带 `will_sync_ddl` 标识结构补建行为。重试沿用预检版本，只发送未确认成功的表。
- 登记成功、探测可达和配置回执分别展示。拓扑异常、死信和对账通过 URL 片段传递节点与表。跳转只预填筛选或选择。

### 4.15 发布前配置校验

`treesync serve --check-config` 在读取节点配置、展开环境变量和构造 TLS 配置后退出，位于数据库适配器和监听器初始化之前。控制面账号配置（`console_admin_username`、`console_admin_password`、`console_session_ttl_hours`）与 `console_metrics_token` 由 `LoadNodeFileConfig` 统一校验。

### 4.16 安全与可靠性专项加固（TS-DOC-14）

- **监控指标鉴权**　控制面从认证请求头读取会话令牌或专用采集令牌。`console_metrics_token` 的私有访问范围严格限于 `GET/HEAD /metrics`（访问任意 `/api/v1/*` 返回 `403`）。控制台通过当前用户会话 Bearer 请求头读取并显示指标。
- **快照时间校验**　`ApplySnapshotPage` 在批量和逐行写入前统一校验 `SnapshotHLC`。时钟偏差超限时返回 `SnapshotClockDriftError`，业务行、版本元数据和本机 HLC 保持原状。推送、拉取初始化及控制面单表快照入口保留 `400 SNAPSHOT_CLOCK_DRIFT`。
- **`Overview()` 并发安全探活**：`Manager.Overview()` 改为两阶段无竞争结构，先在单协程收集启用探测目标，再并行写入互不相交的预分配切片槽位 `probed[idx]`，`wg.Wait()` 后单协程归并至 `remoteStats`，根除混合启停拓扑下的并发 map 写入崩溃。
- **管理写请求**　`transport.AdminWriteMethods` 驱动路由方法限制和签名判定。管理写请求默认校验 ±5 分钟的时间窗。新版客户端保留原 HMAC 请求头，并附上绑定 `X-TreeSync-Request-ID` 的独立签名。滚动升级时可在新版接收节点临时启用 `tuning.admin_write_allow_legacy`。兼容期间同一旧签名会去重，使用不同签名的旧请求分别处理。增量推送、拉取和隧道继续使用原有时间窗。
- **管理写回执**　`AdminRequestStore` 在现有 `_sync_config_store` 的 `admin_request:` 命名空间以事务占位，再执行操作。共享边车的主备实例可读取同一份记录，占位和回执提交受租约任期保护。过期时间以数据库时钟计算，定期分批清理。结果已记录时，重复请求返回原状态和可缓存的回执。进程在执行期间退出时，未确认的占位会保留，防止再次执行同一请求。相同请求 ID 携带不同内容返回 `409 REQUEST_ID_CONFLICT`。
- **节点增删改配置发布回执闭环**：`AddNodeWithReport`、`UpdateNodeMaskedWithReport`、`DeleteNodeWithReport` 统一走 `propagateAndBuildPublishResult` 持久化回执至 `_sync_config_store(last_config_publish)`，控制面 `POST`/`PUT`/`DELETE /api/v1/topology/nodes` 向后兼容地透出 `config_version`、`publish` 与 `propagate_errors`；前端提取共享 `ConfigPublishBanner` 并在节点页与规则页一致展示逐节点生效状态与一键重试。
- **节点与链路状态**　`PolicyBlockedError` 对应 `policy_restricted`，豁免熔断，并在探活、节点列表和联邦查询保留此状态。拓扑主链路独立检查两端的探活和报障，已知中断的链路始终标记为 `inactive`。只能确认当前控制台受策略限制时标记为 `policy_restricted`。`active` 布尔字段继续供既有前端使用。

### 4.17 数据路径复审整改

- **快照写入**　初始化保留目标端现有业务行和带版本的行记录。批量写入复用事务内主键不存在条件，防止目标端尚未进入 CDC 的业务写入被覆盖。内置适配器的逐行入口也执行同一条件。
- **归属切换**　规则迁移使用新拓扑和正常采集的归属解析逻辑。维度表无映射时沿用边车归属，查表失败时中止当前页并保留迁移游标。
- **仲裁与死信**　保留本节点以实时业务行作为裁决结果，并在事务中核对行内容。接受远端和自定义合并遇到本地记录变化时要求复核。死信重试校验 HLC 偏差、配置版本和规则范围，仍超限的事件保留在待处理队列。
- **采集**　Binlog 位点保存对应的有序列名，历史 DDL 按日志顺序更新列定义。优先使用事件列名，列顺序无法确认或行宽不符时保留位点并报错。水位轮询发现配置表缺少水位列时记录该表错误，同时继续处理健康表。
- **工作台**　控制面返回与 `rows` 对齐的 `row_keys`，并将超过浏览器安全精度的整数编码为十进制字符串。写操作使用行所属的表及服务端主键，异步查询按请求代次提交。截断预览的完整行加载成功后才开放编辑。

### 4.18 分阶段生产整改第一阶段

- 采集返回产出数与排空状态，触发器与 Binlog 路径按原始批次判断进度。规则过滤和单条派生多事件都不影响排空判定。接收端确认前预算用完时，数据面推送返回 `503 LOCAL_CAPTURE_BACKLOG`，位点留待重试，链路继续同步已持久化事件。
- `storage/clock_floor.go` 管理持久化版本上界。`storage/manual_conflict.go` 将事件领取与待仲裁记录纳入存储事务。发布门禁新增两库并发入队和时钟上界测试。
- 一致性验收证据、恢复演练计划与容量测试标准见 [TS-DOC-15](15-staged-production-hardening.md)。

### 4.19 Binlog 位点恢复与滚动交接

- 启动时在同一 SQL 连接读取实例身份、`binlog_checkpoint`、文件范围与列顺序。MySQL 采用 `server_uuid`，MariaDB 优先采用 `server_uid`，旧版 MariaDB 使用 `hostname`、`port` 与 `server_id` 的组合。旧位点在原源升级时原地补齐 `source` 字段。偏移越界、位点损坏、源身份变化时停止启动并保留原记录。
- `binlog_stream.go` 在注册每条订阅连接前校验实际源身份。同源重连从已经完整放入内存队列的事务边界继续，丢弃断线时未完成的解码状态。进程重启从已持久化的确认位点继续。旧流只关闭自身连接，避免向当前地址发送上一实例的线程 ID。
- 幂等账本、行版本和归属查询，以及写入 Outbox 和推进位点，都在经过源身份校验的连接上执行。确认保存失败时保留未确认的缓冲行。存在历史位点时，订阅失败会保留位点并返回错误。
- 同源日志文件可确认为当前系列中已清理的旧文件时，先记录持久化缺口，再保存新起点。恢复复核采集位点前同样检查持久化源身份。跨主库续流还需要验证 GTID 或其他事务连续性证明。[MySQL `server_uuid`](https://dev.mysql.com/doc/refman/8.4/en/replication-options.html#sysvar_server_uuid) · [MariaDB `server_uid`](https://mariadb.com/docs/server/server-management/variables-and-modes/server-system-variables#server_uid)
- 热备在晋升后的新租约任期读取并回填 HLC 上界。升级备机期间，旧主仍可继续在原有行版本和 Outbox 中记录最新版本。

### 4.20 在线快照与增量衔接

- `server/online_snapshot.go` 管理源端读取会话。首读固定数据库视图并记录 `boundary`，含会话 ID、源与目标节点、源代际、配置版本与摘要及可见的最大 Outbox 序号。MySQL 和 PostgreSQL 使用可重复读，文件型 SQLite 使用独立连接读取 WAL。内存型 SQLite 共用适配器连接。
- 同一会话以相同主键游标重试会读取相同的数据和归属。源端每节点同时允许两个读取会话，每个最长三分钟。配置变化、会话过期、停机或主备切换后须重新从第一页开始。每页最多 200 行，稀疏范围按扫描预算返回续传游标，宽页按字节预算缩小。
- 快照只填充目标缺失行，保留已存在行和已应用的删除版本。已跟踪行保留源端行级及字段级 HLC，未跟踪行使用最低版本。即使后来中继的事件早于快照 HLC，事件仍按业务行版本正常仲裁。
- 快照期间源端暂缓 Outbox 清理。快照边界的 Outbox 序号只用于核对。推送和拉取的确认位点仍由正常增量提交推进。整库初始化每张表拥有自己的读取视图。
- 在线初始化需要相同的源和目标配置版本及摘要。会话推送通过 `POST /api/v1/sync/snapshot/session/apply` 校验目标、来源和生效配置。拉取通过 `GET /api/v1/sync/snapshot` 返回 `boundary.id`，后续携带 `snapshot_id` 与 `after_pk`，结束后通过同路径的 `DELETE` 释放资源。
- 推送页遇到下级节点的 `CONFIG_STALE` 时，源端重新发送会话绑定的配置，最多尝试一次，再按原读取边界重试被拒绝的页。版本相同但摘要不同、配置更新到更高版本或源会话失效时停止执行。

### 4.21 MySQL 直接写入的主键并发

MySQL/MariaDB 直接 Upsert 先用普通查询判断主键是否可见，未命中时直接插入，避免多个新主键先锁同一索引间隙。已存在行会按主键加锁后更新。遇到唯一键冲突时再次核对同一个主键，保护其他主键上的行。复合主键压测每轮使用独立边车，以便重复验证确认位点和清理结果。[InnoDB 语句加锁规则](https://dev.mysql.com/doc/refman/8.4/en/innodb-locks-set.html)

### 4.22 Binlog 采集就绪与同步拒绝

- `cdc/binlog_readiness.go` 原子发布启动、续连、流正常、受阻和备机状态。恢复订阅时，核验已确认事务或处理首个事件后进入 `streaming`。断线、终止错误和列顺序无法确认时发布相应状态，探针可以在位点写入期间读取状态。
- `server/readiness.go` 供数据面和控制台的 `/readyz` 共用。`db_ok` 反映数据库可连通性，`capture` 单独报告采集状态。原生 Binlog 运行时，探针抽查业务池和专用租约池是否连接到当前采集源。相同连接池只查一次，结果缓存一秒，并发请求共用一次检查。该探测补充采集事务内的源身份校验。
- 数据面的增量拉取、推送和手动触发在采集不可用时返回 `503 CDC_UNAVAILABLE`，反向 WebSocket 拒绝确认未应用的批次。手动触发在登记请求 ID 前检查采集状态，预检失败的请求可在恢复后使用同一 ID 重试。对端的链路熔断器释放探测名额，保留原同步游标。签名的 `/api/v1/sync/health` 同时提供采集状态和原可达性字段。
- 控制台的全树同步按节点返回 `errors`。存在未完成的节点时，报告 `status: "incomplete"`。远端返回采集不可用时，管理器保留链路的可达性判定，前端按未完成同步提示。

### 4.23 Binlog 确认事务校验

- `cdc/binlog_anchor.go` 用 SHA-256 校验原始事务事件及字节范围。采集器只随事务最后一条事件的确认写入 `binlog_checkpoint.anchor`，与文件、偏移、源身份、历史列序一同持久化。运行期间从最后一笔完整入队事务的位置重连，使用该事务的内存校验信息。
- 启动和重连从记录的事务起点订阅。在同一订阅连接读取并校验确认区间后继续读取新事件，已验证的区间不会再次进入 Outbox。发现内容或区间变化时，采集报告 `BINLOG_HISTORY_CHANGED`，保留持久化位点。核验只回读对应事务，不需要从日志文件开头扫描。
- MariaDB 使用 `go-mysql` 的 `FillZeroLogPos` 还原 MariaDB 11.4+ 可能省略的日志结束偏移，同时订阅 `ANNOTATE_ROWS_EVENT`，保持事务区间连续。摘要使用原始事件字节。生成同步事件键时沿用原始头字段和旧订阅规则，避免升级后部分已入队事务被重复入队。[MariaDB 日志位置选项](https://mariadb.com/docs/server/ha-and-performance/standard-replication/replication-and-binary-log-system-variables#binlog_legacy_event_pos)
- 已有位点及新建的初始位点可缺少 `anchor`。后续完整事务确认时写入校验。已启用事务校验的流遇到不能构造校验的新边界时停采，避免静默丢掉校验。原文件已清理并按缺口登记流程启动时，从新起点重新建立校验。该机制依赖确认边界对应的日志内容，可用于同源续流。

### 4.24 独立 Binlog 恢复水位

- `cdc/binlog_recovery_watermark.go` 在源数据库备份范围之外使用单写者 SQLite 文件。文件绑定节点 ID、节点代际、源实例身份和元数据 schema，记录已确认的 `binlog_checkpoint` 版本及其原始载荷摘要。记录与 Outbox 的现存最大序号无关，合法清理不会降低水位。
- Outbox 事务提交后，采集器在独立文件记录待确认项，随后在核验源身份的 MySQL 连接上按原版本与摘要更新检查点，最后提交独立水位并完成采集确认。SQLite 使用独占连接、回滚日志及 `synchronous=EXTRA`，禁止两个进程同时持有同一水位文件。[SQLite 日志与同步选项](https://www.sqlite.org/pragma.html)
- 重启时核验数据库位置。源位点匹配已确认值时，清除未完成的待确认项并沿原位点重放。源位点匹配待确认项时，在同源 Binlog 校验后完成独立提交。源位点比已确认值旧、同版本内容不同或绑定不匹配时拒绝启动。运行中重连恢复就绪前也比较水位。
- 单节点部署可选 `binlog_recovery_watermark_path`，新文件由显式命令创建。文件缺失、内容损坏或写入失败会阻断采集。租约主备需要所有候选进程共享独立的仲裁状态，当前本地文件用于单活进程。

### 4.25 MySQL GTID 确认点

- `cdc/binlog_gtid.go` 在原生 MySQL 订阅连接的 `gtid_mode=ON` 时，从已核验的持久化确认点或新文件开头的 `Previous_gtids` 事件取得基线。后续按事件顺序累加 GTID，跳过业务处理的事务也进入物理前缀。基线取自日志位置，连接握手期间的全局执行集合不用于采集确认。[MySQL GTID 生命周期](https://dev.mysql.com/doc/refman/8.4/en/replication-gtids-lifecycle.html)
- 日志读取与落盘确认分离。处于入队缓冲区的事务保存一份不随读流推进变化的 GTID 快照。整笔事务最后一行完成持久化时，`mysql_gtid_set` 与文件、偏移、源身份和事务摘要一起保存到 `binlog_checkpoint`。启用独立恢复水位时，校验摘要会覆盖这一字段。
- 旧位点可缺少 GTID 字段。采集器沿原文件位置读取，等到下一次正常轮转并核对文件头后建立基线。匿名事务、不能证实的事务边界或尺寸超限的 GTID 集合会使当前位置缺少该字段。二进制文件头和持久化 GTID 文本各限 8 KiB，继续使用现有文件位点。已记录的日志清理缺口及其后重新建立的物理前缀须结合对账判断。
- 生产订阅从已绑定源实例的文件位点开始。替换库实验使用实际持久化集合验证所需历史。正式切换还需业务池与租约池协调隔离旧源，并验证替换库的日志内容、历史列顺序及独立水位迁移。

### 4.26 MySQL GTID 行事件键

- 单活 MySQL 已配置独立恢复水位并保存经事务摘要验证的 GTID 确认点后，可在启动时启用 `mysql_binlog_gtid_event_keys`。采集器记录当时源日志的末尾 `gtid_keys_after`，与原确认点一同持久化。末尾以前的事务继续使用原事件键，含此前部分已入队的事务。首次启用后，后续确认和重启均保留这一边界。
- 边界后的完整事务按 GTID 的 SID、标签和序号识别。行序号在整个事务内递增，包含被过滤的行，更新的前后镜像合计占一个序号。文件名、物理偏移、压缩包和行事件分组可变化。引擎将事务行键、逻辑节点、持久 `node_epoch` 和衍生事件后缀生成固定长度的 `cap-gtid-…` 事件 ID。复用的 Applied 账本须包含已经处理的事件。
- 采集连接必须维持 `gtid_mode=ON`。边界后的业务事务缺少完整 GTID 证据时报告 `BINLOG_GTID_KEY_UNVERIFIED` 并保留确认点。同源所需日志被清理时先记录缺口，再停在原位点。跨实例重放还要求复制保留原事务的 GTID、行内容及顺序，并核对边车账本和历史列定义。双库验收使用受控停写和实验夹具建立替换库的物理位点。生产启动仍拒绝已绑定的源 UUID 变化。

### 4.27 MySQL 离线换源准备

- `cdc/binlog_handoff.go` 以独占的独立水位为起点，核对节点代际、原检查点版本及摘要、原日志事务锚点。检查点须已到达 GTID 行事件键启用边界，且无待确认的水位写入。原库冻结后，在同一 SQLite 记录写入目标 UUID 和原库冻结的 GTID 集合。准备期间水位使用版本 2，普通启动与检查点写入均受阻。旧版本也会拒绝识别这一水位格式。
- 每个实例分别从业务池和独立探测池核对 UUID。业务连接核对运行和持久设置中的 `super_read_only`、复制线程停止状态、通道重启策略及复制和日志过滤条件。持久化的 `read_only=OFF` 会阻断预检。复制线程可越过客户端只读限制，因此配置了通道的实例须以 `skip_replica_start` 启动。当前流程适用于 MySQL 8.4 异步复制。 [MySQL 只读限制](https://dev.mysql.com/doc/refman/8.4/en/server-system-variables.html#sysvar_read_only) · [复制启动选项](https://dev.mysql.com/doc/refman/8.4/en/replication-options-replica.html#sysvar_skip_replica_start)
- 替换库须完整追平冻结集合，执行集合无额外事务，已清理集合只可包含已确认事务。边车中的节点代际和检查点须与原库水位一致。每次重试均复核原冻结集合，目标通过后再复核原库，然后持久化结果。准备验证与源绑定迁移是两个阶段。准备期间仍保留原绑定。
- `--abort` 复核原库的围栏、事务锚点和冻结合集后解除本地启动阻断。两库的写入权限与检查点由原有状态决定。替换位点的验证和提交见下一节。

### 4.28 MySQL 物理位点验证与接管提交

- `--replacement-log` 从指定文件的 `Previous_gtids` 追踪实际提交，在文件内查找等于原确认集合的完整事务并建立替换库物理锚点。单纯从包含确认集合的文件头开始会缺少锚点，因此需要保留包含确认事务的文件。目标检查点保存原确认集合和历史列顺序，GTID 行事件键在新锚点后继续生效。
- `cdc/binlog_handoff_log.go` 读取两个实例从确认位点到冻结末尾的连续日志，校验轮转、文件头 GTID、提交边界、列定义及有序的行变更。摘要涵盖事务标识、表定义和前后行镜像。它独立于 Binlog 文件名、偏移和表 ID。待处理区间若出现 DDL、缺失行镜像、未知事件或不同摘要，流程停在原位点。
- 独立水位版本 3 保存替换库检查点和待采摘要，继续阻断普通启动。发出替换库写入前，先持久化该意图。数据库只接受旧检查点版本及摘要匹配的更新。专用会话通过 InnoDB 显式事务写入本地检查点，要求每次提交刷盘，会话用后弃用。提交后再次核验冻结合集和检查点，然后在同一条 SQLite 记录更新绑定和提交回执。 [MySQL 会话 Binlog 开关](https://dev.mysql.com/doc/refman/8.4/en/set-sql-log-bin.html)
- 重试遇到旧检查点会继续写入，遇到已写入的精确新检查点会完成独立水位确认，其他状态均阻断。已经登记写入意图的接管继续使用 `--commit` 恢复。接管后引擎在初始化边车前校验实际业务池 UUID，保留旧主围栏。租约授权迁移见 4.30。

### 4.29 MySQL 主备的实例身份与租约围栏

- 同一元数据 schema 内的所有代理共享 `mysql_ha_source`。首次通过实例核验的租约事务将原 MySQL 实例身份写入这个持久标记。升级时若标记尚未建立，沿用已绑定的 Binlog 检查点。主备启动在初始化边车前读取身份，复制到另一 UUID 的标记或确认点会阻断启动。
- 一次租约事务使用同一个连接核验实例身份、读取服务端时间并申请、续租或释放租约。申请、续租及写围栏统一使用数据库计算的 UTC 毫秒值，避免连接时区差异导致租约到期时间偏移。业务池和租约池使用同一元数据 schema。进程确认异源后撤销本地领导权，仍可按原规则在安全时间内处理无异源证据的暂时网络错误。 [MySQL 日期和时间函数](https://dev.mysql.com/doc/refman/8.4/en/date-and-time-functions.html#function_unix-timestamp)
- 切换租约池时立即撤销本地授权，重新申请后才向新操作授予任期。操作上下文保存租约任期、连接池和源身份。MySQL 写入在变更前核验实际连接，事务提交时再检查租约行。DDL 单独核验锁定租约的连接和执行 DDL 的连接，已绑定的 Outbox 与同步位点读取也使用同源连接。采集就绪复核探测期间是否更换了租约池。
- 双池恢复到已绑定源后可重新领取同一份租约，真正交接给其他持有者时递增任期。

### 4.30 MySQL 跨实例租约授权接管

- `--replacement-log` 在原有位点校验之外读取原库的租约源标记和该节点的租约，只接受原租约已释放或到期、替换库具有相同副本、边车专属于该节点的接管。源库和替换库均没有租约元数据时，沿用单活交接路径。已有租约行须先在原库登记源身份。
- 独立水位版本 4 保存旧源、目标、租约任期、源标记的版本和摘要及目标检查点。替换库在一个 InnoDB 事务安装检查点、写入待发布授权，并清空复制来的持有者、抬高任期。代理读到待发布标记时，拒绝初始化边车或申请租约。
- 独立水位记录发布意图后，替换库事务复查精确的检查点和已退役的租约，再发布授权。两个目标池须通过实例核验，原库仍保持持久停写。发布后的共享标记可用于恢复本地回执，即使目标代理已经领取更高任期并推进检查点。
- 目标主备在已发布授权和实例匹配的租约下使用迁移后的 GTID 事件键。源标记约束逻辑节点、最低任期和接管检查点。确认写入通过任期围栏和检查点版本及原载荷摘要完成。两个运行池从本机启动配置取数据库地址，防止恢复的拓扑带回旧租约地址。后续同实例恢复覆盖接管当时的最低检查点，日常进度依赖共享 MySQL 边车。

### 4.31 按邻居独立调度与追平配额

- 后台先采集本地变更，再按轮转顺序为直连、容灾旁路、上级连接和恢复探测分配空闲名额。正在运行的邻居在本次调度中跳过，下一轮按新目标和拓扑判断。一个分支正在等待网络响应或处理积压时，其余空闲分支可以在后续节拍继续同步。
- 后台与显式 `SyncOnce` 共用 `max_concurrency` 和同一邻居的排他名额。手动调用可取消名额等待，并等待已发出的常规同步完成。半开探测受同一容量限制，在取得名额后才消费探测机会。运行中降低并发上限时，已启动的任务按原流程收尾。
- `batch_size` 和 `max_batches_per_cycle` 控制单轮规模，字节受限情况继续使用自适应拆包和连续确认。每个逻辑批次及推送分包前复查拓扑。租约围栏与停机排空覆盖实际执行的任务，已确认事件沿用原有持久位点协议。

### 4.32 PostgreSQL 在线快照批量检查缺失主键

- 快照写入先校验会话、配置和行版本。批写路径持有页内键条带锁，并跳过已有同步版本或墓碑的行。`SnapshotBatchAdapter` 为 PostgreSQL 提供整页仅插入写入，其他适配器沿用通用的带条件批写。
- PostgreSQL 在同一事务内保留 `SHARE ROW EXCLUSIVE` 表锁。检查幂等回执后，按主键定义分块查询 `EXISTS`，每块最多 100 个候选键并限制参数数。主键比较沿用原生类型与复合键编码，查询重新描述参数类型以适配表结构变更。
- 已存在的目标行跳过快照写入及对应边车记录。缺失行业务数据、行元数据和回执按原有批事务提交。任一写入分块失败时整页回滚，增量确认继续由正常复制驱动。

### 4.33 PostgreSQL 快照按物理主键处理同表冲突

- `storage/postgres_snapshot_insert.go` 在 PostgreSQL 12+ 的页事务内用 `ROW EXCLUSIVE` 固定表结构，同时允许其他事务写入该表。按系统目录确认目标为普通表、同步键完整匹配不可延迟的物理主键，并核验主键类型、排序规则和候选键编码。默认值、用户插入触发器、行级安全策略等超出快速路径条件的表，使用 4.32 的保护锁路径。
- 将仍待插入的候选行按主键排序并分块执行 `ON CONFLICT ON CONSTRAINT … DO NOTHING RETURNING`。只为数据库实际返回的行写入边车和幂等回执。并发写入命中同一主键时按唯一约束仲裁，不同主键的业务写入可以继续。同页的业务数据、边车和回执仍在同一事务提交。
- 候选键或表结构未通过核验、插入阶段遇到数据或约束错误时，先回滚该页事务，再用保护锁路径复查。锁保护覆盖无法按物理主键确认的配置。引擎仍按行元数据跳过已有同步版本与删除墓碑。

### 4.34 归属批查、容量恢复与大表对账

- `AuditSnapshot.ResolveOwners` 在同一个一致读事务内按块读取维表映射与边车归属。每块最多 100 个输入，重复键共享查找结果。标量子查询保留数据库对输入键的原生比较、排序规则和缺失值语义。行内容、归属及版本继续从同一视图读取。
- SQLite 驱动返回的 `database or disk is full (13)` 按可重试的容量故障处理。接收方保留原拉取位点，失败批次回滚，事件留待容量恢复后重试。相关回归使用独立恢复文件与数据库页数上限复现写入失败。
- 旧版差异桶接口的普通对账超限时按桶编号二分重试。新版节点间采用 4.36 的流式明细协议。混合版本回退至旧接口时沿用其响应限制。

### 4.35 优先推送触发器采集的已提交事件

- 常规 HTTP 推送通过 `NodeEngine.ReadPushBatch` 读取触发器采集已提交的 Outbox 批次，到达当前尾部时调用原采集和读取流程。快速读取前后校验配置版本。待激活配置存在或读取期间配置切换时，沿用原路径。
- Outbox 扫描复用原有路由、提交顺序保护和游标重置逻辑，HTTP 确认成功后持久推进连续位点。远端拉取入口、Binlog 源校验及水位轮询沿用各自的采集流程。

### 4.36 大表对账的流式明细与磁盘匹配

- 二阶段通过签名的 `POST /api/v1/sync/audit/rows` 分帧传输。单帧使用解压后字节预算。每端在一个一致读视图内扫描原生主键分页，按作用域投影数据，并在同一遍扫描内计算所有桶的摘要。完成帧须通过节点身份、哈希版本、桶摘要数量和已选桶行数检查。缺失完成帧或读取中断时对账失败。
- 发起节点将源端明细写入临时 SQLite 索引，按主键匹配目标流。匹配使用线上主键编码的字节顺序，兼容两端数据库的排序差异。正常完成或失败时释放读取事务并移除索引文件。每节点最多同时运行两个流式读取和两个比较任务，远端读流最长三分钟。原全量报告随实际差异规模增长，控制台分页路径见 4.37。
- 二阶段一致读视图发现之前未选中的桶产生差异时，重新读取全部桶一次。暂停复制的显式规则仍支持只读对账。滚动升级遇到旧节点时回退旧接口。缺口重建仍依赖一致读取以及核销前后的实例、配置与确认位点围栏。

### 4.37 高差异率报告的磁盘明细与服务端分页

- 单表和整库对账的 `paged: true` 路径返回准确的 `difference_counts` 与分桶摘要。发现差异时，把双方行哈希与原始 JSON 写入独立的临时 SQLite 文件，完成校验和提交后发布 `detail_id`。整库的差异表共享文件，索引按表、差异类型和线上主键排序。重读全部桶前清除当前表的试读结果。中断、配置变更或空间耗尽时清理未发布文件。
- 普通页最多 100 行，每行预览预算为 8 KiB。宽行按报告内行 ID 查询完整内容，保留 JSON 数字精度。浏览器只请求当前页并取消过时查询。后台差异巡检和缺口核销所用的摘要比较只统计差异。未传 `paged` 的对账接口保留全量响应，旧节点回退路径仍会加载旧桶响应。修复消费磁盘差异明细，见 4.38。
- 控制面最多并发生成 2 份和读取 4 份报告明细。单份报告文件限 1 GiB，已发布文件最多保留 16 份且合计限 2 GiB，先回收最早生成的文件。文件保留 15 分钟，可主动释放，正常停机时清理。该额度独立于 4.36 的主键匹配索引。

### 4.38 修复计划分批持久化与续跑

- 新建任务从一致读对账的磁盘明细逐条取差异，执行原有归属、删除证据与 CAS 计划规则，按方向暂存页面。单页最多 100 条，常规编码预算 1 MiB。超过该预算的单条事件独占一页，并继续遵守传输层单事件限制。发起节点在边车 `_sync_config_store` 中用同一事务发布任务清单与所有计划页。任务发布前的中断不会留下可执行的半份计划。
- 发起节点从持久检查点读取一页。执行前查询目标的事件回执和来源的当前摘要，沿用确定性事件 ID。目标提交后先持久化页结果，再补发所需的来源中继。中继成功后用一个边车事务把页载荷换成精简回执并推进检查点。提交回复丢失时通过目标事件账本识别已应用行。中继后检查点失败时按相同事件 ID 重试中继。配置版本与租约围栏继续生效。
- 结果统计保留精确总数。完成后用对账摘要复核，存在剩余差异时按页匹配已应用回执和磁盘差异键，算出准确的已验证行数。逐行回执最多预览 100 条并受字节控制，完整剩余差异通过分页对账查看。整库继续按外键顺序分阶段修复，历史缺口继续在既有位点围栏下核销。
- 老版本的内联计划首次续跑时整份读取一次，再与分页计划在同一事务内完成替换。新版分页清单保留阻断旧协调端误读的格式标记。已完成任务的逐页回执按 4.41 保留并归档。

### 4.39 边车库容量保护和未确认积压

- 告警与常规 GC 共用所有配置邻居的持久确认下界 `min(max(push, peer_pull_ack))`。离线和暂停的拓扑邻居仍参与计算。SQLite、MySQL、PostgreSQL 聚合下界之后实际保留的行数与最早入队时间，只读取聚合值。采样每 30 秒执行，容量与积压查询各限时 2 秒。Prometheus 抓取缓存结果，告警不依赖每小时 GC。
- SQLite 读取主库路径、页数上限和可复用页，Windows 和 Unix 上通过文件系统接口读取所在卷的可用空间。共置 MySQL/PostgreSQL 可配置所见卷的挂载目录。边车写入遇到数据库满盘或配额错误时保留原位点，容量错误按可重试处理。后续成功的采集、应用或快照批次可清除此写入压力状态。HTTP 收发返回 `503 SIDECAR_CAPACITY`，发送侧在进程内记录已知受压邻居，直到该邻居持久确认已追到 Outbox 尾部。
- 常规 GC 只回收已确认且过期的 Outbox。开启显式按天强清理时，本地探测失败、已知容量压力或已知邻居受压均暂停该分支。强清理事务开始和提交前复核状态，历史缺口和删除仍同事务提交。即便强清理中途暂停，应用回执与墓碑的清理时间仍受未确认事件保护。
- 受压时延后新的表级修复执行和分批续跑，已有任务沿用原 `repair_id`。增量仍按原批量和检查点重试。阈值、指标及恢复顺序见 [运维手册](04-operations-manual.md)，故障演练见 [TS-DOC-15](15-staged-production-hardening.md)。

### 4.40 旧备份恢复与 Outbox 续传缺口

- 三种数据库的常规及强制 Outbox 清理在每个分块事务内更新 `_sync_config_store(outbox_pruned_through)`，同时删除选定的行。水位取实际删除的最高序号，并单调记录。空 Outbox、源进程重启及清理中断均可沿用持久证据。
- 拉取请求低于同一邻居已经持久确认的拉取游标时，源端核对清理水位。升级前的清理没有该证据时，只有确认区间仍完整保留才继续。源端推送回执可以领先于健康目标的拉取游标，因此推送回执与拉取确认分别处理。
- 无法重放时数据面返回 `409 OUTBOX_REPLAY_GAP`，恢复节点持久登记源节点、源代际、恢复游标和清理边界。同一证据的重试保持同一缺口和修订号。缺口打开时，受影响链路的拉取位点保持在恢复游标，接收方暂停应用来自该源的常规推送，原有对账重建与快照路径继续可用。
- 重建逐表核对之后闭合缺口。续拉从已核对的边界请求，调用复核源代际并重查清理边界。基线核对绑定缺口修订号，结果区分当前状态恢复和历史完整性。在仅推送且没有持久拉取确认的链路上，旧备份还原需按运维手册先核对基线。

### 4.41 修复配额、临时文件与回执归档

- 发布事务先计入本任务清单、计划页及页回执的字节预算，再检查节点累计占额。整库各表和外键阶段的在存计划共享父任务额度。SQLite、MySQL 和 PostgreSQL 通过同一边车预算锁串行准入。超额回滚本次计划发布事务，在应用该计划的目标业务行之前返回。已入账的计划复用原检查点，配额下调后仍可续跑。升级前的计划按已有载荷计入节点累计额度。
- 建计划和复核都在节点专用工作目录申请独立临时预算。差异库和匹配索引均受 SQLite 页数限制，落盘计划受剩余字节限制。同节点同目录的本地进程共享预算。系统文件锁保护执行中的工作目录，正常退出时回收，进程崩溃遗留目录在下次申请工作区或 GC 时回收。
- 完成并通过复核的单表任务按数据库时间登记保留期限。整库分阶段任务的独立页在该阶段完成后登记。续跑中和仍需复核的表级任务保留计划与页回执。GC 每轮最多检查 16 个到期任务，在同一事务中删除页、释放原预留并保存终态摘要。原身份和摘要继续计入节点配额，整库还持久绑定父 ID 与原表集。到期后直接重试原表级 ID 返回 `410 REPAIR_RECEIPT_EXPIRED`，整库和缺口重建的内部恢复路径只读取归档摘要并按原流程复核。

### 4.42 边车库账号登录认证、三角色权限体系与深色液态玻璃控制台

- **边车存储与幂等迁移（`storage/auth_store.go`）**：SQLite、MySQL（兼容 5.6 767B 索引限制）与 PostgreSQL 统一新增 `_sync_users` 与 `_sync_sessions` 两张边车表（自动迁移版本：SQLite/PG Migration 3、MySQL Migration 4，`_sync_*` 前缀天然被业务表发现排除）。启动初始化控制面时在事务内执行 `EnsureDefaultAdmin`：仅当 `_sync_users` 为空时原子创建默认管理员（默认 `admin` / `Admin@123`，支持 YAML `console_admin_username` / `console_admin_password` 覆写），并设置 `must_change_password = 1`，已有用户数据时永不覆盖。密码采用 `golang.org/x/crypto/bcrypt` 加盐哈希（8~72 字节校验），会话令牌采用 32 字节安全随机数经 SHA-256 哈希后持久化至 `_sync_sessions`，支持反代同源与跨域直连部署以及主备共享边车会话。
- **鉴权中间件与防爆破（`console/auth_api.go`）**：彻底移除静态密钥 `console_token` / `console_readonly_token` 登录（旧配置保留字段解析并打印废弃告警，避免升级崩溃），保留最小权限 `console_metrics_token` 仅放行 `GET/HEAD /metrics`。提供 `GET /api/v1/auth/status`、`POST /api/v1/auth/login`、`POST /api/v1/auth/logout` 与 `POST /api/v1/auth/change-password`；登录采用 dummy bcrypt 缓解用户名枚举计时侧信道，连续失败 5 次自动锁定 15 分钟；`must_change_password=true` 账号仅放行 `/api/v1/auth/*`（访问业务接口返回 `403` + `code: "MUST_CHANGE_PASSWORD"`），改密成功后吊销旧会话并轮转签发新令牌；操作审计日志 `withAuditLog` 记录真实操作用户名与角色。
- **三角色 RBAC 与用户管理（`console/users_api.go`）**：
  - `admin`（系统管理员）：集群全量运维 + 独占 `/api/v1/users*` 用户生命周期管理（新增、编辑角色/状态/显示名、重置密码、解除锁定、删除）；后端原子守卫禁止删除或降权/禁用自己及最后一个启用的管理员，禁用/改角色/重置密码/删号立即清空该用户全部活跃会话；
  - `operator`（运维操作员）：可执行同步/规则/节点/工作台/冲突/对账/死信等集群操作，访问 `/api/v1/users*` 返回 `403`；
  - `viewer`（只读审计员）：仅允许只读 `GET/HEAD` 与 `/metrics`，禁止全部写操作、`/api/v1/users*` 与对账明细 `/api/v1/reconcile/reports/*`。
- **深色液态玻璃 UI（`frontend/src/styles/liquid-glass.css`）**：前端全站升级为 Dark Liquid Glass 视觉体系：双栏视差 `LoginPage`（含提交中变形光球遮罩）、首次强制改密 `ChangePasswordPage`、支持折叠与 `LiquidListIndicator` 平滑滑动指示器的毛玻璃侧边栏与底部账号卡、全站统一 `ThemeSelect` 液态玻璃下拉菜单、一体化玻璃表格行与胶囊模态框、`UsersPage` 用户权限管理页，以及其余 7 个核心页面与共享组件的深色对比度适配。

### 4.43 发布期零丢失加固（优雅停机排空、空规则原始采集保护、丢列观测与短复查）

- **独立进程优雅停机排空顺序（`cluster/manager.go`）**：`Manager.Close()` 改为先在锁内快照全部 `NodeAgent` 并释放锁，使用 `sync.WaitGroup` 并行调用 `agent.Stop()`（完整执行 5s HTTP/反向 WS/在途同步事务排空，且仅在本地写路径排空后才释放 `_sync_leader_lease` 租约），全部返回后再调用 `m.cancel()` 与关闭数据库连接，彻底修复此前先 `cancel` 父上下文导致停机排空与 HA 租约释放被瞬间打断的问题。
- **`trigger_outbox` 空规则暂停保护与孤儿触发器观测（`engine/engine.go`、`engine/batch_engine.go`）**：当 `trigger_outbox` 节点当前无任何已配置规则（`len(ruleByTable) == 0 && len(wildcardRules) == 0`，典型如以 `rules: []` 启动尚未收到集团下发配置的节点）时，`captureLocalChanges` 暂停轮询和删除 `_sync_raw_capture` 并置位 `rawCapturePausedNoRules`，避免误吞停机/重连窗口内由触发器捕获的本地写入，待 `HotReloadConfig` 恢复规则后自动追平；当存在已配置规则时，区分“显式禁用规则（静默消费）”与“无匹配规则的孤儿触发器表（按表累计 `rawCaptureUnmatchedDiscarded` 并打印 30s 限频 WARN）”。
- **`IGNORE_EXTRA_COLS` 丢列可观测性与 3 秒短周期复查（`storage/adapter.go`、`engine/engine.go`、`engine/batch_engine.go`）**：新增 `storage.FilterColumnsForTargetWithDropped` 返回稳定排序的被过滤列名，`filterTargetSchema` 累加 `schemaExtraColsDropped` 并打印 30s 限频 WARN；`cachedTableCols` 新增 `missingCheckedAt` 与 `defaultMissingColRecheckTTL = 3s`，当存在缺失列被丢弃时每 3 秒自动复查目标表结构（对无缺列的正常路径零额外开销），将目标滞后 `ADD COLUMN` 后的丢列恢复窗口从 30 秒压缩至 ≤3 秒。
- **启动配置漂移告警、`--check-config` 发布摘要、Ferry `/readyz` 与双平面指标（`engine/engine.go`、`cmd/treesync/main.go`、`server/node_server.go`、`console/console_api.go`、`ferry.yaml`）**：`resolvePersistedConfig` 在同版本启动 YAML 与 DB `cluster_config` 摘要不一致或高版本 `rules: []` 覆盖持久化规则时输出明确 WARN；`treesync serve --check-config` 校验通过后打印节点/采集/配置版本/规则数与发布提示（`enable_leader_lease=false`、`IGNORE_EXTRA_COLS`、`rules=[]`）；`ferry.yaml` 将 `treesync-group` 与 `treesync-node` 探针升级为 `/readyz`；数据面与控制面 `/metrics` 及 `NodeRuntimeStats` 同步暴露 `treesync_schema_extra_cols_dropped_total`、`treesync_raw_capture_paused_no_rules` 与 `treesync_raw_capture_unmatched_discarded_total`。详细审计与生产发布 SOP 见 [TS-DOC-17](17-release-zero-loss-audit-and-hardening.md)。

## 5. 演进变更同步日志（维护规范）

> **维护要求**：后续任何代码重构、新增协议/存储特性、调整算法或更换核心依赖时，须同步修订上方对应章节并在下表追加一条记录。

| 版本 | 日期 | 涉及模块 | 核心实现变更摘要 |
| --- | --- | --- | --- |
| **v1.0.0** | 2026-03 | 核心框架 | N 级树形双向同步引擎初版：物化路径、4 种非对称传输通道、触发器 CDC、HLC 与 5 种冲突策略、16 分桶 Merkle 对账、独立 React 控制台 |
| **v1.1.0** | 2026-04 | `storage`, `cdc` | 全版本数据库矩阵适配（MySQL 5.6~9.x / MariaDB / PG 10~17+）、独立 `meta_db` 边车隔离、MySQL/MariaDB 原生 ROW Binlog 零触发器采集 |
| **v1.2.0** | 2026-11 | `engine`, `server`, `transport` | 零丢失捕获/中继加固、`node_epoch` 防撞、Per-Peer 并发扇出与熔断器、复合主键全链路、动态插件注册表、后台 Merkle 自愈 |
| **v1.3.0** | 2026-12 | 全模块 | ① 批事务+Multi-Row UPSERT+8 分片并发+32 槽位 `_sync_tx_marker`+四合一单事务+二分毒丸隔离+WS 微批+GZIP 池化（跨库吞吐提升 29.5×~50.4×）；② DB 租约主备高可用 `LeaseGuard` + `/readyz`；③ 跳板机宕机自动降级、4 级连环宕机后代探活、局部半分区三角中继；④ 9 张边车表全量分块防锁表有界 GC（含 `$treesync_deleted` 墓碑与 SQLite `incremental_vacuum`）；⑤ 全量整库同步（`"*"` 通配符、自动主键探测、异构安全 DDL 翻译与 `OpDDL` 屏障、无特权外键分层回放、一键空库初始化与整库 Merkle） |
| **v1.3.1** | 2026-12 | `console`, `frontend` | ① 控制面新增 `GET /api/v1/cluster/runtime`（主备 HA、熔断、5 表 GC 统计、Outbox 积压与纳管表状态）、`POST /api/v1/gc/run`（手动触发分块 GC）与 `POST /api/v1/dlq/retry-all`（批量重试待处理死信），增强 `GET /api/v1/tables` 返回自动探测主键与通配规则覆盖关系；② Web 控制台全量补齐 v1.3.0 能力（整库 `*` 通配规则与安全 DDL 配置、一键扫描新表/新列、节点级一键整库初始化、单表/整库双模式 Merkle 对账、9 表 GC/HA 状态卡、复合主键与通配匹配修复）并完成深度易用性改造（侧滑抽屉/自定义确认弹窗取代 `window.confirm`、字段级交互合并仲裁器、字段差异高亮、全量搜索筛选、事件/死信 JSON 载荷检视与实时刷新启停控制） |
| **v1.3.2** | 2026-12 | `server`, `console`, `frontend`, `deploy`, `docs` | ① 对账引擎升级为全双向 `CompareNodes`/`RepairNodes` 与 `CompareWholeDatabaseBetween`/`RepairWholeDatabaseBetween`：自动以较深节点作为共享作用域防止反向对账误伤兄弟站，解除原控制面强绑定本地 `group-hq` 代理的限制（分公司/站级控制面可直接与可达上下级对账）；② 新增 `MERGE_KEEP_SOURCE` / `MERGE_KEEP_TARGET`（双向安全补齐、零误删）与 `SOURCE_WINS`（强制覆盖）三种修复策略并支持前端一键互换基准方向；③ 全控制台统一补齐顶部渐变进度条、表格/卡片骨架屏、耗时操作加载横幅与按钮旋转加载动画；④ 规则编辑器全 18 项字段与节点新增/编辑抽屉全 12 项字段统一接入可点击智能定位 `FieldHelp` 交互说明与实战举例弹窗（避免 `<label>` 包裹按钮导致的非按钮区误触）；⑤ 新增一站式建边车库/9表/用户授权 SQL 脚本（`deploy/sql/init-sidecar-{mysql,postgres}.sql`）与独立交互式文档页「节点上线指南」（`docs/website/onboarding.html` 及静态副本 `/docs/onboarding.html`，支持 L0/L1/L2+ 角色切换并一键生成下载定制 `.sql` 与极简 `node.yaml`） |
| **v1.3.3** | 2026-12 | `model`, `cluster`, `server`, `transport`, `console`, `frontend` | ① 引入统一节点三态健康模型（`online` / `paused` / `unreachable` + `configured_online` / `reachable` / `probe_error`），`GET /api/v1/topology/nodes` 与 `GET /api/v1/cluster/overview` 共享实时探活缓存，彻底消除节点清单页将防火墙不可达节点误显为「在线运行」以及大屏将不可达误显为「已暂停」的问题；② 修复 `POST /api/v1/topology/nodes/{id}/toggle` 与 `POST /api/v1/sync/trigger` 吞错假成功与串行超时卡顿：`PropagateConfigDown` 改为解锁后并行下发、`ReverseWSTunnel` 改为先 `syncWithPeer` 再建 WS 隧道（握手超时降至 4s）、`TriggerFullSyncReport` 跳过同轮已失败远端并回传错误列表；③ 新增 `POST /api/v1/topology/nodes/{id}/probe` 单节点即时探测与配置补推接口；④ 控制台拓扑图、节点清单、规则页与工作台全面适配三态展示、中文诊断原因提示与「重新检测连接」交互 |
| **v1.3.4** | 2026-12 | `storage`, `transport`, `server`, `console`, `frontend` | ① 优化 MySQL / PostgreSQL / SQLite 的 `QueryRows` 并新增 `QueryTablePage`（`storage/page_query.go`）：改用原生主键列排序与元组游标（`ORDER BY pk ASC` / `(c1, c2) > (?, ?)`）配合按 Schema `LogicalType` 强类型绑定，彻底消除 `ORDER BY CAST(pk AS CHAR)` 引发的大表全表扫描与 `Using filesort`；② 统一数据面 `/api/v1/sync/table/rows` 与控制面 `/api/v1/workbench/{nodeId}/tables/{table}/rows` 的分页协议（`limit` 20~200、`after_pk`、`pk` 走主键索引精查、`q` 5s 限流关键字检索、`max_cell_len` 512 字符预览截断、O(1) `total_approx` 行数估算），并新增单行未截断查询防编辑覆盖；③ 多节点数据工作台升级为每节点独立游标分页、按需勾选/折叠节点（默认跳过离线节点）、主键精查/关键字双模式检索、长字段自动拉取完整原值及错误内联展示 |
| **v1.3.5** | 2026-12 | `transport`, `engine`, `server`, `console` | ① 修复集团控制面代理执行任意两节点分桶对账修复时未向树中其他相关节点传播的问题：新增 `PeerClient.PushFrom` 透传真实逻辑来源 `fromNodeID`，防止分公司将集团代理误判为 `receivedFrom` 而拦截向上中继；② `OpRepairUpsert` 与 `OpRevokeDelete` 统一按规则可见作用域自动传播，并在 `ApplyBatch`/`applyShard` 支持 `evt.OriginNodeID == e.nodeID` 的零业务 DML `ORIGIN` 中继种子（`filterOriginRelaySeeds`），确保站→分公司、分公司→站、集团→分公司、集团→站、分公司→集团及广播表全部 6 种组合均可全树自动收敛且严格隔离兄弟站、保护 `exclude_columns`；③ 对账修复接口在存在修复行后自动触发有界同步波次加速收敛 |
| **v1.3.6** | 2026-12 | `model`, `engine`, `server` | ① 修复远端边车库重建或 Outbox 重置后，上游/邻居残留过期 `pull` 游标（`after_seq > 远端 max_outbox_seq`）导致容灾直连旁路拉取返回空集的问题：`PullResponse` 新增 `node_epoch` / `max_outbox_seq` / `cursor_reset`，`PullForPeer` 在 `max_outbox_seq > 0 && after_seq > max_outbox_seq` 时自动回拨至 `0`（严格兼容正常 GC 空表）；② `syncWithPeer` 拉/推循环持久化并比对 `peer_epoch:<peerID>`，远端 `node_epoch` 变更时先重置游标再更新代际并立即重拉；③ `handlePull` 改为拉取后校验 `after_seq <= max_outbox_seq` 方记录 `peer_pull_ack`，并在 `cursor_reset` 时通过 `ResetPeerPullAck` 清除历史被污染水位 |
| **v1.3.7** | 2026-12 | 全模块 | **全方位架构安全、可靠性加固与生产级 E2E 发布门禁**：① **一致性与引擎**：修复 `FIELD_MERGE` 合并后同源续写、HLC 未来时钟钳制与 `Logical` 溢出、256 条带行级锁消并发 TOCTOU、MVCC 并发写追踪与精确 `rawIDs` 删除、快照 `SnapshotHLC`、`RowFilters` SQL `NULL` 语义、`RetryDLQ` 中继、`MANUAL_REVIEW` 删除仲裁、`ShouldRouteToNeighborWithHops` 环路防护，并在 `filterTargetSchema` 新增未知列按需单次刷新（根治 `IGNORE_EXTRA_COLS` 在 `ALTER TABLE ADD COLUMN` 后 30s 缓存窗口静默丢列）；② **全链路 64 位整数保真、CDC 与存储**：在 `model/json_numbers.go` 与 `transport`/`server`/`console` 全面启用 `UseNumber()` + `int64` 归一化杜绝 64 位雪花 ID 被 `float64` 截断；MySQL Binlog 修复 `PK>=10^6`、启用 `UseDecimal` 与 8.0.20+ 压缩事务、多行事务尾行边界提交位点；修复 `NormalizeSafeDefault` DDL 注入、SQLite 下划线转义与 GC 索引、自动迁移 `_sync_schema_migrations`/`_sync_leader_lease`/`is_deleted` 索引并同步 11 表 DBA 脚本 `deploy/sql/init-sidecar-{mysql,postgres}.sql`；③ **高可用、两阶段 Merkle 与传输**：`LeaseGuard` 升级为 DB 原子 CAS + 数据库 UTC 时钟（MySQL 使用 `UTC_TIMESTAMP(3)` + `SELECT ... FOR UPDATE` 根治同秒续约 `RowsAffected()==0` 震荡）+ `leaderCtx` + `guardLeader`；两阶段 16 分桶 Merkle 与两阶段外键保序整库修复；`TunnelHub` 限队列/字节分帧/解耦消费/`peer_id` 校验；`Bastion` 主机指纹与 `--allow-targets` 白名单；GZIP 响应压缩与解压前认证头预检；④ **控制面安全、镜像与生产发布门禁 E2E**：新增可选双角色 Bearer `console_token`/`console_readonly_token`、可选 `tls:` HTTPS/mTLS、凭据脱敏、非 root `deploy/Dockerfile` 多端口/HTTPS `HEALTHCHECK` 与 `Dockerfile.fast.dockerignore`；全面改造并扩充 E2E 至 **128 项**（94 项 Linux `-race` 零竞态单测 + 20 项真多容器集群 E2E `E2E-01~19` + 14 项 7 数据库矩阵 E2E）并新增一键生产门禁 `scripts/run-release-gate-e2e.ps1` |
| **v1.3.8** | 2026-12 | `storage`, `cdc`, `engine`, `transport`, `server`, `cluster`, `console`, `frontend` | **冲突/死信/流水服务端分页、全控制台大规模渲染治理与后建表触发器自动自愈**：① 三库（SQLite/MySQL/PG）统一实现 `AuditQueryAdapter`（`storage/audit_query*.go`），为 `_sync_conflicts`、`_sync_dlq`、`_sync_outbox` 提供服务端 `WHERE` 检索、`LIMIT/OFFSET` 分页、`COUNT(*)` 统计及 `include_payload=0` 轻量投影（列表跳过大 JSON 载荷），并新增 `GET /api/v1/dlq/{nodeId}/{dlqId}` 与 `GET /api/v1/events/{nodeId}/{eventId}` 按需拉取单条完整详情（兼容旧无分页调用方）；② 修复 `ClusterConflictItem`/`ClusterEventItem` 嵌入式 `UnmarshalJSON` 遮蔽外层节点字段的问题；③ 前端新增通用 `<Pagination />` 组件，全面升级**冲突仲裁中心**（服务端分页/节点筛选/防抖搜索 + 已处理记录默认折叠）、**同步流水与异常队列**（双区独立服务端分页 + 轻量化列表 + 按需详情）、**一致性对账**（单表差异行与整库表列表分页检索）、**同步规则**（规则分页 + 表纳管面板搜索/筛选/限高滚动）、**节点清单**（状态过滤 + 分页）与**拓扑大屏**（>12 节点自动折叠 $N\times N$ 连通性矩阵并支持行搜索分页）；④ **后建表触发器自动自愈**：`TriggerOutboxCapture` 新增 `PendingTriggerHealer`（无锁 `atomic.Bool` 稳态零开销，记录配置时本地尚未存在的规则表），`NodeEngine.HealPendingCaptureTablesIfDue` 在 `SyncOnce`（5s 节流）、手动触发同步与后台巡检中自动探测手工后建表并补装触发器，同时修复 `DiscoverAndSyncLocalSchema` 对显式单表规则后建表（`prevSchema == nil`）遗漏重装触发器的缺陷 |

| **v1.4.0** | 2026-12 | `conflict`, `storage`, `topology`, `rules`, `model`, `engine`, `reconcile`, `transport`, `server`, `cluster`, `console`, `frontend`, `deploy`, `e2e` | **TreeSync 全托管零侵入数据归属体系与全链路审计加固（141 项全绿发布门禁）**：① **边车托管行级归属（`AUTO_ORIGIN`）**：SQLite/MySQL（兼容 5.6 767B 索引限制 `(table_name(64), owner_node_id(95))`）/PG 三库自动迁移并在 `_sync_row_meta` 新增索引列 `owner_node_id`（升级路径零错误，MySQL 8.0.20+/8.4/9.x 行别名 Upsert 显式限定目标表消除 `Error 1052` 歧义、PG `ON CONFLICT` 使用显式目标别名 `_ts_rm`），新规则零配置默认启用，本地建行自动绑定创建节点、上级修改沿袭原归属节点回推且严格隔离兄弟分支，并贯穿 Merkle 16 分桶对账（`ComputeScopedBucketsWithResolver`）、快照灌数（`SnapshotPage.RowOwners`）与冲突合并；② **维度表动态查表路由（`LOOKUP`）**：新增 `OwnerLookupConfig` 与 `storage.OwnerLookupAdapter`（400 键批量强类型查询 + 5 万有界 TTL 缓存 + 维度表变更即时失效 + 缺失/`NULL` 自动兜底边车归属 + 启动 YAML 标识符与必填校验），彻底解决万级 `site_id` 无需手工枚举与集团下发精准路由；③ **节点级统一业务编码（`TopologyNode.BizCodes`）与安全局部更新**：在节点配置中一处绑定机构/部门/标段编号（如 `["3313","325"]`），全库所有 `LOOKUP` 与 `COLUMN` 规则 O(1) 自动共享解析；`GET /api/v1/topology/nodes` 完整返回 `biz_codes`，`PUT /api/v1/topology/nodes/{id}` 引入 `NodeUpdateMask`（`UpdateNodeMasked`）确保局部更新不会误清 `bastion` 或 `allow_direct_failover`；④ **在线零侵入归属观测与调拨**：数据面/控制面工作台接口返回 `owner_mode` 与 `row_owners`，新增 `POST /api/v1/ownership/assign`（及数据面 `/api/v1/sync/ownership/assign`）支持仅更新边车 `owner_node_id` 并自动下发旧子树 `REVOKE_DELETE` + 新子树 `REPAIR_UPSERT`（对维度表已确定映射的 `LOOKUP` 行拒绝冲突调拨防脑裂，允许未映射兜底行与全部 `AUTO_ORIGIN` 行调拨），全链路规则拷贝统一改用 `DeepCopy()` 隔离并发引用；⑤ **前端与 141 项全量发布门禁 E2E**：升级节点配置页（`BizCodes` 管理）、规则编辑器（3 模式归属向导、维度表列下拉联动与查找表检索）、工作台（归属徽章与在线调拨弹窗）、11 表 DBA SQL 与交互式上线指南 `onboarding.html`；新增真实 6 节点 MySQL 8.4 `E2E-20` 与 PG 17 ↔ MySQL 8.4 ↔ MySQL 5.6 跨库零侵入归属矩阵用例，全量发布门禁扩充至 **141 项**（105 项 Linux `-race` 单测 + 21 项真容器集群 E2E + 15 项 7 数据库矩阵 E2E） |
| **v1.4.1** | 2026-12 | `hlc`, `storage`, `cdc`, `engine`, `reconcile`, `transport`, `server`, `cluster`, `console`, `cmd` | **三高（高性能 · 高并发 · 高可靠）阶段一深度止血与数据安全加固**：① **清零致命崩溃与数据竞态**：修复 `NodeEngine` `colCacheMu` 过早解锁浅拷贝 `checkedMissing` 与 `cluster.Manager` 独立模式直接共享原地修改 `root.Engine.Config()` 两处不可恢复 Map 崩溃，修复 `HotReloadConfig` 版本竞态与 `ensureLocalRuleAndTriggersAfterDDL` 锁内 I/O；`PeerClient` 关键配置与 `directClient` 原子化（消除热路径 `bastionMu` 独占争用并修复 `SetTLSConfig` 泄漏 `bastionDialers`）；全仓统一 `e.Clock()`、`mysql_binlog` 改用 `DeepCopy()`；修复 `UpdateNodeMasked` 丢弃 `db.schema`/`db.meta_db` 及节点增删回滚泄漏；② **消除三库连接池自死锁与 3× MySQL RTT**：PostgreSQL/MySQL 在 `BeginTx`/`Conn` 前预热列与主键类型消除饱和自死锁，SQLite `GetTableSchema` 先关闭 `fkRows` 再查引用表主键消除隐式外键单协程死锁；MySQL DSN 默认启用 `interpolateParams=true`（单条参数 SQL 3 RTT → 1 RTT）并加固 `@treesync_applying = NULL` 2s 超时清理与坏连接销毁；③ **RPO=0、原子中继与二分隔离防脏写**：`outboxWriteTracker` 新增 `completedGen` 与 `Snapshot()` 双快照守卫（消 `PullForPeer` 先读后查漏事件、严格向上报错并新增闲时零扫表短路），全仓改用 `withOutboxWrite` `defer` 防 panic 永久死锁；`OpDDL` 与 `AssignRowOwner` 原子落盘、`knownSchemas` 延后更新、`RetryDLQ` 支持 `OpDDL` 与 `PENDING` 防重放；`IsTransientDBError` 补全 `context.Canceled`/Windows TCP/`pgx`/磁盘满并限制 `Error 1205` 重试放大；`commitPreparedWithBinarySplit` 对已隔离 `(table, pk)` 后续同键事件基于实时库态重算杜绝毒丸状态泄露；④ **全链路优雅停机与 HA 防误降级**：控制面 `ListenAndServe` 阻塞等待 `srv.Shutdown` 排空、`TunnelHub.Shutdown` 按 `sync.WaitGroup` 排空 `applyLoop`（`readLoop` 非阻塞投递防 Pong 断连、`SetPingHandler` 加锁）、`NodeAgent.Stop()` 先停新调度给在途提交宽限期且仅在排空后释放租约、`LeaseGuard` 单调自熔断/安全宽限/`SetTTL` 原地更新防 `/sync/trigger` 取消剥夺主节点、`main.go` 清理启动后跳过 `defer` 的 `log.Fatalf`；⑤ **数据一致性 P0 与 `/api/v1/tables` 提速**：主键列 `UPDATE` 自动拆分为 `OpDelete(oldPK)` + `OpInsert(newPK)`、`ApplyBatch` 完整排空 `_sync_raw_capture` 并与本地采集对齐 `captureMu → applyKeyLocks`、超界未来 HLC 拒收入 DLQ 防永久冻结、`LOOKUP` 查表错传播且禁祖先级联泄露、Merkle 目标侧物理盘点（`ComputeScopedBucketsForNode`）暴露幽灵行、`AUTO_ORIGIN` 存量无元数据行防 `SOURCE_WINS` 误删；MySQL/PG 实现 `BatchTableSummaryAdapter.ListTableSummaries`（`GET /api/v1/tables` 881 SQL → 2 SQL + 10s 缓存） |
| **v1.4.2** | 2026-12 | `model`, `rules`, `conflict`, `storage`, `engine`, `reconcile`, `transport`, `server`, `cluster` | **三高（高性能 · 高并发 · 高可靠）阶段二：高并发与高性能倍增包**：① **消除并发锁竞争与数据库死锁**：`applyKeyLocks` 扩容至 4096 槽位并采用独立种子 + Murmur3 雪崩哈希彻底正交于 8 分片、`postCommitActions` 将钩子/日志/冲突关闭移出锁外、`ResolveManualConflict` 先加行锁再复检防并发双裁决；新增节点级并发分片信号量（按 `DBMaxOpenConns×60%` 限流）、批量单次 `Clock.Update(maxHLC)`、`CaptureLocalChanges` 可线性化并发合并与独立 `schemaDiscoverMu` 解耦表结构扫描；MySQL 仅在 `mysql_binlog` 模式且于 `COMMIT` 前微秒级写 `_sync_tx_marker`（`trigger_outbox` 零开销），MySQL/PG 统一边车写锁序、业务 UPSERT/RowMeta 按 B-Tree 主键升序排序去重并移除 `_sync_raw_capture` 死索引；② **O(1) 零分配路由与热点内存 Outbox 环形缓冲**：新增 `rules.ShouldRouteEventToNeighbor`/`NodeInEventScope`/`IsNodeInRawScope`（127,568 组合 100% 等价 + 0 allocs/op），三库批写回填真实 `SeqID` 并落地 8,192 槽位 `outboxRing`（多节点扇出热拉取免扫表与免 JSON 反序列化，空洞自动无缝回退 DB），`onOutboxHook` 零隧道 O(1) 短路；③ **编解码提速、WS 压缩去双发与游标合并**：JSON 规范化跳过未变标量写回、GZIP 切 `BestSpeed` 并池化解压缓冲、`TunnelHub` 开启帧压缩并接入带 `connGen` 的 `SetOnAckBatch` 双向消除 `reverse_ws_tunnel` 周期 HTTP 重复传输；`syncWithPeer` 游标读取外提且合并空窗口写入、`RecordPeerPullAck` 热缓存直写；④ **批量读行/删行、精简写放大与 O(1) 健康统计**：三库实现 `BatchRowLookupAdapter.BatchGetRowsByPK` 消除 `FIELD_MERGE`/冲突 N+1 查行，MySQL/PG 补齐单主键连续 `DELETE IN(...)` 批删、2MB 单语句字节预算与 `scanDynamicRows` 缓冲复用；非 `FIELD_MERGE` 规则省略宽表 `ColStamps` 写放大并支持无缝切换降级、`ProjectColumns` 与 `conflict.go` 提速至 O(C)、`/health` `AppliedCount` 60s 缓存+实时增量、`pendingConflicts` 原子守卫；⑤ **双代查找缓存与 O(1) 内存流式 Merkle 一阶段**：维度查找缓存升级为 25K×2 双代轮转 + 5s 负缓存 + 按行精准逐键失效；Merkle 一阶段采用 256 位模加多重集合交换哈希，实现恒定 <4KB 内存、跨排序规则一致且与二阶段逐比特对齐 |
| **v1.4.3** | 2026-12 | `model`, `cdc`, `conflict`, `storage`, `engine`, `reconcile`, `transport`, `server`, `cluster`, `console`, `cmd` | **三高（高性能 · 高并发 · 高可靠）阶段三与全量对抗自审加固（152 项后端单测 + 36 项真容器 E2E）**：① **MySQL Binlog 生产级防丢行与 HA 备机门控**：`binlogTxProcessor` 新增 `HandleEventErr`（列元数据瞬态故障暂停推进并指数退避重试，压缩事务内单表删除不回滚同事务健康表）、表名大小写归一化、4 段确定性 `SourceEventKey`（`<file>:<effPos>:<evSeq>:<rowIdx>` 消除 MySQL 8.0.20+ 压缩事务同 `LogPos` 碰撞）、校验 `@@binlog_row_image=FULL`、`resolveStartPosition` fail-closed 且仅在 `StartSync` 成功后落盘初始位点、`Ack` 校验 `streamGen` 防降备倒退位点、`SetMaxBuffer` 扩容唤醒 `spaceCond`；新增 `HACaptureController`、`OnHALeaderChange` 互斥串行与备机零拉流门控；② **真 HA 独立租约池与安全边界加固**：MySQL/PG（含 `pg` 别名）开启 HA 时开辟独立 2 连接 `leaseDB` 池，`guardLeader` 覆盖 `/sync/pull` 与 `/sync/config/apply`，控制面 `withLeaderGuard` 拒绝热备写操作返回 `503` 并记录 `withAuditLog`；`VerifyPeerCertIdentity` 严格 fail-closed 且防御 SPIFFE 信任域主机名伪造，`BuildTLSConfigs` 强制 `verify_peer_identity` 依赖 `enabled+client_auth`，`whole_db_ops` 接入 `verifyInbound` 双密钥校验，`/sync/table/rows` 先鉴权再查规则防表名探测；③ **引擎、存储与传输深度缺陷清零**：修复 `FetchScopedSnapshotPageWithResolver` 过滤表满页早停误置 `HasMore=false` 丢尾行、`FieldMergeResolver` 精简元数据迁入 `FIELD_MERGE` 回填 `localMeta.LastHLC`、`comparePKAny` 混合字符串严格弱序、MySQL/PG/SQLite 批写仅 `tx.Commit()` 成功后回填 `SeqID` 且 MySQL 动态步长校验防 Galera 乱序、SQLite `INSERT OR IGNORE` 误返旧 `rowid` 与 `ExecDDL` 清 `pkTypeCache`、`ApplySnapshotPage` 缺失表报错并推进 `Clock`、`ownership` 读/失效代数防幽灵键复活；修复 `SyncOnce` 取消泄漏 `syncSem`、`TunnelHub.ResumePushIfCaughtUp` 严控追平后恢复与停机 `closeGraceful()`、`PeerClient` 拒绝 3xx 假成功与 `tlsConfig.Clone()` 防 HTTP/2 竞态、`BastionDialer` 不因单调用取消/通道拒连误杀共享 SSH、`PeerCircuitBreaker.ReleaseHalfOpen` 防 `HALF_OPEN` 假冻结 30s；④ **全链路 Prometheus 观测与文档/SQL 统一**：三库实现 `DBPoolStatsAdapter`，`/metrics` 与 `/api/v1/cluster/runtime` 完整暴露连接池、环形缓冲、WS 去重/丢帧、HA Fencing Term、熔断与分片共 10 项指标，同步修正 11 表 DBA 脚本、`Dockerfile.fast`、`binlog-row-image=FULL` 与全量活文档 |
| **v1.4.3+** | 2026-12 | `model`, `engine`, `transport`, `server`, `cluster`, `console`, `frontend` | **拓扑大屏升级、遥测口径治理与第一批同步可靠性加固（TS-DOC-10 批次一）**：① **精准遥测与局部旁路对齐**：`NodeEngine` 同步延迟升级为 64 样本滑动窗口 + `60s` 离群过滤，新增 `latency_samples` 与控制面单机计时 `probe_rtt_ms`；`Manager.Overview()` 纳入局部半分区 `ActiveBypassTargets()` 旁路连线并对齐受阻主链路与 `failover_active`；② **配置发布一致性与 `CONFIG_STALE` 防丢数**：`HotReloadConfig` 改为先落盘（fail-closed）再安装采集与切换内存；`ApplyBatch` 校验 `evt.ConfigVersion > localCfg.Version` 返回 HTTP `409 CONFIG_STALE`（不写 `RULE_DISABLED` 幂等、WS 拒发 `ack`、豁免熔断器，`syncWithPeer` 自动补推最新配置并重试）；规则增删与配置同步返回含 `config_digest` 的逐节点发布结果并新增 `GET /api/v1/topology/config/publish-status` 与前端一键重试；③ **真实修复计数与确定性幂等**：`deliverRepairEvents` 汇总真实 `PushResponse`（含 `KeptLocal`），拆分 `planned/applied/skipped/dlq` 与显式 `verified`/`verify_status`/`verify_error`（复核失败不再静默返回旧报告），基于 `repair_id` 派生确定性 `EventID` 支持安全重试；④ **拓扑交互重塑**：`TopologyGraph` 升级为 DFS 子树感知 Tidy Tree、对称容灾弧线、双向流光粒子、动态图例筛选、血缘高亮、缩放/全屏及「大屏暗黑 / 清透浅色」双主题 |
| **v1.4.3+ (批次二)** | 2026-12 | `model`, `reconcile`, `storage`, `cdc`, `engine`, `transport`, `server`, `cluster`, `console`, `frontend` | **第二批同步可靠性深度加固（TS-DOC-10 批次二）**：① **Merkle v2 类型感知行哈希与自动降级协商**：新增 `HashProjectedRowV2` + `ColumnTypeMap`，数值列跨库归一化尾零而文本列原样保留精度（精确识别 `"1.10"` vs `"1.1"`），长度前缀编码彻底隔离 `SQL NULL` 与 `"<NULL>"` 及分隔符碰撞，`CompareNodes` 自动协商 `v2` 并在混合版本节点对平滑回落 `v1`；② **修复目标侧 CAS 防并发覆盖与墓碑防复活**：对账修复事件携带 `ExpectedTargetHash`/`ExpectedAbsent`/`ExpectedHashVersion`，接收端行锁内校验实时行态（并发直写保护跳过计入 `concurrent_skipped`、不污染幂等表、不中继脏修复，多跳中继自动剥离 CAS 字段）；新增数据面 `POST /api/v1/sync/row-meta/batch`，双向 `MERGE_KEEP_*` 回补前查验源端 `$treesync_deleted` 墓碑（计入 `tombstone_protected_count`）杜绝已删行复活；③ **持久化历史缺口追踪与前端可视化告警**：零迁移复用 `_sync_config_store(history_gaps)` 持久记录 `BINLOG_PURGED` 与 `OUTBOX_FORCE_PRUNED` 缺口，新增数据面 `/api/v1/sync/gaps(/resolve)`、控制面联邦 `GET /api/v1/cluster/gaps` / `POST /api/v1/cluster/gaps/{nodeId}/{gapId}/resolve` 与 `treesync_open_history_gaps` 指标，拓扑大屏浮标/横幅与对账页全面透出缺口告警、对账重建引导与保护计数 |
| **v1.4.3+ (批次三)** | 2026-12 | `model`, `storage`, `cdc`, `reconcile`, `engine`, `transport`, `server`, `cluster`, `console`, `frontend` | **第三批同步可靠性基础实现（TS-DOC-10 批次三）**：① **同版本配置摘要冲突校验与发布持久化**：提取 `model.ComputeConfigDigest` 与 `ConfigConflictError`（同版本同摘要幂等跳过，同版本异摘要返回 HTTP `409 CONFIG_CONFLICT` 且豁免熔断器），`ApplyConfigReceipt` 透传逐节点 `activated_at`/`persisted_version`/`config_digest`，`LatestPublishReport` 持久化于 `_sync_config_store(last_config_publish)` 跨重启保留；② **离线规则收紧跨版本积压保护**：`PullForPeer` 与 `ApplyBatch`/`applyShard` 新增 `reEvaluateEventUnderActiveRule`，对 `evt.ConfigVersion < cfg.Version` 积压事件按最新规则重算 `MatchesRow` 与 `SUBTREE_ROUTED` 归属（过滤/禁用记 `SCOPE_FILTERED`，归属迁出或广播收紧自动向旧分支合成确定性 `OpRevokeDelete` 清理旧副本且绝不重创）；③ **复合主键分隔符安全 v2 编解码**：新增 `storage.EncodePKValues`（常规键 100% 保持 `a|b` 兼容，含 `|` 或 `ts2:` 前缀自动切换长度前缀 `ts2:<len>:<val>` 消除碰撞并统一覆盖触发器/Binlog/Watermark/分页/Merkle）；④ **可断点续跑历史缺口重建任务**：新增 `GapRecoveryJob` 持久化于 `_sync_config_store(gap_recovery_jobs)`、`Manager.RebuildHistoryGap`（外键有序逐表校验+落盘检查点+重启续跑+墓碑防复活+仅全部核对一致后以 `current_state_verified=true, history_complete=false` 双结论自动核销）及 `POST /api/v1/cluster/gaps/{nodeId}/{gapId}/rebuild` / `GET /api/v1/cluster/gaps/jobs` 与大屏一键断点重建交互 |
| **v1.4.3+** | 2026-12-05 | `engine`、`storage`、`cdc`、`cluster`、`server`、`console` | **TS-DOC-10 复验修复**。真实配置回执与存量归属迁移、行条件事务化、实际清理证据、历史重建分页续跑和游标复核、旧复合键消歧与修复任务重试。 |
| **v1.4.3+** | 2026-12-05 | `engine`、`storage`、`cluster`、`server` | **TS-DOC-10 补充复验修复**。规则切换使用上次采集归属定位待撤回副本，历史缺口重建绑定实际链路，MySQL 修复限定写入主键，单表与整库持久化 `NOOP`。 |
| **v1.4.3+** | 2026-12-05 | `model`、`engine`、`e2e`、`scripts`、`deploy` | **发布候选验证加固**。修复含跳板机凭据的配置重启摘要，隔离数据库矩阵边车，强化巡检断言。以候选生产镜像运行集群，保存必跑测试结果与产物标识。 |
| **v1.4.4** | 2026-12-06 | `model`、`storage`、`cdc`、`engine`、`transport`、`server`、`cluster`、`console`、`frontend`、`e2e` | **生产就绪度 7 项专项加固（TS-DOC-11）**：① MySQL 含二级唯一键表的正常同步与批量回放全面改走主键锁定读 `execMySQLPKBoundUpsert`，杜绝 `ON DUPLICATE KEY UPDATE` 误改他行；② 触发器热重载跳过未变表，MariaDB 用 `CREATE OR REPLACE`、MySQL 5.7.2+ 用双槽影子切换 + 重叠捕获去重、PG/SQLite 单事务替换，消除热切与 `ALTER TABLE` 漏捕获窗口；③ `WatermarkPollCapture` 改为显式 `Ack` 驱动 + `_sync_config_store(watermark_poll_checkpoint)` 持久化 + 确定性 `SourceEventKey` 幂等防重启重放；④ MySQL 写入值转换改为按目标列类型与 DSN 时区精确处理（保护文本列 ISO 字符串原样），`DiffTableSchema` 新增字段缩窄检测并在初始化写入前拦截；⑤ 新增 `POST /api/v1/sync/bootstrap-preview`，支持按规则作用域初始化、`config_version` 409 冲突保护、`PARTIAL_SUCCESS` 与一键重试失败表；⑥ Pull/Push 按含协议信封的 HTTP 字节预算自动拆批与 413 缩批，单条超限返回结构化 `OversizedEventError` 透出 `/api/v1/cluster/runtime` 且不误熔断、调大上限续传；⑦ 冲突/死信/流水联邦查询统一返回逐节点覆盖度 `QueryCoverage` 与统计口径，前端展示覆盖横幅与单节点不可达提示。 |
| **v1.4.4（DOC-11 补强）** | 2026-12-06 | `storage`、`cdc`、`engine`、`transport`、`server`、`e2e` | 按主键保护外部变更后的 MySQL 唯一索引，触发器在数据库内完成接管，水位采集持久化待确认批次，TIMESTAMP 保存实际时刻。收紧初始化范围和预检查、无提示 413 重试、联邦分页覆盖判定，并将 DOC-11 真库用例列入发布门禁。 |
| **TS-DOC-13** | 2026-12-06 | 控制面、数据面、HA、CDC、构建与验收 | 补齐授权、回执、租约任期、配置单调性、跨时区采集和水位轮询，固定候选源码与依赖并纳入回归门禁。 |
| **控制台操作改进** | 2026-12-06 | `console`、`cluster`、`engine`、`frontend` | 规则场景与版本化发布预览、节点接入进度、共享存量初始化预检及异常上下文跳转。 |
| **发布前配置校验** | 2026-12-06 | `cmd/treesync`、部署配置 | 集团后端由 Ferry 注入控制台管理员令牌。增加 `serve --check-config`，复用启动校验并在连接数据库前退出。 |
| **容灾旁路提示修正** | 2026-12-07 | `frontend` | 按活跃旁路展示受影响链路和接管节点，区分节点不可达、暂停和主链路中断。 |
| **拓扑大屏默认选中节点** | 2026-12-07 | `frontend` | 按部署地址或节点 ID 确定默认高亮，支持通过 `config.js` 的 `localNodeId` 指定节点。 |
| **v1.4.5** | 2026-12-08 | `hlc`、`model`、`engine`、`transport`、`server`、`cluster`、`console`、`cmd`、`frontend` | **安全与可靠性 6 项专项加固（TS-DOC-14）**：① 全面移除控制面 URL `?token=` 鉴权并新增最小权限 `console_metrics_token`（仅允许 `GET/HEAD /metrics`），前端改为 Header 拉取弹窗查看/导出指标；② `ApplySnapshotPage`（批写与逐行双路径）落盘前校验 `SnapshotHLC` 未来漂移，超界返回 `400 SNAPSHOT_CLOCK_DRIFT` 零污染；③ 重构 `Manager.Overview()` 并行探活为切片槽位+单协程归并消除并发 map 写崩溃；④ 为 12 类数据面管理写端点增加短时间窗（默认 `±5m`，`admin_write_max_skew_sec`）与 `X-TreeSync-Request-ID` HMAC 绑定及有界幂等重放/409 冲突拦截（保留 `/push`、`/pull` `±24h` 离线容忍）；⑤ 节点新增/编辑/删除统一返回并持久化逐节点 `publish` 回执，节点页与规则页共享 `ConfigPublishBanner`；⑥ 引入结构化 `PolicyBlockedError` 与 `policy_restricted` 四态模型及观测视角字段，精准区分防火墙策略受限与真实宕机。 |
| **v1.4.5（DOC-14 复核整改）** | 2026-12-08 | `transport`、`server`、`storage`、`cluster`、`console`、`frontend` | 统一管理写路由与验签方法。使用双签名支持分批升级，以共享边车事务占位保存幂等回执。分离主链路状态与旁路激活条件，拒绝跨角色重复令牌，并对齐二进制版本。 |
| **v1.4.5（数据路径复审整改）** | 2026-12-08 | `cdc`、`engine`、`storage`、`console`、`frontend` | 保护快照目标行和实时仲裁结果，统一 `LOOKUP` 迁移归属与死信重试校验。Binlog 按历史列定义解码，水位缺列报错。工作台改用服务端主键并校验查询归属和完整行。 |
| **TS-DOC-15 第一阶段** | 2026-12-08 | `engine`、`storage`、`hlc`、`server`、`transport`、`e2e` | 按采集进度保护确认位点，随事务持久化 HLC 上界，合并人工冲突入队、幂等领取及同源重复项裁决。 |
| **TS-DOC-15 第二阶段首批** | 2026-12-08 | `cdc`、`engine`、`storage`、`e2e` | 持久位点无效或新起点落库失败时暂停 Binlog 采集。热备在晋升时读取并回填 HLC 上界，新增真库位点和多页一致读专项。 |
| **TS-DOC-15 在线快照** | 2026-12-08 | `server`、`transport`、`engine`、`model`、`storage`、`reconcile`、`e2e` | 推送和拉取使用固定源端读取视图，保留行版本和现有增量位点，限制会话资源；下级配置滞后时先激活同版配置，再重试原页。 |
| **TS-DOC-15 Binlog 源实例保护** | 2026-12-08 | `cdc`、`storage`、`engine`、`e2e` | 位点绑定源身份。同源重连保留已入队事务，异源或越界位点停止采集，采集事务、位点落库与恢复核验都核对实际连接。 |
| **TS-DOC-15 MySQL 直接 Upsert 并发** | 2026-12-08 | `storage`、`e2e` | 新主键插入避免预先锁同一索引间隙。保留并发同主键更新及次级唯一约束检查。 |
| **TS-DOC-15 Binlog 采集就绪** | 2026-12-08 | `cdc`、`engine`、`server`、`cluster`、`console`、`transport`、`frontend`、`e2e` | 就绪探针区分数据库连通性和采集状态。数据面返回可重试错误并保留确认位点，全树同步列出未完成节点。 |
| **TS-DOC-15 Binlog 确认事务校验** | 2026-12-09 | `cdc`、`e2e` | 确认位点附带事务原始事件校验。启动和断线重连核验日志内容，拒绝同 UUID 下复用旧坐标的不同事务。 |
| **TS-DOC-15 独立 Binlog 恢复水位** | 2026-12-09 | `cdc`、`storage`、`engine`、`server`、`cmd`、`e2e` | 可选 SQLite 水位独立于源备份，按待确认、源位点提交、已确认三步推进。识别完整旧备份回退，并在中断后按真实位点对齐状态。 |
| **TS-DOC-15 MySQL GTID 确认点** | 2026-12-09 | `cdc`、`e2e` | 按物理事件边界收集 GTID。完整事务确认后同时保存位点、事务摘要及 GTID 前缀。使用真实确认点验证替换库续流和缺历史拒绝。 |
| **TS-DOC-15 MySQL GTID 行事件键** | 2026-12-09 | `cdc`、`engine`、`server`、`e2e` | 持久化启用边界并保留存量事务事件键。验证不同物理日志位置的部分入队事务去重，以及停写后旧源写入拒绝。 |
| **TS-DOC-15 MySQL 离线换源准备** | 2026-12-09 | `cmd/treesync`、`cdc`、`engine`、`e2e` | 持久化冻结水位及目标身份，阻止普通启动越过准备状态。复验双方连接池、GTID 和边车后可安全取消准备并回到原确认点。 |
| **TS-DOC-15 MySQL 接管提交** | 2026-12-09 | `cmd/treesync`、`cdc`、`storage`、`engine`、`e2e` | 根据实际日志验证替换库的物理起点和待采行变更，记录有条件的位点迁移并支持中断恢复。 |
| **TS-DOC-15 MySQL 主备源身份围栏** | 2026-12-09 | `storage`、`server`、`engine`、`e2e` | 将物理实例身份绑定到持久租约和操作上下文，拒绝误连库上的租约、读写和 DDL。 |
| **TS-DOC-15 MySQL 跨实例租约授权接管** | 2026-12-10 | `cdc`、`storage`、`cmd/treesync`、`e2e` | 在目标事务中安装检查点并抬高租约任期。通过可重试的授权发布恢复目标主备与 GTID 续流。 |
| **TS-DOC-15 按邻居独立调度** | 2026-12-10 | `server`、`e2e` | 后台按空闲邻居轮转调度，与显式同步共享并发与排他名额。通过断线追平压测对比每轮批次数。 |
| **TS-DOC-15 PostgreSQL 快照批量检查** | 2026-12-10 | `engine`、`storage`、`e2e` | 将目标缺失主键检查合并为分块查询，保留外部写入隔离与整页原子提交。 |
| **TS-DOC-15 PostgreSQL 快照同表并发** | 2026-12-10 | `storage`、`e2e` | 合格页面按物理主键插入并用实际返回行过滤边车回执，其他页面按原保护锁检查。 |
| **TS-DOC-15 归属批查、容量恢复与大表对账** | 2026-12-10 | `storage`、`server`、`e2e` | 一致读归属分块，SQLite 容量故障保留位点，普通对账超限时按差异桶拆分重试。 |
| **TS-DOC-15 已提交事件优先推送** | 2026-12-10 | `engine`、`server`、`e2e` | 触发器采集链路先推送已提交的 Outbox，再于尾部触发采集，保留配置和持久确认位点校验。 |
| **TS-DOC-15 大表对账流式明细** | 2026-12-10 | `reconcile`、`transport`、`server`、`e2e` | 一致读流式传输，临时磁盘匹配主键，校验完成帧和行数，滚动升级保留旧接口。 |
| **DDL 并发应用互斥与重复列幂等修复** | 2026-12-10 | `storage`、`engine` | `applyDDLEvent`、`ApplyRemoteTableSchemaDetailed` 与 `ApplyRemoteAddedColumns` 接入 `schemaDiscoverMu` 与后台表结构扫描串行互斥，消除双通道并发 `ADD_COLUMNS` 引发的 MySQL 1060 竞态及半途误发现广播；新增 `storage.IsDuplicateColumnError` / `IsTableAlreadyExistsError` 二次自省复核幂等放行，防止外部并发加列导致后续列中断漏加。 |
| **DDL 增/改/删全链路加固（TS-DOC-16）** | 2026-12-10 | `model`、`storage`、`engine`、`server`、`docs` | ① **本地触发器全场景自愈**：`DiscoverAndSyncLocalSchema` 对任意列删改/主键变更均重建本地触发器并刷新 `knownSchemas`（消除 MySQL/SQLite `DROP COLUMN` 后 `Error 1054` 卡死），清理已删表缓存，并通过 O(1) `TriggerCoverageInspector` 自动重装 `DROP TABLE` 后重建或误删丢失的触发器；`NeedsLocalSchemaWatch()` 覆盖全部 `trigger_outbox` 节点；② **同构 MySQL 类型与索引保真**：新增 `SourceDriver`、`SourceAwareSchemaDDLAdapter` 与 `sanitizeMySQLNativeType` 无损保留 `MEDIUMTEXT`/`LONGTEXT`/`UNSIGNED`/`DATETIME(fsp)`/`ON UPDATE`/`ENUM`/`SET`/`BINARY`，补齐 `SUB_PART`/`INDEX_TYPE`/函数索引跳过/`TEXT/BLOB` 前缀防 `1170` 与生成列过滤防 `3105`；③ **安全无损扩宽 `MODIFY_COLUMNS`**：新增 `IsSafeColumnWidening` 与 `SchemaModifyAdapter`（MySQL/PG），支持严格无损扩宽幂等广播且接收端二次校验防乱序缩窄；④ **DLQ 去重与锁治理**：`RetryDLQ` 调用 `applyDDLEventNoQuarantine` 杜绝失败重试克隆重复死信，`DiscoverAndSyncLocalSchema` 改为解锁后触发 `fireOutboxHook`；沉淀 `docs/16-ddl-audit-and-hardening.md`。 |
| **TS-DOC-15 大量差异报告分页** | 2026-12-11 | `server`、`cluster`、`console`、`frontend`、`e2e` | 流式写入报告差异，准确计数，按表、类型和主键分页，宽行按需读取，限制临时文件的生命周期和容量。 |
| **Go 构建安全补丁** | 2026-12-11 | `backend`、`deploy`、`scripts` | 模块与镜像同步升级至 Go 1.27.5，更新 `golang.org/x/net` 至 v0.64.0，沿用候选镜像内二进制扫描。 |
| **TS-DOC-15 修复计划分页与断点续跑** | 2026-12-11 | `server`、`storage`、`console`、`frontend`、`e2e` | 逐页构建与持久化修复计划，保存目标回执后执行中继，原子推进页检查点，复用旧计划事件 ID，限制修复结果内存。 |
| **TS-DOC-15 边车容量与未确认积压** | 2026-12-11 | `engine`、`storage`、`server`、`transport`、`console`、`e2e` | 独立采样未确认 Outbox 和边车容量，容量故障保留持久确认点，暂停显式强清理和表级修复。 |
| **TS-DOC-15 旧备份续传围栏** | 2026-12-11 | `engine`、`storage`、`server`、`transport`、`cluster`、`console`、`frontend`、`e2e` | Outbox 删除与清理边界原子提交，识别拉取游标回退后的不可重放区间，持久登记缺口并在核对基线后恢复续传。 |
| **TS-DOC-15 修复配额与回执归档** | 2026-12-11 | `storage`、`server`、`console`、`e2e` | 事务内限制单任务和节点累计载荷，独立约束临时目录并回收孤儿，终态回执到期归档并保留原 ID 的幂等保护。 |
| **正式账号登录、三角色 RBAC 与深色液态玻璃 UI** | 2026-12-14 | `storage`、`console`、`server`、`cmd`、`frontend`、`deploy`、`e2e`、`docs` | ① 三库边车新增 `_sync_users` 与 `_sync_sessions`（共 13 张 `_sync_*` 边车表）及自动迁移，默认原子初始化 `admin`/`Admin@123`（支持 YAML `console_admin_username`/`console_admin_password`/`console_session_ttl_hours` 配置）；② 全面移除静态密钥登录（`console_token`/`console_readonly_token` 废弃忽略），改用 bcrypt 密码哈希 + SHA-256 持久化会话令牌 + 首次登录/重置后强制改密 + 5 次失败锁 15 分钟防爆破，保留最小权限 `console_metrics_token` 仅限 `/metrics`；③ 落地 `admin`/`operator`/`viewer` 三角色 RBAC 与管理员独占 `/api/v1/users*` 全生命周期管理（含最后管理员/自保护与会话即时吊销）；④ 前端全站升级为 Dark Liquid Glass 深色液态玻璃风格，新增视差 `LoginPage`、强制改密 `ChangePasswordPage`、`UsersPage`、可折叠弹性胶囊侧边栏与全 7 页深色适配。 |
| **更新发布零丢数审计与专项加固（TS-DOC-17）** | 2026-12-14 | `model`、`storage`、`engine`、`server`、`cluster`、`console`、`cmd`、`e2e`、`ferry.yaml`、`docs` | ① **修复独立进程停机排空短路（REL-01）**：`cluster.Manager.Close()` 改为先解锁并行调用 `agent.Stop()` 完成 5s HTTP/WS/在途事务排空与 HA 租约释放，再调用 `m.cancel()` 与关库；② **`trigger_outbox` 空规则保护与孤儿触发器观测（REL-02）**：零规则时暂停轮询删除 `_sync_raw_capture` 避免误吞启动窗口写入，有规则时区分显式禁用表与无规则孤儿表并计数告警；③ **`IGNORE_EXTRA_COLS` 丢列观测与 3s 短复查（REL-03）**：新增 `storage.FilterColumnsForTargetWithDropped`、30s 限频 WARN 与 `missingColRecheckTTL=3s`，将目标滞后加列后的恢复窗口由 30s 压至 ≤3s；④ **发布预检、探针与双平面指标（REL-04）**：`resolvePersistedConfig` 增加同版本摘要漂移与空规则覆盖 WARN，`serve --check-config` 打印发布风险摘要，`ferry.yaml` 健康探针全面升级为 `/readyz`，数据面与控制面 `/metrics` 暴露 `treesync_schema_extra_cols_dropped_total`、`treesync_raw_capture_paused_no_rules`、`treesync_raw_capture_unmatched_discarded_total`；新增真 MySQL 8.4/8.0/5.7 矩阵 E2E 用例（`backend/e2e/doc17_release_zero_loss_matrix_test.go`）并纳入 `scripts/run-db-matrix-e2e.ps1` 通过 7 容器 50/50 全量回归；沉淀 `docs/17-release-zero-loss-audit-and-hardening.md`。 |
