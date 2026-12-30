# TreeSync 多级树形分布式数据库双向同步系统 — 系统架构与详细设计报告

> **文档编号**：TS-DOC-02  
> **版本**：v1.0.0（初始架构基线，历史存档）  
> **项目阶段**：阶段二 — 系统架构与详细设计（Architecture & Detailed Design）  
> **现状说明**：本文记录 v1.0.0 初始树形架构设计；当前 `v1.4.5` 已演进为 TreeSync + GraphSync 双模式、13 表边车 schema 与全栈高可靠实现，请以现行 [`docs/07-implementation-guide.md`](./07-implementation-guide.md) 与 [`docs/18-graph-topology-architecture-design.md`](./18-graph-topology-architecture-design.md) 为准。

---

## 1. 总体架构设计

### 1.1 架构设计哲学

TreeSync 采用 **“去中心化无外部中间件的轻量级边车节点（Lightweight Sidecar Agent）+ 分层树形中继网络（Hierarchical Tree Relay）”** 架构：

- **每一台服务器（集团 / 分公司 / 站级 / 未来任意子级）部署同一个 TreeSync 单体二进制程序**；
- 不依赖 Kafka、ZooKeeper、Redis、RabbitMQ 等重型中间件，**以本地数据库自身的持久化表作为 Outbox 队列与检查点存储**，天然具备事务一致性与崩溃恢复能力；
- **控制面与数据面合一又解耦**：集团节点（或任意授权节点）自带 Web 管理控制台，配置变更生成递增版本号（`config_version`）并沿树向下自动分发、热加载；
- **连接方向与数据方向完全解耦**：彻底解决非对称防火墙（站级不能访问集团、分公司访问集团需跳板机）难题。

### 1.2 系统分层逻辑架构

```mermaid
flowchart TB
    subgraph UI["Web 管理控制台 (React + TypeScript + Vite, 嵌入单二进制)"]
        U1["拓扑监控大屏"]
        U2["节点与网络配置"]
        U3["选择性同步规则配置"]
        U4["多节点实时演练台"]
        U5["冲突仲裁 / 对账修复 / DLQ"]
    end

    subgraph API["控制面与数据面网关 (HTTP / WebSocket + HMAC-SHA256)"]
        A1["Control Plane REST API"]
        A2["Sync Data Plane (Pull / Push / Reverse WS / Snapshot / Audit)"]
    end

    subgraph ENGINE["TreeSync 核心同步引擎"]
        E1["Topology Manager (N级物化路径树)"]
        E2["Rule & Scope Router (表/列/行过滤 + 子树路由 + 归属迁移)"]
        E3["HLC & Conflict Resolver (5种确定性仲裁策略)"]
        E4["Reconcile Engine (分桶校验和对账 + 一键修复 + 快照)"]
        E5["Config Hot-Reloader & Failover Coordinator"]
    end

    subgraph PLUGINS["高可扩展插件抽象层"]
        P1["CapturePlugin: TriggerOutbox / MySQLBinlog / WatermarkPoll"]
        P2["DBAdapter: MySQL 8.0 / SQLite (可扩展 PG/DM8)"]
        P3["TransportPlugin: ParentPullPush / ReverseWS / Direct / SSHBastion"]
    end

    subgraph DB["本地数据库 (MySQL / SQLite)"]
        D1["业务表 (无代码侵入)"]
        D2["系统边车表 (_sync_outbox, _sync_applied, _sync_row_meta, _sync_conflicts, _sync_dlq)"]
    end

    UI --> API
    API --> ENGINE
    ENGINE --> PLUGINS
    PLUGINS --> DB
```

---

## 2. 非对称网络穿透与高可用拓扑通信设计

这是本方案针对实际网络约束最关键的架构创新。

### 2.1 网络约束回顾与通信通道选型

给定网络可达性：
- `集团 -> 分公司`：直连 ✅
- `集团 -> 站级`：直连 ✅
- `分公司 <-> 站级`：双向直连 ✅
- `站级 -> 集团`：阻断 ❌
- `分公司 -> 集团`：仅允许经 SSH 跳板机 ⚠️

### 2.2 核心机制：连接发起方与数据流向解耦

```mermaid
flowchart TD
    G["集团级 Group HQ (L0)"]
    B1["分公司 East (L1)"]
    B2["分公司 West (L1)"]
    S1["站级 E1 (L2)"]
    S2["站级 E2 (L2)"]
    S3["站级 W1 (L2)"]
    JUMP["SSH 跳板机 (可选模式)"]

    G -- "方案A(推荐): 集团主动发起 Pull/Push 或反向 WS 隧道\n(单向TCP连接, 数据全双工双向流动)" --> B1
    G -- "方案A(推荐): 集团主动反向连接" --> B2
    B1 -. "方案B(可选): 分公司经 SSH 跳板机隧道主动推拉" .-> JUMP
    JUMP -. "SSH Port Forward" .-> G
    B1 <-- "双向直连 (Direct Push/Pull)" --> S1
    B1 <-- "双向直连 (Direct Push/Pull)" --> S2
    B2 <-- "双向直连 (Direct Push/Pull)" --> S3
    G -. "容灾旁路 (Failover): 当分公司 East 失联时\n集团直连站级 E1/E2 保障不断服" .-> S1
```

#### 四种可配置传输插件（按节点链路灵活配置）：

1. **`parent_pull_push`（上级主动拉推 — 集团↔分公司默认推荐）**
   - 由**集团主动发起 HTTP(S) 请求连接分公司**；
   - **拉取上报（Pull Upstream）**：集团携带上次消费游标 `after_seq`，向分公司拉取该分公司及其下属所有站级的新增变更批次；
   - **推送下发（Push Downstream）**：集团将属于该分公司子树的变更批次推送给分公司；
   - **优势**：**完全不需要开放集团入站端口，也不依赖脆弱的跳板机长链路**，单向防火墙下 100% 可用！
2. **`reverse_ws_tunnel`（上级反向全双工 WebSocket 隧道 — 低延迟实时模式）**
   - 由**集团主动向分公司发起 HTTP Upgrade -> WebSocket 连接**；
   - 连接建立后，分公司（服务端侧）一旦捕获本地或站级上报事件，立即沿已建立的 TCP 连接实时帧推送给集团；集团变更亦实时推送给分公司，实现 **<100ms 亚秒级准实时双向同步**；
   - 断线后由集团侧按指数退避自动重连，并以本地游标补齐断线期间的积压事件（Zero Data Loss）。
3. **`direct_push_pull`（双向直连 — 分公司↔站级默认）**
   - 站级与分公司互相直连，变更立即推送并辅以定时拉取补偿。
4. **`ssh_bastion`（SSH 跳板机隧道 — 兼容强制经跳板机上报策略）**
   - 内置纯 Go `golang.org/x/crypto/ssh` 客户端，将 SSH 隧道拨号器注入 `http.Transport.DialContext`；
   - 支持 SSH 私钥/口令认证、KeepAlive 保活与自动重连，无需在宿主机额外维护 `autossh` 守护进程。

### 2.3 分公司宕机容灾旁路（Direct Failover Bypass）

充分利用“**集团可直连站级**”的网络特性：

1. 集团持续监测各分公司节点心跳状态；
2. 若分公司 `B1` 连续失联超过阈值（或在管控台手动切换故障演练），集团自动将其子站 `S1, S2` 临时纳入**直连容灾列表**；
3. 集团直接向 `S1, S2` 发起 `Pull/Push`，保证站级数据仍能实时汇聚至集团、集团急需指令仍能直达站级；
4. 当 `B1` 恢复在线后，集团关闭旁路并恢复 `集团 <-> B1 <-> S1/S2` 树形中继；凭借事件 `event_id` 全局幂等与每邻居独立游标，`B1` 会自动拉补宕机期间错过的双向事件，全局无缝自愈！

---

## 3. N 级树形数据作用域与路由定理

### 3.1 树节点物化路径建模

每个节点维护：
- `id`: 全局唯一标识（如 `station-e1`）
- `parent_id`: 父节点 ID（根节点为空）
- `level`: 深度层级（`0=集团, 1=分公司, 2=站级, 3+=未来子级`）
- `path`: 物化路径（如 `/group-hq/branch-east/station-e1/`）

利用 `path` 前缀判断祖先/后代关系的时间复杂度为 $O(1)$：
- `A` 是 `B` 的祖先 $\iff$ `strings.HasPrefix(B.path, A.path)`。

### 3.2 行级可见性集合 $R(r)$ 计算规则

对于任意一张已启用同步规则的表 $T$ 和数据行 $r$：

1. **广播模式（`scope_type = BROADCAST`）**：
   $$R(r) = V_{\text{all}}$$
   （树中所有节点均需持有该行，如系统字典、全局基础参数）。
2. **归属路由模式（`scope_type = SUBTREE_ROUTED`）**：
   - 从数据行提取归属列值 `ownerVal = r[rule.owner_column]`（如 `station_id` 或 `org_code`），经可选映射表解析为拓扑节点 `ownerNode`；
   - 若 `cascade_to_descendants = false`（典型业务流水表，如工单/交易）：
     $$R(r) = \{\text{ownerNode}\} \cup \text{Ancestors}(\text{ownerNode})$$
     - 例：站 E1 的订单 $\implies R(r) = \{\text{station-e1}, \text{branch-east}, \text{group-hq}\}$；分公司 West 与站 E2 完全不可见。
   - 若 `cascade_to_descendants = true`（如上级下发给整个子树的策略/通知表）：
     $$R(r) = \{\text{ownerNode}\} \cup \text{Ancestors}(\text{ownerNode}) \cup \text{Descendants}(\text{ownerNode})$$
3. **行级条件过滤器（`row_filter`）**：
   - 支持声明式安全条件组合（`=`, `!=`, `in`, `not_in`, `>`, `>=`, `<`, `<=`, `contains`），例如仅同步 `sync_status != 'LOCAL_DRAFT'` 的记录。

### 3.3 树形无环转发定理（Hop-by-Hop Routing）

当节点 $X$ 持有变更事件 $E$（来自邻居 `received_from`，原始产生节点 `origin_node`，目标可见集合 $R(E)$），节点 $X$ 对其每个直连邻居 $Y$ 的转发判定为：

- **若 $Y = \text{received\_from}$ 或 $Y = \text{origin\_node}$**：**绝不转发**（杜绝相邻节点乒乓回传）；
- **若 $Y$ 是 $X$ 的子节点**：转发给 $Y \iff R(E) \cap \text{Subtree}(Y) \neq \emptyset$；
- **若 $Y$ 是 $X$ 的父节点**：转发给 $Y \iff R(E) \setminus \text{Subtree}(X) \neq \emptyset$。

**数学性质证明**：
1. **无环性**：树中任意两点间路径唯一，不回传给来源邻居即保证任意事件在每条树边至多传输一次；
2. **精确最小扩散**：数据绝不会泄漏到非相关分支（如东区站数据绝不会进入西区分公司）；
3. **任意层级通用**：从 3 层扩展到 4 层、5 层时，算法代码零修改。

### 3.4 跨分支归属迁移处理（Ownership Migration）

当某条记录被 `UPDATE`，其 `owner_column` 从 `oldOwner`（如 `station-e1`）变更为 `newOwner`（如 `station-w1`）时：
- 计算旧可见集 $R_{\text{old}}$ 与新可见集 $R_{\text{new}}$；
- 对 $R_{\text{new}} \cap R_{\text{old}}$（如集团）：下发 `UPDATE`；
- 对 $R_{\text{new}} \setminus R_{\text{old}}$（如西区分公司、站 W1）：事件被转换为带完整行数据的 `UPSERT`；
- 对 $R_{\text{old}} \setminus R_{\text{new}}$（如东区分公司、站 E1）：自动生成作用域撤回事件 `REVOKE_DELETE`，从旧分支清理该记录！

---

## 4. 数据捕获（CDC）、防循环与幂等应用设计

### 4.1 插件化捕获策略（CapturePlugin）

| 捕获插件 | 实现原理 | 优势 | 适用场景 |
| --- | --- | --- | --- |
| **`trigger_outbox`（默认）** | 为配置表自动托管 `AFTER INSERT/UPDATE/DELETE` 触发器，在业务同一事务内将变更 JSON 写入 `_sync_outbox` | 零业务代码改动、强事务原子一致、不依赖 Binlog/高权限、跨 MySQL/SQLite 通用 | 绝大多数中小及企业级 MySQL 部署、站级受限环境 |
| **`mysql_binlog`** | 订阅 MySQL ROW 格式 Binlog 流，结合事务标记表 `_sync_tx_marker` 过滤同步回放事务 | 对业务表零触发器开销、支持超高 TPS 写入 | 高并发集团中心库或禁止触发器的 DBA 规范环境 |
| **`watermark_poll`** | 按 `updated_at`/递增版本号增量轮询 | 零 DDL 权限，仅需 `SELECT` | 历史遗留老库或只读视图 |

### 4.2 三重防循环同步机制（Defense-in-Depth）

双向同步最致命的问题是 **A 改 -> 同步到 B -> B 再次捕获 -> 回传 A 形成死循环**。TreeSync 采用三层纵深防护：

1. **第一层（捕获期事务会话抑制）**：
   - **MySQL**：应用远端事件时，在同一 DB 连接与事务内先执行 `SET @treesync_applying = 1`，执行业务 DML 后在 `defer` 中复位 `SET @treesync_applying = NULL`；托管触发器首行判断 `IF @treesync_applying IS NULL THEN ... END IF;`。
   - **SQLite**：在串行事务内更新 `_sync_session_guard(id=1, applying=1)`，触发器 `WHEN (SELECT applying FROM _sync_session_guard WHERE id = 1) = 0`。
   - **Binlog 模式**：同步引擎在应用事务内首行写入 `_sync_tx_marker`，Binlog 消费器识别到该事务含标记即整事务跳过捕获。
2. **第二层（全局事件幂等账本）**：
   - 每个原始变更分配全局唯一 `event_id`（ULID/UUID）；
   - 应用远端事件时，在**同一个数据库事务**中插入 `_sync_applied_events(event_id PRIMARY KEY, ...)` 并执行业务表 UPSERT/DELETE；
   - 若重复投递，`event_id` 主键查重直接跳过，达成 **Exactly-Once 语义**。
3. **第三层（路由跳点来源抑制）**：
   - 中继转发记录 `received_from_node_id` 与 `origin_node_id`，绝不回传给来源节点或上游已覆盖节点。

---

## 5. 一致性保障：混合逻辑时钟（HLC）与冲突解决

### 5.1 Hybrid Logical Clock (HLC) 设计

由于基层站级服务器常存在 NTP 未配置或数秒/数分钟时钟漂移，单纯使用物理时间戳 `updated_at` 做 LWW 会导致时钟快的站点永远覆盖时钟慢的站点。

TreeSync 为每个节点维护混合逻辑时钟 `HLC{PhysicalMS int64, Logical uint32, NodeID string}`：
- **本地事件生成**：`pt = max(nowMS, hlc.PhysicalMS)`；若 `pt == hlc.PhysicalMS` 则 `Logical++`，否则 `Logical = 0`。
- **接收远端事件**：`pt = max(nowMS, hlc.PhysicalMS, remote.PhysicalMS)`，按 HLC 标准递推逻辑计数，保证严格满足因果偏序（$e_1 \to e_2 \implies \text{HLC}(e_1) < \text{HLC}(e_2)$）。
- **全序比较函数 `Compare(a, b)`**：依次比较 `PhysicalMS` -> `Logical` -> `NodeID`（字典序决胜），形成**全局严格全序（Strict Total Order）**。

### 5.2 边车元数据（零入侵业务表）

每个节点维护 `_sync_row_meta` 表，记录每张同步表每一行的最新同步元数据：
- `(table_name, pk_key)` 联合主键
- `last_hlc`、`last_origin_node`、`last_origin_level`、`last_event_id`
- `col_versions_json`：记录各字段最近一次修改的 HLC 与来源节点（支撑字段级合并！）

### 5.3 五种可插拔冲突解决策略（按表独立配置）

当本地行已存在更新记录，且远端事件来自不同 `origin_node` 并发生并发修改时（`event.base_hlc != local.last_hlc` 且非同一源单调演进）：

| 策略名称 | 决策算法 | 最终一致性保证 | 典型业务场景 |
| --- | --- | --- | --- |
| **`HLC_LWW`** | 比较 `HLC(remote)` vs `HLC(local)`，大者胜出 | 全序确定性，所有节点结果 100% 相同 | 常规业务单据、状态更新 |
| **`HIGHER_LEVEL_WINS`** | 优先比较层级权重（集团 L0 > 分公司 L1 > 站级 L2），同级再比 HLC | 确定性全序，权威上级覆盖下级 | 价格策略、审批结论、集团下发指令 |
| **`LOWER_LEVEL_WINS`** | 优先比较层级权重（站级 L2 > 分公司 L1 > 集团 L0），同级再比 HLC | 确定性全序，一线现场优先 | 站点现场巡检、设备实时状态、一线录入 |
| **`FIELD_MERGE`** | 逐列比较 `col_versions_json[col]` 与远端变更列的 HLC：非重叠列无损合并，重叠列按 HLC 决胜 | 逐列可交换、结合、幂等（LWW-Element-Map CRDT 语义） | 工单表（集团改审批状态，站级改现场备注，互不覆盖！） |
| **`MANUAL_REVIEW`** | 将冲突双方快照、字段 Diff 挂起至 `_sync_conflicts` 队列，由管理员在控制台裁决并生成新的高 HLC 裁决事件全网广播 | 人工裁决后全网统一下发收敛 | 财务金额、核心合同等高敏感字段 |

---

## 6. 全量快照、校验对账与死信容错

### 6.1 分片游标全量初始化（Snapshot Bootstrap）
- 按主键有序分页读取（`WHERE pk > last_pk ORDER BY pk LIMIT batch_size`），实时过滤目标节点作用域 $R(r)$；
- 支持大表断点续传与幂等 `UPSERT`，初始化期间与增量 Outbox 无缝衔接（通过 HLC 比较确保旧快照绝不覆盖新增量）。

### 6.2 分桶校验和对账与一键修复（Merkle / Bucket Reconciliation）
- 针对任意 `(table, target_node)`，对比 **基准节点（如集团）在该目标节点作用域下的数据集** 与 **目标节点的实际数据集**；
- 每行按同步列排序序列化计算规范化 `SHA-256`，按 `FNV-32a(pk) % 16` 映射至 16 个桶并聚合桶哈希；
- 先比对桶哈希（快速定位差异分片，节省带宽），仅对哈希不一致的桶拉取主键明细，精确识别：
  - `MISSING_ON_TARGET`（目标缺失行）
  - `EXTRA_ON_TARGET`（目标多余脏行）
  - `VALUE_MISMATCH`（字段值不一致行，附详细差异列）
- 支持一键触发 **自动修复（Auto Repair）**，生成修复事件（可选权威方向：上级覆盖下级 / 下级补齐上级）立刻消除漂移！

### 6.3 死信队列（DLQ）与表结构演进兼容
- **字段演进适配**：事件载荷以列名 JSON Map 传输。当新版本节点新增列 `extra_note` 而旧版本节点尚未执行 DDL 时：
  - `IGNORE_EXTRA_COLS` 模式（默认）：应用前与目标库 `information_schema` 列集合求交集，自动忽略未知列，保障业务不中断；
  - `SEND_TO_DLQ` 模式：严格拦截并转入 `_sync_dlq` 等待 DDL 完成后在控制台一键重试。

---

## 7. 系统核心元数据库表设计

所有系统表以 `_sync_` 前缀命名，与业务表彻底隔离（MySQL 8.0 与 SQLite 均自动初始化）：

| 表名 | 用途说明 | 关键字段 |
| --- | --- | --- |
| `_sync_outbox` | 本地持久化事件队列（本地捕获 + 需中继转发的远端事件） | `seq_id(PK)`, `event_id(UNIQUE)`, `table_name`, `op`, `pk_value`, `owner_node_id`, `old_owner_node_id`, `origin_node_id`, `origin_level`, `received_from`, `hlc_ts`, `hlc_logical`, `hlc_node`, `base_hlc`, `before_json`, `after_json`, `changed_cols`, `config_version`, `created_at` |
| `_sync_applied_events` | 全局幂等去重表（与业务写入同事务提交） | `event_id(PK)`, `table_name`, `pk_value`, `origin_node_id`, `hlc`, `status`, `applied_at` |
| `_sync_row_meta` | 行级与列级 HLC 版本元数据（零侵入业务表） | `table_name`, `pk_value`, `last_hlc`, `last_origin_node`, `last_origin_level`, `last_event_id`, `col_hlcs_json`, `updated_at` |
| `_sync_checkpoints` | 对各邻居/容灾节点的双向拉推断点游标 | `peer_node_id`, `direction`, `last_seq_id`, `updated_at` |
| `_sync_conflicts` | 冲突审计记录与人工仲裁队列 | `conflict_id(PK)`, `table_name`, `pk_value`, `strategy`, `status(PENDING/RESOLVED/AUTO_RESOLVED)`, `local_json`, `remote_json`, `merged_json`, `local_hlc`, `remote_hlc`, `local_node`, `remote_node`, `resolution`, `created_at`, `resolved_at` |
| `_sync_dlq` | 异常死信隔离队列 | `dlq_id(PK)`, `event_id`, `table_name`, `pk_value`, `payload_json`, `error_msg`, `retry_count`, `status`, `created_at` |
| `_sync_config_store` | 持久化拓扑与同步规则配置快照（带版本号） | `config_key(PK)`, `version`, `payload_json`, `updated_at` |
| `_sync_session_guard` | SQLite 触发器会话防环标记（MySQL 使用会话变量 `@treesync_applying`） | `id(PK)`, `applying` |

---

## 8. 开放 API 协议规范（Control Plane & Data Plane）

### 8.1 数据面接口（节点间通信，强制 HMAC-SHA256 签名校验）

| 方法与路径 | 说明 |
| --- | --- |
| `GET /api/v1/sync/pull` | 上级/邻居按游标与目标节点过滤拉取增量事件批次（支持 GZIP 压缩） |
| `POST /api/v1/sync/push` | 向上级/下级推送增量事件批次并应用，返回应用统计与冲突摘要 |
| `GET /api/v1/sync/tunnel` | WebSocket 反向全双工长连接端点（支持父节点拨号子节点后实时双向推流） |
| `GET /api/v1/sync/snapshot` | 分批游标拉取某表在目标作用域下的全量初始化快照 |
| `POST /api/v1/sync/audit/buckets` | 计算某表在目标作用域下的 16 分桶 SHA-256 校验和及差异明细 |
| `POST /api/v1/sync/config/apply` | 接收上级分发的最新拓扑与规则配置并热重载 |
| `GET /api/v1/sync/health` | 节点健康探针、延迟、积压量与心跳信息 |

### 8.2 控制面接口（供 Web 管理控制台调用）

| 方法与路径 | 说明 |
| --- | --- |
| `GET /api/v1/cluster/overview` | 集群全局拓扑状态、节点健康度、KPI 指标与链路传输方式 |
| `GET/POST/PUT/DELETE /api/v1/topology/nodes` | N 级节点动态增删改查（支持新增 4 级子站、调整传输/跳板机配置） |
| `POST /api/v1/topology/nodes/:id/toggle` | （演练/运维）切换节点在线/离线状态以测试断网续传与集团直连容灾旁路 |
| `GET/POST/PUT/DELETE /api/v1/rules` | 同步规则增删改查（表/列/行过滤、归属列、方向、冲突策略）并热分发全网 |
| `POST /api/v1/sync/trigger` | 手动触发一次全网同步周期或指定表快照初始化 |
| `GET/POST/PUT/DELETE /api/v1/workbench/:nodeId/tables/:table/rows` | 实时查看或在任意节点数据库直接执行业务 CRUD，观察跨级同步效果 |
| `GET/POST /api/v1/conflicts` & `/resolve` | 查询冲突列表、查看字段 Diff 并执行人工仲裁（本地胜/远端胜/自定义合并） |
| `POST /api/v1/reconcile/compare` & `/repair` | 发起节点间分桶对账校验及一键自动修复 |
| `GET /api/v1/events` | 全局事件链路追踪查询 |
| `GET/POST /api/v1/dlq` & `/:id/retry` / `/:id/dismiss` | 死信队列查询、重试与忽略 |
| `GET /metrics` | Prometheus 兼容格式监控指标 |

---

## 9. 工程目录与开源规范设计

```text
SyncDataDemo/  (TreeSync)
├── docs/                              # 标准软件工程文档体系
│   ├── 01-requirements-analysis.md    # 需求分析说明书
│   ├── 02-architecture-design.md      # 架构与详细设计报告
│   ├── 03-test-plan-and-report.md     # 测试计划与回归测试报告
│   └── 04-operations-manual.md        # 生产部署与运维手册
├── backend/                           # Go 后端核心与单二进制服务
│   ├── cmd/treesync/                  # CLI 入口（支持单节点生产模式 & 多节点沙箱演示模式）
│   └── internal/
│       ├── hlc/                       # Hybrid Logical Clock 混合逻辑时钟
│       ├── topology/                  # N 级树拓扑、物化路径、非对称网络策略校验器
│       ├── rules/                     # 表/列/行过滤、作用域路由、归属迁移计算
│       ├── conflict/                  # 5 种确定性冲突解决策略与字段级合并引擎
│       ├── storage/                   # 插件化 DBAdapter (MySQL 8.0 + SQLite) 与自动触发器管理
│       ├── cdc/                       # 插件化 Capture (TriggerOutbox / MySQLBinlog / WatermarkPoll)
│       ├── transport/                 # 插件化传输 (HTTP HMAC / ParentPullPush / ReverseWS / SSHBastion)
│       ├── engine/                    # 节点同步引擎（捕获、路由中继、幂等应用、DLQ、热加载）
│       ├── reconcile/                 # 全量快照、16分桶 Merkle 校验和对账与一键修复
│       ├── cluster/                   # 内置多节点演示编排器（含网络防火墙策略与故障模拟）
│       ├── server/                    # HTTP / WebSocket API 网关与前端静态嵌入
│       └── testutil/                  # 回归测试辅助夹具与内置 SSH 跳板机测试服务器
├── frontend/                          # React 19 + TypeScript + Vite 管理控制台
│   └── src/
│       ├── api/                       # 类型安全的后端 API 客户端
│       ├── components/                # 交互式 SVG 拓扑图、数据表格、Diff 对比器等
│       └── pages/                     # 7 大可视化功能页面
├── deploy/                            # 生产级部署清单
│   ├── docker-compose.mysql-cluster.yml  # 完整多节点 MySQL 8.0 + SSH 跳板机集群编排
│   ├── sql/init-demo-business.sql     # 示例业务表 DDL（MySQL 8.0）
│   └── config/                        # 各级节点 YAML 配置模板
├── LICENSE                            # Apache-2.0 开源协议
├── CHANGELOG.md                       # 版本变更日志
└── README.md                          # 开源项目主文档
```
