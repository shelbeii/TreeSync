# TreeSync 生产级五星能力（高并发、高可靠、数据零丢失、高适配、高扩展）架构设计与实现方案

> **文档编号**：TS-DOC-05  
> **版本**：v1.3.0（五星终版，历史演进阶段存档）  
> **状态**：已全量落地并通过 101/101 自动化单元/混沌/压测/有界 GC/整库异构 DDL/多库真机容器全套 E2E 验收  
> **现状说明**：本文记录 v1.1.0 → v1.3.0 五星加固阶段架构方案（彼时边车为 9 表）；当前 `v1.4.5` 已演进至 13 表边车架构、GraphSync 双模式与 10 轮深度审计加固，现行架构请以 [`docs/07-implementation-guide.md`](./07-implementation-guide.md) 为准。  
> **目标**：对照企业级核心生产环境五大非功能性标准（数据绝不丢失与一致性、高并发与高吞吐、高可靠性/强容灾与高稳定性、高适配性、高扩展性），对 TreeSync 进行全量源码级深度审计与系统性架构改造。

---

## 1. 五大维度演进全景（v1.1.0 → v1.2.0 → v1.3.0 五星闭环）

| 评估维度 | v1.1.0 初始 | v1.2.0 基础加固 | **v1.3.0 五星终版** | 关键架构跃迁 |
| --- | --- | --- | --- | --- |
| **1. 数据一致性与绝不丢失** | ★★★☆☆ | ★★★★☆ | **★★★★★** | 消除 v1.1.0 全部 7 项丢数隐患 + **v1.3.0 消灭应用与中继跨事务崩溃窗口**：本地捕获 + 清理 `_sync_raw_capture` 单事务提交；远端应用 + 幂等表 + `row_meta` + **中继 `_sync_outbox` 四合一单事务原子提交**；人工冲突裁决应用+广播单事务原子提交 |
| **2. 高并发与高吞吐** | ★★☆☆☆ | ★★★★☆ | **★★★★★** | Per-Peer 并发扇出 + 自适应连续排空 + **v1.3.0 五大极限吞吐引擎**：`BatchCapableAdapter` 批量事务乐观提交（1 `fsync`/批）+ Multi-Row UPSERT + 按 `(table, pk)` 哈希分片多连接并行（8 分片 + 32 槽位条带化 `_sync_tx_marker` 防锁争抢）+ 懒加载 `GetRowByPK`（无冲突 0 行读）+ 全双工并行 Pull/Push + WS 200 条/10ms 微批聚合 + GZIP/Buffer `sync.Pool`（跨库真实容器吞吐提升 **29.5× ~ 50.4×**） |
| **3. 高可靠性、强容灾与高稳定性** | ★★★☆☆ | ★★★★☆ | **★★★★★** | Per-Peer 熔断器（`HALF_OPEN` 单探针并发闸门 + 非阻塞后台探活 + 2.5s 黑洞探测上限）+ 跳板机宕机自动降级直连 & 局部半分区三角中继 + 数据库租约主备高可用（Active-Standby `LeaseGuard` + `/readyz`）+ HTTP 瞬态重试 + **9 张边车表全量有界分批防锁表 GC（含删除墓碑清理、SQLite 空间回收与积压指标）** + 后台 Merkle 自愈 |
| **4. 高适配性** | ★★★★☆ | ★★★★☆ | **★★★★★** | MySQL 5.6~9.x / Percona / MariaDB 10.2+/11.x / PostgreSQL 10~17+ / SQLite 全版本兼容 + MySQL 原生 ROW Binlog 零触发器采集 + 复合联合主键 + **跨库小数尾零归一化（`DECIMAL "100.50"` ↔ `DOUBLE 100.5` 零误报）** + PG 同批重复 PK 自动切块防 `SQLSTATE 21000` + **整库通配符同步（`"*"` / 主键自动探测 / 外键拓扑序回放 / 同构及异构安全 DDL 同步 / 一键整库初始化与对账）** + 23 项 YAML `RuntimeTuning` |
| **5. 高扩展性** | ★★★☆☆ | ★★★★☆ | **★★★★★** | 五大热插拔扩展接口：`storage.RegisterDriver` + `transport.RegisterDialer` + `cdc.Register` + `conflict.Register` + **v1.3.0 `engine.EventInterceptor` 业务中间件拦截器（`BeforeEmit`/`BeforeApply`，支持脱敏/过滤/字段映射/审计）** |

---

## 2. 总体五星级加固架构图

```mermaid
flowchart TB
    subgraph CTRL["控制面、HA 选主与调优层 (RuntimeTuning + LeaseGuard)"]
        C1["YAML 23 项 RuntimeTuning (分片数/批大小/并发度/连接池/熔断/五表有界GC/模式巡检/租约)"]
        C2["DB-Backed Active-Standby LeaseGuard (Fencing Term + 优雅交权 <1s + 崩溃 TTL 接管)"]
        C3["Prometheus 全维指标 (熔断/漂移/五表GC与积压/Leader状态/WS微批帧数)"]
    end

    subgraph HA["高并发全双工调度与强容灾层 (NodeAgent + Transport)"]
        H1["Bounded Parallel Fan-Out + Full-Duplex 并行 Pull & Push"]
        H2["Per-Peer 熔断器 (HALF_OPEN 单探针闸门 + 非阻塞后台探活 + 2.5s 黑洞上限)"]
        H3["WS 反向隧道 (Ping/Pong 60s 保活 + 200条/10ms 微批聚合器 + 16MB 限流)"]
        H4["HTTP 传输层 (MaxIdleConnsPerHost=32 + sync.Pool GZIP/Buffer + 502/503/504 瞬态重试)"]
        H5["安全水位 GC + 后台 Merkle 巡检自愈 + Panic 恢复 + 优雅停机排空"]
    end

    subgraph CORE["零丢失批事务与分片并发核心 (NodeEngine + BatchCapableAdapter)"]
        Z1["Capture 互斥锁 + (node_epoch, raw_id) 确定性 ID + 捕获与清理单事务提交"]
        Z2["BatchCheckApplied + BatchGetRowMeta 批量预读 + 无冲突 0 次 GetRowByPK"]
        Z3["按 (table, pk) 哈希 8 分片并行 + 32 槽位条带化 _sync_tx_marker (零热点锁)"]
        Z4["四合一单事务提交 (业务 Multi-Row UPSERT + 幂等表 + RowMeta + 中继 Outbox)"]
        Z5["O(log N) 二分分裂隔离确定性毒丸入 DLQ + 瞬时 DB 错误立即回滚拒推游标"]
        Z6["EventInterceptor 拦截器链 (BeforeEmit / BeforeApply 脱敏、过滤、审计)"]
    end

    subgraph ADAPT["高适配多库引擎与插件体系"]
        A1["MySQL 5.6~9.x / MariaDB 11.x (Batch-TX + Multi-Row + ROW Binlog 有界背压)"]
        A2["PostgreSQL 10~17+ (Batch-TX + 同批重复 PK 切块防 21000 + GUC 防环 + 列类型缓存)"]
        A3["SQLite 3.x (Batch-TX) + 复合主键全链路 + 跨库 DECIMAL 小数归一化"]
        A4["五大注册表: storage / transport / cdc / conflict / interceptor"]
    end

    CTRL --> HA
    HA --> CORE
    CORE --> ADAPT
```

---

## 3. 核心架构详细设计

### 3.1 数据一致性与绝不丢失（Zero Data Loss — ★★★★★）

1. **串行捕获 + 数据库实例纪元防撞 ID + 捕获清理单事务原子提交**：
   - `NodeEngine` 使用 `captureMu` 串行保护所有捕获入口；为每个 DB 实例持久化生成 `node_epoch`（`_sync_config_store`），事件 ID 为 `cap-<nodeID>-<nodeEpoch>-<rawID>`，兼得**同库崩溃重扫严格幂等**与**重建库永不撞键**。
   - **v1.3.0 单事务捕获提交（`CommitLocalCaptureBatchTx`）**：在 `trigger_outbox` 模式下，将本批全部 `_sync_row_meta` 更新、`_sync_outbox` 写入、`_sync_applied_events('ORIGIN')` 登记以及 `DELETE FROM _sync_raw_capture WHERE raw_id <= maxRawID` 合并至 **1 个 ACID 数据库事务**，彻底消除写 Outbox 与删 raw_capture 之间的崩溃窗口。
2. **四合一单事务远端应用与中继（彻底消灭 Apply-vs-Relay 崩溃窗口）**：
   - v1.2.0 中 `ApplyRemoteEventTx` 与中继 `AppendOutbox` 分属两个事务，若在两事务之间进程被 `kill -9`，上游重试会命中 `_sync_applied_events` 跳过导致中继事件丢失。
   - **v1.3.0 根治方案**：`BatchApplyItem` 新增 `RelayEvent *model.SyncEvent` 字段，在 `ApplyRemoteBatchTx`（MySQL / MariaDB / PostgreSQL / SQLite 全实现）的**同一个 ACID 事务内**同步完成：
     1. 业务表 Multi-Row UPSERT / DELETE；
     2. `_sync_applied_events` 批量幂等登记；
     3. `_sync_row_meta` 去重批量更新；
     4. `_sync_outbox` 批量中继入队！
   - 任何环节失败（如中继写入超时/死锁），整个事务完整回滚，上游重试同一事件 ID 可 100% 无损补齐！人工冲突裁决 `ResolveManualConflict` 亦同步升级为单事务原子提交应用+广播。
3. **$O(\log N)$ 二分分裂毒丸隔离与瞬时错误零污染**：
   - `commitPreparedWithBinarySplit` 执行批量提交：
     - 若失败且 `storage.IsTransientDBError(err) == true`（死锁 1213、锁超时 1205、PG 40P01/40001、SQLite BUSY、网络断连）：**绝不分裂、绝不入 DLQ**，直接向上返回错误阻断 checkpoint 推进；
     - 若为确定性业务/约束/Schema 错误且批量 `len > 1`：递归对半切分为 `items[:mid]` 与 `items[mid:]`，在 $O(\log N)$ 次事务内确保同批 200 条健康数据仍批量高速提交，精准定位单条毒丸记录；
     - 仅当单条毒丸 `SaveDLQ` 返回 `nil` 后才写入 `MarkEventApplied(DLQ)`；所有后置钩子（`onOutboxHook` / `AUTO_RESOLVED` 冲突审计 / `REPAIR_UPSERT` 结案）严格只对已提交子切片触发。
4. **HLC 重启单调性恢复 + MySQL Binlog 有界背压**：
   - 启动时扫描 `_sync_outbox` 最近 16 条事件恢复 HLC 时钟，免疫 NTP 回拨；
   - `MySQLBinlogCapture` 采用 `maxBuffer=10000` + `sync.Cond` 有界阻塞背压，防止突发流量 OOM。

---

### 3.2 高并发与高吞吐引擎（High Concurrency & Throughput — ★★★★★）

1. **`BatchCapableAdapter` 批量事务与 Multi-Row SQL（1 `fsync` / 批）**：
   - 定义可选高性能扩展接口 `storage.BatchCapableAdapter`（`internal/storage/batch.go`），由 `MySQLAdapter`、`PostgresAdapter`、`SQLiteAdapter` 全部实现：
     - `BatchCheckApplied`：单次 `IN (...)` 批量幂等预检（500 条/查询）；
     - `BatchGetRowMeta`：按表单次 `IN (...)` 批量预读行元数据；
     - `CommitLocalCaptureBatchTx` & `ApplyRemoteBatchTx`：将 500 行压缩为 **1 次事务提交（1 次磁盘 `fsync`）**。
   - **Multi-Row 合并与安全分片**：
     - 连续同表同列签名的 UPSERT 自动聚合成单条 `INSERT INTO ... VALUES (...), (...), ... ON DUPLICATE KEY UPDATE / ON CONFLICT DO UPDATE`，严格控制在 `3000` 占位符 & `128` 行上限内，绝不触发 MySQL `max_allowed_packet` 或 PG 65535 参数上限；
     - MySQL 8.0.20+ 自动使用 `AS _ts_new` 行别名（零废弃警告），MySQL 5.6/5.7 & MariaDB 自动使用 `VALUES(col)`；
     - **PostgreSQL 专属防 `SQLSTATE 21000` 保护**：在 `pgExecCoalescedBusinessDML` 中跟踪当前 Multi-Row 块已出现的 `PKValue`（`groupSeenPK`），一旦同批内同一主键出现第二次更新立即切分执行块；同时 `pgExecBatchUpsertRowMeta` 按 `(table_name, pk_value)` 合并保留最新元数据，彻底杜绝 PG `ON CONFLICT DO UPDATE command cannot affect row a second time` 报错！
2. **按 `(table, pk)` 哈希分片并行 + 32 槽位条带化 `_sync_tx_marker`**：
   - 在 MySQL / MariaDB / PostgreSQL 等多连接数据库上，`applyBatchFast` 在批大小 `>= 32` 时按 `FNV-32a(tableName + "\x00" + pkValue) % shardCount` 划分最多 `apply_shards`（默认 8，可配 `1~32`）个分片并发提交：
     - 同一主键的所有变更必落同一分片、严格保持因果顺序；不同主键跨连接池真并发执行；
     - **关键并发去瓶颈**：原 `_sync_tx_marker` 仅更新 `id=1` 单行会导致 8 个并发分片在 InnoDB/PG 上严重串行等锁；v1.3.0 预置 `id=1..32` 共 32 个独立条带槽位，各分片通过原子轮询 `markerSlot.Add(1)%32 + 1` 独立更新对应槽位（同时兼容 `MySQLBinlogCapture` 的表级防环识别），彻底消除分片锁争抢！
3. **无冲突 0 次 `GetRowByPK` 懒加载优化**：
   - `applyShard` 仅在 `conflict.DetectConcurrent(localMeta, incoming) == true` 时才按需回查 `GetRowByPK`，且在分片内存 `rowState` 中缓存同批已写入行状态，使 99%+ 正常插入/因果更新路径彻底消除逐行 `SELECT *` RTT。
4. **全双工并行 Pull/Push + Per-Peer 并发扇出**：
   - `NodeAgent.SyncOnce` 使用 Per-Peer 独立锁 + 有界工作池（`MaxConcurrency=16`）消除单慢节点队头阻塞；
   - `syncWithPeer` 内 Pull 与 Push 使用相互独立的 checkpoint（`pull` / `push`），升级为**双协程全双工并发排空**（每方向最高 `500 × 20 = 10,000` 行/周期）。
5. **传输层 WS 微批聚合器 + GZIP/Buffer `sync.Pool`**：
   - `TunnelHub.EnqueuePush` 为每条反向 WS 隧道维护微批聚合协程，将高频单条 `onOutboxHook` 变更按 **`200 条或 10ms` 窗口**聚合为单个 WebSocket 帧，降低 50~100× 帧数与 JSON/syscall 开销，并让对端天然命中批量事务快路径；
   - `GzipCompress` / `ReadMaybeGzipLimited` 复用 `sync.Pool` 池化 `bytes.Buffer`、`gzip.Writer`、`gzip.Reader`（且拒绝池化超过 1MB 的大 Buffer 防内存滞留），大幅降低高并发 GC 停顿。

---

### 3.3 高可靠性、强容灾与高稳定性（High Reliability & Stability — ★★★★★）

1. **Per-Peer 熔断器 `HALF_OPEN` 单探针并发闸门 + 非阻塞探活 + 2.5s 黑洞探测上限 + 后代连环宕机探活**：
   - `PeerCircuitBreaker` 新增 `halfOpenInFlight` 原子排他状态：`OPEN → HALF_OPEN` 时严格仅放行 **1 个并发探活请求**，其余并发调用立即拒绝直至探活回填成功/失败，杜绝惊群击垮刚恢复的对端节点；
   - `Client.Health` 强制设置 **2.5s 上限超时**（避免服务器断电/容器停止无 TCP RST 时复用 Keep-Alive 套接字挂死 15s）；
   - 当某中间分支节点已处于离线状态进入 `HALF_OPEN` 探活时，`SyncOnce` 将其放入后台非阻塞探活协程，**零延迟放行 Step 2 集团直连站级容灾旁路**；
   - **4 级以上多节点连环宕机后代探活**：对 `cb.OpenPeers()` 中所有离线非直接后代节点（如 L1 分公司 + L2 站级同时宕机后 L2 先恢复）同样执行非阻塞 `HALF_OPEN` 探活，保证任意中间层先恢复时秒级重新纳管。
2. **SSH 跳板机防挂死拨号与宕机自动降级 + 局部半分区按边三角旁路**：
   - `BastionDialer` 全链路透传 `ctx`（TCP 拨号 5s 上限 + SSH 握手 `SetDeadline` + Keepalive 3s 独立超时熔断），彻底消灭跳板机突然断电导致同步协程长挂死的风险；
   - `Health` 与 `PullResponse` 同步携带各节点熔断的 `unreachable_peers` 列表：
     - **跳板机宕机自动降级**：若 `ssh_bastion` 分公司本身存活（`Health 200`）但上报父节点在 `unreachable_peers` 中，集团自动无缝降级为直连 `ParentPullPush` 接管双向同步（零人工介入），跳板机恢复后自动切回原模式并记录 `treesync_bastion_fallback_total` 指标；
     - **局部半分区按边旁路与三角中继**：若分公司存活但上报某下属站点链路中断（如分公司↔站点专线中断而集团→站点备用链路连通），集团在 `collectPartialPartitionBypassTargets` 中针对该断链边精准开启直连旁路，并同步注入 `NodeEngine.SetActiveBypassTargets` 触发 **分公司 ↔ 集团 ↔ 站点双向三角中继**！
3. **数据库租约主备高可用（DB-Backed Active-Standby `LeaseGuard` + `/readyz` 探针）**：
   - 新增 `internal/server/lease.go`，基于既有 `_sync_config_store` 零新增表结构实现主备自动选主（key: `leader_lease_<nodeID>`，携带单调递增 `fencing_term`、持有者 ID 与 `expires_at_ms`）；
   - 开启 `tuning.enable_leader_lease: true` 后，同一数据库可部署主/备双 TreeSync 进程：
     - 仅持有有效租约的 Active 节点执行同步、GC 与巡检，Standby 静默待命（零双写冲撞）；
     - 控制面与数据面均暴露 **`GET /readyz`（及 `/api/v1/sync/readyz`）** 就绪探针：Active Leader 返回 `HTTP 200`，Warm Standby 返回 `HTTP 503`，便于 K8s / Nginx / HAProxy 自动切流；
     - 优雅停机（滚动发布/维护）时 `Stop()` 主动调用 `Release()` 清空租约，热备在 **`< 1s`** 内无缝接管；遭遇 `kill -9` 时 TTL 过期后热备自动递增 `fencing_term` 接管同步，并暴露 `treesync_node_is_leader` 指标。
4. **HTTP 瞬态网络/网关抖动自动重试 + 9 张边车表全量有界存储治理（Bounded Sidecar GC）**：
   - `PeerClient.doJSON` 对幂等请求自动执行 2 次指数退避快速重试（100ms → 200ms），仅覆盖 `io.EOF` / `connection reset by peer` / `broken pipe` / `HTTP 502/503/504/429`；严格排除 `4xx`、防火墙策略拒绝与死主机 `dial tcp` 超时；
   - **全量 9 张 `_sync_*` 边车表严格有界增长保障（`storage.ExtendedPruneAdapter` / `NodeEngine.PruneSidecarSafe`）**：
     - **4 张天然恒定/瞬态表**：`_sync_tx_marker`（恒定 32 行）、`_sync_session_guard`（恒定 1 行）、`_sync_checkpoints`（`O(邻居数)`）、`_sync_config_store`（`O(1)`）与 `_sync_raw_capture`（单事务同步消费即删）；
     - **5 张历史/墓碑表全覆盖分批防锁表 GC**（MySQL `DELETE ... LIMIT ?`、PostgreSQL `WHERE ctid IN (SELECT ctid ... LIMIT $N)`、SQLite `WHERE rowid IN (SELECT rowid ... LIMIT ?)` 且块间释放写锁，默认每块 `gc_chunk_size: 5000` 行，配合全库 5 项时间/状态索引，完全兼容 MySQL 5.6 767B 索引限制）：
       1. `_sync_outbox`：严格遵循 `min(max(push, peer_pull_ack))` 水位，绝不误删离线/拉取模式节点未同步数据；同时支持可选 `outbox_max_retention_days`（默认 `0` 保持严格零丢数，显式设置如 `90` 天时兜底清理永久下线僵尸节点积压），并实时上报 `treesync_outbox_backlog_rows` 告警指标；
       2. `_sync_applied_events`：按 `applied_retention_days`（默认 30 天）分批清理；
       3. `_sync_conflicts`：按 `conflict_retention_days`（默认 30 天）分批清理 `AUTO_RESOLVED` / `RESOLVED` 已结案历史，**严格永久保留 `PENDING` 待仲裁记录**；
       4. `_sync_dlq`：按 `dlq_retention_days`（默认 30 天）分批清理 `RETRIED` / `DISMISSED` 已处理死信，**严格永久保留 `PENDING` 待处理死信**；
       5. `_sync_row_meta`：零 Schema 迁移在 `col_stamps_json` 中写入 `$treesync_deleted` 墓碑哨兵（删除/撤回置位、同主键重插复活自动清除），按 `row_meta_tombstone_days`（默认 30 天）精准回收已删除行墓碑，**永不触碰任何活跃业务行元数据**；
     - **SQLite 物理磁盘空间回收**：新建 SQLite 自动在创建首页前启用 `PRAGMA auto_vacuum = INCREMENTAL`，每次 GC 回收后执行轻量 `PRAGMA incremental_vacuum(256)` 归还空闲页给操作系统；
     - **Prometheus 五表 GC 指标**：完整暴露 `treesync_gc_pruned_total{table="outbox|applied|conflicts|dlq|row_meta_tombstones"}` 与 `treesync_outbox_backlog_rows`。
   - 32MB `ReadMaybeGzipLimited` 阻断 GZIP Bomb OOM；WS 20s Ping / 60s `PongWait` + 16MB 帧限流；配置版本单调保护 + Panic 恢复 + `inFlight` 优雅停机排空 + 后台 Merkle 巡检自愈 Watchdog。

---

### 3.4 高适配性与高扩展性（High Adaptability & Extensibility — ★★★★★）

1. **全版本异构数据库矩阵与跨库数值归一化**：
   - 实测覆盖 **MySQL 5.6.51 / 5.7.44 / 8.0.46 / 8.4.13 LTS / 9.7.4、Percona、MariaDB 11.4.13、PostgreSQL 10 ~ 17.12、SQLite 3.x**，支持触发器与 MySQL/MariaDB 原生 ROW Binlog 零触发器双模式；
   - 全链路复合联合主键（`tenant_id,order_id`）；
   - **v1.3.0 跨库小数尾零归一化**：`reconcile.CanonicalValue` 对带小数点的纯十进制数字串（如 MySQL `DECIMAL(12,2)` 返回的 `"100.50"` / `"100.00"` / `"-0.00"`）安全去除无意义小数尾零为 `"100.5"` / `"100"` / `"0"`，与 PostgreSQL `DOUBLE PRECISION`/JSON `float64` 哈希 100% 一致，同时严格保留前导零业务编号（`"00123"`、`"001.50"`）与语义化版本号（`"1.2.0"`）。
2. **整库同步与异构安全 DDL 同步（Whole-DB Sync & Cross-Dialect Safe DDL）**：
   - **通配符规则与自动主键探测**：`SyncRule` 支持 `table_name: "*"` / `"biz_*"` 通配符、`exclude_tables` 黑名单、`sync_ddl: true`、`auto_discover: true`；展开时显式表规则优先级高于通配符（支持“全库默认 + 单表特例覆盖”），通过 `SchemaIntrospectAdapter`（MySQL / PostgreSQL / SQLite 全实现）自动识别单列/复合联合主键，**无主键表安全跳过并上报 `skipped_no_pk_tables`**，双向自增主键表自动提示 `auto_inc_warn_tables`；
   - **中立逻辑类型模型 + 同构/异构安全增量 DDL（`OpDDL`）**：
     - 将源库表结构抽象为数据库无关的 `TableSchema`（11 种中立逻辑类型 + 外键 + 索引 + 注释），按目标库方言自动翻译生成 DDL（自动适配 MySQL 5.6 767B 索引限制、MySQL `TINYINT(1)`/`JSON`/`DECIMAL` ↔ PG `BOOLEAN`/`JSONB`/`NUMERIC`/`COMMENT ON COLUMN` ↔ SQLite `INTEGER`/`REAL`/`TEXT`）；
     - 运行期 `DiscoverAndSyncLocalSchema`（含 `schema_watch_interval_sec` 后台监听与 `POST /api/v1/schema/discover` 手动触发）自动捕获新建表（`CREATE_TABLE`）与新增列（`ADD_COLUMNS`），通过 `OpDDL` 事件沿既有树形通道（含跳板机/WS 隧道/容灾旁路）有序广播，接收端作为有序屏障先建表/加列并重建触发器再应用同批后续 DML；**严格禁止自动执行 `DROP TABLE` / `DROP COLUMN` / 改主键等破坏性 DDL**；
   - **外键拓扑排序与无特权外键安全批回放**：`SortTablesByFKDeps` & `ComputeFKLevels` 计算外键 DAG 拓扑层级，多表批回放自动按 **父表→子表顺序执行 UPSERT、子表→父表顺序执行 DELETE**（无需数据库超级用户权限，天然兼容 MySQL / PostgreSQL / SQLite）；
   - **一键整库初始化与整库 Merkle 巡检/修复**：新增 `PushWholeDatabaseToTarget`（`POST /api/v1/sync/bootstrap-db`）、`CompareWholeDatabase`（`POST /api/v1/reconcile/compare-db`）、`RepairWholeDatabase`（`POST /api/v1/reconcile/repair-db`）与数据面 `/api/v1/sync/schema` 接口，支持向完全空库一键按外键顺序建表并同步全量数据。
3. **五大开放封闭插件体系 + 23 项 `RuntimeTuning`**：
   - `storage.RegisterDriver`（零侵入扩展达梦 DM8 / 人大金仓 / Oracle）；
   - `transport.RegisterDialer` + `SetTLSConfig`（自定义 mTLS / 内网穿透 / 代理通道）；
   - `cdc.Register`（自定义捕获源，如未来扩展 PG `pgoutput` 逻辑复制槽）；
   - `conflict.Register`（自定义业务仲裁策略）；
   - **`engine.RegisterInterceptor` / `AddInterceptor`（v1.3.0 新增）**：提供 `BeforeEmit` 与 `BeforeApply` 拦截点，支持 PII 敏感字段脱敏（如手机号掩码）、按业务属性过滤、字段重映射与外部审计/Webhook 联动。
   - YAML `tuning:` 完整 23 项生产参数（缺省即采用生产最佳实践，100% 向后兼容）：
     ```yaml
     tuning:
       batch_size: 500
       max_batches_per_cycle: 20
       max_concurrency: 16
       apply_shards: 8
       failover_threshold: 2
       circuit_base_backoff_ms: 2000
       circuit_max_backoff_ms: 30000
       db_max_open_conns: 50
       db_max_idle_conns: 15
       outbox_retention_days: 7
       outbox_max_retention_days: 0     # 0=严格零丢数；设>0(如90)可兜底清理永久僵尸节点积压
       applied_retention_days: 30
       conflict_retention_days: 30      # 仅清理 AUTO_RESOLVED/RESOLVED，永不删 PENDING
       dlq_retention_days: 30           # 仅清理 RETRIED/DISMISSED，永不删 PENDING
       row_meta_tombstone_days: 30      # 仅清理已删除行 $treesync_deleted 墓碑，永不删活跃行
       gc_chunk_size: 5000              # 单次分批删除上限（防长事务锁表/undo/WAL 膨胀）
       gc_interval_sec: 3600
       schema_watch_interval_sec: 30    # 整库新表/新列自动巡检周期（仅规则开启 auto_discover/sync_ddl 时激活）
       auto_reconcile_interval_sec: 0
       auto_reconcile_repair: false
       max_http_body_mb: 32
       enable_leader_lease: false
       lease_ttl_sec: 15
     ```
