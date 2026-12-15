# TreeSync 更新发布零丢数审计、加固设计与生产运维规范（TS-DOC-17）

> **文档编号**：TS-DOC-17<br>
> **对应版本**：v1.4.5+（更新发布零丢数专项加固）<br>
> **适用范围**：TreeSync 自身升级发布、业务系统含 DDL 滚动发版与配置下发（重点覆盖生产 6 节点 MySQL `trigger_outbox` 集群，并界定 `mysql_binlog` / `watermark_poll` 边界）<br>
> **状态**：已完成代码与部署配置加固，并通过 Windows 全量 14 包回归、Linux `golang:1.27.5` `-race` 零竞态验收及本机 7 容器真实数据库矩阵 E2E（50 / 50 PASS）

---

## 1. 背景与生产部署拓扑基线

在多级树形双向同步生产环境中，**“更新发布期间是否会丢失业务数据”** 同时涉及两类发布行为：① **TreeSync 同步代理自身升级/重启**；② **业务应用及数据库表结构（DDL）随版本滚动发版**。

本文基于当前 `ferry.yaml` 与 `deploy/pilot/configs/*.yaml` 实际生产拓扑进行全链路源码审计，生产基线如下：

| 节点 ID | 角色与架构 | 地址与部署应用 | 数据库与采集模式 | 链路与关键策略 |
| --- | --- | --- | --- | --- |
| `group-hq` | 集团 L0（`arm64`） | `172.22.18.28`（`treesync-group` `:27310/:27320` + `treesync-web` `:27330`） | MySQL + `trigger_outbox` + `meta_db: treesync_meta` | 顶层控制面与中继根，`FIELD_MERGE` + `IGNORE_EXTRA_COLS`，`enable_leader_lease=false` |
| `branch-smx` | 三门峡分公司 L1（`amd64`） | `41.68.17.218`（`treesync-node` `:27310`） | MySQL + `trigger_outbox` + `treesync_meta` | 与集团采用 `reverse_ws_tunnel` 反向全双工隧道 |
| `station-smx-formal` | 三门峡正式站 L2（`amd64`） | `41.68.17.217`（`treesync-node` + `treesync-web`） | MySQL + `trigger_outbox` + `treesync_meta` | 与分公司 `direct_push_pull`，`allow_direct_failover: true` |
| `station-smx-temp` | 三门峡临时站 L2（`amd64`） | `162.168.1.10`（`treesync-node`） | MySQL + `trigger_outbox` + `treesync_meta` | 与分公司 `direct_push_pull`，`allow_direct_failover: true` |
| `branch-zz` | 郑州分公司 L1（`amd64`） | `41.68.171.201`（`treesync-node` + `treesync-web`） | MySQL + `trigger_outbox` + `treesync_meta` | `reverse_ws_tunnel`；启动 YAML 声明 `rules: []`（依赖持久化配置或集团热下发） |
| `station-zz-formal` | 郑州正式站 L2（`amd64`） | `41.68.221.85`（`treesync-node`） | MySQL + `trigger_outbox` + `treesync_meta` | `direct_push_pull` + `allow_direct_failover: true`；启动 YAML 声明 `rules: []` |

**核心审计结论**：
1. 在常规 **“单节点停旧启新（不并发双活）+ 纯代码升级（无破坏性 DDL/无删库）”** 的更新发布场景下，TreeSync 依靠数据库内触发器与多阶段 ACID 单事务边界，**不会丢失任何业务数据**，即使发版期间本地与对端持续高频写入也能完整幂等追平。
2. 但在深度代码审计中，仍识别出 **6 类发布期真实隐患或运维红线（`REL-01` ~ `REL-06`）**——其中 4 项已通过本次代码与 Ferry 探针加固从根源修复或显性可观测，另 2 项明确沉淀为生产发布 SOP 与边界守则。

---

## 2. 常规更新发布为何不丢数据：底层零丢失全链路

```mermaid
sequenceDiagram
    participant Biz as 本地业务写入
    participant DB as MySQL 业务库 + treesync_meta
    participant Old as 旧版 TreeSync 进程
    participant New as 新版 TreeSync 进程
    participant Peer as 上/下游邻居节点

    Note over Old,New: 1. 旧进程优雅停机（加固后先排水再 cancel）
    Old->>Old: Stop() 停新调度 → 排空 HTTP/WS/在途事务 (5s) → 释放 HA 租约 → 退出

    Note over Biz,DB: 2. 停机空窗期：触发器仍驻留于 MySQL 内核
    Biz->>DB: INSERT/UPDATE/DELETE（同事务触发器写入 _sync_raw_capture）
    Peer-->>Peer: 推送/拉取遇断连 → 保持 _sync_checkpoints 游标不推进

    Note over New,DB: 3. 新进程启动与断点续传
    New->>DB: ResolveStartupConfig 恢复持久化 cluster_config & hlc_commit_floor
    New->>DB: EnsureTriggers（触发器体一致则 0 DDL 跳过；变更则双槽影子无隙切换）
    New->>DB: CommitLocalCaptureBatchExactTx（单事务：写 Outbox + RowMeta + 幂等 + 精确删 raw_id + 推 HLC 上界）
    New->>Peer: 全双工 Push/Pull + Reverse WS 补齐停机期间双向变更
    Peer->>Peer: ApplyRemoteBatchTx（四合一单事务落盘后才推进 _sync_checkpoints）
```

支撑常规重启发布零丢失的 6 条底层原子不变量：

1. **停机期间业务写入零漏捕（`internal/storage/mysql.go`）**：`trigger_outbox` 的 `AFTER INSERT / UPDATE / DELETE` 触发器驻留在 MySQL 数据库内部，TreeSync 进程停止不会卸载触发器，期间所有业务写与写 `_sync_raw_capture` 保持同事务原子提交；新进程启动 `EnsureTriggers`（`mysql.go:981-1014`）若检测到现存触发器体完全一致则**直接跳过 DDL（零锁表、零捕获空窗）**，若触发器体需要升级则在 MySQL 5.7.2+/8.x 上通过 `NOT EXISTS(old_trigger)` 条件执行双槽影子无隙切换（`mysql.go:1042-1063`）。
2. **本地采集单事务原子落盘（`internal/engine/batch_engine.go`）**：`CommitLocalCaptureBatchExactTx` 将“更新 `_sync_row_meta` + 插入 `_sync_outbox` + 登记 `_sync_applied_events`（确定性幂等 ID `cap-<nodeID>-<nodeEpoch>-<rawID>`）+ `DELETE FROM _sync_raw_capture WHERE raw_id IN (...)` + 推进 `hlc_commit_floor`”合并在同一个数据库事务内提交；进程在任意时刻被 `kill -9` 只会回滚或重启幂等重扫，绝不会出现“删了 `raw_capture` 但没写进 Outbox”。
3. **远端应用先落盘后推游标（`internal/engine/batch_engine.go` / `internal/server/node_server.go`）**：`ApplyRemoteBatchTx` 在同一事务中提交业务 DML、`_sync_applied_events`、`_sync_row_meta`、中继 `_sync_outbox` 与 `hlc_commit_floor`；只有远端完整返回确认后，发起端才持久化推进 `_sync_checkpoints`。重启前断连或半途失败只会导致重传，并由 `_sync_applied_events` 100% 幂等去重。
4. **所有内存结构均为非权威缓存**：`outboxRing`（8,192 槽位热点环）、`wsAckByPeer`（按 `connGen` 绑定的 WS 确认去重集合）、`TunnelHub` 内存发送队列在进程退出后全部安全作废，新进程启动自动回落至持久化 `_sync_outbox` 与 `_sync_checkpoints` 续传。
5. **瞬态故障严禁误入死信或丢游标（`internal/storage/resilience.go`）**：网络中断、连接关闭、`context.Canceled`、MySQL 死锁/锁超时、磁盘/连接池瞬态错误均被 `IsTransientDBError` 识别为可重试故障，批事务整体回滚且游标绝不推进，仅确定性业务/约束毒丸经 O(log N) 二分分裂后单条隔离进 `_sync_dlq`。
6. **时钟单调与 Outbox 永久留存保护（`internal/engine/engine.go` / `internal/storage/gc.go`）**：每次提交持久化 `hlc_commit_floor`，新进程启动自动恢复防止重启 HLC 倒退导致并发冲突误判；默认 `outbox_max_retention_days: 0`，Outbox GC 严格受限于全部配置邻居（含当前正在重启的离线邻居）的持久确认下界 `min(max(push, peer_pull_ack))`，绝不会在某节点发版停机期间提前清理其未拉取的历史事件。

---

## 3. 更新发布期 6 大风险审计总览（`REL-01` ~ `REL-06`）

| 编号 | 严重度 | 风险场景 | 原有缺陷与根因 | 潜在生产后果 | 处置状态与结论 |
| --- | --- | --- | --- | --- | --- |
| **REL-01** | **高** | 独立生产进程收 `SIGTERM` 停机（Ferry / systemd 重启） | `cluster.Manager.Close()` 先执行 `m.cancel()` 再调用 `a.Stop()`，瞬间取消所有 `NodeAgent` 后台循环的父 `ctx`，使 `NodeAgent.Stop()` 内设计的 5 秒优雅排水窗口形同虚设。 | 停机瞬间强制打断在途 DB 事务提交与对端 Push 确认，且若开启 HA 租约易触发排空超时跳过立即释放，拉长接管切换时间。 | **已修复**：`Manager.Close()` 改为先解锁并行调用所有 `agent.Stop()` 完成 5 秒优雅排水及 HA 租约释放，再执行 `m.cancel()` 与关闭 DB。 |
| **REL-02** | **高** | `trigger_outbox` 节点以 `rules: []` 启动（如 `branch-zz` / `station-zz-formal`）或高版本空规则覆盖 | 节点边车缺失持久化配置（或被更高版本 `rules: []` 覆盖）且业务表留有触发器时，`captureLocalChangesBatch`/`Legacy` 将所有未匹配规则的 `_sync_raw_capture` 记录直接批量 `DELETE`，且无任何指标或日志告警。 | 节点刚启动尚未收到集团热下发规则期间的本地触发器写入会被**静默删除永久丢失**；残留孤儿触发器表亦无从察觉。 | **已修复**：零规则时暂停轮询与删除 `_sync_raw_capture` 并置 `treesync_raw_capture_paused_no_rules=1`；有规则时严格区分“显式禁用表（静默消化）”与“无规则孤儿表（限频 WARN + 指标计数）”。 |
| **REL-03** | **高** | 业务滚动发版含 `ADD COLUMN` 且规则使用 `IGNORE_EXTRA_COLS`（当前生产默认） | ① 目标尚未加列、源先加列并写新列时，`IGNORE_EXTRA_COLS` 直接静默剔除目标缺失列，既无告警也无监控指标；② 首次探测列缺失记入 `checkedMissing` 后，需等完整 30 秒 `schemaCacheTTL` 才复查，期间即使目标已完成加列仍继续丢弃该列值；③ 源端加列后存在 0~30 秒触发器重建窗口。 | 滚动发版窗口内新增字段数据在目标库静默变 `NULL`/默认值且长期不可见，直至人工核对才发现。 | **已加固 + SOP**：新增 `FilterColumnsForTargetWithDropped`、限频 WARN、`treesync_schema_extra_cols_dropped_total` 指标与 **3 秒 `missingColRecheckTTL`** 短周期复查；配合第 5.2 节“目标先加列 + `/api/v1/schema/discover`”SOP 彻底封堵。 |
| **REL-04** | **中** | 启动 YAML 规则修改被边车覆盖、发布前无风险摘要、Ferry 探针仅查 `/healthz` 或 TCP | ① 同版本 YAML 与边车库 `cluster_config` 内容漂移时 `ResolveStartupConfig` 静默忽略 YAML 不告警；② `ferry.yaml` 对 `treesync-group` 仅查 `/healthz`、对 `treesync-node` 仅查 `tcp: 27310`，不校验 DB 连通与采集就绪。 | 误以为发版新 YAML 已生效而实际仍在跑旧规则；进程刚起监听但 DB/采集未就绪就被 Ferry 判定发布成功。 | **已修复**：新增摘要漂移与空规则覆盖 WARN 日志、`serve --check-config` 发布诊断摘要，并将 `ferry.yaml` 健康检查全部升级为 `/readyz`。 |
| **REL-05** | **高（运维红线）** | `enable_leader_lease=false`（当前默认）时同节点新旧双进程重叠运行 | `NodeAgent.Stop()` 在步骤 2 先关闭 `:27310` 端口再等待步骤 4 在途事务排空；进程级锁 `outboxWriteTracker` 与 `applyKeyLocks` 仅驻留内存。若新旧两进程同时操作同一业务库与边车库，会出现双活并发读写。 | 并发扫 `_sync_raw_capture`、MVCC `outbox` `seq_id` 乱序跳号、以及并发 `FIELD_MERGE` 行级 TOCTOU 覆盖。 | **运维守则**：非 HA 节点发版必须严格串行（等旧进程完全退出后再拉起新进程）；如需零停机重叠切换或双机热备，必须先开启 `tuning.enable_leader_lease: true`。 |
| **REL-06** | **中（运维边界）** | 跨大版本滚动顺序、版本回退、长任务中断与非触发器模式发布 | ① 旧版控制面/节点不含 `X-TreeSync-Request-ID` 签名；② 新版自动迁移新增边车表（如 13 表中的 `_sync_users`/`_sync_sessions`）或新配置结构后直接回退旧版二进制；③ `onlineSnapshots` 驻留内存（重启返 `410 SNAPSHOT_EXPIRED`）；④ `mysql_binlog` 长时间停机遇 Binlog Purge（`BINLOG_PURGED`）、MySQL 5.6 单触发器限制、`watermark_poll` 仅采扫描态。 | 跨版本管理写报 401/403、初始化任务中断需重来、Binlog 超清理周期需走历史缺口对账重建。 | **运维守则**：纳入第 5.1 / 5.3 节标准发版与回退 SOP（先升集团、临时开 `admin_write_allow_legacy`、避开初始化/大对账窗口、遵循模式边界）。 |

---

## 4. 核心代码与配置加固细节

### 4.1 独立进程优雅停机排水修复（`REL-01`）

- **改动文件**：`backend/internal/cluster/manager.go`（`Manager.Close()`，`L464-L490`）
- **根因与修复**：
  - 修复前：`Manager.Close()` 首行直接调用 `m.cancel()`，导致传递给 `agent.StartBackgroundLoop(m.ctx)` 的父级 `context.Context` 立即被取消；正在执行 `SyncOnce`、批事务落盘或 HA 租约释放的协程瞬间收到 `context.Canceled`，完全绕过了 `NodeAgent.Stop()`（`backend/internal/server/node_server.go:1153-1219`）中预留的 5 秒排空宽限期。
  - 修复后：`Manager.Close()` 先在 `m.mu` 锁内复制出所有 `agents` 切片并释放锁，随后使用 `sync.WaitGroup` 并发调用每个 `agent.Stop()`：
    1. 关闭 `stopCh` 阻止所有后台循环开启新一轮调度（6 条后台循环均已监听 `<-a.stopCh`），但保持 `loopCtx` 存活；
    2. 5 秒宽限期内依次排空 Data Plane HTTP Handler、反向 WS 隧道 `TunnelHub.Shutdown(5s)` 以及所有 `inFlight` 同步事务提交；
    3. 仅当全部本地写路径完整排空后，立即释放 `_sync_leader_lease`（让新进程或热备毫秒级无等待接管；若排空超时则主动不释放，依赖租约 TTL 防止双活脑裂）；
    4. 待所有 `agent.Stop()` 返回后，才执行 `m.cancel()` 并关闭底层数据库连接池。

### 4.2 `trigger_outbox` 空规则暂停保护与孤儿触发器观测（`REL-02`）

- **改动文件**：`backend/internal/engine/engine.go`、`backend/internal/engine/batch_engine.go`、`backend/internal/model/events.go`
- **实现机制**：
  1. **零规则暂停排空**：新增 `NodeEngine.hasNoConfiguredRules()`，当节点运行在 `trigger_outbox` 模式且既无显式表规则也无通配规则（`len(ruleByTable) == 0 && len(wildcardRules) == 0`）时，`captureLocalChanges` 立即置位 `rawCapturePausedNoRules = true`、输出 30 秒限频 `WARN` 日志并直接返回 `(0, true, nil)`——**绝不读取更不删除 `_sync_raw_capture`**。一旦集团通过 `HotReloadConfig` 下发规则（或持久化配置加载生效），`rawCapturePausedNoRules` 自动清零，暂停期间积累的所有本地业务写入按原 `raw_id` 顺序完整捕获并同步至全网。
  2. **禁用规则 vs 孤儿触发器精确区分**：在 `captureLocalChangesBatch` 与 `captureLocalChangesLegacy` 中，当某条 `_sync_raw_capture` 记录：
     - `ok && !rule.Enabled`（表已在规则中配置但被显式停用）：沿用原有逻辑静默消费清理，避免 `_sync_raw_capture` 膨胀；
     - `!ok`（当前配置中完全没有该表规则，典型原因包括误删规则或历史残留孤儿触发器）：在事务提交/确认后调用 `recordUnmatchedRawDiscarded`，按表累计 `rawCaptureUnmatchedDiscarded` 计数器并输出 30 秒限频 `WARN`（明确列出表名与丢弃条数，提醒运维检查规则或清理孤儿触发器）。

### 4.3 `IGNORE_EXTRA_COLS` 丢列指标、告警与 3 秒短周期复查（`REL-03`）

- **改动文件**：`backend/internal/storage/adapter.go`、`backend/internal/engine/engine.go`、`backend/internal/engine/batch_engine.go`
- **实现机制**：
  1. **精准返回被过滤列**：`storage.FilterColumnsForTargetWithDropped(row, targetCols, policy)` 返回过滤后的行、按字典序排序的被丢弃列名列表及错误（`FilterColumnsForTarget` 复用该方法，保持 100% 向后兼容）。
  2. **丢列计数与限频告警**：`NodeEngine.filterTargetSchema` 在 `IGNORE_EXTRA_COLS` 真正裁剪掉目标缺失列时，调用 `recordExtraColsDropped(tableName, dropped)` 递增 `schemaExtraColsDropped` 计数器，并按 `(table, droppedCols)` 维度每 30 秒输出一条 `WARN` 日志，彻底告别静默丢列。
  3. **3 秒短周期缺失列复查（`defaultMissingColRecheckTTL = 3s`）**：在 `cachedTableCols` 中新增 `missingCheckedAt time.Time`。当远端事件携带目标缺失列时，首次立即刷新目标库结构确认；若确认目标库仍缺失该列，后续写入不再等待长达 30 秒的 `schemaCacheTTL`，而是每 **3 秒**自动复查一次目标表结构（对无额外列的正常同步零额外 `information_schema` 查询开销）。一旦目标库完成 `ALTER TABLE ADD COLUMN`，最多 3 秒内即自动识别新列并停止丢列。

### 4.4 启动配置漂移告警、`--check-config` 摘要、双平面指标与 Ferry `/readyz`（`REL-04`）

- **改动文件**：`backend/internal/engine/engine.go`、`backend/cmd/treesync/main.go`、`backend/internal/server/node_server.go`、`backend/internal/console/console_api.go`、`ferry.yaml`
- **实现细节**：
  1. **启动配置漂移显性告警（`resolvePersistedConfig`）**：
     - 当启动 YAML 与边车库 `cluster_config` 版本号相同但 `model.ComputeConfigDigest` 不一致时，打印明确 `WARN`（列出 `yaml_rules` 与 `db_rules` 数量，提示保留 DB 持久化配置，请通过 Web 控制台修改规则或显式递增 `config_version`）；
     - 当启动 YAML 版本更高且 `rules: []` 覆盖掉边车库原有非空规则时，打印高优先级 `WARN` 提示 `trigger_outbox` 原始采集将保持暂停直至规则恢复。
  2. **发布前 CLI 预检摘要（`treesync serve --check-config`）**：新增 `formatCheckConfigSummary`，在校验 YAML / 环境变量 / TLS 通过后输出结构化一行配置摘要与关键发布提示（`leader_lease=false` 提示严禁新旧重叠、`IGNORE_EXTRA_COLS` 提示先目标后源加列 + `/api/v1/schema/discover`、`rules=[]` 提示暂停排空保护）。
  3. **Ferry 就绪探针升级（`ferry.yaml`）**：
     - `treesync-group`：`http://127.0.0.1:27320/healthz` → **`http://127.0.0.1:27320/readyz`**；
     - `treesync-node`：`tcp: "27310"` → **`http://127.0.0.1:27310/readyz`**；
     确保数据库连通性、采集就绪状态、时钟与 HA 租约全部健康后才算部署就绪。
  4. **双平面 Prometheus 指标与 `NodeRuntimeStats` 字段**：
     - `model.NodeRuntimeStats` 新增 3 个 `omitempty` 字段：`schema_extra_cols_dropped_total`、`raw_capture_paused_no_rules`、`raw_capture_unmatched_discarded`；
     - 数据面 `GET :27310/metrics` 与控制面 `GET :27320/metrics`（带 `node="<id>"` 标签）同步暴露：
       - `treesync_schema_extra_cols_dropped_total`（Counter）：`IGNORE_EXTRA_COLS` 累计丢弃的目标缺失列事件次数；
       - `treesync_raw_capture_paused_no_rules`（Gauge，`0|1`）：`trigger_outbox` 是否因零规则暂停消费 `_sync_raw_capture`；
       - `treesync_raw_capture_unmatched_discarded_total`（Counter）：无规则孤儿表累计丢弃的 `_sync_raw_capture` 行数。

---

## 5. 生产环境零丢数更新发布 SOP

### 5.1 TreeSync 自身版本更新发布 SOP

1. **发版前预检（必须执行）**：
   - 使用与目标节点完全一致的环境变量运行预检：
     ```bash
     ./treesync serve --check-config --config /etc/treesync/node.yaml
     ```
     核对输出的 `node`、`driver`、`capture_mode`、`config_v`、`rules` 与风险提示。
   - 在控制台或 `/metrics` 确认集群处于稳态：`treesync_open_history_gaps == 0`、`treesync_dlq_pending == 0`、无正在进行中的大表在线初始化（`bootstrap-db`）或整库对账修复。
2. **推荐滚动升级顺序（自上而下）**：
   - **第一步**：升级集团根节（`group-hq` / `treesync-group`）与前端（`treesync-web`）。跨大版本升级若仍有旧版下级节点向新版发起管理写请求，可先在接收端临时设置 `tuning.admin_write_allow_legacy: true`，全网升完后关闭。
   - **第二步**：逐台滚动升级分公司节点（`branch-smx`、`branch-zz`）。
   - **第三步**：逐台滚动升级站级节点（`station-smx-formal`、`station-smx-temp`、`station-zz-formal`）。
3. **单实例停旧启新铁律（`REL-05`）**：
   - 当 `tuning.enable_leader_lease: false`（当前生产默认）时，**严禁在同一台主机或同一数据库上同时运行新旧两个 TreeSync 进程**。由 Ferry / systemd 执行标准的“发送 `SIGTERM` → 等待旧进程退出（最多 5~8 秒排空）→ 启动新进程 → 检查 `/readyz` 返回 `200`”。
   - 若未来需要零停机双进程热备切换，必须先在双机配置中同时启用 `tuning.enable_leader_lease: true` 并接入 `/readyz` 切流。
4. **发版后核验**：
   - 核对各节点 `GET /readyz` 返回 `200`（`db_ok: true`、`capture.ready: true`）；
   - 核对 `GET /metrics` 中 `treesync_raw_capture_paused_no_rules == 0`、`treesync_raw_capture_unmatched_discarded_total` 未增长、`treesync_schema_extra_cols_dropped_total` 未增长；
   - 在控制台「配置发布状态」与拓扑大屏确认全树节点 `online` 且无 `CONFIG_STALE` / `CONFIG_CONFLICT` 告警。

### 5.2 业务系统发版含 DDL 变更零丢数 SOP（应对 `REL-03`）

当业务版本包含表结构变更（尤其是 `ADD COLUMN`）且同步规则配置了 `schema_mismatch_policy: IGNORE_EXTRA_COLS` 时：

1. **开启了 `sync_ddl: true` 的规则表**：
   - 优先在单一权威节点（建议 `group-hq`）执行 `ALTER TABLE ... ADD COLUMN` 或严格无损扩宽（`MODIFY COLUMN`），并**立即调用 `POST /api/v1/schema/discover`**（或在控制台点「扫描新表/新列」），消除 0~30 秒触发器重建窗口并立即将 `OpDDL` 广播至全网；
   - 确认所有下游节点 DDL 已生效后，再发布开始写入新列的业务代码。
2. **关闭了 `sync_ddl`（手工维护各节点表结构）的规则表（当前试点生产形态）**：
   - **严格遵循“先扩目标、再扩源、立即刷触发器、最后上业务代码”四步法**：
     1. 先在**所有参与同步的节点**（集团 + 分公司 + 全部站级）执行 `ALTER TABLE ... ADD COLUMN`（建议新增列允许 `NULL` 或带安全默认值）；
     2. 在各节点（或经集团控制台触发）立即调用 `POST /api/v1/schema/discover`，立刻重建全网触发器消除 0~30 秒漏捕新列窗口；
     3. 待全网表结构与触发器就绪后，再滚动发布开始读写新列的业务应用；
     4. 若因操作失误出现源端先写新列导致 `treesync_schema_extra_cols_dropped_total > 0`，待目标补齐列后（≤3 秒自动停止丢列），在控制台对受影响表执行一次 **16 分桶 Merkle 对账与修复** 即可无损补齐历史缺失列值。
3. **破坏性 DDL（`DROP COLUMN` / `RENAME COLUMN` / `DROP TABLE` / `TRUNCATE` / 改主键）**：
   - TreeSync 严格禁止自动广播破坏性 DDL，请严格遵循 [TS-DOC-16（第 5 节）](16-ddl-audit-and-hardening.md) 的多步零停机规范执行。

### 5.3 跨版本回退、长任务窗口与非触发器模式边界（`REL-06`）

1. **版本回退注意事项**：
   - 新版启动时可能通过 `_sync_schema_migrations` 自动幂等新增边车表（如 13 表中的 `_sync_users` / `_sync_sessions`）或持久化更高版本的 `cluster_config` / 分页修复清单；回退前应先确认目标旧版是否兼容当前持久化数据格式，严禁在回退时清空 `treesync_meta`（否则会重置 `node_epoch` 与游标，需要重新对账）。
2. **避开长运行事务/会话窗口**：
   - **在线快照初始化（`bootstrap-db`）**：`onlineSnapshots` 会话驻留内存，期间重启节点会导致分页请求返回 `410 SNAPSHOT_EXPIRED`；只需等待节点重启就绪后重新触发未完成表的初始化即可（已提交页与增量位点不受影响，绝不丢数）。
   - **大表对账明细（`reconcile/reports`）**：临时 SQLite 报告文件位于发起控制面本地，重启控制面后旧 `detail_id` 返回 `410`，重新发起只读对账即可。
   - **分页对账修复（`reconcile/repair`）**：计划页与检查点已持久化于边车库，重启后使用**相同的 `repair_id`** 即可幂等续跑，绝不重复写入。
3. **非 `trigger_outbox` 采集模式发版边界**：
   - **`mysql_binlog` 模式**：停机窗口必须远小于 MySQL `binlog_expire_logs_seconds`；若停机超期导致已确认位点对应日志被清理，启动会安全拦截并登记 `BINLOG_PURGED` 历史缺口，需通过控制台「历史缺口断点重建」恢复基线；升级前确认旧进程已追平，开启 `binlog_row_metadata=FULL` 可提升跨 DDL 历史列容错。
   - **MySQL 5.6（单触发器限制）**：常规重启（触发器体不变）零影响；仅当规则或表结构变更导致必须重建触发器时，需短暂业务停写并排空 `_sync_raw_capture` 后重建。
   - **`watermark_poll` 模式**：仅能捕获扫描时刻的行终态，无法感知停机窗口内同主键被覆盖的中间版本或物理硬删除；升级前应暂停写入待最后一轮 `Ack` 落盘后再切换。

### 5.4 发布期新增 Prometheus 告警规则建议

| 指标名称 | 推荐告警条件 | 含义与应急处置 |
| --- | --- | --- |
| `treesync_schema_extra_cols_dropped_total` | `increase(...[5m]) > 0` | `IGNORE_EXTRA_COLS` 正在因目标缺列丢弃字段；查看节点日志 `[TreeSync Schema] WARN` 确认表名与列名，尽快在目标库补齐列（≤3s 自动恢复），随后执行 Merkle 对账补齐窗口内缺失列值。 |
| `treesync_raw_capture_paused_no_rules` | `== 1` 持续 `> 2m` | `trigger_outbox` 节点当前无任何同步规则，已主动暂停排空 `_sync_raw_capture` 防止丢数；检查集团控制台是否已挂载该节点并成功下发规则，确认配置发布后指标自动归 `0`。 |
| `treesync_raw_capture_unmatched_discarded_total` | `increase(...[5m]) > 0` | `_sync_raw_capture` 收到无对应配置规则表的触发器记录并被丢弃；查看 `[TreeSync CDC] WARN` 排查是漏配同步规则还是业务表残留了历史孤儿触发器。 |
| `treesync_open_history_gaps` | `> 0` | 存在 `BINLOG_PURGED` / `OUTBOX_FORCE_PRUNED` / `OUTBOX_REPLAY_GAP` 历史缺口；按控制台缺口链路执行断点重建与核销。 |

---

## 6. 自动化回归与实测验收记录

### 6.1 新增及增强专项自动化测试矩阵

| 测试用例 | 所在文件 | 验证目标 | Windows 结果 | Linux `-race` 结果 |
| --- | --- | --- | --- | --- |
| `TestFilterColumnsForTargetWithDropped` | `backend/internal/storage/adapter_filter_test.go` | `IGNORE_EXTRA_COLS` 稳定排序返回丢弃列名、`STRICT` 拒绝缺列、全列匹配零丢弃 | **PASS**（0.00s） | **PASS**（零竞态） |
| `TestTriggerOutboxNoRulesPreservesRawCaptureUntilConfigArrives` | `backend/internal/engine/release_hardening_test.go` | `rules: []` 启动时暂停排空 `_sync_raw_capture`（保留全部原始写入、置 `RawCapturePausedNoRules=true`），热下发规则后自动恢复并完整入 Outbox 零丢数 | **PASS**（0.05s） | **PASS**（零竞态） |
| `TestTriggerOutboxDisabledVsOrphanRawCapture` | `backend/internal/engine/release_hardening_test.go` | 显式禁用规则静默消化不误报；无规则孤儿触发器表精准累加 `RawCaptureUnmatchedDiscarded` 并打印 WARN | **PASS**（0.03s） | **PASS**（零竞态） |
| `TestIgnoreExtraColsMetricsAndFastRecoveryAfterTargetDDL` | `backend/internal/engine/release_hardening_test.go` | 目标缺列时 `SchemaExtraColsDroppedTotal` 递增，目标 `ALTER TABLE ADD COLUMN` 后在短复查周期内（远小于 30s）自动恢复写入新列且不再计数 | **PASS**（0.09s） | **PASS**（零竞态） |
| `TestResolveStartupConfigSameVersionDigestDrift` | `backend/internal/engine/release_hardening_test.go` | 同版本 YAML 与 DB 摘要不一致时保留 DB 配置并输出清晰 WARN；高版本 `rules: []` 覆盖持久化规则时输出暂停保护 WARN | **PASS**（0.03s） | **PASS**（零竞态） |
| `TestStandaloneManagerCloseDrainsInFlightSyncBeforeCancel` | `backend/internal/cluster/release_graceful_shutdown_test.go` | `Manager.Close()` 在途 `SyncOnce` 持锁运行期间不会提前 `cancel` 父 `ctx`，待在途提交优雅排空完成后才取消与关库 | **PASS**（0.30s） | **PASS**（零竞态） |
| `TestStandaloneManagerCloseReleasesHALeaseAfterDrain` | `backend/internal/cluster/release_graceful_shutdown_test.go` | 开启 `enable_leader_lease=true` 时 `Manager.Close()` 先排空再干净释放租约，新发布进程立即无等待接管主节点（`fencing_term` 单调递增） | **PASS**（0.23s） | **PASS**（零竞态） |
| `TestRollingRestartZeroDataLossEndToEnd` | `backend/internal/cluster/release_graceful_shutdown_test.go` | 三级树（`group-hq` ↔ `branch-smx` ↔ `station-s1`）逐节点依次 `Close()` 重启并伴随停机期间双端持续并发写入，最终全树 Merkle 100% 一致、0 死信、0 缺口 | **PASS**（0.68s） | **PASS**（零竞态） |
| `TestDataPlaneMetricsExposeReleaseZeroLossCounters` | `backend/internal/cluster/release_graceful_shutdown_test.go` | 数据面 `/metrics` 正确暴露 3 项新增发布期 Prometheus 指标及实时数值 | **PASS**（0.03s） | **PASS**（零竞态） |
| `TestFormatCheckConfigSummaryHighlightsReleaseNotes` & `TestStage3_ControlPlaneStandbyRejectsWritesAndExposesStage3Metrics` | `backend/cmd/treesync/main_test.go` / `backend/internal/console/console_api_test.go` | `--check-config` 摘要覆盖 `leader_lease` / `IGNORE_EXTRA_COLS` / `rules=[]` 提示；控制面 `/metrics` 暴露按 `node` 标记的 3 项新增发布期指标 | **PASS**（0.00s / 0.03s） | **PASS**（零竞态） |

### 6.2 全量测试包、静态检查与 Linux `-race` 验收结果

1. **Windows 本机全量 14 个核心包回归（`go test -count=1`）**：
   - `./internal/storage`：**PASS**（3.071s）
   - `./internal/cdc`：**PASS**（4.421s）
   - `./internal/engine`：**PASS**（6.012s）
   - `./internal/server`：**PASS**（8.513s）
   - `./internal/cluster`：**PASS**（42.662s）
   - `./internal/console`：**PASS**（16.493s）
   - `./cmd/treesync`：**PASS**（4.184s）
   - `./internal/conflict` / `./internal/hlc` / `./internal/model` / `./internal/reconcile` / `./internal/rules` / `./internal/topology` / `./internal/transport`：**全部 PASS**
2. **Linux `golang:1.27.5` 容器全量 `-race` 竞态回归（7 核心包全绿，0 Data Race）**：
   - `go vet ./internal/... ./cmd/...`：**PASS**（Exit Code 0）
   - `go test -race -count=1 ./internal/storage ./internal/cdc ./internal/engine ./internal/server ./internal/cluster ./internal/console ./cmd/treesync`：
     - `internal/storage`（4.097s）、`internal/cdc`（2.431s）、`internal/engine`（9.635s）、`internal/server`（23.557s）、`internal/cluster`（103.683s）、`internal/console`（73.602s）、`cmd/treesync`（1.799s）—— **全部 PASS**。
3. **编译与生产配置 `--check-config` 实测**：
   - `go build ./internal/... ./cmd/...`：**PASS**（Exit Code 0）。
   - `deploy/pilot/configs/group-172.22.18.28.yaml` 实测输出：
     ```text
     TreeSync startup configuration is valid
       node=group-hq driver=mysql capture_mode=trigger_outbox config_v=1 rules=2 leader_lease=false
       note: tuning.enable_leader_lease=false (ensure old process exits completely before starting new process during deploy)
       note: 2 enabled rule(s) use IGNORE_EXTRA_COLS (roll out ADD COLUMN + /api/v1/schema/discover across all nodes before writing new columns)
     ```
   - `deploy/pilot/configs/branch-41.68.171.201.yaml` 实测输出：
     ```text
     TreeSync startup configuration is valid
       node=branch-zz driver=mysql capture_mode=trigger_outbox config_v=1 rules=0 leader_lease=false
       note: tuning.enable_leader_lease=false (ensure old process exits completely before starting new process during deploy)
       note: YAML declares rules=[] (persisted DB config will be restored on boot; raw capture draining pauses until rules are active)
     ```

### 6.3 本机 Docker 7 库真实容器矩阵 E2E 验收（50 / 50 PASS · 总耗时 8m7s）

基于 `scripts/run-db-matrix-e2e.ps1` 拉起真实 **`mysql:5.6`、`mysql:5.7`、`mysql:8.0`、`mysql:8.4`、`mysql:9`、`mariadb:11.4`、`postgres:17`** 7 台数据库容器，运行全部 45 项矩阵用例（含新增 `backend/e2e/doc17_release_zero_loss_matrix_test.go` 两项真 MySQL 专项用例）与 5 项 Binlog 清理/血统用例：

| 真库 E2E 用例 / 套件 | 覆盖真实容器与模式 | 实测验证场景与断言 | 结果 |
| --- | --- | --- | --- |
| `TestMatrix_Doc17_ReleaseZeroLoss_RollingRestartAndGuards_MySQL84_MySQL80_MySQL57` | MySQL 8.4（集团）↔ MySQL 8.0（分公司，`reverse_ws_tunnel`）↔ MySQL 5.7（站级，`direct_push_pull`），独立 `meta_db` | ① 三节点依次经 `cluster.Manager.Close()` 优雅停机并重启，期间对停机节点与存活节点持续执行真实业务 `INSERT`/`UPDATE`，最终全树 16 分桶 Merkle 100% 一致、0 DLQ、0 缺口；② MySQL 8.4 新增列而 MySQL 8.0 暂缺列时 `SchemaExtraColsDroppedTotal` 递增，目标 `ALTER TABLE ADD COLUMN` 后 3.5s 内自动复查恢复写入且不再丢列；③ MySQL 8.0 `rules: []` 启动期间保留触发器写入的 `_sync_raw_capture`，热下发规则后无损追平，并对无规则孤儿触发器表精确计数 `RawCaptureUnmatchedDiscardedTotal=2` | **PASS**（14.79s） |
| `TestMatrix_Doc17_MySQL84_HALeaseGracefulReleaseOnManagerClose` | MySQL 8.4（`enable_leader_lease=true`，20s TTL，独立租约连接池 + `mysql_ha_source`） | `cluster.Manager.Close()` 优雅排空后立即释放 MySQL 租约行，新发布进程在 `<2s`（远小于 20s TTL）内无缝接管主节点且 `fencing_term` 单调递增至 `2` | **PASS**（1.52s） |
| 全量 7 数据库矩阵必跑套件（含 DOC-10 / 11 / 13 / 15 / 16 / 17） | MySQL 5.6 / 5.7 / 8.0 / 8.4 / 9 + MariaDB 11.4 + PostgreSQL 17 | `go test -tags=dbmatrix -count=1 ./e2e -run ^TestMatrix_` 全量必跑 45 项用例 | **45 / 45 PASS**（423.531s） |
| Binlog 清理与源血统专项套件 | MySQL 8.4 + MariaDB 11.4 | `TestDoc10BinlogPurge` / `TestDoc15Binlog*` / `TestDoc15MariaDBBinlogTransactionAnchor` 5 项必跑用例 | **5 / 5 PASS**（26.357s） |
