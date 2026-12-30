# TS-DOC-20：全栈第二轮深度审计与真库/并发/图引擎专项加固报告

> **适用版本**：TreeSync / GraphSync v1.4.5（深度审计 Round 2 加固）  
> **日期**：2026-12-26  
> **范围**：全量后端 Go 1.27.5 15 个核心包（`engine` / `rules` / `conflict` / `reconcile` / `topology` / `model` / `storage` / `cdc` / `transport` / `server` / `cluster` / `console` / `cmd/treesync`）、DBA 初始化脚本（`deploy/sql/`）与 React 19 + TypeScript + React Flow 控制台（`frontend/src/`）。  
> **验证闭环**：Docker Linux `go vet` + `go test -race -count=1` 全量零竞态、7 数据库矩阵 50/50（MySQL 5.6/5.7/8.0/8.4/9 + MariaDB 11.4 + PG 17 + Binlog 清理/血缘专项）、21 容器 10-DB GraphSync 全场景与 37 并发压测 10/10、6 节点 TreeSync 集群 22/22、`tsc -b && vite build` 零告警。

---

## 一、四批次系统级深度修复总览

### Batch 1 — 核心同步引擎、规则校验、冲突合并与对账（`engine` / `rules` / `conflict` / `reconcile` / `topology`）
1. **死锁与锁序彻底消解**：
   - `RetryDLQ` 引入独立重试锁，彻底解耦 `applyKeyLocks`，消除 `RetryDLQ -> applySingleEvent` 自死锁及与 `ApplyBatch`/`CaptureLocalChanges` 之间的 3 条 AB-BA 死锁路径。
2. **Graph 模式 Outbox 保留、重放缺口与重发防丢数**：
   - `PruneSidecarSafe` / `outboxConfirmationGraph` 显式区分 `hasNonLagEdge`，防止设置 `MaxLagRetentionHours` 的慢边误触发零丢失边的无界强删，同时修复单滞后边无法正常回收的缺陷；
   - `hotReloadGraphConfig` 重启暂停 `from_now` 边检查既有 `peer_pull_ack` / `push` 位点防止被 `pull_floor` 覆写丢数，并补齐 Tree → Graph 首次切换的尾水位锚定；
   - `forcePrunedOutboxGaps` 对已禁用边亦评估路由，杜绝强清理窗口漏记 `OUTBOX_FORCE_PRUNED`；
   - `CheckOutboxReplay` 无条件前置 `OUTBOX_FORCE_PRUNED` 拦截，`BuildOutboxGaps` 实时刷新 `openHistoryGaps` 并同步重置内存 `outboxRing`。
3. **冲突合并、异步 Binlog 与回放一致性**：
   - `applyShardLocked` / `applySingleEvent` 中 `authoritativeRevoke` 保留源 `evt.HLC`（防止同源后续写入被伪造大 HLC 永久丢弃）；
   - `captureLocalChanges` 新增 `mergeLiveUntouchedColumns`：当异步 Binlog 或滞后本地 `UPDATE` 在远端 `FIELD_MERGE` 合并后才到达时，仅针对跨源行（`meta.LastOriginNode != localNodeID`）从活库回填未变更列，既保持单写者零额外查询开销，又根治合并列被旧镜像覆盖并经下游 `SOURCE_WINS` 扇出扩散的漂移；
   - `FieldMergeResolver` 并发 `DELETE` 败给活行时抬升低于删除 HLC 的列时间戳防 3 节点 CRDT 分叉；`TargetWinsResolver` 补齐规范化值比对、`DELETE` 覆盖与 `OpRevokeDelete` 保护；
   - `applyDMLSegment` 同表混合 Delete + 非 Delete 分段保序防唯一索引冲突与主键更新误入 DLQ；`applyDDLEventInternal` 校验 `remoteSchema.TableName == evt.TableName` 并阻断 `_sync_*`/`sqlite_*`；
   - `ApplySnapshotPage` 在 Graph 模式统一走 `resolveApplyRule` 并补齐 `OriginPriority`；`ProjectEventForEdge` 始终填充 `SourceTable`，列裁剪单向边基于投影签名派生 `EventID` 修复分歧菱形丢列。
4. **静态图论校验、数值安全与 Merkle v2 边界**：
   - `ValidateGraph` 将 `>=3` 节点强连通分量重构为“精确可中继环路边集 BFS 采集 + 独立内嵌 2 节点对向写对校验”，既精准拦截真多跳环与内嵌对向 `LOCAL_ONLY` 写冲突，又杜绝全 `LOCAL_ONLY` 非中继拓扑误报 `CYCLE_NON_CONVERGENT_CONFLICT`；同步补齐跨通配符交集见证、重命名 Fan-In 源表自增主键检查与含双向边分歧菱形检测；
   - `rules.toBigRatExact` 增加指数长度与范围上限守卫，拦截 `"1e999999999"` 等超大指数 OOM DoS；`ConvertTreeConfigToGraphChecked` 修复通配符拆分与禁用路由表漏排除；`cron.go` 防步长溢出；`graph.go` 先验 ID 后 TrimSpace；
   - `reconcile.canonicalizeDateText` 消除短文本 `[:19]` 切片越界 Panic，`CanonicalValueV2` 正确归一化 `time.Time` `LogicalDate` 并修复 `<1000ns` 尾随小数点。

### Batch 2 — 三库存储引擎、CDC（Binlog / 触发器）与 DBA SQL（`storage` / `cdc` / `deploy/sql`）
1. **跨库数据类型与时区无损保真**：
   - 全链路修复二进制列编解码（`scanDynamicRows`、`binlogRowToMap`、PostgreSQL `\x<hex>` 与 `CoerceSQLiteValueForType`）；
   - MySQL GC 截止时间改用 `FROM_UNIXTIME` 对齐数据库时钟，Binlog 流强制 UTC 会话并输出 RFC3339 `TIMESTAMP`，`scanDynamicRows` 严格区分带时区时间列；
   - SQLite >48 列宽表触发器废弃丢失 `NULL` 的 `json_patch`，改用零丢 `NULL` 字符串拼接；`TriggerOutboxCapture` 按 `EncodePKValues` 规范化复合主键解决含 `|`/`ts2:` 主键误删。
2. **全版本数据库兼容性与性能加固**：
   - MySQL `VIRTUAL GENERATED` 列自动识别并放行对应 `SkippedColumns`，避免触发 Binlog fail-closed；
   - PostgreSQL 10/11 按版本号动态拼接 `is_generated`，恢复 `BuildPostgresSystemTableDDLs` 中面向 v1.3.6 存量升级的幂等 `ALTER TABLE _sync_row_meta ADD COLUMN IF NOT EXISTS`；`pgSnapshotPrimaryKey` 冲突后回滚并自动回退 `pgSnapshotGuarded`；`BuildPostgresModifyColumnDDL` 修复无约束 `NUMERIC` 误窄化与 `SMALLINT`/`REAL` 扩宽失效；
   - MySQL `execMySQLPKBoundUpsert` 启用 `probeBeforeLock=true`，无二级唯一索引表直走多行 `ON DUPLICATE KEY UPDATE` 减少锁查询；`runMySQLMigrations` 使用 `GET_LOCK` 串行化并幂等容忍 `1060/1061`；离线 Handoff 按版本兼容 `skip_slave_start`/`skip_replica_start`；
   - 保留 MySQL 8.4 Doc 11 双槽 `_sync_gen_*` 触发器平滑热切换与 Doc 17 孤儿触发器可观测契约；`auth_store.go` 消除 `UpdateUser`/`DeleteUser` AB-BA 死锁并接入 `RetryTransient`；`repair_configs.go` 修复计划分页双倍计费；`repair_retention.go` 补齐 LIKE 转义；`normalizeBatchPKLookupKey` 仅对纯数值去尾零并禁止歧义键模糊回填。
3. **Binlog 血缘与闲置位点严格保护（`cdc/mysql_binlog.go`）**：
   - `ROLLBACK` 事务严禁污染 `mysqlBinlogGTIDs`；`Ack` 与 `stopStream` 增加 `streamGen` 代际校验防降备倒退位点；
   - 闲置位点推进严格要求前向单调（`pos.Compare(lastSavedPos) > 0`）、`quietAnchor != nil`、`(!mysqlGTID || quietGTIDs != nil)` 与 `>=30s` 节流，并在收到真实业务提交或 `Ack()` 时清空待落盘闲置位点，且不提前推进内存 `resumePos` 覆盖未持久化事务，完整守住 `RESET BINARY LOGS` 历史篡改检测（`BINLOG_HISTORY_CHANGED`）。
4. **DBA 一键初始化 SQL 同步**：
   - `deploy/sql/init-sidecar-{mysql,postgres}.sql` 与 `frontend/public/sql/` 同步补齐业务库 `REFERENCES` 权限（保障跨库外键拓扑排序与 `sync_ddl`），并移除 PostgreSQL `_sync_outbox` 冗余 `remote_op` 列。

### Batch 3 — 网络传输、数据面服务、HA 租约、集群管理、控制面与 CLI（`transport` / `server` / `cluster` / `console` / `cmd/treesync`）
1. **传输层、SSH 跳板机与隧道可靠性**：
   - `PeerClient.PruneForConfig(cfg)` 替代全量清空：仅关闭已删除或凭据变更的旧跳板机与自定义拨号客户端，保持活跃 SSH 隧道常驻（彻底根治周期 `ReconcileGraphTunnels` 误杀在途 `TriggerEdgeSync` 报 `use of closed network connection`，并将 1000 行跳板机归档耗时压至 **484 ms**）；
   - `BastionDialer.checkAliveShared` 改用结构化 singleflight，`Close()` 取消在途握手防泄漏；`bastion_server.go` 停机排空先置 `closed` 并在加锁保护下执行 `wg.Add(1)` 消除 `wg.Add/Wait` 竞态；
   - `TunnelHub` 在 `applyLoop` 遇 `ConfigStaleError` 主动断连保因果序、修复 `flushLoop` `pausedUntilSync` 乱序窗口、`SetMaxMsgBytes` 原子化消竞态；Tree 模式 `/api/v1/sync/tunnel` 拒收非空 `edge_id`；Tree 模式 SSH/自定义 Dialer 解除 `ResponseHeaderTimeout` 避免长耗时对账误超时。
2. **数据面安全、HA 与 Graph 生命周期加固**：
   - 数据面读/对账/探针端点补齐拓扑血缘与边作用域鉴权；`/api/v1/sync/recovery/fence` 补齐 `guardLeader` + `LeaderWriteContext`；`guardAdminWriteReplay` 正确解包 `Content-Encoding: gzip` 请求体并在失败路径清理响应头；
   - `PeerCircuitBreaker.MarkForcedOffline(false)` 避免误清真实故障熔断；`LeaderWriteContext` / `syncOnce` 尊重 `haPromotePending` 并经 `haTransitionMu` 异步完成晋升初始化避免阻塞租约续期；
   - `cluster.Manager` 提取无重入内部方法 `saveGraphDraftOpLocked` / `publishGraphDraftOpLocked`，彻底消除 `PublishGraphDraftWithInline` 携带内联 `draft` 时的 `publishOpMu` 自死锁，并将 `UpsertGraphTemplate`、`DeleteGraphTemplate` 与 `ConvertTreeToGraph` 统一纳入 `publishOpMu` 串行边界；
   - `BootstrapEdge` 先推进并锚定边尾水位再执行 `RepairEdge` 消除初始化竞争漂移；`handleRemoteEdgeCheckpoint` 单调保护；`rebuildGraphHistoryGapLocked` 补齐 `GapRecovery` 护栏；Graph 启动配置广播严格限定 `ControlPlaneNodeID` 并纳入优雅停机等待；Console 取消全局 `WriteTimeout` 并在写失败时回收缓存；`config_loader.go` 密码按 UTF-8 rune 计长。

### Batch 4 — 前端 GraphSync Studio、并发安全、数据保真与性能（`frontend/src/`）
1. **并发与会话竞态清零**：`App.tsx` 引入 `authEpochRef` 隔离跨会话异步回调、`bootError` 透传 `LoginPage`、StrictMode 安全 `toggleSidebarPin`；`OverviewPage.tsx` 移除 `lastRefreshedAt` 依赖、增加 `graphStateSeqRef` 防乱序写回；`GraphCanvas.tsx` 引入 `draftEpochRef`/`validateSeqRef`/`editModeRef` 守卫并支持函数式 `onGraphStateChange`；`GraphPublishModal.tsx` 锁定 `draftBaseVersion` 防静默覆盖并发变更；`GraphLintBar.tsx` 保存中禁用发布；`EdgeRuleDrawer.tsx` 增加取消标志、关闭守卫、Cron 宏（`@hourly`/`@daily` 等）与空源表校验。
2. **包体拆包与渲染提速**：`OverviewPage.tsx` 通过 `React.lazy(() => import('../components/graph/GraphCanvas'))` + `<Suspense>` 懒加载画布组件，Tree 模式首屏彻底零加载 1.48 MB ELK 与 255 KB ReactFlow；`App.tsx` 向 4 个 `React.memo` 页面传递原始标量 Props（`mode`/`localNodeId`/`hasPendingDlq`）恢复缓存命中；`ThemeSelect.tsx` 闭合态零全局事件监听；`UsersPage.tsx` 筛选时保留全局汇总 KPI。
3. **数据保真与边界修复**：`ConflictsPage.tsx` 与 `WorkbenchPage.tsx` 支持 JSON 对象字段无损序列化/解析编辑；`labels.ts` 加固 `globMatch` 字符集边界并修复 `diffRowObjects` 中 `NULL` 与字面量 `"NULL"` 混淆；`WorkbenchPage.tsx` 移除 12 节点上限截断并仅在请求成功后推进游标栈；`ReconcilePage.tsx` 切换节点/表/边时立即清理旧报告防止误修错目标；`NodesPage.tsx` 端口改用字符串受控输入 + `1..65535` 校验；`RulesPage.tsx` 合并实时节点在线状态并补齐 `is_null`/`is_not_null` 过滤符；`GlassNodeCard.tsx` 修复 `policy_restricted` 紫色标识与 `rtt > 0` 展示。

---

## 二、真实 Docker 矩阵与多容器 E2E 期间捕获并根治的 9 项深层缺陷

| # | 触发套件 | 根因定位 | 最终修复 |
| --- | --- | --- | --- |
| 1 | 7 库矩阵 `LegacySidecarMigration` | PG 预建 DDL 移除两条幂等 `ALTER TABLE _sync_row_meta` 导致 v1.3.6 存量库建索引报 `42703` | 恢复两条 `ADD COLUMN IF NOT EXISTS` 保留零停机存量升级兼容 |
| 2 | 7 库矩阵 `Doc11ContinuousTriggerCapture` | 4 步触发器升级把 `_sync_gen_*` 切回 `_sync_trg_*` 破坏 MySQL 8.4 中断切换去重契约 | 恢复 Doc 11 经验证的双槽 `_sync_gen_*` 切换（MariaDB 用 `CREATE OR REPLACE`） |
| 3 | 7 库矩阵 `Doc15GTIDEventKeysAcrossSources` | `Ack()` 未清空过期 `idlePos` 导致跨日志文件回退覆盖 `binlog_checkpoint` | 严格校验 `pos.Compare(lastSavedPos) > 0` 与 `quietAnchor/GTIDs`，`Ack()`/新事件立即清空 `idlePos` |
| 4 | 7 库矩阵 `Doc17_ReleaseZeroLoss` | `TriggerOutboxCapture.Configure` 盲扫库内预置孤儿触发器导致零丢数观测指标归零 | 仅清理本引擎 `installedTables` 托管集合，保留 Doc 17 孤儿触发器观测语义 |
| 5 | 7 库矩阵 `Doc15BinlogRejectsReusedCoordinates` | `readLoop` 对未落盘静默事件前推内存 `resumePos`，导致 `RESET BINARY LOGS` 重连误报 `1236` 而非 `BINLOG_HISTORY_CHANGED` | 停止在未落盘事件上修改内存 `resumePos`，闲置落盘严格 30s 节流 |
| 6 | 10-DB GraphSync `E2E07`（Run 1） | MySQL 8.4 异步 Binlog `UPDATE` 滞后到达覆盖并发 `FIELD_MERGE` 列并经下游 `SOURCE_WINS` 扩散 | 新增 `mergeLiveUntouchedColumns` + `BootstrapEdge` 先锚定水位再修复 |
| 7 | 10-DB GraphSync `E2E07`（Run 2） | `PublishGraphDraftWithInline` 持 `publishOpMu` 重入调用 `SaveGraphDraft` 触发自死锁 | 抽出无重入 `saveGraphDraftOpLocked`/`publishGraphDraftOpLocked` 并统一模板/转换锁边界 |
| 8 | 10-DB GraphSync `E2E07`（Run 3） | `ValidateGraph` 在 `>=3` 节点 SCC 中未隔离全 `LOCAL_ONLY` 非中继边导致误报 `CYCLE_NON_CONVERGENT_CONFLICT` | 重构为精确可中继环路边集 + 独立内嵌 2 节点对向写对校验 |
| 9 | 10-DB GraphSync `E2E04/E2E09`（Run 4） | `SyncGraphOnce` 每轮调 `ReconcileGraphTunnels -> PruneCachedClients()` 全量关闭在途 SSH Bastion 连接 | 升级为按配置精准裁剪的 `PeerClient.PruneForConfig(cfg)`，保持活跃跳板隧道常驻 |

---

## 三、全量验证结果汇总

| 验证门禁 | 覆盖内容 | 结果 | 关键指标 |
| --- | --- | --- | --- |
| **Linux `go vet` + `go test -race -count=1`** | 全部 17 Go 包（含新增 10 份 `round2_hardening_test.go`） | **100% PASS** | 0 警告、0 数据竞态 |
| **7 数据库真库矩阵（`run-db-matrix-e2e.ps1`）** | MySQL 5.6 / 5.7 / 8.0 / 8.4 / 9 + MariaDB 11.4 + PG 17 + Binlog 清理/血缘 | **50/50 PASS** | 45 矩阵用例 + 5 Binlog 专项全绿 |
| **21 容器 10-DB GraphSync E2E & 压测** | 10 异构库 + SSH 跳板机 + 3 隔离网段 + 37 并发写 + 容器重启/断网混沌 | **10/10 PASS** | 34.88s；6,400 跨库收敛 1,127.7 rows/s；SSH 1000 行 484ms；0 DLQ / 0 冲突 |
| **6 节点 TreeSync 树形集群 E2E** | 3 级真 MySQL 8.4 + Active-Standby HA + mTLS/WSS/RBAC + 零侵入归属 + 生产镜像 | **22/22 PASS** | 165.45s；HA 平滑切主 1.12s |
| **前端类型与生产构建（`npm run build`）** | `tsc -b && vite build` + `/docs/` 与 `/sql/` SHA-256 逐字节一致校验 | **100% PASS** | 0 TS 错误，产物 100% 同步 |
