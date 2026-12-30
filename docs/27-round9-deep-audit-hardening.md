# TreeSync 全栈第九轮深度审计与 CDC/方言/引擎/HA/前端专项加固报告（TS-DOC-27）

> 文档编号：`TS-DOC-27`  
> 审计日期：2026-12-27  
> 审计范围：`internal/{cdc,storage,engine,server,transport,console}` 与 `frontend/src/{api,components,pages,styles}`（3 轨并行深度排查，共落地 39 项实质性修复 + 5 份专项单测 + 全量 4 套 Docker 实库套件与真浏览器验收）

---

## 一、Round 9A：CDC / MySQL Binlog 与三库存储方言加固（13 项）

| 序号 | 级别 | 模块 / 文件 | 根因与修复详情 |
| --- | --- | --- | --- |
| 1 | **P0** | `storage/{batch,page_query}.go`、`cdc/{mysql_binlog,capture}.go` | **大小写敏感主键查漏与缺主键静默吞行**：新增 `storage.LookupRowField`（精确快路径 + `strings.EqualFold` 回退），统一接入 `dedupAndSortRowsByPK`、`sortRowsByPKInPlace`、`mapBatchFetchedRows`、`FormatRowPK`、`extractBinlogPK` 与 `TriggerOutboxCapture.Poll`；缺失主键列的行改用唯一键 `\x01missing:<idx>`，杜绝 `N-1` 行被误归并进空键 `""` 静默丢弃；`normalizeBatchPKLookupKey` + `normalizeBatchFetchedPKKey` 统一 `[]byte`、`base64:type252:`、`hex:sqlite:` 与 `\x...` 为 `"bin:<hex>"` 解决跨库二进制主键批量预读失配。 |
| 2 | **P0** | `storage/mysql.go` | **MySQL `execMySQLPKBoundUpsert` 并发竞态**：纯主键表（`len(nonPKCols) == 0`）跳过无锁快路径，直接走 `SELECT 1 ... FOR UPDATE` 确认行存在；含非主键列且 `doUpdate()` 返回 `affected == 0` 时，在 `SELECT 1 ... FOR UPDATE` 锁定行后强制复执行 `doUpdate()`，根治 `READ COMMITTED` 下删除+重建并发窗口残留陈旧值。 |
| 3 | **P1** | `storage/mysql_batch.go` | **`execMultiRowUpsert` 负数容量 Panic 防护**：分区前校验 `qRows.Err() == nil`，并将 `insCap` 钳位为 `max(0, len(rows)-len(existing))`，消除 `makeslice` 负数容量崩溃风险。 |
| 4 | **P1** | `cdc/{binlog_stream,mysql_binlog}.go` | **MySQL Binlog `TIMESTAMP` 跨时区漂移**：`makeBinlogSyncerConfig` 始终固定 `TimestampStringLocation = time.UTC`（仅影响 `TIMESTAMP/TIMESTAMP2`，不影响 `DATETIME`），`normalizeBinlogColumnValue` 通过 `formatBinlogUTCTimestamp` 将非零朴素 UTC 时间统一转为 RFC3339 UTC (`"...Z"`)，与 `TriggerOutbox` 1:1 对齐。 |
| 5 | **P1** | `cdc/mysql_binlog.go` | **MySQL 5.6/5.7 & MariaDB `ENUM`/`SET`/`UNSIGNED` 失真**：新增 `binlogColMeta`、`parseMySQLColumnTypeMeta`、`parseSQLQuotedList` 与单查询 `sampleBinlogCatalogFull`；`binlogRowToMapTypedWithMeta` 结合 `TableMapEvent` 或采样目录元数据将 `ENUM` 序号与 `SET` 位掩码还原为成员字符串，并在 `NO_LOG`（空 `SignednessBitmap`）下将 `UNSIGNED` 有符号负值按无符号位宽无损重解释。 |
| 6 | **P1** | `storage/{postgres,postgres_batch,schema_introspect}.go` | **PostgreSQL `GENERATED ALWAYS AS IDENTITY` 写失败（SQLSTATE `428C9`）**：`GetTableColumnTypes` 采集 `identity_generation` 并在 `getColumnTypeMapCached` 中注入哨兵键 `"\x00pg_always_id:<col>" = "ALWAYS"`，`buildPostgresUpsertSQL` 与 `pgBuildMultiRowInsert` 自动生成 `OVERRIDING SYSTEM VALUE`（全覆盖单行、多行批写与 `ApplyInsertOnlySnapshotTx`）。 |
| 7 | **P1** | `cdc/{binlog_schema,mysql_binlog}.go` | **Binlog DDL 变更后热缓存复活与位点持久化**：`setColumnProof`/`setVirtualCols`/`setColMeta` 同步清理 `hotVirtualCols`/`hotColMeta`；TiDB AST DDL 追踪升级至 `alterBinlogColumnsWithMeta`；完整持久化 `VirtualCols` 与 `ColMeta` 至检查点、待提交缓冲、静默状态及 `TransactionPayloadEvent` 回滚快照。 |
| 8 | **P1** | `storage/{mysql,sqlite}.go` | **二进制主键触发器防乱码/报错**：MySQL `mysqlPKExprForCols` 对 `IsBinary()` 主键改用 `CONCAT('base64:type252:', TO_BASE64(...))` 消除 `BINARY(16)` UUID 主键写入 `utf8mb4` 报 `Error 1366`；SQLite `sqlitePKExpr` 改用 `CASE WHEN typeof(ref)='blob' THEN 'hex:sqlite:' || hex(ref) ELSE CAST(ref AS TEXT) END`。 |
| 9 | **P1** | `storage/{sqlite,sqlite_batch,audit_snapshot}.go` | **SQLite WAL 写升级死锁与空规则 Panic 防护**：`NewSQLiteAdapter` 置顶 `busy_timeout(10000)` 并附加 `_txlock=immediate`（`modernc.org/sqlite` 自动对只读事务跳过 `BEGIN IMMEDIATE`，保持审计/在线快照无写锁阻塞）；`ApplyRemoteEventTx`、`ApplyRemoteBatchTx` 与 `commitLocalCaptureBatchInternal` 纳入 `RetryTransient(ctx, 4, ...)`；`openReadSnapshot` 补齐 `rule == nil` 防护。 |
| 10 | **P1** | `storage/{mysql,postgres}.go` | **咨询锁连接泄漏治理**：MySQL `TryAcquireOrRenewLeaseAt` 绑定独占 `*sql.Conn`，用独立 2s 上下文执行 `RELEASE_LOCK`，在 `GET_LOCK` 异常或 `RELEASE_LOCK` 失败时标记 `driver.ErrBadConn` 丢弃污染连接；PG `InitSystemTables` 在 `pg_advisory_lock` 失败时同样丢弃连接。 |
| 11 | **P2** | `cdc/capture.go` | **`WatermarkPollCapture` 删行驱逐失漏**：无论本轮是否存在新增/变更行，完整表扫描结束时均计算并持久化 `EvictedPKs`，在 `Ack` 后驱逐已删除主键防止 `confirmedSnapshot` 无限膨胀及重插漏捕获。 |
| 12 | **P2** | `storage/{mysql,schema_introspect}.go` | **MySQL `ZEROFILL` 保留 `UNSIGNED`**：`GetTableColumnTypes` 保留 `' zerofill'` 后缀激活 MySQL 5.6 JSON 数值守卫；`sanitizeMySQLNativeType` 解析并剔除废弃 `ZEROFILL` 同时完整保留 `UNSIGNED`。 |
| 13 | **P2** | `storage/postgres_batch.go` | **PG 批写同键异形碰撞（SQLSTATE `21000`）**：`pgExecCoalescedBusinessDML` 的 `groupSeenPK` 改以 `normalizeBatchPKLookupKey` 建键，大小写 UUID 与 `1.0`/`1.00` 等价数值主键提前刷出分块。 |

---

## 二、Round 9B：引擎、冲突合并、服务端 HA、传输与控制台加固（12 项）

| 序号 | 级别 | 模块 / 文件 | 根因与修复详情 |
| --- | --- | --- | --- |
| 1 | **P0** | `server/node_server.go` | **HA 慢升主无限活锁**：新增 `haPromotingTerm`（受 `leaderMu` 保护）；`resetLeaderContext` 在同任期 `haPromotePending && haPromotingTerm == promotedTerm` 时跳过递增 `haPromoteGen` 与重复拉起 `ha-promote`，并在降级及 `runPromote` `defer` 清零，根治 `OnHALeaderChange(true)` 耗时 >1s 被 1s 续租循环反复取消的活锁。 |
| 2 | **P0** | `server/edge_sync_scheduler.go` | **切换 `DialDirection` 后永久卡死**：Push 循环在调用 `ReadPushBatchForEdge`/`CheckOutboxReplay` 前，单调对齐 `pushCursor` 至有效 `max(peer_pull_ack, pull_floor)`（受 `max(maxSeqNow, prunedThrough)` 约束并清理过期 `pull_floor`），彻底消除切换拨号方向后误触发 `ErrOutboxReplayBlocked` 卡死；`TriggerEdgeSync` 强校验 `ShouldNodeDialEdge` 拒绝非拨号端误触发。 |
| 3 | **P1** | `engine/batch_engine.go` | **批引擎 `FIELD_MERGE` 遗漏存量行 `UPDATE` 预取**：将 `evt.Op == model.OpUpdate` 纳入 `FIELD_MERGE` 的 `needLocalRow`（预取与单事件路径双同步），修复批模式存量行部分列更新时未读本地行导致未触碰列丢失问题。 |
| 4 | **P1** | `engine/{batch_engine,engine}.go` | **多跳中继透传合并后整行**：`ActionApplyMerged` 后在 `batch_engine.go` 与 `engine.go`（`applySingleEvent` 返回 `mergedAfter`，同时覆盖 `ApplyBatch` 与 `RetryDLQ`）将 `maps.Clone(res.FinalData)` 写入 `relayEvt.AfterData`，确保 `A <-> B -> C` 多跳链路下游收到完整合并态而非陈旧远端快照。 |
| 5 | **P1** | `transport/graph_client.go` | **控制面第三方编排跨区复用跳板机**：`clientForGraph` 将第三方编排（`edge == nil` 或 `localNodeID` 非 `edge` 任一端点）统一视为第三方调用，在 `ZonePolicy.RequireBastion` 下自动复用目标节点关联跳板机，解除控制面对 DMZ 内部直连边对账/修复/初始化的误拦截。 |
| 6 | **P1** | `engine/graph_engine.go` | **`OpRepairUpsert` 滤出撤销保留联合目标主键**：`ProjectEventForEdge` 合成 `OpRevokeDelete` 时同时保留源主键列与反向映射后的复合 `TargetPrimaryKey` 所需源列，避免联合目标主键删行失败。 |
| 7 | **P1** | `engine/{outbox_ring,engine,graph_engine}.go` | **Outbox 截断回退后内存环滞留**：新增 `outboxRing.MaxSeq()`；`readOutboxForPeer` 与 `readRawOutboxWindow` 在无并发写入且 `ring.MaxSeq() > maxSeq` 时主动重置 `outboxRing`，修复 `afterSeq <= maxSeq` 时命中旧缓存。 |
| 8 | **P2** | `server/edge_reconcile.go` | **边对账目标列投影保留映射归属列**：`newEdgeTargetColumnProjector` 将映射后的 `edgeRule.OwnerColumn` 纳入 `mandatory` 集合。 |
| 9 | **P2** | `engine/batch_engine.go` | **毒药事件隔离后后缀重评**：每次 `quarantineSingle` 隔离回滚后若仍有剩余后缀 `events[idx+1:]`，递归重入 `applyShardLocked` 防止被回滚毒药态污染后续 `ActionQueueManual` 决策。 |
| 10 | **P2** | `engine/graph_engine.go` | **并集采集通配规则保留 `ExcludeTables`**：`compileUnionCaptureRules` 在物化重叠入向 `FIELD_MERGE` 通配符时完整继承源通配规则的 `ExcludeTables`。 |
| 11 | **P2** | `server/node_server.go` | **跨边 `handleRowMetaBatch` 最小权限隔离**：非控制面 Graph 邻居仅允许查询与本节点共享启用边同步的表元数据/墓碑，探测无关边表一律返回 `403 Forbidden`。 |
| 12 | **P2** | `server/edge_sync_scheduler.go`、`console/console_api.go` | **超大事件字节上报与通配匹配标识**：`OversizedEventError.EventBytes` 准确上报 `chunkBytes` 并在分块成功后重置 `chunkMaxCount`；`console_api.go` `tm.IsWildcardMatch` 补齐 `rule.DeclaredRuleID != ""`。 |

---

## 三、Round 9C：前端 GraphSync Studio 与全站页面加固（14 项）

| 序号 | 级别 | 文件 | 修复内容 |
| --- | --- | --- | --- |
| 1 | **P0** | `frontend/src/components/graph/EdgeRuleDrawer.tsx` | 为 `selectedTemplate.table_rules` 与 `res.reports` 增加空数组守卫，消除 Go `nil` 切片 JSON `null` 触发的前端白屏崩溃；解绑模板时同步清空 `draftEdge.template_id` 与生效规则计数；移除失焦静默钳位改为保存时显式校验并弹出提示 Toast；为 `EdgeTableRuleEditor` 增加 `key={draftEdge.id}`。 |
| 2 | **P0** | `frontend/src/api/client.ts` | `getMetricsText` 仅在存在非空会话令牌时响应 `401` 触发退登回调，避免免登录模式下被指标 401 锁死在登录页。 |
| 3 | **P1** | `frontend/src/styles/graph-studio.css`、`frontend/src/components/graph/GraphCanvas.tsx` | 提升 `.gs-subgraph-strip` `z-index: 25 -> 42`（高于 `.react-flow__edgelabel-renderer` 的 `25` 与 `.gs-lint-bar` 的 `35`），根治操作提示浮层被边标签遮挡；将「插入子图蓝图」下拉菜单通过 `createPortal` 挂载至 `document.body`（`position: fixed; z-index: 320`，兼容浅色画布、视口边界钳位与 `Esc`/滚动重定位），根治窄屏下被 `.gs-studio-shell { overflow: hidden }` 裁剪。 |
| 4 | **P1** | `frontend/src/components/graph/GraphCanvas.tsx`、`GraphNodeDrawer.tsx` | `liveDiff` 引入键序无关 `canonicalJSON` + 节点/边/绑定/模板/分组/区域策略归一化比对（等价 `{enabled:false}` 与 `undefined`、空串/空数组与 `undefined`），根治保存未修改节点产生幽灵草稿差异；编辑态锁定控制面节点 `online = true`（禁用复选框并在提交时强保真），空 `network_zone`/`group_id` 发射 `undefined`，新建空分组名拦截提示。 |
| 5 | **P1** | `frontend/src/components/graph/{RuleTemplatesModal,EdgeTableRuleEditor,GraphPublishModal}.tsx`、`ChangePasswordModal.tsx` | 模板编辑器补 `key={active.id}` 与稳定行键；切换转换类型离开 `CONST_VALUE` 时清理残留 `tf.value`；发布弹窗补齐 `mountedRef` 守卫与丢弃中抑制刷新；改密弹窗提交期间禁用关闭按钮。 |
| 6 | **P1/P2** | `frontend/src/pages/{RulesPage,ReconcilePage,WorkbenchPage,OverviewPage,ConflictsPage}.tsx` | `RulesPage` 切表清理陈旧 `owner_column`/`value_column`；`ReconcilePage` 切边重置 `edgeRepairMode`、用 `edgeReportsRef` 修复闭包陈旧并保留分页器挂载不跳动；`WorkbenchPage` 卸载递增 `queryGeneration` 并在 `has_more || page > 1` 下抑制误报漂移；`OverviewPage`/`ReconcilePage`/`ConflictsPage` 补齐 KPI 卡与折叠行按钮键盘无障碍（`role="button" tabIndex={0}`、`Enter`/`Space`、`aria-expanded`）。 |

---

## 四、Round 9D 全量验证证据

- **新增 5 份专项回归单测文件**：
  - `backend/internal/storage/round9_hardening_test.go`
  - `backend/internal/cdc/round9_hardening_test.go`
  - `backend/internal/engine/round9_hardening_test.go`
  - `backend/internal/server/round9_hardening_test.go`
  - `backend/internal/transport/round9_hardening_test.go`
- **前端生产编译**：`npm run build`（`tsc -b && vite build`）**0 Error**。
- **Suite 1/4（Linux `golang:1.27.5` `go vet` + 17 包 `-race`）**：**17/17 PASS**（3m30s，0 race）。
- **Suite 2/4（7 库 Docker 矩阵 `scripts/run-db-matrix-e2e.ps1`）**：**100% PASS**（7m14s，覆盖 MySQL 5.6/5.7/8.0/8.4/9.x、MariaDB 11.4、PostgreSQL 17）。
- **Suite 3/4（21 容器 10-DB GraphSync E2E & 压测 `scripts/run-graph-docker-e2e.ps1`）**：**10/10 PASS**（1m27s；6,400 次跨库复制 5.727s 收敛 = **1,117.4 deliveries/s**；SSH 跳板机流式写入 MariaDB 11.4 1,000 行耗时 **657ms**；0 DLQ、0 冲突、0 环回、全 8 边 Merkle v2 100% 一致）。
- **Suite 4/4（6 节点 MySQL 8.4 集群 E2E `scripts/run-docker-e2e.ps1 -SkipFrontend`）**：**22/22 PASS**（3m00s；HA SIGTERM 优雅接管 **1.14s**）。
- **真浏览器端到端验证（`treesync demo --mode graph` + `vite preview`）**：6/6 项 Round 9C 交互实测全部通过（`.gs-subgraph-strip` `z-index: 42 > 25`、蓝图菜单 `body > .gs-dropdown-portal` 零裁剪、控制面 `hq-main` `online` 禁用锁真且未改保存 **0 幽灵草稿差异**、模板解绑即时清零、轮询间隔 `50` 失焦不钳位且提交弹校验 Toast、KPI 卡键盘无障碍），**0 JS Console Error、50/50 HTTP 200**。
