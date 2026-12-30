# TreeSync 全栈第六轮深度审计与存储/CDC/引擎/前端 Studio 专项加固（TS-DOC-24）

- **文档编号**：TS-DOC-24
- **实施日期**：2026-12-26
- **目标范围**：围绕 **存储 DDL 与触发器保真、MySQL/PG HA DDL 锁与 Binlog Handoff 故障恢复、Cron DST 死循环与图拓扑校验、冲突语义与引擎热路径（自引用外键/归属缓存/游标缓存）、前端关键 CSS 拆分与 Studio 模态懒加载及移动端/无障碍体验** 开展第六轮全栈三轨深度审计、代码修复、单元/竞态回归测试与真容器四套件 + 实机浏览器端到端验证。
- **兼容性原则**：100% 保持配置、REST API、边车表结构及 Tree/Graph 双模式向后兼容；零破坏性变更，零回归。

---

## 一、存储 DDL、MySQL 5.6/MariaDB 触发器、HA DDL 锁与 Binlog Handoff（Batch 6A）

### 1.1 MySQL/PostgreSQL HA DDL 锁与锁等待有界化
- **修复 MySQL HA `withLeaderDDL` 租约续约自死锁**（`backend/internal/storage/lease_fence.go`、`mysql.go`）：
  - 原实现在 DDL 执行期间对 `_sync_leader_lease` 持有 `LOCK IN SHARE MODE`，而当前主节点自身的 `ha-lease-loop` 需要 `SELECT ... FOR UPDATE` 续约，导致慢 DDL 期间自身续约被阻塞并触发误退位。
  - 改为「进程内 `ddlSem`（cap 1） + MySQL 会话咨询锁 `GET_LOCK('treesync:ddl:...', 5)` + 非加锁 `checkLeaderFencePreflight`」；`TryAcquireOrRenewLeaseAt` 仅在跨持有者接管（`!(curHolder == holderID && curExpires > now) && curHolder != ""`）时与 DDL 咨询锁协调，同持有者续约全程零阻塞。
- **有界化 MySQL/PG DDL 与触发器锁等待**：
  - MySQL `ExecDDL` 与 `lockTriggerTable` 在固定 `*sql.Conn` 上设置 `SET SESSION lock_wait_timeout`（`1..10s`，默认 `5s`），`defer` 恢复或异常时返回 `driver.ErrBadConn` 丢弃污染连接；
  - PostgreSQL `ExecDDL`/`EnsureTriggers`/`DropTriggers` 统一补齐 `checkLeaderFencePreflight` 与 `SET LOCAL lock_timeout`/`statement_timeout`，并将 `DropTriggers`（`DROP TRIGGER` + `DROP FUNCTION`）收拢进单原子事务，防止半删触发器残留。
- **MySQL HA 源身份与跨实例交接事务隔离**（`mysql_ha_source.go`、`mysql_ha_handoff.go`）：
  - `checkMySQLHAAuthority` 与 `PublishMySQLHandoff` 改用 `loadConfigForShare`（`LOCK IN SHARE MODE`）读取源身份记录，并在 `PublishMySQLHandoff` 显式校验 `_sync_config_store` 引擎为 `ENGINE='InnoDB'`。

### 1.2 MySQL 5.6 / MariaDB 触发器二进制与转义保真
- **二进制/位串与 `NO_BACKSLASH_ESCAPES` 免疫**（`mysql_version.go`、`adapter.go`）：
  - `ColumnInfo` 新增 `IsBinary()` 与 `IsTemporalNoEscape()`；`buildMySQLJSONExpr` 在 **MySQL 5.6 旧式 CONCAT** 与 **MariaDB 原生 `JSON_OBJECT`** 两条路径上统一对 `BINARY/VARBINARY/BLOB/BIT/GEOMETRY` 做无换行 `TO_BASE64`（`base64:type252:`）编码，彻底避免 MariaDB `JSON_OBJECT` 写入原始字节触发 utf8mb4 Error 1366 或非法控制字符。
  - MySQL 5.6 字符串转义全面改用 `CHAR(92 USING ascii)` / `CHAR(34 USING ascii)` 与 `\0/\b/\f/\r/\n/\t` 显式转义（对 `NO_BACKSLASH_ESCAPES` 与跨字符集排序规则免疫），同时对 `ZEROFILL` 数值列做 `(+ 0)` 归一化。
  - `unmarshalMap` 新增 `escapeRawJSONControlChars` 兜底修复，兼容存量旧触发器产生的原始 `0x01..0x1F` 控制字节。

### 1.3 跨库 DDL 推断与无损映射加固（`schema_introspect.go`）
- **SQLite 精度保真**：`sqliteTypeForLogical` 对 `LogicalDecimal` 输出 `DECIMAL_TEXT`（严格 SQLite TEXT 亲和避免 >15 位精度截断，且自省可无损识别回 `LogicalDecimal`），对 `BIGINT UNSIGNED` 输出 `TEXT` 并将 `AUTOINCREMENT` 门控在 `sqlType == "INTEGER"`。
- **PostgreSQL 默认值与索引/时间扩宽**：
  - `NormalizeSafeDefault` 新增 `stripPGDefaultTypeCast`，仅剥离单引号字面量之外的 `::type` 转换，保护字符串常量中的 `::`；
  - `BuildPostgresCreateTableDDL` 跳过 MySQL `FULLTEXT`/`SPATIAL`/前缀索引（`SubParts`）及 `LogicalBytes`/`LogicalJSON`/`mediumtext`/`longtext` 等超长 LOB 非唯一 B-Tree 索引（同时保留 SQLite 常规 `TEXT` 业务索引）；
  - 修复 `postgresPhysicalTypeForCompare` 与 `IsSafeColumnWidening`（`!isPGTarget`）使 MySQL `datetime(6)` → PG `timestamp(0) with time zone` 正确发出 `ALTER TYPE TIMESTAMPTZ` 无损扩宽。
- **MySQL 跨库 DDL 防越界**：`LogicalBytes` 主键映射 `VARBINARY(...)`、`LogicalString` 主键按 `SupportsLargePrefix` 钳位 `768/pkCount` 或 `191/pkCount`（绝不生成非法 `TEXT` 主键）、`LogicalDecimal` 钳位 `(<=65, <=30)`、`sanitizeMySQLNativeType` 对索引 `VARBINARY` 钳位 `767/3072`；PG/SQLite 外键生成统一校验 `activeCols`。

### 1.4 MySQL Binlog 流、恢复水位、WatermarkPoll 与离线换源恢复（`internal/cdc/*`、`cmd/treesync/binlog_handoff.go`）
- **`BinlogRecoveryWatermark` 并发安全**：补齐 `mu sync.Mutex` 并在初始化异常时清理半成品临时文件。
- **消除重连水位 TOCTOU 与 `haCheckpoint` 数据竞态**（`mysql_binlog.go`、`binlog_stream.go`）：
  - `readLoop` 重连后的 `checkWatermarkAfterReconnect` 改在 `c.ackMu` 下串行执行；`saveBinlogCheckpoint` 显式传参 `haCP` 并在 `stopStream` 清空；
  - `binlogStream` 追踪底层 `rawConn` 并在 `syncer.Close()` 前显式关闭，根治握手阶段取消上下文引发的 `BinlogSyncer.m.Lock()` 死锁；补齐 `!stopStart() || ctx.Err() != nil` 检查、未知自定义 `dsn.TLSConfig` fail-closed、`dsnHasLocParam` 精准解析、`mysqlGTIDModeOn` 返回 `(bool, error)`，以及 `1s→15s` 指数退避和瞬态错误码 `1152/1161/1927/4031` 识别。
- **`WatermarkPollCapture` 精确变更感知**（`capture.go`）：行指纹升级为 `wm + "\x1f" + watermarkRowDigest(row)` 解决同秒多次更新与 `NULL` 水位漏采，支持大小写无关的 `watermarkCol`/`pkCols` 解析，并在全扫完成时自动清理已删主键缓存防内存泄漏。
- **`treesync binlog-handoff` 断连恢复与超时控制**：`--commit` 优先打开替换库连接池，使得 `Finalizing && published` 崩溃恢复在旧源库已下线时仍可平滑完成；新增 `--timeout` 参数（默认 `5m`）；HA 恢复前置校验 `SuperReadOnly`/`DurableCommit`；`readHandoffFence` 遵循 `UseShowBinaryLogStatus` 顺序并以 `errors.Join` 保留完整诊断上下文。

---

## 二、Cron DST 死循环修复、冲突语义、自引用外键与引擎热路径（Batch 6B）

### 2.1 Cron 夏令时（DST）防死循环与图拓扑不变量（`internal/topology/{cron,graph,topology}.go`）
- **修复 P0 级别 Cron DST 100% CPU 死循环**：在负偏移与午夜跳变夏令时区（如 `America/Sao_Paulo`、`America/Havana`、`America/New_York`）中，重塑 `advanceCronMonth`/`advanceCronDay`/`advanceCronHour` 严格前向单调推进不变量，彻底消除跨春令时跳变卡死。
- **图与树拓扑强校验**：`GraphTopology.Recompute()` 严格校验 `DialDirection`/`SyncMode`/`RelayPolicy`/`TransportMode`/`InitMode` 枚举合法性；`rebuildIndexesLocked()` 过滤 nil 节点/自环/悬空边；修复 `EdgeBetween`/`AreConnected`/`Root`/`SubtreeSet`、`FailoverBypassTargets` 环路保护及空容量切片克隆别名共享问题。

### 2.2 冲突策略与 Brownfield/Pure-Sink 保护（`internal/conflict/conflict.go`）
- **冷热路径统一的差分列推断**：提取共享 `inferTouchedColumns`，确保冷元数据（`buildIncomingColStamps`）与热元数据（`FieldMergeResolver.Resolve`）在 `ChangedCols` 缺失时一致基于 `BeforeData` vs `AfterData` 推断变更列，且对 Brownfield 存量行 `UPDATE` 仅合并变更列不覆写未触及字段。
- **`MANUAL_REVIEW` 三重保护**：补齐未托管存量行保护（`localData != nil && localMeta == nil`）、纯接收端本地删除防复活（`localData == nil && localMeta != nil && !IsDeleted && Op == UPDATE`）以及纯接收端未捕获本地修改（`BeforeData` 与实库偏离）保护。
- **`canonicalConflictJSON`**：新增 `io.EOF` 尾随垃圾字符校验，杜绝非标准 JSON 串误判等价。

### 2.3 自引用外键保序、引擎热路径与归属缓存（`internal/storage/*batch.go`、`internal/engine/*`）
- **自引用外键与混合批次零重排**：`storage.BatchApplyItem` 新增 `PreserveOrder bool`，为 `true` 时 MySQL/PG 禁用按主键升序合并 `DELETE ... IN (...)` 与 `execMultiRowUpsert` 主键重排；`batch_engine.go` `applyDMLSegment` 同时保留跨表 `fkLevels` 与自引用外键 / `sameTableMixed` / 多表外键环的到达顺序执行。
- **批引擎热路径优化与正确性加固**：
  - `shardKeyHash` 内联零分配 FNV-1a；`lookupOwnerCodesBatchErr` 预取前移至 `lockApplyKeys` 锁外；
  - `applyShardLocked` 按 `(table, sourceTable, pkCol)` 缓存 `resolveApplyRule` 消除单批 500 次重复分配；`BatchGetRowsByPK` 预取覆盖 `OpDelete`、`TARGET_WINS` `OpRevokeDelete` 与 `MANUAL_REVIEW`；`quarantineSingle` 先刷出已准备健康项再落 DLQ；CAS 修复抬升 HLC 时将 `newMeta.LastOriginNode` 记为本节点 `e.nodeID` 避免单向边后续源写被误判同源陈旧；放宽 `authoritativeRevoke` 覆盖策略边界；
  - `graph_engine.go` 新增 `pullFloorCache`（稳态边轮询零额外 DB 查询，冷态透传错误并在 Outbox 重建后自动清零过期 `pull_floor`）、预排序 `e.graphInEdgeIDs`、修正 `compileUnionCaptureRules` 顺序与重叠 `FIELD_MERGE` 通配符、`ProjectEventForEdge` 增无损直通快路径；
  - `engine.go` `colCacheSF.Do` 解耦独立 5s 超时、补齐旧路径 DLQ `ReceivedFrom`、透传 `TARGET_WINS` `OpRevokeDelete` 读行错误、`RetryDLQ` 修复跨版本中继与不克隆重复死信及 `isUnknownColumnSQLError` 自愈；
  - `ownership.go` 升级按桶粒度失效代际（`lookupInvGenByBucket`）+ `lookupSF` `singleflight` 合并回源穿透；
  - `whole_db.go` `HealPendingCaptureTablesIfDue` 纳入 `e.captureMu.Lock()` 保护。

---

## 三、前端关键 CSS 拆分、Studio 模态懒加载、草稿安全与无障碍加固（Batch 6C）

- **关键路径瘦身（-50.5% Studio JS，-18.0% 首屏 CSS）**：
  - 抽取 `frontend/src/components/graph/graphRuleUtils.ts`（统一 `isEdgeTableRuleLossy` 与去重 `sanitizeDraftForAPI`）；
  - `GraphCanvas.tsx` 将 `GraphNodeDrawer`、`EdgeRuleDrawer`、`RuleTemplatesModal`、`GraphPolicyGroupsModal`、`GraphPublishModal` 5 个重型覆盖层全部改造为 `React.lazy` 动态按需懒加载 + 空闲预取：**`GraphCanvas-*.js` 由 `139.88 KB` 降至 `69.20 KB`（-50.5% / gzip -45.1%）**；
  - 将 Studio 专属样式抽离至按需加载的 `frontend/src/styles/graph-studio.css`（完整保留 7 个跨页复用 `.gs-*` 类于 `liquid-glass.css`），清理 12 组未用 `@keyframes` 及死样式并补齐 `dvh` 渐进回退：**首屏 `index-*.css` 由 `142.02 KB` 降至 `116.45 KB`（-18.0% / gzip -15.2%）**。
- **编排草稿防丢守卫**（`GraphCanvas.tsx`、`GraphLintBar.tsx`、`OverviewPage.tsx`、`App.tsx`）：
  - 新增 `draftSaveError` 持久重试提示条、退出编排等待/确认守卫、切页 `ConfirmDialog` 守卫、浏览器 `beforeunload` 提示、修复 `livePayloadWithLocalPositions` 编排初值、丢弃草稿代际序与 `handlePersistLayoutOnly` 徽标竞态。
- **桌面/移动端侧边栏、弹层与键盘无障碍治理**（`App.tsx`、`Modal.tsx`、`FieldHelp.tsx`、`index.css`、`liquid-glass.css`）：
  - 补齐移动端抽屉 `Escape` 退出、`acquireBodyScrollLock`、Tab 焦点陷阱、`max-height: 100dvh`、修复桌面固定侧边栏缩至移动端残留底栏按钮及悬停展开悬浮栏点击穿透误导航（240ms 点击保护）、移动端 `.tabs` 单行防折行横向滚动；
  - `Modal`/`Drawer` 落地动态 `overlayStack` `z-index`、`closeDisabled` 与 `e.button === 0` 遮罩判断；`FieldHelp` 修复 `Escape` 焦点回收；`closeMetricsModal` 序列防竞态与全局 Toast `aria-live`；`GlassNodeCard`/`GraphCanvas`/`GraphNodeDrawer`/`EdgeRuleDrawer`/`GraphPublishModal`/`RuleTemplatesModal` 全量交互细节加固。

---

## 四、测试建设与四套件 Docker + 实机浏览器全量验证（Batch 6D）

### 4.1 新增专项回归测试
- `backend/internal/topology/round6_hardening_test.go`：负偏移与午夜 DST 春令时防死循环、图枚举校验、悬空边/切片别名/环路保护回归。
- `backend/internal/conflict/round6_hardening_test.go`：`FIELD_MERGE` 缺失 `ChangedCols` 差分与 Brownfield 合并、`MANUAL_REVIEW` 三重保护、JSON 尾随垃圾拒绝。
- `backend/internal/storage/round6_hardening_test.go`：SQLite `DECIMAL_TEXT`/`BIGINT UNSIGNED`、PG `::type` 字面量保真/LOB B-Tree 索引跳过/`TIMESTAMPTZ` 扩宽、MySQL 5.6 & MariaDB 二进制 Base64 与控制字符转义。
- `backend/internal/cdc/round6_hardening_test.go`：`WatermarkPollCapture` 同秒更新/NULL 水位/删行驱逐、`BinlogRecoveryWatermark` 并发读写与 `dsnHasLocParam`/自定义 TLS fail-closed。
- `backend/internal/engine/round6_hardening_test.go`：`MANUAL_REVIEW` 存量保护、自引用外键插入/删除保序、CAS 修复 HLC 抬升后单向源写收敛、`pullFloorCache` 过期重置、以及 3 节点 6 策略混合批（含 `sameTableMixed` + `PreserveOrder` + `MANUAL_REVIEW`）回归测试。
- 同步修复 `backend/e2e/docker_e2e_test.go` `TestE2E09` 中 `HLC_LWW` 写间隔 `300ms < sync_interval_ms(500ms)` 触发的捕获时序竞态（改为等待 `group-hq` `_sync_outbox` 实际落库后再写 `station-e1`，并输出全量诊断快照）。

### 4.2 全量验证结果

| 验证阶段 | 环境与命令 | 结果 | 关键指标 |
| :--- | :--- | :--- | :--- |
| **1. Linux `go vet` + 全量竞态测试** | Docker `golang:1.27.5` `go vet ./... && go test -race -count=1 ./...` | **17/17 PASS** | 0 警告，0 Data Race |
| **2. 7 库真容器异构矩阵 E2E** | `.\scripts\run-db-matrix-e2e.ps1`（MySQL 5.6/5.7/8.0/8.4/9、MariaDB 11.4、PG 17） | **50/50 PASS** | 7m19s，全链路 DDL/二进制/触发器/Binlog/HA 围栏通过 |
| **3. 21 容器 10-DB GraphSync E2E & 压测** | `.\scripts\run-graph-docker-e2e.ps1` | **10/10 PASS** | 1m27s，**1,020.2 deliveries/s**，1,000 行经 SSH **689ms**，0 DLQ / 0 冲突 |
| **4. 6 节点真 MySQL 8.4 集群 E2E** | `.\scripts\run-docker-e2e.ps1 -SkipFrontend` | **22/22 PASS** | 2m48s，`TestE2E09` 10.55s，HA 优雅交接 **1.069s** |
| **5. 前端构建与实机浏览器全链路校验** | `tsc -b && vite build` + `treesync demo --mode graph` + `vite preview` + 真浏览器操作 | **PASS** | `GraphCanvas` **-50.5%**、首屏 CSS **-18.0%**，登录/改密/编排/5 懒加载弹层/多页样式/390×844 移动端/文档 0 报错 |
