# TreeSync / GraphSync 第五轮全栈深度审计、依赖升级与系统级加固报告（TS-DOC-23）

> **文档编号**：TS-DOC-23  
> **日期**：2026-12-26  
> **审计范围**：聚焦前四轮未完全触达的深层边界，开展 4 条独立主线排查——① 存储三方言、跨库 DDL 安全与类型保真、HA 租约围栏及核心依赖安全（`internal/storage`、`go.mod`）；② 冲突仲裁、Merkle v2 热路径分配、引擎热缓存与集群并发隔离（`internal/conflict`、`internal/reconcile`、`internal/engine`、`internal/cluster`）；③ 服务端对账修复、在线快照生命周期、边级调度器与控制面 API（`internal/server`、`internal/transport`、`internal/console`）；④ 前端 GraphSync Studio、认证流、共享基础组件、浅色主题无障碍对比度与首屏分包体积（`frontend/src/`）。  
> **验证结果**：Docker Linux `go mod tidy` + `go vet` + 17 包 `go test -race -count=1` **100% PASS**；`govulncheck ./...` **0 漏洞**；7 数据库 Docker 兼容矩阵 **50/50 PASS**；21 容器 10-DB GraphSync E2E & 压测 **10/10 PASS**；6 节点 TreeSync 集群 Docker E2E **22/22 PASS**；前端 `tsc -b && vite build` **0 错误**（入口包再减 **32 KB / -20.9% gzip**）。

---

## 一、存储三方言、DDL 注入防护、HA 租约围栏与依赖升级（Batch 5A）

| 类别 | 位置 | 发现问题 | 修复与收益 |
| --- | --- | --- | --- |
| **安全/DDL 注入** | `internal/storage/schema_introspect.go` | ① `validateMySQLEnumOrSet` 允许成员字面量携带反斜杠 `\`，在目标库未开启 `NO_BACKSLASH_ESCAPES` 时可提前闭合单引号造成 DDL 注入；② MySQL/PG 列注释直接拼接未剥离 `\x00`、未按长度钳位且 PG 遇到 `\` 时未改用美元定界符。 | ① `validateMySQLEnumOrSet` 显式拒绝 `\`；② 新增 `sanitizeMySQLComment`（剥离 `\x00`、限 1024 runes）与 `quotePGCommentLiteral`（含 `\` 时安全切换 `$ts_c$...$ts_c$`）。 |
| **跨库 DDL 类型保真** | `internal/storage/schema_introspect.go`、`postgres_schema.go`、`mysql_schema.go`、`sqlite_schema.go` | ① `ClassifyRawSQLType` 将 `TIME(3)` / `BIT(1)` / `INTERVAL` 的精度数字误作 `MaxLen` 导致跨库降级为 `VARCHAR(3)` / `VARCHAR(1)` 截断；② MySQL 扩宽或建表时 `DEFAULT/ON UPDATE CURRENT_TIMESTAMP(fsp)` 与目标列 `DATETIME(fsp)` 精度失配报错 1067；③ SQLite `ALTER TABLE ADD COLUMN` 含非常量 `CURRENT_*` 默认值报错；④ PG/MySQL 元数据查询缺 schema 限定（`REFERENCED_TABLE_SCHEMA = DATABASE()` / `refn.nspname = $1` / `c.datetime_precision` / `ESCAPE '!'`），SQLite 外键依赖未返回错误与 `rows.Err()`。 | ① 修正 `time`/`timetz`（`MaxLen=32`）、`interval`（`MaxLen=64`）、`bit`（`MaxLen>=16`）；② 新增 `alignMySQLCurrentTimestampFSP` 对齐小数秒精度；③ `buildSQLiteColDef(..., forAlter)` 自动剥离新增列非常量 `CURRENT_*` 默认值；④ 新增 `ComputeFKLevelsChecked` 传递外键环标志，补齐三库 schema 隔离、精度采集与错误传播。 |
| **HA 脑裂围栏（P0）** | `internal/storage/{mysql,postgres,sqlite}.go` | 三大存储驱动 `TryAcquireOrRenewLease` 在**同一节点实例租约过期后重新获取租约**时（`curHolder == holderID && curExpires <= now`），仅续期而不递增 `fencing_term`，导致旧任期在途请求在脑裂切换后仍持相同 `fencing_term` 绕过围栏校验；且 MySQL 在 `SELECT ... FOR UPDATE` 前单独查库取时钟多 1 次 RTT 并存在锁前过期漂移。 | 三库统一改为 `curHolder != holderID \|\| curExpires <= now` 时严格递增 `fencing_term`；MySQL 在持行锁的 `SELECT ... FOR UPDATE` 语句内同趟获取 `mysqlLeaseClockMillis` 实时时钟（消 1 次 RTT 且杜绝锁等待漂移）。 |
| **SQLite BLOB 主键与索引扫描** | `internal/storage/{sqlite,sqlite_batch}.go` | SQLite 驱动主键条件采用 `CAST("col" AS TEXT) = ?`，不仅使所有单行查询/删除/批检退化为**全表扫描**，还导致 `BLOB` 主键（`hex:sqlite:`）静默查无记录、删不掉、CAS 错判。 | 新增 `sqlitePKWhereWithTypes` 结合 `CoercePKValues` 使用原生 `"col" = ?` 精准命中主键 B-Tree 索引并完整支持 `BLOB` 主键，覆盖 `GetRowByPK`、`DirectDeleteRow`、`ApplyRemoteEventTx` 与 `sqlite_batch.go`。 |
| **MySQL 锁与性能/时区** | `internal/storage/{mysql,postgres,manual_conflict,lease_store,outbox_gc}.go` | ① `runMySQLMigrations` 的 `GET_LOCK`/`RELEASE_LOCK` 跨连接池调用可能不在同一会话且未在 `migAcquired != 1` 时 fail-closed；PG `InitSystemTables` 缺并发初始化互斥；② MySQL `pkTypeCache.Store` 存入裸值而非 `cachedPKTypesEntry` 导致每次写入后 100% 缓存未命中并触发 4× `information_schema` 查询风暴；③ MySQL `ListTables` 未转义 `_sync_%` 下划线、冲突/死信时间易受会话时区漂移影响；④ `CoerceMySQLValueForTypeInLoc` 未转换 JSON 布尔值；⑤ `outbox_gc.go` 缺 `defer` 解锁保护。 | ① MySQL 迁移与 PG `InitSystemTables` 均改用固定 `*sql.Conn` 持有会话锁（`GET_LOCK` / `pg_advisory_lock`）且 fail-closed；② 修正 `pkTypeCache.Store` 结构消除元数据查询风暴；③ `ListTables` 改为 `NOT LIKE '!_sync!_%' ESCAPE '!'`，MySQL `SaveConflict`/`SaveDLQ` 与手工冲突时间改为 UTC 安全的 `FROM_UNIXTIME(CAST(? AS DECIMAL(20,6)))`；④ `LogicalJSON` 布尔值转 `"true"`/`"false"`；⑤ `historyGapStoreMu` 补齐 `defer` 解锁与 `rows.Err()` 检查。 |
| **核心安全依赖升级** | `backend/go.mod`、`backend/internal/server/config_loader.go` | `go-mysql v1.17.0` 存在已知高危漏洞（`CVE-2026-156308`）；`gopkg.in/yaml.v3` 上游已归档。 | 在 Docker `golang:1.27.5` 内完成升级并通过 `govulncheck ./...` **0 漏洞**验证：<br>• `github.com/go-mysql-org/go-mysql`：`v1.17.0` → **`v1.17.1`**<br>• `github.com/go-sql-driver/mysql`：`v1.9.2` → **`v1.9.3`**<br>• `gopkg.in/yaml.v3` → **`go.yaml.in/yaml/v3 v3.0.6`**<br>• 规范提升 `golang.org/x/sync v0.25.0` 为直接依赖。 |

---

## 二、冲突仲裁、Merkle v2 零分配优化、引擎热缓存与集群并发（Batch 5B）

| 类别 | 位置 | 发现问题 | 修复与收益 |
| --- | --- | --- | --- |
| **跨库冲突精度** | `internal/conflict/conflict.go` | ① `TargetWinsResolver` 仅靠 `fmt.Sprintf` 判定远端值与目标值是否等价，导致跨库时间戳格式、JSON/JSONB 键序、科学计数法数值及布尔字符串触发误判；纯汇聚节点本地删除行后若远端发来 `UPDATE`，旧逻辑误把已删行当作无冲突覆写复活；② `buildIncomingColStamps` 遇到 `Op=="UPDATE"` 且 `ChangedCols` 为空时将全行非空列均视为已修改，放大 `FIELD_MERGE` 误覆盖面。 | ① 新增跨库语义等价 `targetWinsValuesEqual`（ISO-8601/RFC3339 时间戳、无 HTML 转义规范 JSON、精确 `json.Number` 与布尔归一化）并保护纯接收节点本地删行；② `ChangedCols` 缺失时自动通过 `BeforeData` 与 `AfterData` 差分推导真实变更列集合。 |
| **Merkle v2 热路径零分配** | `internal/reconcile/reconcile.go` | ① `canonicalizeJSONValue` 对 `map`/`slice` 与 `string`/`[]byte` 走不同序列化路径（HTML 转义行为不一致）且未归一 `-0` 浮点；② `BucketOf` 与 `multisetBucketAcc.Add` 每行触发 `fnv.New64a()` 与 `hex.DecodeString` 堆分配，大表全量对账 GC 压力显著。 | ① 统一使用 `json.NewEncoder` + `SetEscapeHTML(false)` 规范化全部 JSON 类型并将 `-0` 归一为 `0`；② `BucketOf` 与 `multisetBucketAcc.Add` 改写为**内联零分配 FNV-1a 与栈缓冲解码**：实测基准 `BucketOf` **2.793 ns/op（0 B/op, 0 allocs/op）**、`MultisetAccAdd` **118.9 ns/op（0 B/op, 0 allocs/op）**、`HashProjectedRowV2` **2,025 ns/op**。 |
| **引擎高并发与自愈** | `internal/engine/{outbox_ring,engine,batch_engine}.go`、`internal/storage/adapter.go` | ① `outboxRing` 持 `RLock` 执行深拷贝且逐条加锁入环；② `authoritativeRevoke` 未对 `ConflictSourceWins` 校验 `evt.OriginNodeID != localMeta.LastOriginNode`；③ `PruneSidecarSafe` 未确认下界易受数据库时区影响；④ 多表外键成环时并行分片可能撞外键死锁；⑤ `SchemaSendToDLQ` 未缓存缺失列检测导致同批触发 500× `information_schema` 查询，且目标端线上 `DROP COLUMN` 后未知列 SQL 错入 DLQ。 | ① `outboxRing` 锁内仅快照切片、锁外深拷贝并改为每事务一次批量 `Push(ringBatch...)`；② 精准门控 `authoritativeRevoke`；③ 复用时区免疫的 `UnconfirmedOutboxStats`；④ 利用 `ComputeFKLevelsChecked` 在检测到多表外键环时自动切为顺序安全执行；⑤ `cachedTableCols` 缓存 `colSet` 并接入 `singleflight` 合并刷新、新增零分配 `FilterColumnsForTargetSetWithDropped`、`SchemaSendToDLQ` 记入短周期缓存且 `RetryDLQ` 首步自动失效缓存，并在 `commitPreparedWithBinarySplit` 内对目标端删列未知列错实现**0 DLQ 自动降级自愈**。 |
| **集群并发与优雅关停** | `internal/cluster/{manager,graph_manager}.go` | ① `publishGraphDraftOpLocked` 异步启动的 `TriggerFullSync` 协程未被跟踪，`Manager.Close()` 关闭数据库后存在并发悬空访问风险；② `Overview()` / `GraphOverview()` 并发访问下可能扇出重复探活，且单调用方取消 `ctx` 污染其余并发请求与缓存；③ `SaveGraphLayout` 未纳入 `publishOpMu` 串行互斥，`GetGraphState` / `PreviewGraphPublish` 在 `m.mu.RLock()` 内读取 DB 草稿。 | ① 新增 `m.bgWG sync.WaitGroup` 在 `Close()` 关库前优雅等待异步任务结束；② 接入 `m.ovSF singleflight.Group` + 独立 4s `probeCtx` 并对返回切片头深拷贝（`cloneClusterOverview` / `cloneGraphOverview`），`GraphOverview` 先查缓存再读草稿；③ `SaveGraphLayout` 统一串行并把草稿 DB 查询移出 `RLock`。 |

---

## 三、对账墓碑防护、在线快照、边级 Cron 调度与控制面 API（Batch 5C）

| 类别 | 位置 | 发现问题 | 修复与收益 |
| --- | --- | --- | --- |
| **防墓碑误复活** | `internal/server/repair_planning.go` | Tree 模式 `MERGE_KEEP_*` 与自动巡检 `RunAutoReconcilePass` 处理 `AuditMissing` 时未核对目标端删除墓碑（`repairNodeMetas`），可能将目标已合法删除的行误当作缺失行写回复活。 | 当 `job.Mode != RepairModeSourceWins` 时严格核验目标墓碑，阻断已删行复活。 |
| **在线快照防泄漏** | `internal/transport/client.go`、`internal/server/{online_snapshot,node_server}.go` | ① `isIdempotentRequest` 将无 `snapshot_id`/`snapshot_hlc` 的有状态开快照 `GET /api/v1/sync/snapshot` 误判为可安全重试请求，超时重试会泄漏孤立快照事务；② 首页响应写出失败或客户端取消时未立即关闭刚打开的在线快照。 | ① 仅对携带 `snapshot_id` 或 `snapshot_hlc` 的续页请求开启幂等重试；② `writeJSONBytesForReq` 返回写出错误并在首页写出失败时立刻回收在线快照会话。 |
| **审计临时盘配额与压缩** | `internal/server/{audit_compare,audit_details}.go`、`internal/console/audit_reports.go` | 交互式对账报告与对比临时库默认散落系统临时目录、脱离 `RepairTempDir` 管控；compact 模式仍写入整行 JSON 载荷放大落盘体积。 | 统一归口至 `RepairTempDir`（`InteractiveAuditTempDir`），compact 模式且无明细需求时以空字节切片 `[]byte{}` 写入 SQLite `BLOB NOT NULL` 字段。 |
| **边级对账与 413 拆批** | `internal/server/edge_reconcile.go` | ① 脱敏列（`MASK_*`/`SHA256`/`SOURCE_NODE_TAG`/字符串 `CONST_VALUE`）在列类型映射前仍沿用原数字/时间逻辑类型，且直接原地修改共享列类型表；② 推送修复载荷遇到 HTTP 413 未自动缩块重试。 | ① 复制构造独立 `effectiveTypes`，在 `ColumnMapping` 之前将转换后列统一覆写为 `LogicalString` 并提升 `targetFilterRule` 至循环外、内联零分配 FNV-1a 分桶；② `deliver` 接入 HTTP 413 自适应折半缩块重试。 |
| **边级 Cron 与错误分级** | `internal/server/{edge_sync_scheduler,node_server}.go`、`internal/cluster/graph_manager.go` | ① `nextEdgeSync` 轮转指针偏置易饿死尾边；② `cron_batch` 同步失败无退避反复空转，且未追平（被批限截断）时仍推进 `edgeCronAnchor` 导致本周期剩余变更延迟至下个 Cron 周期；③ `TriggerEdgeSync` 把瞬态 `ErrLocalCaptureBacklog` 误报为同步失败；④ 边对账/修复远端接口将 507/503/404 统一抹平为 500，`RepairEdgeRemote` 在部分已写入后仍盲目回退节点重跑存在重复写入风险，`handleRemoteTableRows` 缺载荷字节上限保护。 | ① 轮转指针精确推进至 `(offset + lastStarted + 1) % len(jobs)`；② `cron_batch` 失败启用 `5s → 5m` 指数退避，`syncEdge`/`runGraphEdgeJob` 返回 `(caughtUp, err)`，**仅当 `err == nil && caughtUp` 才推进 `edgeCronAnchor`**；③ `TriggerEdgeSync` 容忍本地采集背压；④ 结构化映射 507/503/404、`RepairEdgeRemote` 仅在写入前可达性故障（`bd == nil \|\| bd.AppliedCount == 0` 且非配额/租约错）回退，远端行浏览接口改用 `writeBoundedJSONForReq`。 |
| **控制面 API 边界** | `internal/console/{console_api,users_api}.go` | 演练台 `?full=1`/`max_cell_len=0` 可一次拉取过宽结果集；行归属查询未按规范化 `resp.RowKeys[0]` 匹配；`handleRunGC` 与 `handleListUsers` 缺请求超时/查询串上限；`handleNetworkMatrix` 缺 `cfg.Topology` 空守卫。 | 限制 `?full=1` 单页 `limit <= 20`、按规范主键匹配 `RowOwners`、`handleRunGC` 加 5m 超时、`handleListUsers` 加 10s 超时与 `len(q) <= 1024` 限制并补齐空守卫。 |

---

## 四、前端 GraphSync Studio、共享组件、认证无障碍与分包瘦身（Batch 5D）

覆盖 `Modal.tsx`、`HoverTip.tsx`、`Pagination.tsx`、`ThemeSelect.tsx`、`LoginPage.tsx`、`ChangePasswordPage.tsx`、`ChangePasswordModal.tsx`、`GraphCanvas.tsx`、`EdgeRuleDrawer.tsx`、`GraphPublishModal.tsx`、`layoutUtils.ts`、`EdgeTableRuleEditor.tsx`、`GraphPolicyGroupsModal.tsx`、`TopologyGraph.tsx`、`OverviewPage.tsx`、`liquid-glass.css` 与 `index.css`：

- **共享组件与认证无障碍（WCAG AA & 键盘导航）**：
  - `Modal.tsx` 补齐 `Tab`/`Shift+Tab` 焦点陷阱与全量 `type="button"`；`HoverTip.tsx` 在触发器滚出视口时自动隐藏、`Escape` 可关闭、滚监听 rAF 节流并绑定 `aria-describedby`；`Pagination.tsx` 钳位越界页码与 `aria-current="page"`；`ThemeSelect.tsx` `Tab` 键收起菜单、透传 `<optgroup disabled>`、列表缩小时钳位焦点索引并绑定 `useId()` `aria-controls`/`aria-activedescendant`。
  - `LoginPage` / `ChangePasswordPage` / `ChangePasswordModal` 补齐 DOM ref 浏览器自动填充兜底、错误态焦点恢复、提交态 `tabIndex={-1}`、8 字符与 bcrypt 72 字节 UTF-8 长度前端校验、隐藏 `autoComplete="username"` 字段、`loggingOut` 防连点锁与完整 `htmlFor`/`id` 关联。
- **GraphSync Studio 状态一致性与健壮性**：
  - `GraphPublishModal` 将发布返回的 `res.state` 直传 `onPublished`，`GraphCanvas` 在退出编辑态前同步水合拓扑状态，**根治发布后画面闪烁回弹**。
  - `GraphCanvas` 新增序列号与卸载守卫的 `autoSaveLivePositions` 与 `handleAutoLayout`；窗口 `blur`/切全屏/失去写权限自动复位 `isDraggingRef` 并配合 `dragEndTick` 恢复同步；节点抽屉仅存 `nodeId` 消除陈旧快照、自动清理已删 `lineageNodeId`、校验已删边诊断跳转；将抽屉/弹窗移出 `studioBody` 并为全屏 `Escape` 补齐 `!hasActiveModalOverlay()`；`EdgeRuleDrawer` 外部删边自动关闭且关闭即清理草稿；`layoutUtils.ts` 捕获 `elkjs` 分包加载失败并重置单例支持重试、补齐孤立节点布局与蓝图子图 `hasCollision` 准确 ID 判定；`EdgeTableRuleEditor` / `GraphPolicyGroupsModal` 修复有损提示文案、默认转换列与重复 `(from_zone, to_zone)` 校验。
- **树拓扑、浅色画布对比度与首屏 -32 KB 瘦身**：
  - `TopologyGraph.tsx` 切全屏清悬浮/拖拽态、告警感知 Tooltip 高度钳位、节点支持键盘 `Enter`/`Space` 激活、顶边告警胶囊超限折叠为 `+N`。
  - `OverviewPage.tsx` 将 `TopologyGraph` 切换为 `React.lazy` 按需分包，使**主入口首屏包 `index-*.js` 从 161.03 KB 降至 129.06 KB（直减 32 KB / gzip -20.9%）**。
  - `liquid-glass.css` / `index.css` 修复浅色画布特异度与对比度、`.gs-builder-row` / `.gs-tpl-layout` 响应式折行以及移动端收起侧边栏 `.sidebar:not(.sidebar-open)` 隐藏防 Tab 焦点陷阱。

---

## 五、新增回归测试、微基准与全量 Docker 验证记录

### 5.1 新增 Round 5 专项回归测试（6 个测试文件）
- `backend/internal/storage/round5_hardening_test.go`：ENUM/SET 反斜杠拒绝、MySQL/PG 注释净化、`TIME(3)`/`BIT(1)`/`INTERVAL` 分类、FSP 对齐、SQLite `ALTER` 默认值剥离、三库同持有者过期再获租约 `fencing_term` 严格递增、SQLite `BLOB` 主键查/删/批检与 `ComputeFKLevelsChecked` 环检测。
- `backend/internal/conflict/round5_hardening_test.go`：`TargetWinsResolver` 跨库时间/JSON/数值/布尔语义等价与纯接收节点本地删行保护、`buildIncomingColStamps` 无 `ChangedCols` 精确差分。
- `backend/internal/reconcile/round5_hardening_test.go`：JSON 无 HTML 转义规范化、`-0` 归一及 `BenchmarkBucketOf` / `BenchmarkMultisetAccAdd` / `BenchmarkHashProjectedRowV2` 零分配微基准。
- `backend/internal/engine/round5_hardening_test.go`：`outboxRing` 锁外深拷贝与批量推入、目标删列 0 DLQ 自愈与 `RetryDLQ` 缓存失效。
- `backend/internal/transport/round5_hardening_test.go`：无 `snapshot_id`/`snapshot_hlc` 的开快照 GET 请求拒绝自动重试、续页请求允许幂等重试。
- `backend/internal/server/round5_hardening_test.go`：Tree 模式 `MERGE_KEEP_*` 防删除墓碑复活、边对账脱敏列 `LogicalString` 有效类型无原地污染、`edgeCronAnchor` 仅在追平推进及 413 拆批重试。

### 5.2 核心微基准与全量门禁汇总（2026-12-26）

| 验证项 | 执行命令 / 环境 | 结果与关键指标 |
| --- | --- | --- |
| **Merkle v2 热路径微基准** | `go test -bench=Benchmark -benchmem ./internal/reconcile` | `BucketOf`: **2.793 ns/op (0 B/op, 0 allocs)**；`MultisetAccAdd`: **118.9 ns/op (0 B/op, 0 allocs)**；`HashProjectedRowV2`: **2,025 ns/op** |
| **依赖安全扫描** | Docker `golang:1.27.5`: `govulncheck ./...` | **No vulnerabilities found**（成功关闭 `go-mysql` CVE-2026-156308） |
| **Docker Linux `-race` 全量单测** | `golang:1.27.5`: `go mod tidy` + `go vet` + 17 包 `go test -race -count=1` | **17/17 PASS**（0 警告、0 数据竞争） |
| **7 数据库兼容矩阵 E2E** | `.\scripts\run-db-matrix-e2e.ps1`（MySQL 5.6/5.7/8.0/8.4/9 + MariaDB 11.4 + PG 17） | **50/50 PASS**（耗时 7m18s，覆盖 `go-mysql v1.17.1` Binlog、HA 原子租约与 DBA SQL） |
| **21 容器 10-DB GraphSync E2E & 压测** | `.\scripts\run-graph-docker-e2e.ps1` | **10/10 PASS**（测试 35.7s / 总计 1m27s；3,700 并发源行 / 6,400 跨库投递 **1,035.5 deliveries/s**；SSH 跳板机 1,000 行 **500ms**；8 边 Merkle v2 100% 一致，0 DLQ / 0 冲突） |
| **6 节点 TreeSync 集群 E2E** | `.\scripts\run-docker-e2e.ps1 -SkipFrontend` | **22/22 PASS**（测试 130.2s / 总计 2m44s；HA 优雅切主 **1.026s** `term1=1 -> term2=2`；`TestE2E17` mTLS/RBAC、`TestE2E19` 只读生产镜像、`TestE2E20` 全部 PASS） |
| **前端编译与分包** | `frontend/`: `npm run build` (`tsc -b && vite build`) | **PASS**（0 错误；主入口 `index-*.js` **161.03 KB → 129.06 KB / -20.9% gzip**） |
