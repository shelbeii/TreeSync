# TS-DOC-19：全栈六维深度排查审计与系统级优化加固报告

> **适用版本**：TreeSync / GraphSync v1.4.5（深度审计 Round 1 加固）  
> **日期**：2026-12-25  
> **范围**：覆盖全部后端 Go 引擎（`topology` / `hlc` / `model` / `rules` / `conflict` / `engine` / `storage` / `cdc` / `transport` / `reconcile` / `server` / `cluster` / `console` / `cmd/treesync`）、SQL 初始化与部署模板（`deploy/`）及前端 React/TypeScript/ReactFlow Web 控制台（`frontend/`）。  
> **目标维度**：**高并发、高性能、高可靠、高稳定、高可用、安全性与易用性**。

---

## 一、核心修复总览（按六大质量支柱归类）

### 1. 高并发（Concurrency & Lock Hygiene）
- **HLC 持久化热点条带化（`storage/clock_floor.go`）**：MySQL/PostgreSQL 将单行热点 `hlc_commit_floor` 扩展为 32 槽位条带键（`hlc_commit_floor:0..31`），写入按线程哈希分散，恢复时对传统键与 32 条带取 `MAX`，消除高并发分片提交下的单行锁争用；SQLite `LoadClockFloor` 补齐互斥锁保护。
- **先占坑幂等去重（`storage/mysql_batch.go` / `postgres_batch.go`）**：将 `_sync_applied_events` 幂等声明前移至业务 DML 之前（PostgreSQL `ON CONFLICT DO NOTHING RETURNING event_id`，MySQL `SAVEPOINT` + `INSERT IGNORE` 批声明 + 竞争退化逐行校验，按 `EventID` 升序防死锁），杜绝同一事件跨分片或重连并发执行业务 DML。
- **传输/跳板机/CDC/控制面锁外 I/O 解耦**：
  - `BastionDialer` 通过 `checkAliveShared` 与 `dialFlight` singleflight 消除持 `d.mu` 跨网拨号和保活探针阻塞，避免单条慢连接拖死所有并发隧道；`bastion_server` 限制单连接最多 128 并发转发协程防资源耗尽；
  - `TunnelHub` 移除 `SetPingHandler` / `pingLoop` 中对 `tc.wmu` 的冗余加锁（`WriteControl` 原生并发安全），`pongCh` 改由 `pingLoop` 异步发送防阻塞读循环；
  - `MySQLBinlogCapture.Ack()` 通过独立 `ackMu` 解耦慢检查点落库与 `c.mu`，`StartSync` 增加 `context.AfterFunc` 取消解阻；
  - `cluster.Manager` 全链路并发收敛：`PublishGraphDraftWithInline` 通过 `publishOpMu` 串行化并复验版本，`SaveGraphLayout` 改为写时拷贝（CoW）消除并发读竞态，`ListNodesWithStatus` / `Overview` / `GraphOverview` / `handleDiscoverSchema` / `handleRetryAllDLQ` 统一接入有界信号量（`sem 16` / `sem 8`）；
  - `auditReportCache` 改为引用计数（`refs` + `removed`），在释放互斥锁后再执行 SQLite 磁盘分页查询，不再阻塞报告发布与 TTL 回收定时器。
- **认证写事务行锁加固（`storage/auth_store.go`）**：管理员变更/删除/降权与用户更新使用 `FOR UPDATE` 锁定行，防止并发请求绕过“至少保留一名启用管理员”守卫。

### 2. 高性能（Performance & Bundle Optimization）
- **边车复合索引扩容（三库自动迁移 + DBA SQL 同步）**：新增 `idx_sync_outbox_created_seq(created_at, seq_id)`、`idx_sync_outbox_op_seq(op, seq_id DESC)`、`idx_sync_conflicts_status_created(status, created_at DESC, conflict_id DESC)`，大幅降低高吞吐分块 GC 与大表分页检索开销。
- **传输与对账提速**：
  - HTTP/控制面响应仅在压缩后确实变小（`len(gz) < len(raw)`）时启用 GZIP；`PeerClient` 长耗时操作（对账桶、快照、远端 Compare/Repair）改用无全局 `Timeout` 截断的 `longOpHTTPClient` 配合 `context` 超时控制，并新增 `PruneCachedClients()` 防止长周期拓扑变更累积僵尸连接池；
  - `ListNodeTableCatalog` 优先走 O(1) `BatchTableSummaryAdapter.ListTableSummaries`；`handleMetrics` 在 Graph 模式单次复用 `GraphOverview`（消除双倍集群探测风暴）；`handleRetryAllDLQ` 改为无载荷分页批量并发重试；
  - `CompareEdge` 接入 `auditJobs` 并发上限与 HTTP 413 递归桶拆分；`RunSidecarGC` 仅在 Outbox 清理段持 `snapshots.gcGate`，不再阻塞在线快照。
- **前端首屏包体积缩减 ~1.5 MB**：将 `elkjs/lib/elk.bundled.js` 改为动态按需 `import()` 并拆分独立 `vendor-elk` 分包，`vendor-graph` 初始体积由 **~1.75 MB 降至 255 KB（gzip 88 KB）**；`App.tsx` 后台 3s 静默轮询数据无变化时零状态更新、零全树重渲染；`LoginPage.tsx` 视差 `rAF` 在静止收敛后自动休眠，消除空转 60fps CPU/GPU 消耗；`OverviewPage.tsx` 补充 `document.hidden` 切页暂停轮询。

### 3. 高可靠（Reliability & Data Integrity）
- **数值与日期跨库保真**：
  - `rules` 标量比较（`scalarEqual`）支持 `int64` / `uint64` / `float64` / `json.Number` / 字符串跨类型精确比对，避免 `float64(1000000)` 科学计数法漂移与 `>2^53` 大整数误等；
  - `reconcile.CanonicalValueV2` 统一 UTC 日期与时间戳格式归一化；
  - `storage` 统一支持 MySQL `BIGINT UNSIGNED` 主键绑定、`decodeBinaryWireValue`（`base64:type<N>:` 与 SQLite `hex:sqlite:`）二进制无损回放、`coercePGValue` 与 400 键分块 `IN (...)`。
- **冲突仲裁与手工删除完整性**：
  - 三库 `_sync_conflicts` 新增 `remote_op` 列（自动迁移 + DBA SQL 同步），完整持久远端 `OpDelete` 意图，人工选择 `ACCEPT_REMOTE` 时准确执行行删除并广播收敛；
  - 修复 `FIELD_MERGE` 墓碑/删除并发合并、`TARGET_WINS` 保护目标存量删除、以及 `outboxRing` 严格连续水位。
- **PostgreSQL / SQLite / MySQL 触发器与 Binlog 完整性**：
  - PostgreSQL 触发器函数默认声明 `SECURITY DEFINER SET search_path = pg_catalog`（支持自动校验 `prosecdef`/`proconfig` 并由 Leader 热升级），隔离非表属主业务角色写入时的权限报错与 search_path 劫持；
  - PostgreSQL（≤63 字节）与 MySQL（≤64 字符）超长表名触发器/函数/索引名统一确定性哈希截断；
  - SQLite 宽表（>48 列）触发器自动分块拼接 `json_patch(...)` 且对 `BLOB` 值编码为 `hex:sqlite:`，彻底消除 SQLite 参数超限与 `json_object` 遇到 BLOB 报错；
  - MySQL 触发器守卫绑定字面业务库名 `TRIGGER_SCHEMA = '<bizSchema>'`；MySQL `LIKE` 转义改用 `ESCAPE '!'` 规避反斜杠模式差异；
  - `MySQLBinlogCapture` 对 `PARTIAL_UPDATE_ROWS_EVENT`、`SkippedColumns`、未知行事件及 `@@binlog_row_image` 查询失败严格 fail-closed；兼容 MariaDB 压缩行事件；在 `readLoop` 启动前预先开启 `SetBinlogMarkerEnabled(true)`；正确推进静默/纯接收/中继节点检查点；支持 `SHOW BINARY LOG STATUS` → `SHOW MASTER STATUS` 降级与 `CREATE TABLE IF NOT EXISTS` / `RENAME TABLE` / 白名单 `ALTER TABLE` 列序演进；
  - `TriggerOutboxCapture` 移除 `lastRawID` MVCC 跳过风险并在规则生效后自动清扫孤儿托管触发器（同时完整保留 `rules=[]` 启动期零丢数保护）。
- **WebSocket 严格因果序与超限分批**：
  - `TunnelHub` 在非 `CONFIG_STALE` 的任意 apply 错误时立即关闭会话重连，保证后续排队帧绝不乱序应用；对超限单事件主动暂停并递归估算实际 JSON 大小；
  - `edge_sync_scheduler` 支持 Pull/Push 遇到 HTTP 413 时自动减半拆批、单条超限记录 `blockedOversized` 且不误熔断、`CheckOutboxReplay` 遇到 DB 故障 fail-closed；
  - `RepairEdge` 强制 `LeaderWriteContext`、按边互斥锁、`ValidateRepairMode`、`checkRepairCapacity` 与 100 PK 分块查询源端墓碑（查表失败严格 fail-closed，绝不盲目覆盖复活已删行）；
  - `BootstrapEdge` 游标单调前推绝不回退；`RebuildHistoryGap` 完整支持 Graph 模式按边逐表断点重建并验证一致后核销。

### 4. 高稳定 & 高可用（Stability & High Availability）
- **HA 升主门控与无脑裂租约**：
  - `NodeAgent` 引入 `haPromotePending` 门控：升主后仅在 `OnHALeaderChange`（重载配置/HLC/位点）与 `ReconcileGraphTunnels` 全部完成后才对外暴露 `IsLeader() == true`；手动暂停 `SetOnline(false)` 主动释放租约；
  - PostgreSQL/SQLite 租约续期引入 `GREATEST` / 毫秒精度与 `MaxInt64` 溢出守卫；`LatestPublishReport` 在检测到更新的配置版本时自动从边车库刷新，避免备机升主展示陈旧发布回执；
  - `PublishGraphDraftWithInline` 严禁删除控制面主节点或劫持 `control_plane_node_id`，先热重载所有本地节点成功后再提交 `m.cfg` 并下线已移除节点（失败全量回滚）。
- **静态校验、配置解析与 CLI 完备性**：
  - `ValidateGraph` 完整拦截 3+ 节点中继环、自环、不可达日期 Cron（如 `0 2 30 2 *` 2 月 30 日）；
  - `LoadNodeFileConfig` 严格遵循 POSIX `${VAR:-default}`（空字符串触发默认值）、补齐 Graph 模式 Binlog/Watermark/HA 租约校验及 `mode` 大小写不敏感解析；
  - `cmd/treesync` 补齐 Graph 模式 `init-db --with-triggers`（含通配表展开与主键自省）及 `binlog-handoff` 兼容。

### 5. 安全性（Security Hardening）
- **阻断 REST API 本地文件系统任意读取**：树形节点增改与图草稿保存/校验/预览/发布全面禁止通过 HTTP API 提交 `bastion.private_key_path` 与 `bastion.known_hosts_path`（仅允许 API 提交内联 `private_key_pem` 与 `host_key_fingerprint`，本地文件路径仅可在服务端 YAML 配置）；`BastionDialer` 对本地密钥文件强制校验普通文件与 64 KiB 上限。
- **SSRF 与数据面越权收敛**：
  - `validateEndpointURL` 严格限定仅 `http://`/`https://` + `host[:port]`，禁止 userinfo、非根路径、查询串与 fragment；
  - 数据面 `authorizePrivilegedRequest` 补齐只读敏感端点（`/events`、`/conflicts`、`/dlq`、`/gaps`、`/schema`、`RepairProbePath`、`RecoveryFencePath`）鉴权，并将 `/api/v1/sync/edge/repair` 与 `/api/v1/sync/edge/checkpoint` 纳入 `AdminWriteMethods` 短时间窗防重放与 HMAC 请求 ID 绑定；
  - `TunnelHub` 边作用域隧道强制校验并拒绝伪造的 `EdgeID` 帧；
  - 控制面 `writeErr` 过滤上游 HTML/超长内部错误响应，`withAuditLog` 采用 `%q` 转义杜绝 CRLF 日志注入。
- **认证与会话安全**：
  - `withAuth` 切换为 fail-closed 角色白名单（仅显式放行合法角色）；
  - 新增单 IP 滑动窗口登录限流（30 次/分钟）、禁用/锁定账号统一执行 dummy bcrypt 抗时序枚举、按 UTF-8 字符数（`utf8.RuneCountInString >= 8`）校验密码长度、禁止管理员调用重置接口重置自身密码、设置 7 天会话绝对生命周期上限且不续期强制改密临时会话；
  - 控制面全量输出 `X-Content-Type-Options: nosniff`、`X-Frame-Options: DENY`、`Referrer-Policy: no-referrer` 与 `/api/v1/*` / `/metrics` 的 `Cache-Control: no-store`；
  - 部署模板 `deploy/config/*.yaml` 清除全部远端节点明文数据库密码（仅本机节点使用 `${TREESYNC_DB_DSN}`），`deploy/e2e/Dockerfile.fast` 切换非 root `treesync` 用户，`deploy/Dockerfile` `HEALTHCHECK` 追加 `-T 3` 超时。

### 6. 易用性与前端体验（Usability & UX）
- **GraphSync Studio 根治状态丢失与表单痛点**：
  - `GraphCanvas` 通过 `onGraphStateChange` 将草稿保存/放弃与监控态布局保存即时回传 `OverviewPage`，彻底消除切换“编排→监控→编排”草稿隐身与拖拽弹回；`savingDraft` 改为引用计数防并发误解锁；
  - `EdgeTableRuleEditor` 改为缓冲 CSV 输入框（输入逗号不再被吞）与索引稳定键 `ColumnMappingBuilder`（输入键名绝不失焦，重名实时告警）；
  - `GraphNodeDrawer` 移除生产模式无效明文 DSN 输入框并给出安全隔离指引；`EdgeRuleDrawer` / `NodesPage` 切换为内联 `private_key_pem` + 指纹输入并保留 `has_password`/`has_private_key` 徽标，新增表单校验与边级初始化 `SOURCE_WINS` 二次确认；
  - `GraphPolicyGroupsModal` 依赖收敛至 `[open]` 防后台轮询清空表单；`RuleTemplatesModal` 增加空名/空表校验；`GraphPublishModal` 409 冲突弹窗增加明确提示与“放弃冲突草稿并重新加载”。
- **全局交互与全页细节修复**：
  - `index.css` 提升 `.help-popover` `z-index` 至 `3100`，修复全部抽屉/弹窗内 `?` 帮助气泡被遮挡的问题；
  - `Modal.tsx` 实现全局 `overlayStack` 仅让 `Esc` 关闭最顶层浮层并带滚动锁定；操作中禁止误关抽屉；
  - `App.tsx` 401 登出同步重置缓存 ref（修复重登后卡加载屏）；`ReconcilePage.tsx` 修正边级对账 `SOURCE_WINS` 误显示“不会删除”提示、容错 `sessionStorage` 并在 400/403/404/410 自动清理死锁批次及提供“放弃上次批次”按钮；
  - `ConflictsPage.tsx` 新增显式 `NULL` 勾选框、区分 `NULL` 与 `""`、安全整型范围保护与末页裁决自动回退；`WorkbenchPage.tsx` 修复非根节点/图模式下误标 100% 漂移、新建行省略空白非主键列以尊重 DB 默认值；`TopologyGraph.tsx` 改用原生 `{ passive: false }` 滚轮监听消除浏览器控制台告警。

---

## 二、验证结论

- **静态检查**：`go vet ./internal/... ./cmd/...` 零警告通过；
- **后端全量测试**：`go test -count=1 ./internal/... ./cmd/...` 全量 16 个包（含本次新增 5 组专项回归测试 `deep_audit_hardening_test.go`）100% 通过；
- **前端类型与生产构建**：`tsc -b && vite build` 零错误通过，`vendor-graph` 降至 `255.59 kB`（`vendor-elk` 按需拆包 `1,477.20 kB`）；
- **产物一致性校验**：`deploy/sql/init-sidecar-{mysql,postgres}.sql` 与 `frontend/public/sql/`、`docs/website/{implementation,index,onboarding}.html` 与 `frontend/public/docs/` 全部 SHA-256 逐字节一致。
