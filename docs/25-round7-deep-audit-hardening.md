# TreeSync / GraphSync 第七轮全栈深度审计与并发/HA/传输/前端专项加固报告（TS-DOC-25）

> **文档编号**：TS-DOC-25  
> **适用版本**：v1.4.5（深度审计 Round 7，兼容 Tree 模式与 GraphSync 自由多子图模式）  
> **审计范围**：服务端状态机与 HA 租约围栏、在线快照与对账修复配额、传输层/SSH 跳板/WS 隧道、账号认证与控制台 API、集群管理器，以及前端全量非 Studio 页面、API 客户端与资源拆包。  
> **验证标准**：Docker Linux `golang:1.27.5` 全 17 包 `-race`（17/17 PASS）、7 数据库真库矩阵（50/50 PASS）、21 容器 10-DB GraphSync E2E 与高并发压测（10/10 PASS）、6 节点 MySQL 8.4 集群全链路 E2E（22/22 PASS）、前端 `tsc -b && vite build` 零错误及真浏览器生产产物全页巡检（0 控制台错误、50/50 HTTP 200）。

---

## 一、Round 7A：服务端 HA 围栏、在线快照、Outbox 重放、修复配额与临时目录治理

### 1.1 无锁 HA 升主门控与租约停用串行化（`internal/server/node_server.go`）
- **问题根因**：
  1. `StartBackgroundLoop` 的 `ha-lease-loop` 在 standby 调用 `TryAcquireOrRenew` 成功至 `resetLeaderContext(true)` 置位 `haPromotePending` 之间存在极短窗口，允许未完成 `OnHALeaderChange(true)` 预热的节点瞬时对外暴露 `IsLeader() == true`；若异步 `runPromote()` 失败清除 `haPromotePending`，节点仍被误判为主节点；
  2. `SetTuning` 动态关闭租约时未与 `haTransitionMu` 串行；`SetOnline(false)` 先释放租约再降级本地上下文存在反向窗口；`syncOnce` 与 `BootstrapTableSnapshot` 未在入口强制核验主节点身份。
- **修复落点**：
  - 引入纯原子无锁状态机字段 `haElecting`、`haPromotePending`、`haPromoteFailedTerm` 与 `haPromotedTerm`：`IsLeader()` 与 `LeaderWriteContext()` 全程零锁判断（彻底杜绝与 `getLeaderContext` 持 `leaderMu` 交叉调用引发的锁序死锁）；
  - `runLeaseStep` 在 standby 发起 `TryAcquireOrRenew` 前先置 `haElecting=true`，成功后由 `resetLeaderContext(true)` 接棒为 `haPromotePending=true`，仅在 `runPromote()` 完整执行 `OnHALeaderChange(true)` 后置 `haPromotedTerm` 并清零失败任期；若晋升失败则记录 `haPromoteFailedTerm=promotedTerm` 持续 fail-closed 并在下个 1s tick 重试；
  - `SetTuning` 禁用租约纳入 `haTransitionMu` + 递增 `haPromoteGen`；`SetOnline(false)` 调整为先 `resetLeaderContext(false)` 再 `g.Release()`；`syncOnce` 入口显式校验 `a.IsLeader()`。

### 1.2 在线快照上下文围栏、Outbox 重放与 Graph 调度（`online_snapshot.go` / `outbox_replay.go` / `edge_sync_scheduler.go` / `recovery_fence.go`）
- **`online_snapshot.go`**：`openOnlineSnapshot` 原子捕获 `leaderCtx, leader := a.LeaderWriteContext(ctx)` 与 `lease.FencingTerm()`，基于 `context.WithoutCancel(leaderCtx)` 派生会话上下文，完整保留 `WithMySQLBinlogSource` 与 `WithLeaderFence` 租约围栏，避免后台会话绕过主备源校验；`BootstrapTableSnapshot` 入口强制要求 `LeaderWriteContext`（备节点立返 `storage.ErrLeaseFenced`）。
- **`outbox_replay.go`**：Graph 模式 `pullEdgeWithReplayCheck` 及 Tree/Graph 两模式的 `advanced` 二次证明均严格校验 `UnverifiedRange && AcknowledgedSeq <= afterSeq`；要求精确 `gap.EdgeID == edgeID` 匹配（杜绝无关平行边已解决缺口误解锁目标边）；缺口恢复后拉取同样执行 `CheckIncomingOutbox` / `CheckIncomingOutboxForEdge`。
- **`edge_sync_scheduler.go`**：将 `CheckOutboxReplay` 前移至紧邻 `ReadPushBatchForEdge` 之后，捕获读取批期间并发触发的强制 GC；将 `ResumePushIfCaughtUp` 移至 `wg.Wait()` 之后并仅在 `pushCaughtUp && pushErr == nil && peerSyncContextErr == nil` 时放行，消除并发推送与增量续传竞态。
- **`recovery_fence.go` & `node_server.go`**：`recovery_fence` 补充 `a.LeaseGuard() != lease` 复核并直调 `writeCaptureUnavailable`（将 `*storage.BinlogSourceMismatch` 映射为 HTTP 503）；`RunSidecarGC` 新增 `SidecarRetentionConfig.SkipOutbox`（防止非 Outbox 清理通道在 `gcGate` 之外二次执行 Graph `MaxLagRetentionHours` 强删）、容量压力/探查报错下 `AllowForceOutboxPrune` fail-closed；`deliverRepairEvents` 新增 413 `chunkMaxCount` 折半防死循环；`ReconcileGraphTunnels` 自动清理已删边的 `edgeRetryAfter`/`edgeRetryStreak`；`RunAutoReconcilePass` 与 `handlePush` 补齐 `Topology != nil` 防空指针守卫；`handleAuditBuckets` 增加 `auditBucketsInFlight` 并发上限与 `ConsistentSnapshot` 主节点+前后配置复核；`handleRemoteEdgeCheckpoint` 遇 `GetCheckpoint` 错误 fail-closed。

### 1.3 修复配额防泄漏、键集分页 GC、重放解压守卫与交互审计临时目录治理
- **`repair_results.go` / `repair_retention.go` / `whole_db_ops.go` / `storage/repair_retention.go`**：
  - `verifyRepairJob` 在 `VERIFY_FAILED` 分支显式置 `summary.Verified = false`，将真实复核状态写入 manifest（`persistRepairVerifyStatus`）并启动 `retainRepairReceipt` 过期窗口，彻底消除复核失败永久泄漏 `RepairNodeMaxMB` 配额的问题（`whole_db_ops.go` Phase 3 `ctx.Err() != nil` 同步纳管）；
  - 修复 `readRepairSummary` 在 `checkDrift` 路径下重放已持久化 `DRIFT_REMAINING` manifest 时未先清零 `VerifiedCount` 导致的二次累算问题；
  - 新增 `storage.ExpiredRepairReceiptsAfter(ctx, adapter, afterExpiryKey)` 键集游标分页与 `DeleteExpiredRepairMarker`，使 `pruneRepairReceipts` 自动越过队首加锁或异常失败的回执键（根治队头阻塞饥饿），且 `compactRepairReceipt` 在 `VerifyStatus == ""` 时不再伪造 `Verified=true / CONSISTENT`。
- **`repair_planning.go`**：`stageRepairRows` 中 `AUTO_ORIGIN` 存量行批查保护扩展至远端源节点（通过 `a.repairNodeMetas` + `a.Client.ProbeRepair`）。
- **`audit_details.go` / `repair_temp.go`**：`InteractiveAuditTempDir` 升级为带进程文件锁的 `interactive-audit/proc-*` 隔离目录（`NodeAgent.Stop()` 时 `closeInteractiveAuditTempDir()` 释放清理），`sweepRepairTemp` 自动清扫崩溃进程遗留的无锁 `proc-*` 目录与超过 1 小时的旧平铺 `.sqlite` 残留。
- **`admin_replay.go` & `audit_rows.go`**：`replayAdminReceipt` 对缓存 GZIP 响应按 `maxPlain+1` 限流并在超限或损坏时返回 409 `REQUEST_RESULT_UNAVAILABLE`（绝不向非 GZIP 调用方下发截断 JSON 或原始压缩字节）；`handleAuditRows` 将 `defer gz.Close()` 注册在 `defer SetWriteDeadline(time.Time{})` 之后，确保 LIFO 阶段在写超时保护内冲刷关闭压缩流。

---

## 二、Round 7B：传输层安全边界、WS/SSH 隧道、账号认证原子化与集群并发

### 2.1 传输层、WebSocket 隧道与 SSH 跳板机（`internal/transport/`）
- **`client.go`**：修复 `clientFor` 在 `topo == nil` 时的 fail-open 旁路——Graph 模式下目标/本地节点缺失即拒绝，开启 `enforceFirewall` 且无活动图拓扑时严格返回 `*PolicyBlockedError`。
- **`tunnel.go`**：引入 `dialHandle` 与单调 `hubEpoch`，使 `Close()`/`Shutdown()`/`ClosePeer()`/`SyncActive*Keys()` 能即时取消并作废在途出站拨号；`flushLoop` 改为事件预序列化后通过 `sendRawPushFrame` 发送精确帧，消除深度嵌套 JSON 估算偏小导致的 `CloseMessageTooBig` 断连抖动与双倍序列化开销。
- **`bastion_server.go` & `bastion.go`**：跳板服务端增加全局连接信号量（`512`）与预认证握手并发信号量（`64`）、校验目标端口 `1..65535` 并将全局 SSH 请求肯定回复收窄至 `keepalive@*`；`BastionDialer` 在 `dialNewClient` 检查 `stopCancel()` 并在 `DialContext` 超时时清空 `lastAliveAt` 触发及时探活。
- **`auth.go` & `audit_rows.go`**：消除 `ReadMaybeGzipLimited` 对超限载荷的约 2× 堆峰值；`StreamAuditRows` 增加 4 GiB 解压总字节上限并将超限与 `bufio.ErrTooLong` 统一包装为 `*PayloadTooLargeError`。

### 2.2 认证存储、控制台 API 与集群管理器（`internal/storage/auth_store.go` / `internal/console/` / `internal/cluster/manager.go`）
- **原子改密防 TOCTOU & 防爆破（`auth_store.go` / `auth_api.go`）**：
  - `AuthStore` 新增事务方法 `ChangePasswordAndRotateSession`（`FOR UPDATE` 锁用户行，原子核验启用态、未锁定与 `expectedOldPasswordHash` 一致后同时更新密码、吊销旧会话并签发新会话）；
  - `handleChangePassword` 接入单 IP 限流、按用户名 64 条带锁序列化、`RecordLoginFailure` 连续错密锁定与会话吊销；
  - `handleLogin` 在查无用户/禁用/锁定分支执行 dummy bcrypt 前主动释放 `userMu`（消除 1/64 桶锁被伪造用户名阻塞的 DoS），并将 `PruneExpiredSessions` 移出桶锁外按 ≥1 分钟节流；`handleLogout` 透传非 `ErrSessionNotFound` 数据库/围栏错误（503/500）；
  - `truncateString` 升级为 UTF-8 字符边界安全截断（先 `strings.ToValidUTF8` 再按 rune 截断），杜绝截断中文字符触发 PostgreSQL `SQLSTATE 22021`。
- **控制台与审计缓存（`console_api.go` / `audit_reports.go`）**：
  - `auditReportCache` 新增 `closed` 标志（关闭后 `publish` 立即关闭临时文件并返回 `""`），并将 `file.Close()` 移出互斥锁；
  - `handleReconcileRepair` 补齐 `storage.ErrLeaseFenced → 503` 映射；`handleRetryAllDLQ` 改为按 `CreatedAt ASC` 单节点顺序、跨节点并行回放（单次上限 10,000 条 / 错误列表上限 200 条）；`ListenAndServe` 使用可取消 `BaseContext` + `srv.Close()` + `serveDone` 确保优雅退出。
- **集群管理器（`cluster/manager.go`）**：
  - 全部配置变更接口（`AddNodeWithReport`、`UpdateNodeMaskedWithReport`、`DeleteNodeWithReport`、`ToggleNodeOnlineWithReport`、`UpsertRuleAtVersion`、`DeleteRuleWithReport`）补齐 `publishOpMu` 串行互斥；
  - `Manager.Close()` 先执行 `Engine.Close()` 再关闭底层 `DB()`；`buildTreeOverview` 与 `ListNodesWithStatus` 遇 `ctx` 取消不再伪造 `"online"` 或污染 `probeCache`；`LatestPublishReport()` 增 5s 超时；`recordPublishReport` 将 `SaveConfig` 移出 `publishMu`；`BootstrapSnapshot` 补 `root == nil || root.Engine == nil` 守卫；4 项分页/缺口聚合接口的并发信号量获取改为可响应 `ctx.Done()`。

---

## 三、Round 7C：前端页面死锁根治、并发竞态修复、无障碍治理与 -82.8% 公共块瘦身

- **P0 交互死锁修复**：
  - **`WorkbenchPage.tsx`**：修复默认首次打开数据工作台时 `selectTable(activeTable, false)` 误递增 `queryGeneration` 取消首屏 `loadAll` 导致永久卡在“加载中...”的 P0 死锁；改用逐行 `busyRowKeys` 映射、补 `queryGeneration` 守卫于 `openInspectRowModal`、不区分大小写布尔解析、全部图标按钮 `aria-label` 与 `Drawer`/`Modal` `closeDisabled={busy}`。
  - **`ReconcilePage.tsx`**：修复对账期间切换同步边下拉框导致 `busy` 态卡死的 P0 缺陷（运行中禁用下拉与 Tab，切换边重置 `busyAction` 并清理 `lastSingleRepair`）；补齐 `treeCompareSeqRef` / `mountedRef`、修复 `requestRepairEdgeTable` 更新器内 impure `setState`，跳过跨模式无效接口请求。
- **并发、表单、分页与 Auth 竞态加固**：
  - **`api/client.ts`**：在 `req` 与 `getMetricsText` 中校验当前 token 与请求时 token 一致后再触发 401 退登与 403 `must_change_password` 跳转，消除登录切换瞬间的陈旧响应误踢。
  - **`UsersPage.tsx`**：合并双次 `/api/v1/users` 拉取为单次请求 + 客户端 `useMemo` 过滤（消除重复请求与搜索态 KPI 计数失真）；改用 `busyIds` 逐行忙碌态；新增 8 字符与 72 字节 UTF-8 bcrypt 上限前端校验；补齐 3 个 `<Modal>` `closeDisabled` 与卸载失效守卫。
  - **`EventsDLQPage.tsx` & `ConflictsPage.tsx`**：补齐 `loadEvents` 空页回退与 `FEDERATED_WINDOW_CAP` 钳位、`nextTotal === 0` 页码归零、初始搜索引用对齐 `context.table`、卸载失效清理与 `role="tab"`/`aria-selected`。
  - **`BootstrapDialog.tsx` / `NodesPage.tsx` / `RulesPage.tsx` / `LoginPage.tsx` / `ThemeSelect.tsx`**：重试模式严格限定可选目标为 `retryTargets`；节点页严格 `new URL()` 校验、防双击提交与删点清空引导；规则页在 `AUTO_ORIGIN`/`BROADCAST` 下清理隐藏 `owner_mapping`；登录页补齐定时器/rAF 卸载清理并尊重 `prefers-reduced-motion`；`ThemeSelect` 补全 `role="combobox"`、`aria-label` 与 `pointerdown` 外点关闭。
- **性能与分包瘦身（`FieldHelp` -82.8% + `TopologyGraph` rAF 拖拽）**：
  - 将 `FieldHelp.tsx` 中庞大的节点/规则帮助文案拆分为独立模块 `NodeFieldHelp.ts` 与 `RuleFieldHelp.ts`，并对 `BootstrapDialog` 实施 `React.lazy` 懒加载：**公共 `FieldHelp` 分包由 `40.74 kB` 骤降至 `7.01 kB`（-82.8%）**，`BootstrapDialog` 独立为 `9.04 kB` 按需分包（Graph 模式与常规浏览零下载）；
  - **`TopologyGraph.tsx` & `index.css`**：拖拽平移改为 `requestAnimationFrame` 直接驱动 `svgRef.current.style.transform`（`pointerup` 单次提交 `setPan`，拖动全程零 React 重渲染），补全传输筛选芯片 `aria-pressed`、缩放按钮 `aria-label` 与 SVG 节点键盘 `:focus-visible` 高对比度焦点环。

---

## 四、全链路回归测试与真机验证结果

| 验证阶段 | 执行命令 / 场景 | 结果 | 关键指标 |
| --- | --- | --- | --- |
| **新增专项单测** | `server` / `transport` / `console` `round7_hardening_test.go`（14 项核心回归用例） | **100% PASS** | 覆盖 Graph 强制清理推流阻断、无锁 HA 升主门控、边级精确缺口、键集分页跳过失败队首、GZIP 重放 409、孤儿审计目录清扫、fail-closed 路由、WS `hubEpoch` 取消、改密爆破锁定与原子防 TOCTOU、UTF-8 安全截断 |
| **Suite 1/4（Linux `-race`）** | Docker `golang:1.27.5` `go vet ./cmd/... ./internal/... && go test -race -count=1 ./cmd/... ./internal/...` | **17/17 PASS** | 0 警告、0 数据竞争、0 死锁（含 `cluster` 141.7s、`console` 107.0s、`server` 30.8s） |
| **Suite 2/4（7 库全矩阵）** | `.\scripts\run-db-matrix-e2e.ps1`（MySQL 5.6/5.7/8.0/8.4/9.x + MariaDB 11.4 + PG 17） | **50/50 PASS** | 耗时 7m25s，含 5 项 Binlog 血缘与 DBA SQL 专项全过 |
| **Suite 3/4（21 容器 Graph）** | `.\scripts\run-graph-docker-e2e.ps1`（10-DB + SSH 跳板 + 3 隔离网段 + 37 并发压测） | **10/10 PASS** | 耗时 1m36s；1,000 行经 RFC 4254 SSH 跳板同步至 MariaDB 11.4 仅 **656ms**；6,400 跨库投递全 8 边 Merkle v2 100% 一致，0 DLQ / 0 冲突 / 0 回声 |
| **Suite 4/4（6 节点集群）** | `.\scripts\run-docker-e2e.ps1 -SkipFrontend`（MySQL 8.4 3 级 6 节点 + HA 双容器 + mTLS） | **22/22 PASS** | 耗时 2m49s；HA 优雅 SIGTERM 切主 **1.058s**（term 1→2） |
| **前端生产构建** | `cd frontend && npm run build`（`tsc -b && vite build`） | **PASS（0 错误）** | `FieldHelp` `40.74 kB → 7.01 kB`（-82.8%），`BootstrapDialog` 独立懒加载 `9.04 kB` |
| **真浏览器生产实测** | `treesync demo -mode graph` + `vite preview`（`frontend/dist`）全 6 页交互巡检 | **PASS** | 登录→强制改密→数据工作台首开零卡死 + JSON 弹窗→对账边切换与双边 Merkle v2→节点/规则/冲突/流水全通，**0 JS 报错，50/50 HTTP 200** |
