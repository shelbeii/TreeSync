# TreeSync 全栈第十轮深度审计与对账修复/传输安全/冲突方言/前端专项加固报告（TS-DOC-28）

> 文档编号：`TS-DOC-28`  
> 审计日期：2026-12-27  
> 审计范围：`internal/{server,cluster,rules,engine,transport,console,conflict,cdc,storage}`、`cmd/treesync` 与 `frontend/src`（3 轨并行深度审计，共落地 43 项实质性修复 + 8 份专项回归单测 + 全量 4 套 Docker 实库套件与真浏览器验收）

---

## 一、Round 10A：对账修复、缺口重建、外键序与集群 HA 加固

| 序号 | 级别 | 模块 / 文件 | 根因与修复详情 |
| --- | --- | --- | --- |
| 1 | **P0** | `cluster/graph_manager.go`、`server/edge_reconcile.go`、`transport/graph_client.go`、`server/node_server.go` | **Graph 双向边反向缺口重建防数据反写**：`rebuildGraphHistoryGapLocked` 改为按 `targetGap.Kind`/`NodeID`/`PeerID` 推导真实恢复方向 `(gapSrc, gapTgt)` 与 `reverse := gapSrc == edge.TargetNodeID`；`RepairEdgeWithOptions` 新增 `Reverse` 支持（双向非有损边互换源/目标角色与 `Missing`/`Extra`/`Mismatch` 方向）与 `GapRecovery`/`Phase` 远端透传（`RepairEdgeRemoteWithOptions`），打通跨防火墙 Graph 缺口委托修复并彻底消除目标端缺口反写删数与代际误报。 |
| 2 | **P0** | `server/recovery_fence.go`、`transport/recovery_fence.go`、`cluster/graph_manager.go` | **Graph 缺口双端围栏复核与边级检查点**：`RecoveryFenceRequest` 新增 `EdgeID`，`recoveryFenceForEdge` 在 Graph 模式下按 `storage.EdgeCheckpointKey(edgeID)` 读取 `push`/`peer_pull_ack`；`rebuildGraphHistoryGapLocked` 在最终多表 `CompareEdge` 扫表前后分别采集双端 `RecoveryFenceGraph`，强制要求 `afterSrcFence == beforeSrcFence && afterTgtFence == beforeTgtFence` 后才关闭缺口，并在关闭 `OUTBOX_FORCE_PRUNED`/`OUTBOX_REPLAY_BLOCKED` 时单调推进陈旧边游标防止预修复中继事件回放覆盖。 |
| 3 | **P0** | `engine/outbox_replay.go`、`server/node_server.go` | **WS 实时推送遵守强清理缺口围栏**：新增 O(1) 原子快路径 `OpenHistoryGaps()` 与 fail-closed `IsOutboxForcePrunedForPeer()`，`OnOutboxHook` 在 Graph 与 Tree 双路径 `EnqueuePush` 前拦截处于 `OUTBOX_FORCE_PRUNED` 缺口期的邻居/边推送，防止越过缺口乱序交付。 |
| 4 | **P0** | `server/node_server.go` | **`RunAutoReconcilePass` 保护定时批与目标权威边**：Graph 自动巡检跳过 `cron_batch` 边（尊重 Cron 窗口）；对单向 `TARGET_WINS` 或 `init_mode: from_now`（归档/仅增量）边禁止执行破坏性 `SOURCE_WINS` 自动删行修复，仅记录告警。 |
| 5 | **P0** | `server/edge_reconcile.go`、`server/recovery_fence.go`、`cluster/{graph_manager,manager}.go` | **多表外键安全两阶段 `SOURCE_WINS` 修复**：在 `BootstrapEdge`、Graph `RebuildHistoryGap`（含 `AffectedTables` 强制 FK 拓扑排序）与 Tree `RebuildHistoryGap` 全面引入 Phase 1 父→子 `"upserts"` + Phase 2 子→父 `"deletes"`，根治删父行先于子行触发 MySQL `1451` / PG `23503` 外键违例入死信。 |
| 6 | **P0/P1** | `cluster/graph_manager.go` | **`BootstrapEdge` 双向反向水位强排空与 fail-closed**：本地端改用 `DrainLocalChanges`（替代单次 500 行 `CaptureLocalChanges`），远端优先调用 `FetchRecoveryFenceGraph` 并在双向边目标水位读取失败时 fail-closed，杜绝初始化前残留写反写覆盖源端。 |
| 7 | **P1** | `server/{repair_job,repair_retention}.go` | **配置升级打断修复计划配额永久泄漏治理**：`checkRepairConfig` 检出配置版本变更中止时立即写入 `retainRepairReceipt` 过期标记，`compactRepairReceipt` 支持压缩已被新版本取代的未完成清单并释放 `repair_charge:*` 配额，避免永久耗尽 `RepairNodeMaxMB` 报 `507`。 |
| 8 | **P1** | `storage/audit_snapshot.go`、`server/{edge_reconcile,node_server}.go`、`rules/edge_rules.go` | **边对账快照错误传播、分桶跳过、列映射冲突与状态码修正**：导出 `ErrAuditSnapshotUnsupported` 使 `CompareEdge` 仅在不支持时降级 `QueryRows` 而传播真实 DB/`BinlogSourceMismatch` 错误；Phase 2 `bucketFilter` 跳过非目标桶的转换/哈希；`newEdgeTargetColumnProjector` 与 `ToSyncRule` 在 `ExcludeColumns` 命中 `ColumnMapping` 目标列时予以豁免消除 100% 假漂移；`RepairEdge` 先累计分块回执再返回错误；`writeEdgeOpError` 准确返回 `413`/`409`/`503`/`500`。 |
| 9 | **P1** | `server/{node_server,repair_planning,repair_job}.go`、`cluster/gap_verification.go` | **HA 锁解耦、归属批查、中继 HLC 抬升与拉取缺口解锁**：`getLeaderContext` 在调用 `LeaderWriteContext`/`EnsureLeaderClock` 前先释放 `leaderMu`，避免慢 DB 阻塞 `ha-lease-loop` 续租心跳；`stageRepairRows` 按 100 行分块从真实 `origin` 预取 `_sync_row_meta` 消除协调者误判与 N+1 SQL；`finishRepairRelay` 继承目标端 CAS 抬升后的 `LastHLC` 防多跳静默丢弃；Tree `verifyGapRecovery` 放行被拉取阻断的 `OUTBOX_FORCE_PRUNED` 稳定双围栏核对。 |

---

## 二、Round 10B：传输安全、跳板机、控制台鉴权与 CLI 加固

| 序号 | 级别 | 模块 / 文件 | 根因与修复详情 |
| --- | --- | --- | --- |
| 1 | **P1** | `console/console_api.go`、`server/node_server.go` | **SSRF 端点校验收紧**：`validateEndpointURL` 与 `handleRemoteProbePeer` 拒绝尾随 `?`/`#`、`u.ForceQuery`、空 `u.Hostname()` 与非法端口（非 `1..65535`），阻断路径/片段劫持绕过 `/api/v1/sync/*`。 |
| 2 | **P1** | `console/console_api.go` | **工作台 `max_cell_len` OOM 绕过封堵**：`handleWorkbenchQuery` 对 `max_cell_len == 0 || max_cell_len > 4096` 一律钳位单页 `<= 20` 行，关闭只读 `viewer` 大单元格内存放大面。 |
| 3 | **P1** | `console/auth_api.go` | **登录限流 O(N) CPU DoS 与 IPv6 `/64` 归一**：满容扫描受最小 `1s` 冷却门控（常态 `10s`），并通过 `netip.ParseAddr` 将 IPv6 归并为 `/64` 前缀防止单网段 `/128` 洪泛挤爆 `16,384` 槽位。 |
| 4 | **P1** | `transport/graph_client.go` | **无 `ZonePolicies` 时 Graph `edge==nil` 复用跳板机与 `DialMutual` 双向支持**：`clientForGraph` 在未启用 `enforce_firewall` 或无区域策略时，只要无直连边且存在指向目标的启用 `ssh_bastion` 边即自动复用跳板机；`DialMutual` 双向调用均正确走边跳板机。 |
| 5 | **P1** | `server/config_loader.go` | **`LoadNodeFileConfig`/`--check-config` 补全库配置校验**：校验 `db.driver`、`db.capture_mode` 枚举值、`mysql_binlog` 驱动匹配及 `db.meta_db`/`db.schema` 标识符，杜绝拼写错误（如 `capture_mode: binlog`）静默回退安装生产触发器。 |
| 6 | **P1** | `transport/tunnel.go` | **WS 隧道饱和前缀保留、超限原子排空与大小写 Scheme 兼容**：超限事件在 `batchMu` 内原子排空并折算 `tc.pending` 最大 `SeqID` 至 `pausedAtSeq`，同时 `flush()` 放行已合法缓冲的饱和前连续前缀；`dialPeerInternal` 改用 `url.Parse` 大小写无关转换 `HTTP`/`HTTPS` -> `ws`/`wss`。 |
| 7 | **P1/P2** | `transport/{client,graph_client,bastion_server}.go` | **先判状态码再读体、关闭竞态与跳板机抗 Slowloris**：`PeerClient.doJSONWithClient` 先判断非 2xx 并仅读 ≤64 KiB 错误前缀，消除大 502/503 错误体误报 `PayloadTooLargeError` 跳过重试与熔断；新增 `closed`/`tlsEpoch` 锁保护防 `Close()`/`SetTLSConfig()` 泄漏拨号器或缓存旧 TLS 客户端；`ServeSSHBastionWithOptions` 拒空账密、加每 IP 预认证上限（8）与认证失败限流（30/min），并在 `drain` 时立即关闭空闲 SSH 控制连接消除 3s 无谓停顿。 |
| 8 | **P2** | `console/console_api.go`、`cmd/treesync/main.go` | **控制面优雅停机、Prometheus `\r` 净化与 CLI 校验**：`ListenAndServe` 拆分为 7s 优雅停机 + `cancelBase()` + 3s 二次排空避免关闭 DB 池下打断在途长操作，备节点管理员播种器退避至 `5s`；`promLabelEscape` 将 `\r` 替换为空格符合 Prometheus 0.0.4 规范；`handleUpdateNode` 移除 1 MiB 静默截断恢复正确 413；`handleRetryAllDLQ` 回报离线/受限节点查询错误；`init-db` 拒绝 `--timeout <= 0` 与 `--print-sql --with-triggers` 冲突组合。 |

---

## 三、Round 10C：冲突语义、Binlog DDL、三库方言与前端加固

| 序号 | 级别 | 模块 / 文件 | 根因与修复详情 |
| --- | --- | --- | --- |
| 1 | **P0** | `storage/sqlite.go` | **`scanDynamicRows` `DATE` 列无午夜后缀格式化**：识别 `dbType == "DATE"` 并以 `2006-01-02` 输出（不再附带 ` 00:00:00`），根治 MySQL/PG `DATE` 列在 `TARGET_WINS`/`MANUAL_REVIEW` 下 100% 误冲突、`DATE` 主键分歧、跨库假漂移与严格模式 `ERROR 1292`。 |
| 2 | **P0** | `conflict/conflict.go` | **纯接收端重插行覆盖陈旧墓碑保护**：`TargetWinsResolver` 与 `ManualReviewResolver` 在 `localData != nil && IsDeletedRowMeta(localMeta)` 时保留本地活行（分别返回 `ActionKeepLocal` / `ActionQueueManual`）并清除 `DeletedMetaSentinel` 防止 GC 误删活行元数据。 |
| 3 | **P0** | `cdc/{binlog_schema,mysql_binlog}.go` | **Binlog 热增表 DDL 追踪与大小写改名修复**：`AlterTableStmt` 与 `RenameTableStmt` 在 `p.columns[table]` 为空时从 `hotColumns`/`hotVirtualCols`/`hotColMeta` 回填，彻底修复热增表先 `ALTER TABLE` 引发的列错位或永久 `BINLOG_DECODE_BLOCKED`；`invalidateColumnProof` 补齐 `hasHot` 检查；`AlterTableRenameColumn` 放行仅大小写改名（`newIdx == idx`）。 |
| 4 | **P1** | `cdc/mysql_binlog.go` | **静默位点持久化 fail-closed 与提交边界对齐**：`persistIdleCheckpoint` 在恢复水位或 HA CAS 失败时与 `Ack()` 同样 fail-closed 停流并标阻塞（避免 `watermark.Pending` 卡死且持续报 `Ready=true`），普通瞬态错误退避 30s；静默位点仅锚定 `mysqlBinlogCommit`（不再锚定 `ROLLBACK` 导致 `findHandoffPosition` 失配）。 |
| 5 | **P1** | `conflict/conflict.go` | **无变更 `UPDATE` 与字符串布尔误等修复**：`inferTouchedColumns` 对 `Op == "UPDATE" && len(BeforeData) > 0` 无条件返回真实变更集合（空变更在 `FieldMergeResolver` 中安全返回 `ActionKeepLocal`，不再把全部列盖上 `incoming.HLC` 覆写并发编辑）；`parseConflictBool` 仅在至少一侧为原生 `bool`/数值时生效，不再将 `"t"` 与 `"true"`、`"f"` 与 `"0"` 误判相等。 |
| 6 | **P1** | `storage/schema_introspect.go` | **跨库 DDL 4 项精度与防错修复**：① `NormalizeSafeDefault` 将 `TRUE`/`FALSE` 与纯数字门控至对应逻辑类型，保持 `VARCHAR DEFAULT 'true'/'007'` 单引号完整（修复 PG `42804` 与 MySQL `1067`/前导零丢失）；② PG→MySQL `LogicalDateTime` 保留 `DATETIME(fsp)` 与目标 `TIMESTAMP(fsp)` 家族；③ 跨库合成前缀 MySQL `UNIQUE` 降级为非唯一 `KEY`，PG 跳过带 `SubParts` 或 LOB/JSON 的 `UNIQUE INDEX`（防 `54000`）；④ `postgresPhysicalTypeForCompare` 识别 `CHAR(n)` 解除 `CHAR→VARCHAR` 无限空转。 |
| 7 | **P1/P2** | `frontend/src/{components/BootstrapDialog,App,components/TopologyGraph,pages/NodesPage,components/graph/FlowSyncEdge}.tsx` | **前端 5 文件体验与防死锁修复**：`BootstrapDialog` 计算 `effectiveTarget` 根治单目标场景下拉框与预检按钮永久禁用死锁；`App.tsx` `resetSessionUiState` 登出/401 同步清空 `pendingNav` 与 `hasUnsavedOverviewRef`；`TopologyGraph` 拖拽期间用 `pendingPanRef.current ?? pan` 根治 3 秒自动刷新中途回弹并补 `outbox_seq`/`applied_count` 空值兜底；`NodesPage` 切离 PG 驱动不泄漏隐藏 `schema` 并补 `n.db?.` 判空；`FlowSyncEdge` SVG 数值正则支持科学计数法 `e[+-]?\d+`。 |

---

## 四、Round 10D 全量验证证据

- **新增 8 份专项回归单测文件**：
  - `backend/internal/conflict/round10_hardening_test.go`
  - `backend/internal/storage/round10_hardening_test.go`
  - `backend/internal/cdc/round10_hardening_test.go`
  - `backend/internal/rules/round10_hardening_test.go`
  - `backend/internal/transport/round10_hardening_test.go`
  - `backend/internal/console/round10_hardening_test.go`
  - `backend/internal/server/round10_hardening_test.go`
  - `backend/internal/cluster/round10_hardening_test.go`
- **前端生产编译**：`npm run build`（`tsc -b && vite build`）**0 Error**。
- **Suite 1/4（Linux `golang:1.27.5` `go vet` + 17 包 `-race`）**：**17/17 PASS**（3m36s，0 race）。
- **Suite 2/4（7 库 Docker 矩阵 `scripts/run-db-matrix-e2e.ps1`）**：**100% PASS**（7m12s，MySQL 5.6/5.7/8.0/8.4/9.x、MariaDB 11.4、PostgreSQL 17）。
- **Suite 3/4（21 容器 10-DB GraphSync E2E & 压测 `scripts/run-graph-docker-e2e.ps1`）**：**10/10 PASS**（1m28s；6,400 次跨库复制 5.41s 收敛 = **1,183.1 deliveries/s**；SSH 跳板机流式写入 MariaDB 11.4 1,000 行耗时 **499ms**；0 DLQ、0 冲突、0 环回、全 8 边 Merkle v2 100% 一致）。
- **Suite 4/4（6 节点 MySQL 8.4 集群 E2E `scripts/run-docker-e2e.ps1 -SkipFrontend`）**：**22/22 PASS**（2m52s；HA SIGTERM 优雅接管 **1.056s**）。
- **真浏览器实测（`treesync demo --mode tree` + `vite preview`）**：4/4 项 Round 10C 实机交互全部通过（`TopologyGraph` 拖拽保持 3.6s 跨 3s 自动刷新零回弹、`NodesPage` 驱动切换与表格无错、`BootstrapDialog` 预检可用、安全退出登录 0 残留弹窗），**0 JS Console Error、50/50 HTTP 200**。
