# TreeSync / GraphSync 第八轮全栈深度审计与规则/对账/集群/性能/Studio 专项加固报告（TS-DOC-26）

> **文档编号**：TS-DOC-26  
> **适用版本**：v1.4.5（深度审计 Round 8，兼容 Tree 模式与 GraphSync 自由多子图模式）  
> **审计范围**：规则路由与图静态校验（`internal/rules`）、Merkle v2 跨库规范化（`internal/reconcile`）、HLC/JSON 模型与拓扑/Cron（`internal/{hlc,model,topology}`）、CLI/配置加载/Graph 集群与缺口恢复（`cmd/treesync`、`internal/{cluster,server}`、`deploy/`、`scripts/`）、数据库热路径/并发/GC/序列化性能（`internal/{storage,engine,transport,server}`），以及前端 GraphSync Studio 交互与全局渲染性能（`frontend/`）。  
> **验证标准**：Docker Linux `golang:1.27.5` 全 17 包 `-race`（17/17 PASS，含 9 个新增 Round 8 回归测试文件）、7 数据库真库矩阵（100% PASS）、21 容器 10-DB GraphSync E2E 与高并发压测（10/10 PASS）、6 节点 MySQL 8.4 集群全链路 E2E（22/22 PASS）、前端 `tsc -b && vite build` 零错误及真浏览器实机交互验收（0 控制台错误、50/50 HTTP 200）。

---

## 一、Round 8A：规则引擎、Merkle v2 对账、HLC、JSON 模型与拓扑/Cron 加固

### 1.1 规则边界、通配符覆盖、Fan-In 校验与抗 DoS（`internal/rules/`）
- **保留系统表绝对拦截（`edge_rules.go` / `graph_validator.go`）**：新增 `isReservedSystemTable` 在 `MatchesTargetTable` 中阻断通配符匹配 `_sync_*` 与 `sqlite_*` 系统表；`validateRuleTableFields` 新增 `RESERVED_SOURCE_TABLE` 与 `RESERVED_TARGET_TABLE` 静态拦截错误。
- **显式覆盖与通配符交集（`edge_rules.go` / `graph_validator.go` / `tree_graph_convert.go`）**：
  - `MatchEdgeTargetRuleForSource` 第一轮匹配遇 `r.SourceTable == concreteSourceTable` 立即终止，彻底阻断通配符 `*` 绕过显式禁用或改名规则；
  - `wildcardSpecificity` 将字符集通配 `[...]` 记为 `0` 字面分、全 `*` 记为 `0`；
  - `wildcardIntersectionWitness` 新增有界乘积自动机 BFS（`globProductWitness`），精准捕获多 `*`、`?` 与 `[...]` 复杂重叠通配（如 `*_log_* ∩ sys_*`、`biz_[0-9]* ∩ *_orders`），并在 `ConvertTreeConfigToGraphChecked` 中排除同特异度重叠通配误入广播边；
  - `ValidateGraph` 修复草稿模式 Fan-In 场景下通配符 `*` 与具名表交集漏检，并通过 `HasSourceNodeTagPKProtection()` 核验映射后的 `SOURCE_NODE_TAG` 列实际位于有效目标主键内，防止非主键列误消 `FAN_IN_PK_COLLISION_RISK` 告警；`detectDiamondsForTable` 按 `(node, incomingEdgeID)` 判重并守卫简单路径。
- **`ToSyncRule` 与行过滤数值/时间边界（`edge_rules.go` / `rules.go`）**：
  - `ToSyncRule` 自动将映射后的转换目标列保留在 `IncludeColumns`、移出 `ExcludeColumns`，并经 `ColumnMapping` 映射 `OwnerColumn`；`TransformConstValue` 克隆可变常量值防跨行污染；
  - `toBigRatExact` 增加零分配严格十进制校验 `isBoundedPlainDecimal`（`|exp| <= 308`），阻断 Go `big.Rat.SetString` 解析二进制指数（如 `1p10000000`）引发的数 GB 内存 OOM DoS 以及 `0x`/下划线字面量；`canonicalFilterScalar` 防 `float32` 溢出 `int64`，`evalCondition` 在字符串回退前显式处理 `NaN`/`±Inf` 并支持 `time.Time` 跨时区瞬时比较。

### 1.2 Merkle v2 跨库保真、HLC 上界、JSON 尾随校验与半时区 DST Cron
- **`internal/reconcile/reconcile.go`**：
  - `CanonicalValueV2` 新增 `decodeWireBytesString` 与 `storage.LogicalBytes` 规范化，统一 MySQL `base64:type252:`/`base64:type254:`、SQLite `hex:sqlite:`、PostgreSQL `\x` 与原生 `[]byte`，并支持单字节 wire 布尔解码；
  - 新增高精度十进制与科学计数法规范化函数 `canonicalizeExactDecimalOrSci`，完整处理 `+`、前导零、`.5`/`10.`、`-00.00`、`Infinity`/`-Infinity` 及 >15 位尾数（如 `12345678901234567890e-2`），零 `float64` 精度损失；
  - `canonicalizeDateTimeText` 补齐 `-0700`、空格分隔 `-0700` 与 `-0700 MST` 布局；
  - `HashProjectedRow`/`HashProjectedRowV2` 改用 `slices.Sort(keys)` 零分配排序，Phase-1 `computeScopedBuckets` 跳过冗余 `ProjectColumns` 克隆，透传 `ParsePrimaryKeys` 错误，并在 `CompareBuckets` 中检出仅目标端存在的非空差异桶。
- **`internal/hlc/hlc.go` & `internal/model/json_numbers.go`**：
  - 引入 16 位物理毫秒上限 `MaxPhysicalMS = 9_999_999_999_999_999`，贯穿 `String`/`Parse`/`safeNowMS`/`bumpLogicalLocked`/`restoreLocked`/`Update`/`NextTimestamp`，杜绝 `math.MaxInt64` 回绕与 17 位字典序断裂；
  - `DecodeJSONPreserveNumbers` / `DecodeJSONReaderPreserveNumbers` 严格校验尾随 `io.EOF`（杜绝 `LogicalJSON` 含尾随垃圾触发哈希碰撞）；全部 5 个自定义 `UnmarshalJSON` 方法增加 `isJSONNull` 空操作守卫。
- **`internal/topology/topology.go` & `cron.go`**：
  - `PreserveBastionSecretsIfSameTarget` 即使在旧配置未设 `HostKeyFingerprint` 时也拒绝被注入新指纹，同时校验 `KnownHostsPath` 一致性（阻断混淆代理篡改指纹套取跳板凭据）；
  - `cron.go` 以墙钟小时推进 `advanceWallClockHour` 替代 `t.Truncate(time.Hour).Add(time.Hour)`，根治半小时/45 分钟偏移夏令时区（`America/St_Johns`、`Australia/Lord_Howe`、`Pacific/Chatham`）春令时跳过合法触发点的问题。

---

## 二、Round 8B：CLI、严格配置加载、Graph 集群缺口恢复与部署门禁加固

- **Graph 历史缺口恢复防活锁与远端代际围栏（`internal/cluster/graph_manager.go` / `server/recovery_fence.go` / `transport/graph_client.go`）**：
  - **P0 活锁根治**：`rebuildGraphHistoryGapLocked` 最终复核发现差异表 `tbl` 时，先将 `tbl` 移出 `job.CompletedTables` 并置 `job.CurrentTable = tbl` 后落盘，消除续跑永远跳过差异表且永远复核失败的死循环；续跑自动合并缺口新增 `AffectedTables`，备节点返回 `storage.ErrLeaseFenced`，远端源节点支持通过 `FetchSchemasGraph` 按外键拓扑排序；
  - 将 `recoveryFence` 扩展支持 Graph 模式并新增 `PeerClient.FetchRecoveryFenceGraph`，在 Graph 缺口重建前后核验源节点 `NodeEpoch` 稳定性并在复核前触发定向追平 `TriggerEdgeSync`。
- **草稿跳板机密钥轮转、双向边初始化与布局持久化（`graph_manager.go` / `rule_preview.go` / `manager.go`）**：
  - `saveGraphDraftOpLocked` 优先继承待保存的 `m.draftBastionSecrets[eid]` 再回退线上配置，且仅在落盘成功后提交内存缓存；`ConvertTreeToGraph` 与 `publishGraphDraftOpLocked`/`hotReloadGraphConfig`/`ResolveStartupConfig` 全链路继承 Tree 节点跳板凭据；
  - 双向边 `BootstrapEdge` 预采目标端水位，在全表收敛后单调推进反向游标（`pull`/`pull_floor` 或 `push`）；
  - `persistedGraphLayout` 新增 `HasGroups` 标志持久化清空子图分组并同步待发布草稿；将 `ProbeEdge` 读草稿移出 `m.mu.RLock()`；多节点发布先重载非根节点；`stageRuleDraft` 拦截将已有规则 ID 改至其他规则表引发的重复 ID 损坏（同时保持按表替换兼容）；`NewDemoClusterManager` 补齐 `maxPersisted + 1` 启动版本顺延防重用 `--data-dir` 报错。
- **严格 YAML 校验、控制面独立 mTLS 与 CLI/部署完善（`config_loader.go` / `cmd/treesync/` / `storage/` / `deploy/` / `scripts/`）**：
  - `LoadNodeFileConfig` 开启 `yaml.NewDecoder` `KnownFields(true)` 拦截 YAML 字段拼写错误，校验 `mode` 合法性（拦截 `mode: tree` 与 `graph:` 混用）并统一 `TrimSpace(ClusterSecret)`；
  - 修复 `tls.console_client_auth: true` 在 `tls.client_auth: false` 下的静默降级：`BuildTLSConfigs` 在任一开启时校验并填充 `ClientCAs`，拒绝 `tls.enabled: false` 与认证开关共存；
  - CLI `-h`/`--help` 以退出码 `0` 返回，更新帮助文本补齐 `bastion` 与 `demo --mode graph`，校验 `demo --port`（`1..65535`）与 `bastion --user` 非空；
  - PostgreSQL/MySQL `Open` 增加 5s 有界 `PingContext`，PG 释放咨询锁失败返回 `driver.ErrBadConn` 淘汰污染连接，PG 迁移复用固定 `conn` 消除 `db_max_open_conns == 1` 自死锁；`deploy/docker-compose.mysql-cluster.yml` 切 `MYSQL_PWD` 消除密码告警，`scripts/run-release-gate-e2e.ps1` 纳入 5 组 `/docs/` 与 `/sql/` 产物 SHA-256 一致性校验并清理临时门禁镜像。

---

## 三、Round 8C：存储/引擎/传输热路径性能与前端 Studio 渲染交互加固

### 3.1 后端热路径、并发、GC 与单次序列化优化
- **三库自引用外键保护真正生效（`storage/{mysql,postgres,sqlite}_schema.go`）**：取消 `GetForeignKeyDeps` 中对 `child == parent` 自引用外键的过滤，使 `batch_engine.go` 的 `runOrderedSingleShard` 自引用外键保序保护在 MySQL / MariaDB / PostgreSQL / SQLite 全库真实生效（`SortTablesByFKDeps` 仍将自引用视为无跨表环）。
- **Pass-2 GC 解除阻塞与 `outbox_gc` 索引定位（`engine/engine.go` / `whole_db.go` / `graph_engine.go` / `storage/outbox_gc.go`）**：
  - `PruneSidecarSafe` 在 `SkipOutbox=true` 且配置了 `AppliedRetention`/`TombstoneRetention` 时仍计算真实 `zombieGuardSeq`（保持 `safeMaxOutboxSeq=0` 与零 `OutboxBefore` 不删 Outbox），彻底解除 Pass-2 GC 对已应用记录与墓碑回收的阻塞并避免 `_sync_outbox` 全表扫描；
  - `outbox_gc` 改为事务内先删当前分片 `seq_id IN (...)` 再执行 $O(\log N)$ 主键定位 `SELECT MIN(seq_id) FROM _sync_outbox WHERE seq_id <= ?`，消除每 5,000 行分片扫描全部近期活跃 Outbox 行；
  - `outboxConfirmationGraph` 优先复用无时区漂移的 `OutboxStatsAdapter.UnconfirmedOutboxStats`；为 `GetFKDepsCached`（`fkCacheSF`）、`getAppliedCountCached`（`appliedCountSF`，移出锁外查询）、`MySQLAdapter.getTableWriteMeta`（`writeMetaSF`）与 `PostgresAdapter.getColumnTypeMapCached`（`colTypeSF`）补齐 `singleflight.Group`；SQLite `QueryTablePage` 与 `LookupColumnValues` 切用缓存 `cachedPKColTypes`。
- **MySQL 批更新快路径与 Push/Pull 零双倍序列化（`storage/mysql.go` / `mysql_batch.go` / `transport/` / `server/`）**：
  - `execMySQLPKBoundUpsert` 在非锁定 `SELECT 1` 命中后直发 `UPDATE`（仅当 `RowsAffected == 0` 时回退 `FOR UPDATE`，每次更新立省 1 RTT）；`execMultiRowUpsert` 对多行单主键批预执行一次 `SELECT pk FROM tbl WHERE pk IN (...)` 将插入集与更新集拆流，彻底消除纯 UPDATE 批触发 128 行 doomed `INSERT` + Error 1062 回滚风暴；
  - 新增 `PackPushRequestPrefixBytes`、`PackPullResponseBytes`、`PushFromRaw`、`PushEdgeFromRaw` 与 `json.RawMessage` 直发路径，消除 Tree/Graph Push 与 Pull 热路径上的双倍 `json.Marshal`；`ReadMaybeGzipLimited` 池化 64 KiB 读缓冲（`readChunkPool`）；`edge_reconcile.go` 将 `edgeTargetColumnProjector` 外提至行循环外；`handleGetSchema` 切 `writeJSONForReq` 支持 GZIP；`AuditDetails.Close()` 关闭预处理语句。

### 3.2 前端 Studio 交互缺陷根治与全局渲染性能优化
- **P0-3 操作提示弹窗防裁剪（`GraphCanvas.tsx` / `graph-studio.css`）**：将 `.gs-subgraph-strip` 拆分为左部可横向滚动 `.gs-subgraph-pills-scroll`（`flex: 1; min-width: 0; overflow-x: auto`）与右部独立 `.gs-strip-help-wrap`，彻底解决点击「操作提示」时 `.gs-strip-help-popover` 被父级 `overflow-x: auto` 裁切不可见的 P0 缺陷。
- **P0-4 跨区防火墙策略表单输入保焦（`GraphPolicyGroupsModal.tsx`）**：为跨区策略项引入稳定本地 `_uid` 作为 React `key`（保存时剥离），彻底根治在 `From Zone` / `To Zone` 输入框每敲一个字符就卸载失焦的 P0 缺陷。
- **P1-7 / P1-8 / P2-3 / P2-4 / P2-5 渲染与交互优化**：
  - `App.tsx` 使用 `useCallback` 稳定 `handleToggleAutoRefresh` 与 `handleUnsavedOverviewChange`，保护 `OverviewPage` 与 `GraphCanvas` `React.memo` 不被 3s 轮询击穿；将全局捕获期 `scroll` 监听按 `hasActiveModalOverlay()` 门控并做数值变更去重，消除无弹窗滚动时每帧触发 `:root` 全文档样式重算；
  - `GraphCanvas.tsx` 将 `edgeGeometry`（平行边偏移、锚点与 24 轮 $O(E^2)$ 标签碰撞求解）独立为不含 `edgeStatusMap` 的 `useMemo`，避免每 3.5s 实时状态刷新重复重算布局；
  - `EdgeRuleDrawer.tsx` 修复初始化与模式切换时端口/周期回显 `0` 及重开 `ssh_bastion` 被旧 `enabled: false` 覆盖的缺陷；
  - `HoverTip.tsx` 增位置缓存去抖并移出内联 JSX `content` 依赖；`liquid-glass.css` / `graph-studio.css` 移除 `body` `background-attachment: fixed` 与高基数 `.btn` / `.gs-edge-pill` 的 `backdrop-filter`，显著减少滚动与画布平移时的 GPU 合成层开销。

---

## 四、全链路回归测试与真机验证结果

| 验证阶段 | 执行命令 / 场景 | 结果 | 关键指标 |
| --- | --- | --- | --- |
| **新增专项单测** | 9 个后端包新增 `round8_hardening_test.go`（`rules`、`reconcile`、`topology`、`hlc`、`model`、`storage`、`engine`、`server`、`cluster`） | **100% PASS** | 覆盖系统表阻断、`1p10000000` 抗 DoS、通配覆盖与乘积交集、Fan-In 校验、跨库二进制/高精度科学计数/时区 Merkle v2、HLC 上界、JSON 尾随拒收、半时区 DST Cron、自引用外键、`SkipOutbox` Pass-2 GC、`outbox_gc` 索引定位、严格 YAML 与 `console_client_auth`、草稿密钥轮转、Graph 缺口复核防活锁 |
| **Suite 1/4（Linux `-race`）** | Docker `golang:1.27.5` `go vet ./cmd/... ./internal/... && go test -race -count=1 ./cmd/... ./internal/...`（另含 `./e2e` 共 17 包） | **17/17 PASS** | 耗时 3m51s，0 警告、0 数据竞争、0 死锁 |
| **Suite 2/4（7 库全矩阵）** | `.\scripts\run-db-matrix-e2e.ps1`（MySQL 5.6/5.7/8.0/8.4/9.x + MariaDB 11.4 + PG 17） | **100% PASS** | 耗时 7m45s，验证 MySQL UPDATE 批快路径、自引用外键、PG 固定连接迁移与 Binlog 血缘 |
| **Suite 3/4（21 容器 Graph）** | `.\scripts\run-graph-docker-e2e.ps1`（10-DB + SSH 跳板 + 3 隔离网段 + 37 并发压测） | **10/10 PASS** | 耗时 1m26s；6,400 跨库投递 **5.876s** 收敛（**1,089.3 deliveries/s**），1,000 行经 SSH 跳板写 MariaDB 11.4 仅 **749ms**，全 8 边 Merkle v2 100% 一致，0 DLQ / 0 冲突 / 0 回声 |
| **Suite 4/4（6 节点集群）** | `.\scripts\run-docker-e2e.ps1 -SkipFrontend`（MySQL 8.4 3 级 6 节点 + HA 双容器 + mTLS） | **22/22 PASS** | 耗时 2m51s；全量 YAML 通过 `KnownFields(true)` 严格校验，HA 优雅 SIGTERM 切主 **1.104s**（term 1→2） |
| **前端生产构建** | `cd frontend && npm run build`（`tsc -b && vite build`） | **PASS（0 错误）** | 11.51s 完成，零 TypeScript 与打包告警 |
| **真浏览器生产实测** | `treesync demo --mode graph` + `vite preview`（`frontend/dist`）专项交互巡检 | **PASS** | `.gs-strip-help-popover` 完整向下展开 `140.04px` 无裁剪；`GraphPolicyGroupsModal` 连续输入 `zone-alpha-99`/`zone-beta-88` 全程保焦；`EdgeRuleDrawer` 默认 `1500` ms / 端口 `22`；**0 JS 报错，50/50 HTTP 200** |
