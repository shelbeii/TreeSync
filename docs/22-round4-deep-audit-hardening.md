# TreeSync / GraphSync 第四轮全栈深度审计与系统级加固报告（TS-DOC-22）

> **文档编号**：TS-DOC-22  
> **日期**：2026-12-26  
> **审计范围**：此前尚未深挖的 4 条独立主线——① 核心规则 / 冲突 / CDC / 热路径性能（`internal/rules`、`internal/engine`、`internal/cdc`）；② 安全 / 认证 / 重放 / 隧道 / 配额与可观测指标（`internal/transport`、`internal/server`、`internal/storage`、`internal/console`、`internal/cluster`）；③ 部署 / Docker / YAML 加载器 / CLI / DBA SQL 与运维测试脚本（`deploy/`、`cmd/treesync`、`scripts/`）；④ 控制台剩余业务页面与 API 客户端（`frontend/src/api/client.ts`、`App.tsx` 与全量页面组件）。  
> **验证结果**：Docker Linux `go vet` + 17 包 `go test -race -count=1` **100% PASS**；7 数据库 Docker 兼容矩阵 **50/50 PASS**；21 容器 10-DB GraphSync 全景 Docker E2E & 高并发压测 **10/10 PASS**；6 节点 TreeSync 集群 Docker E2E **22/22 PASS**；前端 `tsc -b && vite build` **0 错误**；全部 5 组 `/docs/` 与 `/sql/` 静态构建产物 SHA-256 逐字节一致。

---

## 一、核心引擎、规则、冲突与 CDC 加固（Batch 4A）

| 类别 | 位置 | 发现问题 | 修复与收益 |
| --- | --- | --- | --- |
| **安全/规则** | `internal/rules/edge_rules.go`、`rules.go` | `Normalize()` 未裁剪 `ExcludeTables` / `IncludeColumns` / `ExcludeColumns` / `RowFilters[i].Column` / `ColumnTransforms[i].Column` / `ColumnMapping` 前后空白且未过滤空串，导致含空格配置（如 `" password "`）通过校验后运行时静默漏脱敏/漏黑名单。 | 统一引入 `trimNonEmptyStrings` 并在 `EdgeTableRule.Normalize()` 与 `SyncRule.Normalize()` 中彻底规范化空白字符与空元素。 |
| **数据隔离** | `internal/rules/tree_graph_convert.go` | Tree 转 Graph 时，通配符 `SUBTREE_ROUTED (COLUMN)` 规则未对显式禁用表、广播表、`DOWN_ONLY`/`UP_ONLY` 或反方向覆盖表补充 `ExcludeTables`，导致 `DOWN_ONLY` 或已禁用表在上行边意外泄漏同步。 | 转换器在生成下行/上行通配子树规则时自动收集并写入全部需要豁免的显式覆盖表名至 `ExcludeTables`。 |
| **校验器准确度** | `internal/rules/graph_validator.go` | 3 层及以上无环树转为双向成对单向边后，多跳环路 BFS 允许重复经过中间节点（如 `hq -> branch -> station -> branch -> hq`），误报 `MULTI_HOP_CYCLE_DETECTED` 甚至在相邻层级使用不同收敛策略时误判 `CYCLE_INCONSISTENT_CONFLICT_STRATEGY`。 | 多跳环路 BFS 严格执行**简单节点路径（Simple Node Path）**校验（与运行时 `Hops` 防环语义一致），杜绝无环多级树误报伪环。 |
| **数据完整性** | `internal/engine/engine.go` | `diffColumns` 依赖 `fmt.Sprint` 等价比较，导致 `NULL <-> "<NULL>"` 字面量变更或文本字段 `"1.0" <-> "1.00"` 修改被静默丢弃；旧路径 `captureLocalChangesLegacy` 主键更新拆分缺少 `"pkdel"` 幂等查重。 | 修复 `diffColumns` 显式区分 `nil` 与非 `nil`、对 `string`/`[]byte` 做精确字面比对；为 legacy 与 batch 两条采集路径补齐 `"pkdel"` 幂等预检。 |
| **高并发/一致性** | `internal/engine/batch_engine.go` | ① `sameTableMixed` 同表混合 Delete+DML 保序检查位于 `!hasInternalFK` 之后，无外键表上的二级 `UNIQUE` 键 `DELETE + INSERT` 在多分片并行时仍可能乱序撞唯一约束进入 DLQ；② `applyShardLocked` 遇到 `MANUAL_REVIEW` 隔离刷出后 `delete(metaState, metaKey)` 且继续循环同批后续同主键事件，使后续事件读到 `localMeta == nil` 绕过冲突检测覆盖线上数据；③ 预取循环与主循环重复调用 `ToSyncRule`。 | ① 将 `sameTableMixed` 提前至 `!hasInternalFK` 之前强制保序；② 隔离刷出后对剩余后缀 `events[idx:]` 递归重评估实时数据库行元数据；③ 复用预取阶段 `resolvedRules` 切片将 Graph `ToSyncRule` 分配减半。 |
| **热路径性能** | `internal/engine/graph_engine.go` | `needsRelayForGraph` 为判定是否需要中继而执行全量 `ProjectEventForEdge`（含深拷贝、脱敏、SHA-256 哈希）。 | 增加零分配快速路由预检，提前过滤不匹配表或不符合行过滤条件的边。 |
| **MySQL Binlog CDC** | `internal/cdc/mysql_binlog.go`、`binlog_schema.go` | ① 静默位点推进与 `gtidProgress.finish()` 未限定在真实事务/语句提交边界，非 `BEGIN` `TableMapEvent` 可能触发半事务提交标记；② `Configure` 持 `c.mu` 同步采样远端列序且热更新虚拟列未写时复制，TCP 重连时易丢虚拟列缓存。 | ① 仅在 `mysqlBinlogCommit(ev)` 或非 `BEGIN` `QueryEvent` 提交边界推进 GTID 完成与静默位点；② 解锁采样并引入线程安全 `hotVirtualCols`（写时复制）及重连快照恢复 `resumeVirtualCols`。 |

---

## 二、安全、隧道、认证、重放、指标与配额加固（Batch 4B）

| 类别 | 位置 | 发现问题 | 修复与收益 |
| --- | --- | --- | --- |
| **抗压缩炸弹 DoS** | `internal/transport/tunnel.go`、`auth.go` | ① `TunnelHub.readLoop` 使用 `ws.ReadMessage()`，RFC 7692 `permessage-deflate` 压缩帧可在绕过 `SetReadLimit`（仅限压缩前线字节）后解压膨胀为数十倍大包引发 OOM；② `PreCheckAuthHeadersWithMaxSkew` 未在 GZIP 解压前校验 64 位十六进制签名格式；③ `ReadMaybeGzipLimited` 超过 1 MiB 后依赖 `io.ReadAll` 翻倍扩容（32 MiB 峰值申请 64 MiB）。 | ① `readLoop` 改用 `ws.NextReader()` + `io.LimitReader(reader, effectiveLimit+1)`，超限立刻回复 `CloseMessageTooBig`；② 预检强制校验 64 字符十六进制签名；③ 大载荷改为 64 KiB 分块有界增长，峰值内存严格贴合上限。 |
| **数据面纵深鉴权** | `internal/server/node_server.go`、`admin_replay.go`、`storage/admin_requests.go` | ① Tree 模式 `authorizeInbound` 允许同级兄弟分支越权访问 `/push`、`/pull`、`/snapshot`；② `readVerifiedBody` 先执行 `ReadMaybeGzipLimited` 再校验权限；③ `isUnassignedLegacyAutoOriginRow` 吞掉 DB 错误可能误删历史归属行；④ `handleAuditBuckets` 未将 `&transport.PayloadTooLargeError{}` 映射为 HTTP 413 导致大桶无法折半重试；⑤ `guardAdminWriteReplay` 未覆盖轮换旧密钥，且 `PruneExpired` 单轮仅删 256 行。 | ① Tree 模式强制校验祖孙血缘（`caller == localID \|\| IsAncestor(...)`）；② 将 `authorizePrivilegedRequest` 前移至 GZIP 解压之前；③ 归属判定改为 fail-closed `(bool, error)`；④ 413 正确映射触发自动折半；⑤ 重放校验兼容多密钥且 GC 单轮分块清理上限提升至 16,384 行。 |
| **认证与并发防爆破** | `internal/console/auth_api.go`、`storage/auth_store.go`、`console_api.go` | ① 并发登录爆破同一账号存在读-验-写 TOCTOU 窗口，可能绕过 5 次失败锁定；② 改密/重置并发期间旧密码可签发新会话；③ `allowLoginAttempt` 无 IP 数量上限且每次 O(N) 扫描；④ `console_session_ttl_hours > 168`（大于 7 天）被硬编码 `maxSessionLifetime` 提前失效；⑤ Graph 模式 `/metrics` 未统计真实 `PolicyRestrictedNodes`/`ObservableNodes`。 | ① 新增 64 槽位 `[64]sync.Mutex` 按归一化用户名串行化登录验证，并用原子事务 `CreateSessionForVerifiedLogin` 在发会话前二次核验 `enabled && password_hash == expected && locked_until_ms <= nowMs`；② `allowLoginAttempt` 设 16,384 IP 硬上限与 10s 清理节流；③ `effectiveMaxSessionLifetime()` 取 `max(7d, sessionTTL)` 并统一封顶滑动续期；④ 补齐 Graph 指标观测维度。 |
| **锁粒与修复配额回收** | `internal/cluster/graph_manager.go`、`internal/server/{repair_*,whole_db_ops,edge_reconcile}.go`、`internal/storage/repair_retention.go` | ① `GraphOverview` 在 `m.mu.RLock()` 内读取 DB 草稿；② `DRIFT_REMAINING` 单表修复与整库 `repair_whole:*` / `whole_db_noop:*` 未登记过期保留策略导致配额永久滞留；③ `pruneRepairReceipts` 单轮上限 16 条难以消化大整库回执；④ `sweepRepairTemp` 遇单目录失败中断；⑤ `SOURCE_WINS` 保护循环逐行 N+1 查库；⑥ 边审计分桶未在流式扫描阶段拦截超限内存膨胀，且 `repairEdgeInternal` 未校 `RepairJobMaxMB`。 | ① DB 草稿加载移出读锁；② 全部终态单表（含 `DRIFT_REMAINING`）与整库修复统一登记 `repair_expiry:*` 并在 GC 中释放配额且保留幂等存根（压缩 `whole_db_noop` 报表载荷），单轮 GC 提升至 256 条；③ 临时目录清理容错续扫；④ 改为 100 行一批 `BatchGetRowMeta`/`BatchGetRowsByPK` 并 fail-closed；⑤ 边审计分桶流式字节上限提前返回 413，边修复补齐载荷预算拦截。 |

---

## 三、部署、CLI、YAML 加载器、DBA SQL 与运维脚本加固（Batch 4C）

| 位置 | 发现问题 | 修复与收益 |
| --- | --- | --- |
| `backend/internal/server/config_loader.go` | 预解析正则全文替换 `${VAR}` 存在 YAML 注入风险（含 `\` / `"` / `#` / 换行密码破坏结构），且注释行 `# "${UNSET}"` 也会导致启动失败。 | 升级为 `yaml.Node` **AST 级标量环境变量展开**（`expandYAMLNodeEnv`），注释自动忽略、特殊字符原样保真且零 YAML 注入；新增 `tls.console_client_auth` 字段。 |
| `backend/cmd/treesync/main.go`、`internal/transport/bastion_server.go` | ① 开启 `tls.client_auth: true` 时数据面与控制面共享同一 `tls.Config`，导致常规浏览器/反代访问控制台也被强索客户端证书；② `treesync bastion` 未设目标白名单时默认允许转发任意内网地址、缺乏持久化主机密钥与环境变量密码输入；③ `runInitDB` 缺少超时/信号取消且通配符列表失败被吞、`--print-sql` 缺 PG `OWNER TO` 与 MySQL DDL 权限；④ 各子命令未拦截多余位置参数，`runServe` 退出时未取消 `startupPropDone`。 | ① 控制面默认克隆 `ClientAuth = tls.NoClientCert`（仅当 `tls.console_client_auth: true` 才启用控制面 mTLS），数据面仍保持严格 mTLS；② `bastion` 默认 fail-closed（未填 `--allow-targets` 须显式 `--allow-any-target`），支持 `TREESYNC_BASTION_PASSWORD` 与 `--host-key` 持久化私钥；③ `init-db` 接入 `signal.NotifyContext` + `--timeout` 并补齐 `--print-sql` 完整权限；④ 严校位置参数与 `--mode`，`runServe` 返回即刻取消启动广播上下文。 |
| `deploy/Dockerfile`、`deploy/docker-compose.mysql-cluster.yml`、`deploy/config/branch-east.yaml`、`deploy/e2e/Dockerfile.fast.dockerignore`、`deploy/e2e/docker-compose.e2e.yml` | ① `deploy/Dockerfile` 镜像二进制对运行用户可写、`HEALTHCHECK` 超时过短；② `docker-compose.mysql-cluster.yml` 缺默认 `TREESYNC_DB_DSN` 启动崩溃；③ `branch-east.yaml` 未注释的禁用跳板机块导致三节点默认配置摘要漂移；④ `Dockerfile.fast` 缺少专用 `.dockerignore` 导致每次 E2E 构建上传 **422 MB** 上下文；⑤ `ssh-bastion` 容器继承 HTTP 健康检查持续报 unhealthy。 | ① 统一 `alpine:3.22` + `COPY --chmod=0555` 只读二进制 + 稳健 `HEALTHCHECK`；② 补齐每服务默认 DSN；③ 对齐三模板默认 `ConfigDigest`；④ 新增白名单 `Dockerfile.fast.dockerignore` 将构建上下文压缩 **12×（422 MB → 35.4 MB，1.9s）**；⑤ 为 `ssh-bastion` 显式关闭 HTTP healthcheck。 |
| `deploy/sql/init-sidecar-postgres.sql`、`scripts/*.ps1` | ① PG 脚本补充 `GRANT CONNECT ON DATABASE` 与 `DROP TRIGGER` 属主角色说明；② PowerShell 5.1 脚本存在 `-AsArray` 崩溃、诊断命令 stderr 误触发 `$ErrorActionPreference = 'Stop'`、`$ReportDir` 尾斜杠边界与硬编码 `amd64` 问题。 | 同步更新 PG SQL（含 `frontend/public/sql/`）与 5 个 `.ps1` 脚本，全面兼容 PowerShell 5.1 与多架构 Docker（动态检测 `GOARCH`）。 |

---

## 四、前端剩余页面与 API 客户端加固（Batch 4D）

覆盖 `client.ts`、`App.tsx`、`BootstrapDialog.tsx`、`ConfigPublishBanner.tsx`、`ReconcilePage.tsx`、`OverviewPage.tsx`、`NodesPage.tsx`、`RulesPage.tsx`、`WorkbenchPage.tsx`、`EventsDLQPage.tsx`、`ConflictsPage.tsx`、`UsersPage.tsx` 共 12 处模块：

- **P0 级误修复防护（`ReconcilePage.tsx`）**：切换目标边时立刻清空旧边对账报告、绑定 `edgeReportEdgeId` 并以 `edgeCompareSeqRef` 拦截乱序响应，彻底杜绝用 A 边报告误点修复 B 边；为只读 `viewer` 隐藏 `POST` 对比按钮与修复策略选择器；智能按 `context.table` 匹配边生效规则并展示初始加载错误。
- **P1 级防崩溃与竞态治理（`OverviewPage.tsx`、`App.tsx`、`client.ts`、`BootstrapDialog.tsx`）**：对 `matrix`/`links` 全量空值守卫；3.5s 轮询及网络矩阵/缺口查询增加序列号与卸载清理防晚到覆写；`client.ts` 401 退登守卫比对当前 token 且跳过 `/auth/login`/`/auth/logout`（消除改密竞态误退登）；`App.tsx` 401/登出统一调用 `resetSessionUiState()` 重置 `syncing` 锁与弹窗状态，并以 `replaceState` 处理非管理员访问 `#users`、`pageKeyRef` 去重路由事件；修复 `BootstrapDialog` 仅剩 1 节点时 `<ThemeSelect>` 无法选中死锁。
- **性能、RBAC 与交互精修（`WorkbenchPage.tsx`、`NodesPage.tsx`、`RulesPage.tsx`、`EventsDLQPage.tsx`、`ConflictsPage.tsx`、`UsersPage.tsx`、`ConfigPublishBanner.tsx`）**：拆分 `WorkbenchPage` 表目录加载与行查询，消除首屏 2× 拉目录与搜索/翻页触发全图节点目录风暴；移除 `EventsDLQPage`/`ConflictsPage` 状态更新器内 impure `setPage(1)` 副作用；全站统一 `canWrite` 门控（含配置发布重试、规则覆盖快捷创建、DLQ 跳转对账），`RulesPage` 双模式（Graph/Tree）结构扫描弹窗均清晰展示部分节点失败 `discoveryErrors`；`UsersPage` 补齐 `autoComplete="new-password"`。

---

## 五、新增回归测试与全量 Docker 真容器验证记录

### 5.1 新增 Round 4 专项回归测试（5 个测试文件）
- `backend/internal/rules/round4_hardening_test.go`：空白/空元素裁剪、`SUBTREE_ROUTED` 通配覆盖防泄漏、3 层无环转换树零伪环与混合收敛策略校验。
- `backend/internal/engine/round4_hardening_test.go`：`diffColumns` 对 `NULL <-> "<NULL>"` 及 `"1.0" <-> "1.00"` 精确判定、`MANUAL_REVIEW` 同批隔离刷出后同主键后续事件不覆盖线上活数据。
- `backend/internal/transport/round4_hardening_test.go`：64-hex 签名预检、>1 MiB GZIP 分块边界上限、RFC 7692 `permessage-deflate` 32× 解压炸弹触发 `CloseMessageTooBig` 拦截。
- `backend/internal/server/round4_hardening_test.go`：AST 环境变量展开（含 `\`/`"`/`#` 特殊字符密码与忽略未定义注释变量）、Tree 模式血缘鉴权阻断兄弟/堂兄节点、整库修复 `repair_whole`/`whole_db_noop` 到期释放配额并压缩报表。
- `backend/internal/console/round4_hardening_test.go`：12 并发错密突发严格在第 5 次触发 429 锁定（零 TOCTOU 绕过）、登录 IP 限流 Map 上限 16,384 守卫、`SessionTTL > 7d` 绝对上限联动生效。

### 5.2 全量验证结果汇总（2026-12-26）

| 验证门禁 | 执行命令 / 环境 | 结果与关键指标 |
| --- | --- | --- |
| **前端构建** | `frontend/`: `npm run build` (`tsc -b && vite build`) | **PASS**（0 TS 错误，11.61s） |
| **Docker Linux `-race` 全量单测** | `golang:1.27.5`: `go vet` + `go test -race -count=1`（17 包） | **17/17 PASS**（0 警告、0 数据竞争，耗时 4m50s） |
| **7 数据库兼容矩阵 E2E** | `.\scripts\run-db-matrix-e2e.ps1`（MySQL 5.6/5.7/8.0/8.4/9 + MariaDB 11.4 + PG 17） | **50/50 PASS**（耗时 7m24s，含 HA 租约、Binlog GTID/谱系、DBA SQL 全验） |
| **21 容器 10-DB GraphSync E2E & 压测** | `.\scripts\run-graph-docker-e2e.ps1` | **10/10 PASS**（测试 48.7s / 总计 2m11s；上下文 **35.4 MB / 1.9s**；6,400 投递收敛、8 边 Merkle v2 100% 一致、0 DLQ / 0 冲突） |
| **6 节点 TreeSync 集群 E2E** | `.\scripts\run-docker-e2e.ps1 -SkipFrontend` | **22/22 PASS**（测试 138.4s / 总计 2m53s；HA 切主 **1.069s**；`TestE2E17` mTLS/RBAC 与 `TestE2E19` 只读生产镜像全部 PASS） |
| **运维提示（未修改本地忽略文件）** | 审计发现本地 `.gitignore` 文件 `ferry.yaml`（硬编码本机前端路径、缺 `-trimpath`）与 `deploy/pilot/configs/*.yaml`（残留已废弃 `console_token`） | 按安全约定未擅改本机试点凭据，建议上线前手工清理 |
