# TreeSync 多级树形分布式数据库双向同步系统 — 测试计划与回归测试报告

> **文档编号**：TS-DOC-03  
> **版本**：v1.0.0（历史阶段测试快照）  
> **项目阶段**：阶段五 & 六 — 测试计划、集成验证与回归测试报告（QA & Regression Report）  
> **执行结论**：**PASS（21/21 自动化单元与进程内回归用例 100% 通过；14/14 真 Docker Desktop MySQL 8.4 + 真 SSH 跳板机 + 真非对称网络 E2E 用例 100% 通过；6/6 Web 控制台真实浏览器端到端场景 100% 通过）**  
> **现状说明**：本报告为 v1.0.0 历史基线快照；当前 `v1.4.5` 已扩充至 550+ Go 自动化测试用例、三套真容器 E2E 矩阵（含 GraphSync E2E 与 GTID 切换恢复验证），最新测试体系见 [`docs/04-operations-manual.md`](./04-operations-manual.md) 与 [`docs/28-round10-deep-audit-hardening.md`](./28-round10-deep-audit-hardening.md)。

---

## 1. 测试策略与覆盖维度

为确保系统在真实企业多级非对称网络与高并发多主写入下的**一致性、及时性、稳定可靠性与可扩展性**，测试分为三层金字塔体系：

1. **核心算法单元测试（Unit Tests）**：验证混合逻辑时钟（HLC）抗时钟漂移、N 级树形拓扑路径与防火墙策略矩阵、选择性表/列/行过滤与归属迁移路由、5 种冲突仲裁算法的确定性与可交换性、MySQL 8.0 触发器 DDL 语法与防注入安全校验。
2. **多节点分布式集成与混沌回归测试（E2E & Chaos Regression Suite）**：启动 6 个（及动态扩展至 7 个 L3）真实独立数据库与真实 HTTP/WS 节点服务，并内嵌真实 RFC 4254 `direct-tcpip` SSH 跳板机服务器，逐项验证双向同步、防循环、幂等重放、防火墙阻断、SSH 隧道、反向 WS 推流、分公司宕机集团直连容灾旁路、表结构演进 DLQ、Merkle 对账修复与 4 级动态扩展。
3. **前后端联调真实浏览器端到端验收（Browser UI E2E）**：启动 `treesync.exe demo` 真实集群并在 Chromium 浏览器内核中全流程点击验证所有 7 大管理控制台模块及交互闭环。

---

## 2. 自动化测试与回归测试结果矩阵

执行命令：`cd backend && go test -v -count=1 ./...`

### 2.1 核心模块单元测试（8/8 PASS）

| 编号 | 包路径 | 测试用例 | 验证要点 | 耗时 | 结果 |
| --- | --- | --- | --- | --- | --- |
| **UT-01** | `internal/hlc` | `TestClockMonotonicAndClockSkew` | 同毫秒递增、系统时钟回拨单调性、+10 分钟严重 NTP 漂移下的因果偏序及字典序编码 | 0.00s | **PASS** |
| **UT-02** | `internal/topology` | `TestTopologyPathsAndQueries` | 4 级物化路径（`/group-hq/branch-e/st-e1/sub-e1a/`）与祖先/后代查询 | 0.00s | **PASS** |
| **UT-03** | `internal/topology` | `TestAsymmetricNetworkPolicy` | 10 组非对称防火墙矩阵断言（含站->集团阻断、分公司->集团强制跳板机、集团->站直连） | 0.00s | **PASS** |
| **UT-04** | `internal/topology` | `TestFailoverBypassTargets` | 分公司离线时集团直连容灾旁路目标精确计算 | 0.00s | **PASS** |
| **UT-05** | `internal/topology` | `TestTopologyValidationRejectsCyclesAndMultiRoot` | 拓扑成环拒绝、多根节点拒绝 | 0.00s | **PASS** |
| **UT-06** | `internal/rules` | `TestSelectiveFilteringAndRouting` | 声明式行过滤、排除列保留主键/归属列、无环树转发定理、跨站归属迁移三集合拆分 | 0.00s | **PASS** |
| **UT-07** | `internal/conflict` | `TestAllConflictStrategiesDeterministicAndCommutative` | 全部 5 种冲突策略验证及 `FIELD_MERGE` 严格可交换性（Path A == Path B） | 0.00s | **PASS** |
| **UT-08** | `internal/storage` | `TestMySQLTriggerDDLAndSecurityGuards` | MySQL 8.0 `IF @treesync_applying IS NULL` 与 `JSON_OBJECT` 触发器生成、SQL 注入拦截、Schema 演进策略 | 0.00s | **PASS** |

### 2.2 分布式端到端与故障混沌回归测试（13/13 PASS）

| 回归编号 | 测试用例 | 覆盖需求与故障场景 | 结果 |
| --- | --- | --- | --- |
| **REG-01** | `TestREG01_ScopedBidirectionalAndSiblingIsolation` | 站->分公司->集团、集团->分公司->站、分公司->站与集团双向同步；严格验证兄弟分公司（West）与同级站（E2）零数据泄漏 | **PASS** |
| **REG-02** | `TestREG02_LoopPreventionAndIdempotency` | 连续 5 轮空转同步验证 Outbox 零增长（杜绝回环风暴）；相同事件批次重复投递 5 次 100% 幂等跳过 | **PASS** |
| **REG-03** | `TestREG03_SelectiveTableColumnRowFilterAndFilterExit` | 禁用表不同步、排除列不外泄、草稿行拦截，以及已同步行改为草稿触发 `REVOKE_DELETE` 自动从上级撤回 | **PASS** |
| **REG-04** | `TestREG04_CrossBranchOwnershipMigration` | 集团将工单从华东 `station-e1` 调拨至华西 `station-w1`：华西自动新增、集团更新、华东分公司与站 E1 自动撤回删除 | **PASS** |
| **REG-05** | `TestREG05_CascadeAndBroadcastTables` | `sys_dict` 全网 6 节点广播；`biz_pricing_policy` 华东策略向下级联至 E1/E2 并上报集团，零泄漏至华西 | **PASS** |
| **REG-06** | `TestREG06_FirewallGuardAndRealSSHBastionTunnel` | 强制校验站->集团直连拒访、分公司无跳板机直连集团拒访；拉起**真实 Go SSH 跳板机服务器**，验证分公司经真实 SSH 端口转发隧道完成向集团数据同步 | **PASS** |
| **REG-07** | `TestREG07_ReverseWebSocketDuplexTunnel` | 集团反向拨号华西分公司建立全双工 WebSocket；在不触发轮询的情况下，分公司本地变更毫秒级实时推流至集团 | **PASS** |
| **REG-08** | `TestREG08_BranchOutageDirectFailoverAndRecovery` | 模拟华东分公司宕机离线 -> 集团自动直连站 E1 完成双向紧急同步 -> 分公司恢复上线后自动幂等补齐且 Merkle 对账 100% 一致 | **PASS** |
| **REG-09** | `TestREG09_ConflictPoliciesEndToEnd` | 断网并发写入实测 `FIELD_MERGE`、`HIGHER_LEVEL_WINS`、`LOWER_LEVEL_WINS`、`MANUAL_REVIEW`，并验证单点人工仲裁后全网收敛且自动关闭各节点重复 `PENDING` 冲突单 | **PASS** |
| **REG-10** | `TestREG10_SchemaEvolutionAndDLQRetry` | 仅在站 E1 新增 `firmware_ver` 列：验证 `IGNORE_EXTRA_COLS` 平滑向前兼容；切换 `SEND_TO_DLQ` 后精准隔离入死信队列，目标补跑 DDL 后 `RetryDLQ` 一键恢复成功 | **PASS** |
| **REG-11** | `TestREG11_MerkleConsistencyAuditAndAutoRepair` | 绕过 CDC 静默篡改字段 + 注入脏行 -> 16 分桶 Merkle 精准检出 1 条偏差与 1 条多余行 -> 一键修复后复查 `Consistent == true` | **PASS** |
| **REG-12** | `TestREG12_FourLevelDynamicHierarchyExtension` | 运行时动态挂载 L3 四级子节点 `sub-station-e1a` -> 自动拉取全量快照 -> 完成 4 跳双向同步（`L3 <-> L2 <-> L1 <-> L0`）且严格隔离兄弟分支 | **PASS** |
| **REG-13** | `TestREG13_ControlPlaneAPIAndHMACSecurity` | 验证 `/healthz`、Prometheus `/metrics`、控制面 REST API 写读同步、以及未携带合法 HMAC-SHA256 签名的数据面请求被 401 拦截 | **PASS** |

---

## 3. Web 控制台真实浏览器端到端验收记录

- **测试环境**：`treesync.exe demo --port 18090` + React 19 / TypeScript / Vite 生产构建产物（`frontend/dist`，gzip 88KB）
- **控制台报错数**：`0` Console Errors
- **验收流程汇总**：
  1. **拓扑大屏与容灾旁路**：初始 6/6 节点在线、SVG 层级图与 6×6 非对称网络矩阵完整渲染；点击 `branch-east` 模拟离线后，告警横幅与集团->站级橙色虚线旁路立即激活（在线 5/6）；恢复上线后自动回切 6/6 并清除告警。
  2. **选择性同步规则**：6 张表规则及作用域/过滤/冲突徽章清晰展示。
  3. **多节点演练台与冲突仲裁**：验证 `WO-E1-1001` 仅存在于东区链路而华西严格隔离；一键演练高敏财务冲突进入人工仲裁队列并展示字段级黄色 Diff 高亮；点击裁决后顺利收敛。
  4. **一致性对账修复**：一键注入静默篡改后，16 分桶对账精准标红 Bucket `#5` 并列出具体偏差行；点击一键修复后全部 16 桶转绿并确认 100% 一致。
  5. **4 级动态扩展**：页面提交表单动态挂载 `L3 sub-station-e1a`，拓扑大屏自动扩展为 4 层 7/7 节点并渲染 L3 连线与 7×7 网络矩阵。
  6. **事件链路与死信队列**：完整展示事件 `Origin -> Hops` 链路、HLC 时钟及空死信状态。

---

## 4. 真 Docker Desktop（MySQL 8.4 + SSH 跳板机 + 真子网隔离）全场景 E2E 测试报告

通过一键脚本 `.\scripts\run-docker-e2e.ps1` 在 Docker Desktop 拉起 **6 台独立 `mysql:8.4` 容器（外加 L3 独立库 `treesync_sub_e1a`）+ 6 个（动态扩展至 7 个）TreeSync Linux 容器 + 1 台 RFC 4254 SSH 跳板机容器 + 3 个隔离 Linux Docker 子网**，集团数据面仅绑定内网网卡 `172.29.0.10:18080`，在操作系统内核 TCP/IP 层真实强制执行非对称防火墙。

执行命令：`.\scripts\run-docker-e2e.ps1`（端到端总耗时 ~52 秒，含 14 项全场景校验与自动清理）

| 编号 | 测试用例（`backend/e2e/docker_e2e_test.go`） | 真容器 / 真 MySQL 8.4 实测内容 | 耗时 | 结果 |
| --- | --- | --- | --- | --- |
| **E2E-01** | `TestE2E01_RealLinuxAsymmetricFirewallProof` | 容器内实测 `station-e1`/`branch-east`/`branch-west` 直连集团 `172.29.0.10:18080` 及跨分支直连全部被 Linux 内核阻断；集团直连各分支与跳板机连通 | 9.30s | **PASS** |
| **E2E-02** | `TestE2E02_ControlPlaneFederationAndMetrics` | 集团控制台联邦健康探测返回 `6/6` 真 MySQL 容器在线及 Prometheus `/metrics` | 0.02s | **PASS** |
| **E2E-03** | `TestE2E03_RealMySQL_BidirectionalSyncViaSSHBastionAndReverseWS` | 真 MySQL 8.4 `INSERT/UPDATE/DELETE` 经**真 SSH 跳板机**（华东）与**真反向 WS 隧道**（华西）双向同步及严格兄弟隔离 | 3.02s | **PASS** |
| **E2E-04** | `TestE2E04_RealMySQL_LoopPreventionAndZeroEcho` | 真 MySQL 8.4 `@treesync_applying = 1` 防环验证：6 轮空闲周期全部 6 台 MySQL `_sync_outbox` 零增长 | 5.10s | **PASS** |
| **E2E-05** | `TestE2E05_RealMySQL_SelectiveSyncAndFilterExit` | 禁用表、排除列、草稿过滤及已同步行转为草稿触发 `REVOKE_DELETE` 自动从上级 MySQL 删除 | 0.76s | **PASS** |
| **E2E-06** | `TestE2E06_RealMySQL_CrossBranchOwnershipMigration` | 集团 MySQL 修改 `station_id` 从华东调拨至华西：华西自动 `UPSERT`，华东自动 `DELETE` | 1.45s | **PASS** |
| **E2E-07** | `TestE2E07_RealMySQL_BroadcastAndCascadingPolicy` | `sys_dict` 广播至全部 6 台 MySQL；华东价格策略级联至东区子站并上报集团、零泄漏至华西 | 1.11s | **PASS** |
| **E2E-08** | `TestE2E08_RealDockerCrash_AutoFailoverBypassAndRecovery` | 真实执行 `docker stop ts-e2e-branch-east` -> 集团自动探测宕机启用直连站级旁路完成双向同步 -> `docker start` 后分公司自动补齐 | 5.73s | **PASS** |
| **E2E-09** | `TestE2E09_RealMySQL_ConflictStrategiesAndRemoteArbitration` | 真实 `docker stop ts-e2e-station-e1` 制造断网并发写入 -> 实测 `FIELD_MERGE`、`HIGHER_LEVEL_WINS`、`LOWER_LEVEL_WINS`、`MANUAL_REVIEW` 远程单点裁决全网收敛与重复单自动关单 | 5.20s | **PASS** |
| **E2E-10** | `TestE2E10_RealMySQL_SchemaEvolutionAndDLQRetry` | 真 MySQL 8.4 `ALTER TABLE ADD COLUMN`：`IGNORE_EXTRA_COLS` 兼容 -> 切 `SEND_TO_DLQ` 入死信 -> 目标补 DDL 后远程 API 重试成功 | 8.60s | **PASS** |
| **E2E-11** | `TestE2E11_RealMySQL_MerkleAuditAndOneClickRepair` | 绕过 MySQL 触发器静默篡改与注入脏行 -> 16 分桶 Merkle 检出并一键修复恢复 100% 一致 | 0.04s | **PASS** |
| **E2E-12** | `TestE2E12_RealMySQL_HotSwitchTransportModeWithoutBastion` | 在线将华东分公司从 `ssh_bastion` 热切为 `parent_pull_push`，执行 `docker stop ts-e2e-ssh-bastion` 验证彻底摆脱跳板机仍稳定同步 | 3.77s | **PASS** |
| **E2E-13** | `TestE2E13_RealMySQL_DynamicFourthLevelNodeContainer` | 动态拉起 L3 容器与独立 MySQL 库 `treesync_sub_e1a`，验证上级主动下推快照（穿透防火墙）及 4 跳双向同步 | 6.80s | **PASS** |
| **E2E-14** | `TestE2E14_RealMySQL_FinalGlobalMerkleConsistencySweep` | 对 5 个下游 MySQL 8.4 节点 × 3 张核心表（共 15 组）执行全网终态 Merkle 校验，100% 一致 | 0.04s | **PASS** |

---

## 5. 验收缺陷闭环与优化记录

| 编号 | 验收阶段发现的问题 | 修复措施 | 回归验证 |
| --- | --- | --- | --- |
| **BUG-01** | `ReconcilePage` 分桶卡片未按单桶差异独立标红 | 后端 `model.AuditBucket` 新增 `Divergent` 字段并由对账引擎精准标记，前端据此区分红/绿桶 | 已通过浏览器 E2E 复验（Bucket `#5` 独立标红） |
| **BUG-02** | 真非对称 Docker 网络下，L3 子站向集团主动拉取快照被防火墙正确拦截 | 新增上级主动下推快照端点 `/api/v1/sync/snapshot/apply` 及 `PushSnapshotToTarget`，跨级快照改由集团单向推送下发 | 已通过 `TestE2E13` 真容器复验（PASS） |
| **ENH-01** | `MANUAL_REVIEW` 冲突在链路多节点各自挂起后，管理员在一处裁决后其余节点需逐个关闭 | 后端 `engine.applySingleEvent` 收到 `REPAIR_UPSERT` 权威修复事件时自动闭环同 `(table, pk)` 的本地 `PENDING` 冲突单 | 已通过 `TestREG09` 与 `TestE2E09` 双重验证（PASS） |
| **ENH-02** | 多容器独立部署下，需要免人工干预的真实宕机探测与远端联邦控制面 | `NodeAgent` 新增连续探测失败自动触发容灾旁路；新增远端冲突/死信/事件/快照联邦 API | 已通过 `TestE2E02/08/09/10/13` 全面验证（PASS） |
| **UI-01** | 分公司离线时 SVG 容灾旁路弧线标签轻微接触兄弟分公司卡片 | 调整 `TopologyGraph.tsx` 贝塞尔曲线向外侧偏移 `±125px` 彻底避让兄弟卡片 | 前端已重新通过 `tsc -b && vite build` |
