# TreeSync — 轻量级多级树形分布式数据库双向同步引擎

[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](./LICENSE)
[![Go](https://img.shields.io/badge/Go-1.25%2B-00ADD8.svg)](https://go.dev/)
[![React](https://img.shields.io/badge/React-19%20%2B%20TypeScript-61DAFB.svg)](https://react.dev/)
[![MySQL](https://img.shields.io/badge/MySQL-5.6%20~%209.x%20%7C%20MariaDB-4479A1.svg)](https://www.mysql.com/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-10%20~%2017%2B-336791.svg)](https://www.postgresql.org/)

**TreeSync** 是一款面向开源社区设计的**轻量级、无外部中间件、插件化、支持非对称网络隔离**的 N 级树形数据库双向同步系统与可视化管理平台，专为 **“集团级 → 分公司级 → 站级 →（未来任意 N 级子集）”** 多级独立部署 **MySQL（5.6 ~ 9.x）/ MariaDB（10.2+）/ PostgreSQL（10+）** 架构打造，支持同构及 **MySQL ↔ PostgreSQL 异构双向同步**。

---

## 核心特性一览

- **通用 N 级树形数据作用域（零硬编码层级）**
  - 基于物化路径（Materialized Path），天然支持 3 级、4 级及任意深度动态扩展；
  - **集团库**汇聚全量、**分公司库**精准隔离并仅持有本子树（本分公司 + 下属全部站级）、**站级库**仅持有本站数据与全局广播字典；
  - 任意层级（集团 / 分公司 / 站级）写入均自动双向汇聚与分发，支持**跨分支归属调拨迁移**（自动对新归属子树 `UPSERT`、对旧归属子树 `REVOKE_DELETE`）。
- **非对称防火墙原生穿透 + 跳板机 + 容灾旁路**
  - 解耦“**网络连接方向**”与“**数据流动方向**”：针对“集团可直连分公司与站级、分公司与站级互通、站级不可访问集团、分公司访问集团需跳板机”的复杂网络，提供 4 种可插拔传输通道：
    1. `parent_pull_push`：上级主动拉推（穿透单向防火墙，免开集团入站端口、免跳板机依赖）
    2. `reverse_ws_tunnel`：上级反向发起全双工 WebSocket 隧道（亚秒级双向实时推流）
    3. `direct_push_pull`：上下级直连推拉（适用于分公司 ↔ 站级）
    4. `ssh_bastion`：内置纯 Go 原生 SSH 跳板机端口转发隧道（`golang.org/x/crypto/ssh`）
  - **自动容灾旁路**：分公司宕机失联时，集团自动直连其下属站级接管同步，分公司恢复后无缝幂等补齐。
- **精细化选择性同步与高变动适配**
  - 按**表**（启停白名单）、按**列**（包含/排除列）、按**行**（安全声明式过滤条件，支持退出过滤自动撤回）、按**方向**（双向/仅上报/仅下发）实时热配置；
  - **表结构演进容错**：支持 `IGNORE_EXTRA_COLS`（节点灰度加列平滑兼容）与 `SEND_TO_DLQ`（严格隔离至死信队列并在 DDL 完成后一键重试）。
- **全局一致性、三重防环与 5 种确定性冲突仲裁**
  - 混合逻辑时钟（**HLC**）彻底免疫基层站点 NTP 时钟漂移；
  - 三重防循环（事务会话标记 + `_sync_applied_events` 同事务幂等表 + 树路由来源抑制）；
  - 按表独立配置 5 种确定性策略：`HLC_LWW`、`HIGHER_LEVEL_WINS`、`LOWER_LEVEL_WINS`、`FIELD_MERGE`（列级无损 CRDT 合并）、`MANUAL_REVIEW`（可视化 Diff 人工仲裁，单点裁决全网自动收敛）。
- **全量快照、16 分桶 Merkle 对账与一键修复**
  - 支持新节点接入分批游标全量初始化、16 分桶 SHA-256 校验和对账与漂移一键自动修复。
- **极致轻量与零外部依赖**
  - 单一可执行文件（无 CGO 依赖、无需 Kafka/ZooKeeper/Redis），常驻内存 < 30MB；支持 **MySQL 5.6 ~ 9.x / MariaDB 10.2+ / PostgreSQL 10+（生产，含原生 MySQL ROW Binlog 流采集与触发器 CDC）** 与 **纯 Go SQLite**（零配置沙箱演练）。

---

## 10 秒快速体验（内置 6 节点实时演示集群 + 独立 Web 控制台）

无需提前安装 6 套 MySQL，两条命令即可在本地拉起 **集团 + 2 个分公司 + 3 个站级（6 个独立数据库 + 6 个真实 HTTP/WS 节点 + 严格防火墙校验）**：

```bash
# 1. 编译并启动 6 节点纯 API 后端沙箱（控制面 API :8080）
cd backend
go build -o treesync ./cmd/treesync
./treesync demo --port 8080

# 2. 另开终端启动独立前端控制台（访问 http://127.0.0.1:5173）
cd ../frontend && npm install && npm run dev
```

打开浏览器访问 **http://127.0.0.1:5173**，即可在页面直接体验：
1. **拓扑与监控大屏**：点击“华东分公司”模拟断网，观察集团自动激活橙色直连站级容灾旁路；
2. **多节点实时演练台**：在任意节点增删改数据观察跨级隔离同步，一键演练并发字段无损合并与高敏财务人工仲裁；
3. **一致性对账修复**：一键注入静默篡改，体验 16 分桶 Merkle 精准检出红桶与一键自动修复；
4. **节点与网络配置**：在线动态挂载 L3 四级子节点，秒级扩展树形层级并自动拉取快照！

---

## 生产环境部署（MySQL / MariaDB / PostgreSQL 集群）

### 方式一：Docker Compose 一键拉起 3 级独立 MySQL 集群
```bash
cd deploy
docker compose -f docker-compose.mysql-cluster.yml up -d --build
```

### 方式二：单二进制服务化部署（前后端完全分离）
参考 `deploy/config/group-hq.yaml`、`branch-east.yaml`、`station-e1.yaml`：
```bash
./treesync serve --config /etc/treesync/group-hq.yaml
# 前端构建产物 frontend/dist 由 Nginx / 静态托管独立部署，反代 /api、/metrics、/healthz、/readyz
```

---

## 运行自动化测试与发布候选验证

```powershell
# 0. 发布候选验证（Linux 竞态检测、锁定依赖构建前端、候选生产镜像集群回归、七库矩阵和 Binlog 清理专项）
.\scripts\run-release-gate-e2e.ps1

# 1. 快速进程内单元测试与分布式集成回归
cd backend; go test -count=1 ./...

# 2. 真实七库矩阵与 Binlog 清理专项
.\scripts\run-db-matrix-e2e.ps1

# 3. 真实六节点集群。可用 -CandidateImage 测指定生产镜像
.\scripts\run-docker-e2e.ps1 -SkipFrontend
```

报告默认保存在 `backend/bin/release-gate-*/release-gate.json`。必跑阶段全部通过返回 0，失败返回 1，使用跳过开关只完成部分验证时返回 2。生产发布按实际部署方式继续验证候选产物，见[运维手册](docs/04-operations-manual.md#5-常用验证与发布门禁命令)。

---

## 标准软件工程文档目录

| 文档 | 说明 |
| --- | --- |
| [docs/website/index.html](./docs/website/index.html) | **精炼版交互式网页使用文档**（双击浏览器打开，或访问 `/docs/index.html`，含交互式 `node.yaml` 生成器与高频排错） |
| [docs/website/onboarding.html](./docs/website/onboarding.html) | **交互式节点上线指南**（双击打开或访问 `/docs/onboarding.html`，覆盖集团/分公司/站级精炼 4 步上线，一键生成下载定制 `.sql` 与 `node.yaml`） |
| [docs/website/implementation.html](./docs/website/implementation.html) | **交互式网页版实现原理与技术细节文档**（双击打开或从使用文档顶栏一键切换至 `/docs/implementation.html`，含架构图、流水线图与技术栈全解） |
| [docs/04-operations-manual.md](./docs/04-operations-manual.md) | **精炼版快速使用与生产运维手册**（Markdown 速查版，含整库同步、边车 GC 与主备高可用） |
| [docs/08-branch-node-onboarding-sop.md](./docs/08-branch-node-onboarding-sop.md) | **新分公司节点手动上线操作手册（SOP）**（分步建库授权、极简配置、热挂载、存量安全对齐与验收排错） |
| [docs/07-implementation-guide.md](./docs/07-implementation-guide.md) | **项目实现原理与技术细节文档（Markdown 活文档）**（随变更同步更新） |
| [docs/15-staged-production-hardening.md](./docs/15-staged-production-hardening.md) | 分阶段生产整改、复现证据、候选门禁结果和恢复验收标准 |
| [docs/01-requirements-analysis.md](./docs/01-requirements-analysis.md) | 阶段一：立项与需求分析说明书（业务模型、约束矩阵、FR/NFR、风险与 WBS） |
| [docs/02-architecture-design.md](./docs/02-architecture-design.md) | 阶段二：系统架构与详细设计报告（非对称穿透、树路由定理、HLC、冲突算法、库表与 API 规范） |
| [docs/03-test-plan-and-report.md](./docs/03-test-plan-and-report.md) | 阶段五/六：基础测试计划与浏览器端到端验收记录 |
| [docs/05-production-hardening-design.md](./docs/05-production-hardening-design.md) | 五星级生产加固架构设计与 23 项 `RuntimeTuning` 调优方案 |
| [docs/06-reliability-evaluation-and-test-report.md](./docs/06-reliability-evaluation-and-test-report.md) | 五星级可靠性深度评估与 101/101 全量真机容器测试验收报告 |

---

## License

Apache License 2.0 — 欢迎 Fork、二次开发、扩展自定义插件（DBAdapter / CapturePlugin / TransportPlugin / ConflictResolver）并向社区贡献 PR。
