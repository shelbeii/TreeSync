# TreeSync / GraphSync — 轻量级多级树形与自由多子图分布式数据库同步引擎

[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](./LICENSE)
[![Version](https://img.shields.io/badge/Version-v1.4.5-6366f1.svg)](./CHANGELOG.md)
[![Go](https://img.shields.io/badge/Go-1.27.5-00ADD8.svg)](https://go.dev/)
[![React](https://img.shields.io/badge/React-19.1%20%2B%20TypeScript%205.8-61DAFB.svg)](https://react.dev/)
[![MySQL](https://img.shields.io/badge/MySQL-5.6%20~%209.x%20%7C%20MariaDB-4479A1.svg)](https://www.mysql.com/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-10%20~%2017%2B-336791.svg)](https://www.postgresql.org/)

[快速体验](#10-秒快速体验内置-9-节点--3-子图-graphsync-沙箱--独立-web-控制台) · [架构全景](#架构全景双模拓扑与非对称穿透) · [数据库支持矩阵](#数据库与采集模式支持矩阵) · [生产部署](#生产环境部署mysql--mariadb--postgresql) · [测试门禁](#运行自动化测试与发布门禁验证) · [文档目录](#标准软件工程文档目录) · [贡献指南](./CONTRIBUTING.md) · [安全策略](./SECURITY.md)

**TreeSync / GraphSync** 是一款面向生产环境与开源社区设计的**轻量级、无外部中间件、插件化、支持非对称网络隔离**的分布式数据库同步引擎与可视化管理平台，**原生双模支持**：

- **经典 N 级树形模式（`mode: "tree"`）**：专为 **“集团级 → 分公司级 → 站级 → 任意 N 级子集”** 多级隔离架构打造，基于物化路径自动按归属路由、汇聚与分发；
- **自由多子图编排模式（`mode: "graph"`，GraphSync）**：支持在单画布上并行编排任意无中心双活（Active-Active）、一源多发异构脱敏（Fan-Out）、多源防冲突汇聚数仓（Fan-In）、多跳链式分发及独立子图，基于 **Tarjan SCC 编译期防环校验 + 运行期四重零风暴防环**保障收敛；
- **多数据库同构与异构互通**：生产支持 **MySQL（5.6 ~ 9.x）/ MariaDB（10.2+）/ PostgreSQL（10 ~ 17+）** 同构及 **MySQL ↔ PostgreSQL 异构双向同步与安全增量 DDL 翻译**，内置纯 Go SQLite 零配置沙箱。

---

## 核心特性一览

- **双模拓扑架构（TreeSync N 级树 + GraphSync 自由多子图）**
  - **Tree 模式**：基于物化路径支持任意深度动态扩展，支持 `BROADCAST` 与 `SUBTREE_ROUTED`（`AUTO_ORIGIN` / `COLUMN` / `LOOKUP` 三种归属识别模式），跨分支归属迁移自动对新子树 `UPSERT`、对旧子树 `REVOKE_DELETE`；
  - **Graph 模式**：任意节点间可建立单向/双向并行 `SyncEdge`，独立配置**数据流向 vs 网络拨号方向**（`source_to_target` / `target_to_source` / `mutual`）、4 种调度模式（`realtime_ws` / `interval_poll` / `cron_batch` / `manual_once`）、多跳中继策略（`local_only` / `relay_all` / `relay_from_edges`）、规则模板复用与单边覆写、表名/主键/列名映射、6 种内置数据转换（`MASK_PHONE` / `MASK_IDCARD` / `MASK_EMAIL` / `SHA256` / `CONST_VALUE` / `SOURCE_NODE_TAG`）；支持经典树形一键无损升级至 GraphSync。
- **非对称防火墙原生穿透 + 跳板机 + 自动容灾旁路**
  - 4 种可插拔传输通道：`parent_pull_push`（上级主动拉推穿透单向防火墙）、`reverse_ws_tunnel`（反向全双工 WebSocket 亚秒级微批推流）、`direct_push_pull`（直连推拉）、`ssh_bastion`（纯 Go 原生 SSH 跳板机端口转发 + 主机密钥校验 + 内置 `treesync bastion` 服务）；
  - Tree 模式下中间节点失联时自动激活上级直连站级容灾旁路；Graph 模式下支持边级 `ZonePolicy` 跨区策略与备援边定义。
- **整库通配符同步、安全异构 DDL 与三模态 CDC**
  - 支持 `*` / `biz_*` 通配符整库同步、`exclude_tables` 排除清单、FK 拓扑序全量在线快照初始化（`bootstrap-db` / 边级 `bootstrap`）、跨库安全增量 DDL（`CREATE TABLE` / `ADD COLUMN` / 无损扩宽）与表结构演进策略（`IGNORE_EXTRA_COLS` / `SEND_TO_DLQ`）；
  - 支持 `trigger_outbox`（默认事务触发器，含独立 `meta_db` / PG `treesync_meta` 业务库零污染隔离）、`mysql_binlog`（MySQL 5.6~9.x / MariaDB 原生 ROW Binlog 零触发器流采集 + GTID 换源交接 `binlog-handoff`）与 `watermark_poll`（零 DDL 水位轮询）。
- **全局一致性、8 种确定性冲突仲裁与边级 Merkle v2 对账**
  - 混合逻辑时钟（**HLC**，32 槽位条带化提交水位）免疫站点 NTP 漂移与恶意未来时钟投毒；
  - 8 种确定性冲突策略：树/图全序收敛策略 `HLC_LWW`、`HIGHER_LEVEL_WINS`、`LOWER_LEVEL_WINS`、`FIELD_MERGE`（列级无损 CRDT）、`MANUAL_REVIEW`（可视化 Diff 人工仲裁）、`NODE_PRIORITY_WINS`（图模式权重仲裁），以及图模式单向边专用 `SOURCE_WINS`、`TARGET_WINS`；
  - 16 分桶 SHA-256 **Merkle v2** 一致性对账（支持大表流式分页详情报告、断点续跑修复清单、Graph 脱敏/改名/多源 Fan-In 边零误报对账与 2 阶段 FK 安全修复）。
- **生产高可用、安全隔离与有界边车治理**
  - **13 张 `_sync_*` 边车表**全量有界治理（5 表分块限速 GC + 磁盘剩余空间与 SQLite 配额保护 + 35 项 `RuntimeTuning` 动态调优 + 自动版本迁移 `_sync_schema_migrations`）；
  - **安全与高可用**：控制面账号密码登录与三角色 RBAC（`admin` / `operator` / `viewer`）、bcrypt 哈希与登录防爆破限流、数据面 HMAC-SHA256 双密钥滚动轮换 + 管理写防重放、TLS/mTLS 双向证书（数据面与控制面分离策略 `tls.console_client_auth`）、8 分片并发批事务落库、数据库原子 CAS 主备选主租约（`enable_leader_lease`）。
- **极致轻量与现代双模可视化控制台**
  - 后端单二进制零外部中间件依赖（Go 1.27.5，无 CGO）；前端 React 19.1 + TypeScript 5.8 + Vite 6.3 + React Flow（`@xyflow/react` 13.1 + `elkjs`）深色液态玻璃 / 浅色白板双主题控制台，前后端完全分离。

---

## 架构全景（双模拓扑与非对称穿透）

```mermaid
flowchart LR
  subgraph Control["可视化控制面 (:27320 · RBAC + Studio)"]
    UI["React 19 + React Flow 双主题画布"]
    API["18 个 Graph API + Tree 运维 API + Prometheus"]
  end

  subgraph Tree["模式一：TreeSync N 级树形 (mode: tree)"]
    HQ["L0 集团级<br/>MySQL / PG"]
    BR["L1 分公司级<br/>反向 WS / 拉推 / 跳板机"]
    ST["L2~LN 站级与子站<br/>自动容灾旁路"]
    HQ <-->|"子树路由 / 广播"| BR
    BR <-->|"子树路由 / 广播"| ST
    HQ -.->|"中间层失联自动旁路"| ST
  end

  subgraph Graph["模式二：GraphSync 自由多子图 (mode: graph)"]
    AA1["主活 A"] <-->|"双向 HLC / FIELD_MERGE"| AA2["主活 B"]
    SRC1["业务源 1"] -->|"脱敏 + SOURCE_NODE_TAG"| DW["汇聚数仓 PG"]
    SRC2["业务源 2"] -->|"表改名 + Cron 归档"| DW
  end

  UI --> API
  API -->|"热发布 / 边级 Merkle v2 对账"| Tree
  API -->|"Tarjan 防环校验 + 原子发布"| Graph
```

---

## 数据库与采集模式支持矩阵

| 数据库引擎 | 适用场景 | `trigger_outbox`（默认） | `mysql_binlog`（零触发器） | `watermark_poll`（零 DDL） | 安全异构 DDL | 13 表边车 + HA 租约 |
| --- | --- | :---: | :---: | :---: | :---: | :---: |
| **MySQL 5.6 ~ 9.x** | 生产主力（含 5.6 767B 索引自动限缩与 8.4 GTID 换源） | ✅ | ✅ | ✅ | ✅ | ✅ |
| **MariaDB 10.2 ~ 11.x** | 生产主力（独立 `mariadb` 驱动与方言适配） | ✅ | ✅ | ✅ | ✅ | ✅ |
| **PostgreSQL 10 ~ 17+** | 生产主力（独立 `treesync_meta` Schema 隔离与 MySQL 异构互通） | ✅ | — | ✅ | ✅ | ✅ |
| **SQLite 3.x（纯 Go）** | 零配置沙箱、轻量边缘节点与集成测试 | ✅ | — | ✅ | ✅ | ✅ |

---

## 10 秒快速体验（内置 9 节点 / 3 子图 GraphSync 沙箱 + 独立 Web 控制台）

无需提前安装任何数据库，拉取代码后两条命令即可在本地启动内置沙箱（默认 `--mode graph` 启动 **9 节点 / 3 独立业务子图** GraphSync 沙箱；传入 `--mode tree` 可启动经典 **6 节点三级树形**沙箱；传入 `--data-dir ./sandbox-data` 可持久化重启）：

```bash
# 0. 克隆仓库
git clone https://github.com/shelbeii/TreeSync.git && cd TreeSync

# 1. 编译并启动后端纯 API 沙箱（控制面 API :8080，默认 --mode graph）
cd backend
go build -o treesync ./cmd/treesync
./treesync demo --port 8080
# 如需体验经典 6 节点树形模式：./treesync demo --mode tree --port 8080

# 2. 另开终端启动独立前端控制台（访问 http://127.0.0.1:5173）
cd ../frontend && npm install && npm run dev
```

打开浏览器访问 **http://127.0.0.1:5173**，使用默认初始管理员账号 **`admin` / `Admin@123`** 登录（首次登录强制修改为 ≥8 字符新密码），即可体验：
1. **GraphSync 编排画布（默认 `--mode graph`）**：单画布并行运行「三级组织树」「北京 ⇄ 深圳双活主主」「多源脱敏反拨汇聚数仓 → 夜间 Cron 归档」，支持拖拽连线、实时 Tarjan 静态校验、预览与原子发布；
2. **经典树形容灾演练（`--mode tree`）**：点击“华东分公司”模拟断网观察集团直连站级容灾旁路，支持在线挂载 L3 四级子节点或一键升级为自由多子图模式；
3. **多节点数据台 / 冲突仲裁 / 边级与整库 Merkle 对账**：跨节点增删改实时同步、`FIELD_MERGE` 无损合并、`MANUAL_REVIEW` 可视化仲裁、16 分桶 Merkle 漂移检出与一键修复。

---

## 生产环境部署（MySQL / MariaDB / PostgreSQL）

### 方式一：Docker Compose 快速拉起 3 级独立 MySQL 8.0 集群

> 必须显式提供 `TREESYNC_CLUSTER_SECRET`（集群 HMAC 共享密钥）。容器 `:8080` 为**纯控制面 REST API**（`mode: "api-only"`），Web 控制台需独立部署 `frontend/dist` 或本地运行 `npm run dev` 并将 `/api`、`/metrics`、`/healthz`、`/readyz` 反代至 `:8080`。

```bash
# Linux / macOS
cd deploy && TREESYNC_CLUSTER_SECRET=change-me-in-prod docker compose -f docker-compose.mysql-cluster.yml up -d --build
```

```powershell
# Windows PowerShell
Set-Location deploy; $env:TREESYNC_CLUSTER_SECRET = "change-me-in-prod"; docker compose -f docker-compose.mysql-cluster.yml up -d --build
```

### 方式二：单二进制生产服务化部署（前后端完全分离）

参考 `deploy/config/group-hq.yaml`、`branch-east.yaml`、`station-e1.yaml`（GraphSync 多子图配置模板见 `deploy/e2e/configs/graph/node.yaml`）：

```bash
# 1. DBA 建库建表与最小授权（或导出对应方言 SQL 脚本，支持 mysql / mysql56 / mariadb / postgres）
./treesync init-db --driver mysql --meta-db treesync_meta --print-sql > init-sidecar.sql
./treesync init-db --config /etc/treesync/node.yaml                 # 直接初始化 13 张边车表（可加 --with-triggers）

# 2. 启动前静态配置预检（校验严格字段、环境变量、TLS、拓扑/图规则并输出发布提醒）
./treesync serve --check-config --config /etc/treesync/node.yaml

# 3. 启动生产同步代理（可另起 ./treesync bastion 启动内置跳板机，或 ./treesync binlog-handoff 执行 MySQL 8.4 换源交接）
./treesync serve --config /etc/treesync/node.yaml

# 4. 查看当前版本号
./treesync version
```

> Web 前端构建产物 `frontend/dist` 由 Nginx / 静态托管独立部署，通过 `config.js` 配置接口地址，并将 `/api`、`/metrics`、`/healthz`、`/readyz` 反代至控制面端口（生产标准默认数据面 `:27310`、控制面 `:27320`）。

---

## 运行自动化测试与发布门禁验证

```powershell
# 0. 全量 6 阶段发布候选门禁（Linux -race 竞态检测、前端锁定依赖构建、候选镜像 6 节点树形/HA 集群回归、
#    21 容器 10 异构库 GraphSync 压测、govulncheck 漏洞扫描、7 数据库矩阵与 Binlog 清理专项）
.\scripts\run-release-gate-e2e.ps1

# 1. 快速进程内单元测试与分布式集成回归（建议在 Go 1.27.5 环境执行）
cd backend; go test -count=1 ./cmd/... ./internal/...

# 2. 真实 7 数据库矩阵（MySQL 5.6/5.7/8.0/8.4/9 + MariaDB 11.4 + PG 17）与 Binlog 清理专项
.\scripts\run-db-matrix-e2e.ps1

# 3. 真实 21 容器 10 异构库 GraphSync 端到端与高并发压测
.\scripts\run-graph-docker-e2e.ps1

# 4. 真实 16 容器 4 级树形 + HA 主备 + SSH 跳板机集群回归（可用 -CandidateImage 测指定镜像）
.\scripts\run-docker-e2e.ps1 -SkipFrontend

# 5. MySQL 8.4 GTID 离线换源交接（binlog-handoff）专项探针
.\scripts\run-gtid-recovery-probe.ps1
```

门禁报告默认保存在 `backend/bin/release-gate-*/release-gate.json`。6 个必跑阶段全部通过返回 `0`，失败返回 `1`，使用跳过开关仅完成部分验证时返回 `2`。详见 [运维手册](docs/04-operations-manual.md#5-常用验证与发布门禁命令)。

---

## 标准软件工程文档目录

### 一、现行活文档与交互式文档站点（随代码同步维护）

| 文档 | 说明 |
| --- | --- |
| [docs/website/index.html](./docs/website/index.html) | **交互式网页版使用与运维文档**（克隆后本地浏览器打开，或经已部署控制台 `/docs/index.html` 访问，含交互式 `node.yaml` 生成器） |
| [docs/website/onboarding.html](./docs/website/onboarding.html) | **交互式节点上线指南**（本地打开或访问 `/docs/onboarding.html`，覆盖集团/分公司/站级与 GraphSync 节点上线，一键生成 `.sql` 与 `node.yaml`） |
| [docs/website/implementation.html](./docs/website/implementation.html) | **交互式网页版实现原理与技术细节文档**（本地打开或访问 `/docs/implementation.html`，含架构图、流水线图、GraphSync 原理与技术栈全解） |
| [docs/04-operations-manual.md](./docs/04-operations-manual.md) | **快速使用与生产运维手册（Markdown 活文档）**（CLI、Tree/Graph YAML、35 项 `RuntimeTuning`、全部 API、双平面指标、安全加固与发布门禁） |
| [docs/08-branch-node-onboarding-sop.md](./docs/08-branch-node-onboarding-sop.md) | **生产节点上线操作手册 SOP（Markdown 活文档）**（分步建库授权、Tree/Graph 配置、热挂载、存量安全对齐与验收排错） |
| [docs/07-implementation-guide.md](./docs/07-implementation-guide.md) | **项目实现原理与技术细节文档（Markdown 活文档）**（技术栈、模块索引、核心实现原理与演进同步日志） |
| [docs/18-graph-topology-architecture-design.md](./docs/18-graph-topology-architecture-design.md) | **GraphSync 自由多子图拓扑与边级数据同步架构设计（TS-DOC-18）** |
| [CHANGELOG.md](./CHANGELOG.md) | **版本变更日志**（按版本记录自 v1.0.0 至今的全部核心演进） |

### 二、核心生产专项规范与深度加固文档

| 文档 | 说明 |
| --- | --- |
| [docs/16-ddl-audit-and-hardening.md](./docs/16-ddl-audit-and-hardening.md) | **TS-DOC-16**：跨库 DDL 增/改/删全链路审计、安全翻译规则与生产零停机操作规范 |
| [docs/17-release-zero-loss-audit-and-hardening.md](./docs/17-release-zero-loss-audit-and-hardening.md) | **TS-DOC-17**：更新发布零丢数审计、优雅停机排水/零规则暂停保护与滚动升级 SOP |
| [docs/19-deep-audit-and-comprehensive-hardening.md](./docs/19-deep-audit-and-comprehensive-hardening.md) ~ [docs/28-round10-deep-audit-hardening.md](./docs/28-round10-deep-audit-hardening.md) | **TS-DOC-19 ~ TS-DOC-28**：Round 1 ~ Round 10 全栈（后端引擎/存储/CDC/传输/高可用/对账/安全/前端 Studio）深度审计与回归加固记录 |

### 三、历史立项基线与阶段演进归档

| 文档 | 说明 |
| --- | --- |
| [docs/01-requirements-analysis.md](./docs/01-requirements-analysis.md) | 历史基线（v1.0.0）：阶段一立项与需求分析说明书 |
| [docs/02-architecture-design.md](./docs/02-architecture-design.md) | 历史基线（v1.0.0）：阶段二初始系统架构与详细设计报告（现行架构以 `docs/07` 与 `docs/18` 为准） |
| [docs/03-test-plan-and-report.md](./docs/03-test-plan-and-report.md) | 历史快照（v1.0.0）：基础测试计划与初期验收记录 |
| [docs/05-production-hardening-design.md](./docs/05-production-hardening-design.md) | 历史归档（v1.3.0）：早期生产加固设计与初期 23 项 `RuntimeTuning` 方案（现已扩展至 35 项） |
| [docs/06-reliability-evaluation-and-test-report.md](./docs/06-reliability-evaluation-and-test-report.md) | 历史归档（v1.3.0）：早期 101 项容器测试验收报告 |
| [docs/09-targeted-sync-and-peer-links-design.md](./docs/09-targeted-sync-and-peer-links-design.md) | 历史提案（已由 `TS-DOC-18` GraphSync 架构演进超集替代） |
| [docs/10-sync-reliability-improvements.md](./docs/10-sync-reliability-improvements.md) ~ [docs/15-staged-production-hardening.md](./docs/15-staged-production-hardening.md) | 历史阶段性生产可靠性整改、复现证据与门禁验收归档（TS-DOC-10 ~ TS-DOC-15） |

---

## 参与贡献、安全与开源协议

- **贡献指南**：欢迎 Fork、提交 Issue 与 Pull Request，或基于五大插件接口（`DBAdapter` / `CapturePlugin` / `TransportPlugin` / `ConflictResolver` / `Reconcile`）扩展生态，详见 [CONTRIBUTING.md](./CONTRIBUTING.md) 与 [CODE_OF_CONDUCT.md](./CODE_OF_CONDUCT.md)。
- **安全披露**：如发现安全漏洞，请勿提交公开 Issue，请按 [SECURITY.md](./SECURITY.md) 指引私密上报。
- **开源协议**：本项目基于 [Apache License 2.0](./LICENSE) 开源。
