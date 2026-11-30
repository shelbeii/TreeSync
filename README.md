# TreeSync — 轻量级多级树形分布式数据库双向同步引擎

[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](./LICENSE)
[![Go](https://img.shields.io/badge/Go-1.25%2B-00ADD8.svg)](https://go.dev/)
[![React](https://img.shields.io/badge/React-19%20%2B%20TypeScript-61DAFB.svg)](https://react.dev/)
[![MySQL](https://img.shields.io/badge/MySQL-5.7%20%2F%208.0-4479A1.svg)](https://www.mysql.com/)

**TreeSync** 是一款面向开源社区设计的**轻量级、无外部中间件、插件化、支持非对称网络隔离**的 N 级树形数据库双向同步系统与可视化管理平台，专为 **“集团级 → 分公司级 → 站级 →（未来任意 N 级子集）”** 多级独立部署 MySQL 架构打造。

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
  - 单一可执行文件（无 CGO 依赖、无需 Kafka/ZooKeeper/Redis），常驻内存 < 30MB；支持 **MySQL 8.0**（生产）与 **纯 Go SQLite**（零配置沙箱演练）。

---

## 10 秒快速体验（内置 6 节点实时演示集群 + Web 控制台）

无需提前安装 6 套 MySQL，一条命令即可在本地拉起 **集团 + 2 个分公司 + 3 个站级（6 个独立数据库 + 6 个真实 HTTP/WS 节点 + 严格防火墙校验）**：

```bash
# 1. 构建前端控制台（约 2 秒）
cd frontend && npm install && npm run build

# 2. 编译并启动 6 节点演示集群
cd ../backend
go build -o treesync ./cmd/treesync
./treesync demo --port 8080 --ui-dir ../frontend/dist
```

打开浏览器访问 **http://127.0.0.1:8080**，即可在页面直接体验：
1. **拓扑与监控大屏**：点击“华东分公司”模拟断网，观察集团自动激活橙色直连站级容灾旁路；
2. **多节点实时演练台**：在任意节点增删改数据观察跨级隔离同步，一键演练并发字段无损合并与高敏财务人工仲裁；
3. **一致性对账修复**：一键注入静默篡改，体验 16 分桶 Merkle 精准检出红桶与一键自动修复；
4. **节点与网络配置**：在线动态挂载 L3 四级子节点，秒级扩展树形层级并自动拉取快照！

---

## 生产环境部署（MySQL 8.0 集群）

### 方式一：Docker Compose 一键拉起 3 级独立 MySQL 8.0 集群
```bash
cd deploy
docker compose -f docker-compose.mysql-cluster.yml up -d --build
```

### 方式二：单二进制服务化部署
参考 `deploy/config/group-hq.yaml`、`branch-east.yaml`、`station-e1.yaml`：
```bash
./treesync serve --config /etc/treesync/group-hq.yaml --ui-dir /opt/treesync/dist
```

---

## 运行全量单元测试与真 Docker MySQL 8.4 端到端回归测试

### 1. 快速进程内单元测试与分布式回归（~15 秒，零外部依赖）
```bash
cd backend
go test -v -count=1 ./...
```

### 2. 一键真 Docker Desktop 端到端全场景回归（6 台真 MySQL 8.4 + 真 SSH 跳板机 + 真非对称网络隔离，~52 秒）
每次修改或新增功能后，直接执行以下命令即可完成自动交叉编译、构建镜像、拉起 6 节点（+ L3 第 7 节点）真 MySQL 8.4 集群并运行全部 14 项真实端到端测试：
```powershell
# 全自动执行并清理环境
.\scripts\run-docker-e2e.ps1

# 测试完成后保留集群运行，便于在浏览器 http://127.0.0.1:18088 直观查看真 MySQL 集群控制台
.\scripts\run-docker-e2e.ps1 -KeepUp
```
> 仅修改 Go 后端代码时可加 `-SkipFrontend` 跳过前端重建，进一步提速回归验证！

---

## 标准软件工程文档目录

| 文档 | 说明 |
| --- | --- |
| [docs/website/index.html](./docs/website/index.html) | **交互式网页使用文档**（双击浏览器直接打开，或启动后访问 `/docs`，含交互式 YAML 配置生成器） |
| [docs/01-requirements-analysis.md](./docs/01-requirements-analysis.md) | 阶段一：立项与需求分析说明书（业务模型、约束矩阵、FR/NFR、风险与 WBS） |
| [docs/02-architecture-design.md](./docs/02-architecture-design.md) | 阶段二：系统架构与详细设计报告（非对称穿透、树路由定理、HLC、冲突算法、库表与 API 规范） |
| [docs/03-test-plan-and-report.md](./docs/03-test-plan-and-report.md) | 阶段五/六：测试计划、21 项自动化回归报告与浏览器端到端验收记录 |
| [docs/04-operations-manual.md](./docs/04-operations-manual.md) | 阶段七：MySQL 8.0 生产部署、主键规范、监控告警与运维 SOP 手册 |

---

## License

Apache License 2.0 — 欢迎 Fork、二次开发、扩展自定义插件（DBAdapter / CapturePlugin / TransportPlugin / ConflictResolver）并向社区贡献 PR。
