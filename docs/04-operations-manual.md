# TreeSync 快速使用与运维手册

> **文档编号**：TS-DOC-04 ｜ **版本**：v1.4.4<br>
> **支持数据库**：MySQL 5.6 ~ 9.x、Percona、MariaDB 10.2+/11.x、PostgreSQL 10 ~ 17+、SQLite 3.x（支持同构及 MySQL ↔ PostgreSQL 异构双向同步）<br>
> **配套文档**：交互式网页版见 [docs/website/index.html](./website/index.html)，架构原理与技术实现详解见 [docs/07-implementation-guide.md](./07-implementation-guide.md)。

---

## 1. 快速启动（3 种方式）

### 方式 A：10 秒本地 6 节点体验（零数据库安装）
```bash
# 终端 1：启动 6 节点后端沙箱（控制面 API :8080）
cd backend && go build -o treesync ./cmd/treesync
./treesync demo --port 8080

# 终端 2：启动独立前端控制台（访问 http://127.0.0.1:5173）
cd frontend && npm install && npm run dev
```

### 方式 B：Docker Compose 3 级真 MySQL 集群
```bash
cd deploy && docker compose -f docker-compose.mysql-cluster.yml up -d --build
```

### 方式 C：生产前后端分离部署（纯 Go 单二进制，< 30MB 内存）
```bash
# 1. 交叉编译零 CGO Linux 二进制
cd backend
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -ldflags="-s -w" -o treesync ./cmd/treesync

# 2. 按需预初始化 11 张边车表（或启动 serve 时自动幂等初始化）
./treesync init-db --config /etc/treesync/group-hq.yaml

# 3. 使用与服务相同的环境变量和工作目录，先校验再启动
./treesync serve --check-config --config /etc/treesync/group-hq.yaml
./treesync serve --config /etc/treesync/group-hq.yaml
./treesync serve --config /etc/treesync/branch-east.yaml
./treesync serve --config /etc/treesync/station-e1.yaml

# 4. 独立构建前端静态资源（Nginx/静态托管部署 frontend/dist，反代 /api、/metrics、/healthz、/readyz）
cd ../frontend && npm install && npm run build
```

使用 Ferry 升级有控制台的节点时，核对每个目标的发包源文件所附带的 `node.yaml`。`console_token` 应引用环境变量 `TREESYNC_CONSOLE_TOKEN`。令牌可保存在**该目标服务器**的 `service.envFile`（试点通常通过 `nodeEnvFile` 指向 `/etc/treesync.env`），也可用 Ferry 的 `service.secrets` 注入。登录对应节点的控制台时使用该节点的令牌。

`serve --check-config` 复用启动时的 YAML、环境变量和 TLS 校验，成功返回 `0`。校验不连接数据库或启动监听。启动新版本后检查 `/readyz` 和控制台登录。

---

## 2. 数据库准备与专用边车库

推荐设置 `db.meta_db: "treesync_meta"`，将 11 张 `_sync_*` 系统边车表隔离到同实例专用库/Schema（业务库零污染且保持原生跨库 ACID 事务）：

```sql
-- MySQL / MariaDB 最小授权
CREATE USER 'treesync'@'%' IDENTIFIED BY 'StrongPass!2026';
GRANT SELECT, INSERT, UPDATE, DELETE, TRIGGER ON your_biz_db.* TO 'treesync'@'%';
CREATE DATABASE IF NOT EXISTS `treesync_meta` DEFAULT CHARSET utf8mb4;
GRANT ALL PRIVILEGES ON `treesync_meta`.* TO 'treesync'@'%';
-- 若用 mysql_binlog 零触发器模式，额外授予：
-- GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'treesync'@'%';
FLUSH PRIVILEGES;
```

```sql
-- PostgreSQL 10~17+ 最小授权（支持 db.schema + db.meta_db）
CREATE ROLE treesync WITH LOGIN PASSWORD 'StrongPass!2026';
GRANT USAGE ON SCHEMA public TO treesync;
GRANT SELECT, INSERT, UPDATE, DELETE, TRIGGER ON ALL TABLES IN SCHEMA public TO treesync;
CREATE SCHEMA IF NOT EXISTS treesync_meta AUTHORIZATION treesync;
GRANT ALL PRIVILEGES ON SCHEMA treesync_meta TO treesync;
```

- **DBA 审核导出 SQL（免连库）**：`./treesync init-db --driver mysql|mysql56|mariadb|postgres --meta-db treesync_meta --print-sql > init.sql`
- **MySQL 开启 Binlog 时的触发器权限**：使用 `trigger_outbox` 需配置 `log_bin_trust_function_creators = 1`，或直接切到零触发器的 `capture_mode: mysql_binlog`（要求 `binlog_format = ROW` 且 `binlog_row_image = FULL`）。
- **旧版触发器维护**：MySQL 5.6 等只支持单触发器又无法原子替换的版本，需要为触发器定义变更安排停写窗口。暂停该表业务写入并排空原始采集队列，按 DBA 维护流程重建 TreeSync 触发器，确认三类采集均可用后恢复写入。
- **时区与水位升级**：旧版 MySQL 或 MariaDB 推荐显式设置会话 `time_zone='+00:00'`，避免夏令时重叠导致 `TIMESTAMP` 拒写。从旧版水位采集升级时先暂停业务写入并等到最后一轮采集确认，再切换二进制。轮询只能采集扫描时可见的行状态。
- **多点写入主键规范**：新表优先用雪花 ID / UUID / 复合业务主键；存量自增整型表请在各节点配置互不重叠的 `auto_increment_increment` + `auto_increment_offset`，或以业务唯一列为逻辑主键。

---

## 3. 核心配置速查（网络 + 表级/整库规则）

### 3.1 非对称网络传输模式
| `transport_mode` | 连接方向 | 推荐场景 |
| --- | --- | --- |
| `reverse_ws_tunnel`（首选） | 上级 → 下级 | 集团 ↔ 分公司：单向穿透防火墙、免跳板机、全双工微批推流 |
| `parent_pull_push` | 上级 → 下级 | 集团 ↔ 分公司：标准短连接 HTTP 拉推，兼容苛刻七层网关 |
| `direct_push_pull` | 上下级双向 | 分公司 ↔ 站级：内网/专线双向直连 |
| `ssh_bastion` | 下级 → 跳板机 → 上级 | 合规强制跳板机；**跳板机宕机时集团自动降级直连，恢复后自动切回** |

> 给站级设置 `allow_direct_failover: true`：分公司宕机或分公司↔站点专线中断时，集团自动接管旁路与双向三角中继。
>
> 拓扑大屏的旁路提示会列出受影响的主链路和正在直连同步的节点。分公司与集团仍连通时，分公司继续显示在线。

### 3.2 同步规则：精细表级 vs 整库同步
```yaml
rules:
  # 方式 1：整库同步（支持通配符、黑名单、自动探测单列/复合主键、跨库安全 DDL 同步）
  - id: "rule-whole-db"
    table_name: "*"
    exclude_tables: ["tmp_*", "local_audit_logs"]
    enabled: true
    scope_type: "BROADCAST"        # 留空 primary_key 自动探测真实主键；无主键表自动安全跳过
    direction: "BIDIRECTIONAL"
    conflict_strategy: "HLC_LWW"
    sync_ddl: true                 # 自动同步新建表/新增列（支持 MySQL ↔ PG 翻译，禁删表删列）
    auto_discover: true            # 自动发现运行期新表/新列并重建触发器

  # 方式 2：显式单表规则（零侵入 3 种归属模式：AUTO_ORIGIN 边车托管 / LOOKUP 维度查表 / COLUMN 业务列）
  - id: "rule-zero-intrusion"
    table_name: "wt_plain"
    enabled: true
    primary_key: "plan_id"         # 复合主键写 "tenant_id,order_id"
    scope_type: "SUBTREE_ROUTED"
    owner_mode: "AUTO_ORIGIN"      # 默认零侵入：由边车 _sync_row_meta.owner_node_id 托管归属，业务表无需加列
    direction: "BIDIRECTIONAL"
    conflict_strategy: "FIELD_MERGE" # HLC_LWW / HIGHER_LEVEL_WINS / LOWER_LEVEL_WINS / FIELD_MERGE / MANUAL_REVIEW
    schema_mismatch_policy: "IGNORE_EXTRA_COLS"

  # 方式 3：高基数外键按维度表动态查表路由（配合节点 biz_codes: ["3313", "325"]，万级 site_id 零手工映射）
  - id: "rule-wt-plan"
    table_name: "wt_plan"
    enabled: true
    primary_key: "plan_id"
    scope_type: "SUBTREE_ROUTED"
    owner_mode: "LOOKUP"
    owner_column: "site_id"
    owner_lookup: { table: "tnl_site", key_column: "id", value_column: "dept_id", cache_ttl_sec: 60 }
    direction: "BIDIRECTIONAL"
    conflict_strategy: "FIELD_MERGE"
```

### 3.3 控制台常用操作

1. **登记节点。** 查看「节点与网络配置 → 上线步骤与 SQL」，在目标机器启动代理。登记后按接入进度检查连接和配置送达。节点在线且确认收到配置后，可从进度卡进入存量初始化。节点行的「接入检查」可再次打开此流程。
2. **发布规则。** 在「新建规则」选择总部字典下发、站点业务汇聚、按归属双向协作或自定义，再选业务表。双向协作需指定归属列。整库通配入口默认关闭结构同步和运行期自动发现。点击「预览发布影响」核对控制节点的表覆盖、可能接收的节点和配置版本，再确认发布。版本更新后重新预览，草稿会保留。
3. **初始化存量。** 节点页和规则页共用预检窗口。先选源和目标，检查表清单、缺表缺列和缩窄风险，再确认执行。失败后可重新预检并重试未成功的表。规则已开启结构同步时，初始化会按规则补建缺表和缺列。配置版本已变化时，请退出窗口并核对新范围。
4. **定位异常。** 从拓扑节点的异常数字进入对应节点的冲突或死信列表。在死信行点击「对账」可带入目标节点和业务表，核对基准后手动发起对账。

---

## 4. 高可用、有界存储与运维监控

### 4.1 关键 `tuning:` 参数（缺省即生产最佳实践）
```yaml
tuning:
  batch_size: 500                 # 单批同步行数
  apply_shards: 8                 # MySQL/PG 按主键哈希并行分片数（1~64）
  outbox_retention_days: 7        # 已确认 Outbox 保留天数（严守最慢邻居水位）
  outbox_max_retention_days: 0    # 0=严格零丢数；设如 90 可兜底清理永久僵尸节点积压
  applied_retention_days: 30      # 幂等去重表保留天数
  conflict_retention_days: 30     # 已结案冲突保留天数（永不删 PENDING）
  dlq_retention_days: 30          # 已处理死信保留天数（永不删 PENDING）
  row_meta_tombstone_days: 30     # 删除行墓碑保留天数（永不删活跃行）
  gc_chunk_size: 5000             # 分批小事务防锁表删除步长
  schema_watch_interval_sec: 30   # 整库新表/新列巡检周期
  enable_leader_lease: false      # true=开启同库双机 Active-Standby 自动选主
```

### 4.2 高频运维 API 与探针
- **健康与主备切流探针**：`GET /healthz`（进程存活）、`GET /readyz`（Active Leader `200` / Standby `503`，MySQL/PG 开启 HA 时自动使用独立 2 连接租约池防业务池打满误切，热备实例同时拒绝控制面写请求返回 `503` 并记录写操作审计日志）。
- **一键初始化边车库、11 张表与同步账号（单文件执行即就绪）**：
  - MySQL / MariaDB：`deploy/sql/init-sidecar-mysql.sql`；PostgreSQL：`deploy/sql/init-sidecar-postgres.sql`（也可直接打开文档站 **「节点上线指南」**（`docs/website/onboarding.html` / `/docs/onboarding.html`）按节点角色一键生成并下载定制 `.sql` 与 `node.yaml`）。
- **整库与运行态一键操作（控制台页面均已内置可视化操作）**：
  - `POST /api/v1/rules/preview` 接受规则草稿。发布时可向 `POST /api/v1/rules` 提交同一草稿及查询参数 `expected_config_version`，版本已变化返回 `409`。旧 API 调用可省略该参数。
  - 规则作用域/整库初始化预览与执行：`POST /api/v1/sync/bootstrap-preview`（预览规则解析表、DDL 变更与目标列精度/长度缩窄风险）、`POST /api/v1/sync/bootstrap-db`（支持 `rule_id` 限定单规则范围、`config_version` 一致性校验、显式 `allow_narrowing` 确认、`tables` 指定子集；目标结构预检查失败会阻断对应表，`allow_narrowing` 仅放行已确认的缩窄。通过检查后按外键顺序建表并灌数，返回 `SUCCESS`/`PARTIAL_SUCCESS`/`FAILED` 与 `failed_tables` 供一键仅重试失败表）
  - 全库/单表 16 分桶双向 Merkle v2 核对与安全修复：`POST /api/v1/reconcile/compare(-db)`、`POST /api/v1/reconcile/repair(-db)`（Merkle v2 保留文本精度与 `NULL` 隔离并自动兼容 v1；支持任意方向互换、`repair_id` 确定性幂等重试、目标侧 CAS 保护并发直写、双向 `MERGE_KEEP_*` 墓碑防复活及 `SOURCE_WINS` 强制覆盖，返回真实 `applied`/`skipped`/`concurrent_skipped`/`tombstone_protected`/`verified` 状态并自动级联收敛全树）
  - 立即扫描新表/新列并广播安全 DDL：`POST /api/v1/schema/discover`
  - 查看配置发布状态与历史缺口断点重建：`GET /api/v1/topology/config/publish-status`（逐节点生效时间 `activated_at`、版本与摘要，持久跨重启保留）、`GET /api/v1/cluster/gaps`、`GET /api/v1/cluster/gaps/jobs`、`POST /api/v1/cluster/gaps/{nodeId}/{gapId}/rebuild`（可断点续跑的逐表 Merkle v2 重建，核对一致后以 `current_state_verified=true, history_complete=false` 自动核销）与 `POST /api/v1/cluster/gaps/{nodeId}/{gapId}/resolve`
  - 查看主备 HA、熔断、11 表有界 GC、宽行超限阻塞（`blocked_oversized_events`）运行态 / 手动执行 GC：`GET /api/v1/cluster/runtime`、`POST /api/v1/gc/run`（注：HTTP Pull/Push 默认按含信封字节预算自动拆批；单条记录超出最大请求体上限时阻断游标并暴露 `table_name`/`pk_value`/`event_bytes`/`max_bytes` 诊断，代理未给出大小时 `max_bytes=0`，检查节点与代理限制后从原游标续传）
  - 单节点即时连通探测与配置补推：`POST /api/v1/topology/nodes/{id}/probe`（返回 `online` / `paused` / `unreachable` 三态与 `probe_error` 诊断；节点放行防火墙后调用即可立即下发最新配置并触发同步）
  - 大表多节点工作台索引分页与主键精查：`GET /api/v1/workbench/{nodeId}/tables/{table}/rows?limit=50&after_pk=...&pk=...&q=...`（默认 50 行/页、上限 200，走原生主键索引无 filesort，返回 `owner_mode` 与 `row_owners` 归属视图，超 512 字符大字段自动截断预览；单行全量读取用 `GET .../rows/{pk}` 或 `?pk=...&full=1`）
  - 零侵入边车归属在线调拨：`POST /api/v1/ownership/assign`（传入 `node_id` / `table_name` / `pk_value` / `owner_node_id`，不改动业务表任何列，自动更新 `_sync_row_meta.owner_node_id` 并下发旧分支 `REVOKE_DELETE` 与新分支 `REPAIR_UPSERT`）
  - 冲突、死信与同步流水服务端分页与按需载荷：`GET /api/v1/conflicts`、`GET /api/v1/dlq`、`GET /api/v1/events` 统一支持 `page` / `page_size` / `node_id` / `status`(或 `op`) / `q` 服务端检索与分页（`dlq`/`events` 支持 `include_payload=0` 轻量列表，单条完整载荷按需调用 `GET /api/v1/dlq/{nodeId}/{dlqId}` 与 `GET /api/v1/events/{nodeId}/{eventId}`），并统一返回逐节点覆盖度 `coverage`（`queried_nodes`/`requested_nodes`/`missing_nodes`/`count_scope` 与 `ok|offline|timeout|failed`，远端空响应或无效分页计为 `failed`，汇总只包含成功查询的节点）；批量重试待处理死信使用 `POST /api/v1/dlq/retry-all`
- **Prometheus 核心告警指标（`GET /metrics`）**：
  - `treesync_nodes_online < treesync_nodes_total`：存在离线节点
  - `treesync_conflicts_pending > 0` / `treesync_dlq_pending > 0` / `treesync_open_history_gaps > 0`：存在待处理人工冲突、死信或持久化历史缺口（Binlog 截断 / Outbox 强清理，需对账重建）
  - `treesync_outbox_backlog_rows > 50000`：存在长期离线/僵尸节点阻塞 Outbox 水位
  - `treesync_gc_pruned_total{table="outbox|applied|conflicts|dlq|row_meta_tombstones"}`：五表有界 GC 累计回收量
  - `treesync_node_is_leader` / `treesync_ha_fencing_term` / `treesync_bastion_fallback_total`：主备状态、租约任期与跳板机降级观测
  - `treesync_db_pool_open_conns` / `treesync_db_pool_in_use_conns` / `treesync_db_pool_wait_total` / `treesync_apply_shards_in_use`：数据库连接池压力与并发 Apply 分片负载观测
  - `treesync_outbox_ring_hits_total` / `treesync_outbox_ring_misses_total` / `treesync_ws_dedup_skipped_total` / `treesync_circuit_breaker_open_peers`：热点环形缓冲命中率、WS 去重跳过与熔断节点数观测

### 4.3 配置发布、缺口重建与修复重试

- 规则页以每个节点的生效回执为准。待确认或失败时，查看该节点的实际版本与原因，再重推同一配置。升级涉及行过滤或归属规则的节点时，先完成接收端升级，再发布收紧规则。同步完成后在接收节点核对迁入和撤回结果。
- `POST /api/v1/cluster/gaps/{nodeId}/{gapId}/rebuild` 支持 `max_pages_per_run` 和 `max_tables_per_run`。继续请求同一个缺口即可续跑。源和目标必须与缺口记录的链路一致。无对端的 Binlog 缺口在有多个邻居时保持待处理，逐条核对受影响链路后可人工核销。自动核销前会核对受影响表及目标确认游标，逐事件历史仍标记为 `history_complete=false`。仅存在于目标的行默认保留，需由业务确认权威来源后选择 `SOURCE_WINS` 或人工裁决。
- 单表或整库修复请求应在发送前设置 `repair_id`。响应超时或返回 `VERIFY_FAILED` 后使用相同 ID 和参数继续。已完成的 `NOOP` 会返回原核对结果，处理之后新增的差异需要新的 ID。MySQL 修复遇到唯一键冲突时可在死信中定位对应业务行。控制台在当前会话保留任务 ID。
- 升级前含歧义的复合键删除事件需要完整主键镜像。缺失镜像的事件进入死信，请依据源库或业务归档确认键值后处理。

### 4.4 生产认证与传输安全

配置 console_addr 时至少提供一种控制面令牌。Docker 样例从 TREESYNC_CLUSTER_SECRET 和 TREESYNC_CONSOLE_TOKEN 读取密钥，宿主端口默认绑定本机。

```yaml
# 1. 集群 HMAC 零停机密钥轮换（先滚动发布新旧双密钥，全网切换完毕后移除 previous_cluster_secret）
cluster_secret: "${TREESYNC_SECRET_NEW}"
previous_cluster_secret: "${TREESYNC_SECRET_OLD:-}"     # 可选：滚动轮换期间同时接受旧密钥签名

# 2. 控制面双角色 Bearer Token 认证
console_token: "${TREESYNC_CONSOLE_TOKEN}"             # 管理员令牌（读写/配置/修复）
console_readonly_token: "${TREESYNC_RO_TOKEN:-}"       # 可选只读令牌（仅 GET 查看与 /metrics）
cors_allowed_origins: ["https://ops.example.com"]      # 可选 CORS 来源白名单（留空默认 "*"）
enable_demo_endpoints: false                           # serve 模式默认关闭 inject-drift / simulate-conflict

# 3. 可选数据面（含 wss://）与控制面 HTTPS / mTLS 加密
tls:
  enabled: false
  cert_file: "/etc/treesync/tls/node.crt"
  key_file: "/etc/treesync/tls/node.key"
  ca_file: "/etc/treesync/tls/ca.crt"                  # 配置后可开启 client_auth: true 双向 mTLS
  client_auth: false
  verify_peer_identity: false                          # true=强校验 mTLS 客户端证书 CN/SAN 与 X-TreeSync-Node 一致
```

- **环境变量安全展开**：YAML 仅展开显式 `${VAR}` 或 `${VAR:-默认值}`，数据库密码中的普通 `$` 字符（如 `Pass$123!`）不会被误解析；缺失未设默认值变量时启动即报错防空密码运行。
- **SSH 跳板机加固**：客户端节点可按需配置 `bastion.known_hosts_path` 或 `bastion.host_key_fingerprint` 校验主机指纹；内置跳板机 `treesync bastion` 支持 `--allow-targets "10.10.1.10:27310,group-hq:*"` 限制转发目标白名单。
- **零手工数据库升级**：升级新版二进制重启 `treesync serve` 时，自动通过 `_sync_schema_migrations` 幂等补齐新增边车表（如 `_sync_leader_lease`）与 GC 索引，无需 DBA 手工执行变更 SQL。

---

## 5. 常用验证与发布门禁命令

```powershell
# 1. 日常开发快跑（在 backend 目录执行）
cd backend; go test -count=1 ./...

# 2. 回到仓库根目录，跑真实七库矩阵、DOC-11 真库回归和 Binlog 清理专项
.\scripts\run-db-matrix-e2e.ps1

# 3. 真实六节点集群，可指定已构建的生产候选镜像
.\scripts\run-docker-e2e.ps1 -SkipFrontend

# 4. 生成本地发布候选验证报告和产物记录
.\scripts\run-release-gate-e2e.ps1
```

- 修改现有节点的采集模式需排空旧采集队列，更新节点启动 YAML 与配置版本并重启。MySQL 5.6 的旧 TIMESTAMP 触发器需在停写窗口重建。
- 数据面按生效拓扑授权，跨信任域部署时启用逐节点 mTLS 身份绑定。
- 报告和分阶段日志默认写入 `backend/bin/release-gate-*`，也可指定 `-ReportDir`。全部必跑项通过为 `VERIFIED`（退出 0），验证失败为 `FAILED`（退出 1），使用跳过开关只跑部分检查为 `INCOMPLETE`（退出 2）。集群和数据库子脚本可用 `-LogDir` 指定日志目录。
- 集群测试使用本次构建的候选镜像，报告记录镜像 ID、平台、前端压缩包 SHA-256、固定源码归档与文件清单摘要。门禁对候选二进制执行 govulncheck。单独复测镜像可传 `-CandidateImage`。矩阵使用脚本创建的本机临时数据库，测试后自动清理。若 Docker 中仍有同名测试容器，请先按上次输出的命令清理，或在专用测试主机运行。
- 生产晋级还需在对应环境验证原生二进制与实际反向代理，覆盖新旧节点滚动升级、恢复演练和灰度监控。晋级时核对产物标识，复用已验证的候选产物。
