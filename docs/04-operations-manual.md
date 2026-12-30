# TreeSync / GraphSync 快速使用与运维手册

> **文档编号**：TS-DOC-04 ｜ **版本**：v1.4.5<br>
> **支持数据库**：MySQL 5.6 ~ 9.x、Percona、MariaDB 10.2+/11.x、PostgreSQL 10 ~ 17+、SQLite 3.x（支持同构及 MySQL ↔ PostgreSQL 异构双向同步）<br>
> **配套文档**：交互式网页版见 [docs/website/index.html](./website/index.html)，节点上线指南见 [docs/08-branch-node-onboarding-sop.md](./08-branch-node-onboarding-sop.md)，架构原理与技术实现详解见 [docs/07-implementation-guide.md](./07-implementation-guide.md)。

---

## 1. 快速启动（3 种方式）

源码构建与候选镜像使用 Go 1.27.5。源码构建前可在 `backend` 目录运行 `go version` 核对工具链。

### 方式 A：10 秒本地沙箱体验（零数据库安装，支持多子图自由编排与经典树双模）
```bash
# 终端 1：启动默认 9 节点 / 3 子图自由拓扑沙箱（传入 --mode tree 可体验经典 6 节点树；加 --data-dir ./sandbox 可持久化重启）
cd backend && go build -o treesync ./cmd/treesync
./treesync demo --port 8080 --mode graph

# 终端 2：启动独立前端控制台（访问 http://127.0.0.1:5173，默认管理员 admin / Admin@123，首次登录需修改密码）
cd frontend && npm install && npm run dev
```

> **GraphSync 自由多子图编排**：在拓扑大屏切换至「编排画布」可动态添加独立节点、自由拖拽连线、管理子图分组与跨区防火墙策略、按边配置单/双向、反拨穿墙、SSH 跳板机、4 种调度（实时 WS / 周期轮询 / Cron 定时 / 手动 `manual_once`）、表/列映射与 6 种数据转换（`MASK_PHONE` / `MASK_IDCARD` / `MASK_EMAIL` / `SHA256` / `CONST_VALUE` / `SOURCE_NODE_TAG`）及多源汇聚防主键冲突，并通过 Tarjan 环路静态校验与差分预览一键原子发布（监控视图与草稿严格隔离，`viewer` 只读观察员全站禁止修改）；旧 Tree 模式节点亦可在大屏右上角一键无损升级，支持 `--data-dir` 持久化坐标与断点无缝重启（架构详解见 [TS-DOC-18](./18-graph-topology-architecture-design.md)）。

### 方式 B：Docker Compose 3 级真 MySQL 集群
```bash
# 必须设置 TREESYNC_CLUSTER_SECRET（:8080 为纯控制面 REST API，独立前端将 /api、/metrics、/healthz、/readyz 反代至 :8080）
cd deploy && TREESYNC_CLUSTER_SECRET=change-me-in-prod docker compose -f docker-compose.mysql-cluster.yml up -d --build
# PowerShell: Set-Location deploy; $env:TREESYNC_CLUSTER_SECRET="change-me-in-prod"; docker compose -f docker-compose.mysql-cluster.yml up -d --build
```

### 方式 C：生产前后端分离部署（纯 Go 单二进制，< 30MB 内存）
```bash
# 1. 交叉编译零 CGO Linux 二进制（./treesync version 查看版本号）
cd backend
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -ldflags="-s -w" -o treesync ./cmd/treesync

# 2. 按需预初始化 13 张边车表（可选 --with-triggers 同时为启用的触发器规则建触发器，--timeout 默认 2m；或启动 serve 时自动幂等初始化）
./treesync init-db --config /etc/treesync/group-hq.yaml

# 3. 使用与服务相同的环境变量和工作目录，先校验再启动
./treesync serve --check-config --config /etc/treesync/group-hq.yaml
./treesync serve --config /etc/treesync/group-hq.yaml
./treesync serve --config /etc/treesync/branch-east.yaml
./treesync serve --config /etc/treesync/station-e1.yaml

# 4. 独立构建前端静态资源（Nginx/静态托管部署 frontend/dist，反代 /api、/metrics、/healthz、/readyz）
cd ../frontend && npm install && npm run build
```

使用 Ferry 升级有控制台的节点时，控制面已全面切换为边车库账号密码登录（不再需要 `console_token` / `console_readonly_token`，旧配置中的这两个字段会自动忽略并打印废弃提示）。首次初始化边车库会自动创建默认管理员账号（默认 `admin` / `Admin@123`，也可通过 `console_admin_username` / `console_admin_password` 指定初始凭据），首次登录必须修改密码。若需 Prometheus 抓取控制面 `/metrics`，可在 `node.yaml` 中保留 `console_metrics_token`（通过 `service.envFile` 或 `service.secrets` 注入）。

`serve --check-config` 复用启动时的 YAML（严格字段检查 `KnownFields`）、环境变量和 TLS 校验，成功返回 `0` 并输出摘要：Tree 模式输出 `node`/`driver`/`capture_mode`/`config_v`/`rules`/`leader_lease` 及发布注意事项（`enable_leader_lease=false` 串行启停提醒、`IGNORE_EXTRA_COLS` 先加列提醒与 `rules=[]` 暂停排空说明）；Graph 模式（`mode: "graph"`）额外运行 `ValidateGraph` 静态校验（阻断环路有损转换/不收敛策略/违规跨区策略）并输出 `mode=graph`、`graph_nodes`/`graph_edges`/`templates` 计数。校验不连接数据库或启动监听。Ferry 部署探针统一使用 `/readyz`（`group` 检查 `:27320/readyz`、`node` 检查 `:27310/readyz`），启动新版本后核对 `/readyz` 和控制台登录。

---

## 2. 数据库准备与专用边车库

推荐设置 `db.meta_db: "treesync_meta"`，将 13 张 `_sync_*` 系统边车表隔离到同实例专用库/Schema（业务库零污染且保持原生跨库 ACID 事务）：

```sql
-- MySQL / MariaDB 最小授权（如开启 sync_ddl / bootstrap-db 自动建表加列，额外加 CREATE, ALTER, INDEX）
CREATE USER 'treesync'@'%' IDENTIFIED BY 'StrongPass!2026';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, INDEX, REFERENCES, TRIGGER ON your_biz_db.* TO 'treesync'@'%';
CREATE DATABASE IF NOT EXISTS `treesync_meta` DEFAULT CHARSET utf8mb4;
GRANT ALL PRIVILEGES ON `treesync_meta`.* TO 'treesync'@'%';
-- 若用 mysql_binlog 零触发器模式，额外授予：
-- GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'treesync'@'%';
FLUSH PRIVILEGES;
```

```sql
-- PostgreSQL 10~17+ 最小授权（支持 db.schema + db.meta_db）
CREATE ROLE treesync WITH LOGIN PASSWORD 'StrongPass!2026';
GRANT CONNECT ON DATABASE your_biz_db TO treesync;
GRANT USAGE, CREATE ON SCHEMA public TO treesync; -- CREATE 供 sync_ddl / bootstrap-db 自动建表
GRANT SELECT, INSERT, UPDATE, DELETE, REFERENCES, TRIGGER ON ALL TABLES IN SCHEMA public TO treesync;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO treesync;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE, REFERENCES, TRIGGER ON TABLES TO treesync;
CREATE SCHEMA IF NOT EXISTS treesync_meta AUTHORIZATION treesync;
ALTER SCHEMA treesync_meta OWNER TO treesync;
GRANT ALL PRIVILEGES ON SCHEMA treesync_meta TO treesync;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA treesync_meta TO treesync;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA treesync_meta TO treesync;
-- 重要：若业务表属主为其他角色（如 postgres 或 app_owner），PostgreSQL 的 trigger_outbox 首次建触发器
-- （含 DROP TRIGGER IF EXISTS）与 sync_ddl 扩表均要求具备业务表属主角色成员权限，须执行：
-- GRANT <app_owner_role> TO treesync;
```

- **DBA 审核导出 SQL（免连库）**：`./treesync init-db --driver mysql|mysql56|mariadb|postgres --meta-db treesync_meta --print-sql > init.sql`（注：`--print-sql` 仅输出 13 表 DDL 及注释版授权示例，不可与 `--with-triggers` 同时使用；直连初始化支持 `--config node.yaml [--with-triggers] [--timeout 2m]`）。
- **MySQL 开启 Binlog 时的触发器权限**：使用 `trigger_outbox` 需配置 `log_bin_trust_function_creators = 1`，或直接切到零触发器的 `capture_mode: mysql_binlog`（要求 `binlog_format = ROW` 且 `binlog_row_image = FULL`，已兼容 `VIRTUAL/STORED GENERATED` 生成列）。
- **PostgreSQL 10/11 与外键权限**：已按版本自动适配 `information_schema.columns.is_generated`（PG 10/11 零报错）；跨库外键拓扑排序与 `sync_ddl` 依赖 `REFERENCES` 权限（已内置于一键初始化 SQL）。
- **Binlog 列定义**　滚动升级前，先确认现有采集进程已追平。支持 `binlog_row_metadata=FULL` 的 MySQL 可开启该设置，在新写入的日志中保留列名。旧位点有积压且缺少可用的历史列定义时，采集会保留原位点并报告错误。按告警中的表和位置核对历史列结构与数据，再安排重建或恢复采集。
- **水位轮询**　`watermark_poll` 默认读取 `updated_at`，纳管表需要在业务更新时维护该列。缺列时检查采集日志中的表名和列名，修正后轮询会继续采集。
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

通过各节点地址打开控制台时，拓扑大屏会默认选中对应节点。如果通过代理域名访问且无法唯一匹配节点，可在该站点的 `config.js` 设置 `localNodeId: 'station-e1'`，值使用实际拓扑节点 ID。

> **顶层 YAML 常用默认值**：`listen_addr` 默认 `":27310"`、`sync_interval_ms` 默认 `1500`、`config_version` 默认 `1`、`enforce_firewall` 默认 `false`（生产建议显式设为 `true`）；仅内网离线测试可设 `allow_insecure_empty_secret: true`（生产严禁开启）。

### 3.2 同步规则：精细表级、整库同步与 GraphSync 多子图配置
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
    sync_ddl: true                 # 自动同步新建表/新增列/严格无损扩宽（同构 MySQL 类型保真，严禁删表/删列/缩窄）
    auto_discover: true            # 自动发现运行期新表/新列并重建触发器

  # 方式 2：显式单表规则（零侵入 3 种归属模式：AUTO_ORIGIN 边车托管 / LOOKUP 维度查表 / COLUMN 业务列）
  - id: "rule-zero-intrusion"
    table_name: "wt_plain"
    enabled: true
    primary_key: "plan_id"         # 复合主键写 "tenant_id,order_id"
    scope_type: "SUBTREE_ROUTED"
    owner_mode: "AUTO_ORIGIN"      # 默认零侵入：由边车 _sync_row_meta.owner_node_id 托管归属，业务表无需加列
    direction: "BIDIRECTIONAL"
    # include_columns: ["plan_id", "title"]   # 可选列白名单（与 exclude_columns 二选一）
    # exclude_columns: ["local_cache_tag"]    # 可选列黑名单
    # row_filters: [{ column: "status", op: "!=", value: "DRAFT" }]  # 支持 11 种运算符：=/!=/>/>=/</<=/in/not_in/contains/is_null/is_not_null
    conflict_strategy: "FIELD_MERGE" # 8 种策略：树/图全序 HLC_LWW/HIGHER_LEVEL_WINS/LOWER_LEVEL_WINS/FIELD_MERGE/MANUAL_REVIEW/NODE_PRIORITY_WINS；图单向边另支持 SOURCE_WINS/TARGET_WINS
    schema_mismatch_policy: "IGNORE_EXTRA_COLS" # 或 SEND_TO_DLQ（缺列时隔离至死信）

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

**GraphSync 自由多子图模式配置（`mode: "graph"`，完整生产多子图示例见 `deploy/e2e/configs/graph/node.yaml`）**：
```yaml
mode: "graph"
node_id: "hq-main"
listen_addr: ":27310"
console_addr: ":27320"
cluster_secret: "${TREESYNC_CLUSTER_SECRET}"
config_version: 1
graph:
  version: 1
  control_plane_node_id: "hq-main"   # 必填且存在于 graph.nodes，控制面鉴权依据（空值 fail-closed）
  groups:
    sg-core: { id: "sg-core", name: "核心双活域", color: "#38bdf8" }
  zone_policies:                     # 可选跨区网络策略（Allowed / RequireBastion）
    - { from_zone: "dmz", to_zone: "core", allowed: true, require_bastion: true }
  nodes:
    hq-main: { id: "hq-main", name: "总部主库", priority: 100, network_zone: "core", group_id: "sg-core", endpoint: "http://10.10.1.10:27310", online: true, db: { driver: "mysql", dsn: "${TREESYNC_DSN}", meta_db: "treesync_meta", capture_mode: "trigger_outbox" } }
    dw-sink: { id: "dw-sink", name: "脱敏数仓", priority: 50,  network_zone: "dmz",  group_id: "sg-core", endpoint: "http://10.10.2.20:27310", online: true, db: { driver: "postgres", schema: "public", meta_db: "treesync_meta", capture_mode: "trigger_outbox" } }
  edges:
    edge-hq-dw:
      id: "edge-hq-dw"
      source_node_id: "hq-main"
      target_node_id: "dw-sink"
      bidirectional: false
      enabled: true
      dial_direction: "target_to_source"  # source_to_target | target_to_source | mutual
      transport_mode: "ssh_bastion"       # reverse_ws_tunnel | direct_push_pull | parent_pull_push | ssh_bastion
      sync_mode: "interval_poll"          # realtime_ws | interval_poll | cron_batch | manual_once
      interval_ms: 1500                   # cron_batch 时填写 5 段 cron_expr（如 "0 2 * * *"）
      relay_policy: "relay_all"           # local_only | relay_all | relay_from_edges (+ relay_from_edge_ids)
      init_mode: "from_now"               # from_now | snapshot_and_cdc
      max_lag_retention_hours: 24         # 可选：慢边/Cron 边独立 Outbox 保留上限
      template_id: "tpl-mask"
rule_templates:
  - id: "tpl-mask"
    name: "脱敏归档模板"
    table_rules:
      - id: "r-users"
        source_table: "biz_users"
        target_table: "dw_users"          # 支持表改名 / target_primary_key / column_mapping
        enabled: true
        conflict_strategy: "SOURCE_WINS"
        column_transforms:                # 6 种：MASK_PHONE / MASK_IDCARD / MASK_EMAIL / SHA256 / CONST_VALUE / SOURCE_NODE_TAG
          - { column: "phone", type: "MASK_PHONE" }
          - { column: "_src_node", type: "SOURCE_NODE_TAG" }
edge_bindings:
  edge-hq-dw: { edge_id: "edge-hq-dw", template_id: "tpl-mask" }
```

### 3.3 控制台常用操作

1. **登记节点。** Tree 模式查看「节点与网络配置 → 上线步骤与 SQL」，在目标机器启动代理并按接入进度检查连接、配置送达与存量初始化（GraphSync 模式在「拓扑与监控大屏 → 编排画布」新增节点并拖线发布，详见 [节点上线 SOP](./08-branch-node-onboarding-sop.md)）。
2. **发布规则。** 在「新建规则」选择**全局字典下发**、**下级业务汇聚**、**按归属双向协作**或**自定义**，再选业务表。双向协作需指定归属列。整库通配入口默认关闭结构同步和运行期自动发现。点击「预览发布影响」核对控制节点的表覆盖、可能接收的节点和配置版本，再确认发布。版本更新后重新预览，草稿会保留。
3. **初始化存量。** 节点页和规则页共用预检窗口。先选源和目标，检查表清单、缺表缺列和缩窄风险，再确认执行。失败后可重新预检并重试未成功的表。规则已开启结构同步时，初始化会按规则补建缺表和缺列。配置版本已变化时，请退出窗口并核对新范围。
4. **定位异常。** 从拓扑节点的异常数字进入对应节点的冲突或死信列表。在死信行点击「对账」可带入目标节点和业务表，核对基准后手动发起对账。

---

## 4. 高可用、有界存储与运维监控

### 4.1 关键 `tuning:` 参数（全 35 项可选，缺省即生产最佳实践）
```yaml
tuning:
  batch_size: 500                 # 单批同步行数
  max_batches_per_cycle: 20       # 单轮本地采集与单邻居常规同步批次数
  max_concurrency: 16             # 本节点同时执行的邻居同步和探测数（上限 256）
  apply_shards: 8                 # MySQL/PG 按主键哈希并行分片数（1~64）
  max_http_body_mb: 32            # 单次 HTTP 同步请求体上限（MiB，上限 512；宽行触发 blocked_oversized_events 时调大）
  db_max_open_conns: 50           # 业务数据库连接池最大打开连接数
  db_max_idle_conns: 15           # 业务数据库连接池最大空闲连接数
  failover_threshold: 2           # 熔断触发的连续网络失败次数阈值
  circuit_base_backoff_ms: 2000   # 熔断初始退避时间（毫秒）
  circuit_max_backoff_ms: 30000   # 熔断最大退避时间（毫秒）
  outbox_retention_days: 7        # 已确认 Outbox 保留天数（严守最慢邻居水位）
  outbox_max_retention_days: 0    # 0=保留所有未确认事件，正值允许按天强清理并登记缺口
  outbox_warn_rows: 50000         # 未确认行数告警阈值
  outbox_warn_age_sec: 3600       # 最早未确认事件年龄告警阈值，单位秒
  sidecar_min_free_mb: 128        # 已知本地卷的可用空间告警阈值，单位 MiB
  # sidecar_capacity_path: /var/lib/mysql  # 可选，代理实际可访问的边车数据库卷目录
  repair_job_max_mb: 512          # 单任务计划及页回执预算（MiB）
  repair_node_max_mb: 4096        # 协调节点修复载荷累计预算（MiB）
  repair_temp_job_max_mb: 1024    # 每次建计划或复核的临时预算（MiB）
  repair_temp_node_max_mb: 8192   # 同一节点工作目录的总临时预算（MiB）
  # repair_temp_dir: /var/lib/treesync/repair  # 可选（作用于修复计划与交互式分页对账），未设时回退系统临时目录
  repair_receipt_keep_sec: 604800 # 完成后的逐页回执保留期（秒）
  applied_retention_days: 30      # 幂等去重表保留天数
  conflict_retention_days: 30     # 已结案冲突保留天数（永不删 PENDING）
  dlq_retention_days: 30          # 已处理死信保留天数（永不删 PENDING）
  row_meta_tombstone_days: 30     # 删除行墓碑保留天数（永不删活跃行）
  gc_chunk_size: 5000             # 分批小事务防锁表删除步长（上限 50000）
  gc_interval_sec: 3600           # 后台周期 GC 执行间隔（秒）
  schema_watch_interval_sec: 30   # 整库新表/新列巡检周期（秒）
  auto_reconcile_interval_sec: 0  # 后台 Merkle 自动巡检周期（秒，0=关闭）
  auto_reconcile_repair: false    # 后台巡检发现漂移时是否自动修复（仅对安全场景生效）
  enable_leader_lease: false      # true=开启同库双机 Active-Standby 自动选主
  lease_ttl_sec: 15               # Active-Standby 主备租约 TTL（秒，下限 3）
  admin_write_max_skew_sec: 300   # 数据面管理写防重放时间窗（秒，30~3600）
  admin_write_allow_legacy: false # 仅在跨大版本滚动升级期间临时兼容旧版管理写请求
```

断网追平时，同时查看健康分支的确认延迟和恢复分支的积压。后台按空闲邻居轮转。同一邻居的后台和手动同步合用一个名额。调整 `max_batches_per_cycle` 会同时改变本地采集和单邻居的常规轮次配额，按持续写入期间的确认尾延迟和追平时间做对照。

#### 边车容量告警与扩容恢复

- 用每个节点的 `/metrics` 采集 `treesync_outbox_unconfirmed_rows`、`treesync_outbox_oldest_unconfirmed_seconds` 和 `treesync_outbox_backlog_warning`。行数或年龄达到阈值即告警，日志会标出确认最慢的邻居。控制面 `/metrics` 同时提供根节点对应指标。旧的 `treesync_outbox_backlog_rows` 继续显示上次 GC 后的总留存量。
- `treesync_sidecar_capacity_pressure` 表示本地卷低于阈值、SQLite 页配额耗尽或最近的边车写入遇到容量错误。`treesync_sidecar_capacity_failures_total` 记录容量失败操作数，`treesync_outbox_capacity_blocked_peers` 记录报告容量异常且尚未确认追平的邻居。监控 `treesync_outbox_backlog_sample_ok` 和 `treesync_sidecar_capacity_probe_ok` 识别采样故障。SQLite 自动探测主库卷。MySQL/PostgreSQL 远程部署时，在数据库主机监控磁盘、表空间或配额。只给代理填写其可见的实际数据库卷路径。有可用空间读数才会输出 `treesync_sidecar_free_bytes`。
- 遇到容量受压拒绝（数据面返回 `503` + 响应头 `X-TreeSync-Error: SIDECAR_CAPACITY`；控制面 `/reconcile/repair(-db)` 与 `/graph/edges/{edgeId}/*` 返回 `503` JSON 错误，配额与过期回执分别返回 `507 {"code":"REPAIR_QUOTA_EXCEEDED"}` 与 `410 {"code":"REPAIR_RECEIPT_EXPIRED"}`），先恢复故障库的数据卷空间或提高配额。增量后台从原确认点继续重试，表级修复延后并可沿用原 `repair_id`。核对容量压力解除、未确认行数回落和邻居确认追平，再对账检查业务行及删除墓碑。将 `outbox_max_retention_days` 保持为 0 可保护长时间离线邻居的历史。正值是独立的按天强清理策略，仅在确认接受历史缺口时设置。

#### 大修复任务配额和回执

- 边车额度按计划载荷与页回执预算计量，整库各表和阶段的在存计划共享父任务额度。历史缺口重建的修复按各表计划计入协调节点总量。数据库卷还需为 WAL、索引和其他数据留出空间。临时额度单独计算，同机共享节点 ID 的代理应使用同一个本地工作目录。每次建计划或复核预留单次额度，上限为节点临时额度。
- 表级修复收到 `507 REPAIR_QUOTA_EXCEEDED` 时保留原 ID。根据错误中指出的额度等待 GC、提高对应额度或恢复临时卷空间后重试。额度下调不撤销已接纳的任务。未完成或单表尚需复核的任务保留原计划。
- 默认保留完成任务的逐页回执 7 天，周期 GC 将到期回执压缩为长期保存的终态摘要。表级请求用已归档的原 ID 重试会收到 `410 REPAIR_RECEIPT_EXPIRED`。整库原 ID 保留原表集，并沿用已有子任务结果。修复新增差异应先核对当前状态，再使用新 ID。恢复或迁移协调节点时应保留边车中的任务标识。

### 4.2 高频运维 API 与探针
- **健康与主备切流探针。** `GET /healthz` 用于进程存活检查。数据面和控制台的 `GET /readyz` 同时检查在线、租约、时钟、数据库和采集状态。备机或 Binlog 暂停时返回 `503`。`db_ok: true` 表示数据库可连通，`capture.state` 和 `capture.code` 说明采集状态。
- **一键初始化边车库、13 张表与同步账号（单文件执行即就绪）**：
  - MySQL / MariaDB：`deploy/sql/init-sidecar-mysql.sql`；PostgreSQL：`deploy/sql/init-sidecar-postgres.sql`（执行前请按脚本顶部说明替换 `your_biz_db` 与密码占位符；也可直接查看 [节点上线 SOP](./08-branch-node-onboarding-sop.md) 或打开交互式文档站 **「节点上线指南」** `docs/website/onboarding.html` / `/docs/onboarding.html` 按节点角色一键生成并下载定制 `.sql` 与 `node.yaml`）。
- **GraphSync 自由多子图专属控制面 API（18 个端点；Graph 模式下旧 Tree 专属拓扑/规则/快照/整库/节点对账写接口返回 HTTP `400`，须改用以下端点）**：
  - 状态、草稿与发布：`GET /api/v1/graph/overview`、`GET /api/v1/graph/state`、`PUT /api/v1/graph/draft`（可选 `?expected_version=N`，冲突返回 `409`）、`DELETE /api/v1/graph/draft`、`POST /api/v1/graph/validate`（Tarjan SCC 静态校验）、`POST /api/v1/graph/publish/preview`、`POST /api/v1/graph/publish`（支持 `expected_version` 与内联 `draft`）、`PUT /api/v1/graph/layout`（仅存坐标/分组，零触发器重建）、`POST /api/v1/graph/convert-from-tree`（`{"publish": true|false}` 一键树转图）；
  - 节点表目录与边级运维：`GET /api/v1/graph/nodes/{nodeId}/tables`、`POST /api/v1/graph/edges/{edgeId}/trigger`（手动触发单边同步）、`/probe`（边连通探针）、`/compare`（边级 Merkle v2 对账）、`/repair`（传 `table_name` 与 `repair_mode`）、`/bootstrap`（边级快照初始化）；
  - 可复用规则模板：`GET /api/v1/graph/templates`、`POST /api/v1/graph/templates`、`DELETE /api/v1/graph/templates/{id}`（被边引用时返回 `409`）。
- **整库、Tree 与通用运维一键操作（控制台页面均已内置可视化操作）**：
  - 集群概览、网络矩阵、表目录与全网同步：`GET /api/v1/cluster/overview`、`GET /api/v1/topology/network-matrix`、`GET /api/v1/tables`（`?refresh=1` 强制刷新）、`POST /api/v1/topology/nodes/{id}/toggle`、`POST /api/v1/topology/config/sync`、`POST /api/v1/sync/trigger`、`POST /api/v1/sync/snapshot`
  - `POST /api/v1/rules/preview` 接受规则草稿。发布时可向 `POST /api/v1/rules` 提交同一草稿及查询参数 `expected_config_version`，版本已变化返回 `409`。旧 API 调用可省略该参数。
  - 规则作用域/整库初始化预览与执行：`POST /api/v1/sync/bootstrap-preview`（预览规则解析表、DDL 变更与目标列精度/长度缩窄风险）、`POST /api/v1/sync/bootstrap-db`（支持 `rule_id` 限定单规则范围、`config_version` 一致性校验、显式 `allow_narrowing` 确认、`tables` 指定子集；目标结构预检查失败会阻断对应表，`allow_narrowing` 仅放行已确认的缩窄。通过检查后按外键顺序建表并灌数，返回 `SUCCESS`/`PARTIAL_SUCCESS`/`FAILED` 与 `failed_tables` 供一键仅重试失败表）
  - 全库/单表 16 分桶双向 Merkle v2 核对与安全修复：`POST /api/v1/reconcile/compare(-db)`、`POST /api/v1/reconcile/repair(-db)`（Merkle v2 保留文本精度与 `NULL` 隔离并自动兼容 v1；`repair_mode` 支持 `MERGE_KEEP_SOURCE` / `MERGE_KEEP_TARGET` / `SOURCE_WINS`；支持任意方向互换、`repair_id` 确定性幂等重试、目标侧 CAS 保护并发直写与双向墓碑防复活，单表返回 `applied_count`/`skipped_count`/`concurrent_skipped_count`/`tombstone_protected_count`/`dlq_count`/`verified`/`verify_status`，整库返回 `total_applied_rows`/`total_skipped_rows`/`total_concurrent_skipped`/`total_tombstone_protected` 并自动级联收敛全树）
  - 立即扫描新表/新列/安全扩宽并刷新本地触发器：`POST /api/v1/schema/discover`（手工执行 `ADD/DROP/MODIFY/RENAME COLUMN` 或 `DROP+CREATE TABLE` 后调用此接口可消除 0~30s 触发器巡检窗口；即使关闭 `sync_ddl`，`trigger_outbox` 节点也会定时自动自愈本地触发器，但**删列/改名/删表/`TRUNCATE`/改主键**绝不自动全网下发，需按 [TS-DOC-16](16-ddl-audit-and-hardening.md) 规范滚动执行）
  - 查看配置发布状态与历史缺口断点重建：`GET /api/v1/topology/config/publish-status`（逐节点生效时间 `activated_at`、版本与摘要，持久跨重启保留）、`GET /api/v1/cluster/gaps`、`GET /api/v1/cluster/gaps/jobs`、`POST /api/v1/cluster/gaps/{nodeId}/{gapId}/rebuild`（可断点续跑的逐表 Merkle v2 重建，核对一致后以 `current_state_verified=true, history_complete=false` 自动核销）与 `POST /api/v1/cluster/gaps/{nodeId}/{gapId}/resolve`
  - 查看主备 HA、熔断、13 表边车治理与 5 表有界 GC、宽行超限阻塞（`blocked_oversized_events`）运行态 / 手动执行 GC：`GET /api/v1/cluster/runtime`、`POST /api/v1/gc/run`（注：HTTP Pull/Push 默认按含信封字节预算自动拆批；单条记录超出 `tuning.max_http_body_mb` 上限时阻断游标并暴露 `table_name`/`pk_value`/`event_bytes`/`max_bytes` 诊断，代理未给出大小时 `max_bytes=0`，调大上限后从原游标续传）
  - 单节点即时连通探测与配置补推：`POST /api/v1/topology/nodes/{id}/probe`（返回 `online` / `paused` / `unreachable` / `policy_restricted` 四态与 `probe_error` 诊断；节点新增、编辑与删除同步返回持久化逐节点 `publish` 配置发布回执）
  - 工作台支持按主键和游标分页：`GET/POST/DELETE /api/v1/workbench/{nodeId}/tables/{table}/rows[/{pk}]` 返回与 `rows` 同序的 `row_keys`，记录操作使用该主键字符串，超出浏览器安全范围的整数以字符串返回，长字段预览需成功加载完整记录后才能编辑（`simulate-conflict` / `inject-drift` 仅在开启 `enable_demo_endpoints` 时放行）。
  - 初始化快照只补目标库缺失的行。需要处理已有行的差异时使用一致性对账与修复。冲突仲裁使用 `POST /api/v1/conflicts/{nodeId}/{conflictId}/resolve`（`KEEP_LOCAL` / `ACCEPT_REMOTE` / `CUSTOM_MERGE`）；死信单条处置使用 `POST /api/v1/dlq/{nodeId}/{dlqId}/{retry,dismiss}`；认证与用户管理使用 `/api/v1/auth/{status,login,logout,change-password}` 与 `/api/v1/users*`。
  - 零侵入边车归属在线调拨：`POST /api/v1/ownership/assign`（传入 `node_id` / `table_name` / `pk_value` / `owner_node_id`，不改动业务表任何列，自动更新 `_sync_row_meta.owner_node_id` 并下发旧分支 `REVOKE_DELETE` 与新分支 `REPAIR_UPSERT`）
  - 冲突、死信与同步流水服务端分页与按需载荷：`GET /api/v1/conflicts`、`GET /api/v1/dlq`、`GET /api/v1/events` 统一支持 `page` / `page_size` / `node_id` / `status`(或 `op`) / `q` 服务端检索与分页（`dlq`/`events` 支持 `include_payload=0` 轻量列表，单条完整载荷按需调用 `GET /api/v1/dlq/{nodeId}/{dlqId}` 与 `GET /api/v1/events/{nodeId}/{eventId}`），并统一返回逐节点覆盖度 `coverage`（`queried_nodes`/`requested_nodes`/`missing_nodes`/`count_scope` 与 `ok|offline|timeout|policy_restricted|failed`，远端空响应或无效分页计为 `failed`，汇总只包含成功查询的节点）；批量重试待处理死信使用 `POST /api/v1/dlq/retry-all`
- **Prometheus 核心告警指标（区分控制面与数据面端点与鉴权）**：
  - **控制面 `GET :27320/metrics`**（**必须**通过 `Authorization: Bearer` 或 `X-TreeSync-Token` 携带会话令牌或 `console_metrics_token`，不支持 URL `?token=`；暴露集群聚合与按 `node` 标记的指标）：
    - `treesync_nodes_unreachable > 0`：当前控制台可观测范围内存在真实离线/不可达节点（非根节点视角下优先使用本指标或 `treesync_nodes_online < treesync_nodes_observable`，避免将 `treesync_nodes_policy_restricted` 误报为故障）
    - `treesync_conflicts_pending > 0` / `treesync_dlq_pending > 0` / `treesync_open_history_gaps > 0`：存在待处理人工冲突、死信或持久化历史缺口
    - `treesync_outbox_backlog_rows > 50000` / `treesync_outbox_seq` / `treesync_events_applied_total` / `treesync_gc_pruned_total{table="outbox|applied|conflicts|dlq|row_meta_tombstones"}`
    - `treesync_node_is_leader` / `treesync_ha_fencing_term` / `treesync_bastion_fallback_total` / `treesync_ws_frames_sent_total`
    - **GraphSync 专属指标**：`treesync_graph_edges_total`、`treesync_graph_edges_active`、`treesync_graph_subgraphs_total`、`treesync_graph_edge_ws_connected{edge,source,target,status}`、`treesync_graph_edge_push_cursor{edge}`
  - **数据面 `GET :27310/metrics`（及 `/api/v1/sync/metrics`）**（内部端口**免令牌/HMAC 鉴权**，生产务必通过内网防火墙或数据面 mTLS `tls.client_auth: true` 隔离；全部带 `{node="<id>"}` 标签）：
    - 节点核心状态使用单节点指标名：`treesync_node_online`、`treesync_node_leader`、`treesync_gc_outbox_backlog_rows`、`treesync_node_outbox_seq`、`treesync_node_applied_total`、`treesync_node_pending_conflicts`、`treesync_node_pending_dlq`
  - **双平面共享指标**（控制面与数据面均暴露）：
    - `treesync_db_pool_open_conns` / `treesync_db_pool_in_use_conns` / `treesync_db_pool_wait_total` / `treesync_apply_shards_in_use`
    - `treesync_outbox_ring_hits_total` / `treesync_outbox_ring_misses_total` / `treesync_ws_dedup_skipped_total` / `treesync_tunnel_dropped_events_total` / `treesync_circuit_breaker_open_peers` / `treesync_reconcile_drift_total`
    - `treesync_schema_extra_cols_dropped_total` / `treesync_raw_capture_paused_no_rules` / `treesync_raw_capture_unmatched_discarded_total`
    - 9 项边车积压与容量指标（`WriteSidecarMetrics`）：`treesync_outbox_backlog_sample_ok`、`treesync_outbox_unconfirmed_rows`、`treesync_outbox_oldest_unconfirmed_seconds`、`treesync_outbox_backlog_warning`、`treesync_sidecar_capacity_probe_ok`、`treesync_sidecar_capacity_pressure`、`treesync_outbox_capacity_blocked_peers`、`treesync_sidecar_free_bytes`、`treesync_sidecar_capacity_failures_total`

### 4.3 配置发布、缺口重建与修复重试

- **滚动更新零丢数要点（详见 [TS-DOC-17](17-release-zero-loss-audit-and-hardening.md)）**：① 发版前执行 `serve --check-config` 并确认无待处理历史缺口或大表初始化任务；② 未开启 `tuning.enable_leader_lease` 时单节点必须等旧进程完全排空退出再启动新进程（严禁新旧重叠双活）；③ 推荐先升级集团再滚动升级分公司与站级；④ 业务含 `ADD COLUMN` 且使用 `IGNORE_EXTRA_COLS` 时，先在所有节点完成加列并调用 `POST /api/v1/schema/discover` 刷新触发器后再上线写新列代码（若发版后 `treesync_schema_extra_cols_dropped_total` 增长，补齐目标列后 ≤3s 自动恢复并用 Merkle 对账补齐窗口内缺失列）。
- 增量推送收到 `503` 且响应头 `X-TreeSync-Error` 为 `LOCAL_CAPTURE_BACKLOG` 时，接收端正在消化本地原始变更。对端按原位点重试。持续出现时排查接收端写入速率、CDC 和数据库负载。
- 共享同一数据库的主备升级采用受控交接，保留业务表、边车和位点的配套备份。单机启动及热备晋升时恢复 HLC 上界。使用旧构建回退后，应在再次交接前核对持久化版本与位点。
- Binlog 报 `persisted binlog checkpoint cannot be verified` 或 `binlog source identity changed` 时，保留边车中的 `binlog_checkpoint` 和日志中的预期、实际实例身份。核对访问地址、日志范围及备份，恢复原源库后重启采集。同源日志已清理时，按缺口记录对账重建。
- 升级期间保持连接到原源库，让新版先为旧位点补齐实例身份。MySQL 对照 `server_uuid`。MariaDB 对照 `server_uid`，缺少该变量的版本须保持 `hostname`、`port` 和 `server_id` 组合稳定并在实例之间区分。计划换主或重置日志前，保留业务库、边车与日志证据，先核验事务连续性。
- 收到 `503 CDC_UNAVAILABLE` 时，对端保留原同步位点。`BINLOG_RECONNECTING` 表示采集器仍在尝试同源重连。`BINLOG_SOURCE_CHANGED` 时核对业务库和租约池的访问地址及实例身份，区分连接池错指与采集流接入异源。采集流已因异源停止时，恢复原源后重启采集进程。手动触发在预检阶段收到该错误时可沿用原请求 ID。
- 在控制台点全网同步（`POST /api/v1/sync/trigger`，Tree/Graph 双模均适用）时，`status: "incomplete"` 表示仍有节点/边未完成本轮操作。通过响应的 `errors` 和相应节点的 `/readyz` 核对具体原因。
- `BINLOG_HISTORY_CHANGED` 表示同实例的日志内容或事务边界与采集记录不一致。保留位点与两份日志，核查日志重置或备份恢复记录。找到匹配的原日志后可恢复并重启。所需历史无法恢复时，在备份恢复演练中核对源端、目标端及墓碑，重新建立同步基线。
- 单活 MySQL 或 MariaDB 节点可在 YAML 顶层设置 `binlog_recovery_watermark_path: /var/lib/treesync-recovery/hq.sqlite`。将文件放在源数据库备份之外的持久卷，并给运行账号写入其父目录的权限。停机后在可信的当前库上运行 `treesync serve --config node.yaml --init-binlog-recovery-watermark` 创建文件，再按原命令启动。首次订阅成功后绑定源位点。该选项适用于 `mysql_binlog`，与 `tuning.enable_leader_lease` 互斥。
- 遇到 `BINLOG_RECOVERY_WATERMARK_MISMATCH` 或 `BINLOG_RECOVERY_WATERMARK_UNAVAILABLE` 时，保留文件与业务库日志，核对挂载、权限、源实例和备份日期。恢复与独立水位一致的源库后再启动。初始化命令会拒绝覆盖已有文件。水位文件丢失时，应先验证恢复水位，避免直接对回退后的数据库重新初始化。
- 原生 MySQL 且 `gtid_mode=ON` 时，`binlog_checkpoint` 可包含 `mysql_gtid_set`，对应最后一笔完整确认的事务。升级后若旧位点缺少该字段，等到正常日志轮转并处理下一笔完整业务事务后再核对。计划换主时还须检查替换库是否追平、所需日志是否保留、是否存在额外事务和未解决的历史缺口。运行中的节点继续使用已核验的源实例和文件位点。
- 单活 MySQL 节点可在独立恢复水位已启用、`mysql_gtid_set` 已保存后，在 YAML 顶层配置 `mysql_binlog_gtid_event_keys: true` 并重启。通过 `binlog_checkpoint.gtid_keys_after` 确认已启用。首次启动缺少经验证的 GTID 确认点时，等待正常轮转和完整事务确认后再重启。启用边界随独立水位持久保存，删除 YAML 开关也继续生效。启用后应使用支持此字段的版本和同一份独立恢复水位。
- 遇到 `BINLOG_GTID_KEY_UNVERIFIED` 时，保留原位点和水位文件，检查订阅连接的 `gtid_mode`、Binlog 范围和事务证据。所需日志无法恢复时，先在受控恢复中对账并建立新基线。生产节点仍须接入已绑定源，换主不能仅通过修改连接地址完成。

- 在线初始化前确认源与目标均已升级。推送发现下级目标配置滞后时会尝试下发一次会话配置，再重试原页。源端每节点可同时开启两个读取会话，每个最长三分钟。遇到 `SNAPSHOT_EXPIRED` 或 `SNAPSHOT_CONFIG_CHANGED` 时，核对链路和配置后重新开始该表。初始化只补缺失行，分页期间的新变更由原位点继续同步。整库报告按表列出已提交页的行数及错误。
- 规则页以每个节点的生效回执为准。待确认或失败时，查看该节点的实际版本与原因，再重推同一配置。升级涉及行过滤或归属规则的节点时，先完成接收端升级，再发布收紧规则。同步完成后在接收节点核对迁入和撤回结果。
- `POST /api/v1/cluster/gaps/{nodeId}/{gapId}/rebuild` 支持 `max_pages_per_run` 和 `max_tables_per_run`。继续请求同一个缺口即可续跑。源和目标必须与缺口记录的链路一致。无对端的 Binlog 缺口在有多个邻居时保持待处理，逐条核对受影响链路后可人工核销。自动核销前会核对受影响表及目标确认游标，逐事件历史仍标记为 `history_complete=false`。仅存在于目标的行默认保留，需由业务确认权威来源后选择 `SOURCE_WINS` 或人工裁决。
- 单表或整库修复请求应在发送前设置 `repair_id`。响应超时或返回 `VERIFY_FAILED` 后使用相同 ID 和参数继续。已完成的 `NOOP` 会返回原核对结果，处理之后新增的差异需要新的 ID。MySQL 修复遇到唯一键冲突时可在死信中定位对应业务行。控制台在当前会话保留任务 ID。
- `POST /api/v1/reconcile/repair` 可传入 `max_pages_per_run` 和非空 `repair_id`，每次推进指定页数。返回 `REPAIR_PENDING` 时，`pending_count` 为剩余操作数，`pages_processed` 为本次推进的页数。使用原 ID、表、节点方向和模式，在同一协调节点或共享边车的主备上继续。完成后的重试只复核原任务。`rows_truncated` 表示逐行回执为有限预览，总数仍完整。
- 未完成任务的操作页和已完成页的精简回执保存在协调节点的边车配置表。建计划与交互式分页对账优先使用 `tuning.repair_temp_dir`（未配置时回退系统临时目录）。升级后的分页任务应由新版协调节点继续执行。复核报告出现剩余差异时，可通过分页对账查看完整行内容。
- 升级前含歧义的复合键删除事件需要完整主键镜像。缺失镜像的事件进入死信，请依据源库或业务归档确认键值后处理。

- SQLite 报 `database or disk is full (13)` 时，检查目标数据库目录及 WAL 使用量，释放空间或扩容。恢复写入后沿持久位点重试，并核对业务行、回执与删除墓碑。恢复备份时将业务表、边车及位点恢复到同一备份边界，同时确认源端仍保有所需历史。存在缺口时按链路对账重建。
- 恢复后收到 `409 OUTBOX_REPLAY_GAP` 时，在控制台查看恢复节点名下的缺口、源节点和待核对的序号边界。保留原拉取位点，运行该链路的断点重建。当前数据核对通过后才恢复拉取，已清理历史仍保留为不完整。升级前缺少清理证据且无法证明历史完整时，系统要求核对基线。在仅推送且没有持久拉取确认的链路上，启动恢复节点前先核对完整基线。
- 已通过人工对账或一致快照建立基线时，可以调用缺口核销接口，提交 `note`、读取到的 `expected_revision` 和 `history_complete: false`。修订号变化时重新读取并核对最新缺口。
- 新版节点之间按行流式传输差异桶。远端单行仍受响应帧限制。发起节点的 `tuning.repair_temp_dir`（未配置时回退系统临时目录）需容纳源端匹配索引和差异报告文件。滚动升级回退旧接口时沿用旧版桶响应限制，缺口核验失败时保留缺口待复核。
- 暂停显式表规则后，仍可发起只读对账检查差异。
- 控制台单表和整库对账默认按页显示差异。直接调用 `POST /api/v1/reconcile/compare` 或 `/compare-db` 时传入 `"paged": true` 使用同一路径。响应给出 `difference_counts`、分桶摘要和有差异表的 `detail_id`。旧版全量响应仍可通过省略 `paged` 获取。
- 使用 `GET /api/v1/reconcile/reports/{id}?table=表名&page=1&page_size=20&kind=0&q=主键片段` 分页，每页最多 100 行。`kind` 取 `0` 全部、`1` 缺失、`2` 不一致、`3` 独有。宽行通过 `GET /api/v1/reconcile/reports/{id}/rows/{row}?table=表名` 查看。读取明细与生成报告需具备 `admin` 或 `operator` 角色（只读 `viewer` 无权访问明细）。
- 单份明细文件上限 1 GiB，已发布文件共限 2 GiB 或 16 份，最多保留 15 分钟。可用 `DELETE /api/v1/reconcile/reports/{id}` 释放。过期、被回收或控制面切换后读取返回 `410`，需在当前控制面重新对账。报告容量之外需为正在生成的报告和主键匹配索引预留磁盘空间。

#### MySQL 8.4 受控切换采集模式

在业务停写窗口排空旧采集队列，核对源 Outbox 与下游确认位点，再停止旧代理。首次从 `trigger_outbox` 切到 `mysql_binlog` 时，核对该节点没有旧 Binlog 确认点，由 DBA 下线纳管表的 TreeSync 采集触发器。更新启动 YAML 与配置版本，等原生采集状态为 `streaming` 后做验证写入并确认增量。切回触发器前同样停写排空，由触发器模式启动并验证安装及采集。已存在的 Binlog 位点应保留。再次切入原生采集前，须核对位点到切换点之间的事务覆盖和去重边界。

#### MySQL 8.4 离线换源预检

1. 单活节点须使用独立恢复水位，并确认启用 GTID 行事件键后至少有一笔业务事务已完整入队。停掉 TreeSync，将两库分别配置为持久 `super_read_only`，清除冲突的持久设置 `read_only=OFF`。异步复制追平后停止复制通道。带通道的实例须启用 `skip_replica_start`，避免重启自动恢复复制写入。两库须保留 ROW/FULL 及复制日志，使用无过滤复制。 [MySQL 持久系统变量](https://dev.mysql.com/doc/refman/8.4/en/persisted-system-variables.html) · [复制启动选项](https://dev.mysql.com/doc/refman/8.4/en/replication-options-replica.html#sysvar_skip_replica_start)
2. 为两个实例分别准备直连配置。两份 YAML 使用同一节点 ID、业务库、边车 schema 和水位文件地址。账号需读 Performance Schema、边车和 Binlog 状态，原库还需具备读取复制日志的权限。运行 `treesync binlog-handoff --config source.yaml --replacement-config replacement.yaml --replacement-uuid <UUID>`。命令复验两库连接与 GTID，结果 `verified` 表示预检通过，采集仍处于离线状态。
3. 命令中断或替换库未通过时，修正原因后以同一 UUID 重试。预检期间继续核对未处理的历史缺口。如决定恢复原库，在发出替换库检查点写入前运行 `treesync binlog-handoff --config source.yaml --abort`，再由 DBA 恢复原库写入并按原配置启动。

#### MySQL 8.4 单活接管提交

1. 核对替换库完整复制了业务和同步边车，并保持两库停写。在同一预检命令追加 `--replacement-log <文件名>`。指定替换库中包含对应确认事务的日志文件。命令扫描实际提交位置并比对两库未确认的行变更和列顺序，成功时返回 `staged`。待采日志中存在 DDL 或未受支持的事件时，保留原库继续处理这些历史，再重新准备。
2. 保持原库围栏和替换库持久 `super_read_only=ON`。隔离替换库的其他有权写入的管理会话，由 DBA 仅在写检查点期间将替换库运行时 `super_read_only` 设为 `OFF`，并保持 `read_only=ON`。替换库检查点使用 InnoDB 并设置 `innodb_flush_log_at_trx_commit=1`。以具备该窗口写权限和受限会话变量权限的临时管理账号，在预检命令追加 `--commit`。仅替换库本地采集检查点在这次受控会话内写入。 [MySQL 会话 Binlog 开关](https://dev.mysql.com/doc/refman/8.4/en/set-sql-log-bin.html)
3. 提交中断时继续运行相同的 `--commit`（所有 `binlog-handoff` 子操作均支持 `--timeout`，默认 `5m`；若替换库已完成发布则旧源库已下线仍可续跑收尾），沿用原冻结集合和替换库 UUID。收到 `committed` 后，DBA 按接管计划开放替换库并使用替换库配置启动，核对 `/readyz`、Outbox 和下游确认。保留独立水位及旧库围栏，后续如需回切，应以实际运行的源库重新准备一轮接管。

#### MySQL 主备连接池恢复

- 启用 `tuning.enable_leader_lease` 的 MySQL 节点使用同一物理实例和元数据 schema 提供业务连接与租约连接。升级使用非 UTC 会话时区的旧代理时，先通过正常停机释放旧租约。升级后的代理在原实例上核验租约，持久记录 `mysql_ha_source` 可用于核对来源。
- 遇到源身份不一致时，核对两个池的真实目标和实例标识。恢复两路连接到记录中的源，再检查 `/readyz` 和租约任期。另一代理接任后，旧任期的请求需要重新获取领导授权。
- 一套租约的范围由已绑定的 MySQL 实例决定。计划切换 MySQL 实例时，使用下述授权接管流程。

#### MySQL 8.4 主备跨实例接管

1. 在原库让支持源身份围栏的代理登记 `mysql_ha_source`。停掉原代理并释放租约，或等待租约到期。如果尚未建立 GTID 确认点，按单活流程使用独立水位和 GTID 事件键先建立确认边界。协调命令仍使用两份离线配置和一个独立水位文件。
2. 保持原库持久停写、目标库完整复制同一节点的边车，沿用 `--replacement-log` 和 `--commit`。包含租约迁移的报告返回 `lease_term_floor`。中断后使用同一组参数继续 `--commit`。目标授权处于待发布时，两个池连到目标也无法取得租约。
3. 收到 `committed` 后，保持旧库围栏。使用支持本节接管协议的代理及指向替换库的 MySQL Binlog 运行配置，启用 `tuning.enable_leader_lease`，移除本地 `binlog_recovery_watermark_path` 和启动用的 `mysql_binlog_gtid_event_keys`。已迁移的检查点会继续使用 GTID 事件键。保留协调文件以复核回执，检查两个池的实例身份、租约任期和 `/readyz`。

### 4.4 生产认证、账号权限与传输安全

控制面使用边车库持久化账号密码登录（`_sync_users` / `_sync_sessions`），不再使用静态密钥令牌。首次初始化边车库时自动创建默认管理员账号（默认 `admin` / `Admin@123`，可通过下方 YAML 字段覆盖初始值），首次登录及管理员重置密码后均强制修改密码。Docker 样例从 `TREESYNC_CLUSTER_SECRET` 读取集群数据面密钥，宿主端口默认绑定本机。

```yaml
# 1. 集群 HMAC 零停机密钥轮换（先滚动发布新旧双密钥，全网切换完毕后移除 previous_cluster_secret）
cluster_secret: "${TREESYNC_SECRET_NEW}"
previous_cluster_secret: "${TREESYNC_SECRET_OLD:-}"     # 可选：滚动轮换期间同时接受旧密钥签名

# 2. 控制面账号登录与 Prometheus 采集认证（严格仅支持 Authorization: Bearer / X-TreeSync-Token 请求头，禁止 URL ?token=）
console_admin_username: "${TREESYNC_ADMIN_USERNAME:-admin}"  # 可选：首次空库自动创建的默认管理员用户名（默认 admin）
console_admin_password: "${TREESYNC_ADMIN_PASSWORD:-}"       # 可选：首次空库初始密码（留空默认 Admin@123，首次登录强制改密）
console_session_ttl_hours: 24                                # 可选：登录会话有效期（小时，范围 1~720，默认 24）
console_metrics_token: "${TREESYNC_METRICS_TOKEN:-}"         # 可选：专用 Prometheus 采集令牌（最小权限，仅允许 GET/HEAD /metrics）
cors_allowed_origins: ["https://ops.example.com"]            # 可选 CORS 来源白名单（留空默认 "*"）
enable_demo_endpoints: false                                 # serve 模式默认关闭 inject-drift / simulate-conflict

# 2b. 数据面管理写防重放时间窗（默认 300 秒 / 5 分钟，范围 30~3600；业务 /push、/pull 仍保留 ±24h 离线追平窗口）
tuning:
  admin_write_max_skew_sec: 300
  admin_write_allow_legacy: false  # 滚动升级期间才临时允许旧版管理写请求

# 3. 可选数据面（含 wss://）与控制面 HTTPS / mTLS 加密（YAML 环境变量采用 AST 标量安全展开，注释行不触发校验、特殊字符密码原样保真）
tls:
  enabled: false
  cert_file: "/etc/treesync/tls/node.crt"
  key_file: "/etc/treesync/tls/node.key"
  ca_file: "/etc/treesync/tls/ca.crt"                  # 配置后可开启 client_auth: true 数据面双向 mTLS
  client_auth: false                                   # 仅约束数据面节点间 mTLS；控制面默认允许浏览器/反代常规 HTTPS 访问
  console_client_auth: false                           # 如需控制面同时要求浏览器/反代提供客户端证书，显式设为 true
  verify_peer_identity: false                          # true=强校验 mTLS 客户端证书 CN/SAN 与 X-TreeSync-Node 一致
  # insecure_skip_verify: false                        # 仅限自签测试环境；生产请配置 ca_file
```

- **SSH 跳板机与内置 `treesync bastion` 加固**：客户端节点可配置 `bastion.known_hosts_path` 或 `bastion.host_key_fingerprint` 校验主机指纹；内置跳板机默认启用目标白名单 fail-closed（生产须传 `--allow-targets`，仅测试可显式传 `--allow-any-target`），完整启动示例：`TREESYNC_BASTION_PASSWORD='...' ./treesync bastion --listen :2222 --user jumpuser --allow-targets "10.10.1.10:27310,group-hq:*" --host-key /etc/treesync/bastion_ed25519`。
- **三角色权限（RBAC）与用户管理**：
  - `admin`（系统管理员）：拥有全量集群运维与「用户与权限管理」（`/api/v1/users*`）独占权限，可新增/编辑/禁用/删除用户、重置密码与解除登录锁定（内置防自删与最后一位启用管理员保护）；
  - `operator`（运维操作员）：可执行同步触发、节点/规则配置、工作台、冲突仲裁、对账修复与死信处理，无权访问用户管理；
  - `viewer`（只读观察员）：仅可只读查看集群概览、拓扑、节点、规则、工作台、冲突/死信/流水及 `/metrics`，禁止一切写操作、用户管理及对账明细下载。
- **登录安全保护**：密码采用 `bcrypt` 加盐哈希（按 UTF-8 字符数 ≥8 且 ≤72 字节），单 IP 每分钟限流 30 次登录请求（IPv6 按 `/64` 归一，有界 16,384 IP），同账号并发登录按用户名串行化防 TOCTOU 绕过，连续输错 5 次自动锁定 15 分钟（可等待自动过期或由管理员一键解锁）；会话绝对生命周期上限为 `max(7 天, console_session_ttl_hours)`，禁止管理员调用重置接口重置自身密码；禁用、降权、重置密码或删除账号会立即吊销该用户的全部活跃会话。旧配置中的 `console_token` / `console_readonly_token` 字段已废弃并自动忽略。
- **HTTP 安全边界与 SSH 跳板机凭据策略**：控制面默认下发 `X-Content-Type-Options: nosniff`、`X-Frame-Options: DENY`、`Referrer-Policy: no-referrer` 及 `/api/v1/*`、`/metrics` 的 `Cache-Control: no-store`；节点 `endpoint` 严格校验仅允许 `http(s)://host[:port]`。通过 REST API 或 Web 控制台配置 SSH 跳板机时禁止提交服务器本地路径（`private_key_path` / `known_hosts_path`），须使用内联 `private_key_pem` 与 `host_key_fingerprint`（本地密钥/known_hosts 文件路径仅可在节点本机 YAML 中声明）。
- **监控凭据**：Prometheus 抓取控制面 `:27320/metrics` 推荐通过 `Authorization: Bearer` 请求头使用专用最小权限 `console_metrics_token`（该令牌仅放行 `GET/HEAD /metrics`，访问任意 `/api/v1/*` 均返回 `403`）；数据面 `:27310/metrics` 无令牌校验，须依托内网防火墙或数据面 mTLS 隔离。
- **滚动升级**　先确认节点校时。在仍需接收旧版管理请求的新版节点上临时启用 `tuning.admin_write_allow_legacy`。新版可以向旧节点发送使用原 HMAC 验证的请求。全网升级后关闭兼容开关，验证配置下发和快照初始化。兼容期间，旧客户端的同一签名可去重。
- **管理操作结果不明**　收到 `REQUEST_IN_FLIGHT` 或 `REQUEST_OUTCOME_UNKNOWN` 时，先核对对应节点的配置版本或业务操作结果，再决定是否发起新操作。已确认的回执和未确认的占位都保存在共享边车库。
- **环境变量安全展开与严格 YAML 校验**：YAML 加载启用严格字段白名单（`KnownFields`），未知或拼写错误的配置键会在启动与 `--check-config` 时直接报错；仅展开显式 `${VAR}` 或 `${VAR:-默认值}`，数据库密码中的普通 `$` 字符（如 `Pass$123!`）不会被误解析；`tls.console_client_auth: true` 可独立于 `tls.client_auth` 强制要求控制面提供受 `ca_file` 信任的客户端证书（需同时开启 `tls.enabled: true`）。
- **零手工数据库升级**：升级新版二进制重启 `treesync serve` 时，自动通过 `_sync_schema_migrations` 幂等补齐新增边车表（如 `_sync_leader_lease`、`_sync_users`、`_sync_sessions`）与 GC 索引，无需 DBA 手工执行变更 SQL。

---

## 5. 常用验证与发布门禁命令

```powershell
# 1. 日常开发快跑（在 backend 目录执行，建议 Go 1.27.5）
cd backend; go test -count=1 ./cmd/... ./internal/...

# 2. 回到仓库根目录，跑真实七库矩阵、DOC-11 真库回归和 Binlog 清理专项
.\scripts\run-db-matrix-e2e.ps1

# 3. 真实 16 容器 4 级树形 + HA 主备 + SSH 跳板机集群回归（可指定 -CandidateImage）
.\scripts\run-docker-e2e.ps1 -SkipFrontend

# 4. 真实 21 容器异构多库 GraphSync 全场景 + 混沌 + 高并发压测（MySQL 8.4/8.0 + MariaDB 11.4 + PG 17 + SSH 跳板机 + 3 隔离网段）
.\scripts\run-graph-docker-e2e.ps1

# 5. MySQL 8.4 GTID 离线换源交接（binlog-handoff）专项探针
.\scripts\run-gtid-recovery-probe.ps1

# 6. 一键执行全量 6 阶段发版门禁（Linux -race + 前端产物 + 树形集群 + GraphSync 多库压测 + 漏洞扫描 + 七库矩阵）
.\scripts\run-release-gate-e2e.ps1
```

- 修改现有节点的采集模式需排空旧采集队列，更新节点启动 YAML 与配置版本并重启。MySQL 5.6 的旧 TIMESTAMP 触发器需在停写窗口重建。
- 数据面按生效拓扑授权，跨信任域部署时启用逐节点 mTLS 身份绑定。
- 报告和分阶段日志默认写入 `backend/bin/release-gate-*`，也可指定 `-ReportDir`。全部必跑项通过为 `VERIFIED`（退出 0），验证失败为 `FAILED`（退出 1），使用跳过开关只跑部分检查为 `INCOMPLETE`（退出 2）。集群和数据库子脚本可用 `-LogDir` 指定日志目录。
- 集群测试使用本次构建的候选镜像，报告记录镜像 ID、平台、前端压缩包 SHA-256、固定源码归档与文件清单摘要。门禁对候选二进制执行 govulncheck。单独复测镜像可传 `-CandidateImage`。矩阵使用脚本创建的本机临时数据库，测试后自动清理。若 Docker 中仍有同名测试容器，请先按上次输出的命令清理，或在专用测试主机运行。
- 生产晋级还需在对应环境验证原生二进制与实际反向代理，覆盖新旧节点滚动升级、恢复演练和灰度监控。晋级时核对产物标识，复用已验证的候选产物。
