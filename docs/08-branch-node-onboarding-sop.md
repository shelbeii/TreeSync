# TreeSync 新分公司节点手动上线操作手册（SOP）

> **适用版本**：TreeSync v1.4.5（兼容 Tree 模式与 GraphSync 多子图自由编排模式）  
> **适用场景**：集团级（L0）节点已稳定运行，需在线接入一台新的**分公司级（L1）**节点（支持同构 MySQL/MariaDB 或异构 PostgreSQL，支持全新空库初始化或已有存量库双向安全合并，全程零停机）；如集群运行在 **GraphSync 自由多子图模式（`mode: "graph"`）**，见下方各步骤中标注的「GraphSync 模式」指引。  
> **交互式生成器**：如需上线任意层级节点（L0 集团 / L1 分公司 / L2 站级 / L3+ 子站 / GraphSync 独立节点）并一键下载定制 SQL 与 `node.yaml`，可直接打开 [docs/website/onboarding.html](./website/onboarding.html)（或控制台「节点与网络配置 → 上线步骤与 SQL」）。

---

## 一、上线前准备清单

请先向现场运维与 DBA 确认以下信息并填写对照表：

| 准备项 | 示例值（按实际替换） | 说明与注意事项 |
| --- | --- | --- |
| **新分公司节点标识 (`node_id`)** | `branch-zz` | 全网唯一英文/数字标识（**禁止含 `/`、`\|`、`\` 或空格**），**本地 `node.yaml` 与集团控制台必须完全一致** |
| **新分公司显示名称** | `郑州分公司 (41.68.18.100)` | 控制台展示名称，建议附带 IP 便于识别 |
| **分公司服务器 IP** | `41.68.18.100` | 集团可访问的内网/专线 IP |
| **集团根节点标识 (`group node_id`)** | `group-hq` | **必须与集团真实 `node_id` 一致**；数据面对配置下发严格按本地祖先链鉴权，不一致会返回 `403` |
| **数据面端口 (`listen_addr`)** | `27310` | 节点间同步、反拨隧道、快照、对账及本机 `/readyz` 探针端口（**集团需能单向访问此端口**） |
| **控制面端口 (`console_addr`，按需)** | `27320`（默认建议关闭） | 仅在本节点独立部署 Web 控制台或需控制面 REST API 时开启；若开启，首次启动会初始化本机 `admin / Admin@123`，须改密并收口防火墙 |
| **集群共享密钥 (`cluster_secret`)** | `${TREESYNC_CLUSTER_SECRET}` | 全网 HMAC-SHA256 双向认证密钥（推荐经环境变量注入、≥16 位随机串），不一致返回 `401 Unauthorized` |
| **分公司业务库连接 (DSN)** | `treesync:${TREESYNC_DB_PASSWORD}@tcp(127.0.0.1:3306)/biz_db?...` | 仅保存在分公司本机 `node.yaml`，**绝不会上传或泄露给其他节点**（如复用本机已有环境文件，保持变量名与 `node.yaml` 一致即可） |
| **独立边车库 (`meta_db`)** | `treesync_meta`（推荐） | 将 **13 张** `_sync_*` 边车表隔离到独立库/Schema，保持业务库零新增表 |
| **数据变更捕获方式 (`capture_mode`)** | `trigger_outbox`（默认）或 `mysql_binlog` | 支持跨节点混用（如集团用 Binlog，分公司用触发器） |
| **与集团的通信方式 (`transport_mode`)** | `reverse_ws_tunnel`（首选） | 集团主动反拨分公司 `:27310` 建立全双工隧道，**免跳板机、免开集团入站端口** |
| **业务归属编码 (`biz_codes`，选填)** | `3313, 325` | 绑定该节点的部门/机构/标段编码，配合 `LOOKUP` 维度查表规则实现全库零手工映射路由 |

### 网络、时钟与数据库前置核查
- **核心同步必需（仅 1 条单向策略）**：允许 **集团服务器 → 新分公司 `TCP 27310`**（`reverse_ws_tunnel` / `parent_pull_push` 均无需分公司反连集团）。跨公网或跨信任域部署请参考 [TS-DOC-04](./04-operations-manual.md) 开启 `tls` / mTLS（节点地址改为 `https://`）。
- **下属站级接入（后续挂站时）**：允许 **新分公司 ↔ 下属站级 `TCP 27310`**（站级开启容灾旁路时另允许 **集团 → 站级 `TCP 27310`**）。
- **可选（如在分公司本地部署管理前端）**：允许运维终端访问新分公司 `TCP 27330`（推荐 Nginx 同源反代至 `127.0.0.1:27320`，免直接对外暴露 `27320`）。
- **NTP 时钟校验**：确保集团与分公司系统时间偏差 **< 5 分钟**（配置推送、初始化等数据面管理写默认校验 `±5 分钟` 防重放窗口，超时返回 `401 REQUEST_EXPIRED`；日常 `/push`/`/pull` 同步容忍 `±24 小时`）。
- **多点双向写入主键防撞与时区**：若存在多点同时写入的自增整型主键表，上线前须为各节点设置互不重叠的 `auto_increment_increment` + `auto_increment_offset`（或改用 UUID / 雪花 ID / 业务唯一键）；旧版 MySQL/MariaDB 建议显式设置会话 `time_zone='+00:00'`。

---

## 二、步骤 1：一键执行 SQL 准备边车库、13 张表与专用用户

仓库已提供**单文件一键初始化 SQL**（一次性完成「建独立边车库 `treesync_meta` + 建 **13 张**带注释的 `_sync_*` 表与 32 槽位 + 建 `treesync` 用户并最小授权」），全程幂等，直接执行即可；也可直接打开交互式 [节点上线指南](./website/onboarding.html)（或 `/docs/onboarding.html`）一键下载定制版 `.sql` 与 `node.yaml`：

- **MySQL 5.7+ / 8.0 / 8.4 / 9.x / MariaDB 10.2+**：[deploy/sql/init-sidecar-mysql.sql](../deploy/sql/init-sidecar-mysql.sql)（替换脚本中 `your_biz_db` 与密码后直接 `mysql -uroot -p < init-sidecar-mysql.sql` 执行即可）
- **MySQL 5.6（`innodb_large_prefix=OFF`）**：执行 `./treesync init-db --driver mysql56 --meta-db treesync_meta --print-sql > init-mysql56.sql` 生成适配 767B 索引长度上限的 **13 表 DDL**，避免 `Error 1071`（注：`--print-sql` 仅输出建库/建表 DDL 及注释版 `GRANT` 示例，DBA 仍须手工执行 `CREATE USER`（注意 MySQL 5.6 不支持 `IF NOT EXISTS`）、`GRANT`/`FLUSH PRIVILEGES` 及 `trigger_outbox` 所需的 `log_bin_trust_function_creators = 1`）。
- **PostgreSQL 10 ~ 17+**：[deploy/sql/init-sidecar-postgres.sql](../deploy/sql/init-sidecar-postgres.sql)（替换密码并按注释授予业务表属主角色后直接 `psql -U postgres -d your_biz_db -f init-sidecar-postgres.sql` 执行即可）

### （备选）手工分步核对要点

#### 方式 A：MySQL 5.7+ ~ 9.x / MariaDB 10.2+

```sql
-- 1. 创建独立边车元数据库（推荐，与业务库隔离）
CREATE DATABASE IF NOT EXISTS `treesync_meta` DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

-- 2. 创建同步专用账号（请替换为强密码与实际业务库名 biz_db）
CREATE USER IF NOT EXISTS 'treesync'@'127.0.0.1' IDENTIFIED BY '请替换为强密码';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, INDEX, REFERENCES, TRIGGER
  ON `biz_db`.* TO 'treesync'@'127.0.0.1';
GRANT ALL PRIVILEGES ON `treesync_meta`.* TO 'treesync'@'127.0.0.1';

-- 3A. 刷新权限后，使用默认 trigger_outbox 模式且 MySQL 开启 Binlog 时确保开启：
FLUSH PRIVILEGES;
SET GLOBAL log_bin_trust_function_creators = 1;
-- （建议同步写入 my.cnf [mysqld] 段，防止重启失效；云 RDS 无 SUPER 权限时已在上方先完成 FLUSH PRIVILEGES）

-- 3B. 如选择零触发器的 mysql_binlog 模式，额外授予复制权限：
-- GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'treesync'@'127.0.0.1';
-- FLUSH PRIVILEGES;
```

> **快速校验**：
> - `trigger_outbox` 模式检查：`SHOW VARIABLES LIKE 'log_bin_trust_function_creators';`
> - `mysql_binlog` 模式检查：`SHOW VARIABLES WHERE Variable_name IN ('log_bin','binlog_format','binlog_row_image','binlog_row_metadata','server_id');` —— **必须** `log_bin=ON`、`binlog_format=ROW`、`binlog_row_image=FULL`（不满足时首次启动会回退到触发器模式）；MySQL 8.0.1+ 推荐开启 `binlog_row_metadata=FULL`，并确保 `binlog_expire_logs_seconds` 大于最大停机维护窗口。

#### 方式 B：PostgreSQL 10 ~ 17+（异构接入）

```sql
-- 1. 创建同步专用账号与独立边车 Schema（属主设为 treesync）
CREATE ROLE treesync WITH LOGIN PASSWORD '请替换为强密码';
GRANT CONNECT ON DATABASE your_biz_db TO treesync;
CREATE SCHEMA IF NOT EXISTS treesync_meta AUTHORIZATION treesync;
ALTER SCHEMA treesync_meta OWNER TO treesync;

-- 2. 授予同步账号对业务 Schema（默认 public）与边车 Schema 的读写/触发器/序列权限
GRANT USAGE, CREATE ON SCHEMA public TO treesync;
GRANT SELECT, INSERT, UPDATE, DELETE, REFERENCES, TRIGGER ON ALL TABLES IN SCHEMA public TO treesync;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO treesync;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE, REFERENCES, TRIGGER ON TABLES TO treesync;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT USAGE, SELECT ON SEQUENCES TO treesync;
GRANT ALL PRIVILEGES ON SCHEMA treesync_meta TO treesync;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA treesync_meta TO treesync;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA treesync_meta TO treesync;
-- 重要（必读）：PostgreSQL 的 trigger_outbox 首次安装触发器即会执行 DROP TRIGGER IF EXISTS
-- （后续规则变更/下线及 sync_ddl 扩表亦然），在 PG 中要求具备业务表属主角色成员权限；
-- 若业务表由其他角色（如 postgres 或 app_owner）创建，必须执行：
-- GRANT <app_owner_role> TO treesync;
-- （同时为将来新表追加 ALTER DEFAULT PRIVILEGES FOR ROLE <app_owner_role> IN SCHEMA public ...）

-- 3. 若使用超级用户预建了 13 张边车表，必须将 13 张 _sync_* 表属主全部移交 treesync
--    （否则后续升级自动执行 ALTER TABLE 迁移会报 must be owner of table；一键脚本已内置该步骤）
```

---

## 三、步骤 2：部署 `treesync` 程序与配置文件

### 1. 上传二进制程序
在分公司服务器创建目录并上传 Linux 零 CGO 静态二进制 `treesync`（如在仓库根目录本地打包，执行 `cd backend && GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o treesync ./cmd/treesync`（Go 1.27.5）；ARM64 服务器将 `GOARCH` 改为 `arm64`）：

```bash
mkdir -p /opt/treesync
# 将 treesync 上传至 /opt/treesync/treesync 后赋予执行权限
chmod +x /opt/treesync/treesync
/opt/treesync/treesync version
```

### 2. 编写极简启动配置 `/opt/treesync/node.yaml`

> **省心提示**：新分公司启动配置**只需声明集团根节点和本分公司自己 2 个节点**（无需手工抄写全部同步规则和其他兄弟分公司）。空规则 `rules: []` 启动时，引擎会自动暂停排空 `_sync_raw_capture` 防丢数；待步骤 4 在集团控制台挂载后，集团会自动将**最新版本全网拓扑与全部同步规则**热下发并持久化到分公司的 `treesync_meta._sync_config_store`，后续重启自动恢复。

```yaml
node_id: "branch-zz"                         # 【必改】新分公司唯一标识（禁止含 / | \ 空格）
listen_addr: ":27310"                        # 数据面端口（内置 /readyz 与 /healthz 探针）
# 默认不启独立控制面端口以最小化暴露面；如需在分公司本地部署 Web 前端再取消注释下一行：
# console_addr: ":27320"                     # 开启后首次启动自动创建 admin / Admin@123（首次强制改密）
# console_admin_username: "${TREESYNC_ADMIN_USERNAME:-admin}"
# console_admin_password: "${TREESYNC_ADMIN_PASSWORD:-}"
# console_session_ttl_hours: 24
# console_metrics_token: "${TREESYNC_METRICS_TOKEN:-}"
cluster_secret: "${TREESYNC_CLUSTER_SECRET}" # 【必改】经环境变量注入，必须与集团完全一致
enforce_firewall: true
sync_interval_ms: 1500

nodes:
  - id: "group-hq"                           # 【核对】必须与集团真实 node_id 一致（祖先鉴权依据）
    name: "集团级 (172.22.18.28)"
    role: "group"
    parent_id: ""
    endpoint: "http://172.22.18.28:27310"    # 【核对】集团数据面地址（开启 TLS 时改为 https://）
    online: true
    db:
      driver: "mysql"
      dsn: ""                                # 远端节点留空，严禁填集团密码
      capture_mode: "trigger_outbox"
      meta_db: "treesync_meta"

  - id: "branch-zz"                          # 【必改】与顶部 node_id 一致
    name: "郑州分公司 (41.68.18.100)"          # 【必改】显示名称
    role: "branch"
    parent_id: "group-hq"
    endpoint: "http://41.68.18.100:27310"    # 【必改】本分公司数据面访问地址
    transport_mode: "reverse_ws_tunnel"      # 推荐：集团反拨隧道，免跳板机
    allow_direct_failover: false
    online: true
    # biz_codes: ["3313", "325"]             # 可选：绑定分公司业务归属编码，供 LOOKUP 查表路由共享
    db:
      driver: "mysql"                        # mysql / mariadb / postgres / sqlite
      # MySQL / MariaDB DSN（密码通过环境变量注入，避免明文落盘）：
      dsn: "treesync:${TREESYNC_DB_PASSWORD}@tcp(127.0.0.1:3306)/biz_db?parseTime=true&charset=utf8mb4"
      # PostgreSQL 推荐使用键值形式 DSN，避免密码中含 @ 等字符导致 URI 解析失败：
      # dsn: "host=127.0.0.1 port=5432 user=treesync password='${TREESYNC_DB_PASSWORD}' dbname=biz_db sslmode=disable"
      # schema: "public"
      capture_mode: "trigger_outbox"         # 可选 trigger_outbox 或 mysql_binlog
      meta_db: "treesync_meta"               # 独立边车库（不需要隔离可留空）

# 规则留空即可：挂载到集团后会自动接收并持久化集团下发的全部最新规则
rules: []
```

#### （GraphSync 模式）极简启动配置示例（`mode: "graph"`）

若集群运行于 **GraphSync 自由多子图模式**，新接入节点的极简 `node.yaml` 须设置 `mode: "graph"`、声明与控制面完全一致的 `graph.control_plane_node_id`（必须同时存在于 `graph.nodes`，否则接收控制面热下发会 fail-closed 返回 `403 Forbidden: caller is not the authorized graph control plane`），且 `graph.edges: {}` 留空待画布发布下发：

```yaml
mode: "graph"
node_id: "branch-zz"
listen_addr: ":27310"
cluster_secret: "${TREESYNC_CLUSTER_SECRET}"
config_version: 1
sync_interval_ms: 1500

graph:
  version: 1
  control_plane_node_id: "group-hq"          # 【核对】必须与控制面节点 ID 一致并存在于下方 graph.nodes
  nodes:
    group-hq:
      id: "group-hq"
      name: "控制面节点"
      priority: 100
      network_zone: "core"
      endpoint: "http://172.22.18.28:27310"
      online: true
      db: { driver: "mysql", dsn: "", capture_mode: "trigger_outbox", meta_db: "treesync_meta" }
    branch-zz:
      id: "branch-zz"
      name: "郑州节点 (41.68.18.100)"
      priority: 50
      network_zone: "branch"
      endpoint: "http://41.68.18.100:27310"
      online: true
      db:
        driver: "mysql"
        dsn: "treesync:${TREESYNC_DB_PASSWORD}@tcp(127.0.0.1:3306)/biz_db?parseTime=true&charset=utf8mb4"
        capture_mode: "trigger_outbox"
        meta_db: "treesync_meta"
  edges: {}
```

> **安全与兼容提醒**：
> - 控制面已全面切换为**边车库账号密码登录**（`_sync_users` / `_sync_sessions`），旧版 `console_token` / `console_readonly_token` 字段已废弃并被自动忽略，无需再配置；
> - 配置文件中只填写**本机** `dsn`，严禁把集团或其他节点的数据库密码写入此文件；PostgreSQL 触发器函数默认声明 `SECURITY DEFINER SET search_path = pg_catalog`，支持非表属主业务角色正常触发捕获；
> - 若通过 Web 控制台/REST API 配置 SSH 跳板机，请填写内联 `private_key_pem` 与 `host_key_fingerprint`（本地密钥/known_hosts 文件路径仅允许配置在节点本机 `node.yaml` 中）；
> - YAML 仅展开 `${VAR}` / `${VAR:-默认值}`（空值亦按 POSIX 规范使用默认值），密码中的普通 `$` 字符不会被误解析；缺失未设默认值的变量会在启动前立即报错拦截。

---

## 四、步骤 3：校验配置、初始化边车表并启动分公司节点

### 1. 准备环境变量文件并执行启动前预检（必须）

```bash
cat > /etc/treesync.env <<'EOF'
TREESYNC_DB_PASSWORD='请替换为分公司数据库强密码'
TREESYNC_CLUSTER_SECRET='请替换为与集团一致的集群共享密钥'
# 若开启了本机 console_addr 并接入 Prometheus 采集，按需配置专用最小权限令牌：
# TREESYNC_METRICS_TOKEN='请替换为专用Metrics令牌'
EOF
chmod 600 /etc/treesync.env

# 使用与服务相同的环境变量执行离线配置校验（核对 YAML、环境变量、TLS 与发布提示）
set -a && source /etc/treesync.env && set +a
/opt/treesync/treesync serve --check-config --config /opt/treesync/node.yaml
```

### 2. 初始化 13 张 `_sync_*` 边车表（若步骤 1 未用一键 SQL，可在此自动建表并验证连通性）

```bash
/opt/treesync/treesync init-db --config /opt/treesync/node.yaml
```

看到类似以下日志即表示数据库账号、权限与 13 张带中文注释的边车表全部初始化成功：
```text
[TreeSync init-db] Initialized all 13 _sync_* sidecar tables with comments (dedicated meta_db="treesync_meta", driver=mysql)
```

### 3. 启动节点服务（二选一）

> **单节点停旧启新铁律**：默认 `tuning.enable_leader_lease: false` 时，**严禁在同一数据库上同时运行新旧两个 TreeSync 进程**（重启/升级必须等旧进程完全退出后再启动新进程；如需同库双机热备，请先开启 `tuning.enable_leader_lease: true`）。

#### 方式 A：使用 `systemd` 托管启动（推荐裸机/虚拟机生产环境）

```bash
cat > /etc/systemd/system/treesync-node.service <<'EOF'
[Unit]
Description=TreeSync Branch Node Agent
After=network-online.target mysqld.service
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=/opt/treesync
EnvironmentFile=/etc/treesync.env
ExecStartPre=/opt/treesync/treesync serve --check-config --config /opt/treesync/node.yaml
ExecStart=/opt/treesync/treesync serve --config /opt/treesync/node.yaml
Restart=always
RestartSec=3
TimeoutStopSec=15
LimitNOFILE=65535

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
systemctl enable --now treesync-node
systemctl status treesync-node
```

#### 方式 B：使用 Ferry 平台部署启动
- 在 `ferry.yaml` 目标分公司服务器挂载应用 `treesync-node`（如需本地前端再追加 `treesync-web`，并配置 `keep: [config.js]`）；
- 健康检查探针统一使用 HTTP **`/readyz`**（对照 `ferry.yaml`：`treesync-node` 探测 `http://127.0.0.1:27310/readyz`，集团 `treesync-group` 探测 `http://127.0.0.1:27320/readyz`）；
- 在目标服务器的 `nodeEnvFile`（如 `/etc/treesync.env`）中设置数据库密码环境变量与 `TREESYNC_CLUSTER_SECRET`（如沿用仓库既有 `deploy/pilot/configs` 则与其中变量名保持一致）；
- 每次发布都附带 `node.yaml` 时，请更新本地发包源文件；使用 `artifact.keep` 保留服务器配置时，请同步更新实际保留的文件。

### 4. 启动后连通性自检

1. **在分公司本机检查就绪探针**：
   ```bash
   # 未开启 console_addr 时探数据面 :27310；若开启了 console_addr 也可探 :27320
   curl -s http://127.0.0.1:27310/readyz
   # 返回 HTTP 200 且 ready=true、db_ok=true、capture.ready=true 即正常
   ```
2. **在集团服务器检查到新分公司数据面 `:27310` 的网络连通性**：
   ```bash
   curl -i http://41.68.18.100:27310/api/v1/sync/health
   # 返回 HTTP 401（提示需要 HMAC 签名）即表示网络和端口 100% 畅通！
   # 若连接超时或 Connection refused，请先检查防火墙或分公司进程监听状态。
   ```

---

## 五、步骤 4：在集团管理控制台挂载新分公司节点

使用 **`admin` 或 `operator`** 角色账号登录**集团级 Web 管理控制台**（如首次启用集团控制面，默认管理员为 `admin` / `Admin@123`，首次登录须按提示强制修改密码）：

1. 进入左侧菜单 **「节点与网络配置」**；
2. 点击右上角 **「+ 新增下级节点」**，按以下对照填写抽屉表单（表单每项旁均有 `?` 说明按钮可随时点开核对）：

| 表单字段 | 填写值 | 核对要点 |
| --- | --- | --- |
| **节点唯一标识** | `branch-zz` | **必须与分公司 `node.yaml` 的 `node_id` 一字不差** |
| **节点显示名称** | `郑州分公司 (41.68.18.100)` | 便于运维识别 |
| **节点层级角色** | `一级节点（中间汇聚层，推荐上级反拨隧道）` | 自动联动推荐通信模式 |
| **归属上级节点** | `集团级 · 集团级 (172.22.18.28)` | 挂载在集团根下（成为 L1） |
| **节点访问地址** | `http://41.68.18.100:27310` | **必须填数据面端口 `27310`**，不要填 `27320`/`27330`（开启 TLS 时用 `https://`） |
| **与上级的通信方式** | `上级反拨隧道（推荐·免跳板低延迟）` | 如七层网关不支持 WebSocket，改选「上级定时拉推」 |
| **数据库类型** | `MySQL（5.6 ~ 9.x）` / `MariaDB` / `PostgreSQL` | 按分公司实际数据库选择 |
| **PostgreSQL 业务 Schema（选填）** | `public`（仅 PostgreSQL 显示） | 与分公司 `node.yaml` 的 `db.schema` 保持一致 |
| **数据变更捕获方式** | `触发器实时捕获` 或 `MySQL 日志流捕获` | 与分公司 `node.yaml` 保持一致（后续变更需改启动配置并重启） |
| **独立边车元数据库** | `treesync_meta` | 与分公司 `node.yaml` 保持一致 |
| **节点业务归属编码 (`BizCodes`，选填)** | 例如 `3313, 325` | 绑定该分公司的部门/机构/标段编码，全库 `LOOKUP`/`COLUMN` 规则自动共享解析，无需逐表手填映射 |
| **允许越级直连容灾旁路** | 不勾选（分公司层无需开启） | 下属站级接入时才开启 |

3. 点击 **「挂载节点并同步配置」**：
   - 集团会自动递增配置版本号，持久化到数据库，并将最新全网拓扑与全部同步规则**自动推送至新分公司及所有在线节点**；
   - 提交后页面顶部会自动出现 **「接入进度」** 卡片（后续也可点节点行的 **「接入检查」** 重新打开），点击 **「检查连接与配置」** 确认状态变为在线且已收到最新配置版本；
   - 在分公司查看日志（`journalctl -u treesync-node -n 50`），确认已应用最新配置版本并安装业务表触发器（或接入 Binlog）。
4. **若个别规则使用显式 `COLUMN` 模式且未走 `BizCodes` 映射**：
   - 进入 **「同步规则与整库管理」** → 编辑对应规则 → 补充映射后点击 **「预览发布影响 → 确认发布」**。

> **GraphSync 模式挂载与初始化流程**：在 Graph 模式下，「节点与网络配置」页隐藏 Tree 专属「+ 新增下级节点」与「接入进度」卡；请进入 **「拓扑与监控大屏」 → 「编排画布」**：
> 1. 点击 **「+ 新增节点」** 填写 `id`、`endpoint`（`:27310`）、`priority`、`network_zone` 与数据库信息；
> 2. 从源/目标节点四侧锚点拖线创建 `SyncEdge`，配置流向、`dial_direction`、`transport_mode`、`sync_mode`、`relay_policy`、`init_mode` 及规则模板/表规则；
> 3. 点击保存草稿 → **静态校验**（Tarjan SCC 零报错）→ **发布预览** → **原子发布**，系统自动向所有在线节点热推送最新图配置；
> 4. 历史存量初始化与对账改按**同步边**执行：在边抽屉或「一致性对账与修复」→「按同步边对账 (GraphSync)」执行边级快照初始化（`POST /api/v1/graph/edges/{edgeId}/bootstrap`）与边级 Merkle v2 对账/修复（`POST /api/v1/graph/edges/{edgeId}/{compare,repair}`）。

---

## 六、步骤 5：历史存量数据初始化与对齐（二选一）

挂载完成后，后续新增/修改的数据已开始自动实时双向同步；对于**上线前已经存在的历史存量数据**，请根据分公司数据库的实际情况选择以下两种方式之一：

### 情况 A：新分公司是全新空库（或缺少业务表）
1. 在「接入进度」卡片点 **「预检并初始化」**（或在「节点与网络配置」找到新挂载节点行点击 **「整库初始化」**）；
2. 源节点选 **集团级**，按需勾选 **「允许初始化补建缺表和缺列」**；
3. 先点击 **「预检查」**，核对解析出的同步表清单、缺表缺列以及目标列精度/长度缩窄风险（若有缩窄风险须人工确认）；
4. 预检查通过后点击 **「开始初始化」**（按外键父→子拓扑序建表并按路由作用域幂等灌数；若部分表失败，支持点击 **「预检未成功的表 → 重试已预检的表」** 仅重试失败表）。
   > **注意**：初始化快照**仅补目标库缺失的行**；如需处理两边都已存在但字段值不同的记录，请按下方情况 B 使用对账修复。

### 情况 B：新分公司本地已有历史存量业务数据（⚠️ 务必使用安全合并）
1. 在集团控制台进入 **「一致性对账与修复」**，右上角切到 **「一键整库全表巡检」**；
2. 基准节点选 **集团级**，校验目标节点选 **新分公司**（如需以分公司为准，也可点中间 **「⇄ 互换方向」**）；
3. 先点击 **「一键巡检整库全部表」** 查看分桶与分页差异明细；
4. **修复策略务必选择默认的「双向安全补齐」**（`推荐 · 零删除`）：
   - 选 **「双向安全补齐（冲突以基准为准）」**：集团独有行补给分公司，**分公司独有行反向回补给集团（绝不删任何一方数据）**，同一主键字段值不同时以集团为准；
   - 选 **「双向安全补齐（冲突以目标为准）」**：双向互补缺失行、零删除，字段冲突时以分公司为准；
   - ⚠️ **除非明确要废弃分公司本地多余脏行，否则切勿选择标红的「强制单向覆盖」**！
5. 点击 **「一键安全修复整库」**，等待修复完成并自动复核为 **「全库 100% 一致」**。

---

## 七、步骤 6：（可选）在分公司部署独立 Web 管理台

通常在**集团控制台**即可统一管理全网节点，无需在每个分公司都装前端。如分公司本地运维需要独立查看本级与下属站级状态：

1. 先在分公司 `node.yaml` 中启用 `console_addr: ":27320"` 并重启（注意限制 `:27320` 防火墙访问）；
2. 将编译产物 `frontend/dist` 发布到分公司静态服务（如 Nginx / Ferry 静态站点，端口 `27330`）；
3. 修改站点根目录的 `config.js`（**推荐 Nginx 同源反代 `/api`、`/metrics`、`/healthz`、`/readyz` 到 `http://127.0.0.1:27320` 并将 `apiBase` 留空**；若跨端口直连则必须填控制面 `:27320`，勿填数据面 `:27310`）：
   ```javascript
   window.__TREESYNC_CONFIG__ = {
     apiBase: '', // 同源反代留空；跨端口直连填 'http://41.68.18.100:27320'
     localNodeId: 'branch-zz', // 通过代理域名访问时锁定本节点视角
     docsUrl: '/docs/index.html',
     onboardingDocsUrl: '/docs/onboarding.html',
     implDocsUrl: '/docs/implementation.html',
   }
   ```
4. 浏览器访问 `http://41.68.18.100:27330`，使用本节点初始管理员 **`admin` / `Admin@123`** 登录后**立刻修改密码**。

---

## 八、步骤 7：上线验收核对表（5 项必检）

| 序号 | 验收项 | 操作方法 | 预期通过标准 |
| --- | --- | --- | --- |
| 1 | **拓扑在线与探针就绪** | 检查 `http://127.0.0.1:27310/readyz` 并打开集团控制台「拓扑与监控大屏」 | `/readyz` 返回 `200`（`ready: true`、`db_ok: true`）；大屏显示绿灯 **在线运行**、配置版本一致、无熔断告警 |
| 2 | **双向实时同步** | 在「多节点数据工作台」选一张测试/广播表，分别在集团与新分公司各写入/修改 1 条测试记录 | 1~3 秒内双向同步收敛，且兄弟分公司不会收到归属本分公司的隔离行 |
| 3 | **全库一致性巡检** | 打开集团控制台「一致性对账与修复」→「一键整库全表巡检」 | 新分公司与集团所有已纳管表均显示 **全库 100% 一致** |
| 4 | **无异常积压与暂停** | 打开「冲突仲裁中心」「同步流水与异常队列」及 `/metrics` | 待人工冲突 = `0`，待处理死信 (DLQ) = `0`，未解决历史缺口 = `0`，`treesync_raw_capture_paused_no_rules == 0` |
| 5 | **监控指标接入** | 数据面 `http://127.0.0.1:27310/metrics`；或控制面携带请求头 `Authorization: Bearer <console_metrics_token>` 访问 `:27320/metrics` | 返回完整 Prometheus 指标并接入告警（控制面 `/metrics` 不支持 URL `?token=`） |

---

## 九、暂停回滚与高频排错速查

### 快速暂停或安全下线（零数据风险）
- **临时暂停同步（推荐灰度回退）**：在集团控制台「节点与网络配置」点击该分公司行的 **「暂停」**。系统立即停止对该节点推拉（若其下挂了开启容灾旁路的站级，集团会自动接管下属站级不断服），本地业务库照常读写不受任何影响。
- **彻底移出拓扑**：先确保该分公司名下无未移除的子站，点击 **「移除」**，然后停止分公司 `treesync-node` 进程。移除操作**不会删除分公司原有业务表数据**。

### 高频故障排查表

| 故障现象 | 常见原因 | 解决方法 |
| --- | --- | --- |
| 集团推送配置 / 初始化报 `401 Unauthorized` | 分公司与集团 `cluster_secret` 不一致，或系统时间偏差超过管理写窗口（**默认 ±5 分钟**，`X-TreeSync-Error: REQUEST_EXPIRED`；日常 `/push`/`/pull` 容忍 ±24 小时） | 核对两侧 `TREESYNC_CLUSTER_SECRET` 并执行 `chronyc sources` / `ntpdate` 校准系统时间 |
| 集团推送配置 / 隧道报 `403 Forbidden` | Tree 模式：发起方不在本节点本地 `node.yaml` 的祖先拓扑链内；GraphSync 模式：`graph.control_plane_node_id` 未配置、与控制面节点 ID 不一致或未列入 `graph.nodes` | Tree 模式补全从集团根节点到直属上级的完整祖先链后重启；GraphSync 模式核对 `graph.control_plane_node_id` 并将其加入 `graph.nodes` 后重启 |
| 集团无法连接新分公司（超时 / `connection refused`） | 防火墙未放通 `集团 → 分公司:27310`，或控制台误填了 `:27320` / `:27330` | 核对控制台节点地址端口为 `:27310`，并在集团测试 `curl -i http://<分公司IP>:27310/api/v1/sync/health`（返回 `401` 即连通） |
| `/readyz` 返回 `503` | 数据库不可达（`db_ok: false`）、HA 备机态（`leader: false`）或 Binlog 采集受阻（`capture.code`） | 读取 `/readyz` 返回 JSON 中的 `db_error` 与 `capture` 字段定位排查 |
| MySQL 报 `1419` 或 `1071` | `1419`：开启 Binlog 未设 `log_bin_trust_function_creators=1`（或 `mysql_binlog` 因 ROW/FULL 不满足回退到了触发器）；`1071`：MySQL 5.6 索引超 767B | `1419` 执行 `SET GLOBAL log_bin_trust_function_creators = 1;`（并写入 `my.cnf`）或确认启用 `mysql_binlog`；MySQL 5.6 改用 `treesync init-db --driver mysql56 --print-sql` |
| PostgreSQL 报 `must be owner of table` 或连库解析失败 | ① 13 张边车表未执行 `ALTER TABLE ... OWNER TO treesync` 移交属主；② 业务表属主为其他角色（如 `postgres`/`app_owner`）且未执行 `GRANT <app_owner_role> TO treesync;`（`trigger_outbox` 首次建触发器与 `sync_ddl` 均需表属主角色成员权限）；③ URI 形式 DSN 密码含未编码 `@` 等字符 | 执行 [init-sidecar-postgres.sql](../deploy/sql/init-sidecar-postgres.sql) 末尾的 `OWNER TO` 语句，并对业务表属主角色执行 `GRANT <app_owner_role> TO treesync;`；DSN 改用键值形式 `host=... password='...'` |
| 分公司本地前端报 `Failed to fetch` / `/metrics` 报 `401` | `config.js` 的 `apiBase` 误填 `:27310` 或跨域受阻；控制面 `:27320/metrics` 强制请求头鉴权 | 推荐 Nginx 同源反代（`apiBase: ''`）或改为 `:27320`；Prometheus 通过 `Authorization: Bearer <console_metrics_token>` 采集 |
| 刚启动日志提示 `raw_capture` 暂停排空 | 新节点以 `rules: []` 启动时的零丢数保护（避免在集团下发规则前误删触发器写入） | 正常现象：在集团控制台挂载并下发规则后自动恢复捕获，`treesync_raw_capture_paused_no_rules` 归 `0` |
| 重启分公司进程后，控制台新增的规则会不会丢？ | 担心旧的 `node.yaml` 覆盖控制台配置 | **不会丢**。TreeSync 启动时自动对比版本号，数据库中更高版本的持久化配置会自动胜出，同时完整保留本机 `node.yaml` 中的数据库 `dsn` |
| 下属站级（L2）或子站（L3+）怎么继续接入？ | 后续扩展多层子树 | 打开交互式 [节点上线指南](./website/onboarding.html) 切换「站级 (L2)」或「子站 (L3+)」生成含完整祖先链的 `node.yaml`，启动后在集团控制台「新增下级节点」、挂到对应上级并勾选「容灾旁路」即可 |
