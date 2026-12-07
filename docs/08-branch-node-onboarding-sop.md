# TreeSync 新分公司节点手动上线操作手册（SOP）

> **适用版本**：TreeSync v1.3.x  
> **适用场景**：集团级（L0）节点已稳定运行，需在线接入一台新的**分公司级（L1）**节点（支持同构 MySQL 或异构 PostgreSQL/MariaDB，支持全新空库初始化或已有存量库双向合并，全程零停机）。

---

## 一、上线前准备清单

请先向现场运维与 DBA 确认以下信息并填写对照表：

| 准备项 | 示例值（按实际替换） | 说明与注意事项 |
| --- | --- | --- |
| **新分公司节点标识 (`node_id`)** | `branch-zz` | 全网唯一英文/数字标识，**本地 `node.yaml` 与集团控制台必须完全一致** |
| **新分公司显示名称** | `郑州分公司 (41.68.18.100)` | 控制台展示名称，建议附带 IP 便于识别 |
| **分公司服务器 IP** | `41.68.18.100` | 集团可访问的内网/专线 IP |
| **数据面端口 (`listen_addr`)** | `27310` | 节点间同步、反拨隧道、快照与对账通信端口（**集团需能单向访问此端口**） |
| **控制面端口 (`console_addr`)** | `27320` | 本机健康探针 `/healthz`、`/readyz`、`/metrics` 与控制台 REST API 端口 |
| **集群共享密钥 (`cluster_secret`)** | `与集团完全一致` | 所有节点 HMAC-SHA256 双向认证密钥，不一致会返回 `401 Unauthorized` |
| **分公司业务库连接 (DSN)** | `treesync:密码@tcp(127.0.0.1:3306)/biz_db?...` | 仅保存在分公司本机 `node.yaml`，**绝不会上传或泄露给其他节点** |
| **独立边车库 (`meta_db`)** | `treesync_meta`（推荐） | 将 11 张 `_sync_*` 边车表隔离到独立库，保持业务库零新增表 |
| **数据变更捕获方式 (`capture_mode`)** | `trigger_outbox`（默认）或 `mysql_binlog` | 支持跨节点混用（如集团用 Binlog，分公司用触发器） |
| **与集团的通信方式 (`transport_mode`)** | `reverse_ws_tunnel`（首选） | 集团主动反拨分公司 `:27310` 建立全双工隧道，**免跳板机、免开集团入站端口** |

### 网络与防火墙放通要求
- **核心同步必需（仅 1 条单向策略）**：允许 **集团服务器 → 新分公司 `TCP 27310`**（`reverse_ws_tunnel` / `parent_pull_push` 均无需分公司反连集团）。
- **下属站级接入（后续挂站时）**：允许 **新分公司 ↔ 下属站级 `TCP 27310`**。
- **可选（如在分公司本地部署管理前端）**：允许运维终端访问新分公司 `TCP 27320`（控制面 API）与 `TCP 27330`（前端静态页）。

---

## 二、步骤 1：一键执行 SQL 准备边车库、11 张表与专用用户

仓库已提供**单文件一键初始化 SQL**（一次性完成「建独立边车库 `treesync_meta` + 建 11 张带注释的 `_sync_*` 表与 32 槽位 + 建 `treesync` 用户并最小授权」），全程幂等，直接执行即可，**也可直接打开文档站「节点上线指南」（[docs/website/onboarding.html](./website/onboarding.html) 或 `/docs/onboarding.html`）填入库名和密码一键下载定制版 SQL 与 `node.yaml`**：

- **MySQL 5.7+ / 8.0 / 8.4 / 9.x / MariaDB 10.2+**：[deploy/sql/init-sidecar-mysql.sql](../deploy/sql/init-sidecar-mysql.sql)（替换脚本中 `your_biz_db` 与密码后直接 `mysql -uroot -p < init-sidecar-mysql.sql` 执行即可）
- **PostgreSQL 10 ~ 17+**：[deploy/sql/init-sidecar-postgres.sql](../deploy/sql/init-sidecar-postgres.sql)（替换密码后直接 `psql -U postgres -d your_biz_db -f init-sidecar-postgres.sql` 执行即可）

### （备选）手工分步核对要点（MySQL 5.6 ~ 9.x / MariaDB 10.2+）

```sql
-- 1. 创建独立边车元数据库（推荐，与业务库隔离）
CREATE DATABASE IF NOT EXISTS `treesync_meta` DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

-- 2. 创建同步专用账号（请替换为强密码与实际业务库名 biz_db）
CREATE USER IF NOT EXISTS 'treesync'@'127.0.0.1' IDENTIFIED BY '请替换为强密码';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, INDEX, TRIGGER
  ON `biz_db`.* TO 'treesync'@'127.0.0.1';
GRANT ALL PRIVILEGES ON `treesync_meta`.* TO 'treesync'@'127.0.0.1';

-- 3A. 如使用默认 trigger_outbox 模式，且 MySQL 开启了 Binlog，建议确保开启：
SET GLOBAL log_bin_trust_function_creators = 1;
-- （建议同步写入 my.cnf [mysqld] 段，防止重启失效）

-- 3B. 如选择零触发器的 mysql_binlog 模式，额外授予复制权限并确认 binlog_format=ROW：
-- GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'treesync'@'127.0.0.1';

FLUSH PRIVILEGES;
```

> **快速校验**：
> - `trigger_outbox` 模式检查：`SHOW VARIABLES LIKE 'log_bin_trust_function_creators';`
> - `mysql_binlog` 模式检查：`SHOW VARIABLES LIKE 'binlog_format';`（必须为 `ROW`）及 `SHOW VARIABLES LIKE 'binlog_row_image';`（必须为 `FULL`）。

### 方式 B：PostgreSQL 10 ~ 17+（异构接入）

```sql
-- 1. 创建独立边车 Schema（推荐）
CREATE SCHEMA IF NOT EXISTS treesync_meta;

-- 2. 授予同步账号对业务 Schema（默认 public）与边车 Schema 的读写/触发器权限
GRANT USAGE, CREATE ON SCHEMA public, treesync_meta TO treesync;
GRANT SELECT, INSERT, UPDATE, DELETE, TRIGGER ON ALL TABLES IN SCHEMA public TO treesync;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE, TRIGGER ON TABLES TO treesync;
```

---

## 三、步骤 2：部署 `treesync` 程序与配置文件

### 1. 上传二进制程序
在分公司服务器创建目录并上传 Linux 零 CGO 静态二进制 `treesync`（如在本地打包，执行 `GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o treesync ./cmd/treesync`）：

```bash
mkdir -p /opt/treesync
# 将 treesync 上传至 /opt/treesync/treesync 后赋予执行权限
chmod +x /opt/treesync/treesync
/opt/treesync/treesync version
```

### 2. 编写极简启动配置 `/opt/treesync/node.yaml`

> **省心提示**：新分公司启动配置**只需声明 `group-hq` 和本分公司自己 2 个节点**（无需手工抄写全部同步规则和其他兄弟分公司）。待步骤 4 在集团控制台挂载后，集团会自动将**最新版本全网拓扑与全部同步规则**热下发并持久化到分公司的 `treesync_meta._sync_config_store`，后续重启自动恢复！

```yaml
node_id: "branch-zz"                         # 【必改】新分公司唯一标识
listen_addr: ":27310"                        # 数据面端口
console_addr: ":27320"                       # 控制面与监控探针端口
console_token: "${TREESYNC_CONSOLE_TOKEN}"
cluster_secret: "请填写与集团完全一致的集群密钥"   # 【必改】必须与集团 node.yaml 一致
enforce_firewall: true
sync_interval_ms: 1500

nodes:
  - id: "group-hq"                           # 与集团 node_id 一致
    name: "集团级 (172.22.18.28)"
    role: "group"
    parent_id: ""
    endpoint: "http://172.22.18.28:27310"    # 【核对】集团数据面地址
    online: true
    db:
      driver: "mysql"
      dsn: ""                                # 远端节点留空，不要填集团密码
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
    db:
      driver: "mysql"                        # mysql / mariadb / postgres / sqlite
      # 密码通过环境变量注入，避免明文落盘（请替换库名 biz_db）
      dsn: "treesync:${TREESYNC_MYSQL_PASSWORD}@tcp(127.0.0.1:3306)/biz_db?parseTime=true&charset=utf8mb4"
      capture_mode: "trigger_outbox"         # 可选 trigger_outbox 或 mysql_binlog
      meta_db: "treesync_meta"               # 独立边车库（不需要隔离可留空）

# 规则留空即可：挂载到集团后会自动接收并持久化集团下发的全部最新规则
rules: []
```

> **安全提醒**：配置文件中只填写**本机** `dsn`，严禁把集团或其他节点的数据库密码写入此文件。

---

## 四、步骤 3：初始化边车表并启动分公司节点

### 1. 初始化 11 张 `_sync_*` 边车表（同时验证数据库连通性）

```bash
export TREESYNC_MYSQL_PASSWORD='请替换为分公司数据库密码'
/opt/treesync/treesync init-db --config /opt/treesync/node.yaml
```

看到类似以下日志即表示数据库账号、权限与 11 张带中文注释的边车表全部初始化成功：
```text
[TreeSync init-db] Initialized all 9 _sync_* sidecar tables with comments (dedicated meta_db="treesync_meta", driver=mysql)
```

### 2. 启动节点服务（二选一）

#### 方式 A：使用 `systemd` 托管启动（推荐裸机/虚拟机生产环境）

在 `/etc/treesync.env` 中分别设置 `TREESYNC_MYSQL_PASSWORD` 和 `TREESYNC_CONSOLE_TOKEN`，每行写一个 `变量名=值`。

```bash
cat > /etc/systemd/system/treesync-node.service <<'EOF'
[Unit]
Description=TreeSync Branch Node Agent
After=network.target mysqld.service

[Service]
Type=simple
WorkingDirectory=/opt/treesync
EnvironmentFile=/etc/treesync.env
ExecStart=/opt/treesync/treesync serve --config /opt/treesync/node.yaml
Restart=always
RestartSec=3
LimitNOFILE=65535

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
systemctl enable --now treesync-node
systemctl status treesync-node
```

#### 方式 B：使用 Ferry 平台部署启动
- 在 Ferry 目标分公司服务器创建应用 `treesync-node`，健康检查选数据面端口 `27310`。在目标服务器的 `nodeEnvFile` 中设置 `TREESYNC_MYSQL_PASSWORD` 和本节点的 `TREESYNC_CONSOLE_TOKEN`。后者供 `node.yaml` 中的 `console_token` 引用。
- 启动命令填写：`/opt/treesync/treesync serve --config /opt/treesync/node.yaml`；
- 每次发布都附带 `node.yaml` 时，请更新本地发包源文件。使用 `artifact.keep` 保留服务器配置时，请同步更新实际保留的文件。

### 3. 启动后连通性自检

1. **在分公司本机检查进程与就绪探针**：
   ```bash
   curl -s http://127.0.0.1:27320/healthz
   curl -s http://127.0.0.1:27320/readyz
   # 均返回 HTTP 200 且 ready=true 即正常
   ```
2. **在集团服务器检查到新分公司数据面 `:27310` 的网络连通性**：
   ```bash
   curl -i http://41.68.18.100:27310/api/v1/sync/health
   # 返回 HTTP 401（提示需要 HMAC 签名）即表示网络和端口 100% 畅通！
   # 若连接超时或 Connection refused，请先检查防火墙或分公司进程监听状态。
   ```

---

## 五、步骤 4：在集团管理控制台挂载新分公司节点

打开**集团级 Web 管理控制台**（例如 `http://172.22.18.28:27330`）：

1. 进入左侧菜单 **「节点与网络配置」**；
2. 点击右上角 **「+ 新增下级节点」**，按以下对照填写抽屉表单（表单每项旁均有 `?` 说明按钮可随时点开核对）：

| 表单字段 | 填写值 | 核对要点 |
| --- | --- | --- |
| **节点唯一标识** | `branch-zz` | **必须与分公司 `node.yaml` 的 `node_id` 一字不差** |
| **节点显示名称** | `郑州分公司 (41.68.18.100)` | 便于运维识别 |
| **节点层级角色** | `分公司级（推荐上级反拨隧道）` | 自动联动推荐通信模式 |
| **归属上级节点** | `集团级 · 集团级 (172.22.18.28)` | 挂载在集团根下（成为 L1） |
| **节点访问地址** | `http://41.68.18.100:27310` | **必须填数据面端口 `27310`**，不要填 `27320`/`27330` |
| **与上级的通信方式** | `上级反拨隧道（推荐·免跳板低延迟）` | 如七层网关不支持 WebSocket，改选「上级定时拉推」 |
| **数据库类型** | `MySQL（5.6 ~ 9.x）` | 按分公司实际数据库选择 |
| **数据变更捕获方式** | `触发器实时捕获` 或 `MySQL 日志流捕获` | 与分公司 `node.yaml` 保持一致 |
| **独立边车元数据库** | `treesync_meta` | 与分公司 `node.yaml` 保持一致 |
| **允许越级直连容灾旁路** | 不勾选（分公司层无需开启） | 下属站级接入时才开启 |

3. 点击 **「挂载节点并同步配置」**：
   - 集团会自动递增配置版本号（如 `v3 → v4`），持久化到数据库，并将最新全网拓扑与全部同步规则**自动推送至新分公司及所有在线节点**；
   - 在分公司查看日志（`journalctl -u treesync-node -n 50`），应看到已成功应用最新配置版本并安装对应业务表触发器（或接入 Binlog）。
4. **若存在「按归属子树精准路由」且使用业务编码映射的表**（如 `tnl_adit` 按 `site_id` 映射）：
   - 进入 **「同步规则与整库管理」** → 编辑对应规则 → 在 **「业务字段值 → 节点标识映射」** 中补充该分公司（或后续下属站点）的编码映射并保存。

---

## 六、步骤 5：历史存量数据初始化与对齐（二选一）

挂载完成后，后续新增/修改的数据已开始自动实时双向同步；对于**上线前已经存在的历史存量数据**，请根据分公司数据库的实际情况选择以下两种方式之一：

### 情况 A：新分公司是全新空库（或缺少业务表）
1. 在集团控制台 **「节点与网络配置」** 找到新挂载的 `郑州分公司` 行；
2. 点击操作列的 **「整库初始化」**；
3. 基准源节点选择 **集团级**，勾选 **「同步安全表结构（缺失自动建表 / 缺列自动 ADD COLUMN）」**；
4. 点击 **「开始执行整库初始化」**，等待逐表报告显示全部 `成功` 即可（系统会自动按外键父→子拓扑序建表并按路由作用域幂等灌数，不会把兄弟分公司的私密数据灌进来）。

### 情况 B：新分公司本地已有历史存量业务数据（⚠️ 务必使用安全合并）
1. 在集团控制台进入 **「一致性对账与修复」**，右上角切到 **「一键整库全表巡检」**；
2. 基准节点选 **集团级**，校验目标节点选 **新分公司**（如需以分公司为准，也可点中间 **「⇄ 互换方向」**）；
3. 先点击 **「一键巡检整库全部表」** 查看差异明细；
4. **修复策略务必选择默认的「双向安全补齐」**（`推荐 · 零删除`）：
   - 选 **「双向安全补齐（冲突以基准为准）」**：集团独有行补给分公司，**分公司独有行反向回补给集团（绝不删任何一方数据）**，同一主键字段值不同时以集团为准；
   - 选 **「双向安全补齐（冲突以目标为准）」**：双向互补缺失行、零删除，字段冲突时以分公司为准；
   - ⚠️ **除非明确要废弃分公司本地多余脏行，否则切勿选择标红的「强制单向覆盖」**！
5. 点击 **「一键安全修复整库」**，等待修复完成并自动复核为 **「全库 100% 一致」**。

---

## 七、步骤 6：（可选）在分公司部署独立 Web 管理台

通常在**集团控制台**即可统一管理全网节点，无需在每个分公司都装前端。如分公司本地运维需要独立查看本级与下属站级状态：

1. 将编译产物 `frontend/dist` 发布到分公司静态服务（如 Nginx / Ferry 静态站点，端口 `27330`）；
2. 修改站点根目录的 `config.js`（**注意必须指向控制面端口 `27320`**，不要误写为数据面 `27310`）：
   ```javascript
   window.__TREESYNC_CONFIG__ = {
     apiBase: 'http://41.68.18.100:27320',
     docsUrl: '/docs/index.html',
     implDocsUrl: '/docs/implementation.html',
   }
   ```
3. 浏览器访问 `http://41.68.18.100:27330` 即可打开分公司本地控制台。

---

## 八、步骤 7：上线验收核对表（5 项必检）

| 序号 | 验收项 | 操作方法 | 预期通过标准 |
| --- | --- | --- | --- |
| 1 | **拓扑在线状态** | 打开集团控制台「拓扑与监控大屏」 | 新分公司节点显示绿灯 **在线运行**，配置版本与集团一致，无熔断告警 |
| 2 | **双向实时同步** | 在「多节点数据工作台」选一张测试/广播表（如 `sys_dict` 或灰度表），分别在集团与新分公司各写入/修改 1 条测试记录 | 1~3 秒内双向同步收敛，且兄弟分公司不会收到归属本分公司的隔离行 |
| 3 | **全库一致性巡检** | 打开集团控制台「一致性对账与修复」→「一键整库全表巡检」 | 新分公司与集团所有已纳管表均显示 **全库 100% 一致** |
| 4 | **无异常积压** | 打开「冲突仲裁中心」与「同步流水与异常队列」 | 待人工处理冲突 = `0`，待处理死信 (DLQ) = `0`，流水中有正常转发记录 |
| 5 | **监控指标接入** | 访问 `http://41.68.18.100:27320/metrics` | 返回完整 Prometheus 指标（建议纳入公司 Prometheus 采集告警） |

---

## 九、暂停回滚与高频排错速查

### 快速暂停或安全下线（零数据风险）
- **临时暂停同步（推荐灰度回退）**：在集团控制台「节点与网络配置」点击该分公司行的 **「暂停」**。系统立即停止对该节点推拉（若其下挂了开启容灾旁路的站级，集团会自动接管下属站级不断服），本地业务库照常读写不受任何影响。
- **彻底移出拓扑**：先确保该分公司名下无未移除的子站，点击 **「移除」**，然后停止分公司 `treesync-node` 进程。移除操作**不会删除分公司原有业务表数据**。

### 高频故障排查表

| 故障现象 | 常见原因 | 解决方法 |
| --- | --- | --- |
| 集团推送配置报 `401 Unauthorized` | 分公司与集团 `cluster_secret` 不一致，或系统时间偏差超过 5 分钟 | 核对两侧 `cluster_secret` 并执行 `chronyc sources` / `ntpdate` 校准系统时间 |
| 集团无法连接新分公司（超时 / `connection refused`） | 防火墙未放通 `集团 → 分公司:27310`，或控制台误填了 `:27320` / `:27330` | 核对控制台节点地址端口为 `:27310`，并在集团测试 `curl -i http://<分公司IP>:27310/api/v1/sync/health` |
| 分公司报 MySQL 错误 `1419`（无 SUPER 权限建触发器） | MySQL 开启了 Binlog 但未开启信任函数创建 | 在分公司 MySQL 执行 `SET GLOBAL log_bin_trust_function_creators = 1;`（并写入 `my.cnf`），或改用 `mysql_binlog` 模式 |
| 分公司本地前端打开报 `Failed to fetch` | `config.js` 中的 `apiBase` 误填了数据面 `:27310` 或防火墙未放通 `:27320` | 将 `config.js` 的 `apiBase` 改为 `http://<分公司IP>:27320` 并放通运维机访问 `27320` |
| 重启分公司进程后，控制台新增的规则会不会丢？ | 担心旧的 `node.yaml` 覆盖控制台配置 | **不会丢**。TreeSync 启动时自动对比版本号，数据库中更高版本的持久化配置会自动胜出，同时完整保留本机 `node.yaml` 中的数据库 `dsn` |
| 下属站级即将挂到这个新分公司下，怎么操作？ | 后续继续扩展 L2 站级 | 在站级部署 `treesync-node` 后，到集团控制台「节点与网络配置」→「新增下级节点」，把「归属上级节点」选为本新分公司、通信方式选「上下级双向直连」、勾选「容灾旁路」即可 |
