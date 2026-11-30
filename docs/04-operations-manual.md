# TreeSync 生产部署与运维手册（MySQL 8.0 多级集群）

> **文档编号**：TS-DOC-04  
> **版本**：v1.0.0  
> **适用环境**：MySQL 5.7.8+ / MySQL 8.0+，Linux / Windows 服务器，Docker / 裸金属单二进制部署

---

## 1. 部署前准备（MySQL 8.0 规范）

### 1.1 最小数据库权限配置

为每个服务器的 TreeSync Agent 创建独立 MySQL 账号（避免使用 `root`）：

```sql
CREATE USER 'treesync'@'%' IDENTIFIED BY 'StrongPassword!2026';
-- TriggerOutbox 模式所需权限（推荐）
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, TRIGGER, ALTER, INDEX
  ON your_biz_db.* TO 'treesync'@'%';
-- 若启用 mysql_binlog 模式，额外授予：
-- GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'treesync'@'%';
FLUSH PRIVILEGES;
```

### 1.2 全局主键防冲突规范（关键）

多级服务器均会向同一张业务表写入新记录，请遵循以下两种方案之一：

1. **推荐方案（新表或可改造表）**：主键采用全局唯一 ID（雪花算法 Snowflake / UUIDv7 / 业务单号如 `WO-{station}-{seq}`）。
2. **存量自增表兼容方案（无需改业务代码）**：
   - **方法 A（MySQL 自增步长与偏移）**：在各节点 `my.cnf` 中配置互不重叠的自增序列，例如预留最多 100 台服务器：
     - 集团节点：`auto_increment_increment = 100`, `auto_increment_offset = 1`
     - 华东分公司：`auto_increment_increment = 100`, `auto_increment_offset = 2`
     - 上海一号站：`auto_increment_increment = 100`, `auto_increment_offset = 3`
   - **方法 B（逻辑同步键）**：在同步规则中将 `primary_key` 设为全局唯一的业务自然键（如 `order_no`）或 `sync_uid` 唯一索引列，并在 `exclude_columns` 中排除本地代理自增 `id`！

---

## 2. 非对称网络生产部署拓扑推荐

针对真实网络环境（集团可直连分公司与站级、分公司与站级互通、站级不可访问集团、分公司访问集团需跳板机）：

| 链路 | 推荐 `transport_mode` | 防火墙端口开放要求 | 特点说明 |
| --- | --- | --- | --- |
| **集团 ↔ 分公司** | `reverse_ws_tunnel`（首选）或 `parent_pull_push` | 仅需集团出站访问分公司 `:18080`；**集团无需开放入站端口，无需依赖跳板机** | 连接由集团单向发起，数据全双工毫秒级双向流动 |
| **集团 ↔ 分公司（合规强制跳板机场景）** | `ssh_bastion` | 分公司出站访问跳板机 `:22`，跳板机访问集团 `:18080` | TreeSync 内置原生 Go SSH 客户端自动建隧道与断线重连 |
| **分公司 ↔ 站级** | `direct_push_pull` | 分公司与站级双向访问 `:18080` | 双向直连毫秒级推拉 |
| **集团 -> 站级（容灾旁路）** | `allow_direct_failover: true` | 仅需集团出站访问站级 `:18080`（天然满足） | 分公司宕机时集团自动直连站级，分公司恢复后自动幂等补齐 |

---

## 3. 快速部署方式

### 方式一：单二进制裸金属/虚拟机部署（极简轻量，< 30MB 内存）

1. 编译无 CGO 依赖的单二进制（可在任意平台交叉编译 Linux/Windows）：
   ```bash
   # 构建前端静态页面
   cd frontend && npm install && npm run build

   # 编译后端二进制（Linux x86_64 示例）
   cd ../backend
   GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -o treesync ./cmd/treesync
   ```
2. 分别将 `treesync` 二进制、对应 YAML 配置文件（参考 `deploy/config/`）以及集团节点的 `frontend/dist` 拷贝到各服务器：
   ```bash
   # 集团服务器（同时开启 Web 管理控制台 :8080 和数据面 :18080）
   ./treesync serve --config /etc/treesync/group-hq.yaml --ui-dir /opt/treesync/dist

   # 分公司服务器（仅数据面 :18080）
   ./treesync serve --config /etc/treesync/branch-east.yaml

   # 站级服务器（仅数据面 :18080）
   ./treesync serve --config /etc/treesync/station-e1.yaml
   ```

### 方式二：Docker Compose 一键拉起真实多节点 MySQL 8.0 集群

```bash
cd deploy
docker compose -f docker-compose.mysql-cluster.yml up -d --build
# 访问集团管理控制台：http://localhost:8080
```

### 方式三：零依赖 10 秒体验 6 节点沙箱演示集群

```bash
cd backend
./treesync demo --port 8080 --ui-dir ../frontend/dist
# 浏览器打开 http://127.0.0.1:8080 即可体验完整集团-分公司-站级双向同步、断网容灾、冲突仲裁与对账修复！
```

---

## 4. 监控告警与日常运维 SOP

### 4.1 Prometheus 监控采集

集团及任意开启控制台的节点均暴露 `GET /metrics`：

- `treesync_nodes_online` / `treesync_nodes_total`：节点存活监控（告警：`online < total` 持续 1 分钟）
- `treesync_conflicts_pending`：待人工仲裁冲突数（告警：`> 0` 立即通知管理员）
- `treesync_dlq_pending`：死信隔离队列积压数（告警：`> 0` 检查目标表结构或约束）
- `treesync_events_applied_total` & `treesync_outbox_seq`：同步吞吐与积压观测

### 4.2 变更与运维标准操作（SOP）

1. **新增下属分公司/站级/四级子站**：无需停机，直接在 Web 控制台【节点与网络配置】挂载新节点，系统自动下发配置并触发全量作用域快照初始化。
2. **新增或调整同步表/列/行过滤规则**：在【选择性同步规则】修改并保存，`config_version` 自动递增并热更新全树触发器，业务零中断。
3. **业务表发版加字段（DDL 演进）**：保持默认 `IGNORE_EXTRA_COLS` 策略，可按任意顺序灰度升级集团/分公司/站级数据库，全程同步不报错不中断；若需强校验可切换 `SEND_TO_DLQ`，待全部节点升级完 DDL 后在控制台一键重试死信队列。
4. **定期巡检与漂移修复**：建议每周或大促/备库恢复后，在【一致性对账修复】对核心业务表执行 16 分桶 Merkle 对账，发现偏差点击一键修复。
