-- =============================================================================
-- TreeSync 一键初始化脚本（MySQL 5.7+ / 8.0 / 8.4 / 9.x / MariaDB 10.2+）
-- 用途：单次执行即可完成【建独立边车库 + 建 13 张 _sync_* 表与 32 槽位 + 建同步账号 + 授权】
-- 使用前请替换下方两处占位符：
--   1. 将 `your_biz_db` 替换为实际业务数据库名（如 `zhsd_pro`）
--   2. 将 `TreeSync@2026!` 替换为实际强密码（与 node.yaml 环境变量 TREESYNC_DB_PASSWORD 一致）
-- 说明：脚本全程幂等，支持重复安全执行；不会修改或删除任何现有业务表数据。
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 一、创建独立边车元数据库（推荐与业务库隔离，保持业务库零新增表）
-- -----------------------------------------------------------------------------
CREATE DATABASE IF NOT EXISTS `treesync_meta`
  DEFAULT CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

-- -----------------------------------------------------------------------------
-- 二、创建 13 张 _sync_* 边车表、索引及 32 槽位防环标记
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS `treesync_meta`.`_sync_tx_marker` (
  id TINYINT PRIMARY KEY COMMENT '32 槽位条带化主键（1..32，并发分片无热点锁）',
  last_event_id VARCHAR(128) NOT NULL DEFAULT '' COMMENT '当前回放事务对应的同步事件 ID',
  updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '最后更新时间'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 同步回放事务标记表（用于 MySQL Binlog CDC 识别并跳过回放事务防循环同步）';

INSERT IGNORE INTO `treesync_meta`.`_sync_tx_marker` (id, last_event_id) VALUES
  (1,''),(2,''),(3,''),(4,''),(5,''),(6,''),(7,''),(8,''),
  (9,''),(10,''),(11,''),(12,''),(13,''),(14,''),(15,''),(16,''),
  (17,''),(18,''),(19,''),(20,''),(21,''),(22,''),(23,''),(24,''),
  (25,''),(26,''),(27,''),(28,''),(29,''),(30,''),(31,''),(32,'');

CREATE TABLE IF NOT EXISTS `treesync_meta`.`_sync_raw_capture` (
  raw_id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '原始捕获自增序号',
  table_name VARCHAR(128) NOT NULL COMMENT '发生变更的业务表名',
  op VARCHAR(16) NOT NULL COMMENT '操作类型（INSERT / UPDATE / DELETE）',
  pk_value VARCHAR(255) NOT NULL COMMENT '业务记录主键值（字符串化，联合主键用 | 拼接）',
  before_json LONGTEXT COMMENT '变更前整行数据快照（JSON）',
  after_json LONGTEXT COMMENT '变更后整行数据快照（JSON）',
  captured_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP COMMENT '触发器捕获时间'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 触发器原始变更暂存表（同事务写入，被引擎消费转入 _sync_outbox 后自动清空）';

CREATE TABLE IF NOT EXISTS `treesync_meta`.`_sync_outbox` (
  seq_id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '本节点顺序发件箱序号（供邻居节点断点续传拉取）',
  event_id VARCHAR(128) NOT NULL UNIQUE COMMENT '全局唯一同步事件 ID',
  table_name VARCHAR(128) NOT NULL COMMENT '业务表名',
  op VARCHAR(32) NOT NULL COMMENT '操作类型（INSERT / UPDATE / DELETE / REVOKE_DELETE / REPAIR_UPSERT / DDL）',
  pk_column VARCHAR(128) NOT NULL COMMENT '业务主键/逻辑同步键列名',
  pk_value VARCHAR(255) NOT NULL COMMENT '业务记录主键值',
  owner_node_id VARCHAR(128) DEFAULT '' COMMENT '当前记录归属拓扑节点 ID',
  old_owner_node_id VARCHAR(128) DEFAULT '' COMMENT '跨节点调拨前的原归属节点 ID',
  target_nodes_json TEXT COMMENT '显式目标节点列表 JSON（用于撤回/定向修复）',
  origin_node_id VARCHAR(128) NOT NULL COMMENT '事件最初产生的源头节点 ID',
  origin_level INT NOT NULL DEFAULT 0 COMMENT '源头节点树层级（L0 集团 / L1 分公司 / L2 站级 / L3+ 子站）',
  origin_priority INT NOT NULL DEFAULT 0 COMMENT '源头节点图优先级权重（用于 NODE_PRIORITY_WINS 冲突仲裁）',
  received_from VARCHAR(128) DEFAULT '' COMMENT '中继接收来源邻居节点 ID（用于防回传防环）',
  source_edge_id VARCHAR(128) NOT NULL DEFAULT '' COMMENT '图模式中继事件的入边 ID（用于防折返与白名单中继）',
  hops_json TEXT COMMENT '事件传播跳点路径 JSON 数组',
  hlc_ts BIGINT NOT NULL COMMENT '混合逻辑时钟物理毫秒时间戳',
  hlc_logical INT UNSIGNED NOT NULL COMMENT '混合逻辑时钟逻辑计数器',
  hlc_node VARCHAR(128) NOT NULL COMMENT '混合逻辑时钟节点标识（用于全序决胜）',
  base_hlc VARCHAR(191) DEFAULT '' COMMENT '修改前的基线 HLC 版本（用于并发冲突检测）',
  before_json LONGTEXT COMMENT '变更前投影列快照（JSON）',
  after_json LONGTEXT COMMENT '变更后投影列快照（JSON）',
  changed_cols_json TEXT COMMENT '本次实际变更的列名列表 JSON（用于字段级 CRDT 合并）',
  config_version BIGINT NOT NULL DEFAULT 0 COMMENT '产生该事件时的集群配置版本号',
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP COMMENT '事件入队时间',
  INDEX idx_outbox_table (table_name),
  INDEX idx_outbox_created (created_at),
  INDEX idx_outbox_created_seq (created_at, seq_id),
  INDEX idx_outbox_op_seq (op, seq_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 数据同步流水与发件箱账本表（支撑断网续传与有界 GC 清理）';

CREATE TABLE IF NOT EXISTS `treesync_meta`.`_sync_applied_events` (
  event_id VARCHAR(128) PRIMARY KEY COMMENT '全局唯一同步事件 ID（强幂等去重主键）',
  table_name VARCHAR(128) NOT NULL COMMENT '业务表名',
  pk_value VARCHAR(255) NOT NULL COMMENT '业务记录主键值',
  origin_node_id VARCHAR(128) NOT NULL COMMENT '事件源头节点 ID',
  hlc VARCHAR(191) NOT NULL COMMENT '事件混合逻辑时钟字符串',
  status VARCHAR(32) NOT NULL DEFAULT 'APPLIED' COMMENT '应用状态（APPLIED / KEEP_LOCAL / CONFLICT_PENDING / DLQ / RELAY_ONLY 等）',
  applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP COMMENT '本地应用时间',
  INDEX idx_applied_at (applied_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 已应用事件幂等去重表（与业务 DML 同事务写入，防重复投递与防循环同步）';

CREATE TABLE IF NOT EXISTS `treesync_meta`.`_sync_row_meta` (
  table_name VARCHAR(128) NOT NULL COMMENT '业务表名',
  pk_value VARCHAR(255) NOT NULL COMMENT '业务记录主键值',
  last_hlc VARCHAR(191) NOT NULL COMMENT '该行最新胜出的混合逻辑时钟（HLC）',
  last_origin_node VARCHAR(128) NOT NULL COMMENT '该行最新写入来源节点 ID',
  last_origin_level INT NOT NULL DEFAULT 0 COMMENT '该行最新写入来源节点层级',
  last_origin_priority INT NOT NULL DEFAULT 0 COMMENT '该行最新写入来源节点图优先级权重',
  last_event_id VARCHAR(128) NOT NULL COMMENT '该行最新应用的同步事件 ID',
  col_stamps_json LONGTEXT COMMENT '列级 HLC 版本映射 JSON（支撑 FIELD_MERGE 字段级无损合并及删除墓碑）',
  is_deleted TINYINT NOT NULL DEFAULT 0 COMMENT '是否已删除墓碑标记（1=已删墓碑，加速有界 GC 索引扫描）',
  owner_node_id VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'TreeSync 边车托管的记录归属节点 ID（零侵入业务表路由与在线调拨）',
  updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '元数据最后更新时间',
  PRIMARY KEY (table_name, pk_value),
  INDEX idx_row_meta_updated (updated_at),
  INDEX idx_row_meta_deleted_updated (is_deleted, updated_at),
  INDEX idx_row_meta_owner (table_name, owner_node_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 业务行与列级版本元数据表（记录每行每列最新 HLC 与边车归属节点，活跃行永不清理）';

CREATE TABLE IF NOT EXISTS `treesync_meta`.`_sync_checkpoints` (
  peer_node_id VARCHAR(128) NOT NULL COMMENT '对端邻居节点 ID（Tree 模式）或边级游标键 edge:<edgeID>（GraphSync 模式）',
  direction VARCHAR(32) NOT NULL COMMENT '同步方向（pull / push / peer_pull_ack）',
  last_seq_id BIGINT NOT NULL DEFAULT 0 COMMENT '已确认同步到的 _sync_outbox.seq_id 游标位置',
  updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '游标最后推进时间',
  PRIMARY KEY (peer_node_id, direction)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 节点间同步断点游标表（断网恢复后精确续传并保护 Outbox GC 水位）';

CREATE TABLE IF NOT EXISTS `treesync_meta`.`_sync_conflicts` (
  conflict_id VARCHAR(128) PRIMARY KEY COMMENT '冲突记录唯一 UUID',
  event_id VARCHAR(128) NOT NULL COMMENT '触发冲突的远端同步事件 ID',
  table_name VARCHAR(128) NOT NULL COMMENT '业务表名',
  pk_column VARCHAR(128) NOT NULL COMMENT '业务主键列名',
  pk_value VARCHAR(255) NOT NULL COMMENT '业务记录主键值',
  remote_op VARCHAR(32) NOT NULL DEFAULT '' COMMENT '触发冲突的远端操作类型（INSERT / UPDATE / DELETE）',
  owner_node_id VARCHAR(128) DEFAULT '' COMMENT '记录归属节点 ID',
  strategy VARCHAR(64) NOT NULL COMMENT '命中的冲突解决策略（FIELD_MERGE / HLC_LWW / HIGHER_LEVEL_WINS / LOWER_LEVEL_WINS / MANUAL_REVIEW / NODE_PRIORITY_WINS / SOURCE_WINS / TARGET_WINS）',
  status VARCHAR(32) NOT NULL COMMENT '冲突处理状态（PENDING 待人工仲裁 / AUTO_RESOLVED 已自动解决 / RESOLVED 已人工裁决）',
  local_json LONGTEXT COMMENT '冲突时本地行数据快照（JSON）',
  remote_json LONGTEXT COMMENT '冲突时远端行数据快照（JSON）',
  merged_json LONGTEXT COMMENT '仲裁/合并后的最终行数据快照（JSON）',
  local_hlc VARCHAR(191) DEFAULT '' COMMENT '本地版本 HLC',
  remote_hlc VARCHAR(191) DEFAULT '' COMMENT '远端版本 HLC',
  local_node VARCHAR(128) DEFAULT '' COMMENT '本地修改来源节点 ID',
  remote_node VARCHAR(128) DEFAULT '' COMMENT '远端修改来源节点 ID',
  remote_level INT NOT NULL DEFAULT 0 COMMENT '远端节点树层级',
  resolution VARCHAR(64) DEFAULT '' COMMENT '裁决动作（KEEP_LOCAL / ACCEPT_REMOTE / CUSTOM_MERGE 等）',
  summary TEXT COMMENT '冲突差异与仲裁结果摘要说明',
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP COMMENT '冲突发现时间',
  resolved_at TIMESTAMP NULL COMMENT '冲突解决时间',
  INDEX idx_conflicts_status_time (status, resolved_at, created_at),
  INDEX idx_conflicts_status_created (status, created_at, conflict_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 数据并发冲突与人工仲裁队列表（PENDING 永不自动清理）';

CREATE TABLE IF NOT EXISTS `treesync_meta`.`_sync_dlq` (
  dlq_id VARCHAR(128) PRIMARY KEY COMMENT '死信记录唯一 UUID',
  event_id VARCHAR(128) NOT NULL COMMENT '失败的同步事件 ID',
  table_name VARCHAR(128) NOT NULL COMMENT '业务表名',
  pk_value VARCHAR(255) NOT NULL COMMENT '业务记录主键值',
  payload_json LONGTEXT NOT NULL COMMENT '完整同步事件报文（JSON，供故障排除后原样重试）',
  error_msg TEXT NOT NULL COMMENT '本地回放失败的详细错误信息',
  retry_count INT NOT NULL DEFAULT 0 COMMENT '已手动重试次数',
  status VARCHAR(32) NOT NULL DEFAULT 'PENDING' COMMENT '死信状态（PENDING 待处理 / RETRIED 重试成功 / DISMISSED 已忽略）',
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP COMMENT '进入死信队列时间',
  INDEX idx_dlq_status_time (status, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 同步异常死信重试队列表（单条隔离不阻塞正常表，PENDING 永不自动清理）';

CREATE TABLE IF NOT EXISTS `treesync_meta`.`_sync_config_store` (
  config_key VARCHAR(128) PRIMARY KEY COMMENT '配置键名（cluster_config / node_epoch / binlog_checkpoint / watermark_poll_checkpoint / history_gaps / gap_recovery_jobs / last_config_publish / mysql_ha_source / graph_draft / graph_layout 等）',
  version BIGINT NOT NULL DEFAULT 0 COMMENT '集群配置递增版本号（高于 YAML v1 时重启优先恢复）',
  payload_json LONGTEXT NOT NULL COMMENT '配置快照 JSON（不含数据库明文 DSN）',
  updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '配置最后保存时间'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 集群拓扑、同步规则、防撞纪元与 Binlog 位点持久化表';

CREATE TABLE IF NOT EXISTS `treesync_meta`.`_sync_leader_lease` (
  lease_key VARCHAR(128) PRIMARY KEY COMMENT '主备租约键（leader_lease_<node_id>）',
  holder_id VARCHAR(128) NOT NULL DEFAULT '' COMMENT '当前持有主节点租约的实例 ID',
  fencing_term BIGINT NOT NULL DEFAULT 0 COMMENT '单调递增防脑裂 Fencing Term 纪元号',
  expires_at_ms BIGINT NOT NULL DEFAULT 0 COMMENT '基于数据库 UTC 时钟的租约过期毫秒时间戳',
  updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '租约最后续期时间'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 双机主备 HA 原子租约表（基于数据库服务器 UTC 时钟防 NTP 漂移脑裂）';

CREATE TABLE IF NOT EXISTS `treesync_meta`.`_sync_schema_migrations` (
  version INT PRIMARY KEY COMMENT '边车库 Schema 自动迁移版本号',
  name VARCHAR(128) NOT NULL COMMENT '迁移项名称',
  applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP COMMENT '执行时间'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 边车元数据库自动迁移记录表';

CREATE TABLE IF NOT EXISTS `treesync_meta`.`_sync_users` (
  user_id VARCHAR(64) PRIMARY KEY COMMENT '用户唯一 ID（UUID）',
  username VARCHAR(64) NOT NULL UNIQUE COMMENT '登录用户名（小写唯一，3~64 位）',
  display_name VARCHAR(128) NOT NULL DEFAULT '' COMMENT '显示名称',
  password_hash VARCHAR(255) NOT NULL COMMENT 'bcrypt 密码哈希',
  role VARCHAR(32) NOT NULL DEFAULT 'viewer' COMMENT '角色（admin 管理员 / operator 运维操作员 / viewer 只读观察员）',
  enabled TINYINT NOT NULL DEFAULT 1 COMMENT '是否启用（1=启用，0=禁用）',
  must_change_password TINYINT NOT NULL DEFAULT 0 COMMENT '是否需在下次登录时强制修改密码（1=是，0=否）',
  failed_login_attempts INT NOT NULL DEFAULT 0 COMMENT '连续登录失败次数',
  locked_until_ms BIGINT NOT NULL DEFAULT 0 COMMENT '账号临时锁定截止时间戳（UTC 毫秒，0=未锁定）',
  last_login_at_ms BIGINT NOT NULL DEFAULT 0 COMMENT '最近登录成功时间戳（UTC 毫秒）',
  created_at_ms BIGINT NOT NULL DEFAULT 0 COMMENT '创建时间戳（UTC 毫秒）',
  updated_at_ms BIGINT NOT NULL DEFAULT 0 COMMENT '最后更新时间戳（UTC 毫秒）',
  created_by VARCHAR(64) NOT NULL DEFAULT '' COMMENT '创建者用户名'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 控制面用户账号与角色权限表';

CREATE TABLE IF NOT EXISTS `treesync_meta`.`_sync_sessions` (
  token_hash VARCHAR(64) PRIMARY KEY COMMENT '会话令牌 SHA-256 十六进制哈希',
  user_id VARCHAR(64) NOT NULL COMMENT '关联用户 ID（_sync_users.user_id）',
  created_at_ms BIGINT NOT NULL DEFAULT 0 COMMENT '会话签发时间戳（UTC 毫秒）',
  expires_at_ms BIGINT NOT NULL DEFAULT 0 COMMENT '会话过期时间戳（UTC 毫秒）',
  last_seen_at_ms BIGINT NOT NULL DEFAULT 0 COMMENT '最近活跃时间戳（UTC 毫秒）',
  client_ip VARCHAR(128) NOT NULL DEFAULT '' COMMENT '登录客户端 IP',
  user_agent VARCHAR(255) NOT NULL DEFAULT '' COMMENT '登录客户端 User-Agent',
  INDEX idx_sync_sessions_user (user_id),
  INDEX idx_sync_sessions_expires (expires_at_ms)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 控制面服务端持久化登录会话表';

-- -----------------------------------------------------------------------------
-- 三、创建 TreeSync 专用数据库账号并授予最小必需权限
--     （如节点以容器连接宿主机 MySQL，可将 '127.0.0.1' 改为 '%'）
-- -----------------------------------------------------------------------------
CREATE USER IF NOT EXISTS 'treesync'@'127.0.0.1' IDENTIFIED BY 'TreeSync@2026!';
-- CREATE USER IF NOT EXISTS 'treesync'@'%' IDENTIFIED BY 'TreeSync@2026!';

-- 业务库权限（请将 `your_biz_db` 替换为实际业务库名；含 CREATE/ALTER/REFERENCES 以支持安全 DDL 与外键同步）
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, INDEX, REFERENCES, TRIGGER
  ON `your_biz_db`.* TO 'treesync'@'127.0.0.1';

-- 独立边车库全部权限
GRANT ALL PRIVILEGES ON `treesync_meta`.* TO 'treesync'@'127.0.0.1';

-- 【可选】如该节点采用零触发器的 mysql_binlog 模式，取消下一行注释（并确保 my.cnf 开启 binlog_format=ROW 与 binlog_row_image=FULL）：
-- GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'treesync'@'127.0.0.1';

-- 立即刷新授权表使上述账号与权限生效（确保不依赖下方可选全局参数权限）
FLUSH PRIVILEGES;

-- 【按需取消注释】自建 MySQL 使用 trigger_outbox 模式且开启 Binlog 时，取消下一行注释并写入 my.cnf [mysqld] 防止建触发器报 1419 错误；
-- 托管云 RDS（无 SUPER 权限）请在云控制台参数组开启 log_bin_trust_function_creators = 1；使用 mysql_binlog 模式无需此项：
-- SET GLOBAL log_bin_trust_function_creators = 1;
