-- =============================================================================
-- TreeSync 一键初始化脚本（PostgreSQL 10 ~ 17+）
-- 用途：在目标业务库中以超级用户执行一次，即可完成【建同步账号 + 建独立边车 Schema + 建 13 张 _sync_* 表与 32 槽位 + 授权】
-- 使用前请替换下方两处占位符：
--   1. 将 'TreeSync@2026!' 替换为实际强密码（与 node.yaml 环境变量 TREESYNC_DB_PASSWORD 一致）
--   2. 如业务表不在 public Schema 下，请将下方 public 替换为实际业务 Schema 名
-- 说明：脚本全程幂等，支持重复安全执行；不会修改或删除任何现有业务表数据。
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 一、创建 TreeSync 专用登录账号（幂等）
-- -----------------------------------------------------------------------------
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'treesync') THEN
    CREATE ROLE treesync LOGIN PASSWORD 'TreeSync@2026!';
  END IF;
END
$$;

-- -----------------------------------------------------------------------------
-- 二、创建独立边车 Schema（推荐与业务 Schema 隔离）
-- -----------------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS "treesync_meta" AUTHORIZATION treesync;
ALTER SCHEMA "treesync_meta" OWNER TO treesync;

-- -----------------------------------------------------------------------------
-- 三、创建 13 张 _sync_* 边车表、索引及 32 槽位防环标记
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS "treesync_meta"."_sync_tx_marker" (
  id SMALLINT PRIMARY KEY,
  last_event_id VARCHAR(128) NOT NULL DEFAULT '',
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
COMMENT ON TABLE "treesync_meta"."_sync_tx_marker" IS 'TreeSync 同步回放事务标记表（32 槽位并发无热点锁）';

INSERT INTO "treesync_meta"."_sync_tx_marker" (id, last_event_id) VALUES
  (1,''),(2,''),(3,''),(4,''),(5,''),(6,''),(7,''),(8,''),
  (9,''),(10,''),(11,''),(12,''),(13,''),(14,''),(15,''),(16,''),
  (17,''),(18,''),(19,''),(20,''),(21,''),(22,''),(23,''),(24,''),
  (25,''),(26,''),(27,''),(28,''),(29,''),(30,''),(31,''),(32,'')
ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS "treesync_meta"."_sync_raw_capture" (
  raw_id BIGSERIAL PRIMARY KEY,
  table_name VARCHAR(128) NOT NULL,
  op VARCHAR(16) NOT NULL,
  pk_value VARCHAR(255) NOT NULL,
  before_json TEXT,
  after_json TEXT,
  captured_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
COMMENT ON TABLE "treesync_meta"."_sync_raw_capture" IS 'TreeSync 触发器原始变更暂存表（消费转入 _sync_outbox 后自动清空）';

CREATE TABLE IF NOT EXISTS "treesync_meta"."_sync_outbox" (
  seq_id BIGSERIAL PRIMARY KEY,
  event_id VARCHAR(128) NOT NULL UNIQUE,
  table_name VARCHAR(128) NOT NULL,
  op VARCHAR(32) NOT NULL,
  pk_column VARCHAR(128) NOT NULL,
  pk_value VARCHAR(255) NOT NULL,
  owner_node_id VARCHAR(128) NOT NULL DEFAULT '',
  old_owner_node_id VARCHAR(128) NOT NULL DEFAULT '',
  target_nodes_json TEXT NOT NULL DEFAULT '',
  origin_node_id VARCHAR(128) NOT NULL,
  origin_level INTEGER NOT NULL DEFAULT 0,
  origin_priority INTEGER NOT NULL DEFAULT 0,
  received_from VARCHAR(128) NOT NULL DEFAULT '',
  source_edge_id VARCHAR(128) NOT NULL DEFAULT '',
  hops_json TEXT NOT NULL DEFAULT '[]',
  hlc_ts BIGINT NOT NULL,
  hlc_logical BIGINT NOT NULL,
  hlc_node VARCHAR(128) NOT NULL,
  base_hlc VARCHAR(191) NOT NULL DEFAULT '',
  before_json TEXT NOT NULL DEFAULT '',
  after_json TEXT NOT NULL DEFAULT '',
  changed_cols_json TEXT NOT NULL DEFAULT '[]',
  config_version BIGINT NOT NULL DEFAULT 0,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_sync_outbox_table ON "treesync_meta"."_sync_outbox" (table_name);
CREATE INDEX IF NOT EXISTS idx_sync_outbox_created ON "treesync_meta"."_sync_outbox" (created_at);
CREATE INDEX IF NOT EXISTS idx_sync_outbox_created_seq ON "treesync_meta"."_sync_outbox" (created_at, seq_id);
CREATE INDEX IF NOT EXISTS idx_sync_outbox_op_seq ON "treesync_meta"."_sync_outbox" (op, seq_id DESC);
COMMENT ON TABLE "treesync_meta"."_sync_outbox" IS 'TreeSync 数据同步流水与发件箱账本表（支撑断网续传与有界 GC 清理）';

CREATE TABLE IF NOT EXISTS "treesync_meta"."_sync_applied_events" (
  event_id VARCHAR(128) PRIMARY KEY,
  table_name VARCHAR(128) NOT NULL,
  pk_value VARCHAR(255) NOT NULL,
  origin_node_id VARCHAR(128) NOT NULL,
  hlc VARCHAR(191) NOT NULL,
  status VARCHAR(32) NOT NULL DEFAULT 'APPLIED',
  applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_sync_applied_at ON "treesync_meta"."_sync_applied_events" (applied_at);
COMMENT ON TABLE "treesync_meta"."_sync_applied_events" IS 'TreeSync 已应用事件幂等去重表（与业务 DML 同事务写入防重复防环）';

CREATE TABLE IF NOT EXISTS "treesync_meta"."_sync_row_meta" (
  table_name VARCHAR(128) NOT NULL,
  pk_value VARCHAR(255) NOT NULL,
  last_hlc VARCHAR(191) NOT NULL,
  last_origin_node VARCHAR(128) NOT NULL,
  last_origin_level INTEGER NOT NULL DEFAULT 0,
  last_origin_priority INTEGER NOT NULL DEFAULT 0,
  last_event_id VARCHAR(128) NOT NULL,
  col_stamps_json TEXT NOT NULL DEFAULT '{}',
  is_deleted SMALLINT NOT NULL DEFAULT 0,
  owner_node_id VARCHAR(128) NOT NULL DEFAULT '',
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (table_name, pk_value)
);
CREATE INDEX IF NOT EXISTS idx_sync_row_meta_updated ON "treesync_meta"."_sync_row_meta" (updated_at);
CREATE INDEX IF NOT EXISTS idx_sync_row_meta_deleted_updated ON "treesync_meta"."_sync_row_meta" (is_deleted, updated_at);
CREATE INDEX IF NOT EXISTS idx_sync_row_meta_owner ON "treesync_meta"."_sync_row_meta" (table_name, owner_node_id);
COMMENT ON TABLE "treesync_meta"."_sync_row_meta" IS 'TreeSync 业务行与列级版本元数据表（支撑字段级合并、删除墓碑与零侵入边车归属路由）';

CREATE TABLE IF NOT EXISTS "treesync_meta"."_sync_checkpoints" (
  peer_node_id VARCHAR(128) NOT NULL,
  direction VARCHAR(32) NOT NULL,
  last_seq_id BIGINT NOT NULL DEFAULT 0,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (peer_node_id, direction)
);
COMMENT ON TABLE "treesync_meta"."_sync_checkpoints" IS 'TreeSync 节点间同步断点游标表';

CREATE TABLE IF NOT EXISTS "treesync_meta"."_sync_conflicts" (
  conflict_id VARCHAR(128) PRIMARY KEY,
  event_id VARCHAR(128) NOT NULL,
  table_name VARCHAR(128) NOT NULL,
  pk_column VARCHAR(128) NOT NULL,
  pk_value VARCHAR(255) NOT NULL,
  remote_op VARCHAR(32) NOT NULL DEFAULT '',
  owner_node_id VARCHAR(128) NOT NULL DEFAULT '',
  strategy VARCHAR(64) NOT NULL,
  status VARCHAR(32) NOT NULL,
  local_json TEXT NOT NULL DEFAULT '',
  remote_json TEXT NOT NULL DEFAULT '',
  merged_json TEXT NOT NULL DEFAULT '',
  local_hlc VARCHAR(191) NOT NULL DEFAULT '',
  remote_hlc VARCHAR(191) NOT NULL DEFAULT '',
  local_node VARCHAR(128) NOT NULL DEFAULT '',
  remote_node VARCHAR(128) NOT NULL DEFAULT '',
  remote_level INTEGER NOT NULL DEFAULT 0,
  resolution VARCHAR(64) NOT NULL DEFAULT '',
  summary TEXT NOT NULL DEFAULT '',
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  resolved_at TIMESTAMPTZ NULL
);
CREATE INDEX IF NOT EXISTS idx_sync_conflicts_status_time ON "treesync_meta"."_sync_conflicts" (status, resolved_at, created_at);
CREATE INDEX IF NOT EXISTS idx_sync_conflicts_status_created ON "treesync_meta"."_sync_conflicts" (status, created_at DESC, conflict_id DESC);
COMMENT ON TABLE "treesync_meta"."_sync_conflicts" IS 'TreeSync 数据并发冲突与人工仲裁队列表（PENDING 永不自动清理）';

CREATE TABLE IF NOT EXISTS "treesync_meta"."_sync_dlq" (
  dlq_id VARCHAR(128) PRIMARY KEY,
  event_id VARCHAR(128) NOT NULL,
  table_name VARCHAR(128) NOT NULL,
  pk_value VARCHAR(255) NOT NULL,
  payload_json TEXT NOT NULL,
  error_msg TEXT NOT NULL,
  retry_count INTEGER NOT NULL DEFAULT 0,
  status VARCHAR(32) NOT NULL DEFAULT 'PENDING',
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_sync_dlq_status_time ON "treesync_meta"."_sync_dlq" (status, created_at);
COMMENT ON TABLE "treesync_meta"."_sync_dlq" IS 'TreeSync 同步异常死信重试队列表（PENDING 永不自动清理）';

CREATE TABLE IF NOT EXISTS "treesync_meta"."_sync_config_store" (
  config_key VARCHAR(128) PRIMARY KEY,
  version BIGINT NOT NULL DEFAULT 0,
  payload_json TEXT NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
COMMENT ON TABLE "treesync_meta"."_sync_config_store" IS 'TreeSync 集群拓扑、同步规则与防撞纪元持久化表';

CREATE TABLE IF NOT EXISTS "treesync_meta"."_sync_leader_lease" (
  lease_key VARCHAR(128) PRIMARY KEY,
  holder_id VARCHAR(128) NOT NULL DEFAULT '',
  fencing_term BIGINT NOT NULL DEFAULT 0,
  expires_at_ms BIGINT NOT NULL DEFAULT 0,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
COMMENT ON TABLE "treesync_meta"."_sync_leader_lease" IS 'TreeSync 双机主备 HA 原子租约表（基于数据库服务器 UTC 时钟防脑裂）';

CREATE TABLE IF NOT EXISTS "treesync_meta"."_sync_schema_migrations" (
  version INTEGER PRIMARY KEY,
  name VARCHAR(128) NOT NULL,
  applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
COMMENT ON TABLE "treesync_meta"."_sync_schema_migrations" IS 'TreeSync 边车元数据库自动迁移记录表';

CREATE TABLE IF NOT EXISTS "treesync_meta"."_sync_users" (
  user_id VARCHAR(64) PRIMARY KEY,
  username VARCHAR(64) NOT NULL UNIQUE,
  display_name VARCHAR(128) NOT NULL DEFAULT '',
  password_hash VARCHAR(255) NOT NULL,
  role VARCHAR(32) NOT NULL DEFAULT 'viewer',
  enabled SMALLINT NOT NULL DEFAULT 1,
  must_change_password SMALLINT NOT NULL DEFAULT 0,
  failed_login_attempts INTEGER NOT NULL DEFAULT 0,
  locked_until_ms BIGINT NOT NULL DEFAULT 0,
  last_login_at_ms BIGINT NOT NULL DEFAULT 0,
  created_at_ms BIGINT NOT NULL DEFAULT 0,
  updated_at_ms BIGINT NOT NULL DEFAULT 0,
  created_by VARCHAR(64) NOT NULL DEFAULT ''
);
COMMENT ON TABLE "treesync_meta"."_sync_users" IS 'TreeSync 控制面用户账号与角色权限表';

CREATE TABLE IF NOT EXISTS "treesync_meta"."_sync_sessions" (
  token_hash VARCHAR(64) PRIMARY KEY,
  user_id VARCHAR(64) NOT NULL,
  created_at_ms BIGINT NOT NULL DEFAULT 0,
  expires_at_ms BIGINT NOT NULL DEFAULT 0,
  last_seen_at_ms BIGINT NOT NULL DEFAULT 0,
  client_ip VARCHAR(128) NOT NULL DEFAULT '',
  user_agent VARCHAR(255) NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_sync_sessions_user ON "treesync_meta"."_sync_sessions" (user_id);
CREATE INDEX IF NOT EXISTS idx_sync_sessions_expires ON "treesync_meta"."_sync_sessions" (expires_at_ms);
COMMENT ON TABLE "treesync_meta"."_sync_sessions" IS 'TreeSync 控制面服务端持久化登录会话表';

-- -----------------------------------------------------------------------------
-- 四、授予业务 Schema 与边车 Schema 权限（业务 Schema 默认为 public）
-- -----------------------------------------------------------------------------
-- 注：若生产库回收了 PUBLIC 的 CONNECT 权限，请同时执行：
--     GRANT CONNECT ON DATABASE <your_biz_db> TO treesync;
GRANT USAGE, CREATE ON SCHEMA public TO treesync;
GRANT SELECT, INSERT, UPDATE, DELETE, REFERENCES, TRIGGER ON ALL TABLES IN SCHEMA public TO treesync;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO treesync;
ALTER DEFAULT PRIVILEGES IN SCHEMA public
  GRANT SELECT, INSERT, UPDATE, DELETE, REFERENCES, TRIGGER ON TABLES TO treesync;
ALTER DEFAULT PRIVILEGES IN SCHEMA public
  GRANT USAGE, SELECT ON SEQUENCES TO treesync;
-- 注：若业务表由非 postgres 账号创建，请追加 FOR ROLE <app_owner_role>；
--     【重要】在 PostgreSQL 中，trigger_outbox 首次安装触发器即会执行 DROP TRIGGER IF EXISTS
--     （后续规则刷新/停用及 sync_ddl 对存量业务表执行 ALTER TABLE 亦然），PostgreSQL 要求具备业务表属主角色成员权限；
--     凡业务表属主为其他角色（如 postgres 或 app_owner），必须取消下一行注释并执行：
--     GRANT <app_owner_role> TO treesync;

GRANT ALL PRIVILEGES ON SCHEMA "treesync_meta" TO treesync;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA "treesync_meta" TO treesync;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA "treesync_meta" TO treesync;
ALTER TABLE "treesync_meta"."_sync_tx_marker" OWNER TO treesync;
ALTER TABLE "treesync_meta"."_sync_raw_capture" OWNER TO treesync;
ALTER TABLE "treesync_meta"."_sync_outbox" OWNER TO treesync;
ALTER TABLE "treesync_meta"."_sync_applied_events" OWNER TO treesync;
ALTER TABLE "treesync_meta"."_sync_row_meta" OWNER TO treesync;
ALTER TABLE "treesync_meta"."_sync_checkpoints" OWNER TO treesync;
ALTER TABLE "treesync_meta"."_sync_conflicts" OWNER TO treesync;
ALTER TABLE "treesync_meta"."_sync_dlq" OWNER TO treesync;
ALTER TABLE "treesync_meta"."_sync_config_store" OWNER TO treesync;
ALTER TABLE "treesync_meta"."_sync_leader_lease" OWNER TO treesync;
ALTER TABLE "treesync_meta"."_sync_schema_migrations" OWNER TO treesync;
ALTER TABLE "treesync_meta"."_sync_users" OWNER TO treesync;
ALTER TABLE "treesync_meta"."_sync_sessions" OWNER TO treesync;
