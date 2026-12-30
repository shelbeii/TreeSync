-- TreeSync 生产级 MySQL 8.0 示例业务表初始化脚本
-- 适用于集团级、分公司级、站级部署同一套前后端业务的数据库实例

CREATE DATABASE IF NOT EXISTS treesync_biz DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE treesync_biz;

-- 1. 工单表（双向子树路由 + 过滤草稿 + 排除本地缓存列 + 字段级无损合并）
CREATE TABLE IF NOT EXISTS biz_work_orders (
    order_id VARCHAR(64) PRIMARY KEY,
    station_id VARCHAR(64) NOT NULL,
    title VARCHAR(255) NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'OPEN',
    amount DECIMAL(12,2) NOT NULL DEFAULT 0.00,
    notes TEXT,
    local_cache_tag VARCHAR(128) NOT NULL DEFAULT '',
    updated_by VARCHAR(64) NOT NULL DEFAULT '',
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_wo_station (station_id),
    INDEX idx_wo_status (status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 2. 设备状态台账（站级现场优先 LOWER_LEVEL_WINS）
CREATE TABLE IF NOT EXISTS biz_device_telemetry (
    device_id VARCHAR(64) PRIMARY KEY,
    station_id VARCHAR(64) NOT NULL,
    metric_name VARCHAR(128) NOT NULL,
    metric_value DOUBLE NOT NULL DEFAULT 0,
    health_status VARCHAR(32) NOT NULL DEFAULT 'NORMAL',
    updated_by VARCHAR(64) NOT NULL DEFAULT '',
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_dev_station (station_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 3. 价格策略表（归属向下级联 + 上级权威优先 HIGHER_LEVEL_WINS）
CREATE TABLE IF NOT EXISTS biz_pricing_policy (
    policy_id VARCHAR(64) PRIMARY KEY,
    org_id VARCHAR(64) NOT NULL,
    product_name VARCHAR(128) NOT NULL,
    unit_price DECIMAL(10,4) NOT NULL DEFAULT 0,
    effective_date VARCHAR(32) NOT NULL DEFAULT '',
    INDEX idx_pol_org (org_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 4. 系统基础字典（全局广播表 BROADCAST）
CREATE TABLE IF NOT EXISTS sys_dict (
    dict_key VARCHAR(64) PRIMARY KEY,
    dict_group VARCHAR(64) NOT NULL,
    dict_value VARCHAR(255) NOT NULL,
    remark VARCHAR(255) NOT NULL DEFAULT ''
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 5. 财务核销表（高敏感金额，人工仲裁 MANUAL_REVIEW）
CREATE TABLE IF NOT EXISTS biz_finance_audit (
    audit_id VARCHAR(64) PRIMARY KEY,
    station_id VARCHAR(64) NOT NULL,
    subject VARCHAR(255) NOT NULL,
    amount DECIMAL(14,2) NOT NULL DEFAULT 0.00,
    approval_state VARCHAR(32) NOT NULL DEFAULT 'PENDING',
    remark VARCHAR(500) NOT NULL DEFAULT '',
    INDEX idx_fin_station (station_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 6. 本地日志表（未启用同步 — 演示选择性不同步表）
CREATE TABLE IF NOT EXISTS local_audit_logs (
    log_id VARCHAR(64) PRIMARY KEY,
    node_id VARCHAR(64) NOT NULL,
    message TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 7. 预建独立边车库与 Binlog 复制权限，使 deploy/config/*.yaml 取消注释 meta_db 或切至 mysql_binlog 即开箱可用
CREATE DATABASE IF NOT EXISTS treesync_meta DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
GRANT ALL PRIVILEGES ON treesync_meta.* TO 'treesync'@'%';
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'treesync'@'%';
FLUSH PRIVILEGES;
