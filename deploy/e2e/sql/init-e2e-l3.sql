-- Initializes an independent DB (treesync_sub_e1a) for L3 dynamic node extension testing
CREATE DATABASE IF NOT EXISTS treesync_sub_e1a DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
GRANT ALL PRIVILEGES ON treesync_sub_e1a.* TO 'treesync'@'%';
FLUSH PRIVILEGES;

USE treesync_sub_e1a;

CREATE TABLE IF NOT EXISTS biz_work_orders (
    order_id VARCHAR(64) PRIMARY KEY,
    station_id VARCHAR(64) NOT NULL,
    title VARCHAR(255) NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'OPEN',
    amount DOUBLE NOT NULL DEFAULT 0,
    notes VARCHAR(500) NOT NULL DEFAULT '',
    local_cache_tag VARCHAR(128) NOT NULL DEFAULT '',
    updated_by VARCHAR(64) NOT NULL DEFAULT ''
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS biz_device_telemetry (
    device_id VARCHAR(64) PRIMARY KEY,
    station_id VARCHAR(64) NOT NULL,
    metric_name VARCHAR(128) NOT NULL,
    metric_value DOUBLE NOT NULL DEFAULT 0,
    health_status VARCHAR(32) NOT NULL DEFAULT 'NORMAL',
    updated_by VARCHAR(64) NOT NULL DEFAULT ''
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS biz_pricing_policy (
    policy_id VARCHAR(64) PRIMARY KEY,
    org_id VARCHAR(64) NOT NULL,
    product_name VARCHAR(128) NOT NULL,
    unit_price DOUBLE NOT NULL DEFAULT 0,
    effective_date VARCHAR(32) NOT NULL DEFAULT ''
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS sys_dict (
    dict_key VARCHAR(64) PRIMARY KEY,
    dict_group VARCHAR(64) NOT NULL,
    dict_value VARCHAR(255) NOT NULL,
    remark VARCHAR(255) NOT NULL DEFAULT ''
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS biz_finance_audit (
    audit_id VARCHAR(64) PRIMARY KEY,
    station_id VARCHAR(64) NOT NULL,
    subject VARCHAR(255) NOT NULL,
    amount DOUBLE NOT NULL DEFAULT 0,
    approval_state VARCHAR(32) NOT NULL DEFAULT 'PENDING',
    remark VARCHAR(500) NOT NULL DEFAULT ''
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS biz_station_notes (
    note_id VARCHAR(64) PRIMARY KEY,
    station_id VARCHAR(64) NOT NULL,
    content VARCHAR(500) NOT NULL DEFAULT '',
    updated_by VARCHAR(64) NOT NULL DEFAULT ''
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS biz_sensor_uplink (
    reading_id VARCHAR(64) PRIMARY KEY,
    station_id VARCHAR(64) NOT NULL,
    val DOUBLE NOT NULL DEFAULT 0,
    tag VARCHAR(64) NOT NULL DEFAULT ''
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS local_audit_logs (
    log_id VARCHAR(64) PRIMARY KEY,
    node_id VARCHAR(64) NOT NULL,
    message VARCHAR(500) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
