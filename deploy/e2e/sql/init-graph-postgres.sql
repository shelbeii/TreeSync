-- Real PostgreSQL 17 GraphSync Multi-Subgraph E2E Schema (Dedicated Sidecar Schema treesync_meta)
CREATE SCHEMA IF NOT EXISTS treesync_meta;
GRANT ALL PRIVILEGES ON SCHEMA treesync_meta TO treesync;
GRANT ALL PRIVILEGES ON SCHEMA public TO treesync;

CREATE TABLE IF NOT EXISTS public.biz_work_orders (
    order_id VARCHAR(64) PRIMARY KEY,
    station_id VARCHAR(64) NOT NULL DEFAULT '',
    title VARCHAR(255) NOT NULL DEFAULT '',
    status VARCHAR(32) NOT NULL DEFAULT 'OPEN',
    amount DOUBLE PRECISION NOT NULL DEFAULT 0,
    notes VARCHAR(500) NOT NULL DEFAULT '',
    local_cache_tag VARCHAR(128) NOT NULL DEFAULT '',
    updated_by VARCHAR(64) NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS public.sys_dict (
    dict_key VARCHAR(64) PRIMARY KEY,
    dict_group VARCHAR(64) NOT NULL DEFAULT '',
    dict_value VARCHAR(255) NOT NULL DEFAULT '',
    remark VARCHAR(255) NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS public.biz_finance_audit (
    audit_id VARCHAR(64) PRIMARY KEY,
    station_id VARCHAR(64) NOT NULL DEFAULT '',
    subject VARCHAR(255) NOT NULL DEFAULT '',
    amount DOUBLE PRECISION NOT NULL DEFAULT 0,
    approval_state VARCHAR(32) NOT NULL DEFAULT 'PENDING',
    remark VARCHAR(500) NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS public.biz_orders (
    order_id VARCHAR(64) PRIMARY KEY,
    customer_name VARCHAR(128) NOT NULL DEFAULT '',
    phone VARCHAR(64) NOT NULL DEFAULT '',
    email VARCHAR(128) NOT NULL DEFAULT '',
    id_card VARCHAR(64) NOT NULL DEFAULT '',
    contact_token VARCHAR(128) NOT NULL DEFAULT '',
    status VARCHAR(32) NOT NULL DEFAULT 'PAID',
    amount DOUBLE PRECISION NOT NULL DEFAULT 0,
    secret_cost DOUBLE PRECISION NOT NULL DEFAULT 0,
    notes VARCHAR(500) NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS public.ods_orders (
    _src_node VARCHAR(64) NOT NULL DEFAULT '',
    order_id VARCHAR(64) NOT NULL,
    cust_name VARCHAR(128) NOT NULL DEFAULT '',
    phone VARCHAR(64) NOT NULL DEFAULT '',
    email VARCHAR(128) NOT NULL DEFAULT '',
    id_card VARCHAR(64) NOT NULL DEFAULT '',
    contact_token VARCHAR(128) NOT NULL DEFAULT '',
    ingest_channel VARCHAR(64) NOT NULL DEFAULT '',
    status VARCHAR(32) NOT NULL DEFAULT 'PAID',
    amount DOUBLE PRECISION NOT NULL DEFAULT 0,
    notes VARCHAR(500) NOT NULL DEFAULT '',
    PRIMARY KEY (_src_node, order_id)
);

CREATE TABLE IF NOT EXISTS public.biz_parallel_metrics (
    metric_id VARCHAR(64) PRIMARY KEY,
    source_node VARCHAR(64) NOT NULL DEFAULT '',
    metric_val DOUBLE PRECISION NOT NULL DEFAULT 0,
    remark VARCHAR(255) NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS public.biz_stress_items (
    item_id VARCHAR(64) PRIMARY KEY,
    batch_tag VARCHAR(64) NOT NULL DEFAULT '',
    seq_num INTEGER NOT NULL DEFAULT 0,
    payload VARCHAR(500) NOT NULL DEFAULT '',
    amount DOUBLE PRECISION NOT NULL DEFAULT 0
);

GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO treesync;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO treesync;
