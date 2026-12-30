package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"golang.org/x/sync/singleflight"
)

// MySQLAdapter implements DBAdapter for MySQL 5.6 / 5.7 / 8.0 / 8.4 / 9.x, Percona Server,
// and MariaDB 10.x / 11.x databases with automatic runtime version & capability detection.
//   - MySQL >= 8.0.20 (incl. 8.4 LTS & 9.x): uses row-alias upsert (`AS _ts_new`) with zero deprecation warnings.
//   - MySQL 5.6 / 5.7.0~5.7.7 / MariaDB < 10.2.3: automatically degrades trigger JSON serialization
//     to safe CONCAT escaping and caps _sync_row_meta PK length within 767-byte Antelope limit.
//   - Loop suppression uses connection-scoped session variables (@treesync_applying = 1)
//     AND writes a marker row into _sync_tx_marker for MySQL Binlog CDC compatibility.
//   - When metaDB is set (e.g. "treesync_meta"), all _sync_* sidecar tables are isolated
//     in that dedicated database on the same instance while preserving cross-schema InnoDB ACID transactions.
type mysqlTableWriteMeta struct {
	colTypes  map[string]string // lowercase column name -> raw SQL COLUMN_TYPE (e.g. "varchar(64)", "datetime", "tinyint(1)")
	pkTypes   map[string]LogicalType
	fetchedAt time.Time
}

const mysqlTableWriteMetaTTL = 30 * time.Second

type MySQLAdapter struct {
	db                  *sql.DB
	dsn                 string
	metaDB              string
	serverInfo          MySQLServerInfo
	timeLoc             *time.Location
	markerSlot          atomic.Uint32
	binlogMarkerEnabled atomic.Bool // Enabled only for mysql_binlog CDC (default true for standalone safety)
	pkTypeCache         sync.Map      // tableName -> cachedPKTypesEntry
	writeMetaCache      sync.Map      // tableName -> mysqlTableWriteMeta
	writeMetaSF         singleflight.Group
	ddlSemOnce          sync.Once
	ddlSem              chan struct{}
}

func (a *MySQLAdapter) acquireDDLSem(ctx context.Context) error {
	a.ddlSemOnce.Do(func() {
		a.ddlSem = make(chan struct{}, 1)
	})
	select {
	case a.ddlSem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (a *MySQLAdapter) releaseDDLSem() {
	if a.ddlSem != nil {
		<-a.ddlSem
	}
}

func boundedMySQLLockWaitSeconds(ctx context.Context) int {
	sec := 5
	if dl, ok := ctx.Deadline(); ok {
		rem := int(time.Until(dl).Seconds())
		if rem < 1 {
			rem = 1
		}
		if rem < sec {
			sec = rem
		}
	}
	if sec < 1 {
		sec = 1
	}
	if sec > 10 {
		sec = 10
	}
	return sec
}

// setMySQLBoundedLockWaitTimeout pins a short session lock_wait_timeout on conn so DDL/MDL
// waits cannot stall for MySQL's default 1-year timeout and pile up business traffic.
func setMySQLBoundedLockWaitTimeout(ctx context.Context, conn *sql.Conn) func() {
	sec := boundedMySQLLockWaitSeconds(ctx)
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("SET SESSION lock_wait_timeout = %d", sec)); err != nil {
		// Older/restricted MySQL configs may disallow changing lock_wait_timeout; continue without mutating session.
		return func() {}
	}
	return func() {
		resetCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if _, err := conn.ExecContext(resetCtx, "SET SESSION lock_wait_timeout = DEFAULT"); err != nil {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
	}
}

func init() {
	factory := func(opts AdapterOptions) (DBAdapter, error) {
		return NewMySQLAdapterWithAdapterOptions(opts)
	}
	RegisterDriver("mysql", factory)
	RegisterDriver("mariadb", factory)
}

// NewMySQLAdapter opens a MySQL connection pool using the business DB for sidecar tables.
func NewMySQLAdapter(dsn string) (*MySQLAdapter, error) {
	return NewMySQLAdapterWithOptions(dsn, "")
}

// NewMySQLAdapterWithOptions opens a MySQL/MariaDB connection pool with an optional dedicated metadata DB
// and probes the server version to adapt DDL, triggers, and upsert SQL automatically.
func NewMySQLAdapterWithOptions(dsn, metaDB string) (*MySQLAdapter, error) {
	return NewMySQLAdapterWithAdapterOptions(AdapterOptions{
		DSN:    dsn,
		MetaDB: metaDB,
	})
}

// NewMySQLAdapterWithAdapterOptions opens a MySQL/MariaDB connection pool with full pool and metadata options.
func NewMySQLAdapterWithAdapterOptions(opts AdapterOptions) (*MySQLAdapter, error) {
	dsn := opts.DSN
	metaDB := strings.TrimSpace(opts.MetaDB)
	if metaDB != "" {
		if err := ValidateIdentifier(metaDB); err != nil {
			return nil, fmt.Errorf("invalid meta_db %q: %w", metaDB, err)
		}
	}
	if !strings.Contains(dsn, "parseTime=") {
		if strings.Contains(dsn, "?") {
			dsn += "&parseTime=true"
		} else {
			dsn += "?parseTime=true"
		}
	}
	if !strings.Contains(dsn, "charset=") {
		dsn += "&charset=utf8mb4"
	}
	if !strings.Contains(dsn, "interpolateParams=") {
		dsn += "&interpolateParams=true"
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("open mysql: %w", err)
	}
	maxOpen := opts.MaxOpenConns
	if maxOpen <= 0 {
		maxOpen = 50
	}
	maxIdle := opts.MaxIdleConns
	if maxIdle <= 0 {
		maxIdle = 15
	}
	if maxIdle > maxOpen {
		maxIdle = maxOpen
	}
	maxLife := opts.ConnMaxLifetime
	if maxLife <= 0 {
		maxLife = 5 * time.Minute
	}
	db.SetMaxOpenConns(maxOpen)
	db.SetMaxIdleConns(maxIdle)
	db.SetConnMaxLifetime(maxLife)
	probeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := db.PingContext(probeCtx); err != nil {
		cancel()
		_ = db.Close()
		return nil, fmt.Errorf("ping mysql: %w", err)
	}
	info := detectMySQLServerInfo(probeCtx, db)
	cancel()

	timeLoc := time.UTC
	if parsedCfg, parseErr := mysqldriver.ParseDSN(dsn); parseErr == nil && parsedCfg != nil && parsedCfg.Loc != nil {
		timeLoc = parsedCfg.Loc
	}

	adapter := &MySQLAdapter{
		db:         db,
		dsn:        dsn,
		metaDB:     metaDB,
		serverInfo: info,
		timeLoc:    timeLoc,
	}
	adapter.binlogMarkerEnabled.Store(true)
	return adapter, nil
}

// SetBinlogMarkerEnabled controls whether ApplyRemoteBatchTx / ApplyRemoteEventTx writes to _sync_tx_marker.
// In trigger_outbox mode, @treesync_applying=1 already suppresses triggers with zero table locks, so disabling
// _sync_tx_marker eliminates 1 SQL RTT and all marker row-lock contention per apply batch!
func (a *MySQLAdapter) SetBinlogMarkerEnabled(enabled bool) {
	a.binlogMarkerEnabled.Store(enabled)
}

func (a *MySQLAdapter) DriverName() string {
	if a.serverInfo.Flavor == FlavorMariaDB {
		return "mariadb"
	}
	return "mysql"
}
func (a *MySQLAdapter) Close() error { return a.db.Close() }

// MetaDB returns the configured dedicated metadata database name (empty if co-located with business DB).
func (a *MySQLAdapter) MetaDB() string { return a.metaDB }

// DSN returns the normalized MySQL DSN (used by MySQLBinlogCapture to parse connection parameters).
func (a *MySQLAdapter) DSN() string { return a.dsn }

// ServerInfo returns the runtime-detected MySQL/MariaDB version and SQL capability flags.
func (a *MySQLAdapter) ServerInfo() MySQLServerInfo { return a.serverInfo }

// DatabaseName queries SELECT DATABASE() to identify the active business schema.
func (a *MySQLAdapter) DatabaseName(ctx context.Context) (string, error) {
	var name sql.NullString
	if err := a.db.QueryRowContext(ctx, `SELECT DATABASE()`).Scan(&name); err != nil {
		return "", err
	}
	return name.String, nil
}

// DB exposes the underlying *sql.DB for advanced adapters (e.g., MySQL Binlog metadata queries).
func (a *MySQLAdapter) DB() *sql.DB { return a.db }

// DBStats exposes live Go database/sql connection pool telemetry for Prometheus observability.
func (a *MySQLAdapter) DBStats() sql.DBStats { return a.db.Stats() }

func qualifySystemTable(metaDB, tableName string) string {
	if metaDB != "" {
		return fmt.Sprintf("`%s`.`%s`", metaDB, tableName)
	}
	return fmt.Sprintf("`%s`", tableName)
}

func (a *MySQLAdapter) sysTable(tableName string) string {
	return qualifySystemTable(a.metaDB, tableName)
}

// BuildMySQLSystemTableDDLs generates the complete MySQL initialization DDL script for modern MySQL 5.7.7+ / 8.0+ / MariaDB 10.2.2+
// (including optional CREATE DATABASE and all _sync_* sidecar tables with full table & column COMMENTs).
func BuildMySQLSystemTableDDLs(metaDB string) ([]string, error) {
	return BuildMySQLSystemTableDDLsForInfo(metaDB, DefaultMySQLServerInfo())
}

// BuildMySQLSystemTableDDLsForInfo generates version-adaptive MySQL/MariaDB initialization DDL.
// When info.SupportsLargePrefix is false (MySQL 5.6 / 5.7.0~5.7.6 / MariaDB < 10.2.2 with innodb_large_prefix=OFF),
// composite PK columns in _sync_row_meta are sized to VARCHAR(64)+VARCHAR(127) (764 bytes <= 767-byte Antelope limit).
func BuildMySQLSystemTableDDLsForInfo(metaDB string, info MySQLServerInfo) ([]string, error) {
	metaDB = strings.TrimSpace(metaDB)
	if metaDB != "" {
		if err := ValidateIdentifier(metaDB); err != nil {
			return nil, fmt.Errorf("invalid meta_db %q: %w", metaDB, err)
		}
	}
	q := func(name string) string { return qualifySystemTable(metaDB, name) }

	rowMetaTableLen := 128
	rowMetaPKLen := 255
	rowMetaOwnerIdx := "(table_name, owner_node_id)"
	if !info.SupportsLargePrefix {
		// 64 + 127 = 191 chars * 4 bytes (utf8mb4) = 764 bytes <= 767-byte InnoDB Antelope limit.
		rowMetaTableLen = 64
		rowMetaPKLen = 127
		// 64 + 95 = 159 chars * 4 bytes = 636 bytes <= 767-byte Antelope limit.
		rowMetaOwnerIdx = "(table_name, owner_node_id(95))"
	}

	stmts := make([]string, 0, 11)
	if metaDB != "" {
		stmts = append(stmts, fmt.Sprintf(
			"CREATE DATABASE IF NOT EXISTS `%s` DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci", metaDB))
	}

	stmts = append(stmts,
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			id TINYINT PRIMARY KEY COMMENT '32 槽位条带化主键（1..32，并发分片无热点锁）',
			last_event_id VARCHAR(128) NOT NULL DEFAULT '' COMMENT '当前回放事务对应的同步事件 ID',
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '最后更新时间'
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 同步回放事务标记表（用于 MySQL Binlog CDC 识别并跳过回放事务防止循环同步）'`, q("_sync_tx_marker")),

		fmt.Sprintf(`INSERT IGNORE INTO %s (id, last_event_id) VALUES (1, '')`, q("_sync_tx_marker")),
		fmt.Sprintf(`INSERT IGNORE INTO %s (id, last_event_id) VALUES (2,''),(3,''),(4,''),(5,''),(6,''),(7,''),(8,''),(9,''),(10,''),(11,''),(12,''),(13,''),(14,''),(15,''),(16,''),(17,''),(18,''),(19,''),(20,''),(21,''),(22,''),(23,''),(24,''),(25,''),(26,''),(27,''),(28,''),(29,''),(30,''),(31,''),(32,'')`, q("_sync_tx_marker")),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			raw_id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '原始捕获自增序号',
			table_name VARCHAR(128) NOT NULL COMMENT '发生变更的业务表名',
			op VARCHAR(16) NOT NULL COMMENT '操作类型（INSERT / UPDATE / DELETE）',
			pk_value VARCHAR(255) NOT NULL COMMENT '业务记录主键值（字符串化）',
			before_json LONGTEXT COMMENT '变更前整行数据快照（JSON）',
			after_json LONGTEXT COMMENT '变更后整行数据快照（JSON）',
			captured_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP COMMENT '触发器捕获时间'
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 触发器原始变更暂存表（同事务写入，被引擎消费转入 _sync_outbox 后自动清空）'`, q("_sync_raw_capture")),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			seq_id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '本节点顺序发件箱序号（供邻居节点断点续传拉取）',
			event_id VARCHAR(128) NOT NULL UNIQUE COMMENT '全局唯一同步事件 UUID',
			table_name VARCHAR(128) NOT NULL COMMENT '业务表名',
			op VARCHAR(32) NOT NULL COMMENT '事件操作类型（INSERT / UPDATE / DELETE / REVOKE_DELETE / REPAIR_UPSERT）',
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
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 数据同步流水与发件箱账本表（持久化本节点产生及中继的事件，支撑断网续传与链路审计）'`, q("_sync_outbox")),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			event_id VARCHAR(128) PRIMARY KEY COMMENT '全局唯一同步事件 UUID（强幂等去重主键）',
			table_name VARCHAR(128) NOT NULL COMMENT '业务表名',
			pk_value VARCHAR(255) NOT NULL COMMENT '业务记录主键值',
			origin_node_id VARCHAR(128) NOT NULL COMMENT '事件源头节点 ID',
			hlc VARCHAR(191) NOT NULL COMMENT '事件混合逻辑时钟字符串',
			status VARCHAR(32) NOT NULL DEFAULT 'APPLIED' COMMENT '应用状态（APPLIED / KEEP_LOCAL / CONFLICT_PENDING / DLQ / RELAY_ONLY 等）',
			applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP COMMENT '本地应用时间',
			INDEX idx_applied_at (applied_at)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 已应用事件幂等去重表（与业务 DML 同事务写入，防重复投递与防循环同步）'`, q("_sync_applied_events")),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			table_name VARCHAR(%d) NOT NULL COMMENT '业务表名',
			pk_value VARCHAR(%d) NOT NULL COMMENT '业务记录主键值',
			last_hlc VARCHAR(191) NOT NULL COMMENT '该行最新胜出的混合逻辑时钟（HLC）',
			last_origin_node VARCHAR(128) NOT NULL COMMENT '该行最新写入来源节点 ID',
			last_origin_level INT NOT NULL DEFAULT 0 COMMENT '该行最新写入来源节点层级',
			last_origin_priority INT NOT NULL DEFAULT 0 COMMENT '该行最新写入来源节点图优先级权重',
			last_event_id VARCHAR(128) NOT NULL COMMENT '该行最新应用的同步事件 ID',
			col_stamps_json LONGTEXT COMMENT '列级 HLC 版本映射 JSON（支撑 FIELD_MERGE 字段级无损 CRDT 合并）',
			is_deleted TINYINT NOT NULL DEFAULT 0 COMMENT '是否已删除墓碑标记（1=已删墓碑，加速有界 GC 索引扫描）',
			owner_node_id VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'TreeSync 边车托管的记录归属节点 ID（零侵入业务表路由）',
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '元数据最后更新时间',
			PRIMARY KEY (table_name, pk_value),
			INDEX idx_row_meta_updated (updated_at),
			INDEX idx_row_meta_deleted_updated (is_deleted, updated_at),
			INDEX idx_row_meta_owner %s
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 业务行与列级版本元数据表（记录每行每列最新 HLC 与边车归属节点，用于冲突检测、字段级合并与零侵入路由）'`, q("_sync_row_meta"), rowMetaTableLen, rowMetaPKLen, rowMetaOwnerIdx),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			peer_node_id VARCHAR(128) NOT NULL COMMENT '对端邻居节点 ID',
			direction VARCHAR(32) NOT NULL COMMENT '同步方向（pull 拉取对端 / push 推送对端）',
			last_seq_id BIGINT NOT NULL DEFAULT 0 COMMENT '已确认同步到的 _sync_outbox.seq_id 游标位置',
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '游标最后推进时间',
			PRIMARY KEY (peer_node_id, direction)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 节点间同步断点游标表（记录对各邻居的拉推位置，断网恢复后精确续传）'`, q("_sync_checkpoints")),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			conflict_id VARCHAR(128) PRIMARY KEY COMMENT '冲突记录唯一 UUID',
			event_id VARCHAR(128) NOT NULL COMMENT '触发冲突的远端同步事件 ID',
			table_name VARCHAR(128) NOT NULL COMMENT '业务表名',
			pk_column VARCHAR(128) NOT NULL COMMENT '业务主键列名',
			pk_value VARCHAR(255) NOT NULL COMMENT '业务记录主键值',
			remote_op VARCHAR(32) NOT NULL DEFAULT '' COMMENT '触发冲突的远端操作类型（INSERT / UPDATE / DELETE）',
			owner_node_id VARCHAR(128) DEFAULT '' COMMENT '记录归属节点 ID',
			strategy VARCHAR(64) NOT NULL COMMENT '命中的冲突解决策略（FIELD_MERGE / HLC_LWW / HIGHER_LEVEL_WINS / LOWER_LEVEL_WINS / MANUAL_REVIEW）',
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
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 数据并发冲突与人工仲裁队列表（记录自动合并审计与待人工 Diff 裁决的高敏冲突）'`, q("_sync_conflicts")),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			dlq_id VARCHAR(128) PRIMARY KEY COMMENT '死信记录唯一 UUID',
			event_id VARCHAR(128) NOT NULL COMMENT '失败的同步事件 ID',
			table_name VARCHAR(128) NOT NULL COMMENT '业务表名',
			pk_value VARCHAR(255) NOT NULL COMMENT '业务记录主键值',
			payload_json LONGTEXT NOT NULL COMMENT '完整同步事件报文（JSON，供故障排除后原样重试）',
			error_msg TEXT NOT NULL COMMENT '本地回放失败的详细错误信息（如缺列、字段超长、约束冲突等）',
			retry_count INT NOT NULL DEFAULT 0 COMMENT '已手动重试次数',
			status VARCHAR(32) NOT NULL DEFAULT 'PENDING' COMMENT '死信状态（PENDING 待处理 / RETRIED 重试成功 / DISMISSED 已忽略）',
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP COMMENT '进入死信队列时间',
			INDEX idx_dlq_status_time (status, created_at)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 同步异常死信重试队列表（隔离单条回放失败记录，避免阻塞同批正常业务同步）'`, q("_sync_dlq")),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			config_key VARCHAR(128) PRIMARY KEY COMMENT '配置键名（默认为 cluster_config）',
			version BIGINT NOT NULL DEFAULT 0 COMMENT '集群配置递增版本号（高于 YAML v1 时重启优先恢复）',
			payload_json LONGTEXT NOT NULL COMMENT '集群拓扑与同步规则配置快照 JSON（不含数据库明文 DSN）',
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '配置最后保存时间'
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 集群拓扑与同步规则持久化配置表（保证 Web 控制台在线修改重启不丢失）'`, q("_sync_config_store")),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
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
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 控制面用户账号与角色权限表'`, q("_sync_users")),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			token_hash VARCHAR(64) PRIMARY KEY COMMENT '会话令牌 SHA-256 十六进制哈希',
			user_id VARCHAR(64) NOT NULL COMMENT '关联用户 ID（_sync_users.user_id）',
			created_at_ms BIGINT NOT NULL DEFAULT 0 COMMENT '会话签发时间戳（UTC 毫秒）',
			expires_at_ms BIGINT NOT NULL DEFAULT 0 COMMENT '会话过期时间戳（UTC 毫秒）',
			last_seen_at_ms BIGINT NOT NULL DEFAULT 0 COMMENT '最近活跃时间戳（UTC 毫秒）',
			client_ip VARCHAR(128) NOT NULL DEFAULT '' COMMENT '登录客户端 IP',
			user_agent VARCHAR(255) NOT NULL DEFAULT '' COMMENT '登录客户端 User-Agent',
			INDEX idx_sync_sessions_user (user_id),
			INDEX idx_sync_sessions_expires (expires_at_ms)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 控制面服务端持久化登录会话表'`, q("_sync_sessions")),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			lease_key VARCHAR(128) PRIMARY KEY COMMENT '主备租约键（leader_lease_<node_id>）',
			holder_id VARCHAR(128) NOT NULL DEFAULT '' COMMENT '当前持有主节点租约的实例 ID',
			fencing_term BIGINT NOT NULL DEFAULT 0 COMMENT '单调递增防脑裂 Fencing Term 纪元号',
			expires_at_ms BIGINT NOT NULL DEFAULT 0 COMMENT '基于数据库 UTC 时钟的租约过期毫秒时间戳',
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '租约最后续期时间'
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 双机主备 HA 原子租约表（基于数据库服务器 UTC 时钟防 NTP 漂移脑裂）'`, q("_sync_leader_lease")),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			version INT PRIMARY KEY COMMENT '边车库 Schema 自动迁移版本号',
			name VARCHAR(128) NOT NULL COMMENT '迁移项名称',
			applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP COMMENT '执行时间'
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 边车元数据库自动迁移记录表'`, q("_sync_schema_migrations")),
	)

	return stmts, nil
}

func (a *MySQLAdapter) InitSystemTables(ctx context.Context) error {
	session, release, err := a.binlogSourceReader(ctx)
	if err != nil {
		return err
	}
	defer release()
	if a.metaDB != "" {
		// Check if dedicated metadata database already exists first, so accounts without global
		// CREATE DATABASE privilege still work cleanly when a DBA pre-created the schema.
		var existing string
		err := session.QueryRowContext(ctx,
			`SELECT SCHEMA_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = ?`, a.metaDB).Scan(&existing)
		if errors.Is(err, sql.ErrNoRows) {
			if _, createErr := session.ExecContext(ctx, fmt.Sprintf(
				"CREATE DATABASE IF NOT EXISTS `%s` DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci", a.metaDB)); createErr != nil {
				return fmt.Errorf("create dedicated meta_db %q: %w", a.metaDB, createErr)
			}
		} else if err != nil {
			return fmt.Errorf("check meta_db %q existence: %w", a.metaDB, err)
		}
	}

	stmts, err := BuildMySQLSystemTableDDLsForInfo(a.metaDB, a.serverInfo)
	if err != nil {
		return err
	}
	for _, stmt := range stmts {
		// CREATE DATABASE already handled conditionally above.
		if strings.HasPrefix(stmt, "CREATE DATABASE") {
			continue
		}
		if _, err := session.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("init mysql system table: %w", err)
		}
	}
	if err := a.runMySQLMigrations(ctx, session); err != nil {
		return fmt.Errorf("run mysql sidecar migrations: %w", err)
	}
	return nil
}

func isMySQLDuplicateSchemaErr(err error) bool {
	var myErr *mysqldriver.MySQLError
	// 1060 = ER_DUP_FIELDNAME (column already exists), 1061 = ER_DUP_KEYNAME (index already exists)
	return errors.As(err, &myErr) && (myErr.Number == 1060 || myErr.Number == 1061)
}

func mysqlTimestampCutoffArg(t time.Time) string {
	u := t.UTC()
	return fmt.Sprintf("%d.%06d", u.Unix(), u.Nanosecond()/1000)
}

// runMySQLMigrations executes automatic, idempotent versioned schema upgrades on startup so
// existing v1.0~v1.3 MySQL nodes seamlessly gain missing GC indexes, indexed is_deleted tombstones,
// and atomic DB-clock leader leases with zero manual DBA intervention.
func (a *MySQLAdapter) runMySQLMigrations(ctx context.Context, session mysqlSourceReader) error {
	// Pin a dedicated *sql.Conn when session is the pool (*sql.DB) so session-scoped MySQL GET_LOCK
	// and RELEASE_LOCK always execute on the exact same TCP connection (never leaking locks in pool!).
	if _, isConn := session.(*sql.Conn); !isConn {
		pinned, err := a.db.Conn(ctx)
		if err != nil {
			return fmt.Errorf("acquire pinned mysql migration connection: %w", err)
		}
		badConn := false
		defer func() {
			if badConn {
				_ = pinned.Raw(func(any) error { return driver.ErrBadConn })
			}
			_ = pinned.Close()
		}()
		session = pinned
		metaSchema := a.metaDB
		if metaSchema == "" {
			_ = session.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&metaSchema)
		}
		migLockKey := fmt.Sprintf("treesync:mig:%x", sha256.Sum256([]byte(metaSchema)))
		if len(migLockKey) > 64 {
			migLockKey = migLockKey[:64]
		}
		var migAcquired sql.NullInt64
		if err := session.QueryRowContext(ctx, "SELECT GET_LOCK(?, 15)", migLockKey).Scan(&migAcquired); err != nil {
			badConn = true
			return fmt.Errorf("acquire mysql migration lock %q: %w", migLockKey, err)
		}
		if !migAcquired.Valid || migAcquired.Int64 != 1 {
			return fmt.Errorf("timed out waiting for mysql migration lock %q", migLockKey)
		}
		defer func() {
			relCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			var released sql.NullInt64
			if err := session.QueryRowContext(relCtx, "SELECT RELEASE_LOCK(?)", migLockKey).Scan(&released); err != nil || !released.Valid || released.Int64 != 1 {
				badConn = true
			}
		}()
		return a.runMySQLMigrationsLocked(ctx, session, metaSchema)
	}
	metaSchema := a.metaDB
	if metaSchema == "" {
		_ = session.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&metaSchema)
	}
	migLockKey := fmt.Sprintf("treesync:mig:%x", sha256.Sum256([]byte(metaSchema)))
	if len(migLockKey) > 64 {
		migLockKey = migLockKey[:64]
	}
	var migAcquired sql.NullInt64
	if err := session.QueryRowContext(ctx, "SELECT GET_LOCK(?, 15)", migLockKey).Scan(&migAcquired); err != nil {
		return fmt.Errorf("acquire mysql migration lock %q: %w", migLockKey, err)
	}
	if !migAcquired.Valid || migAcquired.Int64 != 1 {
		return fmt.Errorf("timed out waiting for mysql migration lock %q", migLockKey)
	}
	defer func() {
		relCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		var released sql.NullInt64
		_ = session.QueryRowContext(relCtx, "SELECT RELEASE_LOCK(?)", migLockKey).Scan(&released)
	}()
	return a.runMySQLMigrationsLocked(ctx, session, metaSchema)
}

func (a *MySQLAdapter) runMySQLMigrationsLocked(ctx context.Context, session mysqlSourceReader, metaSchema string) error {
	execIdempotentSchemaDDL := func(ddl string) error {
		if _, err := session.ExecContext(ctx, ddl); err != nil && !isMySQLDuplicateSchemaErr(err) {
			return err
		}
		return nil
	}
	initStmts := []string{
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			version INT PRIMARY KEY,
			name VARCHAR(128) NOT NULL,
			applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`, a.sysTable("_sync_schema_migrations")),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			lease_key VARCHAR(128) PRIMARY KEY,
			holder_id VARCHAR(128) NOT NULL DEFAULT '',
			fencing_term BIGINT NOT NULL DEFAULT 0,
			expires_at_ms BIGINT NOT NULL DEFAULT 0,
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`, a.sysTable("_sync_leader_lease")),
	}
	for _, s := range initStmts {
		if _, err := session.ExecContext(ctx, s); err != nil {
			return err
		}
	}

	hasMig := func(ver int) (bool, error) {
		var cnt int
		if err := session.QueryRowContext(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s WHERE version = ?`, a.sysTable("_sync_schema_migrations")), ver).Scan(&cnt); err != nil {
			return false, fmt.Errorf("check mysql migration %d: %w", ver, err)
		}
		return cnt > 0, nil
	}
	markMig := func(ver int, name string) error {
		if _, err := session.ExecContext(ctx, fmt.Sprintf(`INSERT IGNORE INTO %s(version, name) VALUES (?, ?)`, a.sysTable("_sync_schema_migrations")), ver, name); err != nil {
			return fmt.Errorf("record mysql migration %d (%s): %w", ver, name, err)
		}
		return nil
	}
	hasIndex := func(table, indexName string) (bool, error) {
		var cnt int
		var err error
		if metaSchema != "" {
			err = session.QueryRowContext(ctx,
				`SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_NAME = ?`,
				metaSchema, table, indexName).Scan(&cnt)
		} else {
			err = session.QueryRowContext(ctx,
				`SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND INDEX_NAME = ?`,
				table, indexName).Scan(&cnt)
		}
		if err != nil {
			return false, fmt.Errorf("check mysql index %s.%s: %w", table, indexName, err)
		}
		return cnt > 0, nil
	}
	hasColumn := func(table, colName string) (bool, error) {
		var cnt int
		var err error
		if metaSchema != "" {
			err = session.QueryRowContext(ctx,
				`SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = ?`,
				metaSchema, table, colName).Scan(&cnt)
		} else {
			err = session.QueryRowContext(ctx,
				`SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = ?`,
				table, colName).Scan(&cnt)
		}
		if err != nil {
			return false, fmt.Errorf("check mysql column %s.%s: %w", table, colName, err)
		}
		return cnt > 0, nil
	}

	// Migration 1: Ensure all 5 v1.3 GC indexes exist on upgraded v1.0~v1.2 MySQL nodes.
	if ok, err := hasMig(1); err != nil {
		return err
	} else if !ok {
		idxSpecs := []struct {
			table, name, ddl string
		}{
			{"_sync_outbox", "idx_outbox_created", fmt.Sprintf("CREATE INDEX idx_outbox_created ON %s (created_at)", a.sysTable("_sync_outbox"))},
			{"_sync_applied_events", "idx_applied_at", fmt.Sprintf("CREATE INDEX idx_applied_at ON %s (applied_at)", a.sysTable("_sync_applied_events"))},
			{"_sync_row_meta", "idx_row_meta_updated", fmt.Sprintf("CREATE INDEX idx_row_meta_updated ON %s (updated_at)", a.sysTable("_sync_row_meta"))},
			{"_sync_conflicts", "idx_conflicts_status_time", fmt.Sprintf("CREATE INDEX idx_conflicts_status_time ON %s (status, resolved_at, created_at)", a.sysTable("_sync_conflicts"))},
			{"_sync_dlq", "idx_dlq_status_time", fmt.Sprintf("CREATE INDEX idx_dlq_status_time ON %s (status, created_at)", a.sysTable("_sync_dlq"))},
		}
		for _, spec := range idxSpecs {
			exists, err := hasIndex(spec.table, spec.name)
			if err != nil {
				return err
			}
			if !exists {
				if err := execIdempotentSchemaDDL(spec.ddl); err != nil {
					return fmt.Errorf("create missing index %s on %s: %w", spec.name, spec.table, err)
				}
			}
		}
		if err := markMig(1, "ensure_v13_gc_indexes"); err != nil {
			return err
		}
	}

	// Migration 2: Add indexed is_deleted column on _sync_row_meta to eliminate LIKE full-table scan tombstone GC!
	if ok, err := hasMig(2); err != nil {
		return err
	} else if !ok {
		if exists, err := hasColumn("_sync_row_meta", "is_deleted"); err != nil {
			return err
		} else if !exists {
			if err := execIdempotentSchemaDDL(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN is_deleted TINYINT NOT NULL DEFAULT 0`, a.sysTable("_sync_row_meta"))); err != nil {
				return fmt.Errorf("add is_deleted column on _sync_row_meta: %w", err)
			}
		}
		if exists, err := hasIndex("_sync_row_meta", "idx_row_meta_deleted_updated"); err != nil {
			return err
		} else if !exists {
			if err := execIdempotentSchemaDDL(fmt.Sprintf(`CREATE INDEX idx_row_meta_deleted_updated ON %s (is_deleted, updated_at)`, a.sysTable("_sync_row_meta"))); err != nil {
				return fmt.Errorf("create idx_row_meta_deleted_updated: %w", err)
			}
		}
		tombPattern := `%"` + conflict.DeletedMetaSentinel + `"%`
		if _, err := session.ExecContext(ctx, fmt.Sprintf(`UPDATE %s SET is_deleted = 1 WHERE col_stamps_json LIKE ?`, a.sysTable("_sync_row_meta")), tombPattern); err != nil {
			return fmt.Errorf("backfill is_deleted on _sync_row_meta: %w", err)
		}
		if err := markMig(2, "row_meta_is_deleted_index"); err != nil {
			return err
		}
	}

	// Migration 3: Add indexed owner_node_id column on _sync_row_meta for zero-intrusion TreeSync-managed row ownership.
	if ok, err := hasMig(3); err != nil {
		return err
	} else if !ok {
		if exists, err := hasColumn("_sync_row_meta", "owner_node_id"); err != nil {
			return err
		} else if !exists {
			if err := execIdempotentSchemaDDL(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN owner_node_id VARCHAR(128) NOT NULL DEFAULT '' COMMENT 'TreeSync 边车托管的数据归属节点 ID'`, a.sysTable("_sync_row_meta"))); err != nil {
				return fmt.Errorf("add owner_node_id column on _sync_row_meta: %w", err)
			}
		}
		if exists, err := hasIndex("_sync_row_meta", "idx_row_meta_owner"); err != nil {
			return err
		} else if !exists {
			idxExpr := "(table_name, owner_node_id)"
			if !a.serverInfo.SupportsLargePrefix {
				// On MySQL 5.6 Antelope (767B limit), table_name may be VARCHAR(64) -> prefix 64 + 95 = 159 chars * 4 = 636B <= 767B!
				idxExpr = "(table_name(64), owner_node_id(95))"
			}
			if err := execIdempotentSchemaDDL(fmt.Sprintf(`CREATE INDEX idx_row_meta_owner ON %s %s`, a.sysTable("_sync_row_meta"), idxExpr)); err != nil {
				return fmt.Errorf("create idx_row_meta_owner: %w", err)
			}
		}
		if err := markMig(3, "row_meta_owner_node_id"); err != nil {
			return err
		}
	}

	// Migration 4: Ensure _sync_users and _sync_sessions exist for account-based Control Plane auth.
	if ok, err := hasMig(4); err != nil {
		return err
	} else if !ok {
		authDDLs := []string{
			fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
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
			) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 控制面用户账号与角色权限表'`, a.sysTable("_sync_users")),
			fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
				token_hash VARCHAR(64) PRIMARY KEY COMMENT '会话令牌 SHA-256 十六进制哈希',
				user_id VARCHAR(64) NOT NULL COMMENT '关联用户 ID（_sync_users.user_id）',
				created_at_ms BIGINT NOT NULL DEFAULT 0 COMMENT '会话签发时间戳（UTC 毫秒）',
				expires_at_ms BIGINT NOT NULL DEFAULT 0 COMMENT '会话过期时间戳（UTC 毫秒）',
				last_seen_at_ms BIGINT NOT NULL DEFAULT 0 COMMENT '最近活跃时间戳（UTC 毫秒）',
				client_ip VARCHAR(128) NOT NULL DEFAULT '' COMMENT '登录客户端 IP',
				user_agent VARCHAR(255) NOT NULL DEFAULT '' COMMENT '登录客户端 User-Agent',
				INDEX idx_sync_sessions_user (user_id),
				INDEX idx_sync_sessions_expires (expires_at_ms)
			) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='TreeSync 控制面服务端持久化登录会话表'`, a.sysTable("_sync_sessions")),
		}
		for _, ddl := range authDDLs {
			if _, err := session.ExecContext(ctx, ddl); err != nil {
				return fmt.Errorf("create auth sidecar table: %w", err)
			}
		}
		if err := markMig(4, "console_users_and_sessions"); err != nil {
			return err
		}
	}

	// Migration 5: Add graph-mode metadata columns (source_edge_id, origin_priority, last_origin_priority).
	if ok, err := hasMig(5); err != nil {
		return err
	} else if !ok {
		if exists, err := hasColumn("_sync_outbox", "source_edge_id"); err != nil {
			return err
		} else if !exists {
			if err := execIdempotentSchemaDDL(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN source_edge_id VARCHAR(128) NOT NULL DEFAULT ''`, a.sysTable("_sync_outbox"))); err != nil {
				return fmt.Errorf("add source_edge_id on _sync_outbox: %w", err)
			}
		}
		if exists, err := hasColumn("_sync_outbox", "origin_priority"); err != nil {
			return err
		} else if !exists {
			if err := execIdempotentSchemaDDL(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN origin_priority INT NOT NULL DEFAULT 0`, a.sysTable("_sync_outbox"))); err != nil {
				return fmt.Errorf("add origin_priority on _sync_outbox: %w", err)
			}
		}
		if exists, err := hasColumn("_sync_row_meta", "last_origin_priority"); err != nil {
			return err
		} else if !exists {
			if err := execIdempotentSchemaDDL(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN last_origin_priority INT NOT NULL DEFAULT 0`, a.sysTable("_sync_row_meta"))); err != nil {
				return fmt.Errorf("add last_origin_priority on _sync_row_meta: %w", err)
			}
		}
		if err := markMig(5, "graph_edge_and_priority_columns"); err != nil {
			return err
		}
	}

	// Migration 6: Persist _sync_conflicts.remote_op and add composite audit/GC indexes.
	if ok, err := hasMig(6); err != nil {
		return err
	} else if !ok {
		if exists, err := hasColumn("_sync_conflicts", "remote_op"); err != nil {
			return err
		} else if !exists {
			if err := execIdempotentSchemaDDL(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN remote_op VARCHAR(32) NOT NULL DEFAULT ''`, a.sysTable("_sync_conflicts"))); err != nil {
				return fmt.Errorf("add remote_op on _sync_conflicts: %w", err)
			}
		}
		v6Idxs := []struct {
			table, name, ddl string
		}{
			{"_sync_conflicts", "idx_conflicts_status_created", fmt.Sprintf("CREATE INDEX idx_conflicts_status_created ON %s (status, created_at, conflict_id)", a.sysTable("_sync_conflicts"))},
			{"_sync_outbox", "idx_outbox_created_seq", fmt.Sprintf("CREATE INDEX idx_outbox_created_seq ON %s (created_at, seq_id)", a.sysTable("_sync_outbox"))},
			{"_sync_outbox", "idx_outbox_op_seq", fmt.Sprintf("CREATE INDEX idx_outbox_op_seq ON %s (op, seq_id)", a.sysTable("_sync_outbox"))},
		}
		for _, spec := range v6Idxs {
			exists, err := hasIndex(spec.table, spec.name)
			if err != nil {
				return err
			}
			if !exists {
				if err := execIdempotentSchemaDDL(spec.ddl); err != nil {
					return fmt.Errorf("create index %s on %s: %w", spec.name, spec.table, err)
				}
			}
		}
		if err := markMig(6, "conflicts_remote_op_and_audit_indexes"); err != nil {
			return err
		}
	}
	return nil
}

func (a *MySQLAdapter) InvalidateTableMetaCache(tableName string) {
	if tableName == "" {
		a.pkTypeCache.Range(func(k, _ any) bool {
			a.pkTypeCache.Delete(k)
			return true
		})
		a.writeMetaCache.Range(func(k, _ any) bool {
			a.writeMetaCache.Delete(k)
			return true
		})
		return
	}
	a.pkTypeCache.Delete(tableName)
	a.writeMetaCache.Delete(tableName)
}

func (a *MySQLAdapter) ExecDDL(ctx context.Context, ddl string) error {
	err := a.withLeaderDDL(ctx, func() error {
		conn, err := a.db.Conn(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()
		if err := checkMySQLBinlogSource(ctx, conn); err != nil {
			return err
		}
		resetTimeout := setMySQLBoundedLockWaitTimeout(ctx, conn)
		defer resetTimeout()
		_, err = conn.ExecContext(ctx, ddl)
		return err
	})
	if err == nil {
		a.InvalidateTableMetaCache("")
	}
	return err
}

func (a *MySQLAdapter) ListTables(ctx context.Context) ([]string, error) {
	rows, err := a.db.QueryContext(ctx, `
		SELECT TABLE_NAME FROM information_schema.TABLES
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_TYPE = 'BASE TABLE' AND TABLE_NAME NOT LIKE '!_sync!_%' ESCAPE '!'
		ORDER BY TABLE_NAME`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		tables = append(tables, name)
	}
	return tables, rows.Err()
}

func (a *MySQLAdapter) GetTableColumns(ctx context.Context, tableName string) ([]string, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	rows, err := a.db.QueryContext(ctx, `
		SELECT COLUMN_NAME FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?
		  AND UPPER(COALESCE(EXTRA, '')) NOT LIKE '%VIRTUAL GENERATED%'
		  AND UPPER(COALESCE(EXTRA, '')) NOT LIKE '%STORED GENERATED%'
		  AND UPPER(COALESCE(EXTRA, '')) NOT LIKE '%PERSISTENT GENERATED%'
		ORDER BY ORDINAL_POSITION`, tableName)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var cols []string
	for rows.Next() {
		var c string
		if err := rows.Scan(&c); err != nil {
			return nil, err
		}
		cols = append(cols, c)
	}
	return cols, rows.Err()
}

// GetTableColumnTypes returns ordered non-generated column names and normalized SQL data types for tableName.
func (a *MySQLAdapter) GetTableColumnTypes(ctx context.Context, tableName string) ([]ColumnInfo, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	rows, err := a.db.QueryContext(ctx, `
		SELECT COLUMN_NAME,
		       IF(LOWER(COALESCE(COLUMN_TYPE, '')) LIKE '%zerofill%', CONCAT(DATA_TYPE, ' zerofill'), DATA_TYPE)
		FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?
		  AND UPPER(COALESCE(EXTRA, '')) NOT LIKE '%VIRTUAL GENERATED%'
		  AND UPPER(COALESCE(EXTRA, '')) NOT LIKE '%STORED GENERATED%'
		  AND UPPER(COALESCE(EXTRA, '')) NOT LIKE '%PERSISTENT GENERATED%'
		ORDER BY ORDINAL_POSITION`, tableName)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var cols []ColumnInfo
	for rows.Next() {
		var ci ColumnInfo
		if err := rows.Scan(&ci.Name, &ci.DataType); err != nil {
			return nil, err
		}
		cols = append(cols, ci)
	}
	return cols, rows.Err()
}

// BuildMySQLTriggerDDLs generates MySQL 5.7.8+/8.0+/8.4+/9.x/MariaDB 10.2.3+ loop-guarded
// AFTER INSERT/UPDATE/DELETE triggers targeting the co-located _sync_raw_capture table.
func BuildMySQLTriggerDDLs(tableName, pkCol string, cols []string) []string {
	return BuildMySQLTriggerDDLsWithMetaDB(tableName, pkCol, "", cols)
}

// BuildMySQLTriggerDDLsWithMetaDB generates MySQL 5.7.8+/8.0+ loop-guarded AFTER INSERT/UPDATE/DELETE triggers.
// When metaDB is non-empty, triggers write cross-schema into `<metaDB>`.`_sync_raw_capture`
// within the exact same InnoDB transaction, keeping the business database completely clean.
func BuildMySQLTriggerDDLsWithMetaDB(tableName, pkCol, metaDB string, cols []string) []string {
	colInfos := make([]ColumnInfo, len(cols))
	for i, c := range cols {
		colInfos[i] = ColumnInfo{Name: c}
	}
	return BuildMySQLTriggerDDLsForInfo(tableName, pkCol, metaDB, colInfos, DefaultMySQLServerInfo())
}

func mysqlPKExpr(prefix string, pkCols []string) string {
	return mysqlPKExprForCols(prefix, pkCols, nil)
}

func mysqlPKExprForCols(prefix string, pkCols []string, colInfos []ColumnInfo) string {
	var binSet map[string]bool
	if len(colInfos) > 0 {
		for _, ci := range colInfos {
			if ci.IsBinary() {
				if binSet == nil {
					binSet = make(map[string]bool)
				}
				binSet[strings.ToLower(ci.Name)] = true
			}
		}
	}
	ref := func(c string) string {
		colRef := fmt.Sprintf("`%s`", c)
		if prefix != "" {
			colRef = fmt.Sprintf("%s.`%s`", prefix, c)
		}
		if binSet[strings.ToLower(c)] {
			return fmt.Sprintf("CONCAT('base64:type252:', REPLACE(REPLACE(TO_BASE64(%s), CHAR(13 USING ascii), ''), CHAR(10 USING ascii), ''))", colRef)
		}
		return fmt.Sprintf("CAST(%s AS CHAR)", colRef)
	}
	if len(pkCols) == 1 {
		return ref(pkCols[0])
	}
	parts := make([]string, len(pkCols))
	for i, c := range pkCols {
		parts[i] = ref(c)
	}
	return fmt.Sprintf("CONCAT_WS('%s', %s)", CompositePKSep, strings.Join(parts, ", "))
}

func mysqlPKWhere(pkCols []string, pkVal string) (string, []any, error) {
	vals, err := SplitPKValue(pkVal, pkCols)
	if err != nil {
		return "", nil, err
	}
	conds := make([]string, len(pkCols))
	args := make([]any, len(pkCols))
	for i, c := range pkCols {
		conds[i] = fmt.Sprintf("CAST(`%s` AS CHAR) = ?", c)
		args[i] = vals[i]
	}
	return strings.Join(conds, " AND "), args, nil
}

type mysqlTriggerSpec struct {
	Suffix      string // "ai" | "au" | "ad"
	Event       string // "INSERT" | "UPDATE" | "DELETE"
	PrimaryName string
	AltName     string
	Body        string
}

func normalizeTriggerSQL(s string) string {
	return strings.Join(strings.Fields(strings.TrimSpace(s)), " ")
}

func mysqlTriggerNames(tableName, suffix string) (primary, alt string) {
	primary = fmt.Sprintf("_sync_trg_%s_%s", tableName, suffix)
	alt = primary + "_2"
	if len(alt) <= 64 {
		return primary, alt
	}
	sum := sha256.Sum256([]byte(tableName))
	primary = fmt.Sprintf("_sync_trg_%s_%x_%s", tableName[:39], sum[:4], suffix)
	alt = primary + "_2"
	return primary, alt
}

func buildMySQLTriggerSpecsForInfo(tableName, pkCol, metaDB string, colInfos []ColumnInfo, info MySQLServerInfo) []mysqlTriggerSpec {
	pkCols, err := ParsePrimaryKeys(pkCol)
	if err != nil {
		pkCols = []string{pkCol}
	}
	newPKExpr := mysqlPKExprForCols("NEW", pkCols, colInfos)
	oldPKExpr := mysqlPKExprForCols("OLD", pkCols, colInfos)
	newExpr := buildMySQLJSONExpr("NEW", colInfos, info)
	oldExpr := buildMySQLJSONExpr("OLD", colInfos, info)
	captureTable := qualifySystemTable(strings.TrimSpace(metaDB), "_sync_raw_capture")
	aiPrimary, aiAlt := mysqlTriggerNames(tableName, "ai")
	auPrimary, auAlt := mysqlTriggerNames(tableName, "au")
	adPrimary, adAlt := mysqlTriggerNames(tableName, "ad")

	return []mysqlTriggerSpec{
		{
			Suffix:      "ai",
			Event:       "INSERT",
			PrimaryName: aiPrimary,
			AltName:     aiAlt,
			Body: fmt.Sprintf(`BEGIN
	IF @treesync_applying IS NULL THEN
		INSERT INTO %s(table_name, op, pk_value, before_json, after_json)
		VALUES ('%s', 'INSERT', %s, '', %s);
	END IF;
END`, captureTable, tableName, newPKExpr, newExpr),
		},
		{
			Suffix:      "au",
			Event:       "UPDATE",
			PrimaryName: auPrimary,
			AltName:     auAlt,
			Body: fmt.Sprintf(`BEGIN
	IF @treesync_applying IS NULL THEN
		INSERT INTO %s(table_name, op, pk_value, before_json, after_json)
		VALUES ('%s', 'UPDATE', %s, %s, %s);
	END IF;
END`, captureTable, tableName, newPKExpr, oldExpr, newExpr),
		},
		{
			Suffix:      "ad",
			Event:       "DELETE",
			PrimaryName: adPrimary,
			AltName:     adAlt,
			Body: fmt.Sprintf(`BEGIN
	IF @treesync_applying IS NULL THEN
		INSERT INTO %s(table_name, op, pk_value, before_json, after_json)
		VALUES ('%s', 'DELETE', %s, %s, '');
	END IF;
END`, captureTable, tableName, oldPKExpr, oldExpr),
		},
	}
}

// BuildMySQLTriggerDDLsForInfo generates version-adaptive loop-guarded MySQL/MariaDB triggers.
// Supports both single PK ("order_id") and composite PK ("tenant_id,order_id").
// - On MySQL >= 5.7.8 and MariaDB >= 10.2.3: uses native JSON_OBJECT(...).
// - On MySQL 5.6 / 5.7.0~5.7.7 / MariaDB < 10.2.3: uses safe CONCAT(...) JSON builder with escaping.
func BuildMySQLTriggerDDLsForInfo(tableName, pkCol, metaDB string, colInfos []ColumnInfo, info MySQLServerInfo) []string {
	specs := buildMySQLTriggerSpecsForInfo(tableName, pkCol, metaDB, colInfos, info)
	out := make([]string, 0, len(specs)*2)
	for _, sp := range specs {
		out = append(out, fmt.Sprintf("DROP TRIGGER IF EXISTS `%s`", sp.PrimaryName))
	}
	for _, sp := range specs {
		out = append(out, fmt.Sprintf("CREATE TRIGGER `%s` AFTER %s ON `%s` FOR EACH ROW\n%s",
			sp.PrimaryName, sp.Event, tableName, sp.Body))
	}
	return out
}

type installedMySQLTrigger struct {
	Name   string
	Event  string
	Timing string
	Body   string
}

const mysqlTriggerGuardBase = " AND NOT EXISTS (SELECT 1 FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = "

func mysqlTriggerGuardPrefix(bizSchema string) string {
	schemaExpr := "DATABASE()"
	if bizSchema != "" && ValidateIdentifier(bizSchema) == nil {
		schemaExpr = "'" + bizSchema + "'"
	}
	return mysqlTriggerGuardBase + schemaExpr + " AND TRIGGER_NAME IN ("
}

func mysqlTriggerGenerationPrefix(tableName string) string {
	sum := sha256.Sum256([]byte(tableName))
	return fmt.Sprintf("_sync_gen_%x_", sum[:8])
}

func mysqlTriggerComparisonBody(tableName string, tr installedMySQLTrigger) string {
	body := normalizeTriggerSQL(tr.Body)
	const prefix = "BEGIN IF @treesync_applying IS NULL"
	if strings.HasPrefix(tr.Name, mysqlTriggerGenerationPrefix(tableName)) && strings.HasPrefix(body, prefix+mysqlTriggerGuardBase) {
		if _, rest, ok := strings.Cut(body[len(prefix+mysqlTriggerGuardBase):], ")) THEN "); ok {
			return prefix + " THEN " + rest
		}
	}
	return body
}

func (a *MySQLAdapter) lockTriggerTable(ctx context.Context, tableName string) (*sql.Conn, func(), error) {
	conn, err := a.db.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	if err := checkMySQLBinlogSource(ctx, conn); err != nil {
		_ = conn.Close()
		return nil, nil, err
	}
	var key string
	lockHash := sha256.Sum256([]byte(tableName))
	if err := conn.QueryRowContext(ctx, "SELECT CONCAT('treesync:trigger:', LEFT(SHA2(CONCAT(DATABASE(), ':' , ?), 256), 45))", fmt.Sprintf("%x", lockHash[:])).Scan(&key); err != nil {
		conn.Close()
		return nil, nil, err
	}
	var acquired sql.NullInt64
	if err := conn.QueryRowContext(ctx, "SELECT GET_LOCK(?, 10)", key).Scan(&acquired); err != nil || acquired.Int64 != 1 {
		// A cancelled call can have acquired the advisory lock before losing the response.
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		conn.Close()
		return nil, nil, fmt.Errorf("cannot acquire mysql trigger update lock on %s: result=%v, error=%v", tableName, acquired, err)
	}
	resetTimeout := setMySQLBoundedLockWaitTimeout(ctx, conn)
	return conn, func() {
		resetTimeout()
		releaseCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		var released sql.NullInt64
		if err := conn.QueryRowContext(releaseCtx, "SELECT RELEASE_LOCK(?)", key).Scan(&released); err != nil || released.Int64 != 1 {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
		conn.Close()
	}, nil
}

func listManagedMySQLTriggers(ctx context.Context, conn *sql.Conn, tableName string, specs []mysqlTriggerSpec) (map[string][]installedMySQLTrigger, error) {
	managedNames := make(map[string]bool, len(specs)*2)
	for _, sp := range specs {
		managedNames[sp.PrimaryName] = true
		managedNames[sp.AltName] = true
	}
	prefix := mysqlTriggerGenerationPrefix(tableName)
	rows, err := conn.QueryContext(ctx, `
		SELECT TRIGGER_NAME, EVENT_MANIPULATION, ACTION_TIMING, ACTION_STATEMENT
		FROM information_schema.TRIGGERS
		WHERE TRIGGER_SCHEMA = DATABASE() AND EVENT_OBJECT_TABLE = ?`, tableName)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	byEvent := make(map[string][]installedMySQLTrigger, 3)
	for rows.Next() {
		var tr installedMySQLTrigger
		if err := rows.Scan(&tr.Name, &tr.Event, &tr.Timing, &tr.Body); err != nil {
			return nil, err
		}
		if !managedNames[tr.Name] && (!strings.HasPrefix(tr.Name, prefix) || ValidateIdentifier(tr.Name) != nil) {
			continue
		}
		ev := strings.ToUpper(strings.TrimSpace(tr.Event))
		tr.Event = ev
		tr.Timing = strings.ToUpper(strings.TrimSpace(tr.Timing))
		byEvent[ev] = append(byEvent[ev], tr)
	}
	return byEvent, rows.Err()
}

func readOriginalMySQLTriggerBody(ctx context.Context, conn *sql.Conn, trigger string) (string, error) {
	rows, err := conn.QueryContext(ctx, "SHOW CREATE TRIGGER "+quoteMySQLIdent(trigger))
	if err != nil {
		return "", err
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return "", err
	}
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return "", err
		}
		return "", fmt.Errorf("no original definition for mysql trigger %s", trigger)
	}
	var original string
	fields := make([]any, len(columns))
	for i, column := range columns {
		fields[i] = new(sql.RawBytes)
		if strings.EqualFold(column, "SQL Original Statement") {
			fields[i] = &original
		}
	}
	if err := rows.Scan(fields...); err != nil {
		return "", err
	}
	const delimiter = "FOR EACH ROW"
	if offset := strings.Index(strings.ToUpper(original), delimiter); offset >= 0 {
		return original[offset+len(delimiter):], nil
	}
	return "", fmt.Errorf("cannot find action body in the original mysql trigger %s", trigger)
}

func (a *MySQLAdapter) EnsureTriggers(ctx context.Context, rule *rules.SyncRule) error {
	return a.withLeaderDDL(ctx, func() error { return a.ensureTriggers(ctx, rule) })
}

func (a *MySQLAdapter) ensureTriggers(ctx context.Context, rule *rules.SyncRule) error {
	if err := ValidateIdentifier(rule.TableName); err != nil {
		return err
	}
	if _, err := ParsePrimaryKeys(rule.PrimaryKey); err != nil {
		return err
	}
	colInfos, err := a.GetTableColumnTypes(ctx, rule.TableName)
	if err != nil {
		return err
	}
	if len(colInfos) == 0 {
		return fmt.Errorf("mysql table %q not found", rule.TableName)
	}
	specs := buildMySQLTriggerSpecsForInfo(rule.TableName, rule.PrimaryKey, a.metaDB, colInfos, a.serverInfo)
	conn, release, err := a.lockTriggerTable(ctx, rule.TableName)
	if err != nil {
		return err
	}
	defer release()
	installedByEvent, err := listManagedMySQLTriggers(ctx, conn, rule.TableName, specs)
	if err != nil {
		return fmt.Errorf("inspect mysql triggers on %s: %w", rule.TableName, err)
	}

	changed := false
	for _, sp := range specs {
		existing := installedByEvent[sp.Event]
		wantNorm := normalizeTriggerSQL(sp.Body)

		// 1. Check whether an already-installed trigger matches the exact desired body
		// (stripping the cutover predecessor guard from `_sync_gen_*` triggers for comparison).
		matchedName := ""
		for _, tr := range existing {
			if tr.Timing != "AFTER" {
				continue
			}
			body := mysqlTriggerComparisonBody(rule.TableName, tr)
			if body != wantNorm && !a.serverInfo.SupportsJSONObject {
				// Legacy INFORMATION_SCHEMA rewrites escapes in action statement string literals.
				tr.Body, err = readOriginalMySQLTriggerBody(ctx, conn, tr.Name)
				if err != nil {
					return fmt.Errorf("read mysql trigger %s: %w", tr.Name, err)
				}
				body = mysqlTriggerComparisonBody(rule.TableName, tr)
			}
			if body == wantNorm {
				matchedName = tr.Name
				break
			}
		}
		if matchedName != "" {
			for _, tr := range existing {
				if tr.Name == matchedName {
					continue
				}
				if _, err := conn.ExecContext(ctx, fmt.Sprintf("DROP TRIGGER IF EXISTS `%s`", tr.Name)); err != nil {
					return fmt.Errorf("cleanup stale mysql trigger %s on %s: %w", tr.Name, rule.TableName, err)
				}
				changed = true
			}
			continue
		}

		// 2. First-time install: no managed trigger exists for this event yet.
		if len(existing) == 0 {
			ddl := fmt.Sprintf("CREATE TRIGGER `%s` AFTER %s ON `%s` FOR EACH ROW\n%s",
				sp.PrimaryName, sp.Event, rule.TableName, sp.Body)
			if _, err := conn.ExecContext(ctx, ddl); err != nil {
				return fmt.Errorf("ensure mysql trigger on %s: %w", rule.TableName, err)
			}
			changed = true
			continue
		}

		// MariaDB 10.6+ has atomic trigger DDL. Replace the current name in place.
		if a.serverInfo.SupportsCreateOrReplaceTrigger && versionAtLeast(a.serverInfo.Major, a.serverInfo.Minor, a.serverInfo.Patch, 10, 6, 0) && len(existing) == 1 {
			ddl := fmt.Sprintf("CREATE OR REPLACE TRIGGER %s AFTER %s ON %s FOR EACH ROW\n%s",
				quoteMySQLIdent(existing[0].Name), sp.Event, quoteMySQLIdent(rule.TableName), sp.Body)
			if _, err := conn.ExecContext(ctx, ddl); err != nil {
				return fmt.Errorf("replace mariadb trigger on %s: %w", rule.TableName, err)
			}
			changed = true
			continue
		}

		if !a.serverInfo.SupportsMultiTriggers {
			return fmt.Errorf("mysql %s cannot safely replace the active %s trigger on %s online; pause business writes before rebuilding its capture triggers", a.serverInfo.RawVersion, sp.Event, rule.TableName)
		}

		// Zero-gap, zero-duplicate cutover on MySQL 5.7+/8.0/8.4/9.x:
		//   Step 1: Install `_sync_gen_*` replacement guarded by NOT EXISTS(predecessors).
		//           While any predecessor exists (including an interrupted cutover), ONLY the predecessor fires.
		//   Step 2: Drop all predecessors; replacement immediately takes over with zero capture gap.
		var bizSchema sql.NullString
		_ = conn.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&bizSchema)
		predecessors := make([]string, 0, len(existing))
		for _, tr := range existing {
			predecessors = append(predecessors, "'"+tr.Name+"'")
		}
		sort.Strings(predecessors)
		guard := mysqlTriggerGuardPrefix(bizSchema.String) + strings.Join(predecessors, ", ") + "))"
		body := strings.Replace(sp.Body, "IF @treesync_applying IS NULL THEN", "IF @treesync_applying IS NULL"+guard+" THEN", 1)
		newName := mysqlTriggerGenerationPrefix(rule.TableName) + sp.Suffix + "_" + strings.ReplaceAll(uuid.NewString(), "-", "")
		ddl := fmt.Sprintf("CREATE TRIGGER %s AFTER %s ON %s FOR EACH ROW\n%s",
			quoteMySQLIdent(newName), sp.Event, quoteMySQLIdent(rule.TableName), body)
		if _, err := conn.ExecContext(ctx, ddl); err != nil {
			return fmt.Errorf("create replacement mysql trigger %s on %s: %w", newName, rule.TableName, err)
		}
		changed = true
		for _, tr := range existing {
			if _, err := conn.ExecContext(ctx, "DROP TRIGGER IF EXISTS "+quoteMySQLIdent(tr.Name)); err != nil {
				return fmt.Errorf("drop old mysql trigger %s on %s: %w", tr.Name, rule.TableName, err)
			}
		}
	}

	if changed {
		a.InvalidateTableMetaCache(rule.TableName)
	}
	return nil
}

func (a *MySQLAdapter) DropTriggers(ctx context.Context, tableName string) error {
	return a.withLeaderDDL(ctx, func() error { return a.dropTriggers(ctx, tableName) })
}

func (a *MySQLAdapter) dropTriggers(ctx context.Context, tableName string) error {
	if err := ValidateIdentifier(tableName); err != nil {
		return err
	}
	conn, release, err := a.lockTriggerTable(ctx, tableName)
	if err != nil {
		return err
	}
	defer release()
	specs := buildMySQLTriggerSpecsForInfo(tableName, "id", a.metaDB, nil, a.serverInfo)
	installed, err := listManagedMySQLTriggers(ctx, conn, tableName, specs)
	if err != nil {
		return err
	}
	for _, triggers := range installed {
		for _, tr := range triggers {
			if _, err := conn.ExecContext(ctx, "DROP TRIGGER IF EXISTS "+quoteMySQLIdent(tr.Name)); err != nil {
				return err
			}
		}
	}
	a.InvalidateTableMetaCache(tableName)
	return nil
}

func (a *MySQLAdapter) FetchRawChanges(ctx context.Context, afterID int64, limit int) ([]model.RawChange, error) {
	if limit <= 0 {
		limit = 200
	}
	reader, release, err := a.binlogSourceReader(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	rows, err := reader.QueryContext(ctx, fmt.Sprintf(`
		SELECT raw_id, table_name, op, pk_value, COALESCE(before_json,''), COALESCE(after_json,''), captured_at
		FROM %s WHERE raw_id > ? ORDER BY raw_id ASC LIMIT ?`, a.sysTable("_sync_raw_capture")), afterID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []model.RawChange
	for rows.Next() {
		var rc model.RawChange
		var beforeStr, afterStr string
		var ts sql.NullTime
		if err := rows.Scan(&rc.RawID, &rc.TableName, &rc.Op, &rc.PKValue, &beforeStr, &afterStr, &ts); err != nil {
			return nil, err
		}
		rc.BeforeData = unmarshalMap(beforeStr)
		rc.AfterData = unmarshalMap(afterStr)
		if ts.Valid {
			rc.CapturedAt = ts.Time
		} else {
			rc.CapturedAt = time.Now()
		}
		out = append(out, rc)
	}
	return out, rows.Err()
}

func (a *MySQLAdapter) DeleteRawChangesUpTo(ctx context.Context, maxID int64) error {
	_, err := execLeaderWrite(ctx, a.db, a.sysTable("_sync_leader_lease"), "mysql", fmt.Sprintf(`DELETE FROM %s WHERE raw_id <= ?`, a.sysTable("_sync_raw_capture")), maxID)
	return err
}

var _ TablePageQueryAdapter = (*MySQLAdapter)(nil)

func quoteMySQLIdent(c string) string { return "`" + c + "`" }
func mysqlPlaceholder(_ int) string   { return "?" }

func (a *MySQLAdapter) cachedPKColTypes(ctx context.Context, tableName string) map[string]LogicalType {
	now := time.Now()
	if v, ok := a.pkTypeCache.Load(tableName); ok {
		if ent, ok := v.(cachedPKTypesEntry); ok && now.Before(ent.expiresAt) {
			return ent.types
		}
	}
	types := resolvePKColumnTypes(ctx, a, tableName)
	if len(types) > 0 {
		a.pkTypeCache.Store(tableName, cachedPKTypesEntry{types: types, expiresAt: now.Add(30 * time.Second)})
	}
	return types
}

func (a *MySQLAdapter) approxTableRows(ctx context.Context, tableName string) int64 {
	var approx sql.NullInt64
	_ = a.db.QueryRowContext(ctx,
		"SELECT TABLE_ROWS FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?",
		tableName,
	).Scan(&approx)
	if approx.Valid && approx.Int64 > 0 {
		return approx.Int64
	}
	return 0
}

func (a *MySQLAdapter) QueryRows(ctx context.Context, tableName string, pkCol string, afterPK string, limit int) ([]map[string]any, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	pkCols, err := ParsePrimaryKeys(pkCol)
	if err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 500
	}
	orderBy := BuildNativePKOrderClause(quoteMySQLIdent, pkCols)
	var rows *sql.Rows
	if afterPK != "" {
		if vals, splitErr := SplitPKValue(afterPK, pkCols); splitErr == nil {
			if coerced, ok := CoercePKValues(pkCols, vals, a.cachedPKColTypes(ctx, tableName)); ok {
				where := BuildNativePKCursorWhere(quoteMySQLIdent, mysqlPlaceholder, pkCols, 1)
				args := append(coerced, limit)
				rows, err = a.db.QueryContext(ctx,
					fmt.Sprintf("SELECT * FROM `%s` WHERE %s ORDER BY %s LIMIT ?", tableName, where, orderBy),
					args...)
			}
		}
		if rows == nil && err == nil {
			pkExpr := mysqlPKExpr("", pkCols)
			rows, err = a.db.QueryContext(ctx,
				fmt.Sprintf("SELECT * FROM `%s` WHERE %s > ? ORDER BY %s ASC LIMIT ?", tableName, pkExpr, pkExpr),
				afterPK, limit)
		}
	} else {
		rows, err = a.db.QueryContext(ctx,
			fmt.Sprintf("SELECT * FROM `%s` ORDER BY %s LIMIT ?", tableName, orderBy),
			limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanDynamicRows(rows)
}

func (a *MySQLAdapter) QueryTablePage(ctx context.Context, q TablePageQuery) (*TablePageResult, error) {
	if err := ValidateIdentifier(q.TableName); err != nil {
		return nil, err
	}
	pkCols, err := ParsePrimaryKeys(q.PKCol)
	if err != nil {
		return nil, err
	}
	limit := NormalizePageLimit(q.Limit)

	// 1. Exact primary-key lookup: O(log N) native PK index seek!
	if q.PKExact != "" {
		vals, splitErr := SplitPKValue(q.PKExact, pkCols)
		if splitErr != nil {
			return &TablePageResult{Rows: []map[string]any{}, Limit: limit}, nil
		}
		coerced, ok := CoercePKValues(pkCols, vals, a.cachedPKColTypes(ctx, q.TableName))
		if !ok {
			return &TablePageResult{Rows: []map[string]any{}, Limit: limit}, nil
		}
		where := BuildNativePKEqualWhere(quoteMySQLIdent, mysqlPlaceholder, pkCols, 1)
		rows, qErr := a.db.QueryContext(ctx,
			fmt.Sprintf("SELECT * FROM `%s` WHERE %s LIMIT 1", q.TableName, where),
			coerced...)
		if qErr != nil {
			return nil, qErr
		}
		defer rows.Close()
		list, scanErr := scanDynamicRows(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		if list == nil {
			list = []map[string]any{}
		}
		return &TablePageResult{Rows: list, HasMore: false, Limit: limit}, nil
	}

	// 2. Server-side keyword search with strict query timeout and PK-ordered pagination.
	if q.Search != "" {
		searchCtx := ctx
		var cancel context.CancelFunc
		if dl, hasDL := ctx.Deadline(); !hasDL || time.Until(dl) > WorkbenchSearchTimeout {
			searchCtx, cancel = context.WithTimeout(ctx, WorkbenchSearchTimeout)
			defer cancel()
		}
		cols := q.Columns
		if len(cols) == 0 {
			cols, _ = a.GetTableColumns(searchCtx, q.TableName)
		}
		searchSQL, searchArgs := BuildSearchWhereClause("mysql", cols, 1, q.Search)
		if searchSQL == "" {
			return &TablePageResult{Rows: []map[string]any{}, Limit: limit}, nil
		}
		var whereParts []string
		var args []any
		if q.AfterPK != "" {
			if vals, splitErr := SplitPKValue(q.AfterPK, pkCols); splitErr == nil {
				if coerced, ok := CoercePKValues(pkCols, vals, a.cachedPKColTypes(searchCtx, q.TableName)); ok {
					whereParts = append(whereParts, BuildNativePKCursorWhere(quoteMySQLIdent, mysqlPlaceholder, pkCols, 1))
					args = append(args, coerced...)
				}
			}
		}
		whereParts = append(whereParts, searchSQL)
		args = append(args, searchArgs...)
		args = append(args, limit+1)
		orderBy := BuildNativePKOrderClause(quoteMySQLIdent, pkCols)
		rows, qErr := a.db.QueryContext(searchCtx,
			fmt.Sprintf("SELECT * FROM `%s` WHERE %s ORDER BY %s LIMIT ?", q.TableName, strings.Join(whereParts, " AND "), orderBy),
			args...)
		if qErr != nil {
			return nil, qErr
		}
		defer rows.Close()
		list, scanErr := scanDynamicRows(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		pageRows, hasMore, nextCursor := slicePageRows(list, pkCols, limit)
		return &TablePageResult{
			Rows:        pageRows,
			HasMore:     hasMore,
			NextAfterPK: nextCursor,
			Limit:       limit,
		}, nil
	}

	// 3. Normal keyset-paginated browse using native PK index order (zero filesort!).
	list, err := a.QueryRows(ctx, q.TableName, q.PKCol, q.AfterPK, limit+1)
	if err != nil {
		return nil, err
	}
	pageRows, hasMore, nextCursor := slicePageRows(list, pkCols, limit)
	res := &TablePageResult{
		Rows:        pageRows,
		HasMore:     hasMore,
		NextAfterPK: nextCursor,
		Limit:       limit,
	}
	if hasMore {
		res.TotalApprox = a.approxTableRows(ctx, q.TableName)
	}
	return res, nil
}

// resetMySQLApplyingSession clears the connection-scoped @treesync_applying flag with a bounded timeout.
// If clearing fails (e.g. broken/stalled TCP), it closes the underlying driver connection so a poisoned
// session with @treesync_applying=1 can never return to the pool and silence local CDC triggers.
func resetMySQLApplyingSession(conn *sql.Conn) {
	resetCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := conn.ExecContext(resetCtx, `SET @treesync_applying = NULL`); err != nil {
		_ = conn.Raw(func(driverConn any) error {
			if closer, ok := driverConn.(io.Closer); ok {
				_ = closer.Close()
			}
			return driver.ErrBadConn
		})
	}
}

// mysqlPKWhereWithTypes builds an index-friendly native-typed WHERE predicate purely in memory
// using pre-fetched PK LogicalTypes (safe to call inside an open DB transaction without pool re-entry).
func mysqlPKWhereWithTypes(pkCols []string, pkVal string, pkTypes map[string]LogicalType) (string, []any, error) {
	vals, err := SplitPKValue(pkVal, pkCols)
	if err != nil {
		return "", nil, err
	}
	coerced, ok := CoercePKValues(pkCols, vals, pkTypes)
	if ok && len(coerced) == len(pkCols) {
		conds := make([]string, len(pkCols))
		for i, c := range pkCols {
			conds[i] = fmt.Sprintf("`%s` = ?", c)
		}
		return strings.Join(conds, " AND "), coerced, nil
	}
	return mysqlPKWhere(pkCols, pkVal)
}

// mysqlPKWhereTyped builds an index-friendly native-typed WHERE predicate using cached PK LogicalTypes,
// avoiding full-table-scan CAST(pk AS CHAR) and InnoDB Next-Key lock storms on integer/UUID primary keys.
func (a *MySQLAdapter) mysqlPKWhereTyped(ctx context.Context, tableName string, pkCols []string, pkVal string) (string, []any, error) {
	return mysqlPKWhereWithTypes(pkCols, pkVal, a.cachedPKColTypes(ctx, tableName))
}

func (a *MySQLAdapter) GetRowByPK(ctx context.Context, tableName string, pkCol string, pkVal string) (map[string]any, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	pkCols, err := ParsePrimaryKeys(pkCol)
	if err != nil {
		return nil, err
	}
	where, args, err := a.mysqlPKWhereTyped(ctx, tableName, pkCols, pkVal)
	if err != nil {
		return nil, err
	}
	rows, err := a.db.QueryContext(ctx, fmt.Sprintf("SELECT * FROM `%s` WHERE %s LIMIT 1", tableName, where), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	list, err := scanDynamicRows(rows)
	if err != nil || len(list) == 0 {
		return nil, err
	}
	return list[0], nil
}

// BuildMySQLUpsertSQL constructs a version-aware MySQL/MariaDB upsert statement (supports single & composite PK).
// On MySQL >= 8.0.20 (incl. 8.4 & 9.x), uses `AS _ts_new ON DUPLICATE KEY UPDATE col = _ts_new.col`.
// On MySQL < 8.0.20 and MariaDB, uses `ON DUPLICATE KEY UPDATE col = VALUES(col)`.
func BuildMySQLUpsertSQL(tableName, pkCol string, cols []string, useRowAlias bool) string {
	pkSet := map[string]bool{}
	if pkCols, err := ParsePrimaryKeys(pkCol); err == nil {
		for _, p := range pkCols {
			pkSet[p] = true
		}
	} else {
		pkSet[pkCol] = true
	}
	quotedCols := make([]string, len(cols))
	placeholders := make([]string, len(cols))
	updateCols := make([]string, 0, len(cols))
	for i, c := range cols {
		quotedCols[i] = fmt.Sprintf("`%s`", c)
		placeholders[i] = "?"
		if !pkSet[c] {
			updateCols = append(updateCols, c)
		}
	}
	if len(updateCols) > 0 {
		return fmt.Sprintf("INSERT INTO `%s` (%s) VALUES (%s) %s",
			tableName,
			strings.Join(quotedCols, ", "),
			strings.Join(placeholders, ", "),
			mysqlUpsertClause(updateCols, useRowAlias),
		)
	}
	return fmt.Sprintf("INSERT IGNORE INTO `%s` (%s) VALUES (%s)",
		tableName, strings.Join(quotedCols, ", "), strings.Join(placeholders, ", "))
}

func (a *MySQLAdapter) supportsOffsetTimestamp() bool {
	info := a.serverInfo
	return info.Flavor == FlavorMySQL && versionAtLeast(info.Major, info.Minor, info.Patch, 8, 0, 19)
}

func (a *MySQLAdapter) effectiveTimeLoc() *time.Location {
	if a.timeLoc != nil {
		return a.timeLoc
	}
	return time.UTC
}

// getTableWriteMeta loads and caches column SQL types, PK logical types, and secondary UNIQUE index presence
// BEFORE entering a write transaction so open transactions never re-enter the connection pool.
func (a *MySQLAdapter) getTableWriteMeta(ctx context.Context, tableName string, neededCols []string) (mysqlTableWriteMeta, error) {
	now := time.Now()
	if v, ok := a.writeMetaCache.Load(tableName); ok {
		cached := v.(mysqlTableWriteMeta)
		if now.Sub(cached.fetchedAt) < mysqlTableWriteMetaTTL {
			allPresent := true
			for _, c := range neededCols {
				if _, exists := cached.colTypes[strings.ToLower(c)]; !exists {
					allPresent = false
					break
				}
			}
			if allPresent {
				return cached, nil
			}
		}
	}

	v, err, _ := a.writeMetaSF.Do(tableName, func() (any, error) {
		qCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		colTypes := make(map[string]string)
		pkTypes := make(map[string]LogicalType)
		rows, qErr := a.db.QueryContext(qCtx, `
			SELECT COLUMN_NAME, COLUMN_TYPE
			FROM information_schema.COLUMNS
			WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?
			ORDER BY ORDINAL_POSITION`, tableName)
		if qErr != nil {
			return mysqlTableWriteMeta{}, qErr
		}
		for rows.Next() {
			var name, colType string
			if sErr := rows.Scan(&name, &colType); sErr != nil {
				rows.Close()
				return mysqlTableWriteMeta{}, sErr
			}
			lower := strings.ToLower(name)
			colTypes[lower] = colType
			lt, _, _, _ := ClassifyRawSQLType(colType)
			pkTypes[lower] = lt
		}
		if rErr := rows.Err(); rErr != nil {
			rows.Close()
			return mysqlTableWriteMeta{}, rErr
		}
		rows.Close()

		fetchedAt := time.Now()
		meta := mysqlTableWriteMeta{colTypes: colTypes, pkTypes: pkTypes, fetchedAt: fetchedAt}
		if len(colTypes) > 0 {
			a.writeMetaCache.Store(tableName, meta)
			a.pkTypeCache.Store(tableName, cachedPKTypesEntry{types: pkTypes, expiresAt: fetchedAt.Add(mysqlTableWriteMetaTTL)})
		}
		return meta, nil
	})
	if err != nil {
		return mysqlTableWriteMeta{}, err
	}
	return v.(mysqlTableWriteMeta), nil
}

func isMySQLDuplicateKeyErr(err error) bool {
	if err == nil {
		return false
	}
	var myErr *mysqldriver.MySQLError
	if errors.As(err, &myErr) && myErr.Number == 1062 {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "error 1062") || strings.Contains(msg, "duplicate entry")
}

func formatMySQLPKComponent(v any) string {
	if v == nil {
		return ""
	}
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	case json.Number:
		return x.String()
	case int:
		return strconv.Itoa(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case uint:
		return strconv.FormatUint(uint64(x), 10)
	case float64:
		if x == float64(int64(x)) {
			return strconv.FormatInt(int64(x), 10)
		}
		return strconv.FormatFloat(x, 'f', -1, 64)
	default:
		return fmt.Sprint(v)
	}
}

func extractPKValueFromRow(row map[string]any, pkCols []string) (string, error) {
	if len(pkCols) == 0 {
		return "", errors.New("empty primary key columns")
	}
	parts := make([]string, len(pkCols))
	for i, pk := range pkCols {
		val, ok := row[pk]
		if !ok {
			for k, v := range row {
				if strings.EqualFold(k, pk) {
					val = v
					ok = true
					break
				}
			}
		}
		if !ok || val == nil {
			return "", fmt.Errorf("missing primary key column %q in row", pk)
		}
		parts[i] = formatMySQLPKComponent(val)
	}
	return EncodePKValues(parts), nil
}

// execMySQLPKBoundUpsert executes an atomic PK-bound INSERT/UPDATE inside tx so that a conflict on
// a secondary UNIQUE index NEVER silently redirects ON DUPLICATE KEY UPDATE onto a different business row!
func execMySQLPKBoundUpsert(
	ctx context.Context,
	tx *sql.Tx,
	tableName string,
	pkCols []string,
	pkVal string,
	row map[string]any,
	pkTypes map[string]LogicalType,
	colTypes map[string]string,
	loc *time.Location,
	offsetTimestamp bool,
	probeBeforeLock bool,
) error {
	if len(row) == 0 {
		return errors.New("cannot upsert empty row")
	}
	where, pkArgs, err := mysqlPKWhereWithTypes(pkCols, pkVal, pkTypes)
	if err != nil {
		return err
	}
	table := quoteMySQLIdent(tableName)

	allCols := make([]string, 0, len(row))
	nonPKCols := make([]string, 0, len(row))
	for c := range row {
		if err := ValidateIdentifier(c); err != nil {
			return err
		}
		allCols = append(allCols, c)
		if !slices.ContainsFunc(pkCols, func(p string) bool { return strings.EqualFold(p, c) }) {
			nonPKCols = append(nonPKCols, c)
		}
	}
	sort.Strings(allCols)
	sort.Strings(nonPKCols)

	doUpdate := func() (int64, error) {
		if len(nonPKCols) == 0 {
			return 1, nil
		}
		sets := make([]string, len(nonPKCols))
		args := make([]any, 0, len(nonPKCols)+len(pkArgs))
		for i, c := range nonPKCols {
			bind, arg, err := mysqlWriteParameter(ctx, tx, row[c], colTypes[strings.ToLower(c)], loc, offsetTimestamp)
			if err != nil {
				return 0, err
			}
			sets[i] = quoteMySQLIdent(c) + " = " + bind
			args = append(args, arg)
		}
		args = append(args, pkArgs...)
		res, uErr := tx.ExecContext(ctx, "UPDATE "+table+" SET "+strings.Join(sets, ", ")+" WHERE "+where, args...)
		if uErr != nil {
			if isMySQLDuplicateKeyErr(uErr) {
				return 0, fmt.Errorf("mysql secondary unique key conflict updating %s pk=%s (other row preserved): %w", tableName, pkVal, uErr)
			}
			return 0, uErr
		}
		n, _ := res.RowsAffected()
		return n, nil
	}

	var one int
	findPK := "SELECT 1 FROM " + table + " WHERE " + where
	if probeBeforeLock {
		// Missing keys that share an InnoDB gap can be inserted concurrently.
		// Locking every missing key first creates a gap/insert lock cycle.
		err = tx.QueryRowContext(ctx, findPK, pkArgs...).Scan(&one)
		if err == nil {
			if len(nonPKCols) == 0 {
				// PK-only table (e.g. join/tag table): MUST verify live row presence under FOR UPDATE
				// instead of trusting a stale MVCC snapshot so a concurrently deleted row is re-inserted!
				err = tx.QueryRowContext(ctx, findPK+" FOR UPDATE", pkArgs...).Scan(&one)
				if err == nil {
					return nil
				}
			} else {
				// Fast path (saves 1 RTT per updated row): try PK-bound UPDATE directly!
				// If RowsAffected == 0 (identical values OR concurrent delete), verify under FOR UPDATE
				// and re-run UPDATE if the row exists (guards READ COMMITTED delete+reinsert races!).
				affected, uErr := doUpdate()
				if uErr != nil {
					return uErr
				}
				if affected > 0 {
					return nil
				}
				err = tx.QueryRowContext(ctx, findPK+" FOR UPDATE", pkArgs...).Scan(&one)
				if err == nil {
					_, uErr = doUpdate()
					return uErr
				}
			}
		}
	} else {
		err = tx.QueryRowContext(ctx, findPK+" FOR UPDATE", pkArgs...).Scan(&one)
		if err == nil {
			_, uErr := doUpdate()
			return uErr
		}
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}

	// Row with target PK does not exist yet: execute strict INSERT (never ON DUPLICATE KEY UPDATE).
	insCols := make([]string, 0, len(allCols)+len(pkCols))
	insArgs := make([]any, 0, len(allCols)+len(pkCols))
	binds := make([]string, 0, cap(insArgs))
	present := make(map[string]bool, len(allCols))
	for _, c := range allCols {
		insCols = append(insCols, quoteMySQLIdent(c))
		bind, arg, err := mysqlWriteParameter(ctx, tx, row[c], colTypes[strings.ToLower(c)], loc, offsetTimestamp)
		if err != nil {
			return err
		}
		binds = append(binds, bind)
		insArgs = append(insArgs, arg)
		present[strings.ToLower(c)] = true
	}
	for i, pk := range pkCols {
		if !present[strings.ToLower(pk)] {
			insCols = append(insCols, quoteMySQLIdent(pk))
			insArgs = append(insArgs, pkArgs[i])
			binds = append(binds, "?")
		}
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO "+table+" ("+strings.Join(insCols, ", ")+") VALUES ("+strings.Join(binds, ", ")+")", insArgs...)
	if err == nil {
		return nil
	}
	if !isMySQLDuplicateKeyErr(err) {
		return err
	}

	// Disambiguate Error 1062: locking current read checks whether a concurrent tx just inserted the SAME PK.
	var existsNow int
	chkErr := tx.QueryRowContext(ctx, findPK+" FOR UPDATE", pkArgs...).Scan(&existsNow)
	if chkErr == nil {
		_, uErr := doUpdate()
		return uErr
	}
	if !errors.Is(chkErr, sql.ErrNoRows) {
		return chkErr
	}
	return fmt.Errorf("mysql secondary unique key conflict inserting %s pk=%s (existing row preserved): %w", tableName, pkVal, err)
}

func (a *MySQLAdapter) DirectUpsertRow(ctx context.Context, tableName string, pkCol string, row map[string]any) error {
	if err := ValidateIdentifier(tableName); err != nil {
		return err
	}
	pkCols, err := ParsePrimaryKeys(pkCol)
	if err != nil {
		return err
	}
	cols := make([]string, 0, len(row))
	for c := range row {
		cols = append(cols, c)
	}
	writeMeta, err := a.getTableWriteMeta(ctx, tableName, cols)
	if err != nil {
		return err
	}
	pkVal, err := extractPKValueFromRow(row, pkCols)
	if err != nil {
		return err
	}
	return RetryTransient(ctx, 4, func() error {
		tx, err := beginFencedWrite(ctx, a.db, "mysql", nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if err := execMySQLPKBoundUpsert(ctx, tx, tableName, pkCols, pkVal, row, writeMeta.pkTypes, writeMeta.colTypes, a.effectiveTimeLoc(), a.supportsOffsetTimestamp(), true); err != nil {
			return err
		}
		return commitLeaderWrite(ctx, tx, a.sysTable("_sync_leader_lease"), "mysql")
	})
}

func (a *MySQLAdapter) DirectDeleteRow(ctx context.Context, tableName string, pkCol string, pkVal string) error {
	if err := ValidateIdentifier(tableName); err != nil {
		return err
	}
	pkCols, err := ParsePrimaryKeys(pkCol)
	if err != nil {
		return err
	}
	where, args, err := a.mysqlPKWhereTyped(ctx, tableName, pkCols, pkVal)
	if err != nil {
		return err
	}
	return RetryTransient(ctx, 4, func() error {
		_, err := execLeaderWrite(ctx, a.db, a.sysTable("_sync_leader_lease"), "mysql", fmt.Sprintf("DELETE FROM `%s` WHERE %s", tableName, where), args...)
		return err
	})
}

func (a *MySQLAdapter) IsEventApplied(ctx context.Context, eventID string) (bool, error) {
	var dummy int
	err := a.db.QueryRowContext(ctx, fmt.Sprintf(`SELECT 1 FROM %s WHERE event_id = ?`, a.sysTable("_sync_applied_events")), eventID).Scan(&dummy)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func (a *MySQLAdapter) ApplyRemoteEventTx(ctx context.Context, evt model.SyncEvent, action string, finalData map[string]any, newMeta *conflict.RowMeta) (bool, error) {
	if evt.Op == model.OpRepairUpsert && evt.ExpectedAbsent {
		return applyAbsentRow(ctx, a, BatchApplyItem{Event: evt, Action: action, FinalData: finalData, NewMeta: newMeta})
	}
	if err := ValidateIdentifier(evt.TableName); err != nil {
		return false, err
	}
	pkCols, err := ParsePrimaryKeys(evt.PKColumn)
	if err != nil {
		return false, err
	}
	var alreadyApplied bool
	err = RetryTransient(ctx, 4, func() error {
		var txErr error
		alreadyApplied, txErr = a.applyRemoteEventTxOnce(ctx, evt, pkCols, action, finalData, newMeta)
		return txErr
	})
	return alreadyApplied, err
}

func (a *MySQLAdapter) applyRemoteEventTxOnce(ctx context.Context, evt model.SyncEvent, pkCols []string, action string, finalData map[string]any, newMeta *conflict.RowMeta) (bool, error) {
	// Pre-fetch table metadata (column types, PK types, secondary unique constraints) BEFORE acquiring
	// a dedicated pool connection so open transactions never re-enter the connection pool.
	var (
		pkTypes   map[string]LogicalType
		writeMeta mysqlTableWriteMeta
	)
	if action == string(conflict.ActionApplyRemote) || action == string(conflict.ActionApplyMerged) {
		switch evt.Op {
		case model.OpDelete, model.OpRevokeDelete:
			pkTypes = a.cachedPKColTypes(ctx, evt.TableName)
		default:
			if len(finalData) > 0 {
				cols := make([]string, 0, len(finalData))
				for c := range finalData {
					cols = append(cols, c)
				}
				var mErr error
				writeMeta, mErr = a.getTableWriteMeta(ctx, evt.TableName, cols)
				if mErr != nil {
					return false, mErr
				}
				pkTypes = writeMeta.pkTypes
			}
		}
	}

	// Acquire dedicated connection so @treesync_applying session variable is strictly scoped to this tx.
	conn, err := a.db.Conn(ctx)
	if err != nil {
		return false, err
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `SET @treesync_applying = 1`); err != nil {
		return false, err
	}
	defer resetMySQLApplyingSession(conn)

	var txOptions *sql.TxOptions
	if evt.Op == model.OpRepairUpsert {
		txOptions = &sql.TxOptions{Isolation: sql.LevelRepeatableRead}
	}
	tx, err := beginFencedWrite(ctx, conn, "mysql", txOptions)
	if err != nil {
		return false, err
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()

	// Atomic claim in _sync_applied_events FIRST (INSERT IGNORE leverages PK lock so concurrent delivery
	// of the same eventID cleanly detects duplicate without double-applying or throwing 1062 into DLQ!).
	claimRes, err := tx.ExecContext(ctx, fmt.Sprintf(`
		INSERT IGNORE INTO %s(event_id, table_name, pk_value, origin_node_id, hlc, status)
		VALUES (?, ?, ?, ?, ?, ?)`, a.sysTable("_sync_applied_events")),
		evt.EventID, evt.TableName, evt.PKValue, evt.OriginNodeID, evt.HLC.String(), action)
	if err != nil {
		return false, err
	}
	if claimed, _ := claimRes.RowsAffected(); claimed == 0 {
		_ = tx.Rollback()
		tx = nil
		return true, nil
	}

	if action == string(conflict.ActionApplyRemote) || action == string(conflict.ActionApplyMerged) {
		switch evt.Op {
		case model.OpDelete, model.OpRevokeDelete:
			where, args, wErr := mysqlPKWhereWithTypes(pkCols, evt.PKValue, pkTypes)
			if wErr != nil {
				return false, wErr
			}
			if _, err := tx.ExecContext(ctx, fmt.Sprintf("DELETE FROM `%s` WHERE %s", evt.TableName, where), args...); err != nil {
				return false, err
			}
		case model.OpRepairUpsert:
			if len(finalData) > 0 {
				if err := execMySQLRepairUpsert(ctx, tx, evt, finalData, pkTypes, writeMeta.colTypes, a.effectiveTimeLoc(), a.supportsOffsetTimestamp(), false); err != nil {
					return false, err
				}
			}
		default:
			if len(finalData) > 0 {
				if err := execMySQLPKBoundUpsert(ctx, tx, evt.TableName, pkCols, evt.PKValue, finalData, pkTypes, writeMeta.colTypes, a.effectiveTimeLoc(), a.supportsOffsetTimestamp(), true); err != nil {
					return false, err
				}
			}
		}
	}

	if newMeta != nil {
		isDel := 0
		if conflict.IsDeletedRowMeta(newMeta) {
			isDel = 1
		}
		rowMetaTbl := a.sysTable("_sync_row_meta")
		rowMetaUpsert := mysqlRowMetaUpsertClause(rowMetaTbl, a.serverInfo.SupportsUpsertRowAlias)
		if _, err := tx.ExecContext(ctx, fmt.Sprintf(`
			INSERT INTO %s(table_name, pk_value, last_hlc, last_origin_node, last_origin_level, last_origin_priority, last_event_id, owner_node_id, col_stamps_json, is_deleted)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			%s`, rowMetaTbl, rowMetaUpsert),
			newMeta.TableName, newMeta.PKValue, newMeta.LastHLC.String(),
			newMeta.LastOriginNode, newMeta.LastOriginLevel, newMeta.LastOriginPriority, newMeta.LastEventID,
			newMeta.OwnerNodeID, marshalJSON(newMeta.ColStamps), isDel); err != nil {
			return false, err
		}
	}

	// Write striped _sync_tx_marker ONLY when MySQL Binlog CDC is active AND business DML actually ran,
	// immediately before COMMIT to minimize InnoDB marker row-lock hold duration.
	didBusinessDML := (action == string(conflict.ActionApplyRemote) || action == string(conflict.ActionApplyMerged)) &&
		(evt.Op == model.OpDelete || evt.Op == model.OpRevokeDelete || len(finalData) > 0)
	if didBusinessDML && a.binlogMarkerEnabled.Load() {
		if err := a.execWriteTxMarker(ctx, tx, evt.EventID); err != nil {
			return false, err
		}
	}

	if err := persistClockFloor(ctx, tx, a.sysTable("_sync_config_store"), "mysql", rowMetaClock(evt.HLC, newMeta)); err != nil {
		return false, err
	}
	if err := commitLeaderWrite(ctx, tx, a.sysTable("_sync_leader_lease"), "mysql"); err != nil {
		return false, err
	}
	tx = nil
	return false, nil
}

func (a *MySQLAdapter) execWriteTxMarker(ctx context.Context, tx *sql.Tx, eventID string) error {
	slotSeq := a.markerSlot.Add(1)
	slot := int(slotSeq%32) + 1
	markerVal := fmt.Sprintf("%s#%d", eventID, slotSeq)
	if len(markerVal) > 120 {
		markerVal = markerVal[len(markerVal)-120:]
	}
	mRes, err := tx.ExecContext(ctx, fmt.Sprintf(`UPDATE %s SET last_event_id = ? WHERE id = ?`, a.sysTable("_sync_tx_marker")), markerVal, slot)
	if err != nil {
		return err
	}
	if n, _ := mRes.RowsAffected(); n == 0 {
		if _, err := tx.ExecContext(ctx, fmt.Sprintf(`INSERT IGNORE INTO %s (id, last_event_id) VALUES (?, ?)`, a.sysTable("_sync_tx_marker")), slot, markerVal); err != nil {
			return err
		}
	}
	return nil
}

func (a *MySQLAdapter) MarkEventApplied(ctx context.Context, evt model.SyncEvent, status string) error {
	_, err := execLeaderWrite(ctx, a.db, a.sysTable("_sync_leader_lease"), "mysql", fmt.Sprintf(`
		INSERT IGNORE INTO %s(event_id, table_name, pk_value, origin_node_id, hlc, status)
		VALUES (?, ?, ?, ?, ?, ?)`, a.sysTable("_sync_applied_events")),
		evt.EventID, evt.TableName, evt.PKValue, evt.OriginNodeID, evt.HLC.String(), status)
	return err
}

func mysqlRowMetaUpsertClause(rowMetaTable string, useRowAlias bool) string {
	existingOwner := rowMetaTable + ".`owner_node_id`"
	if useRowAlias {
		return "AS `_ts_new` ON DUPLICATE KEY UPDATE `last_hlc` = `_ts_new`.`last_hlc`, `last_origin_node` = `_ts_new`.`last_origin_node`, `last_origin_level` = `_ts_new`.`last_origin_level`, `last_origin_priority` = `_ts_new`.`last_origin_priority`, `last_event_id` = `_ts_new`.`last_event_id`, `owner_node_id` = IF(`_ts_new`.`owner_node_id` != '', `_ts_new`.`owner_node_id`, " + existingOwner + "), `col_stamps_json` = `_ts_new`.`col_stamps_json`, `is_deleted` = `_ts_new`.`is_deleted`"
	}
	return "ON DUPLICATE KEY UPDATE `last_hlc` = VALUES(`last_hlc`), `last_origin_node` = VALUES(`last_origin_node`), `last_origin_level` = VALUES(`last_origin_level`), `last_origin_priority` = VALUES(`last_origin_priority`), `last_event_id` = VALUES(`last_event_id`), `owner_node_id` = IF(VALUES(`owner_node_id`) != '', VALUES(`owner_node_id`), " + existingOwner + "), `col_stamps_json` = VALUES(`col_stamps_json`), `is_deleted` = VALUES(`is_deleted`)"
}

func (a *MySQLAdapter) GetRowMeta(ctx context.Context, tableName, pkVal string) (*conflict.RowMeta, error) {
	var lastHLC, originNode, eventID, ownerNode, colJSON string
	var originLevel, originPriority int
	err := a.db.QueryRowContext(ctx, fmt.Sprintf(`
		SELECT last_hlc, last_origin_node, last_origin_level, COALESCE(last_origin_priority,0), last_event_id, COALESCE(owner_node_id,''), COALESCE(col_stamps_json,'{}')
		FROM %s WHERE table_name = ? AND pk_value = ?`, a.sysTable("_sync_row_meta")), tableName, pkVal).
		Scan(&lastHLC, &originNode, &originLevel, &originPriority, &eventID, &ownerNode, &colJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	ts, _ := hlc.Parse(lastHLC)
	stamps := map[string]conflict.ColStamp{}
	_ = json.Unmarshal([]byte(colJSON), &stamps)
	return &conflict.RowMeta{
		TableName:          tableName,
		PKValue:            pkVal,
		LastHLC:            ts,
		LastOriginNode:     originNode,
		LastOriginLevel:    originLevel,
		LastOriginPriority: originPriority,
		LastEventID:        eventID,
		OwnerNodeID:        ownerNode,
		ColStamps:          stamps,
	}, nil
}

func (a *MySQLAdapter) UpsertRowMeta(ctx context.Context, meta *conflict.RowMeta) error {
	isDel := 0
	if conflict.IsDeletedRowMeta(meta) {
		isDel = 1
	}
	rowMetaTbl := a.sysTable("_sync_row_meta")
	rowMetaUpsert := mysqlRowMetaUpsertClause(rowMetaTbl, a.serverInfo.SupportsUpsertRowAlias)
	return RetryTransient(ctx, 4, func() error {
		_, err := execLeaderWrite(ctx, a.db, a.sysTable("_sync_leader_lease"), "mysql", fmt.Sprintf(`
			INSERT INTO %s(table_name, pk_value, last_hlc, last_origin_node, last_origin_level, last_origin_priority, last_event_id, owner_node_id, col_stamps_json, is_deleted)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			%s`, rowMetaTbl, rowMetaUpsert),
			meta.TableName, meta.PKValue, meta.LastHLC.String(),
			meta.LastOriginNode, meta.LastOriginLevel, meta.LastOriginPriority, meta.LastEventID,
			meta.OwnerNodeID, marshalJSON(meta.ColStamps), isDel)
		return err
	})
}

func (a *MySQLAdapter) AppendOutbox(ctx context.Context, evt *model.SyncEvent) (int64, error) {
	if _, err := a.CommitLocalCaptureBatchTx(ctx, []BatchCaptureItem{{Event: evt}}, 0); err != nil {
		return 0, err
	}
	return evt.SeqID, nil
}

func (a *MySQLAdapter) FetchOutboxAfter(ctx context.Context, afterSeq int64, limit int) ([]model.SyncEvent, error) {
	if limit <= 0 {
		limit = 200
	}
	reader, release, err := a.binlogSourceReader(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	rows, err := reader.QueryContext(ctx, fmt.Sprintf(`
		SELECT seq_id, event_id, table_name, op, pk_column, pk_value,
		       owner_node_id, old_owner_node_id, COALESCE(target_nodes_json,''),
		       origin_node_id, origin_level, COALESCE(origin_priority,0), received_from, COALESCE(source_edge_id,''), COALESCE(hops_json,'[]'),
		       hlc_ts, hlc_logical, hlc_node, COALESCE(base_hlc,''),
		       COALESCE(before_json,''), COALESCE(after_json,''), COALESCE(changed_cols_json,'[]'), config_version, created_at
		FROM %s WHERE seq_id > ? ORDER BY seq_id ASC LIMIT ?`, a.sysTable("_sync_outbox")), afterSeq, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanOutboxRows(rows)
}

func (a *MySQLAdapter) FetchOutboxRange(ctx context.Context, afterSeq, maxSeq int64) ([]model.SyncEvent, error) {
	reader, release, err := a.binlogSourceReader(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	rows, err := reader.QueryContext(ctx, fmt.Sprintf(`
		SELECT seq_id, event_id, table_name, op, pk_column, pk_value,
		       owner_node_id, old_owner_node_id, COALESCE(target_nodes_json,''),
		       origin_node_id, origin_level, COALESCE(origin_priority,0), received_from, COALESCE(source_edge_id,''), COALESCE(hops_json,'[]'),
		       hlc_ts, hlc_logical, hlc_node, COALESCE(base_hlc,''),
		       COALESCE(before_json,''), COALESCE(after_json,''), COALESCE(changed_cols_json,'[]'), config_version, created_at
		FROM %s WHERE seq_id > ? AND seq_id <= ? ORDER BY seq_id ASC`, a.sysTable("_sync_outbox")), afterSeq, maxSeq)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanOutboxRows(rows)
}

func (a *MySQLAdapter) FetchRecentOutbox(ctx context.Context, limit int) ([]model.SyncEvent, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := a.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT seq_id, event_id, table_name, op, pk_column, pk_value,
		       owner_node_id, old_owner_node_id, COALESCE(target_nodes_json,''),
		       origin_node_id, origin_level, COALESCE(origin_priority,0), received_from, COALESCE(source_edge_id,''), COALESCE(hops_json,'[]'),
		       hlc_ts, hlc_logical, hlc_node, COALESCE(base_hlc,''),
		       COALESCE(before_json,''), COALESCE(after_json,''), COALESCE(changed_cols_json,'[]'), config_version, created_at
		FROM %s ORDER BY seq_id DESC LIMIT ?`, a.sysTable("_sync_outbox")), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanOutboxRows(rows)
}

func (a *MySQLAdapter) MaxOutboxSeq(ctx context.Context) (int64, error) {
	reader, release, err := a.binlogSourceReader(ctx)
	if err != nil {
		return 0, err
	}
	defer release()
	var seq sql.NullInt64
	if err := reader.QueryRowContext(ctx, fmt.Sprintf(`SELECT MAX(seq_id) FROM %s`, a.sysTable("_sync_outbox"))).Scan(&seq); err != nil {
		return 0, err
	}
	return seq.Int64, nil
}

func (a *MySQLAdapter) CountAppliedEvents(ctx context.Context) (int64, error) {
	var cnt int64
	err := a.db.QueryRowContext(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s`, a.sysTable("_sync_applied_events"))).Scan(&cnt)
	return cnt, err
}

func (a *MySQLAdapter) GetCheckpoint(ctx context.Context, peerID, direction string) (int64, error) {
	reader, release, err := a.binlogSourceReader(ctx)
	if err != nil {
		return 0, err
	}
	defer release()
	var seq int64
	err = reader.QueryRowContext(ctx, fmt.Sprintf(`SELECT last_seq_id FROM %s WHERE peer_node_id = ? AND direction = ?`, a.sysTable("_sync_checkpoints")), peerID, direction).Scan(&seq)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return seq, err
}

func (a *MySQLAdapter) SetCheckpoint(ctx context.Context, peerID, direction string, seq int64) error {
	clause := mysqlUpsertClause([]string{"last_seq_id"}, a.serverInfo.SupportsUpsertRowAlias)
	_, err := execLeaderWrite(ctx, a.db, a.sysTable("_sync_leader_lease"), "mysql", fmt.Sprintf(`
		INSERT INTO %s(peer_node_id, direction, last_seq_id)
		VALUES (?, ?, ?)
		%s`, a.sysTable("_sync_checkpoints"), clause),
		peerID, direction, seq)
	return err
}

func (a *MySQLAdapter) SaveConflict(ctx context.Context, rec model.ConflictRecord) error {
	if rec.CreatedAt.IsZero() {
		rec.CreatedAt = time.Now()
	}
	var resolvedArg any
	resolvedExpr := "?"
	if rec.ResolvedAt != nil && !rec.ResolvedAt.IsZero() {
		resolvedExpr = "FROM_UNIXTIME(CAST(? AS DECIMAL(20,6)))"
		resolvedArg = mysqlTimestampCutoffArg(*rec.ResolvedAt)
	}
	_, err := execLeaderWrite(ctx, a.db, a.sysTable("_sync_leader_lease"), "mysql", fmt.Sprintf(`
		REPLACE INTO %s(
			conflict_id, event_id, table_name, pk_column, pk_value, remote_op, owner_node_id, strategy, status,
			local_json, remote_json, merged_json, local_hlc, remote_hlc, local_node, remote_node, remote_level,
			resolution, summary, created_at, resolved_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, FROM_UNIXTIME(CAST(? AS DECIMAL(20,6))), %s)`, a.sysTable("_sync_conflicts"), resolvedExpr),
		rec.ConflictID, rec.EventID, rec.TableName, rec.PKColumn, rec.PKValue, rec.RemoteOp, rec.OwnerNodeID,
		string(rec.Strategy), rec.Status,
		marshalJSON(rec.LocalData), marshalJSON(rec.RemoteData), marshalJSON(rec.MergedData),
		rec.LocalHLC, rec.RemoteHLC, rec.LocalNode, rec.RemoteNode, rec.RemoteLevel,
		rec.Resolution, rec.Summary, mysqlTimestampCutoffArg(rec.CreatedAt), resolvedArg)
	return err
}

func (a *MySQLAdapter) ListConflicts(ctx context.Context, status string, limit int) ([]model.ConflictRecord, error) {
	if limit <= 0 {
		limit = 100
	}
	var (
		rows *sql.Rows
		err  error
	)
	if status != "" && status != "ALL" {
		rows, err = a.db.QueryContext(ctx, fmt.Sprintf(`
			SELECT conflict_id, event_id, table_name, pk_column, pk_value, COALESCE(remote_op,''), owner_node_id, strategy, status,
			       COALESCE(local_json,''), COALESCE(remote_json,''), COALESCE(merged_json,''),
			       local_hlc, remote_hlc, local_node, remote_node, remote_level,
			       resolution, COALESCE(summary,''), created_at, resolved_at
			FROM %s WHERE status = ? ORDER BY created_at DESC LIMIT ?`, a.sysTable("_sync_conflicts")), status, limit)
	} else {
		rows, err = a.db.QueryContext(ctx, fmt.Sprintf(`
			SELECT conflict_id, event_id, table_name, pk_column, pk_value, COALESCE(remote_op,''), owner_node_id, strategy, status,
			       COALESCE(local_json,''), COALESCE(remote_json,''), COALESCE(merged_json,''),
			       local_hlc, remote_hlc, local_node, remote_node, remote_level,
			       resolution, COALESCE(summary,''), created_at, resolved_at
			FROM %s ORDER BY created_at DESC LIMIT ?`, a.sysTable("_sync_conflicts")), limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanConflictRows(rows)
}

func (a *MySQLAdapter) GetConflict(ctx context.Context, conflictID string) (*model.ConflictRecord, error) {
	rows, err := a.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT conflict_id, event_id, table_name, pk_column, pk_value, COALESCE(remote_op,''), owner_node_id, strategy, status,
		       COALESCE(local_json,''), COALESCE(remote_json,''), COALESCE(merged_json,''),
		       local_hlc, remote_hlc, local_node, remote_node, remote_level,
		       resolution, COALESCE(summary,''), created_at, resolved_at
		FROM %s WHERE conflict_id = ? LIMIT 1`, a.sysTable("_sync_conflicts")), conflictID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	list, err := scanConflictRows(rows)
	if err != nil || len(list) == 0 {
		return nil, err
	}
	return &list[0], nil
}

func (a *MySQLAdapter) UpdateConflictResolution(ctx context.Context, conflictID, status, resolution string, mergedData map[string]any) error {
	_, err := execLeaderWrite(ctx, a.db, a.sysTable("_sync_leader_lease"), "mysql", fmt.Sprintf(`
		UPDATE %s SET status = ?, resolution = ?, merged_json = ?, resolved_at = CURRENT_TIMESTAMP
		WHERE conflict_id = ?`, a.sysTable("_sync_conflicts")), status, resolution, marshalJSON(mergedData), conflictID)
	return err
}

func (a *MySQLAdapter) CountPendingConflicts(ctx context.Context) (int64, error) {
	var cnt int64
	err := a.db.QueryRowContext(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s WHERE status = 'PENDING'`, a.sysTable("_sync_conflicts"))).Scan(&cnt)
	return cnt, err
}

func (a *MySQLAdapter) SaveDLQ(ctx context.Context, rec model.DLQRecord) error {
	if rec.CreatedAt.IsZero() {
		rec.CreatedAt = time.Now()
	}
	_, err := execLeaderWrite(ctx, a.db, a.sysTable("_sync_leader_lease"), "mysql", fmt.Sprintf(`
		REPLACE INTO %s(dlq_id, event_id, table_name, pk_value, payload_json, error_msg, retry_count, status, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, FROM_UNIXTIME(CAST(? AS DECIMAL(20,6))))`, a.sysTable("_sync_dlq")),
		rec.DLQID, rec.EventID, rec.TableName, rec.PKValue, marshalJSON(rec.Payload), rec.ErrorMsg, rec.RetryCount, rec.Status, mysqlTimestampCutoffArg(rec.CreatedAt))
	return err
}

func (a *MySQLAdapter) ListDLQ(ctx context.Context, status string, limit int) ([]model.DLQRecord, error) {
	if limit <= 0 {
		limit = 100
	}
	var (
		rows *sql.Rows
		err  error
	)
	if status != "" && status != "ALL" {
		rows, err = a.db.QueryContext(ctx, fmt.Sprintf(`SELECT dlq_id, event_id, table_name, pk_value, payload_json, error_msg, retry_count, status, created_at FROM %s WHERE status = ? ORDER BY created_at DESC LIMIT ?`, a.sysTable("_sync_dlq")), status, limit)
	} else {
		rows, err = a.db.QueryContext(ctx, fmt.Sprintf(`SELECT dlq_id, event_id, table_name, pk_value, payload_json, error_msg, retry_count, status, created_at FROM %s ORDER BY created_at DESC LIMIT ?`, a.sysTable("_sync_dlq")), limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanDLQRows(rows)
}

func (a *MySQLAdapter) GetDLQ(ctx context.Context, dlqID string) (*model.DLQRecord, error) {
	rows, err := a.db.QueryContext(ctx, fmt.Sprintf(`SELECT dlq_id, event_id, table_name, pk_value, payload_json, error_msg, retry_count, status, created_at FROM %s WHERE dlq_id = ? LIMIT 1`, a.sysTable("_sync_dlq")), dlqID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	list, err := scanDLQRows(rows)
	if err != nil || len(list) == 0 {
		return nil, err
	}
	return &list[0], nil
}

func (a *MySQLAdapter) UpdateDLQStatus(ctx context.Context, dlqID, status string, retryCount int, errMsg string) error {
	_, err := execLeaderWrite(ctx, a.db, a.sysTable("_sync_leader_lease"), "mysql", fmt.Sprintf(`UPDATE %s SET status = ?, retry_count = ?, error_msg = ? WHERE dlq_id = ?`, a.sysTable("_sync_dlq")), status, retryCount, errMsg, dlqID)
	return err
}

func (a *MySQLAdapter) CountPendingDLQ(ctx context.Context) (int64, error) {
	var cnt int64
	err := a.db.QueryRowContext(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s WHERE status = 'PENDING'`, a.sysTable("_sync_dlq"))).Scan(&cnt)
	return cnt, err
}

func (a *MySQLAdapter) SaveConfig(ctx context.Context, key string, version int64, payload []byte) error {
	clause := mysqlUpsertClause([]string{"version", "payload_json"}, a.serverInfo.SupportsUpsertRowAlias)
	_, err := execLeaderWrite(ctx, a.db, a.sysTable("_sync_leader_lease"), "mysql", fmt.Sprintf(`
		INSERT INTO %s(config_key, version, payload_json)
		VALUES (?, ?, ?)
		%s`, a.sysTable("_sync_config_store"), clause),
		key, version, string(payload))
	return err
}

func (a *MySQLAdapter) LoadConfig(ctx context.Context, key string) (int64, []byte, bool, error) {
	reader, release, err := a.binlogSourceReader(ctx)
	if err != nil {
		return 0, nil, false, err
	}
	defer release()
	return a.loadConfig(ctx, reader, key)
}

// LoadConfigFromConn reads the checkpoint on the connection used to inspect
// the corresponding server identity and available log files.
func (a *MySQLAdapter) LoadConfigFromConn(ctx context.Context, conn *sql.Conn, key string) (int64, []byte, bool, error) {
	return a.loadConfig(ctx, conn, key)
}

func (a *MySQLAdapter) loadConfig(ctx context.Context, query interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, key string) (int64, []byte, bool, error) {
	var version int64
	var payload string
	err := query.QueryRowContext(ctx, fmt.Sprintf(`SELECT version, payload_json FROM %s WHERE config_key = ?`, a.sysTable("_sync_config_store")), key).Scan(&version, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil, false, nil
	}
	if err != nil {
		return 0, nil, false, err
	}
	return version, []byte(payload), true, nil
}

var _ ExtendedPruneAdapter = (*MySQLAdapter)(nil)

func (a *MySQLAdapter) execChunkedDelete(ctx context.Context, chunkSize int, query string, args ...any) (int64, error) {
	var total int64
	fullArgs := append(append([]any(nil), args...), chunkSize)
	for {
		if ctx.Err() != nil {
			return total, ctx.Err()
		}
		var n int64
		err := RetryTransient(ctx, 3, func() error {
			res, execErr := execLeaderWrite(ctx, a.db, a.sysTable("_sync_leader_lease"), "mysql", query, fullArgs...)
			if execErr != nil {
				return execErr
			}
			n, _ = res.RowsAffected()
			return nil
		})
		if err != nil {
			return total, err
		}
		total += n
		if n < int64(chunkSize) {
			break
		}
		select {
		case <-ctx.Done():
			return total, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	return total, nil
}

// PruneSidecar performs chunked anti-lock cleanup across all bounded sidecar history & tombstone tables.
func (a *MySQLAdapter) PruneSidecar(ctx context.Context, policy SidecarPrunePolicy) (SidecarPruneReport, error) {
	var rep SidecarPruneReport
	chunk := normalizeGCChunkSize(policy.ChunkSize)

	if policy.MaxOutboxSeq > 0 && !policy.OutboxBefore.IsZero() {
		n, err := pruneOutbox(ctx, a.db, "mysql", a.sysTable("_sync_leader_lease"), a.sysTable("_sync_outbox"), a.sysTable("_sync_config_store"),
			policy.OutboxBefore, min(chunk, DefaultGCChunkSize), false, policy)
		rep.OutboxDeleted += n
		if err != nil {
			return rep, err
		}
	}
	if !policy.ForceOutboxBefore.IsZero() {
		n, err := pruneOutbox(ctx, a.db, "mysql", a.sysTable("_sync_leader_lease"), a.sysTable("_sync_outbox"), a.sysTable("_sync_config_store"),
			policy.ForceOutboxBefore, min(chunk, 500), true, policy)
		rep.OutboxDeleted += n
		if err != nil {
			return rep, err
		}
	}
	if !policy.AppliedBefore.IsZero() {
		n, err := a.execChunkedDelete(ctx, chunk,
			fmt.Sprintf(`DELETE FROM %s WHERE applied_at < FROM_UNIXTIME(CAST(? AS DECIMAL(20,6))) LIMIT ?`, a.sysTable("_sync_applied_events")),
			mysqlTimestampCutoffArg(policy.AppliedBefore))
		if err != nil {
			return rep, err
		}
		rep.AppliedDeleted = n
	}
	if !policy.ConflictBefore.IsZero() {
		cutoff := mysqlTimestampCutoffArg(policy.ConflictBefore)
		n, err := a.execChunkedDelete(ctx, chunk,
			fmt.Sprintf(`DELETE FROM %s WHERE status IN ('AUTO_RESOLVED', 'RESOLVED') AND ((resolved_at IS NOT NULL AND resolved_at < FROM_UNIXTIME(CAST(? AS DECIMAL(20,6)))) OR (resolved_at IS NULL AND created_at < FROM_UNIXTIME(CAST(? AS DECIMAL(20,6))))) LIMIT ?`, a.sysTable("_sync_conflicts")),
			cutoff, cutoff)
		if err != nil {
			return rep, err
		}
		rep.ConflictsDeleted = n
	}
	if !policy.DLQBefore.IsZero() {
		n, err := a.execChunkedDelete(ctx, chunk,
			fmt.Sprintf(`DELETE FROM %s WHERE status IN ('RETRIED', 'DISMISSED') AND created_at < FROM_UNIXTIME(CAST(? AS DECIMAL(20,6))) LIMIT ?`, a.sysTable("_sync_dlq")),
			mysqlTimestampCutoffArg(policy.DLQBefore))
		if err != nil {
			return rep, err
		}
		rep.DLQDeleted = n
	}
	if !policy.TombstoneBefore.IsZero() {
		// Uses composite index idx_row_meta_deleted_updated(is_deleted, updated_at) -> ZERO active-row scan/lock!
		n, err := a.execChunkedDelete(ctx, chunk,
			fmt.Sprintf(`DELETE FROM %s WHERE is_deleted = 1 AND updated_at < FROM_UNIXTIME(CAST(? AS DECIMAL(20,6))) LIMIT ?`, a.sysTable("_sync_row_meta")),
			mysqlTimestampCutoffArg(policy.TombstoneBefore))
		if err != nil {
			return rep, err
		}
		rep.TombstonesDeleted = n
	}

	_ = a.db.QueryRowContext(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s`, a.sysTable("_sync_outbox"))).Scan(&rep.OutboxBacklogRows)
	return rep, nil
}

var _ LeaseStoreAdapter = (*MySQLAdapter)(nil)

func (a *MySQLAdapter) PingDB(ctx context.Context) error {
	return a.db.PingContext(ctx)
}

func (a *MySQLAdapter) TryAcquireOrRenewLeaseAt(ctx context.Context, leaseKey, holderID string, nowMs, ttlMs int64) (bool, int64, error) {
	tbl := a.sysTable("_sync_leader_lease")

	var acquired bool
	var term int64
	err := RetryTransient(ctx, 3, func() error {
		conn, err := a.db.Conn(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()

		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer func() {
			if tx != nil {
				_ = tx.Rollback()
			}
		}()
		termFloor, err := a.checkMySQLHAAuthority(ctx, tx, leaseKey, true)
		if err != nil {
			return err
		}
		now := nowMs
		if now <= 0 {
			if err := tx.QueryRowContext(ctx, "SELECT "+mysqlLeaseClockMillis).Scan(&now); err != nil {
				if err := tx.QueryRowContext(ctx, `SELECT UNIX_TIMESTAMP() * 1000`).Scan(&now); err != nil {
					return err
				}
			}
		}
		expiresAt := now + ttlMs
		if termFloor == 0 {
			res, err := tx.ExecContext(ctx, fmt.Sprintf(`
				INSERT IGNORE INTO %s(lease_key, holder_id, fencing_term, expires_at_ms)
				VALUES (?, ?, 1, ?)`, tbl), leaseKey, holderID, expiresAt)
			if err != nil {
				return err
			}
			if n, _ := res.RowsAffected(); n == 1 {
				if err := tx.Commit(); err != nil {
					return err
				}
				tx = nil
				acquired, term = true, 1
				return nil
			}
		}

		// Lock the existing lease row exclusively (FOR UPDATE) and read DB clock AFTER lock acquisition
		// so blocking on a contender's lock can never leave us with a stale pre-lock `now`!
		var curHolder string
		var curTerm, curExpires int64
		if nowMs <= 0 {
			var postLockNow int64
			if err := tx.QueryRowContext(ctx, fmt.Sprintf(`
				SELECT holder_id, fencing_term, expires_at_ms, %s
				FROM %s WHERE lease_key = ? FOR UPDATE`, mysqlLeaseClockMillis, tbl), leaseKey).Scan(&curHolder, &curTerm, &curExpires, &postLockNow); err != nil {
				if errors.Is(err, sql.ErrNoRows) && termFloor > 0 {
					return fmt.Errorf("%w: migrated lease row is missing", ErrMySQLHASourceUnverified)
				}
				// Fallback for older MySQL/MariaDB lacking fractional UNIX_TIMESTAMP(3)
				if err2 := tx.QueryRowContext(ctx, fmt.Sprintf(`
					SELECT holder_id, fencing_term, expires_at_ms, UNIX_TIMESTAMP() * 1000
					FROM %s WHERE lease_key = ? FOR UPDATE`, tbl), leaseKey).Scan(&curHolder, &curTerm, &curExpires, &postLockNow); err2 != nil {
					if errors.Is(err2, sql.ErrNoRows) && termFloor > 0 {
						return fmt.Errorf("%w: migrated lease row is missing", ErrMySQLHASourceUnverified)
					}
					return err2
				}
			}
			now = postLockNow
			expiresAt = now + ttlMs
		} else {
			if err := tx.QueryRowContext(ctx, fmt.Sprintf(`
				SELECT holder_id, fencing_term, expires_at_ms
				FROM %s WHERE lease_key = ? FOR UPDATE`, tbl), leaseKey).Scan(&curHolder, &curTerm, &curExpires); err != nil {
				if errors.Is(err, sql.ErrNoRows) && termFloor > 0 {
					return fmt.Errorf("%w: migrated lease row is missing", ErrMySQLHASourceUnverified)
				}
				return err
			}
		}
		if curTerm < termFloor || (termFloor > 0 && curTerm == termFloor && (curHolder != "" || curExpires != 0)) {
			return fmt.Errorf("%w: lease row precedes or disagrees with the migrated term", ErrMySQLHASourceUnverified)
		}

		// Another live instance holds an unexpired lease -> remain in warm standby.
		if curHolder != "" && curHolder != holderID && curExpires > now {
			// Keep the verified authority marker on an upgraded standby even
			// when the existing leader is still entitled to the lease.
			if err := tx.Commit(); err != nil {
				return err
			}
			tx = nil
			acquired, term = false, curTerm
			return nil
		}

		// Treat as same-term renewal ONLY when the exact same holder renews an UNEXPIRED lease.
		// If the lease already expired (curExpires <= now), increment fencing_term even for the same
		// holderID so zombie in-flight transactions from the expired leadership epoch remain fenced!
		nextTerm := curTerm
		nextExpires := expiresAt
		if curHolder == holderID && curExpires > now {
			if curExpires > nextExpires {
				nextExpires = curExpires
			}
		} else {
			// On takeover (different holder or post-expiry re-acquisition), coordinate with any
			// in-flight HA DDL advisory lock held by the outgoing leader so a standby never overtakes
			// an active DDL mid-execution, while never blocking the active leader's own renewals.
			if curHolder != "" {
				ddlKey := mysqlDDLLockKey(a.metaDB, leaseKey)
				var ddlFree sql.NullInt64
				if err := tx.QueryRowContext(ctx, "SELECT GET_LOCK(?, 2)", ddlKey).Scan(&ddlFree); err != nil {
					// If ctx canceled right as MySQL granted GET_LOCK, discard this pooled conn so the
					// session advisory lock cannot leak back into a.db!
					_ = tx.Rollback()
					tx = nil
					_ = conn.Raw(func(_ any) error { return driver.ErrBadConn })
					return err
				}
				if ddlFree.Int64 != 1 {
					if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
						return err
					}
					tx = nil
					acquired, term = false, curTerm
					return nil
				}
				relCtx, relCancel := context.WithTimeout(context.Background(), 2*time.Second)
				var released sql.NullInt64
				relErr := tx.QueryRowContext(relCtx, "SELECT RELEASE_LOCK(?)", ddlKey).Scan(&released)
				relCancel()
				if relErr != nil || released.Int64 != 1 {
					_ = tx.Rollback()
					tx = nil
					_ = conn.Raw(func(_ any) error { return driver.ErrBadConn })
					return fmt.Errorf("release MySQL HA DDL takeover probe lock: %w", relErr)
				}
			}
			if curTerm == math.MaxInt64 {
				return fmt.Errorf("%w: MySQL lease fencing term is exhausted", ErrLeaseFenced)
			}
			nextTerm = curTerm + 1
		}

		if _, err := tx.ExecContext(ctx, fmt.Sprintf(`
			UPDATE %s SET holder_id = ?, fencing_term = ?, expires_at_ms = ? WHERE lease_key = ?`, tbl),
			holderID, nextTerm, nextExpires, leaseKey); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		tx = nil
		acquired, term = true, nextTerm
		return nil
	})
	return acquired, term, err
}

func (a *MySQLAdapter) ReleaseLease(ctx context.Context, leaseKey, holderID string) error {
	return RetryTransient(ctx, 3, func() error {
		tx, err := a.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if _, err := a.checkMySQLHAAuthority(ctx, tx, leaseKey, false); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, fmt.Sprintf(`
			UPDATE %s SET holder_id = '', expires_at_ms = 0 WHERE lease_key = ? AND holder_id = ?`,
			a.sysTable("_sync_leader_lease")), leaseKey, holderID)
		if err != nil {
			return err
		}
		return tx.Commit()
	})
}

func (a *MySQLAdapter) PruneHistory(ctx context.Context, maxOutboxSeq int64, outboxBefore, appliedBefore time.Time) (int64, int64, error) {
	rep, err := a.PruneSidecar(ctx, SidecarPrunePolicy{
		MaxOutboxSeq:  maxOutboxSeq,
		OutboxBefore:  outboxBefore,
		AppliedBefore: appliedBefore,
	})
	return rep.OutboxDeleted, rep.AppliedDeleted, err
}
