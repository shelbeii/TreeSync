package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"math"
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

	"github.com/jackc/pgx/v5/pgconn"
	_ "github.com/jackc/pgx/v5/stdlib"
	"golang.org/x/sync/singleflight"
)

// PostgresServerInfo captures runtime-detected PostgreSQL server version and SQL syntax capabilities.
type PostgresServerInfo struct {
	RawVersion         string `json:"raw_version"`
	ServerVersionNum   int    `json:"server_version_num"` // e.g. 160004 for 16.4, 110022 for 11.22
	Major              int    `json:"major"`
	Minor              int    `json:"minor"`
	UseExecuteFunction bool   `json:"use_execute_function"` // PG >= 11 supports EXECUTE FUNCTION; PG <= 10 requires EXECUTE PROCEDURE
}

// DefaultPostgresServerInfo returns modern PostgreSQL 16 capabilities (for offline SQL generation).
func DefaultPostgresServerInfo() PostgresServerInfo {
	return PostgresServerInfo{
		RawVersion:         "PostgreSQL 16",
		ServerVersionNum:   160000,
		Major:              16,
		Minor:              0,
		UseExecuteFunction: true,
	}
}

// ParsePostgresVersionNum parses PostgreSQL `current_setting('server_version_num')` (e.g. "160004", "100023", "90624").
func ParsePostgresVersionNum(numStr, rawVersion string) PostgresServerInfo {
	n, _ := strconv.Atoi(strings.TrimSpace(numStr))
	info := PostgresServerInfo{
		RawVersion:       strings.TrimSpace(rawVersion),
		ServerVersionNum: n,
	}
	if n >= 100000 {
		info.Major = n / 10000
		info.Minor = n % 10000
	} else if n > 0 {
		info.Major = n / 10000
		info.Minor = (n % 10000) / 100
	}
	// PG 11 (110000) introduced `EXECUTE FUNCTION`; PG 10 and earlier only accept `EXECUTE PROCEDURE`.
	info.UseExecuteFunction = n == 0 || n >= 110000
	return info
}

// PostgresAdapter implements DBAdapter for PostgreSQL 10 ~ 17+ using pure-Go pgx/v5/stdlib (zero CGO).
//   - Loop suppression uses transaction-local GUC `SELECT set_config('treesync.applying', '1', true)`,
//     which automatically resets upon COMMIT/ROLLBACK with zero connection-pool leakage.
//   - Trigger CDC uses native `row_to_json(NEW)::text` / `row_to_json(OLD)::text` inside a PL/pgSQL trigger function.
//   - When metaSchema (db.meta_db) is set (e.g. "treesync_meta"), all 9 _sync_* sidecar tables and
//     trigger functions are isolated in that dedicated schema while preserving single-DB ACID transactions.
type pgColTypeCacheEntry struct {
	types     map[string]string
	fetchedAt time.Time
}

type PostgresAdapter struct {
	db           *sql.DB
	dsn          string
	bizSchema    string
	metaSchema   string
	serverInfo   PostgresServerInfo
	colTypeMu    sync.RWMutex
	colTypeCache map[string]pgColTypeCacheEntry
	colTypeSF    singleflight.Group
	pkTypeCache  sync.Map // tableName -> map[string]LogicalType
	markerSlot   atomic.Uint32
}

func init() {
	factory := func(opts AdapterOptions) (DBAdapter, error) {
		return NewPostgresAdapterWithAdapterOptions(opts)
	}
	RegisterDriver("postgres", factory)
	RegisterDriver("postgresql", factory)
	RegisterDriver("pg", factory)
}

// NewPostgresAdapter opens a PostgreSQL connection pool using the current schema (typically "public").
func NewPostgresAdapter(dsn string) (*PostgresAdapter, error) {
	return NewPostgresAdapterWithOptions(dsn, "", "")
}

// NewPostgresAdapterWithOptions opens a PostgreSQL connection pool with optional business schema
// and dedicated metadata schema (metaSchema, mapped from db.meta_db).
func NewPostgresAdapterWithOptions(dsn, bizSchema, metaSchema string) (*PostgresAdapter, error) {
	return NewPostgresAdapterWithAdapterOptions(AdapterOptions{
		DSN:       dsn,
		BizSchema: bizSchema,
		MetaDB:    metaSchema,
	})
}

// NewPostgresAdapterWithAdapterOptions opens a PostgreSQL connection pool with full pool and schema options.
func NewPostgresAdapterWithAdapterOptions(opts AdapterOptions) (*PostgresAdapter, error) {
	dsn := opts.DSN
	bizSchema := strings.TrimSpace(opts.BizSchema)
	if bizSchema != "" {
		if err := ValidateIdentifier(bizSchema); err != nil {
			return nil, fmt.Errorf("invalid postgres schema %q: %w", bizSchema, err)
		}
	}
	metaSchema := strings.TrimSpace(opts.MetaDB)
	if metaSchema != "" {
		if err := ValidateIdentifier(metaSchema); err != nil {
			return nil, fmt.Errorf("invalid postgres meta_db/schema %q: %w", metaSchema, err)
		}
	}

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, fmt.Errorf("open postgres: %w", err)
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
	defer cancel()
	if err := db.PingContext(probeCtx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	if bizSchema == "" {
		var cur sql.NullString
		if err := db.QueryRowContext(probeCtx, `SELECT current_schema()`).Scan(&cur); err == nil && cur.Valid && cur.String != "" {
			bizSchema = cur.String
		} else {
			bizSchema = "public"
		}
	}

	var verNum, rawVer string
	_ = db.QueryRowContext(probeCtx, `SELECT current_setting('server_version_num'), version()`).Scan(&verNum, &rawVer)
	info := ParsePostgresVersionNum(verNum, rawVer)

	return &PostgresAdapter{
		db:           db,
		dsn:          dsn,
		bizSchema:    bizSchema,
		metaSchema:   metaSchema,
		serverInfo:   info,
		colTypeCache: make(map[string]pgColTypeCacheEntry),
	}, nil
}

func (a *PostgresAdapter) getColumnTypeMapCached(ctx context.Context, tableName string, neededCols []string) map[string]string {
	a.colTypeMu.RLock()
	ent, ok := a.colTypeCache[tableName]
	a.colTypeMu.RUnlock()

	if ok && time.Since(ent.fetchedAt) < 30*time.Second {
		allFound := true
		for _, c := range neededCols {
			if _, exists := ent.types[c]; !exists {
				allFound = false
				break
			}
		}
		if allFound {
			return ent.types
		}
	}

	v, err, _ := a.colTypeSF.Do(tableName, func() (any, error) {
		qCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		colInfos, qErr := a.GetTableColumnTypes(qCtx, tableName)
		if qErr != nil {
			return nil, qErr
		}
		typeMap := make(map[string]string, len(colInfos))
		for _, ci := range colInfos {
			typeMap[ci.Name] = ci.DataType
			if strings.EqualFold(ci.IdentityGeneration, "ALWAYS") {
				typeMap[pgAlwaysIdentityKeyPrefix+ci.Name] = "ALWAYS"
			}
		}
		a.colTypeMu.Lock()
		if a.colTypeCache == nil {
			a.colTypeCache = make(map[string]pgColTypeCacheEntry)
		}
		a.colTypeCache[tableName] = pgColTypeCacheEntry{types: typeMap, fetchedAt: time.Now()}
		a.colTypeMu.Unlock()
		return typeMap, nil
	})
	if err != nil || v == nil {
		return make(map[string]string, len(neededCols))
	}
	return v.(map[string]string)
}

func (a *PostgresAdapter) InvalidateTableMetaCache(tableName string) {
	if tableName == "" {
		a.colTypeMu.Lock()
		a.colTypeCache = make(map[string]pgColTypeCacheEntry)
		a.colTypeMu.Unlock()
		a.pkTypeCache.Range(func(k, _ any) bool {
			a.pkTypeCache.Delete(k)
			return true
		})
		return
	}
	a.colTypeMu.Lock()
	delete(a.colTypeCache, tableName)
	a.colTypeMu.Unlock()
	a.pkTypeCache.Delete(tableName)
}

func (a *PostgresAdapter) DriverName() string { return "postgres" }
func (a *PostgresAdapter) Close() error       { return a.db.Close() }

// ServerInfo returns runtime-detected PostgreSQL version metadata.
func (a *PostgresAdapter) ServerInfo() PostgresServerInfo { return a.serverInfo }

// BizSchema returns the business schema name (default "public").
func (a *PostgresAdapter) BizSchema() string { return a.bizSchema }

// MetaSchema returns the dedicated metadata schema name (empty if co-located with BizSchema).
func (a *PostgresAdapter) MetaSchema() string { return a.metaSchema }

// DB exposes the underlying *sql.DB.
func (a *PostgresAdapter) DB() *sql.DB { return a.db }

// DBStats exposes live Go database/sql connection pool telemetry for Prometheus observability.
func (a *PostgresAdapter) DBStats() sql.DBStats { return a.db.Stats() }

func qualifyPGIdent(schema, name string) string {
	schema = strings.TrimSpace(schema)
	if schema != "" {
		return fmt.Sprintf(`"%s"."%s"`, schema, name)
	}
	return fmt.Sprintf(`"%s"`, name)
}

func (a *PostgresAdapter) effectiveMetaSchema() string {
	if a.metaSchema != "" {
		return a.metaSchema
	}
	return a.bizSchema
}

func (a *PostgresAdapter) sysTable(tableName string) string {
	return qualifyPGIdent(a.effectiveMetaSchema(), tableName)
}

func (a *PostgresAdapter) bizTable(tableName string) string {
	return qualifyPGIdent(a.bizSchema, tableName)
}

// BuildPostgresSystemTableDDLs generates the complete PostgreSQL initialization DDL script
// (optional CREATE SCHEMA, all _sync_* sidecar tables, indexes, and full Chinese COMMENTs).
func BuildPostgresSystemTableDDLs(metaSchema string) ([]string, error) {
	metaSchema = strings.TrimSpace(metaSchema)
	if metaSchema != "" {
		if err := ValidateIdentifier(metaSchema); err != nil {
			return nil, fmt.Errorf("invalid meta_db/schema %q: %w", metaSchema, err)
		}
	}
	q := func(name string) string { return qualifyPGIdent(metaSchema, name) }

	stmts := make([]string, 0, 24)
	if metaSchema != "" {
		stmts = append(stmts, fmt.Sprintf(`CREATE SCHEMA IF NOT EXISTS "%s"`, metaSchema))
	}

	stmts = append(stmts,
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			id SMALLINT PRIMARY KEY,
			last_event_id VARCHAR(128) NOT NULL DEFAULT '',
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`, q("_sync_tx_marker")),
		fmt.Sprintf(`COMMENT ON TABLE %s IS 'TreeSync 同步回放事务标记表（用于逻辑复制/CDC 识别并跳过回放事务防止循环同步）'`, q("_sync_tx_marker")),
		fmt.Sprintf(`INSERT INTO %s (id, last_event_id) VALUES (1, '') ON CONFLICT (id) DO NOTHING`, q("_sync_tx_marker")),
		fmt.Sprintf(`INSERT INTO %s (id, last_event_id) VALUES (2,''),(3,''),(4,''),(5,''),(6,''),(7,''),(8,''),(9,''),(10,''),(11,''),(12,''),(13,''),(14,''),(15,''),(16,''),(17,''),(18,''),(19,''),(20,''),(21,''),(22,''),(23,''),(24,''),(25,''),(26,''),(27,''),(28,''),(29,''),(30,''),(31,''),(32,'') ON CONFLICT (id) DO NOTHING`, q("_sync_tx_marker")),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			raw_id BIGSERIAL PRIMARY KEY,
			table_name VARCHAR(128) NOT NULL,
			op VARCHAR(16) NOT NULL,
			pk_value VARCHAR(255) NOT NULL,
			before_json TEXT,
			after_json TEXT,
			captured_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`, q("_sync_raw_capture")),
		fmt.Sprintf(`COMMENT ON TABLE %s IS 'TreeSync 触发器原始变更暂存表（同事务写入，被引擎消费转入 _sync_outbox 后自动清空）'`, q("_sync_raw_capture")),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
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
		)`, q("_sync_outbox")),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_sync_outbox_table ON %s (table_name)`, q("_sync_outbox")),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_sync_outbox_created ON %s (created_at)`, q("_sync_outbox")),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_sync_outbox_created_seq ON %s (created_at, seq_id)`, q("_sync_outbox")),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_sync_outbox_op_seq ON %s (op, seq_id DESC)`, q("_sync_outbox")),
		fmt.Sprintf(`COMMENT ON TABLE %s IS 'TreeSync 数据同步流水与发件箱账本表（持久化本节点产生及中继的事件，支撑断网续传与链路审计）'`, q("_sync_outbox")),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			event_id VARCHAR(128) PRIMARY KEY,
			table_name VARCHAR(128) NOT NULL,
			pk_value VARCHAR(255) NOT NULL,
			origin_node_id VARCHAR(128) NOT NULL,
			hlc VARCHAR(191) NOT NULL,
			status VARCHAR(32) NOT NULL DEFAULT 'APPLIED',
			applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`, q("_sync_applied_events")),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_sync_applied_at ON %s (applied_at)`, q("_sync_applied_events")),
		fmt.Sprintf(`COMMENT ON TABLE %s IS 'TreeSync 已应用事件幂等去重表（与业务 DML 同事务写入，防重复投递与防循环同步）'`, q("_sync_applied_events")),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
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
		)`, q("_sync_row_meta")),
		fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS is_deleted SMALLINT NOT NULL DEFAULT 0`, q("_sync_row_meta")),
		fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS owner_node_id VARCHAR(128) NOT NULL DEFAULT ''`, q("_sync_row_meta")),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_sync_row_meta_updated ON %s (updated_at)`, q("_sync_row_meta")),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_sync_row_meta_deleted_updated ON %s (is_deleted, updated_at)`, q("_sync_row_meta")),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_sync_row_meta_owner ON %s (table_name, owner_node_id)`, q("_sync_row_meta")),
		fmt.Sprintf(`COMMENT ON TABLE %s IS 'TreeSync 业务行与列级版本元数据表（记录每行每列最新 HLC，用于冲突检测与字段级合并）'`, q("_sync_row_meta")),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			peer_node_id VARCHAR(128) NOT NULL,
			direction VARCHAR(32) NOT NULL,
			last_seq_id BIGINT NOT NULL DEFAULT 0,
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			PRIMARY KEY (peer_node_id, direction)
		)`, q("_sync_checkpoints")),
		fmt.Sprintf(`COMMENT ON TABLE %s IS 'TreeSync 节点间同步断点游标表（记录对各邻居的拉推位置，断网恢复后精确续传）'`, q("_sync_checkpoints")),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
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
		)`, q("_sync_conflicts")),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_sync_conflicts_status_time ON %s (status, resolved_at, created_at)`, q("_sync_conflicts")),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_sync_conflicts_status_created ON %s (status, created_at DESC, conflict_id DESC)`, q("_sync_conflicts")),
		fmt.Sprintf(`COMMENT ON TABLE %s IS 'TreeSync 数据并发冲突与人工仲裁队列表（记录自动合并审计与待人工 Diff 裁决的高敏冲突）'`, q("_sync_conflicts")),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			dlq_id VARCHAR(128) PRIMARY KEY,
			event_id VARCHAR(128) NOT NULL,
			table_name VARCHAR(128) NOT NULL,
			pk_value VARCHAR(255) NOT NULL,
			payload_json TEXT NOT NULL,
			error_msg TEXT NOT NULL,
			retry_count INTEGER NOT NULL DEFAULT 0,
			status VARCHAR(32) NOT NULL DEFAULT 'PENDING',
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`, q("_sync_dlq")),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_sync_dlq_status_time ON %s (status, created_at)`, q("_sync_dlq")),
		fmt.Sprintf(`COMMENT ON TABLE %s IS 'TreeSync 同步异常死信重试队列表（隔离单条回放失败记录，避免阻塞同批正常业务同步）'`, q("_sync_dlq")),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			config_key VARCHAR(128) PRIMARY KEY,
			version BIGINT NOT NULL DEFAULT 0,
			payload_json TEXT NOT NULL,
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`, q("_sync_config_store")),
		fmt.Sprintf(`COMMENT ON TABLE %s IS 'TreeSync 集群拓扑与同步规则持久化配置表（保证 Web 控制台在线修改重启不丢失）'`, q("_sync_config_store")),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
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
		)`, q("_sync_users")),
		fmt.Sprintf(`COMMENT ON TABLE %s IS 'TreeSync 控制面用户账号与角色权限表'`, q("_sync_users")),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			token_hash VARCHAR(64) PRIMARY KEY,
			user_id VARCHAR(64) NOT NULL,
			created_at_ms BIGINT NOT NULL DEFAULT 0,
			expires_at_ms BIGINT NOT NULL DEFAULT 0,
			last_seen_at_ms BIGINT NOT NULL DEFAULT 0,
			client_ip VARCHAR(128) NOT NULL DEFAULT '',
			user_agent VARCHAR(255) NOT NULL DEFAULT ''
		)`, q("_sync_sessions")),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_sync_sessions_user ON %s (user_id)`, q("_sync_sessions")),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_sync_sessions_expires ON %s (expires_at_ms)`, q("_sync_sessions")),
		fmt.Sprintf(`COMMENT ON TABLE %s IS 'TreeSync 控制面服务端持久化登录会话表'`, q("_sync_sessions")),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			lease_key VARCHAR(128) PRIMARY KEY,
			holder_id VARCHAR(128) NOT NULL DEFAULT '',
			fencing_term BIGINT NOT NULL DEFAULT 0,
			expires_at_ms BIGINT NOT NULL DEFAULT 0,
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`, q("_sync_leader_lease")),
		fmt.Sprintf(`COMMENT ON TABLE %s IS 'TreeSync 双机主备 HA 原子租约表（基于数据库服务器 UTC 时钟防脑裂）'`, q("_sync_leader_lease")),

		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			version INTEGER PRIMARY KEY,
			name VARCHAR(128) NOT NULL,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`, q("_sync_schema_migrations")),
		fmt.Sprintf(`COMMENT ON TABLE %s IS 'TreeSync 边车元数据库自动迁移记录表'`, q("_sync_schema_migrations")),
	)

	return stmts, nil
}

func (a *PostgresAdapter) InitSystemTables(ctx context.Context) error {
	targetSchema := a.effectiveMetaSchema()
	// Serialize concurrent HA cold-start DDL & migrations via session-scoped pg_advisory_lock on a pinned *sql.Conn
	// so two HA replicas booting simultaneously never collide on pg_type_typname_nsp_index!
	conn, err := a.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("acquire postgres init connection: %w", err)
	}
	defer conn.Close()
	lockID := int64(fnv64aString("treesync:pg:init:" + targetSchema))
	if _, err := conn.ExecContext(ctx, `SELECT pg_advisory_lock($1)`, lockID); err != nil {
		// If ctx canceled right as PostgreSQL granted the session advisory lock, discard the pooled conn.
		_ = conn.Raw(func(_ any) error { return driver.ErrBadConn })
		return fmt.Errorf("acquire postgres init advisory lock: %w", err)
	}
	defer func() {
		relCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if _, unlockErr := conn.ExecContext(relCtx, `SELECT pg_advisory_unlock($1)`, lockID); unlockErr != nil {
			// Discard the pooled connection if advisory unlock failed so the session lock is closed at the DB.
			_ = conn.Raw(func(_ any) error { return driver.ErrBadConn })
		}
	}()

	if a.metaSchema != "" {
		// Check existence first so accounts without CREATE SCHEMA privilege work if DBA pre-created it.
		var existing string
		err := conn.QueryRowContext(ctx,
			`SELECT schema_name FROM information_schema.schemata WHERE schema_name = $1`, a.metaSchema).Scan(&existing)
		if errors.Is(err, sql.ErrNoRows) {
			if _, createErr := conn.ExecContext(ctx, fmt.Sprintf(`CREATE SCHEMA IF NOT EXISTS "%s"`, a.metaSchema)); createErr != nil {
				return fmt.Errorf("create dedicated postgres meta schema %q: %w", a.metaSchema, createErr)
			}
		} else if err != nil {
			return fmt.Errorf("check postgres meta schema %q existence: %w", a.metaSchema, err)
		}
	}

	stmts, err := BuildPostgresSystemTableDDLs(targetSchema)
	if err != nil {
		return err
	}
	for _, stmt := range stmts {
		if strings.HasPrefix(stmt, "CREATE SCHEMA") {
			continue
		}
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("init postgres system table: %w", err)
		}
	}
	if err := a.runPostgresMigrations(ctx, conn); err != nil {
		return fmt.Errorf("run postgres sidecar migrations: %w", err)
	}
	return nil
}

func fnv64aString(s string) uint64 {
	var h uint64 = 14695981039346656037
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return h
}

func (a *PostgresAdapter) runPostgresMigrations(ctx context.Context, conn *sql.Conn) error {
	initStmts := []string{
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			version INTEGER PRIMARY KEY,
			name VARCHAR(128) NOT NULL,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`, a.sysTable("_sync_schema_migrations")),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			lease_key VARCHAR(128) PRIMARY KEY,
			holder_id VARCHAR(128) NOT NULL DEFAULT '',
			fencing_term BIGINT NOT NULL DEFAULT 0,
			expires_at_ms BIGINT NOT NULL DEFAULT 0,
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`, a.sysTable("_sync_leader_lease")),
	}
	for _, s := range initStmts {
		if _, err := conn.ExecContext(ctx, s); err != nil {
			return err
		}
	}

	hasMig := func(ver int) (bool, error) {
		var applied int
		if err := conn.QueryRowContext(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s WHERE version = $1`, a.sysTable("_sync_schema_migrations")), ver).Scan(&applied); err != nil {
			return false, fmt.Errorf("check postgres migration %d: %w", ver, err)
		}
		return applied > 0, nil
	}
	markMig := func(ver int, name string) error {
		if _, err := conn.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s(version, name) VALUES ($1, $2) ON CONFLICT (version) DO NOTHING`, a.sysTable("_sync_schema_migrations")), ver, name); err != nil {
			return fmt.Errorf("record postgres migration %d (%s): %w", ver, name, err)
		}
		return nil
	}

	if ok, err := hasMig(1); err != nil {
		return err
	} else if !ok {
		if _, err := conn.ExecContext(ctx, fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS is_deleted SMALLINT NOT NULL DEFAULT 0`, a.sysTable("_sync_row_meta"))); err != nil {
			return fmt.Errorf("add is_deleted on postgres _sync_row_meta: %w", err)
		}
		if _, err := conn.ExecContext(ctx, fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_sync_row_meta_deleted_updated ON %s (is_deleted, updated_at)`, a.sysTable("_sync_row_meta"))); err != nil {
			return fmt.Errorf("create idx_sync_row_meta_deleted_updated: %w", err)
		}
		tombPattern := `%"` + conflict.DeletedMetaSentinel + `"%`
		if _, err := conn.ExecContext(ctx, fmt.Sprintf(`UPDATE %s SET is_deleted = 1 WHERE col_stamps_json LIKE $1`, a.sysTable("_sync_row_meta")), tombPattern); err != nil {
			return fmt.Errorf("backfill is_deleted on postgres _sync_row_meta: %w", err)
		}
		if err := markMig(1, "row_meta_is_deleted_index"); err != nil {
			return err
		}
	}
	// Migration 2: Add indexed owner_node_id column on _sync_row_meta for zero-intrusion TreeSync-managed row ownership.
	if ok, err := hasMig(2); err != nil {
		return err
	} else if !ok {
		if _, err := conn.ExecContext(ctx, fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS owner_node_id VARCHAR(128) NOT NULL DEFAULT ''`, a.sysTable("_sync_row_meta"))); err != nil {
			return fmt.Errorf("add owner_node_id on postgres _sync_row_meta: %w", err)
		}
		if _, err := conn.ExecContext(ctx, fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_sync_row_meta_owner ON %s (table_name, owner_node_id)`, a.sysTable("_sync_row_meta"))); err != nil {
			return fmt.Errorf("create idx_sync_row_meta_owner: %w", err)
		}
		if err := markMig(2, "row_meta_owner_node_id"); err != nil {
			return err
		}
	}
	// Migration 3: Ensure _sync_users and _sync_sessions tables exist on upgraded PostgreSQL nodes.
	if ok, err := hasMig(3); err != nil {
		return err
	} else if !ok {
		for _, ddl := range []string{
			fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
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
			)`, a.sysTable("_sync_users")),
			fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
				token_hash VARCHAR(64) PRIMARY KEY,
				user_id VARCHAR(64) NOT NULL,
				created_at_ms BIGINT NOT NULL DEFAULT 0,
				expires_at_ms BIGINT NOT NULL DEFAULT 0,
				last_seen_at_ms BIGINT NOT NULL DEFAULT 0,
				client_ip VARCHAR(128) NOT NULL DEFAULT '',
				user_agent VARCHAR(255) NOT NULL DEFAULT ''
			)`, a.sysTable("_sync_sessions")),
			fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_sync_sessions_user ON %s (user_id)`, a.sysTable("_sync_sessions")),
			fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_sync_sessions_expires ON %s (expires_at_ms)`, a.sysTable("_sync_sessions")),
		} {
			if _, err := conn.ExecContext(ctx, ddl); err != nil {
				return fmt.Errorf("create postgres auth sidecar table: %w", err)
			}
		}
		if err := markMig(3, "console_users_and_sessions"); err != nil {
			return err
		}
	}
	// Migration 4: Add graph-mode metadata columns (source_edge_id, origin_priority, last_origin_priority).
	if ok, err := hasMig(4); err != nil {
		return err
	} else if !ok {
		for _, ddl := range []string{
			fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS source_edge_id VARCHAR(128) NOT NULL DEFAULT ''`, a.sysTable("_sync_outbox")),
			fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS origin_priority INTEGER NOT NULL DEFAULT 0`, a.sysTable("_sync_outbox")),
			fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS last_origin_priority INTEGER NOT NULL DEFAULT 0`, a.sysTable("_sync_row_meta")),
		} {
			if _, err := conn.ExecContext(ctx, ddl); err != nil {
				return fmt.Errorf("apply postgres graph migration: %w", err)
			}
		}
		if err := markMig(4, "graph_edge_and_priority_columns"); err != nil {
			return err
		}
	}
	// Migration 5: Persist _sync_conflicts.remote_op and add composite audit/GC indexes.
	if ok, err := hasMig(5); err != nil {
		return err
	} else if !ok {
		for _, ddl := range []string{
			fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS remote_op VARCHAR(32) NOT NULL DEFAULT ''`, a.sysTable("_sync_conflicts")),
			fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_sync_conflicts_status_created ON %s (status, created_at DESC, conflict_id DESC)`, a.sysTable("_sync_conflicts")),
			fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_sync_outbox_created_seq ON %s (created_at, seq_id)`, a.sysTable("_sync_outbox")),
			fmt.Sprintf(`CREATE INDEX IF NOT EXISTS idx_sync_outbox_op_seq ON %s (op, seq_id DESC)`, a.sysTable("_sync_outbox")),
		} {
			if _, err := conn.ExecContext(ctx, ddl); err != nil {
				return fmt.Errorf("apply postgres v5 migration: %w", err)
			}
		}
		if err := markMig(5, "conflicts_remote_op_and_audit_indexes"); err != nil {
			return err
		}
	}
	return nil
}

func setPGBoundedDDLTimeouts(ctx context.Context, exec sqlExecer) error {
	lockMs := 5000
	if dl, ok := ctx.Deadline(); ok {
		remMs := int(time.Until(dl).Milliseconds())
		if remMs < 500 {
			remMs = 500
		}
		if remMs < lockMs {
			lockMs = remMs
		}
		stmtMs := remMs
		if stmtMs > 60000 {
			stmtMs = 60000
		}
		if _, err := exec.ExecContext(ctx, fmt.Sprintf("SET LOCAL statement_timeout = '%dms'", stmtMs)); err != nil {
			return err
		}
	}
	_, err := exec.ExecContext(ctx, fmt.Sprintf("SET LOCAL lock_timeout = '%dms'", lockMs))
	return err
}

func (a *PostgresAdapter) ExecDDL(ctx context.Context, ddl string) error {
	if err := checkLeaderFencePreflight(ctx, a.db, a.sysTable("_sync_leader_lease"), "postgres"); err != nil {
		return err
	}
	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := setPGBoundedDDLTimeouts(ctx, tx); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, ddl); err != nil {
		return err
	}
	if err := commitLeaderWrite(ctx, tx, a.sysTable("_sync_leader_lease"), "postgres"); err != nil {
		return err
	}
	a.InvalidateTableMetaCache("")
	return nil
}

func (a *PostgresAdapter) ListTables(ctx context.Context) ([]string, error) {
	rows, err := a.db.QueryContext(ctx, `
		SELECT table_name FROM information_schema.tables
		WHERE table_schema = $1 AND table_type = 'BASE TABLE' AND table_name NOT LIKE '\_sync\_%' ESCAPE '\'
		ORDER BY table_name`, a.bizSchema)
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

func (a *PostgresAdapter) GetTableColumns(ctx context.Context, tableName string) ([]string, error) {
	infos, err := a.GetTableColumnTypes(ctx, tableName)
	if err != nil {
		return nil, err
	}
	cols := make([]string, len(infos))
	for i, ci := range infos {
		cols[i] = ci.Name
	}
	return cols, nil
}

// supportsGeneratedColumns reports whether PostgreSQL supports information_schema.columns.is_generated (PG 12+).
func (a *PostgresAdapter) supportsGeneratedColumns() bool {
	return a.serverInfo.Major == 0 || a.serverInfo.Major >= 12
}

// GetTableColumnTypes returns ordered column names and normalized PostgreSQL data types.
func (a *PostgresAdapter) GetTableColumnTypes(ctx context.Context, tableName string) ([]ColumnInfo, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	genGuard := ""
	if a.supportsGeneratedColumns() {
		genGuard = " AND COALESCE(is_generated, 'NEVER') = 'NEVER'"
	}
	rows, err := a.db.QueryContext(ctx, `
		SELECT column_name, data_type, COALESCE(identity_generation, '') FROM information_schema.columns
		WHERE table_schema = $1 AND table_name = $2`+genGuard+`
		ORDER BY ordinal_position`, a.bizSchema, tableName)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var cols []ColumnInfo
	for rows.Next() {
		var ci ColumnInfo
		if err := rows.Scan(&ci.Name, &ci.DataType, &ci.IdentityGeneration); err != nil {
			return nil, err
		}
		cols = append(cols, ci)
	}
	return cols, rows.Err()
}

func pgPKExpr(prefix string, pkCols []string) string {
	ref := func(c string) string {
		if prefix != "" {
			return fmt.Sprintf(`CAST(%s."%s" AS TEXT)`, prefix, c)
		}
		return fmt.Sprintf(`CAST("%s" AS TEXT)`, c)
	}
	if len(pkCols) == 1 {
		return ref(pkCols[0])
	}
	parts := make([]string, len(pkCols))
	for i, c := range pkCols {
		parts[i] = ref(c)
	}
	return fmt.Sprintf("concat_ws('%s', %s)", CompositePKSep, strings.Join(parts, ", "))
}

func buildPostgresTriggerFuncBody(tableName, pkCol, effectiveMeta string) string {
	pkCols, err := ParsePrimaryKeys(pkCol)
	if err != nil {
		pkCols = []string{pkCol}
	}
	newPKExpr := pgPKExpr("NEW", pkCols)
	oldPKExpr := pgPKExpr("OLD", pkCols)
	captureTable := qualifyPGIdent(effectiveMeta, "_sync_raw_capture")
	return fmt.Sprintf(`BEGIN
	IF current_setting('treesync.applying', true) = '1' THEN
		RETURN NULL;
	END IF;
	IF TG_OP = 'INSERT' THEN
		INSERT INTO %s(table_name, op, pk_value, before_json, after_json)
		VALUES ('%s', 'INSERT', %s, '', row_to_json(NEW)::text);
	ELSIF TG_OP = 'UPDATE' THEN
		INSERT INTO %s(table_name, op, pk_value, before_json, after_json)
		VALUES ('%s', 'UPDATE', %s, row_to_json(OLD)::text, row_to_json(NEW)::text);
	ELSIF TG_OP = 'DELETE' THEN
		INSERT INTO %s(table_name, op, pk_value, before_json, after_json)
		VALUES ('%s', 'DELETE', %s, row_to_json(OLD)::text, '');
	END IF;
	RETURN NULL;
END;`,
		captureTable, tableName, newPKExpr,
		captureTable, tableName, newPKExpr,
		captureTable, tableName, oldPKExpr)
}

func pgTriggerName(tableName string) string {
	name := fmt.Sprintf("_sync_trg_%s_aiud", tableName)
	if len(name) <= 63 {
		return name
	}
	sum := sha256.Sum256([]byte(tableName))
	return fmt.Sprintf("_sync_trg_%s_%x_aiud", tableName[:39], sum[:4])
}

func pgTriggerFuncName(tableName string) string {
	name := fmt.Sprintf("_sync_fn_%s", tableName)
	if len(name) <= 63 {
		return name
	}
	sum := sha256.Sum256([]byte(tableName))
	return fmt.Sprintf("_sync_fn_%s_%x", tableName[:45], sum[:4])
}

// BuildPostgresTriggerDDLs generates PostgreSQL loop-guarded PL/pgSQL trigger function and
// AFTER INSERT OR UPDATE OR DELETE trigger targeting _sync_raw_capture (supports single & composite PK).
// Uses SECURITY DEFINER + locked search_path so unprivileged business app roles can write into
// a dedicated metadata schema without requiring direct privileges on treesync_meta.
func BuildPostgresTriggerDDLs(tableName, pkCol, bizSchema, metaSchema string, info PostgresServerInfo) []string {
	effectiveMeta := strings.TrimSpace(metaSchema)
	if effectiveMeta == "" {
		effectiveMeta = strings.TrimSpace(bizSchema)
	}
	fnName := qualifyPGIdent(effectiveMeta, pgTriggerFuncName(tableName))
	bizTbl := qualifyPGIdent(bizSchema, tableName)
	trgName := pgTriggerName(tableName)
	body := buildPostgresTriggerFuncBody(tableName, pkCol, effectiveMeta)

	execKw := "EXECUTE FUNCTION"
	if !info.UseExecuteFunction {
		execKw = "EXECUTE PROCEDURE"
	}

	return []string{
		fmt.Sprintf("CREATE OR REPLACE FUNCTION %s() RETURNS trigger AS $$\n%s\n$$ LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog", fnName, body),
		fmt.Sprintf(`DROP TRIGGER IF EXISTS "%s" ON %s`, trgName, bizTbl),
		fmt.Sprintf(`CREATE TRIGGER "%s" AFTER INSERT OR UPDATE OR DELETE ON %s FOR EACH ROW %s %s()`,
			trgName, bizTbl, execKw, fnName),
	}
}

func pgTriggerDefMatches(trigDef string) bool {
	upper := strings.ToUpper(trigDef)
	return strings.Contains(upper, "AFTER ") &&
		strings.Contains(upper, "INSERT") &&
		strings.Contains(upper, "UPDATE") &&
		strings.Contains(upper, "DELETE") &&
		strings.Contains(upper, "FOR EACH ROW")
}

func (a *PostgresAdapter) EnsureTriggers(ctx context.Context, rule *rules.SyncRule) error {
	if err := ValidateIdentifier(rule.TableName); err != nil {
		return err
	}
	if _, err := ParsePrimaryKeys(rule.PrimaryKey); err != nil {
		return err
	}
	cols, err := a.GetTableColumns(ctx, rule.TableName)
	if err != nil {
		return err
	}
	if len(cols) == 0 {
		return fmt.Errorf("postgres table %q not found in schema %q", rule.TableName, a.bizSchema)
	}

	effectiveMeta := a.effectiveMetaSchema()
	trgName := pgTriggerName(rule.TableName)
	fnShortName := pgTriggerFuncName(rule.TableName)
	wantBody := buildPostgresTriggerFuncBody(rule.TableName, rule.PrimaryKey, effectiveMeta)
	ddls := BuildPostgresTriggerDDLs(rule.TableName, rule.PrimaryKey, a.bizSchema, a.metaSchema, a.serverInfo)

	// Inspect installed trigger & function in pg_catalog first so unchanged tables execute ZERO DDL and take ZERO locks!
	var (
		tgEnabled string
		prosrc    string
		trigDef   string
		prosecdef bool
		proconfig string
	)
	inspectErr := a.db.QueryRowContext(ctx, `
		SELECT t.tgenabled::text, p.prosrc, pg_catalog.pg_get_triggerdef(t.oid),
		       p.prosecdef, COALESCE(array_to_string(p.proconfig, ','), '')
		FROM pg_catalog.pg_trigger t
		JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
		JOIN pg_catalog.pg_namespace cn ON cn.oid = c.relnamespace
		JOIN pg_catalog.pg_proc p ON p.oid = t.tgfoid
		JOIN pg_catalog.pg_namespace pn ON pn.oid = p.pronamespace
		WHERE cn.nspname = $1
		  AND c.relname = $2
		  AND t.tgname = $3
		  AND NOT t.tgisinternal
		  AND pn.nspname = $4
		  AND p.proname = $5
		LIMIT 1`, a.bizSchema, rule.TableName, trgName, effectiveMeta, fnShortName).Scan(&tgEnabled, &prosrc, &trigDef, &prosecdef, &proconfig)

	if inspectErr == nil && tgEnabled != "D" && pgTriggerDefMatches(trigDef) {
		if prosecdef && strings.Contains(proconfig, "search_path=pg_catalog") && normalizeTriggerSQL(prosrc) == normalizeTriggerSQL(wantBody) {
			return nil
		}
		// Trigger attachment is already active and valid: atomically update the PL/pgSQL function in place
		// (fenced by leader lease) without dropping the trigger or acquiring a SHARE ROW EXCLUSIVE lock!
		if err := checkLeaderFencePreflight(ctx, a.db, a.sysTable("_sync_leader_lease"), "postgres"); err != nil {
			return fmt.Errorf("update postgres trigger function on %s: %w", rule.TableName, err)
		}
		txFn, err := a.db.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("begin postgres trigger function tx on %s: %w", rule.TableName, err)
		}
		defer func() {
			if txFn != nil {
				_ = txFn.Rollback()
			}
		}()
		if err := setPGBoundedDDLTimeouts(ctx, txFn); err != nil {
			return fmt.Errorf("set lock_timeout on %s: %w", rule.TableName, err)
		}
		if _, err := txFn.ExecContext(ctx, ddls[0]); err != nil {
			return fmt.Errorf("update postgres trigger function on %s: %w", rule.TableName, err)
		}
		if err := commitLeaderWrite(ctx, txFn, a.sysTable("_sync_leader_lease"), "postgres"); err != nil {
			return fmt.Errorf("commit postgres trigger function on %s: %w", rule.TableName, err)
		}
		txFn = nil
		a.InvalidateTableMetaCache(rule.TableName)
		return nil
	}
	if inspectErr != nil && !errors.Is(inspectErr, sql.ErrNoRows) {
		return fmt.Errorf("inspect postgres trigger on %s: %w", rule.TableName, inspectErr)
	}

	if err := checkLeaderFencePreflight(ctx, a.db, a.sysTable("_sync_leader_lease"), "postgres"); err != nil {
		return fmt.Errorf("ensure postgres trigger on %s: %w", rule.TableName, err)
	}
	// Trigger is missing, disabled, or misattached: execute CREATE OR REPLACE FUNCTION + DROP + CREATE
	// inside a SINGLE PostgreSQL transaction so concurrent DML never observes a triggerless window
	// and mid-way failures cleanly roll back!
	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin postgres trigger tx on %s: %w", rule.TableName, err)
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()
	if err := setPGBoundedDDLTimeouts(ctx, tx); err != nil {
		return fmt.Errorf("set lock_timeout on %s: %w", rule.TableName, err)
	}
	for _, ddl := range ddls {
		if _, err := tx.ExecContext(ctx, ddl); err != nil {
			return fmt.Errorf("ensure postgres trigger on %s: %w", rule.TableName, err)
		}
	}
	if err := commitLeaderWrite(ctx, tx, a.sysTable("_sync_leader_lease"), "postgres"); err != nil {
		return fmt.Errorf("commit postgres trigger tx on %s: %w", rule.TableName, err)
	}
	tx = nil
	a.InvalidateTableMetaCache(rule.TableName)
	return nil
}

func (a *PostgresAdapter) DropTriggers(ctx context.Context, tableName string) error {
	if err := ValidateIdentifier(tableName); err != nil {
		return err
	}
	if err := checkLeaderFencePreflight(ctx, a.db, a.sysTable("_sync_leader_lease"), "postgres"); err != nil {
		return err
	}
	trgName := pgTriggerName(tableName)
	fnName := qualifyPGIdent(a.effectiveMetaSchema(), pgTriggerFuncName(tableName))
	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := setPGBoundedDDLTimeouts(ctx, tx); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf(`DROP TRIGGER IF EXISTS "%s" ON %s`, trgName, a.bizTable(tableName))); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf(`DROP FUNCTION IF EXISTS %s()`, fnName)); err != nil {
		return err
	}
	if err := commitLeaderWrite(ctx, tx, a.sysTable("_sync_leader_lease"), "postgres"); err != nil {
		return err
	}
	a.InvalidateTableMetaCache(tableName)
	return nil
}

func (a *PostgresAdapter) FetchRawChanges(ctx context.Context, afterID int64, limit int) ([]model.RawChange, error) {
	if limit <= 0 {
		limit = 200
	}
	rows, err := a.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT raw_id, table_name, op, pk_value, COALESCE(before_json,''), COALESCE(after_json,''), captured_at
		FROM %s WHERE raw_id > $1 ORDER BY raw_id ASC LIMIT $2`, a.sysTable("_sync_raw_capture")), afterID, limit)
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

func (a *PostgresAdapter) DeleteRawChangesUpTo(ctx context.Context, maxID int64) error {
	_, err := execLeaderWrite(ctx, a.db, a.sysTable("_sync_leader_lease"), "postgres", fmt.Sprintf(`DELETE FROM %s WHERE raw_id <= $1`, a.sysTable("_sync_raw_capture")), maxID)
	return err
}

var _ TablePageQueryAdapter = (*PostgresAdapter)(nil)

func quotePGIdent(c string) string { return `"` + c + `"` }
func pgPlaceholder(i int) string   { return fmt.Sprintf("$%d", i) }

type cachedPKTypesEntry struct {
	types     map[string]LogicalType
	expiresAt time.Time
}

func (a *PostgresAdapter) cachedPKColTypes(ctx context.Context, tableName string) map[string]LogicalType {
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

func (a *PostgresAdapter) approxTableRows(ctx context.Context, tableName string) int64 {
	var approx sql.NullInt64
	_ = a.db.QueryRowContext(ctx, `
		SELECT GREATEST(c.reltuples::bigint, 0)
		FROM pg_catalog.pg_class c
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = $1 AND c.relname = $2`,
		a.bizSchema, tableName,
	).Scan(&approx)
	if approx.Valid && approx.Int64 > 0 {
		return approx.Int64
	}
	return 0
}

func (a *PostgresAdapter) QueryRows(ctx context.Context, tableName string, pkCol string, afterPK string, limit int) ([]map[string]any, error) {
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
	tbl := a.bizTable(tableName)
	orderBy := BuildNativePKOrderClause(quotePGIdent, pkCols)
	var rows *sql.Rows
	if afterPK != "" {
		if vals, splitErr := SplitPKValue(afterPK, pkCols); splitErr == nil {
			if coerced, ok := CoercePKValues(pkCols, vals, a.cachedPKColTypes(ctx, tableName)); ok {
				where := BuildNativePKCursorWhere(quotePGIdent, pgPlaceholder, pkCols, 1)
				args := append(coerced, limit)
				rows, err = a.db.QueryContext(ctx,
					fmt.Sprintf(`SELECT * FROM %s WHERE %s ORDER BY %s LIMIT $%d`, tbl, where, orderBy, len(args)),
					args...)
			}
		}
		if rows == nil && err == nil {
			pkExpr := pgPKExpr("", pkCols)
			rows, err = a.db.QueryContext(ctx,
				fmt.Sprintf(`SELECT * FROM %s WHERE %s > $1 ORDER BY %s ASC LIMIT $2`, tbl, pkExpr, pkExpr),
				afterPK, limit)
		}
	} else {
		rows, err = a.db.QueryContext(ctx,
			fmt.Sprintf(`SELECT * FROM %s ORDER BY %s LIMIT $1`, tbl, orderBy),
			limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanDynamicRows(rows)
}

func (a *PostgresAdapter) QueryTablePage(ctx context.Context, q TablePageQuery) (*TablePageResult, error) {
	if err := ValidateIdentifier(q.TableName); err != nil {
		return nil, err
	}
	pkCols, err := ParsePrimaryKeys(q.PKCol)
	if err != nil {
		return nil, err
	}
	limit := NormalizePageLimit(q.Limit)
	tbl := a.bizTable(q.TableName)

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
		where := BuildNativePKEqualWhere(quotePGIdent, pgPlaceholder, pkCols, 1)
		rows, qErr := a.db.QueryContext(ctx,
			fmt.Sprintf(`SELECT * FROM %s WHERE %s LIMIT 1`, tbl, where),
			coerced...)
		if qErr != nil {
			// Invalid text syntax for UUID/DATE/TIMESTAMPTZ/NUMERIC PK lookup (e.g. searching "abc" on UUID PK)
			// should return empty rows cleanly instead of HTTP 500.
			var pgErr *pgconn.PgError
			if errors.As(qErr, &pgErr) && (pgErr.Code == "22P02" || pgErr.Code == "22007" || pgErr.Code == "22003") {
				return &TablePageResult{Rows: []map[string]any{}, Limit: limit}, nil
			}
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
		var whereParts []string
		var args []any
		nextIdx := 1
		if q.AfterPK != "" {
			if vals, splitErr := SplitPKValue(q.AfterPK, pkCols); splitErr == nil {
				if coerced, ok := CoercePKValues(pkCols, vals, a.cachedPKColTypes(searchCtx, q.TableName)); ok {
					whereParts = append(whereParts, BuildNativePKCursorWhere(quotePGIdent, pgPlaceholder, pkCols, nextIdx))
					args = append(args, coerced...)
					nextIdx += len(coerced)
				}
			}
		}
		searchSQL, searchArgs := BuildSearchWhereClause("postgres", cols, nextIdx, q.Search)
		if searchSQL == "" {
			return &TablePageResult{Rows: []map[string]any{}, Limit: limit}, nil
		}
		whereParts = append(whereParts, searchSQL)
		args = append(args, searchArgs...)
		nextIdx += len(searchArgs)
		args = append(args, limit+1)
		orderBy := BuildNativePKOrderClause(quotePGIdent, pkCols)
		rows, qErr := a.db.QueryContext(searchCtx,
			fmt.Sprintf(`SELECT * FROM %s WHERE %s ORDER BY %s LIMIT $%d`, tbl, strings.Join(whereParts, " AND "), orderBy, nextIdx),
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

	// 3. Normal keyset-paginated browse using native PK index order (zero Sort!).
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

// pgPKWhereWithTypes builds an index-friendly native-typed WHERE predicate purely in memory
// using pre-fetched PK LogicalTypes (safe to call inside an open DB transaction without pool re-entry).
func pgPKWhereWithTypes(pkCols []string, pkVal string, pkTypes map[string]LogicalType) (string, []any, error) {
	return pgPKWhereWithTypesFrom(pkCols, pkVal, pkTypes, 1)
}

func pgPKWhereWithTypesFrom(pkCols []string, pkVal string, pkTypes map[string]LogicalType, firstParam int) (string, []any, error) {
	vals, err := SplitPKValue(pkVal, pkCols)
	if err != nil {
		return "", nil, err
	}
	coerced, ok := CoercePKValues(pkCols, vals, pkTypes)
	conds := make([]string, len(pkCols))
	if !ok {
		coerced = make([]any, len(pkCols))
	}
	for i, col := range pkCols {
		if ok {
			conds[i] = fmt.Sprintf(`"%s" = $%d`, col, firstParam+i)
		} else {
			conds[i] = fmt.Sprintf(`CAST("%s" AS TEXT) = $%d`, col, firstParam+i)
			coerced[i] = vals[i]
		}
	}
	return strings.Join(conds, " AND "), coerced, nil
}

// pgPKWhereTyped builds an index-friendly native-typed WHERE predicate using cached PK LogicalTypes,
// avoiding full-table-scan CAST(pk AS TEXT) on integer/UUID primary keys.
func (a *PostgresAdapter) pgPKWhereTyped(ctx context.Context, tableName string, pkCols []string, pkVal string) (string, []any, error) {
	return pgPKWhereWithTypes(pkCols, pkVal, a.cachedPKColTypes(ctx, tableName))
}

func (a *PostgresAdapter) GetRowByPK(ctx context.Context, tableName string, pkCol string, pkVal string) (map[string]any, error) {
	if err := ValidateIdentifier(tableName); err != nil {
		return nil, err
	}
	pkCols, err := ParsePrimaryKeys(pkCol)
	if err != nil {
		return nil, err
	}
	where, args, err := a.pgPKWhereTyped(ctx, tableName, pkCols, pkVal)
	if err != nil {
		return nil, err
	}
	rows, err := a.db.QueryContext(ctx,
		fmt.Sprintf(`SELECT * FROM %s WHERE %s LIMIT 1`, a.bizTable(tableName), where), args...)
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

const pgAlwaysIdentityKeyPrefix = "\x00pg_always_id:"

func pgNeedsOverridingSystemValue(cols []string, typeMap map[string]string) bool {
	if len(typeMap) == 0 {
		return false
	}
	for _, c := range cols {
		if typeMap[pgAlwaysIdentityKeyPrefix+c] == "ALWAYS" {
			return true
		}
	}
	return false
}

// BuildPostgresUpsertSQL builds a parameterized PostgreSQL INSERT ... ON CONFLICT DO UPDATE statement
// supporting both single ("order_id") and composite ("tenant_id,order_id") primary keys.
func BuildPostgresUpsertSQL(bizSchema, tableName, pkCol string, cols []string) string {
	return buildPostgresUpsertSQL(bizSchema, tableName, pkCol, cols, false)
}

func buildPostgresUpsertSQL(bizSchema, tableName, pkCol string, cols []string, overridingSystem bool) string {
	pkCols, err := ParsePrimaryKeys(pkCol)
	if err != nil {
		pkCols = []string{pkCol}
	}
	pkSet := make(map[string]bool, len(pkCols))
	quotedPKs := make([]string, len(pkCols))
	for i, p := range pkCols {
		pkSet[p] = true
		quotedPKs[i] = fmt.Sprintf(`"%s"`, p)
	}
	conflictTarget := strings.Join(quotedPKs, ", ")

	tbl := qualifyPGIdent(bizSchema, tableName)
	quotedCols := make([]string, len(cols))
	placeholders := make([]string, len(cols))
	updates := make([]string, 0, len(cols))
	for i, c := range cols {
		quotedCols[i] = fmt.Sprintf(`"%s"`, c)
		placeholders[i] = fmt.Sprintf("$%d", i+1)
		if !pkSet[c] {
			updates = append(updates, fmt.Sprintf(`"%s" = EXCLUDED."%s"`, c, c))
		}
	}
	overrideClause := ""
	if overridingSystem {
		overrideClause = " OVERRIDING SYSTEM VALUE"
	}
	if len(updates) > 0 {
		return fmt.Sprintf(`INSERT INTO %s (%s)%s VALUES (%s) ON CONFLICT (%s) DO UPDATE SET %s`,
			tbl, strings.Join(quotedCols, ", "), overrideClause, strings.Join(placeholders, ", "), conflictTarget, strings.Join(updates, ", "))
	}
	return fmt.Sprintf(`INSERT INTO %s (%s)%s VALUES (%s) ON CONFLICT (%s) DO NOTHING`,
		tbl, strings.Join(quotedCols, ", "), overrideClause, strings.Join(placeholders, ", "), conflictTarget)
}

// coercePGValue normalizes JSON-decoded Go values (such as float64 from JSON or 0/1 from MySQL TINYINT)
// to types cleanly accepted by pgx's strict PostgreSQL extended query encoder.
func coercePGValue(val any, pgDataType string) any {
	if val == nil {
		return nil
	}
	dt := strings.ToLower(strings.TrimSpace(pgDataType))
	switch dt {
	case "smallint", "integer", "bigint", "int2", "int4", "int8":
		switch x := val.(type) {
		case json.Number:
			if n, err := x.Int64(); err == nil {
				return n
			}
			return x.String()
		case int32:
			return int64(x)
		case uint:
			if uint64(x) <= math.MaxInt64 {
				return int64(x)
			}
			return strconv.FormatUint(uint64(x), 10)
		case uint64:
			if x <= math.MaxInt64 {
				return int64(x)
			}
			return strconv.FormatUint(x, 10)
		case float64:
			if math.Trunc(x) == x {
				return int64(x)
			}
		case float32:
			f := float64(x)
			if math.Trunc(f) == f {
				return int64(f)
			}
		case string:
			if n, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64); err == nil {
				return n
			}
		case bool:
			if x {
				return int64(1)
			}
			return int64(0)
		}
	case "numeric", "decimal", "real", "double precision", "float4", "float8":
		if x, ok := val.(json.Number); ok {
			return x.String()
		}
	case "bytea":
		if x, ok := val.(string); ok {
			if b, ok := decodeBinaryWireValue(x); ok {
				return b
			}
		}
	case "boolean", "bool":
		switch x := val.(type) {
		case json.Number:
			if i, err := x.Int64(); err == nil {
				return i != 0
			}
		case float64:
			return x != 0
		case int:
			return x != 0
		case int32:
			return x != 0
		case int64:
			return x != 0
		case string:
			switch strings.ToLower(strings.TrimSpace(x)) {
			case "1", "true", "t", "yes":
				return true
			case "0", "false", "f", "no":
				return false
			}
		}
	case "json", "jsonb":
		switch val.(type) {
		case map[string]any, []any:
			if b, err := json.Marshal(val); err == nil {
				return string(b)
			}
		}
	case "text", "character varying", "character", "varchar", "char":
		switch x := val.(type) {
		case json.Number:
			return x.String()
		case float64:
			if math.Trunc(x) == x {
				return strconv.FormatInt(int64(x), 10)
			}
			return strconv.FormatFloat(x, 'f', -1, 64)
		case int64:
			return strconv.FormatInt(x, 10)
		case int32:
			return strconv.FormatInt(int64(x), 10)
		case int:
			return strconv.Itoa(x)
		case uint64:
			return strconv.FormatUint(x, 10)
		case bool:
			if x {
				return "true"
			}
			return "false"
		case map[string]any, []any:
			if b, err := json.Marshal(val); err == nil {
				return string(b)
			}
		}
	}
	if x, ok := val.(json.Number); ok {
		return x.String()
	}
	return val
}

func (a *PostgresAdapter) upsertRowExec(ctx context.Context, exec sqlExecer, tableName, pkCol string, row map[string]any) error {
	if len(row) == 0 {
		return errors.New("cannot upsert empty row")
	}
	cols := make([]string, 0, len(row))
	for c := range row {
		if err := ValidateIdentifier(c); err != nil {
			return err
		}
		cols = append(cols, c)
	}
	sort.Strings(cols)
	typeMap := a.getColumnTypeMapCached(ctx, tableName, cols)
	return a.upsertRowExecWithTypes(ctx, exec, tableName, pkCol, row, cols, typeMap)
}

func (a *PostgresAdapter) upsertRowExecWithTypes(ctx context.Context, exec sqlExecer, tableName, pkCol string, row map[string]any, cols []string, typeMap map[string]string) error {
	if len(row) == 0 {
		return errors.New("cannot upsert empty row")
	}
	if len(cols) == 0 {
		cols = make([]string, 0, len(row))
		for c := range row {
			if err := ValidateIdentifier(c); err != nil {
				return err
			}
			cols = append(cols, c)
		}
		sort.Strings(cols)
	}
	args := make([]any, len(cols))
	for i, c := range cols {
		args[i] = coercePGValue(row[c], typeMap[c])
	}
	q := buildPostgresUpsertSQL(a.bizSchema, tableName, pkCol, cols, pgNeedsOverridingSystemValue(cols, typeMap))
	_, err := exec.ExecContext(ctx, q, args...)
	return err
}

func (a *PostgresAdapter) DirectUpsertRow(ctx context.Context, tableName string, pkCol string, row map[string]any) error {
	if err := ValidateIdentifier(tableName); err != nil {
		return err
	}
	if _, err := ParsePrimaryKeys(pkCol); err != nil {
		return err
	}
	return RetryTransient(ctx, 4, func() error {
		cols := make([]string, 0, len(row))
		for c := range row {
			if err := ValidateIdentifier(c); err != nil {
				return err
			}
			cols = append(cols, c)
		}
		sort.Strings(cols)
		columnTypes := a.getColumnTypeMapCached(ctx, tableName, cols)
		return withLeaderWrite(ctx, a.db, a.sysTable("_sync_leader_lease"), "postgres", func(exec sqlExecer) error {
			return a.upsertRowExecWithTypes(ctx, exec, tableName, pkCol, row, cols, columnTypes)
		})
	})
}

func (a *PostgresAdapter) DirectDeleteRow(ctx context.Context, tableName string, pkCol string, pkVal string) error {
	if err := ValidateIdentifier(tableName); err != nil {
		return err
	}
	pkCols, err := ParsePrimaryKeys(pkCol)
	if err != nil {
		return err
	}
	where, args, err := a.pgPKWhereTyped(ctx, tableName, pkCols, pkVal)
	if err != nil {
		return err
	}
	return RetryTransient(ctx, 4, func() error {
		_, err := execLeaderWrite(ctx, a.db, a.sysTable("_sync_leader_lease"), "postgres", fmt.Sprintf(`DELETE FROM %s WHERE %s`, a.bizTable(tableName), where), args...)
		return err
	})
}

func (a *PostgresAdapter) IsEventApplied(ctx context.Context, eventID string) (bool, error) {
	var dummy int
	err := a.db.QueryRowContext(ctx, fmt.Sprintf(`SELECT 1 FROM %s WHERE event_id = $1`, a.sysTable("_sync_applied_events")), eventID).Scan(&dummy)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func (a *PostgresAdapter) ApplyRemoteEventTx(ctx context.Context, evt model.SyncEvent, action string, finalData map[string]any, newMeta *conflict.RowMeta) (bool, error) {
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

func (a *PostgresAdapter) applyRemoteEventTxOnce(ctx context.Context, evt model.SyncEvent, pkCols []string, action string, finalData map[string]any, newMeta *conflict.RowMeta) (bool, error) {
	// Pre-fetch column/PK metadata BEFORE BeginTx so open transactions NEVER request a second pool connection!
	var pkTypes map[string]LogicalType
	var colTypes map[string]string
	var sortedCols []string
	if action == string(conflict.ActionApplyRemote) || action == string(conflict.ActionApplyMerged) {
		switch evt.Op {
		case model.OpDelete, model.OpRevokeDelete:
			pkTypes = a.cachedPKColTypes(ctx, evt.TableName)
		default:
			if len(finalData) > 0 {
				sortedCols = make([]string, 0, len(finalData))
				for c := range finalData {
					if err := ValidateIdentifier(c); err != nil {
						return false, err
					}
					sortedCols = append(sortedCols, c)
				}
				sort.Strings(sortedCols)
				colTypes = a.getColumnTypeMapCached(ctx, evt.TableName, sortedCols)
			}
		}
	}

	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()

	// Atomic claim in _sync_applied_events FIRST (ON CONFLICT DO NOTHING leverages PK lock so concurrent
	// delivery cleanly returns alreadyApplied=true instead of double-applying or throwing 23505 into DLQ!).
	claimRes, err := tx.ExecContext(ctx, fmt.Sprintf(`
		INSERT INTO %s(event_id, table_name, pk_value, origin_node_id, hlc, status)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (event_id) DO NOTHING`, a.sysTable("_sync_applied_events")),
		evt.EventID, evt.TableName, evt.PKValue, evt.OriginNodeID, evt.HLC.String(), action)
	if err != nil {
		return false, err
	}
	if claimed, _ := claimRes.RowsAffected(); claimed == 0 {
		_ = tx.Rollback()
		tx = nil
		return true, nil
	}

	// Layer-1 Loop Prevention: transaction-local GUC (strictly scoped to this tx; auto-clears on COMMIT/ROLLBACK)
	if _, err := tx.ExecContext(ctx, `SELECT set_config('treesync.applying', '1', true)`); err != nil {
		return false, err
	}

	if action == string(conflict.ActionApplyRemote) || action == string(conflict.ActionApplyMerged) {
		switch evt.Op {
		case model.OpDelete, model.OpRevokeDelete:
			where, args, wErr := pgPKWhereWithTypes(pkCols, evt.PKValue, pkTypes)
			if wErr != nil {
				return false, wErr
			}
			if _, err := tx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM %s WHERE %s`, a.bizTable(evt.TableName), where), args...); err != nil {
				return false, err
			}
		default:
			if len(finalData) > 0 {
				if err := a.upsertRowExecWithTypes(ctx, tx, evt.TableName, evt.PKColumn, finalData, sortedCols, colTypes); err != nil {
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
		tbl := a.sysTable("_sync_row_meta")
		if _, err := tx.ExecContext(ctx, fmt.Sprintf(`
			INSERT INTO %s AS _ts_rm(table_name, pk_value, last_hlc, last_origin_node, last_origin_level, last_origin_priority, last_event_id, owner_node_id, col_stamps_json, is_deleted, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, NOW())
			ON CONFLICT (table_name, pk_value) DO UPDATE SET
				last_hlc = EXCLUDED.last_hlc,
				last_origin_node = EXCLUDED.last_origin_node,
				last_origin_level = EXCLUDED.last_origin_level,
				last_origin_priority = EXCLUDED.last_origin_priority,
				last_event_id = EXCLUDED.last_event_id,
				owner_node_id = CASE WHEN EXCLUDED.owner_node_id != '' THEN EXCLUDED.owner_node_id ELSE _ts_rm.owner_node_id END,
				col_stamps_json = EXCLUDED.col_stamps_json,
				is_deleted = EXCLUDED.is_deleted,
				updated_at = NOW()`, tbl),
			newMeta.TableName, newMeta.PKValue, newMeta.LastHLC.String(),
			newMeta.LastOriginNode, newMeta.LastOriginLevel, newMeta.LastOriginPriority, newMeta.LastEventID,
			newMeta.OwnerNodeID, marshalJSON(newMeta.ColStamps), isDel); err != nil {
			return false, err
		}
	}

	if err := persistClockFloor(ctx, tx, a.sysTable("_sync_config_store"), "postgres", rowMetaClock(evt.HLC, newMeta)); err != nil {
		return false, err
	}
	if err := commitLeaderWrite(ctx, tx, a.sysTable("_sync_leader_lease"), "postgres"); err != nil {
		return false, err
	}
	tx = nil
	return false, nil
}

func (a *PostgresAdapter) MarkEventApplied(ctx context.Context, evt model.SyncEvent, status string) error {
	_, err := execLeaderWrite(ctx, a.db, a.sysTable("_sync_leader_lease"), "postgres", fmt.Sprintf(`
		INSERT INTO %s(event_id, table_name, pk_value, origin_node_id, hlc, status)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (event_id) DO NOTHING`, a.sysTable("_sync_applied_events")),
		evt.EventID, evt.TableName, evt.PKValue, evt.OriginNodeID, evt.HLC.String(), status)
	return err
}

func (a *PostgresAdapter) GetRowMeta(ctx context.Context, tableName, pkVal string) (*conflict.RowMeta, error) {
	var lastHLC, originNode, eventID, ownerNode, colJSON string
	var originLevel, originPriority int
	err := a.db.QueryRowContext(ctx, fmt.Sprintf(`
		SELECT last_hlc, last_origin_node, last_origin_level, COALESCE(last_origin_priority,0), last_event_id, COALESCE(owner_node_id,''), COALESCE(col_stamps_json,'{}')
		FROM %s WHERE table_name = $1 AND pk_value = $2`, a.sysTable("_sync_row_meta")), tableName, pkVal).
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

func (a *PostgresAdapter) UpsertRowMeta(ctx context.Context, meta *conflict.RowMeta) error {
	isDel := 0
	if conflict.IsDeletedRowMeta(meta) {
		isDel = 1
	}
	tbl := a.sysTable("_sync_row_meta")
	return RetryTransient(ctx, 4, func() error {
		_, err := execLeaderWrite(ctx, a.db, a.sysTable("_sync_leader_lease"), "postgres", fmt.Sprintf(`
			INSERT INTO %s AS _ts_rm(table_name, pk_value, last_hlc, last_origin_node, last_origin_level, last_origin_priority, last_event_id, owner_node_id, col_stamps_json, is_deleted, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, NOW())
			ON CONFLICT (table_name, pk_value) DO UPDATE SET
				last_hlc = EXCLUDED.last_hlc,
				last_origin_node = EXCLUDED.last_origin_node,
				last_origin_level = EXCLUDED.last_origin_level,
				last_origin_priority = EXCLUDED.last_origin_priority,
				last_event_id = EXCLUDED.last_event_id,
				owner_node_id = CASE WHEN EXCLUDED.owner_node_id != '' THEN EXCLUDED.owner_node_id ELSE _ts_rm.owner_node_id END,
				col_stamps_json = EXCLUDED.col_stamps_json,
				is_deleted = EXCLUDED.is_deleted,
				updated_at = NOW()`, tbl),
			meta.TableName, meta.PKValue, meta.LastHLC.String(),
			meta.LastOriginNode, meta.LastOriginLevel, meta.LastOriginPriority, meta.LastEventID,
			meta.OwnerNodeID, marshalJSON(meta.ColStamps), isDel)
		return err
	})
}

func (a *PostgresAdapter) AppendOutbox(ctx context.Context, evt *model.SyncEvent) (int64, error) {
	if _, err := a.CommitLocalCaptureBatchTx(ctx, []BatchCaptureItem{{Event: evt}}, 0); err != nil {
		return 0, err
	}
	return evt.SeqID, nil
}

func (a *PostgresAdapter) FetchOutboxAfter(ctx context.Context, afterSeq int64, limit int) ([]model.SyncEvent, error) {
	if limit <= 0 {
		limit = 200
	}
	rows, err := a.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT seq_id, event_id, table_name, op, pk_column, pk_value,
		       owner_node_id, old_owner_node_id, COALESCE(target_nodes_json,''),
		       origin_node_id, origin_level, COALESCE(origin_priority,0), received_from, COALESCE(source_edge_id,''), COALESCE(hops_json,'[]'),
		       hlc_ts, hlc_logical, hlc_node, COALESCE(base_hlc,''),
		       COALESCE(before_json,''), COALESCE(after_json,''), COALESCE(changed_cols_json,'[]'), config_version, created_at
		FROM %s WHERE seq_id > $1 ORDER BY seq_id ASC LIMIT $2`, a.sysTable("_sync_outbox")), afterSeq, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanOutboxRows(rows)
}

func (a *PostgresAdapter) FetchOutboxRange(ctx context.Context, afterSeq, maxSeq int64) ([]model.SyncEvent, error) {
	rows, err := a.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT seq_id, event_id, table_name, op, pk_column, pk_value,
		       owner_node_id, old_owner_node_id, COALESCE(target_nodes_json,''),
		       origin_node_id, origin_level, COALESCE(origin_priority,0), received_from, COALESCE(source_edge_id,''), COALESCE(hops_json,'[]'),
		       hlc_ts, hlc_logical, hlc_node, COALESCE(base_hlc,''),
		       COALESCE(before_json,''), COALESCE(after_json,''), COALESCE(changed_cols_json,'[]'), config_version, created_at
		FROM %s WHERE seq_id > $1 AND seq_id <= $2 ORDER BY seq_id ASC`, a.sysTable("_sync_outbox")), afterSeq, maxSeq)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanOutboxRows(rows)
}

func (a *PostgresAdapter) FetchRecentOutbox(ctx context.Context, limit int) ([]model.SyncEvent, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := a.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT seq_id, event_id, table_name, op, pk_column, pk_value,
		       owner_node_id, old_owner_node_id, COALESCE(target_nodes_json,''),
		       origin_node_id, origin_level, COALESCE(origin_priority,0), received_from, COALESCE(source_edge_id,''), COALESCE(hops_json,'[]'),
		       hlc_ts, hlc_logical, hlc_node, COALESCE(base_hlc,''),
		       COALESCE(before_json,''), COALESCE(after_json,''), COALESCE(changed_cols_json,'[]'), config_version, created_at
		FROM %s ORDER BY seq_id DESC LIMIT $1`, a.sysTable("_sync_outbox")), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanOutboxRows(rows)
}

func (a *PostgresAdapter) MaxOutboxSeq(ctx context.Context) (int64, error) {
	var seq sql.NullInt64
	if err := a.db.QueryRowContext(ctx, fmt.Sprintf(`SELECT MAX(seq_id) FROM %s`, a.sysTable("_sync_outbox"))).Scan(&seq); err != nil {
		return 0, err
	}
	return seq.Int64, nil
}

func (a *PostgresAdapter) CountAppliedEvents(ctx context.Context) (int64, error) {
	var cnt int64
	err := a.db.QueryRowContext(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s`, a.sysTable("_sync_applied_events"))).Scan(&cnt)
	return cnt, err
}

func (a *PostgresAdapter) GetCheckpoint(ctx context.Context, peerID, direction string) (int64, error) {
	var seq int64
	err := a.db.QueryRowContext(ctx, fmt.Sprintf(`SELECT last_seq_id FROM %s WHERE peer_node_id = $1 AND direction = $2`, a.sysTable("_sync_checkpoints")), peerID, direction).Scan(&seq)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return seq, err
}

func (a *PostgresAdapter) SetCheckpoint(ctx context.Context, peerID, direction string, seq int64) error {
	_, err := execLeaderWrite(ctx, a.db, a.sysTable("_sync_leader_lease"), "postgres", fmt.Sprintf(`
		INSERT INTO %s(peer_node_id, direction, last_seq_id, updated_at)
		VALUES ($1, $2, $3, NOW())
		ON CONFLICT (peer_node_id, direction) DO UPDATE SET last_seq_id = EXCLUDED.last_seq_id, updated_at = NOW()`, a.sysTable("_sync_checkpoints")),
		peerID, direction, seq)
	return err
}

func (a *PostgresAdapter) SaveConflict(ctx context.Context, rec model.ConflictRecord) error {
	if rec.CreatedAt.IsZero() {
		rec.CreatedAt = time.Now()
	}
	_, err := execLeaderWrite(ctx, a.db, a.sysTable("_sync_leader_lease"), "postgres", fmt.Sprintf(`
		INSERT INTO %s(
			conflict_id, event_id, table_name, pk_column, pk_value, remote_op, owner_node_id, strategy, status,
			local_json, remote_json, merged_json, local_hlc, remote_hlc, local_node, remote_node, remote_level,
			resolution, summary, created_at, resolved_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21)
		ON CONFLICT (conflict_id) DO UPDATE SET
			event_id = EXCLUDED.event_id,
			table_name = EXCLUDED.table_name,
			pk_column = EXCLUDED.pk_column,
			pk_value = EXCLUDED.pk_value,
			remote_op = EXCLUDED.remote_op,
			owner_node_id = EXCLUDED.owner_node_id,
			strategy = EXCLUDED.strategy,
			status = EXCLUDED.status,
			local_json = EXCLUDED.local_json,
			remote_json = EXCLUDED.remote_json,
			merged_json = EXCLUDED.merged_json,
			local_hlc = EXCLUDED.local_hlc,
			remote_hlc = EXCLUDED.remote_hlc,
			local_node = EXCLUDED.local_node,
			remote_node = EXCLUDED.remote_node,
			remote_level = EXCLUDED.remote_level,
			resolution = EXCLUDED.resolution,
			summary = EXCLUDED.summary,
			created_at = EXCLUDED.created_at,
			resolved_at = EXCLUDED.resolved_at`, a.sysTable("_sync_conflicts")),
		rec.ConflictID, rec.EventID, rec.TableName, rec.PKColumn, rec.PKValue, rec.RemoteOp, rec.OwnerNodeID,
		string(rec.Strategy), rec.Status,
		marshalJSON(rec.LocalData), marshalJSON(rec.RemoteData), marshalJSON(rec.MergedData),
		rec.LocalHLC, rec.RemoteHLC, rec.LocalNode, rec.RemoteNode, rec.RemoteLevel,
		rec.Resolution, rec.Summary, rec.CreatedAt, rec.ResolvedAt)
	return err
}

func (a *PostgresAdapter) ListConflicts(ctx context.Context, status string, limit int) ([]model.ConflictRecord, error) {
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
			FROM %s WHERE status = $1 ORDER BY created_at DESC LIMIT $2`, a.sysTable("_sync_conflicts")), status, limit)
	} else {
		rows, err = a.db.QueryContext(ctx, fmt.Sprintf(`
			SELECT conflict_id, event_id, table_name, pk_column, pk_value, COALESCE(remote_op,''), owner_node_id, strategy, status,
			       COALESCE(local_json,''), COALESCE(remote_json,''), COALESCE(merged_json,''),
			       local_hlc, remote_hlc, local_node, remote_node, remote_level,
			       resolution, COALESCE(summary,''), created_at, resolved_at
			FROM %s ORDER BY created_at DESC LIMIT $1`, a.sysTable("_sync_conflicts")), limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanConflictRows(rows)
}

func (a *PostgresAdapter) GetConflict(ctx context.Context, conflictID string) (*model.ConflictRecord, error) {
	rows, err := a.db.QueryContext(ctx, fmt.Sprintf(`
		SELECT conflict_id, event_id, table_name, pk_column, pk_value, COALESCE(remote_op,''), owner_node_id, strategy, status,
		       COALESCE(local_json,''), COALESCE(remote_json,''), COALESCE(merged_json,''),
		       local_hlc, remote_hlc, local_node, remote_node, remote_level,
		       resolution, COALESCE(summary,''), created_at, resolved_at
		FROM %s WHERE conflict_id = $1 LIMIT 1`, a.sysTable("_sync_conflicts")), conflictID)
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

func (a *PostgresAdapter) UpdateConflictResolution(ctx context.Context, conflictID, status, resolution string, mergedData map[string]any) error {
	_, err := execLeaderWrite(ctx, a.db, a.sysTable("_sync_leader_lease"), "postgres", fmt.Sprintf(`
		UPDATE %s SET status = $1, resolution = $2, merged_json = $3, resolved_at = NOW()
		WHERE conflict_id = $4`, a.sysTable("_sync_conflicts")), status, resolution, marshalJSON(mergedData), conflictID)
	return err
}

func (a *PostgresAdapter) CountPendingConflicts(ctx context.Context) (int64, error) {
	var cnt int64
	err := a.db.QueryRowContext(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s WHERE status = 'PENDING'`, a.sysTable("_sync_conflicts"))).Scan(&cnt)
	return cnt, err
}

func (a *PostgresAdapter) SaveDLQ(ctx context.Context, rec model.DLQRecord) error {
	if rec.CreatedAt.IsZero() {
		rec.CreatedAt = time.Now()
	}
	_, err := execLeaderWrite(ctx, a.db, a.sysTable("_sync_leader_lease"), "postgres", fmt.Sprintf(`
		INSERT INTO %s(dlq_id, event_id, table_name, pk_value, payload_json, error_msg, retry_count, status, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (dlq_id) DO UPDATE SET
			event_id = EXCLUDED.event_id,
			table_name = EXCLUDED.table_name,
			pk_value = EXCLUDED.pk_value,
			payload_json = EXCLUDED.payload_json,
			error_msg = EXCLUDED.error_msg,
			retry_count = EXCLUDED.retry_count,
			status = EXCLUDED.status,
			created_at = EXCLUDED.created_at`, a.sysTable("_sync_dlq")),
		rec.DLQID, rec.EventID, rec.TableName, rec.PKValue, marshalJSON(rec.Payload), rec.ErrorMsg, rec.RetryCount, rec.Status, rec.CreatedAt)
	return err
}

func (a *PostgresAdapter) ListDLQ(ctx context.Context, status string, limit int) ([]model.DLQRecord, error) {
	if limit <= 0 {
		limit = 100
	}
	var (
		rows *sql.Rows
		err  error
	)
	if status != "" && status != "ALL" {
		rows, err = a.db.QueryContext(ctx, fmt.Sprintf(`SELECT dlq_id, event_id, table_name, pk_value, payload_json, error_msg, retry_count, status, created_at FROM %s WHERE status = $1 ORDER BY created_at DESC LIMIT $2`, a.sysTable("_sync_dlq")), status, limit)
	} else {
		rows, err = a.db.QueryContext(ctx, fmt.Sprintf(`SELECT dlq_id, event_id, table_name, pk_value, payload_json, error_msg, retry_count, status, created_at FROM %s ORDER BY created_at DESC LIMIT $1`, a.sysTable("_sync_dlq")), limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanDLQRows(rows)
}

func (a *PostgresAdapter) GetDLQ(ctx context.Context, dlqID string) (*model.DLQRecord, error) {
	rows, err := a.db.QueryContext(ctx, fmt.Sprintf(`SELECT dlq_id, event_id, table_name, pk_value, payload_json, error_msg, retry_count, status, created_at FROM %s WHERE dlq_id = $1 LIMIT 1`, a.sysTable("_sync_dlq")), dlqID)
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

func (a *PostgresAdapter) UpdateDLQStatus(ctx context.Context, dlqID, status string, retryCount int, errMsg string) error {
	_, err := execLeaderWrite(ctx, a.db, a.sysTable("_sync_leader_lease"), "postgres", fmt.Sprintf(`UPDATE %s SET status = $1, retry_count = $2, error_msg = $3 WHERE dlq_id = $4`, a.sysTable("_sync_dlq")), status, retryCount, errMsg, dlqID)
	return err
}

func (a *PostgresAdapter) CountPendingDLQ(ctx context.Context) (int64, error) {
	var cnt int64
	err := a.db.QueryRowContext(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s WHERE status = 'PENDING'`, a.sysTable("_sync_dlq"))).Scan(&cnt)
	return cnt, err
}

func (a *PostgresAdapter) SaveConfig(ctx context.Context, key string, version int64, payload []byte) error {
	_, err := execLeaderWrite(ctx, a.db, a.sysTable("_sync_leader_lease"), "postgres", fmt.Sprintf(`
		INSERT INTO %s(config_key, version, payload_json, updated_at)
		VALUES ($1, $2, $3, NOW())
		ON CONFLICT (config_key) DO UPDATE SET version = EXCLUDED.version, payload_json = EXCLUDED.payload_json, updated_at = NOW()`, a.sysTable("_sync_config_store")),
		key, version, string(payload))
	return err
}

func (a *PostgresAdapter) LoadConfig(ctx context.Context, key string) (int64, []byte, bool, error) {
	var version int64
	var payload string
	err := a.db.QueryRowContext(ctx, fmt.Sprintf(`SELECT version, payload_json FROM %s WHERE config_key = $1`, a.sysTable("_sync_config_store")), key).Scan(&version, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil, false, nil
	}
	if err != nil {
		return 0, nil, false, err
	}
	return version, []byte(payload), true, nil
}

var _ ExtendedPruneAdapter = (*PostgresAdapter)(nil)

func (a *PostgresAdapter) pgExecChunkedDelete(ctx context.Context, chunkSize int, query string, args ...any) (int64, error) {
	var total int64
	fullArgs := append(append([]any(nil), args...), chunkSize)
	for {
		if ctx.Err() != nil {
			return total, ctx.Err()
		}
		var n int64
		err := RetryTransient(ctx, 3, func() error {
			res, execErr := execLeaderWrite(ctx, a.db, a.sysTable("_sync_leader_lease"), "postgres", query, fullArgs...)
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

// PruneSidecar performs ctid-chunked anti-lock cleanup across all bounded sidecar history & tombstone tables.
func (a *PostgresAdapter) PruneSidecar(ctx context.Context, policy SidecarPrunePolicy) (SidecarPruneReport, error) {
	var rep SidecarPruneReport
	chunk := normalizeGCChunkSize(policy.ChunkSize)

	if policy.MaxOutboxSeq > 0 && !policy.OutboxBefore.IsZero() {
		n, err := pruneOutbox(ctx, a.db, "postgres", a.sysTable("_sync_leader_lease"), a.sysTable("_sync_outbox"), a.sysTable("_sync_config_store"),
			policy.OutboxBefore, min(chunk, DefaultGCChunkSize), false, policy)
		rep.OutboxDeleted += n
		if err != nil {
			return rep, err
		}
	}
	if !policy.ForceOutboxBefore.IsZero() {
		n, err := pruneOutbox(ctx, a.db, "postgres", a.sysTable("_sync_leader_lease"), a.sysTable("_sync_outbox"), a.sysTable("_sync_config_store"),
			policy.ForceOutboxBefore, min(chunk, 500), true, policy)
		rep.OutboxDeleted += n
		if err != nil {
			return rep, err
		}
	}
	if !policy.AppliedBefore.IsZero() {
		tbl := a.sysTable("_sync_applied_events")
		n, err := a.pgExecChunkedDelete(ctx, chunk,
			fmt.Sprintf(`DELETE FROM %s WHERE ctid IN (SELECT ctid FROM %s WHERE applied_at < $1 LIMIT $2)`, tbl, tbl),
			policy.AppliedBefore)
		if err != nil {
			return rep, err
		}
		rep.AppliedDeleted = n
	}
	if !policy.ConflictBefore.IsZero() {
		tbl := a.sysTable("_sync_conflicts")
		n, err := a.pgExecChunkedDelete(ctx, chunk,
			fmt.Sprintf(`DELETE FROM %s WHERE ctid IN (SELECT ctid FROM %s WHERE status IN ('AUTO_RESOLVED', 'RESOLVED') AND ((resolved_at IS NOT NULL AND resolved_at < $1) OR (resolved_at IS NULL AND created_at < $1)) LIMIT $2)`, tbl, tbl),
			policy.ConflictBefore)
		if err != nil {
			return rep, err
		}
		rep.ConflictsDeleted = n
	}
	if !policy.DLQBefore.IsZero() {
		tbl := a.sysTable("_sync_dlq")
		n, err := a.pgExecChunkedDelete(ctx, chunk,
			fmt.Sprintf(`DELETE FROM %s WHERE ctid IN (SELECT ctid FROM %s WHERE status IN ('RETRIED', 'DISMISSED') AND created_at < $1 LIMIT $2)`, tbl, tbl),
			policy.DLQBefore)
		if err != nil {
			return rep, err
		}
		rep.DLQDeleted = n
	}
	if !policy.TombstoneBefore.IsZero() {
		tbl := a.sysTable("_sync_row_meta")
		// Uses composite index idx_sync_row_meta_deleted_updated(is_deleted, updated_at) -> ZERO LIKE scan on active rows!
		n, err := a.pgExecChunkedDelete(ctx, chunk,
			fmt.Sprintf(`DELETE FROM %s WHERE ctid IN (SELECT ctid FROM %s WHERE is_deleted = 1 AND updated_at < $1 LIMIT $2)`, tbl, tbl),
			policy.TombstoneBefore)
		if err != nil {
			return rep, err
		}
		rep.TombstonesDeleted = n
	}

	_ = a.db.QueryRowContext(ctx, fmt.Sprintf(`SELECT COUNT(*) FROM %s`, a.sysTable("_sync_outbox"))).Scan(&rep.OutboxBacklogRows)
	return rep, nil
}

var _ LeaseStoreAdapter = (*PostgresAdapter)(nil)

func (a *PostgresAdapter) PingDB(ctx context.Context) error {
	return a.db.PingContext(ctx)
}

func (a *PostgresAdapter) TryAcquireOrRenewLeaseAt(ctx context.Context, leaseKey, holderID string, nowMs, ttlMs int64) (bool, int64, error) {
	tbl := a.sysTable("_sync_leader_lease")
	var (
		acquired bool
		term     int64
	)
	err := RetryTransient(ctx, 3, func() error {
		var qErr error
		if nowMs <= 0 {
			// Compute database clock_timestamp() atomically inside the single UPSERT statement
			// so a slow network/GC pause between SELECT and INSERT can never race lease expiry!
			// Treat as same-term renewal ONLY when holder matches AND lease is unexpired; expired
			// same-holder re-acquisition increments fencing_term to keep zombie epoch writes fenced.
			qErr = a.db.QueryRowContext(ctx, fmt.Sprintf(`
				INSERT INTO %s(lease_key, holder_id, fencing_term, expires_at_ms, updated_at)
				VALUES ($1, $2, 1, CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT) + $3, NOW())
				ON CONFLICT (lease_key) DO UPDATE SET
					fencing_term = CASE
						WHEN %s.holder_id = EXCLUDED.holder_id AND %s.expires_at_ms > CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT)
						THEN %s.fencing_term ELSE %s.fencing_term + 1 END,
					holder_id = EXCLUDED.holder_id,
					expires_at_ms = CASE
						WHEN %s.holder_id = EXCLUDED.holder_id AND %s.expires_at_ms > CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT)
						THEN GREATEST(%s.expires_at_ms, CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT) + $3)
						ELSE CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT) + $3 END,
					updated_at = NOW()
				WHERE (%s.holder_id = EXCLUDED.holder_id
				   OR %s.holder_id = ''
				   OR %s.expires_at_ms <= CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT))
				  AND ((%s.holder_id = EXCLUDED.holder_id AND %s.expires_at_ms > CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT)) OR %s.fencing_term < $4)
				RETURNING fencing_term`, tbl, tbl, tbl, tbl, tbl, tbl, tbl, tbl, tbl, tbl, tbl, tbl, tbl, tbl),
				leaseKey, holderID, ttlMs, int64(math.MaxInt64)).Scan(&term)
		} else {
			expiresAt := nowMs + ttlMs
			qErr = a.db.QueryRowContext(ctx, fmt.Sprintf(`
				INSERT INTO %s(lease_key, holder_id, fencing_term, expires_at_ms, updated_at)
				VALUES ($1, $2, 1, $3, NOW())
				ON CONFLICT (lease_key) DO UPDATE SET
					fencing_term = CASE
						WHEN %s.holder_id = EXCLUDED.holder_id AND %s.expires_at_ms > $4
						THEN %s.fencing_term ELSE %s.fencing_term + 1 END,
					holder_id = EXCLUDED.holder_id,
					expires_at_ms = CASE
						WHEN %s.holder_id = EXCLUDED.holder_id AND %s.expires_at_ms > $4
						THEN GREATEST(%s.expires_at_ms, EXCLUDED.expires_at_ms)
						ELSE EXCLUDED.expires_at_ms END,
					updated_at = NOW()
				WHERE (%s.holder_id = EXCLUDED.holder_id
				   OR %s.holder_id = ''
				   OR %s.expires_at_ms <= $4)
				  AND ((%s.holder_id = EXCLUDED.holder_id AND %s.expires_at_ms > $4) OR %s.fencing_term < $5)
				RETURNING fencing_term`, tbl, tbl, tbl, tbl, tbl, tbl, tbl, tbl, tbl, tbl, tbl, tbl, tbl, tbl),
				leaseKey, holderID, expiresAt, nowMs, int64(math.MaxInt64)).Scan(&term)
		}
		if errors.Is(qErr, sql.ErrNoRows) {
			acquired = false
			term = 0
			return nil
		}
		if qErr != nil {
			return qErr
		}
		acquired = true
		return nil
	})
	return acquired, term, err
}

func (a *PostgresAdapter) ReleaseLease(ctx context.Context, leaseKey, holderID string) error {
	return RetryTransient(ctx, 3, func() error {
		_, err := a.db.ExecContext(ctx, fmt.Sprintf(`
			UPDATE %s SET holder_id = '', expires_at_ms = 0, updated_at = NOW()
			WHERE lease_key = $1 AND holder_id = $2`, a.sysTable("_sync_leader_lease")), leaseKey, holderID)
		return err
	})
}

func (a *PostgresAdapter) PruneHistory(ctx context.Context, maxOutboxSeq int64, outboxBefore, appliedBefore time.Time) (int64, int64, error) {
	rep, err := a.PruneSidecar(ctx, SidecarPrunePolicy{
		MaxOutboxSeq:  maxOutboxSeq,
		OutboxBefore:  outboxBefore,
		AppliedBefore: appliedBefore,
	})
	return rep.OutboxDeleted, rep.AppliedDeleted, err
}
