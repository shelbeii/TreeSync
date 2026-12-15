package server

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/treesync/treesync/internal/model"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/storage"
	"github.com/treesync/treesync/internal/topology"
	"gopkg.in/yaml.v3"
)

// TLSConfig configures optional TLS/mTLS for Data Plane and Control Plane listeners and peer clients.
// Completely optional (disabled by default) so existing HTTP deployments require zero changes.
type TLSConfig struct {
	Enabled            bool   `yaml:"enabled" json:"enabled"`
	CertFile           string `yaml:"cert_file" json:"cert_file"`
	KeyFile            string `yaml:"key_file" json:"key_file"`
	CAFile             string `yaml:"ca_file" json:"ca_file"`
	ClientAuth         bool   `yaml:"client_auth" json:"client_auth"`                   // Require & verify peer client certs (mTLS)
	VerifyPeerIdentity bool   `yaml:"verify_peer_identity" json:"verify_peer_identity"` // Bind mTLS cert CN/SAN to X-TreeSync-Node header
	InsecureSkipVerify bool   `yaml:"insecure_skip_verify" json:"insecure_skip_verify"`
}

// BuildTLSConfigs constructs server and client *tls.Config instances when TLS is enabled.
// Returns (nil, nil, nil) when Enabled is false.
func (c TLSConfig) BuildTLSConfigs() (serverTLS, clientTLS *tls.Config, err error) {
	if c.VerifyPeerIdentity && (!c.Enabled || !c.ClientAuth) {
		return nil, nil, fmt.Errorf("tls.verify_peer_identity requires both tls.enabled=true and tls.client_auth=true")
	}
	if !c.Enabled {
		return nil, nil, nil
	}
	if strings.TrimSpace(c.CertFile) == "" || strings.TrimSpace(c.KeyFile) == "" {
		return nil, nil, fmt.Errorf("tls.enabled requires both tls.cert_file and tls.key_file")
	}
	cert, err := tls.LoadX509KeyPair(strings.TrimSpace(c.CertFile), strings.TrimSpace(c.KeyFile))
	if err != nil {
		return nil, nil, fmt.Errorf("load tls keypair: %w", err)
	}
	var caPool *x509.CertPool
	if strings.TrimSpace(c.CAFile) != "" {
		caPEM, err := os.ReadFile(strings.TrimSpace(c.CAFile))
		if err != nil {
			return nil, nil, fmt.Errorf("read tls ca_file: %w", err)
		}
		caPool = x509.NewCertPool()
		if !caPool.AppendCertsFromPEM(caPEM) {
			return nil, nil, fmt.Errorf("parse tls ca_file %q: no valid PEM certificates", c.CAFile)
		}
	}

	serverTLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
	}
	if c.ClientAuth {
		if caPool == nil {
			return nil, nil, fmt.Errorf("tls.client_auth (mTLS) requires tls.ca_file")
		}
		serverTLS.ClientCAs = caPool
		serverTLS.ClientAuth = tls.RequireAndVerifyClientCert
	}

	clientTLS = &tls.Config{
		MinVersion:         tls.VersionTLS12,
		Certificates:       []tls.Certificate{cert},
		RootCAs:            caPool,
		InsecureSkipVerify: c.InsecureSkipVerify,
	}
	return serverTLS, clientTLS, nil
}

// RuntimeTuning exposes optional production performance, resilience, GC, and auto-reconciliation knobs.
// All fields default to safe production values when omitted from YAML.
type RuntimeTuning struct {
	BatchSize                int    `yaml:"batch_size" json:"batch_size"`
	MaxBatchesPerCycle       int    `yaml:"max_batches_per_cycle" json:"max_batches_per_cycle"`
	MaxConcurrency           int    `yaml:"max_concurrency" json:"max_concurrency"`
	FailoverThreshold        int    `yaml:"failover_threshold" json:"failover_threshold"`
	CircuitBaseBackoffMS     int    `yaml:"circuit_base_backoff_ms" json:"circuit_base_backoff_ms"`
	CircuitMaxBackoffMS      int    `yaml:"circuit_max_backoff_ms" json:"circuit_max_backoff_ms"`
	DBMaxOpenConns           int    `yaml:"db_max_open_conns" json:"db_max_open_conns"`
	DBMaxIdleConns           int    `yaml:"db_max_idle_conns" json:"db_max_idle_conns"`
	OutboxRetentionDays      int    `yaml:"outbox_retention_days" json:"outbox_retention_days"`
	OutboxMaxRetentionDays   int    `yaml:"outbox_max_retention_days" json:"outbox_max_retention_days"`
	OutboxWarnRows           int    `yaml:"outbox_warn_rows" json:"outbox_warn_rows"`
	OutboxWarnAgeSec         int    `yaml:"outbox_warn_age_sec" json:"outbox_warn_age_sec"`
	SidecarMinFreeMB         int    `yaml:"sidecar_min_free_mb" json:"sidecar_min_free_mb"`
	SidecarCapacityPath      string `yaml:"sidecar_capacity_path" json:"sidecar_capacity_path"`
	RepairJobMaxMB           int    `yaml:"repair_job_max_mb" json:"repair_job_max_mb"`
	RepairNodeMaxMB          int    `yaml:"repair_node_max_mb" json:"repair_node_max_mb"`
	RepairTempJobMaxMB       int    `yaml:"repair_temp_job_max_mb" json:"repair_temp_job_max_mb"`
	RepairTempNodeMaxMB      int    `yaml:"repair_temp_node_max_mb" json:"repair_temp_node_max_mb"`
	RepairTempDir            string `yaml:"repair_temp_dir" json:"repair_temp_dir"`
	RepairReceiptKeepSec     int    `yaml:"repair_receipt_keep_sec" json:"repair_receipt_keep_sec"`
	AppliedRetentionDays     int    `yaml:"applied_retention_days" json:"applied_retention_days"`
	ConflictRetentionDays    int    `yaml:"conflict_retention_days" json:"conflict_retention_days"`
	DLQRetentionDays         int    `yaml:"dlq_retention_days" json:"dlq_retention_days"`
	RowMetaTombstoneDays     int    `yaml:"row_meta_tombstone_days" json:"row_meta_tombstone_days"`
	GCChunkSize              int    `yaml:"gc_chunk_size" json:"gc_chunk_size"`
	GCIntervalSec            int    `yaml:"gc_interval_sec" json:"gc_interval_sec"`
	SchemaWatchIntervalSec   int    `yaml:"schema_watch_interval_sec" json:"schema_watch_interval_sec"`
	AutoReconcileIntervalSec int    `yaml:"auto_reconcile_interval_sec" json:"auto_reconcile_interval_sec"`
	AutoReconcileRepair      bool   `yaml:"auto_reconcile_repair" json:"auto_reconcile_repair"`
	MaxHTTPBodyMB            int    `yaml:"max_http_body_mb" json:"max_http_body_mb"`
	ApplyShards              int    `yaml:"apply_shards" json:"apply_shards"`
	EnableLeaderLease        bool   `yaml:"enable_leader_lease" json:"enable_leader_lease"`
	LeaseTTLSec              int    `yaml:"lease_ttl_sec" json:"lease_ttl_sec"`
	AdminWriteMaxSkewSec     int    `yaml:"admin_write_max_skew_sec" json:"admin_write_max_skew_sec"`
	AdminWriteAllowLegacy    bool   `yaml:"admin_write_allow_legacy" json:"admin_write_allow_legacy"`
}

// DefaultRuntimeTuning returns battle-tested production defaults.
func DefaultRuntimeTuning() RuntimeTuning {
	return RuntimeTuning{
		BatchSize:                500,
		MaxBatchesPerCycle:       20,
		MaxConcurrency:           16,
		FailoverThreshold:        2,
		CircuitBaseBackoffMS:     2000,
		CircuitMaxBackoffMS:      30000,
		DBMaxOpenConns:           50,
		DBMaxIdleConns:           15,
		OutboxRetentionDays:      7,
		OutboxMaxRetentionDays:   0, // 0 = strict zero-loss; set > 0 (e.g. 90) to cap permanently dead zombie-peer backlog
		OutboxWarnRows:           50000,
		OutboxWarnAgeSec:         3600,
		SidecarMinFreeMB:         128,
		RepairJobMaxMB:           512,
		RepairNodeMaxMB:          4096,
		RepairTempJobMaxMB:       1024,
		RepairTempNodeMaxMB:      8192,
		RepairReceiptKeepSec:     7 * 24 * 3600,
		AppliedRetentionDays:     30,
		ConflictRetentionDays:    30,
		DLQRetentionDays:         30,
		RowMetaTombstoneDays:     30,
		GCChunkSize:              5000,
		GCIntervalSec:            3600,
		SchemaWatchIntervalSec:   30,
		AutoReconcileIntervalSec: 0,
		AutoReconcileRepair:      false,
		MaxHTTPBodyMB:            32,
		ApplyShards:              8,
		EnableLeaderLease:        false,
		LeaseTTLSec:              15,
		AdminWriteMaxSkewSec:     300,
	}
}

// Normalize fills unset tuning values with production defaults.
func (t *RuntimeTuning) Normalize() {
	def := DefaultRuntimeTuning()
	if t.BatchSize <= 0 {
		t.BatchSize = def.BatchSize
	}
	if t.MaxBatchesPerCycle <= 0 {
		t.MaxBatchesPerCycle = def.MaxBatchesPerCycle
	}
	if t.MaxConcurrency <= 0 {
		t.MaxConcurrency = def.MaxConcurrency
	}
	if t.FailoverThreshold <= 0 {
		t.FailoverThreshold = def.FailoverThreshold
	}
	if t.CircuitBaseBackoffMS <= 0 {
		t.CircuitBaseBackoffMS = def.CircuitBaseBackoffMS
	}
	if t.CircuitMaxBackoffMS <= 0 {
		t.CircuitMaxBackoffMS = def.CircuitMaxBackoffMS
	}
	if t.CircuitMaxBackoffMS < t.CircuitBaseBackoffMS {
		t.CircuitMaxBackoffMS = t.CircuitBaseBackoffMS
	}
	if t.DBMaxOpenConns <= 0 {
		t.DBMaxOpenConns = def.DBMaxOpenConns
	}
	if t.DBMaxIdleConns <= 0 {
		t.DBMaxIdleConns = def.DBMaxIdleConns
	}
	if t.DBMaxIdleConns > t.DBMaxOpenConns {
		t.DBMaxIdleConns = t.DBMaxOpenConns
	}
	if t.OutboxRetentionDays <= 0 {
		t.OutboxRetentionDays = def.OutboxRetentionDays
	}
	if t.OutboxMaxRetentionDays < 0 {
		t.OutboxMaxRetentionDays = 0
	}
	if t.OutboxWarnRows <= 0 {
		t.OutboxWarnRows = def.OutboxWarnRows
	}
	if t.OutboxWarnAgeSec <= 0 {
		t.OutboxWarnAgeSec = def.OutboxWarnAgeSec
	}
	if t.SidecarMinFreeMB <= 0 {
		t.SidecarMinFreeMB = def.SidecarMinFreeMB
	}
	for _, quota := range []struct {
		actual   *int
		fallback int
	}{
		{&t.RepairJobMaxMB, def.RepairJobMaxMB}, {&t.RepairNodeMaxMB, def.RepairNodeMaxMB},
		{&t.RepairTempJobMaxMB, def.RepairTempJobMaxMB}, {&t.RepairTempNodeMaxMB, def.RepairTempNodeMaxMB},
		{&t.RepairReceiptKeepSec, def.RepairReceiptKeepSec},
	} {
		if *quota.actual <= 0 {
			*quota.actual = quota.fallback
		}
		*quota.actual = min(*quota.actual, 1<<30)
	}
	if t.AppliedRetentionDays <= 0 {
		t.AppliedRetentionDays = def.AppliedRetentionDays
	}
	if t.ConflictRetentionDays <= 0 {
		t.ConflictRetentionDays = def.ConflictRetentionDays
	}
	if t.DLQRetentionDays <= 0 {
		t.DLQRetentionDays = def.DLQRetentionDays
	}
	if t.RowMetaTombstoneDays <= 0 {
		t.RowMetaTombstoneDays = def.RowMetaTombstoneDays
	}
	if t.GCChunkSize <= 0 {
		t.GCChunkSize = def.GCChunkSize
	} else if t.GCChunkSize > 50000 {
		t.GCChunkSize = 50000
	}
	if t.GCIntervalSec <= 0 {
		t.GCIntervalSec = def.GCIntervalSec
	}
	if t.SchemaWatchIntervalSec <= 0 {
		t.SchemaWatchIntervalSec = def.SchemaWatchIntervalSec
	}
	if t.MaxHTTPBodyMB <= 0 {
		t.MaxHTTPBodyMB = def.MaxHTTPBodyMB
	} else if t.MaxHTTPBodyMB > 512 {
		t.MaxHTTPBodyMB = 512
	}
	if t.ApplyShards <= 0 {
		t.ApplyShards = def.ApplyShards
	} else if t.ApplyShards > 64 {
		t.ApplyShards = 64
	}
	if t.MaxConcurrency > 256 {
		t.MaxConcurrency = 256
	}
	if t.LeaseTTLSec <= 0 {
		t.LeaseTTLSec = def.LeaseTTLSec
	} else if t.LeaseTTLSec < 3 {
		t.LeaseTTLSec = 3
	}
	if t.AdminWriteMaxSkewSec <= 0 {
		t.AdminWriteMaxSkewSec = def.AdminWriteMaxSkewSec
	} else if t.AdminWriteMaxSkewSec < 30 {
		t.AdminWriteMaxSkewSec = 30
	} else if t.AdminWriteMaxSkewSec > 3600 {
		t.AdminWriteMaxSkewSec = 3600
	}
}

// NodeFileConfig is the production YAML configuration schema for `treesync serve --config node.yaml`.
type NodeFileConfig struct {
	NodeID                      string            `yaml:"node_id"`
	BinlogRecoveryWatermarkPath string            `yaml:"binlog_recovery_watermark_path,omitempty"`
	MySQLBinlogGTIDEventKeys    bool              `yaml:"mysql_binlog_gtid_event_keys,omitempty"`
	ListenAddr                  string            `yaml:"listen_addr"`                 // Data plane bind address, e.g., ":27310"
	ConsoleAddr                 string            `yaml:"console_addr"`                // Optional Control Plane API bind address, e.g., ":27320"
	ClusterSecret               string            `yaml:"cluster_secret"`              // Shared HMAC-SHA256 secret across nodes
	PreviousClusterSecret       string            `yaml:"previous_cluster_secret"`     // Optional previous HMAC secret accepted during rolling zero-downtime key rotation
	AllowInsecureEmptySecret    bool              `yaml:"allow_insecure_empty_secret"` // Opt-in override only for air-gapped local testing
	ConsoleToken                string            `yaml:"console_token"`               // DEPRECATED & ignored: Control Plane now uses sidecar DB account login
	ConsoleReadOnlyToken        string            `yaml:"console_readonly_token"`      // DEPRECATED & ignored: Control Plane now uses sidecar DB account login
	ConsoleAdminUsername        string            `yaml:"console_admin_username"`      // Optional initial admin username (default "admin")
	ConsoleAdminPassword        string            `yaml:"console_admin_password"`      // Optional initial admin password (default "Admin@123", first-login change required)
	ConsoleSessionTTLHours      int               `yaml:"console_session_ttl_hours"`   // Optional login session TTL in hours (default 24, max 720)
	ConsoleMetricsToken         string            `yaml:"console_metrics_token"`       // Optional dedicated Prometheus /metrics-only Bearer token
	CORSAllowedOrigins          []string          `yaml:"cors_allowed_origins"`        // Optional CORS origin allowlist (empty = "*")
	EnableDemoEndpoints         bool              `yaml:"enable_demo_endpoints"`       // Default false in `serve`; enables /workbench/inject-drift & /simulate-conflict
	ConfigVersion               int64             `yaml:"config_version"`              // Optional initial YAML config version (default 1)
	EnforceFirewall             bool              `yaml:"enforce_firewall"`            // Enforce asymmetric firewall guard
	SyncIntervalMS              int               `yaml:"sync_interval_ms"`            // Sync loop interval in ms (default 1500)
	TLS                         TLSConfig         `yaml:"tls,omitempty"`               // Optional TLS/mTLS for Data Plane & Control Plane
	Tuning                      RuntimeTuning     `yaml:"tuning,omitempty"`            // Optional performance, resilience & GC tuning
	Nodes                       []*topology.Node  `yaml:"nodes"`                       // Full tree topology nodes
	Rules                       []*rules.SyncRule `yaml:"rules"`                       // Selective table/column/row sync rules
}

var (
	bracedEnvRe          = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}`)
	consoleAdminUserRe   = regexp.MustCompile(`^[a-zA-Z0-9._-]{3,64}$`)
)

// expandBracedEnv expands ONLY explicit `${VAR}` and `${VAR:-default}` placeholders.
// Unlike os.ExpandEnv, literal `$` characters inside DB passwords (e.g. `Pass$123!`) are preserved untouched,
// and missing required `${VAR}` references fail fast with a clear startup error instead of expanding to "".
func expandBracedEnv(raw string) (string, error) {
	var missing []string
	out := bracedEnvRe.ReplaceAllStringFunc(raw, func(match string) string {
		sub := bracedEnvRe.FindStringSubmatch(match)
		if len(sub) < 2 {
			return match
		}
		name := sub[1]
		hasDefault := strings.Contains(match, ":-")
		defVal := ""
		if len(sub) >= 3 {
			defVal = sub[2]
		}
		if val, ok := os.LookupEnv(name); ok {
			return val
		}
		if hasDefault {
			return defVal
		}
		missing = append(missing, name)
		return match
	})
	if len(missing) > 0 {
		return "", fmt.Errorf("unset environment variable(s) referenced in config: %s (set them or provide defaults via ${VAR:-default})", strings.Join(missing, ", "))
	}
	return out, nil
}

// LoadNodeFileConfig reads and validates a YAML node configuration file.
// Explicit `${VAR}` / `${VAR:-default}` placeholders are expanded cleanly without corrupting literal `$` in passwords.
func LoadNodeFileConfig(path string) (*NodeFileConfig, *model.ClusterConfig, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, fmt.Errorf("read config %s: %w", path, err)
	}
	expanded, err := expandBracedEnv(string(raw))
	if err != nil {
		return nil, nil, fmt.Errorf("expand env in %s: %w", path, err)
	}
	var fc NodeFileConfig
	if err := yaml.Unmarshal([]byte(expanded), &fc); err != nil {
		return nil, nil, fmt.Errorf("parse yaml %s: %w", path, err)
	}
	if fc.NodeID == "" {
		return nil, nil, fmt.Errorf("node_id is required in %s", path)
	}
	fc.ConsoleToken = strings.TrimSpace(fc.ConsoleToken)
	fc.ConsoleReadOnlyToken = strings.TrimSpace(fc.ConsoleReadOnlyToken)
	fc.ConsoleAdminUsername = strings.ToLower(strings.TrimSpace(fc.ConsoleAdminUsername))
	fc.ConsoleMetricsToken = strings.TrimSpace(fc.ConsoleMetricsToken)
	if fc.ConsoleAdminUsername != "" && !consoleAdminUserRe.MatchString(fc.ConsoleAdminUsername) {
		return nil, nil, fmt.Errorf("console_admin_username %q must be 3-64 characters of [a-zA-Z0-9._-] in %s", fc.ConsoleAdminUsername, path)
	}
	if fc.ConsoleAdminPassword != "" && (len(fc.ConsoleAdminPassword) < 8 || len([]byte(fc.ConsoleAdminPassword)) > 72) {
		return nil, nil, fmt.Errorf("console_admin_password must be 8-72 bytes in %s", path)
	}
	if fc.ConsoleSessionTTLHours < 0 || fc.ConsoleSessionTTLHours > 720 {
		return nil, nil, fmt.Errorf("console_session_ttl_hours must be between 0 and 720 in %s", path)
	}
	if fc.ConsoleSessionTTLHours == 0 {
		fc.ConsoleSessionTTLHours = 24
	}
	if strings.TrimSpace(fc.ClusterSecret) == "" && !fc.AllowInsecureEmptySecret {
		return nil, nil, fmt.Errorf("cluster_secret is required in %s (set a shared HMAC secret or explicitly set allow_insecure_empty_secret: true for local testing)", path)
	}
	fc.PreviousClusterSecret = strings.TrimSpace(fc.PreviousClusterSecret)
	if fc.PreviousClusterSecret != "" && strings.TrimSpace(fc.ClusterSecret) == "" {
		return nil, nil, fmt.Errorf("previous_cluster_secret requires a non-empty cluster_secret in %s", path)
	}
	if fc.ListenAddr == "" {
		fc.ListenAddr = ":27310"
	}
	if fc.SyncIntervalMS <= 0 {
		fc.SyncIntervalMS = 1500
	}
	if fc.ConfigVersion <= 0 {
		fc.ConfigVersion = 1
	}
	fc.Tuning.Normalize()

	topo, err := topology.NewTopology(fc.ConfigVersion, fc.Nodes)
	if err != nil {
		return nil, nil, fmt.Errorf("invalid topology in %s: %w", path, err)
	}
	local, ok := topo.Get(fc.NodeID)
	if !ok {
		return nil, nil, fmt.Errorf("node_id %q not found in topology nodes list", fc.NodeID)
	}
	driver := strings.ToLower(strings.TrimSpace(local.DB.Driver))
	if fc.MySQLBinlogGTIDEventKeys && (driver != "mysql" || fc.BinlogRecoveryWatermarkPath == "") {
		return nil, nil, fmt.Errorf("mysql_binlog_gtid_event_keys requires native MySQL and binlog_recovery_watermark_path")
	}
	if path := fc.BinlogRecoveryWatermarkPath; path != "" {
		if !filepath.IsAbs(path) {
			return nil, nil, fmt.Errorf("binlog_recovery_watermark_path requires an absolute local file path")
		}
		if local.DB.CaptureMode != topology.CaptureMySQLBinlog || (driver != "mysql" && driver != "mariadb") {
			return nil, nil, fmt.Errorf("binlog_recovery_watermark_path requires mysql_binlog capture on MySQL or MariaDB")
		}
		if fc.Tuning.EnableLeaderLease {
			return nil, nil, fmt.Errorf("a local binlog recovery watermark cannot be used with enable_leader_lease")
		}
	}
	for _, r := range fc.Rules {
		if r == nil {
			continue
		}
		r.Normalize()
		if r.ScopeType == rules.ScopeSubtreeRouted && r.EffectiveOwnerMode() == rules.OwnerModeLookup {
			if r.OwnerColumn == "" || r.OwnerLookup == nil || r.OwnerLookup.Table == "" || r.OwnerLookup.KeyColumn == "" || r.OwnerLookup.ValueColumn == "" {
				return nil, nil, fmt.Errorf("rule %q (table %q) uses LOOKUP owner_mode and requires owner_column plus owner_lookup.{table,key_column,value_column}", r.ID, r.TableName)
			}
			for _, ident := range []string{r.OwnerColumn, r.OwnerLookup.Table, r.OwnerLookup.KeyColumn, r.OwnerLookup.ValueColumn} {
				if err := storage.ValidateIdentifier(ident); err != nil {
					return nil, nil, fmt.Errorf("rule %q invalid lookup identifier %q: %w", r.ID, ident, err)
				}
			}
		}
	}

	clusterCfg := &model.ClusterConfig{
		Version:  fc.ConfigVersion,
		Topology: topo,
		Rules:    fc.Rules,
	}
	return &fc, clusterCfg, nil
}

// SyncInterval returns the configured sync loop duration.
func (fc *NodeFileConfig) SyncInterval() time.Duration {
	if fc.SyncIntervalMS <= 0 {
		return 1500 * time.Millisecond
	}
	return time.Duration(fc.SyncIntervalMS) * time.Millisecond
}

// ConsoleSessionTTL returns the configured Control Plane login session TTL (defaults to 24h).
func (fc *NodeFileConfig) ConsoleSessionTTL() time.Duration {
	if fc.ConsoleSessionTTLHours <= 0 {
		return 24 * time.Hour
	}
	return time.Duration(fc.ConsoleSessionTTLHours) * time.Hour
}
