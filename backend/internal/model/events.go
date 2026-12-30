package model

import (
	"fmt"
	"time"

	"github.com/treesync/treesync/internal/conflict"
	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/topology"
)

// ConfigStaleError indicates a receiver's active cluster config version lags behind an incoming event's
// ConfigVersion. Callers MUST NOT mark such events RULE_DISABLED, MUST NOT advance replication cursors,
// and MUST NOT trip availability circuit breakers — instead, propagate the latest config and retry.
type ConfigStaleError struct {
	NodeID          string
	LocalVersion    int64
	RequiredVersion int64
	TableName       string
}

func (e *ConfigStaleError) Error() string {
	return fmt.Sprintf("config stale on %s: active v%d < required v%d (table %s)", e.NodeID, e.LocalVersion, e.RequiredVersion, e.TableName)
}

// ConfigConflictError indicates a node received a ClusterConfig with the SAME version number as its
// active config, but a DIFFERENT canonical content digest (conflicting concurrent publish).
type ConfigConflictError struct {
	NodeID         string
	Version        int64
	ExistingDigest string
	IncomingDigest string
}

func (e *ConfigConflictError) Error() string {
	return fmt.Sprintf("config conflict on %s: version v%d already active with digest %s (incoming digest %s)", e.NodeID, e.Version, e.ExistingDigest, e.IncomingDigest)
}

// ApplyConfigReceipt is returned by POST /api/v1/sync/config/apply with exact persistence & activation metadata.
type ApplyConfigReceipt struct {
	Status           string     `json:"status"`
	Version          int64      `json:"version"`
	PersistedVersion int64      `json:"persisted_version,omitempty"`
	ConfigDigest     string     `json:"config_digest,omitempty"`
	ActivatedAt      *time.Time `json:"activated_at,omitempty"`
	Idempotent       bool       `json:"idempotent,omitempty"`
}

// NodePublishStatus reports the per-node rollout outcome of a cluster config publish.
type NodePublishStatus struct {
	NodeID           string     `json:"node_id"`
	NodeName         string     `json:"node_name,omitempty"`
	Status           string     `json:"status"` // "applied" | "failed" | "offline"
	ActiveVersion    int64      `json:"active_version,omitempty"`
	PersistedVersion int64      `json:"persisted_version,omitempty"`
	ConfigDigest     string     `json:"config_digest,omitempty"`
	ActivatedAt      *time.Time `json:"activated_at,omitempty"`
	Error            string     `json:"error,omitempty"`
}

// ConfigPublishResult summarizes the cluster-wide outcome of publishing a versioned ClusterConfig.
type ConfigPublishResult struct {
	PersistError    string              `json:"persist_error,omitempty"`
	ConfigVersion   int64               `json:"config_version"`
	ConfigDigest    string              `json:"config_digest,omitempty"`
	PublishedAt     time.Time           `json:"published_at"`
	TotalNodes      int                 `json:"total_nodes"`
	AppliedNodes    int                 `json:"applied_nodes"`
	FailedNodes     int                 `json:"failed_nodes"`
	Nodes           []NodePublishStatus `json:"nodes"`
	PropagateErrors map[string]string   `json:"propagate_errors,omitempty"`
}

// Op types for SyncEvent.
const (
	OpInsert       = "INSERT"
	OpUpdate       = "UPDATE"
	OpDelete       = "DELETE"
	OpRevokeDelete = "REVOKE_DELETE" // Scoped deletion caused by ownership migration or filter exit
	OpRepairUpsert = "REPAIR_UPSERT" // Reconciliation repair upsert
	OpDDL          = "DDL"           // Safe additive schema DDL propagation (CREATE_TABLE / ADD_COLUMNS)
)

// RawChange is the normalized change record emitted by ANY CapturePlugin (TriggerOutbox, MySQLBinlog, WatermarkPoll).
type RawChange struct {
	RawID          int64          `json:"raw_id"`
	SourceEventKey string         `json:"source_event_key,omitempty"` // Optional durable coordinate key (e.g. binlog file:pos:rowIdx) for deterministic crash-safe EventIDs
	GTIDEventKey   bool           `json:"-"`                          // MySQL binlog identity is independent of physical source coordinates
	TableName      string         `json:"table_name"`
	Op             string         `json:"op"` // INSERT, UPDATE, DELETE
	PKValue        string         `json:"pk_value"`
	BeforeData     map[string]any `json:"before_data,omitempty"`
	AfterData      map[string]any `json:"after_data,omitempty"`
	CapturedAt     time.Time      `json:"captured_at"`
}

// SyncEvent is the canonical, immutable replication unit stored in _sync_outbox and transmitted between nodes.
type SyncEvent struct {
	SeqID               int64          `json:"seq_id"`
	EventID             string         `json:"event_id"`
	TableName           string         `json:"table_name"`
	Op                  string         `json:"op"`
	PKColumn            string         `json:"pk_column"`
	PKValue             string         `json:"pk_value"`
	OwnerNodeID         string         `json:"owner_node_id,omitempty"`
	OldOwnerNodeID      string         `json:"old_owner_node_id,omitempty"`
	TargetNodes         []string       `json:"target_nodes,omitempty"` // Optional explicit target override (e.g., REVOKE_DELETE)
	OriginNodeID        string         `json:"origin_node_id"`
	OriginLevel         int            `json:"origin_level"`
	OriginPriority      int            `json:"origin_priority,omitempty"`
	ReceivedFrom        string         `json:"received_from,omitempty"`
	EdgeID              string         `json:"edge_id,omitempty"`
	SourceEdgeID        string         `json:"source_edge_id,omitempty"`
	SourceTable         string         `json:"source_table,omitempty"`
	Hops                []string       `json:"hops,omitempty"`
	HLC                 hlc.Timestamp  `json:"hlc"`
	BaseHLC             hlc.Timestamp  `json:"base_hlc,omitempty"`
	BeforeData          map[string]any `json:"before_data,omitempty"`
	AfterData           map[string]any `json:"after_data,omitempty"`
	ChangedCols         []string       `json:"changed_cols,omitempty"`
	ConfigVersion       int64          `json:"config_version"`
	CreatedAt           time.Time      `json:"created_at"`
	ExpectedTargetHash  string         `json:"expected_target_hash,omitempty"`  // Repair CAS guard: expected row hash on direct target
	ExpectedAbsent      bool           `json:"expected_absent,omitempty"`       // Repair CAS guard: direct target must not hold PK
	ExpectedHashVersion int            `json:"expected_hash_version,omitempty"` // Hash version (1 or 2) used for ExpectedTargetHash
}

// History gap kinds & statuses for durable gap tracking (Binlog purge & forced Outbox GC).
const (
	GapKindBinlogPurged      = "BINLOG_PURGED"
	GapKindOutboxForcePruned = "OUTBOX_FORCE_PRUNED"
	GapKindOutboxReplay      = "OUTBOX_REPLAY_GAP"
	GapStatusOpen            = "OPEN"
	GapStatusResolved        = "RESOLVED"
)

// OutboxReplayGap is returned when a peer requests previously acknowledged
// history that can no longer be replayed from the source.
type OutboxReplayGap struct {
	SourceNodeID     string `json:"source_node_id"`
	SourceEpoch      string `json:"source_epoch"`
	RequestedSeq     int64  `json:"requested_seq"`
	AcknowledgedSeq  int64  `json:"acknowledged_seq"`
	PrunedThroughSeq int64  `json:"pruned_through_seq"`
	UnverifiedRange  bool   `json:"unverified_range,omitempty"`
}

// HistoryGapRecord durably captures an unrecoverable log/outbox truncation window so operators
// can see exact affected coordinates and rebuild/reconcile before marking the link caught up.
type HistoryGapRecord struct {
	Revision          int64      `json:"revision,omitempty"`
	SourceEpoch       string     `json:"source_epoch,omitempty"`
	RemovedFromSeq    int64      `json:"removed_from_seq,omitempty"`
	RemovedThroughSeq int64      `json:"removed_through_seq,omitempty"`
	GapID             string     `json:"gap_id"`
	NodeID            string     `json:"node_id"`
	Kind              string     `json:"kind"`
	PeerID            string     `json:"peer_id,omitempty"`
	EdgeID            string     `json:"edge_id,omitempty"`
	ExpectedPos       string     `json:"expected_pos"`
	ActualPos         string     `json:"actual_pos"`
	AffectedTables    []string   `json:"affected_tables,omitempty"`
	Status            string     `json:"status"`
	Message           string     `json:"message"`
	ResolutionNote    string     `json:"resolution_note,omitempty"`
	HistoryComplete   *bool      `json:"history_complete,omitempty"`
	DetectedAt        time.Time  `json:"detected_at"`
	ResolvedAt        *time.Time `json:"resolved_at,omitempty"`
}

// Gap recovery job lifecycle states.
const (
	GapJobRunning  = "RUNNING"
	GapJobPaused   = "PAUSED"
	GapJobVerified = "VERIFIED"
	GapJobFailed   = "FAILED"
)

// GapRecoveryJob durably tracks a resumable checkpointed history-gap rebuild across restarts.
type GapRecoveryJob struct {
	SourceCapturePosition  string              `json:"source_capture_position,omitempty"`
	TableAppliedRows       int                 `json:"table_applied_rows,omitempty"`
	TablePendingRows       int                 `json:"table_pending_rows,omitempty"`
	SourceEpoch            string              `json:"source_epoch,omitempty"`
	TargetEpoch            string              `json:"target_epoch,omitempty"`
	ConfigVersion          int64               `json:"config_version,omitempty"`
	SourceWatermark        int64               `json:"source_watermark,omitempty"`
	PeerConfirmedWatermark int64               `json:"peer_confirmed_watermark,omitempty"`
	Checkpoints            map[string]int      `json:"repair_attempts,omitempty"`
	JobID                  string              `json:"job_id"`
	GapID                  string              `json:"gap_id"`
	NodeID                 string              `json:"node_id"`
	PeerID                 string              `json:"peer_id,omitempty"`
	SourceNodeID           string              `json:"source_node_id"`
	TargetNodeID           string              `json:"target_node_id"`
	RepairMode             ReconcileRepairMode `json:"repair_mode"`
	Tables                 []string            `json:"tables"`
	CompletedTables        []string            `json:"completed_tables,omitempty"`
	CurrentTable           string              `json:"current_table,omitempty"`
	Status                 string              `json:"status"` // RUNNING | PAUSED | VERIFIED | FAILED
	CurrentStateVerified   bool                `json:"current_state_verified"`
	HistoryComplete        bool                `json:"history_complete"`
	RowsRepaired           int                 `json:"rows_repaired"`
	RowsConcurrentSkipped  int                 `json:"rows_concurrent_skipped,omitempty"`
	RowsTombstoneProtected int                 `json:"rows_tombstone_protected,omitempty"`
	Error                  string              `json:"error,omitempty"`
	StartedAt              time.Time           `json:"started_at"`
	UpdatedAt              time.Time           `json:"updated_at"`
	CompletedAt            *time.Time          `json:"completed_at,omitempty"`
}

// ConflictRecord tracks both auto-resolved and pending manual-review conflicts.
type ConflictRecord struct {
	ConflictID  string                 `json:"conflict_id"`
	EventID     string                 `json:"event_id"`
	TableName   string                 `json:"table_name"`
	PKColumn    string                 `json:"pk_column"`
	PKValue     string                 `json:"pk_value"`
	RemoteOp    string                 `json:"remote_op,omitempty"` // Original remote operation (INSERT/UPDATE/DELETE) for accurate manual resolution
	OwnerNodeID string                 `json:"owner_node_id,omitempty"`
	Strategy    rules.ConflictStrategy `json:"strategy"`
	Status      string                 `json:"status"` // PENDING, AUTO_RESOLVED, RESOLVED
	LocalData   map[string]any         `json:"local_data,omitempty"`
	RemoteData  map[string]any         `json:"remote_data,omitempty"`
	MergedData  map[string]any         `json:"merged_data,omitempty"`
	LocalHLC    string                 `json:"local_hlc"`
	RemoteHLC   string                 `json:"remote_hlc"`
	LocalNode   string                 `json:"local_node"`
	RemoteNode  string                 `json:"remote_node"`
	RemoteLevel int                    `json:"remote_level"`
	Resolution  string                 `json:"resolution,omitempty"`
	Summary     string                 `json:"summary,omitempty"`
	CreatedAt   time.Time              `json:"created_at"`
	ResolvedAt  *time.Time             `json:"resolved_at,omitempty"`
}

// DLQRecord represents a failed event quarantined in the Dead-Letter Queue.
type DLQRecord struct {
	DLQID      string    `json:"dlq_id"`
	EventID    string    `json:"event_id"`
	TableName  string    `json:"table_name"`
	PKValue    string    `json:"pk_value"`
	Payload    SyncEvent `json:"payload"`
	ErrorMsg   string    `json:"error_msg"`
	RetryCount int       `json:"retry_count"`
	Status     string    `json:"status"` // PENDING, RETRIED, DISMISSED
	CreatedAt  time.Time `json:"created_at"`
}

// ClusterConfig is the versioned configuration supporting both legacy N-level Tree mode
// and free-form multi-subgraph Graph mode with edge-scoped synchronization rules.
type ClusterConfig struct {
	Version       int64                             `json:"version" yaml:"version"`
	Mode          string                            `json:"mode,omitempty" yaml:"mode,omitempty"` // "" / "tree" | "graph"
	Topology      *topology.Topology                `json:"topology,omitempty" yaml:"topology,omitempty"`
	Rules         []*rules.SyncRule                 `json:"rules,omitempty" yaml:"rules,omitempty"`
	Graph         *topology.GraphTopology           `json:"graph,omitempty" yaml:"graph,omitempty"`
	RuleTemplates []*rules.RuleTemplate             `json:"rule_templates,omitempty" yaml:"rule_templates,omitempty"`
	EdgeBindings  map[string]*rules.EdgeRuleBinding `json:"edge_bindings,omitempty" yaml:"edge_bindings,omitempty"`
}

// IsGraphMode reports whether this configuration operates in free-form multi-subgraph mode.
func (c *ClusterConfig) IsGraphMode() bool {
	if c == nil {
		return false
	}
	return c.Mode == "graph" || (c.Graph != nil && c.Mode != "tree")
}

// PullResponse is returned by GET /api/v1/sync/pull.
type PullResponse struct {
	FromNodeID       string      `json:"from_node_id"`
	EdgeID           string      `json:"edge_id,omitempty"`
	NodeEpoch        string      `json:"node_epoch,omitempty"`
	Events           []SyncEvent `json:"events"`
	LastSeqID        int64       `json:"last_seq_id"`
	MaxOutboxSeq     int64       `json:"max_outbox_seq,omitempty"`
	CursorReset      bool        `json:"cursor_reset,omitempty"`
	HasMore          bool        `json:"has_more"`
	UnreachablePeers []string    `json:"unreachable_peers,omitempty"`
}

// PushRequest is sent to POST /api/v1/sync/push.
type PushRequest struct {
	FromNodeID string      `json:"from_node_id"`
	EdgeID     string      `json:"edge_id,omitempty"`
	Events     []SyncEvent `json:"events"`
}

// PushResponse summarizes batch application results.
type PushResponse struct {
	NodeID            string `json:"node_id"`
	ReceivedEvents    *int   `json:"received_events,omitempty"`
	Applied           int    `json:"applied"`
	SkippedIdemp      int    `json:"skipped_idempotent"`
	KeptLocal         int    `json:"kept_local,omitempty"`
	ConcurrentSkipped int    `json:"concurrent_skipped,omitempty"`
	Relayed           int    `json:"relayed"`
	ConflictsQueued   int    `json:"conflicts_queued"`
	ConflictsAuto     int    `json:"conflicts_auto"`
	DLQCount          int    `json:"dlq_count"`
	Error             string `json:"error,omitempty"`
}

// SnapshotBoundary identifies the open database read view and the source outbox
// position visible within it. The position is informational, never an ACK.
type SnapshotBoundary struct {
	ID            string `json:"id"`
	SourceNodeID  string `json:"source_node_id"`
	TargetNodeID  string `json:"target_node_id"`
	NodeEpoch     string `json:"node_epoch"`
	ConfigVersion int64  `json:"config_version"`
	ConfigDigest  string `json:"config_digest"`
	OutboxSeq     int64  `json:"outbox_seq"`
}

type SnapshotRowVersion struct {
	HLC            hlc.Timestamp                `json:"hlc"`
	OriginNode     string                       `json:"origin_node"`
	OriginLevel    int                          `json:"origin_level"`
	OriginPriority int                          `json:"origin_priority,omitempty"`
	ColStamps      map[string]conflict.ColStamp `json:"col_stamps,omitempty"`
}

// SnapshotPage is returned by GET /api/v1/sync/snapshot.
type SnapshotPage struct {
	TableName   string                        `json:"table_name"`
	PKColumn    string                        `json:"pk_column"`
	Rows        []map[string]any              `json:"rows"`
	RowOwners   map[string]string             `json:"row_owners,omitempty"` // Optional sidecar/resolved pk -> owner_node_id for SUBTREE_ROUTED tables
	NextPK      string                        `json:"next_pk"`
	HasMore     bool                          `json:"has_more"`
	SnapshotHLC hlc.Timestamp                 `json:"snapshot_hlc,omitempty"`
	Boundary    *SnapshotBoundary             `json:"boundary,omitempty"`
	RowVersions map[string]SnapshotRowVersion `json:"row_versions,omitempty"`
}

// AuditBucket holds a deterministic Merkle-style bucket digest for a subset of rows.
type AuditBucket struct {
	BucketID  int               `json:"bucket_id"`
	RowCount  int               `json:"row_count"`
	Hash      string            `json:"hash"`
	Divergent bool              `json:"divergent"`
	RowHash   map[string]string `json:"row_hashes,omitempty"`
}

// AuditReport summarizes consistency verification between a source (e.g. Group) and target node.
type AuditReport struct {
	SourceNodeID     string                 `json:"source_node_id"`
	TargetNodeID     string                 `json:"target_node_id"`
	TableName        string                 `json:"table_name"`
	CheckedAt        time.Time              `json:"checked_at"`
	HashVersion      int                    `json:"hash_version,omitempty"`
	Consistent       bool                   `json:"consistent"`
	SourceRowCount   int                    `json:"source_row_count"`
	TargetRowCount   int                    `json:"target_row_count"`
	MatchedCount     int                    `json:"matched_count"`
	MissingOnTarget  []AuditRowDiff         `json:"missing_on_target"`
	ExtraOnTarget    []AuditRowDiff         `json:"extra_on_target"`
	MismatchedRows   []AuditRowDiff         `json:"mismatched_rows"`
	Buckets          []AuditBucket          `json:"buckets"`
	DifferenceCounts *AuditDifferenceCounts `json:"difference_counts,omitempty"`
	DetailID         string                 `json:"detail_id,omitempty"`
	DetailsTruncated bool                   `json:"details_truncated,omitempty"`
}

// AuditDifferenceCounts holds totals independently of the returned detail page.
type AuditDifferenceCounts struct {
	Missing  int `json:"missing"`
	Mismatch int `json:"mismatch"`
	Extra    int `json:"extra"`
}

// AuditRowDiff describes a single row inconsistency found during Merkle reconciliation.
type AuditRowDiff struct {
	PKValue    string         `json:"pk_value"`
	SourceHash string         `json:"source_hash,omitempty"`
	TargetHash string         `json:"target_hash,omitempty"`
	SourceRow  map[string]any `json:"source_row,omitempty"`
	TargetRow  map[string]any `json:"target_row,omitempty"`
}

// Node runtime status constants distinguish manual pause, real network unreachability,
// and asymmetric network-policy restrictions from the current console's probe perspective.
const (
	NodeStatusOnline           = "online"
	NodeStatusPaused           = "paused"
	NodeStatusUnreachable      = "unreachable"
	NodeStatusPolicyRestricted = "policy_restricted"
)

// CaptureStatus reports whether the configured capture path can supply changes.
type CaptureStatus struct {
	Ready bool   `json:"ready"`
	State string `json:"state"`
	Code  string `json:"code,omitempty"`
}

// EdgeRuntimeSnapshot summarizes live scheduling, circuit breaker, cursor, and cron telemetry for one SyncEdge.
type EdgeRuntimeSnapshot struct {
	EdgeID      string     `json:"edge_id"`
	Status      string     `json:"status"` // "active" | "paused" | "circuit_open" | "error" | "idle"
	LastSyncAt  *time.Time `json:"last_sync_at,omitempty"`
	NextCronAt  *time.Time `json:"next_cron_at,omitempty"`
	LastError   string     `json:"last_error,omitempty"`
	PushCursor  int64      `json:"push_cursor,omitempty"`
	PullCursor  int64      `json:"pull_cursor,omitempty"`
	WSConnected bool       `json:"ws_connected,omitempty"`
}

// NodeRuntimeStats captures live metrics for a running TreeSync node.
type NodeRuntimeStats struct {
	NodeID            string                 `json:"node_id"`
	Name              string                 `json:"name"`
	Role              string                 `json:"role"`
	Level             int                    `json:"level"`
	Priority          int                    `json:"priority,omitempty"`
	NetworkZone       string                 `json:"network_zone,omitempty"`
	GroupID           string                 `json:"group_id,omitempty"`
	Position          *topology.NodePosition `json:"position,omitempty"`
	ParentID          string                 `json:"parent_id"`
	Path              string         `json:"path"`
	Endpoint          string         `json:"endpoint"`
	Driver            string         `json:"driver"`
	CaptureMode       string         `json:"capture_mode"`
	Capture           *CaptureStatus `json:"capture,omitempty"`
	TransportMode     string         `json:"transport_mode"`
	Online            bool           `json:"online"`
	ConfiguredOnline  bool           `json:"configured_online"`
	Reachable         bool           `json:"reachable"`
	Status            string         `json:"status,omitempty"`
	ProbeError        string         `json:"probe_error,omitempty"`
	FailoverActive    bool           `json:"failover_active"`
	FailoverVia       string         `json:"failover_via,omitempty"`
	ConfigVersion     int64          `json:"config_version"`
	ConfigDigest      string         `json:"config_digest,omitempty"`
	ConfigActivatedAt *time.Time     `json:"config_activated_at,omitempty"`
	OutboxSeq         int64          `json:"outbox_seq"`
	AppliedCount      int64          `json:"applied_count"`
	PendingConflicts  int64          `json:"pending_conflicts"`
	PendingDLQ        int64          `json:"pending_dlq"`
	OpenHistoryGaps   int            `json:"open_history_gaps,omitempty"`
	AvgLatencyMS      int64          `json:"avg_latency_ms"`
	LatencySamples    int64          `json:"latency_samples,omitempty"`
	ProbeRTTMS        int64          `json:"probe_rtt_ms,omitempty"`
	LastSyncAt        time.Time      `json:"last_sync_at"`
	HLC               string         `json:"hlc"`
	UnreachablePeers             []string              `json:"unreachable_peers,omitempty"`
	LeaderActive                 bool                  `json:"leader_active,omitempty"`
	SchemaExtraColsDroppedTotal  int64                 `json:"schema_extra_cols_dropped_total,omitempty"`
	RawCapturePausedNoRules      bool                  `json:"raw_capture_paused_no_rules,omitempty"`
	RawCaptureUnmatchedDiscarded int64                 `json:"raw_capture_unmatched_discarded,omitempty"`
	EdgeSnapshots                []EdgeRuntimeSnapshot `json:"edge_snapshots,omitempty"`
}

// SchemaDiscoveryReport summarizes local tables and columns discovered, evolved, or healed during a schema scan.
type SchemaDiscoveryReport struct {
	NodeID              string              `json:"node_id"`
	DiscoveredTables    []string            `json:"discovered_tables,omitempty"`
	AddedColumns        map[string][]string `json:"added_columns,omitempty"`
	ModifiedColumns     map[string][]string `json:"modified_columns,omitempty"`
	HealedTriggerTables []string            `json:"healed_trigger_tables,omitempty"`
	DDLEventsEmitted    int                 `json:"ddl_events_emitted"`
	SkippedNoPKTables   []string            `json:"skipped_no_pk_tables,omitempty"`
	AutoIncWarnTables   []string            `json:"auto_inc_warn_tables,omitempty"`
	ActiveSyncedTables  []string            `json:"active_synced_tables"`
}

// ColumnCompatibilityIssue describes a per-column precision, scale, length, width, or type narrowing/mismatch
// risk between a source column and an existing target column.
type ColumnCompatibilityIssue struct {
	ColumnName string `json:"column_name"`
	Kind       string `json:"kind"` // decimal_integer_digits_narrowing | decimal_scale_narrowing | decimal_precision_narrowing | string_length_narrowing | bytes_length_narrowing | integer_width_narrowing | type_mismatch | nullability_narrowing
	SourceType string `json:"source_type"`
	TargetType string `json:"target_type"`
	Severity   string `json:"severity"` // "error" | "warning"
	Message    string `json:"message"`
}

// WholeDBBootstrapStatus values describe the aggregate outcome of a rule-scoped or whole-DB initialization.
const (
	BootstrapStatusSuccess        = "SUCCESS"
	BootstrapStatusPartialSuccess = "PARTIAL_SUCCESS"
	BootstrapStatusFailed         = "FAILED"
)

// WholeDBTableBootstrap records per-table progress during rule-scoped or whole-database bootstrap.
type WholeDBTableBootstrap struct {
	TableName     string                     `json:"table_name"`
	TableCreated  bool                       `json:"table_created"`
	ColumnsAdded  int                        `json:"columns_added"`
	RowsApplied   int                        `json:"rows_applied"`
	ColumnIssues  []ColumnCompatibilityIssue `json:"column_issues,omitempty"`
	UnsafeChanges []string                   `json:"unsafe_changes,omitempty"`
	Error         string                     `json:"error,omitempty"`
}

// WholeDBBootstrapReport summarizes rule-scoped or whole-database schema + data bootstrap in FK topological order.
type WholeDBBootstrapReport struct {
	SourceNodeID      string                  `json:"source_node_id"`
	TargetNodeID      string                  `json:"target_node_id"`
	RuleID            string                  `json:"rule_id,omitempty"`
	ConfigVersion     int64                   `json:"config_version,omitempty"`
	Status            string                  `json:"status"` // SUCCESS | PARTIAL_SUCCESS | FAILED
	TablesRequested   int                     `json:"tables_requested"`
	TablesCreated     int                     `json:"tables_created"`
	ColumnsAdded      int                     `json:"columns_added"`
	TablesSynced      int                     `json:"tables_synced"`
	TablesFailed      int                     `json:"tables_failed"`
	FailedTables      []string                `json:"failed_tables,omitempty"`
	TotalRowsApplied  int                     `json:"total_rows_applied"`
	SkippedNoPKTables []string                `json:"skipped_no_pk_tables,omitempty"`
	FKHasCycle        bool                    `json:"fk_has_cycle,omitempty"`
	Tables            []WholeDBTableBootstrap `json:"tables"`
	DurationMS        int64                   `json:"duration_ms"`
}

// BootstrapTablePreview describes pre-write schema diff and precision/length narrowing checks for one table.
type BootstrapTablePreview struct {
	WillSyncDDL   bool                       `json:"will_sync_ddl"`
	TableName     string                     `json:"table_name"`
	MissingTable  bool                       `json:"missing_table"`
	AddedColumns  []string                   `json:"added_columns,omitempty"`
	ColumnIssues  []ColumnCompatibilityIssue `json:"column_issues,omitempty"`
	UnsafeChanges []string                   `json:"unsafe_changes,omitempty"`
	HasNarrowing  bool                       `json:"has_narrowing"`
	PrecheckError string                     `json:"precheck_error,omitempty"`
}

// WholeDBBootstrapPreview returns the resolved table scope and pre-write column compatibility checks
// before executing a rule-scoped or whole-database initialization.
type WholeDBBootstrapPreview struct {
	SourceNodeID      string                  `json:"source_node_id"`
	TargetNodeID      string                  `json:"target_node_id"`
	RuleID            string                  `json:"rule_id,omitempty"`
	RuleName          string                  `json:"rule_name,omitempty"`
	TablePattern      string                  `json:"table_pattern,omitempty"`
	ConfigVersion     int64                   `json:"config_version"`
	Tables            []string                `json:"tables"`
	TablePreviews     []BootstrapTablePreview `json:"table_previews"`
	HasNarrowingRisks bool                    `json:"has_narrowing_risks"`
	SkippedNoPKTables []string                `json:"skipped_no_pk_tables,omitempty"`
	FKHasCycle        bool                    `json:"fk_has_cycle,omitempty"`
}

// ReconcileRepairMode controls how inconsistencies discovered by Merkle audit are healed.
type ReconcileRepairMode string

const (
	// RepairModeSourceWins makes target strictly match source (upserts missing/mismatched to target AND deletes extra rows on target).
	RepairModeSourceWins ReconcileRepairMode = "SOURCE_WINS"
	// RepairModeMergeKeepSource safely backfills missing rows in BOTH directions (NEVER deletes any row!) and resolves field conflicts using source.
	RepairModeMergeKeepSource ReconcileRepairMode = "MERGE_KEEP_SOURCE"
	// RepairModeMergeKeepTarget safely backfills missing rows in BOTH directions (NEVER deletes any row!) and resolves field conflicts using target.
	RepairModeMergeKeepTarget ReconcileRepairMode = "MERGE_KEEP_TARGET"
)

// RepairBreakdown summarizes exact planned vs applied row operations and verification status of a Merkle repair pass.
type RepairRowOutcome struct {
	EventID  string `json:"event_id"`
	NodeID   string `json:"node_id"`
	PKValue  string `json:"pk_value"`
	Status   string `json:"status"`
	Verified bool   `json:"verified"`
}

type RepairBreakdown struct {
	PendingCount            int                 `json:"pending_count,omitempty"`
	PagesProcessed          int                 `json:"-"`
	SourceNodeID            string              `json:"source_node_id,omitempty"`
	TargetNodeID            string              `json:"target_node_id,omitempty"`
	VerifiedCount           int                 `json:"verified_count"`
	Rows                    []RepairRowOutcome  `json:"rows,omitempty"`
	RowsTruncated           bool                `json:"rows_truncated,omitempty"`
	RepairID                string              `json:"repair_id,omitempty"`
	RepairMode              ReconcileRepairMode `json:"repair_mode"`
	PlannedCount            int                 `json:"planned_count"`
	TotalRepaired           int                 `json:"total_repaired"`
	AppliedCount            int                 `json:"applied_count"`
	SkippedCount            int                 `json:"skipped_count,omitempty"`
	ConcurrentSkippedCount  int                 `json:"concurrent_skipped_count,omitempty"`
	TombstoneProtectedCount int                 `json:"tombstone_protected_count,omitempty"`
	DLQCount                int                 `json:"dlq_count,omitempty"`
	ToTargetRows            int                 `json:"to_target_rows"`
	ToSourceRows            int                 `json:"to_source_rows"`
	DeletedRows             int                 `json:"deleted_rows"`
	Verified                bool                `json:"verified"`
	VerifyStatus            string              `json:"verify_status,omitempty"` // "CONSISTENT" | "DRIFT_REMAINING" | "VERIFY_FAILED" | "NOOP"
	VerifyError             string              `json:"verify_error,omitempty"`
}

// WholeDBReconcileReport summarizes one-click whole-database Merkle audit and optional repair across all synced tables.
type WholeDBReconcileReport struct {
	TotalVerifiedRows       int                 `json:"total_verified_rows"`
	RepairID                string              `json:"repair_id,omitempty"`
	SourceNodeID            string              `json:"source_node_id"`
	TargetNodeID            string              `json:"target_node_id"`
	RepairMode              ReconcileRepairMode `json:"repair_mode,omitempty"`
	Consistent              bool                `json:"consistent"`
	Verified                bool                `json:"verified"`
	VerifyStatus            string              `json:"verify_status,omitempty"`
	VerifyError             string              `json:"verify_error,omitempty"`
	TotalTables             int                 `json:"total_tables"`
	DriftedTables           int                 `json:"drifted_tables"`
	TotalMatchedRows        int                 `json:"total_matched_rows"`
	TotalPlannedRows        int                 `json:"total_planned_rows,omitempty"`
	TotalRepairedRows       int                 `json:"total_repaired_rows"`
	TotalAppliedRows        int                 `json:"total_applied_rows,omitempty"`
	TotalSkippedRows        int                 `json:"total_skipped_rows,omitempty"`
	TotalConcurrentSkipped  int                 `json:"total_concurrent_skipped,omitempty"`
	TotalTombstoneProtected int                 `json:"total_tombstone_protected,omitempty"`
	TotalDLQRows            int                 `json:"total_dlq_rows,omitempty"`
	TotalToTargetRows       int                 `json:"total_to_target_rows,omitempty"`
	TotalToSourceRows       int                 `json:"total_to_source_rows,omitempty"`
	TotalDeletedRows        int                 `json:"total_deleted_rows,omitempty"`
	Reports                 []AuditReport       `json:"reports"`
	DurationMS              int64               `json:"duration_ms"`
}
