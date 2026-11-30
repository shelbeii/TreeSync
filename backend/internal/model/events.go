package model

import (
	"time"

	"github.com/treesync/treesync/internal/hlc"
	"github.com/treesync/treesync/internal/rules"
	"github.com/treesync/treesync/internal/topology"
)

// Op types for SyncEvent.
const (
	OpInsert       = "INSERT"
	OpUpdate       = "UPDATE"
	OpDelete       = "DELETE"
	OpRevokeDelete = "REVOKE_DELETE" // Scoped deletion caused by ownership migration or filter exit
	OpRepairUpsert = "REPAIR_UPSERT" // Reconciliation repair upsert
)

// RawChange is the normalized change record emitted by ANY CapturePlugin (TriggerOutbox, MySQLBinlog, WatermarkPoll).
type RawChange struct {
	RawID      int64          `json:"raw_id"`
	TableName  string         `json:"table_name"`
	Op         string         `json:"op"` // INSERT, UPDATE, DELETE
	PKValue    string         `json:"pk_value"`
	BeforeData map[string]any `json:"before_data,omitempty"`
	AfterData  map[string]any `json:"after_data,omitempty"`
	CapturedAt time.Time      `json:"captured_at"`
}

// SyncEvent is the canonical, immutable replication unit stored in _sync_outbox and transmitted between nodes.
type SyncEvent struct {
	SeqID          int64          `json:"seq_id"`
	EventID        string         `json:"event_id"`
	TableName      string         `json:"table_name"`
	Op             string         `json:"op"`
	PKColumn       string         `json:"pk_column"`
	PKValue        string         `json:"pk_value"`
	OwnerNodeID    string         `json:"owner_node_id,omitempty"`
	OldOwnerNodeID string         `json:"old_owner_node_id,omitempty"`
	TargetNodes    []string       `json:"target_nodes,omitempty"` // Optional explicit target override (e.g., REVOKE_DELETE)
	OriginNodeID   string         `json:"origin_node_id"`
	OriginLevel    int            `json:"origin_level"`
	ReceivedFrom   string         `json:"received_from,omitempty"`
	Hops           []string       `json:"hops,omitempty"`
	HLC            hlc.Timestamp  `json:"hlc"`
	BaseHLC        hlc.Timestamp  `json:"base_hlc,omitempty"`
	BeforeData     map[string]any `json:"before_data,omitempty"`
	AfterData      map[string]any `json:"after_data,omitempty"`
	ChangedCols    []string       `json:"changed_cols,omitempty"`
	ConfigVersion  int64          `json:"config_version"`
	CreatedAt      time.Time      `json:"created_at"`
}

// ConflictRecord tracks both auto-resolved and pending manual-review conflicts.
type ConflictRecord struct {
	ConflictID   string                 `json:"conflict_id"`
	EventID      string                 `json:"event_id"`
	TableName    string                 `json:"table_name"`
	PKColumn     string                 `json:"pk_column"`
	PKValue      string                 `json:"pk_value"`
	OwnerNodeID  string                 `json:"owner_node_id,omitempty"`
	Strategy     rules.ConflictStrategy `json:"strategy"`
	Status       string                 `json:"status"` // PENDING, AUTO_RESOLVED, RESOLVED
	LocalData    map[string]any         `json:"local_data,omitempty"`
	RemoteData   map[string]any         `json:"remote_data,omitempty"`
	MergedData   map[string]any         `json:"merged_data,omitempty"`
	LocalHLC     string                 `json:"local_hlc"`
	RemoteHLC    string                 `json:"remote_hlc"`
	LocalNode    string                 `json:"local_node"`
	RemoteNode   string                 `json:"remote_node"`
	RemoteLevel  int                    `json:"remote_level"`
	Resolution   string                 `json:"resolution,omitempty"`
	Summary      string                 `json:"summary,omitempty"`
	CreatedAt    time.Time              `json:"created_at"`
	ResolvedAt   *time.Time             `json:"resolved_at,omitempty"`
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

// ClusterConfig is the versioned configuration propagated top-down across the tree.
type ClusterConfig struct {
	Version  int64              `json:"version" yaml:"version"`
	Topology *topology.Topology `json:"topology" yaml:"topology"`
	Rules    []*rules.SyncRule  `json:"rules" yaml:"rules"`
}

// PullResponse is returned by GET /api/v1/sync/pull.
type PullResponse struct {
	FromNodeID string      `json:"from_node_id"`
	Events     []SyncEvent `json:"events"`
	LastSeqID  int64       `json:"last_seq_id"`
	HasMore    bool        `json:"has_more"`
}

// PushRequest is sent to POST /api/v1/sync/push.
type PushRequest struct {
	FromNodeID string      `json:"from_node_id"`
	Events     []SyncEvent `json:"events"`
}

// PushResponse summarizes batch application results.
type PushResponse struct {
	NodeID           string `json:"node_id"`
	Applied          int    `json:"applied"`
	SkippedIdemp     int    `json:"skipped_idempotent"`
	Relayed          int    `json:"relayed"`
	ConflictsQueued  int    `json:"conflicts_queued"`
	ConflictsAuto    int    `json:"conflicts_auto"`
	DLQCount         int    `json:"dlq_count"`
	Error            string `json:"error,omitempty"`
}

// SnapshotPage is returned by GET /api/v1/sync/snapshot.
type SnapshotPage struct {
	TableName string           `json:"table_name"`
	PKColumn  string           `json:"pk_column"`
	Rows      []map[string]any `json:"rows"`
	NextPK    string           `json:"next_pk"`
	HasMore   bool             `json:"has_more"`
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
	SourceNodeID    string          `json:"source_node_id"`
	TargetNodeID    string          `json:"target_node_id"`
	TableName       string          `json:"table_name"`
	CheckedAt       time.Time       `json:"checked_at"`
	Consistent      bool            `json:"consistent"`
	SourceRowCount  int             `json:"source_row_count"`
	TargetRowCount  int             `json:"target_row_count"`
	MatchedCount    int             `json:"matched_count"`
	MissingOnTarget []AuditRowDiff  `json:"missing_on_target"`
	ExtraOnTarget   []AuditRowDiff  `json:"extra_on_target"`
	MismatchedRows  []AuditRowDiff  `json:"mismatched_rows"`
	Buckets         []AuditBucket   `json:"buckets"`
}

// AuditRowDiff describes a single row inconsistency found during Merkle reconciliation.
type AuditRowDiff struct {
	PKValue    string         `json:"pk_value"`
	SourceHash string         `json:"source_hash,omitempty"`
	TargetHash string         `json:"target_hash,omitempty"`
	SourceRow  map[string]any `json:"source_row,omitempty"`
	TargetRow  map[string]any `json:"target_row,omitempty"`
}

// NodeRuntimeStats captures live metrics for a running TreeSync node.
type NodeRuntimeStats struct {
	NodeID           string    `json:"node_id"`
	Name             string    `json:"name"`
	Role             string    `json:"role"`
	Level            int       `json:"level"`
	ParentID         string    `json:"parent_id"`
	Path             string    `json:"path"`
	Endpoint         string    `json:"endpoint"`
	Driver           string    `json:"driver"`
	CaptureMode      string    `json:"capture_mode"`
	TransportMode    string    `json:"transport_mode"`
	Online           bool      `json:"online"`
	FailoverActive   bool      `json:"failover_active"`
	FailoverVia      string    `json:"failover_via,omitempty"`
	ConfigVersion    int64     `json:"config_version"`
	OutboxSeq        int64     `json:"outbox_seq"`
	AppliedCount     int64     `json:"applied_count"`
	PendingConflicts int64     `json:"pending_conflicts"`
	PendingDLQ       int64     `json:"pending_dlq"`
	AvgLatencyMS     int64     `json:"avg_latency_ms"`
	LastSyncAt       time.Time `json:"last_sync_at"`
	HLC              string    `json:"hlc"`
}
