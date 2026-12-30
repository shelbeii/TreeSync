export interface BastionConfig {
  enabled: boolean
  host: string
  port: number
  username: string
  password?: string
  private_key_pem?: string
  private_key_path?: string
  known_hosts_path?: string
  host_key_fingerprint?: string
  has_password?: boolean
  has_private_key?: boolean
}

export type UserRole = 'admin' | 'operator' | 'viewer'

export interface ConsoleUser {
  id: string
  username: string
  display_name: string
  role: UserRole
  enabled: boolean
  must_change_password: boolean
  locked: boolean
  locked_until?: string
  failed_login_attempts?: number
  last_login_at?: string
  created_at: string
  updated_at?: string
  created_by?: string
}

export interface AuthStatus {
  auth_required: boolean
  auth_mode?: 'account' | string
  authenticated: boolean
  role: UserRole | ''
  user?: ConsoleUser | null
  demo_endpoints?: boolean
  version?: string
}

export interface LoginResponse {
  token: string
  expires_at: string
  user: ConsoleUser
}

export interface UserListResponse {
  users: ConsoleUser[]
  total: number
}

export interface DBConfig {
  driver: string
  dsn?: string
  schema?: string
  meta_db?: string
  capture_mode: 'trigger_outbox' | 'mysql_binlog' | 'watermark_poll'
}

export type NodeStatus = 'online' | 'paused' | 'unreachable' | 'policy_restricted'

export interface TopologyNode {
  id: string
  name: string
  role: string
  parent_id: string
  level: number
  path: string
  endpoint: string
  transport_mode: 'parent_pull_push' | 'reverse_ws_tunnel' | 'direct_push_pull' | 'ssh_bastion' | ''
  bastion: BastionConfig
  allow_direct_failover: boolean
  db: DBConfig
  online: boolean
  biz_codes?: string[]
  configured_online?: boolean
  reachable?: boolean
  status?: NodeStatus
  probe_error?: string
}

export interface NodeToggleResult {
  node_id: string
  online: boolean
  configured_online: boolean
  reachable: boolean
  status: NodeStatus
  probe_error?: string
  config_version: number
  propagate_errors?: Record<string, string>
}

export interface NodeProbeResult {
  node_id: string
  online: boolean
  configured_online: boolean
  reachable: boolean
  status: NodeStatus
  probe_error?: string
  config_synced: boolean
  config_version: number
}

export interface NodeRuntimeStats {
  node_id: string
  name: string
  role: string
  level: number
  parent_id: string
  path: string
  endpoint: string
  driver: string
  capture_mode: string
  transport_mode: string
  online: boolean
  configured_online?: boolean
  reachable?: boolean
  status?: NodeStatus
  probe_error?: string
  failover_active: boolean
  failover_via?: string
  config_version: number
  outbox_seq: number
  applied_count: number
  pending_conflicts: number
  pending_dlq: number
  open_history_gaps?: number
  avg_latency_ms: number
  latency_samples?: number
  probe_rtt_ms?: number
  last_sync_at: string
  hlc: string
  unreachable_peers?: string[]
  leader_active?: boolean
  priority?: number
  network_zone?: string
  group_id?: string
  position?: GraphNodePosition
}

// ============================= GraphSync Free-Form Multi-Subgraph Types =============================

export type DialDirection = 'source_to_target' | 'target_to_source' | 'mutual'
export type EdgeSyncMode = 'realtime_ws' | 'interval_poll' | 'cron_batch' | 'manual_once'
export type RelayPolicy = 'local_only' | 'relay_all' | 'relay_from_edges'
export type EdgeInitMode = 'from_now' | 'snapshot_and_cdc'
export type ColumnTransformType =
  | 'MASK_PHONE'
  | 'MASK_IDCARD'
  | 'MASK_EMAIL'
  | 'SHA256'
  | 'CONST_VALUE'
  | 'SOURCE_NODE_TAG'
export type GraphConflictStrategy =
  | 'HLC_LWW'
  | 'NODE_PRIORITY_WINS'
  | 'SOURCE_WINS'
  | 'TARGET_WINS'
  | 'HIGHER_LEVEL_WINS'
  | 'LOWER_LEVEL_WINS'
  | 'FIELD_MERGE'
  | 'MANUAL_REVIEW'

export interface GraphNodePosition {
  x: number
  y: number
}

export interface SubgraphGroup {
  id: string
  name: string
  color?: string
  description?: string
  auto_detected?: boolean
}

export interface GraphNode {
  id: string
  name: string
  kind?: string
  role?: string
  priority: number
  network_zone?: string
  endpoint: string
  db: DBConfig
  online: boolean
  group_id?: string
  position: GraphNodePosition
  tags?: string[]
  biz_codes?: string[]
  legacy_parent_id?: string
  legacy_level?: number
}

export interface SyncEdge {
  id: string
  name?: string
  source_node_id: string
  target_node_id: string
  bidirectional: boolean
  enabled: boolean
  dial_direction: DialDirection
  transport_mode: 'parent_pull_push' | 'reverse_ws_tunnel' | 'direct_push_pull' | 'ssh_bastion' | ''
  bastion?: BastionConfig
  sync_mode: EdgeSyncMode
  interval_ms?: number
  cron_expr?: string
  relay_policy: RelayPolicy
  relay_from_edge_ids?: string[]
  template_id?: string
  max_lag_retention_hours?: number
  failover_edge_ids?: string[]
  init_mode?: EdgeInitMode
  source_handle?: string
  target_handle?: string
  description?: string
}

export interface ZonePolicy {
  from_zone: string
  to_zone: string
  allowed: boolean
  require_bastion?: boolean
  reason?: string
}

export interface GraphTopology {
  version: number
  control_plane_node_id?: string
  nodes: Record<string, GraphNode>
  edges: Record<string, SyncEdge>
  groups?: Record<string, SubgraphGroup>
  zone_policies?: ZonePolicy[]
}

export interface ColumnTransform {
  column: string
  type: ColumnTransformType
  value?: unknown
}

export interface EdgeTableRule {
  id: string
  name?: string
  enabled: boolean
  source_table: string
  exclude_tables?: string[]
  target_table?: string
  primary_key?: string
  target_primary_key?: string
  include_columns?: string[]
  exclude_columns?: string[]
  column_mapping?: Record<string, string>
  column_transforms?: ColumnTransform[]
  row_filters?: FilterCondition[]
  conflict_strategy: GraphConflictStrategy
  schema_mismatch_policy: 'IGNORE_EXTRA_COLS' | 'SEND_TO_DLQ'
  sync_ddl?: boolean
  auto_discover?: boolean
  description?: string
}

export interface RuleTemplate {
  id: string
  name: string
  description?: string
  table_rules: EdgeTableRule[]
}

export interface EdgeRuleBinding {
  edge_id: string
  template_id?: string
  table_rules?: EdgeTableRule[]
}

export interface GraphDiagnostic {
  severity: 'error' | 'warning' | 'info'
  code: string
  message: string
  node_ids?: string[]
  edge_ids?: string[]
  table?: string
  fix_hint?: string
}

export interface SubgraphSummary {
  id: string
  name: string
  node_ids: string[]
  edge_ids: string[]
  has_cycle: boolean
  has_diamond: boolean
  has_fan_in: boolean
  topology_shape: 'isolated' | 'tree' | 'dag' | 'bidirectional_pair' | 'mesh_cycle' | string
}

export interface CycleSummary {
  table: string
  node_ids: string[]
  edge_ids: string[]
  safe: boolean
}

export interface DiamondSummary {
  table: string
  source_node_id: string
  target_node_id: string
  edge_ids: string[]
  divergent_projection: boolean
}

export interface FanInSummary {
  target_node_id: string
  target_table: string
  source_node_ids: string[]
  edge_ids: string[]
  has_source_tag_protect: boolean
  has_auto_inc_risk: boolean
}

export interface GraphValidationReport {
  valid: boolean
  errors?: GraphDiagnostic[]
  warnings?: GraphDiagnostic[]
  subgraphs: SubgraphSummary[]
  cycles?: CycleSummary[]
  diamonds?: DiamondSummary[]
  fan_ins?: FanInSummary[]
}

export interface GraphDraftPayload {
  base_version: number
  graph: GraphTopology
  rule_templates: RuleTemplate[]
  edge_bindings: Record<string, EdgeRuleBinding>
  updated_at?: string
}

export interface GraphDiff {
  has_changes: boolean
  added_nodes?: string[]
  updated_nodes?: string[]
  removed_nodes?: string[]
  added_edges?: string[]
  updated_edges?: string[]
  removed_edges?: string[]
  template_change?: boolean
  layout_only?: boolean
}

export interface GraphStateResponse {
  mode: 'tree' | 'graph'
  config_version: number
  demo_mode: boolean
  can_convert_from_tree: boolean
  live: GraphDraftPayload
  draft?: GraphDraftPayload | null
  diff: GraphDiff
  validation?: GraphValidationReport
}

export interface GraphEdgeStatusView {
  edge: SyncEdge
  effective_rules: EdgeTableRule[]
  status: 'active' | 'paused' | 'circuit_open' | 'error' | 'idle' | string
  last_sync_at?: string
  next_cron_at?: string
  last_error?: string
  push_cursor: number
  pull_cursor: number
  ws_connected: boolean
  has_lossy_transform: boolean
}

export interface GraphOverview {
  mode: 'tree' | 'graph'
  config_version: number
  demo_mode: boolean
  has_pending_draft: boolean
  total_nodes: number
  online_nodes: number
  paused_nodes: number
  unreachable_nodes: number
  total_edges: number
  active_edges: number
  total_subgraphs: number
  total_outbox: number
  total_applied: number
  pending_conflicts: number
  pending_dlq: number
  nodes: NodeRuntimeStats[]
  edges: GraphEdgeStatusView[]
  groups?: SubgraphGroup[]
  subgraphs: SubgraphSummary[]
  validation?: GraphValidationReport
}

export interface GraphPublishPreview {
  current_version: number
  next_version: number
  diff: GraphDiff
  validation: GraphValidationReport
  bootstrap_recommended?: string[]
  affected_node_ids?: string[]
}

export interface EdgeProbeResult {
  edge_id: string
  source_node_id: string
  target_node_id: string
  source_to_target_ok: boolean
  source_to_target_rtt_ms?: number
  source_to_target_error?: string
  target_to_source_ok: boolean
  target_to_source_rtt_ms?: number
  target_to_source_error?: string
  recommended_dial: DialDirection
  recommended_transport: SyncEdge['transport_mode']
  recommendation_summary: string
}

export interface GraphNodeTableInfo {
  name: string
  columns: string[]
  primary_keys?: string[]
  has_auto_inc_pk?: boolean
}

export interface TopologyLink {
  from_id: string
  to_id: string
  transport_mode: string
  dial_direction: string
  active: boolean
  status?: 'active' | 'inactive' | 'policy_restricted'
  is_failover: boolean
  policy_note: string
}

export interface ClusterOverview {
  mode?: 'tree' | 'graph'
  config_version: number
  observer_node_id?: string
  observer_node_name?: string
  observer_level?: number
  nodes: NodeRuntimeStats[]
  links: TopologyLink[]
  total_outbox: number
  total_applied: number
  pending_conflicts: number
  pending_dlq: number
  open_history_gaps?: number
  online_nodes: number
  total_nodes: number
  observable_nodes?: number
  policy_restricted_nodes?: number
  paused_nodes?: number
  unreachable_nodes?: number
  failover_active: boolean
}

export interface SidecarPruneReport {
  outbox_deleted: number
  applied_deleted: number
  conflicts_deleted: number
  dlq_deleted: number
  tombstones_deleted: number
  outbox_backlog_rows: number
}

export interface ClusterRuntimeInfo {
  version: string
  node_id: string
  online: boolean
  is_leader: boolean
  open_peers: string[]
  gc_stats: SidecarPruneReport
  reconcile_drift_total: number
  bastion_fallback_total: number
  ws_frames_sent: number
  active_synced_tables: string[]
  skipped_no_pk_tables: string[]
  auto_inc_warn_tables: string[]
}

export interface FilterCondition {
  column: string
  op: string
  value: unknown
}

export type OwnerMode = 'AUTO_ORIGIN' | 'COLUMN' | 'LOOKUP'

export interface OwnerLookupConfig {
  table: string
  key_column: string
  value_column: string
  cache_ttl_sec?: number
}

export interface SyncRule {
  id: string
  name: string
  table_name: string
  exclude_tables?: string[]
  enabled: boolean
  primary_key: string
  scope_type: 'BROADCAST' | 'SUBTREE_ROUTED'
  owner_mode?: OwnerMode
  owner_column?: string
  owner_lookup?: OwnerLookupConfig
  owner_mapping?: Record<string, string>
  cascade_to_descendants: boolean
  direction: 'BIDIRECTIONAL' | 'UP_ONLY' | 'DOWN_ONLY'
  include_columns?: string[]
  exclude_columns?: string[]
  row_filters?: FilterCondition[]
  conflict_strategy: 'HLC_LWW' | 'HIGHER_LEVEL_WINS' | 'LOWER_LEVEL_WINS' | 'FIELD_MERGE' | 'MANUAL_REVIEW'
  schema_mismatch_policy: 'IGNORE_EXTRA_COLS' | 'SEND_TO_DLQ'
  sync_ddl?: boolean
  auto_discover?: boolean
  description?: string
}

export interface NetworkCell {
  from_id: string
  to_id: string
  allowed: boolean
  require_bastion: boolean
  reason: string
}

export interface TableMeta {
  name: string
  columns: string[]
  primary_keys?: string[]
  has_auto_inc_pk?: boolean
  matched_rule_id?: string
  matched_rule_name?: string
  is_wildcard_match?: boolean
}

export interface SchemaDiscoveryReport {
  node_id: string
  discovered_tables?: string[]
  added_columns?: Record<string, string[]>
  ddl_events_emitted: number
  skipped_no_pk_tables?: string[]
  auto_inc_warn_tables?: string[]
  active_synced_tables: string[]
}

export interface ColumnCompatibilityIssue {
  column_name: string
  kind: string
  source_type: string
  target_type: string
  severity: 'error' | 'warning' | string
  message: string
}

export interface WholeDBTableBootstrap {
  table_name: string
  table_created: boolean
  columns_added: number
  rows_applied: number
  column_issues?: ColumnCompatibilityIssue[]
  unsafe_changes?: string[]
  error?: string
}

export interface WholeDBBootstrapReport {
  source_node_id: string
  target_node_id: string
  rule_id?: string
  config_version?: number
  status?: 'SUCCESS' | 'PARTIAL_SUCCESS' | 'FAILED' | string
  tables_requested?: number
  tables_created: number
  columns_added: number
  tables_synced: number
  tables_failed?: number
  failed_tables?: string[]
  total_rows_applied: number
  skipped_no_pk_tables?: string[]
  fk_has_cycle?: boolean
  tables: WholeDBTableBootstrap[]
  duration_ms: number
}

export interface BootstrapTablePreview {
  table_name: string
  will_sync_ddl: boolean
  missing_table: boolean
  added_columns?: string[]
  column_issues?: ColumnCompatibilityIssue[]
  unsafe_changes?: string[]
  has_narrowing: boolean
  precheck_error?: string
}

export interface WholeDBBootstrapPreview {
  source_node_id: string
  target_node_id: string
  rule_id?: string
  rule_name?: string
  table_pattern?: string
  config_version: number
  tables: string[]
  table_previews: BootstrapTablePreview[]
  has_narrowing_risks: boolean
  skipped_no_pk_tables?: string[]
  fk_has_cycle?: boolean
}

export interface BootstrapOptions {
  rule_id?: string
  config_version?: number
  tables?: string[]
  allow_narrowing?: boolean
}

export interface WorkbenchQueryOptions {
  after_pk?: string
  limit?: number
  pk?: string
  q?: string
  max_cell_len?: number
  full?: boolean
}

export interface WorkbenchData {
  node_id: string
  table: string
  pk_col: string
  columns: string[]
  rows: Record<string, unknown>[]
  row_keys?: string[]
  owner_mode?: OwnerMode
  row_owners?: Record<string, string>
  has_more?: boolean
  next_after_pk?: string
  limit?: number
  truncated_cols?: boolean
  total_approx?: number
}

export interface ConflictItem {
  node_id: string
  conflict_id: string
  event_id: string
  table_name: string
  pk_column: string
  pk_value: string
  owner_node_id?: string
  strategy: string
  status: 'PENDING' | 'AUTO_RESOLVED' | 'RESOLVED'
  local_data?: Record<string, unknown>
  remote_data?: Record<string, unknown>
  merged_data?: Record<string, unknown>
  local_hlc: string
  remote_hlc: string
  local_node: string
  remote_node: string
  remote_level: number
  resolution?: string
  summary?: string
  created_at: string
  resolved_at?: string
}

export interface HistoryGapRecord {
  gap_id: string
  node_id: string
  kind: 'BINLOG_PURGED' | 'OUTBOX_FORCE_PRUNED' | string
  peer_id?: string
  expected_pos: string
  actual_pos: string
  affected_tables?: string[]
  status: 'OPEN' | 'RESOLVED' | string
  message: string
  resolution_note?: string
  history_complete?: boolean
  detected_at: string
  resolved_at?: string
}

export interface GapRecoveryJob {
  source_capture_position?: string
  table_applied_rows?: number
  table_pending_rows?: number
  job_id: string
  gap_id: string
  node_id: string
  peer_id?: string
  source_node_id: string
  target_node_id: string
  repair_mode: ReconcileRepairMode
  tables: string[]
  completed_tables?: string[]
  current_table?: string
  status: 'RUNNING' | 'PAUSED' | 'VERIFIED' | 'FAILED' | string
  current_state_verified: boolean
  history_complete: boolean
  rows_repaired: number
  rows_concurrent_skipped?: number
  rows_tombstone_protected?: number
  error?: string
  started_at: string
  updated_at: string
  completed_at?: string
}

export interface AuditBucket {
  bucket_id: number
  row_count: number
  hash: string
  divergent?: boolean
}

export interface AuditRowDiff {
  pk_value: string
  source_hash?: string
  target_hash?: string
  source_row?: Record<string, unknown>
  target_row?: Record<string, unknown>
}

interface AuditDetailRow extends AuditRowDiff {
  id: number
  kind: 1 | 2 | 3
  preview_omitted?: boolean
}

export interface AuditDetailPage {
  items: AuditDetailRow[]
  total: number
  page: number
}

export interface AuditReport {
  source_node_id: string
  target_node_id: string
  table_name: string
  hash_version?: number
  checked_at: string
  consistent: boolean
  source_row_count: number
  target_row_count: number
  matched_count: number
  missing_on_target: AuditRowDiff[]
  extra_on_target: AuditRowDiff[]
  mismatched_rows: AuditRowDiff[]
  buckets: AuditBucket[]
  detail_id?: string
  difference_counts?: { missing: number; mismatch: number; extra: number }
  details_truncated?: boolean
}

export interface NodePublishStatus {
  node_id: string
  node_name?: string
  status: 'applied' | 'failed' | 'offline' | 'pending' | string
  active_version?: number
  persisted_version?: number
  config_digest?: string
  activated_at?: string
  error?: string
}

export interface ConfigPublishResult {
  config_version: number
  config_digest?: string
  published_at: string
  total_nodes: number
  applied_nodes: number
  persist_error?: string
  failed_nodes: number
  nodes: NodePublishStatus[]
  propagate_errors?: Record<string, string>
}

export interface RuleImpactPreview {
  config_version: number
  catalog_node_id: string
  draft: SyncRule
  replaces_rule_id?: string
  tables: { table_name: string; previous_rule_id?: string; next_rule_id?: string }[]
  skipped_no_pk_tables?: string[]
  possible_receiver_ids: string[]
}

export type RuleUpsertResponse = SyncRule & {
  config_version?: number
  publish?: ConfigPublishResult
  propagate_errors?: Record<string, string>
}

export interface RuleDeleteResponse {
  deleted: string
  config_version?: number
  publish?: ConfigPublishResult
  propagate_errors?: Record<string, string>
}

export type ReconcileRepairMode = 'MERGE_KEEP_SOURCE' | 'MERGE_KEEP_TARGET' | 'SOURCE_WINS'

export interface ReconcileRepairResult {
  verified_count?: number
  rows_truncated?: boolean
  pending_count?: number
  pages_processed?: number
  rows?: { event_id: string; node_id: string; pk_value: string; status: string; verified: boolean }[]
  repair_id?: string
  planned_count?: number
  repaired_count: number
  applied_count?: number
  skipped_count?: number
  concurrent_skipped_count?: number
  tombstone_protected_count?: number
  dlq_count?: number
  to_target_count?: number
  to_source_count?: number
  deleted_count?: number
  repair_mode?: ReconcileRepairMode
  verified?: boolean
  verify_status?: 'CONSISTENT' | 'DRIFT_REMAINING' | 'VERIFY_FAILED' | 'NOOP' | string
  verify_error?: string
  report: AuditReport
}

export interface WholeDBReconcileReport {
  total_verified_rows?: number
  repair_id?: string
  source_node_id: string
  target_node_id: string
  repair_mode?: ReconcileRepairMode
  consistent: boolean
  verified?: boolean
  verify_status?: 'CONSISTENT' | 'DRIFT_REMAINING' | 'VERIFY_FAILED' | 'NOOP' | string
  verify_error?: string
  total_tables: number
  drifted_tables: number
  total_matched_rows: number
  total_planned_rows?: number
  total_repaired_rows: number
  total_applied_rows?: number
  total_skipped_rows?: number
  total_concurrent_skipped?: number
  total_tombstone_protected?: number
  total_dlq_rows?: number
  total_to_target_rows?: number
  total_to_source_rows?: number
  total_deleted_rows?: number
  reports: AuditReport[]
  duration_ms: number
}

export interface ConflictQueryOptions {
  status?: string
  node_id?: string
  q?: string
  page?: number
  page_size?: number
}

export interface NodeQueryStatus {
  node_id: string
  node_name?: string
  status: 'ok' | 'offline' | 'timeout' | 'policy_restricted' | 'failed' | string
  error?: string
}

export interface QueryCoverage {
  scope: 'all' | 'single' | string
  requested_nodes: number
  queried_nodes: number
  missing_nodes?: string[]
  complete: boolean
  count_scope: 'all_requested_nodes' | 'reachable_nodes_only' | 'no_reachable_nodes' | string
  nodes: NodeQueryStatus[]
}

export interface ConflictPageResponse {
  conflicts: ConflictItem[]
  total: number
  pending_total: number
  page: number
  page_size: number
  has_more: boolean
  coverage?: QueryCoverage
}

export interface DLQQueryOptions {
  status?: string
  node_id?: string
  q?: string
  page?: number
  page_size?: number
  include_payload?: boolean
}

export interface DLQPageResponse {
  items: DLQItem[]
  total: number
  pending_total: number
  page: number
  page_size: number
  has_more: boolean
  coverage?: QueryCoverage
}

export interface EventQueryOptions {
  node_id?: string
  op?: string
  q?: string
  page?: number
  page_size?: number
  limit?: number
  include_payload?: boolean
}

export interface EventPageResponse {
  events: EventItem[]
  total: number
  page: number
  page_size: number
  has_more: boolean
  coverage?: QueryCoverage
}

export interface EventItem {
  observed_on: string
  seq_id: number
  event_id: string
  table_name: string
  op: string
  pk_column: string
  pk_value: string
  owner_node_id?: string
  origin_node_id: string
  origin_level: number
  received_from?: string
  hops?: string[]
  hlc: { physical_ms: number; logical: number; node_id: string }
  changed_cols?: string[]
  before_data?: Record<string, unknown>
  after_data?: Record<string, unknown>
  created_at: string
}

export interface DLQItem {
  node_id: string
  dlq_id: string
  event_id: string
  table_name: string
  pk_value: string
  error_msg: string
  retry_count: number
  status: string
  created_at: string
  payload?: Record<string, unknown>
}

declare global {
  interface Window {
    __TREESYNC_CONFIG__?: {
      apiBase?: string
      localNodeId?: string
      docsUrl?: string
      onboardingDocsUrl?: string
      implDocsUrl?: string
    }
  }
}

const TOKEN_STORAGE_KEY = 'treesync_session_token'
const LEGACY_TOKEN_STORAGE_KEY = 'treesync_console_token'

let onUnauthorizedCb: (() => void) | null = null
let onMustChangePasswordCb: (() => void) | null = null

export function setOnUnauthorized(cb: (() => void) | null) {
  onUnauthorizedCb = cb
}

export function setOnMustChangePassword(cb: (() => void) | null) {
  onMustChangePasswordCb = cb
}

export function getConsoleToken(): string {
  if (typeof window === 'undefined') return ''
  try {
    window.sessionStorage.removeItem(LEGACY_TOKEN_STORAGE_KEY)
    return window.sessionStorage.getItem(TOKEN_STORAGE_KEY) || ''
  } catch {
    return ''
  }
}

export function setConsoleToken(token: string) {
  if (typeof window === 'undefined') return
  try {
    window.sessionStorage.removeItem(LEGACY_TOKEN_STORAGE_KEY)
    const trimmed = token.trim()
    if (trimmed) {
      window.sessionStorage.setItem(TOKEN_STORAGE_KEY, trimmed)
    } else {
      window.sessionStorage.removeItem(TOKEN_STORAGE_KEY)
    }
  } catch {
    // ignore storage errors in private browsing modes
  }
}

export function clearConsoleToken() {
  setConsoleToken('')
}

function sanitizeHref(raw: string | undefined, fallback: string): string {
  const val = (raw || '').trim()
  if (!val) return fallback
  if (val.startsWith('/') && !val.startsWith('//')) return val
  try {
    const u = new URL(val)
    if (u.protocol === 'http:' || u.protocol === 'https:') {
      return val
    }
  } catch {
    // fall through to safe default
  }
  return fallback
}

export function getApiBase(): string {
  const runtimeBase = typeof window !== 'undefined' ? window.__TREESYNC_CONFIG__?.apiBase : undefined
  const envBase = (import.meta as unknown as { env?: Record<string, string> }).env?.VITE_API_BASE
  const raw = (runtimeBase !== undefined && runtimeBase !== '' ? runtimeBase : envBase) || ''
  return raw.replace(/\/+$/, '')
}

export function getMetricsUrl(): string {
  const base = getApiBase()
  return sanitizeHref(`${base}/metrics`, '/metrics')
}

export function getDocsUrl(): string {
  const runtimeDocs = typeof window !== 'undefined' ? window.__TREESYNC_CONFIG__?.docsUrl : undefined
  return sanitizeHref(runtimeDocs, '/docs/index.html')
}

export function getOnboardingDocsUrl(): string {
  const runtimeOnboarding =
    typeof window !== 'undefined' ? window.__TREESYNC_CONFIG__?.onboardingDocsUrl : undefined
  if (runtimeOnboarding) return sanitizeHref(runtimeOnboarding, '/docs/onboarding.html')
  const docs = getDocsUrl()
  if (docs.endsWith('/index.html')) {
    return sanitizeHref(docs.replace(/\/index\.html$/, '/onboarding.html'), '/docs/onboarding.html')
  }
  return '/docs/onboarding.html'
}

export function getImplDocsUrl(): string {
  const runtimeImpl = typeof window !== 'undefined' ? window.__TREESYNC_CONFIG__?.implDocsUrl : undefined
  if (runtimeImpl) return sanitizeHref(runtimeImpl, '/docs/implementation.html')
  const docs = getDocsUrl()
  if (docs.endsWith('/index.html')) {
    return sanitizeHref(docs.replace(/\/index\.html$/, '/implementation.html'), '/docs/implementation.html')
  }
  return '/docs/implementation.html'
}

const inFlightGets = new Map<string, Promise<unknown>>()

export class APIError extends Error {
  constructor(public readonly status: number, message: string) {
    super(message)
    this.name = 'APIError'
  }
}

async function req<T>(path: string, init?: RequestInit): Promise<T> {
  const method = (init?.method || 'GET').toUpperCase()
  const base = getApiBase()
  const token = getConsoleToken()
  const dedupeKey = method === 'GET' && !init?.signal ? `${base}${path}|${token}` : ''

  if (dedupeKey) {
    const pending = inFlightGets.get(dedupeKey)
    if (pending) return pending as Promise<T>
  }

  const exec = (async (): Promise<T> => {
    const headers: Record<string, string> = {
      ...(init?.body !== undefined ? { 'Content-Type': 'application/json' } : {}),
      ...((init?.headers as Record<string, string>) || {}),
    }
    if (token && !headers.Authorization) {
      headers.Authorization = `Bearer ${token}`
    }
    let timeoutId: number | undefined
    let timedOut = false
    let signal = init?.signal
    if (method === 'GET' && !signal && typeof AbortController !== 'undefined') {
      const ac = new AbortController()
      signal = ac.signal
      timeoutId = window.setTimeout(() => {
        timedOut = true
        ac.abort()
      }, 30_000)
    }
    let res: Response
    let text: string
    try {
      res = await fetch(`${base}${path}`, {
        ...init,
        signal,
        headers,
      })
      text = await res.text()
    } catch (err) {
      if (timedOut) {
        throw new APIError(408, '请求超时（30 秒），请检查控制面连接后重试')
      }
      throw err
    } finally {
      if (timeoutId !== undefined) window.clearTimeout(timeoutId)
    }
    let data: Record<string, unknown> = {}
    if (text) {
      try {
        data = JSON.parse(text)
      } catch {
        if (!res.ok) throw new APIError(res.status, `HTTP ${res.status}: ${text.slice(0, 120)}`)
        throw new APIError(res.status, `响应不是有效 JSON（HTTP ${res.status}）：${text.slice(0, 120)}`)
      }
    }
    // Guard against stale pre-login 401 (token === '') or rotated-token 401/403 wiping an active session
    if (
      res.status === 401 &&
      path !== '/api/v1/auth/login' &&
      path !== '/api/v1/auth/logout' &&
      getConsoleToken() === token
    ) {
      clearConsoleToken()
      if (onUnauthorizedCb) onUnauthorizedCb()
    }
    if (res.status === 403 && data.must_change_password === true && getConsoleToken() === token && onMustChangePasswordCb) {
      onMustChangePasswordCb()
    }
    if (!res.ok) {
      throw new APIError(res.status, String(data.error || `HTTP ${res.status}`))
    }
    return data as T
  })()

  if (dedupeKey) {
    inFlightGets.set(dedupeKey, exec)
    const clearPending = () => {
      if (inFlightGets.get(dedupeKey) === exec) {
        inFlightGets.delete(dedupeKey)
      }
    }
    void exec.then(clearPending, clearPending)
  }
  return exec
}

export const api = {
  authStatus: () => req<AuthStatus>('/api/v1/auth/status'),
  login: async (username: string, password: string): Promise<LoginResponse> => {
    const res = await req<LoginResponse>('/api/v1/auth/login', {
      method: 'POST',
      body: JSON.stringify({ username, password }),
    })
    if (res.token) {
      setConsoleToken(res.token)
    }
    return res
  },
  logout: async (): Promise<void> => {
    try {
      await req<{ status: string }>('/api/v1/auth/logout', { method: 'POST' })
    } finally {
      clearConsoleToken()
    }
  },
  changePassword: async (current_password: string, new_password: string): Promise<LoginResponse> => {
    const res = await req<LoginResponse>('/api/v1/auth/change-password', {
      method: 'POST',
      body: JSON.stringify({ current_password, new_password }),
    })
    if (res.token) {
      setConsoleToken(res.token)
    }
    return res
  },
  listUsers: (opts?: { q?: string; role?: string }) => {
    const qs = new URLSearchParams()
    if (opts?.q && opts.q.trim()) qs.set('q', opts.q.trim())
    if (opts?.role && opts.role !== 'all') qs.set('role', opts.role)
    const suffix = qs.toString() ? `?${qs.toString()}` : ''
    return req<UserListResponse>(`/api/v1/users${suffix}`)
  },
  createUser: (payload: { username: string; display_name?: string; password: string; role: UserRole; enabled?: boolean }) =>
    req<{ user: ConsoleUser }>('/api/v1/users', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  updateUser: (id: string, patch: { display_name?: string; role?: UserRole; enabled?: boolean }) =>
    req<{ user: ConsoleUser }>(`/api/v1/users/${encodeURIComponent(id)}`, {
      method: 'PATCH',
      body: JSON.stringify(patch),
    }),
  resetUserPassword: (id: string, password: string) =>
    req<{ status: string }>(`/api/v1/users/${encodeURIComponent(id)}/reset-password`, {
      method: 'POST',
      body: JSON.stringify({ password }),
    }),
  unlockUser: (id: string) =>
    req<{ user: ConsoleUser }>(`/api/v1/users/${encodeURIComponent(id)}/unlock`, {
      method: 'POST',
    }),
  deleteUser: (id: string) =>
    req<{ deleted: string }>(`/api/v1/users/${encodeURIComponent(id)}`, {
      method: 'DELETE',
    }),
  getMetricsText: async (): Promise<string> => {
    const base = getApiBase()
    const token = getConsoleToken()
    const headers: Record<string, string> = {}
    if (token) {
      headers.Authorization = `Bearer ${token}`
    }
    let timeoutId: number | undefined
    let timedOut = false
    let signal: AbortSignal | undefined
    if (typeof AbortController !== 'undefined') {
      const ac = new AbortController()
      signal = ac.signal
      timeoutId = window.setTimeout(() => {
        timedOut = true
        ac.abort()
      }, 30_000)
    }
    let res: Response
    let text: string
    try {
      res = await fetch(`${base}/metrics`, { method: 'GET', headers, signal })
      text = await res.text()
    } catch (err) {
      if (timedOut) {
        throw new APIError(408, '获取监控指标超时（30 秒），请稍后重试')
      }
      throw err
    } finally {
      if (timeoutId !== undefined) window.clearTimeout(timeoutId)
    }
    if (res.status === 401 && token && getConsoleToken() === token) {
      clearConsoleToken()
      if (onUnauthorizedCb) onUnauthorizedCb()
    }
    if (!res.ok) {
      let msg = `HTTP ${res.status}`
      try {
        const parsed = JSON.parse(text) as { error?: string; must_change_password?: boolean }
        if (res.status === 403 && parsed.must_change_password === true && getConsoleToken() === token && onMustChangePasswordCb) {
          onMustChangePasswordCb()
        }
        if (parsed.error) msg = parsed.error
      } catch {
        if (text) msg = `HTTP ${res.status}: ${text.slice(0, 120)}`
      }
      throw new APIError(res.status, msg)
    }
    return text
  },
  overview: () => req<ClusterOverview>('/api/v1/cluster/overview'),
  clusterRuntime: () => req<ClusterRuntimeInfo>('/api/v1/cluster/runtime'),
  runGC: (node_id?: string) =>
    req<{ node_id: string; report: SidecarPruneReport; cumulative: SidecarPruneReport }>('/api/v1/gc/run', {
      method: 'POST',
      body: JSON.stringify(node_id ? { node_id } : {}),
    }),
  listNodes: () => req<{ version: number; nodes: TopologyNode[] }>('/api/v1/topology/nodes'),
  addNode: (node: Partial<TopologyNode>) =>
    req<TopologyNode & { config_version?: number; publish?: ConfigPublishResult; propagate_errors?: Record<string, string> }>('/api/v1/topology/nodes', {
      method: 'POST',
      body: JSON.stringify(node),
    }),
  updateNode: (id: string, patch: Partial<TopologyNode>) =>
    req<TopologyNode & { config_version?: number; publish?: ConfigPublishResult; propagate_errors?: Record<string, string> }>(
      `/api/v1/topology/nodes/${encodeURIComponent(id)}`,
      {
        method: 'PUT',
        body: JSON.stringify(patch),
      },
    ),
  deleteNode: (id: string) =>
    req<{ deleted: string; config_version?: number; publish?: ConfigPublishResult; propagate_errors?: Record<string, string> }>(
      `/api/v1/topology/nodes/${encodeURIComponent(id)}`,
      { method: 'DELETE' },
    ),
  toggleNode: (id: string, online: boolean) =>
    req<NodeToggleResult>(`/api/v1/topology/nodes/${encodeURIComponent(id)}/toggle`, {
      method: 'POST',
      body: JSON.stringify({ online }),
    }),
  probeNode: (id: string) =>
    req<NodeProbeResult>(`/api/v1/topology/nodes/${encodeURIComponent(id)}/probe`, {
      method: 'POST',
    }),
  syncConfig: () =>
    req<{ status: string; config_version: number; errors: Record<string, string>; publish?: ConfigPublishResult }>(
      '/api/v1/topology/config/sync',
      { method: 'POST' },
    ),
  configPublishStatus: () => req<{ publish: ConfigPublishResult | null }>('/api/v1/topology/config/publish-status'),
  networkMatrix: () => req<{ nodes: TopologyNode[]; matrix: NetworkCell[] }>('/api/v1/topology/network-matrix'),

  listRules: () => req<{ version: number; rules: SyncRule[] }>('/api/v1/rules'),
  previewRule: (rule: SyncRule) =>
    req<RuleImpactPreview>('/api/v1/rules/preview', { method: 'POST', body: JSON.stringify(rule) }),
  upsertRule: (rule: SyncRule, expectedVersion?: number) => {
    const query = expectedVersion === undefined ? '' : `?expected_config_version=${expectedVersion}`
    return req<RuleUpsertResponse>(`/api/v1/rules${query}`, { method: 'POST', body: JSON.stringify(rule) })
  },
  deleteRule: (id: string) =>
    req<RuleDeleteResponse>(`/api/v1/rules/${encodeURIComponent(id)}`, { method: 'DELETE' }),
  listTables: () => req<{ tables: TableMeta[] }>('/api/v1/tables'),

  triggerSync: () =>
    req<{ status: string; errors?: Record<string, string>; overview: ClusterOverview }>('/api/v1/sync/trigger', {
      method: 'POST',
    }),
  triggerSnapshot: (table_name: string, source_node_id: string, target_node_id: string) =>
    req<{ applied_rows: number }>('/api/v1/sync/snapshot', {
      method: 'POST',
      body: JSON.stringify({ table_name, source_node_id, target_node_id }),
    }),
  previewBootstrap: (
    source_node_id: string,
    target_node_id: string,
    sync_ddl = true,
    opts?: BootstrapOptions,
  ) =>
    req<WholeDBBootstrapPreview>('/api/v1/sync/bootstrap-preview', {
      method: 'POST',
      body: JSON.stringify({ source_node_id, target_node_id, sync_ddl, ...(opts || {}) }),
    }),
  bootstrapWholeDB: (
    source_node_id: string,
    target_node_id: string,
    sync_ddl = true,
    opts?: BootstrapOptions,
  ) =>
    req<WholeDBBootstrapReport>('/api/v1/sync/bootstrap-db', {
      method: 'POST',
      body: JSON.stringify({ source_node_id, target_node_id, sync_ddl, ...(opts || {}) }),
    }),
  discoverSchema: (node_id?: string) =>
    req<{ reports: SchemaDiscoveryReport[]; errors?: Record<string, string> }>('/api/v1/schema/discover', {
      method: 'POST',
      body: JSON.stringify(node_id ? { node_id } : {}),
    }),

  workbenchQuery: (nodeId: string, table: string, opts?: WorkbenchQueryOptions) => {
    const qs = new URLSearchParams()
    if (opts?.after_pk) qs.set('after_pk', opts.after_pk)
    if (opts?.limit && opts.limit > 0) qs.set('limit', String(opts.limit))
    if (opts?.pk) qs.set('pk', opts.pk)
    if (opts?.q) qs.set('q', opts.q)
    if (opts?.full) qs.set('full', '1')
    else if (typeof opts?.max_cell_len === 'number') qs.set('max_cell_len', String(opts.max_cell_len))
    const suffix = qs.toString() ? `?${qs.toString()}` : ''
    return req<WorkbenchData>(
      `/api/v1/workbench/${encodeURIComponent(nodeId)}/tables/${encodeURIComponent(table)}/rows${suffix}`,
    )
  },
  workbenchGetRow: async (nodeId: string, table: string, pk: string) => {
    const qs = new URLSearchParams({ pk, limit: '1', full: '1' })
    const res = await req<WorkbenchData>(
      `/api/v1/workbench/${encodeURIComponent(nodeId)}/tables/${encodeURIComponent(table)}/rows?${qs.toString()}`,
    )
    if (res.table !== table || res.node_id !== nodeId || res.row_keys?.[0] !== pk || res.truncated_cols) return null
    return res.rows?.[0] ?? null
  },
  workbenchUpsert: (nodeId: string, table: string, row: Record<string, unknown>, sync = true) =>
    req<{ status: string }>(
      `/api/v1/workbench/${encodeURIComponent(nodeId)}/tables/${encodeURIComponent(table)}/rows?sync=${sync}`,
      { method: 'POST', body: JSON.stringify(row) },
    ),
  workbenchDelete: (nodeId: string, table: string, pk: string, sync = true) =>
    req<{ status: string }>(
      `/api/v1/workbench/${encodeURIComponent(nodeId)}/tables/${encodeURIComponent(table)}/rows/${encodeURIComponent(pk)}?sync=${sync}`,
      { method: 'DELETE' },
    ),
  simulateConflict: (scenario: 'manual_finance' | 'field_merge_order') =>
    req<{ status: string; conflicts: ConflictItem[] }>('/api/v1/workbench/simulate-conflict', {
      method: 'POST',
      body: JSON.stringify({ scenario }),
    }),
  injectDrift: (target_node_id: string, table_name: string) =>
    req<{ status: string; pk_value: string }>('/api/v1/workbench/inject-drift', {
      method: 'POST',
      body: JSON.stringify({ target_node_id, table_name }),
    }),
  assignRowOwner: (payload: {
    node_id?: string
    table_name: string
    pk_value: string
    owner_node_id: string
    sync?: boolean
  }) =>
    req<{
      status: string
      node_id: string
      table_name: string
      pk_value: string
      owner_node_id: string
      event_id: string
    }>('/api/v1/ownership/assign', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),

  listConflicts: (opts?: string | ConflictQueryOptions) => {
    const o: ConflictQueryOptions = typeof opts === 'string' ? { status: opts } : opts || {}
    const qs = new URLSearchParams()
    if (o.status) qs.set('status', o.status)
    if (o.node_id && o.node_id !== 'ALL') qs.set('node_id', o.node_id)
    if (o.q && o.q.trim()) qs.set('q', o.q.trim())
    if (o.page && o.page > 0) qs.set('page', String(o.page))
    if (o.page_size && o.page_size > 0) qs.set('page_size', String(o.page_size))
    const suffix = qs.toString() ? `?${qs.toString()}` : ''
    return req<ConflictPageResponse>(`/api/v1/conflicts${suffix}`)
  },
  resolveConflict: (
    nodeId: string,
    conflictId: string,
    choice: 'KEEP_LOCAL' | 'ACCEPT_REMOTE' | 'CUSTOM_MERGE',
    custom_data?: Record<string, unknown>,
  ) =>
    req<{ status: string }>(
      `/api/v1/conflicts/${encodeURIComponent(nodeId)}/${encodeURIComponent(conflictId)}/resolve`,
      { method: 'POST', body: JSON.stringify({ choice, custom_data }) },
    ),

  reconcileCompare: (source_node_id: string, target_node_id: string, table_name: string) =>
    req<AuditReport>('/api/v1/reconcile/compare', {
      method: 'POST',
      body: JSON.stringify({ source_node_id, target_node_id, table_name, paged: true }),
    }),
  reconcileDetails: (id: string, options: { table: string; kind: number; q: string; page: number; size: number }, signal: AbortSignal) => {
    const params = new URLSearchParams({ table: options.table, kind: String(options.kind), q: options.q, page: String(options.page), page_size: String(options.size) })
    return req<AuditDetailPage>(`/api/v1/reconcile/reports/${encodeURIComponent(id)}?${params}`, { signal })
  },
  reconcileDetailRow: (id: string, table: string, row: number, signal: AbortSignal) =>
    req<AuditDetailRow>(`/api/v1/reconcile/reports/${encodeURIComponent(id)}/rows/${row}?${new URLSearchParams({ table })}`, { signal }),
  reconcileRepair: (
    source_node_id: string,
    target_node_id: string,
    table_name: string,
    repair_mode: ReconcileRepairMode = 'MERGE_KEEP_SOURCE',
    repair_id?: string,
  ) =>
    req<ReconcileRepairResult>('/api/v1/reconcile/repair', {
      method: 'POST',
      body: JSON.stringify({ source_node_id, target_node_id, table_name, repair_mode, ...(repair_id ? { repair_id } : {}) }),
    }),
  reconcileCompareDB: (source_node_id: string, target_node_id: string) =>
    req<WholeDBReconcileReport>('/api/v1/reconcile/compare-db', {
      method: 'POST',
      body: JSON.stringify({ source_node_id, target_node_id, paged: true }),
    }),
  reconcileRepairDB: (
    source_node_id: string,
    target_node_id: string,
    repair_mode: ReconcileRepairMode = 'MERGE_KEEP_SOURCE',
    repair_id?: string,
  ) =>
    req<WholeDBReconcileReport>('/api/v1/reconcile/repair-db', {
      method: 'POST',
      body: JSON.stringify({ source_node_id, target_node_id, repair_mode, ...(repair_id ? { repair_id } : {}) }),
    }),

  listEvents: (opts?: string | EventQueryOptions, legacyLimit?: number) => {
    const o: EventQueryOptions =
      typeof opts === 'string' ? { node_id: opts, limit: legacyLimit } : opts || {}
    const qs = new URLSearchParams()
    if (o.node_id && o.node_id !== 'ALL') qs.set('node_id', o.node_id)
    if (o.op && o.op !== 'ALL') qs.set('op', o.op)
    if (o.q && o.q.trim()) qs.set('q', o.q.trim())
    if (o.page && o.page > 0) qs.set('page', String(o.page))
    if (o.page_size && o.page_size > 0) qs.set('page_size', String(o.page_size))
    else if (o.limit && o.limit > 0) qs.set('limit', String(o.limit))
    if (o.include_payload === false) qs.set('include_payload', '0')
    const suffix = qs.toString() ? `?${qs.toString()}` : ''
    return req<EventPageResponse>(`/api/v1/events${suffix}`)
  },
  getEventDetail: (nodeId: string, eventId: string) =>
    req<{ event: EventItem }>(
      `/api/v1/events/${encodeURIComponent(nodeId)}/${encodeURIComponent(eventId)}`,
    ),
  listDLQ: (opts?: string | DLQQueryOptions) => {
    const o: DLQQueryOptions = typeof opts === 'string' ? { status: opts } : opts || {}
    const qs = new URLSearchParams()
    if (o.status) qs.set('status', o.status)
    if (o.node_id && o.node_id !== 'ALL') qs.set('node_id', o.node_id)
    if (o.q && o.q.trim()) qs.set('q', o.q.trim())
    if (o.page && o.page > 0) qs.set('page', String(o.page))
    if (o.page_size && o.page_size > 0) qs.set('page_size', String(o.page_size))
    if (o.include_payload === false) qs.set('include_payload', '0')
    const suffix = qs.toString() ? `?${qs.toString()}` : ''
    return req<DLQPageResponse>(`/api/v1/dlq${suffix}`)
  },
  getDLQDetail: (nodeId: string, dlqId: string) =>
    req<{ item: DLQItem }>(
      `/api/v1/dlq/${encodeURIComponent(nodeId)}/${encodeURIComponent(dlqId)}`,
    ),
  retryAllDLQ: () =>
    req<{ total_pending: number; retried: number; errors?: string[] }>('/api/v1/dlq/retry-all', {
      method: 'POST',
    }),
  retryDLQ: (nodeId: string, dlqId: string) =>
    req<{ status: string }>(`/api/v1/dlq/${encodeURIComponent(nodeId)}/${encodeURIComponent(dlqId)}/retry`, {
      method: 'POST',
    }),
  dismissDLQ: (nodeId: string, dlqId: string) =>
    req<{ status: string }>(`/api/v1/dlq/${encodeURIComponent(nodeId)}/${encodeURIComponent(dlqId)}/dismiss`, {
      method: 'POST',
    }),
  listHistoryGaps: (nodeId?: string) => {
    const qs = nodeId && nodeId !== 'ALL' ? `?node_id=${encodeURIComponent(nodeId)}` : ''
    return req<{ gaps: HistoryGapRecord[]; open_count: number }>(`/api/v1/cluster/gaps${qs}`)
  },
  listGapRecoveryJobs: () => req<{ jobs: GapRecoveryJob[] }>('/api/v1/cluster/gaps/jobs'),
  rebuildHistoryGap: (
    nodeId: string,
    gapId: string,
    opts?: {
      source_node_id?: string
      target_node_id?: string
      repair_mode?: ReconcileRepairMode
      max_tables_per_run?: number
      max_pages_per_run?: number
    },
  ) =>
    req<{ job: GapRecoveryJob; error?: string }>(
      `/api/v1/cluster/gaps/${encodeURIComponent(nodeId)}/${encodeURIComponent(gapId)}/rebuild`,
      { method: 'POST', body: JSON.stringify(opts || {}) },
    ),
  resolveHistoryGap: (nodeId: string, gapId: string, note?: string) =>
    req<{ resolved: boolean; node_id: string; gap_id: string }>(
      `/api/v1/cluster/gaps/${encodeURIComponent(nodeId)}/${encodeURIComponent(gapId)}/resolve`,
      { method: 'POST', ...(note ? { body: JSON.stringify({ note }) } : {}) },
    ),

  // ============================= GraphSync Free-Form Multi-Subgraph APIs =============================
  graphOverview: () => req<GraphOverview>('/api/v1/graph/overview'),
  graphState: () => req<GraphStateResponse>('/api/v1/graph/state'),
  saveGraphDraft: (draft: GraphDraftPayload, expectedVersion?: number) => {
    const query =
      expectedVersion !== undefined && expectedVersion > 0
        ? `?expected_version=${encodeURIComponent(String(expectedVersion))}`
        : ''
    return req<GraphStateResponse>(`/api/v1/graph/draft${query}`, {
      method: 'PUT',
      body: JSON.stringify(draft),
    })
  },
  discardGraphDraft: () =>
    req<GraphStateResponse>('/api/v1/graph/draft', { method: 'DELETE' }),
  validateGraphDraft: (draft: GraphDraftPayload) =>
    req<GraphValidationReport>('/api/v1/graph/validate', {
      method: 'POST',
      body: JSON.stringify(draft),
    }),
  previewGraphPublish: (draft?: GraphDraftPayload) =>
    req<GraphPublishPreview>('/api/v1/graph/publish/preview', {
      method: 'POST',
      ...(draft ? { body: JSON.stringify(draft) } : {}),
    }),
  publishGraphDraft: (expected_version: number, draft?: GraphDraftPayload) =>
    req<{ status: string; publish: ConfigPublishResult; state: GraphStateResponse }>('/api/v1/graph/publish', {
      method: 'POST',
      body: JSON.stringify({ expected_version, ...(draft ? { draft } : {}) }),
    }),
  saveGraphLayout: (positions: Record<string, GraphNodePosition>, groups?: Record<string, SubgraphGroup>) =>
    req<{ status: string }>('/api/v1/graph/layout', {
      method: 'PUT',
      body: JSON.stringify({ positions, ...(groups ? { groups } : {}) }),
    }),
  convertTreeToGraph: (publish = true) =>
    req<{ state: GraphStateResponse; publish?: ConfigPublishResult }>('/api/v1/graph/convert-from-tree', {
      method: 'POST',
      body: JSON.stringify({ publish }),
    }),
  graphNodeTables: (nodeId: string) =>
    req<{ node_id: string; tables: GraphNodeTableInfo[] }>(
      `/api/v1/graph/nodes/${encodeURIComponent(nodeId)}/tables`,
    ),
  graphTriggerEdge: (edgeId: string) =>
    req<{ status: string; edge_id: string }>(
      `/api/v1/graph/edges/${encodeURIComponent(edgeId)}/trigger`,
      { method: 'POST' },
    ),
  graphProbeEdge: (edgeId: string) =>
    req<EdgeProbeResult>(`/api/v1/graph/edges/${encodeURIComponent(edgeId)}/probe`, {
      method: 'POST',
    }),
  graphCompareEdge: (edgeId: string, table_name?: string) =>
    req<{ edge_id: string; consistent: boolean; reports: AuditReport[] }>(
      `/api/v1/graph/edges/${encodeURIComponent(edgeId)}/compare`,
      { method: 'POST', body: JSON.stringify(table_name ? { table_name } : {}) },
    ),
  graphRepairEdge: (edgeId: string, table_name: string, repair_mode: ReconcileRepairMode = 'SOURCE_WINS') =>
    req<{
      edge_id: string
      report: AuditReport
      breakdown?: { applied_count: number; skipped_count: number; deleted_rows?: number; deleted_count?: number }
    }>(
      `/api/v1/graph/edges/${encodeURIComponent(edgeId)}/repair`,
      { method: 'POST', body: JSON.stringify({ table_name, repair_mode }) },
    ),
  graphBootstrapEdge: (edgeId: string) =>
    req<{
      edge_id: string
      tables_synced: number
      applied_rows: number
      tables: { table: string; applied_rows: number; consistent: boolean; source_rows: number; target_rows: number }[]
    }>(`/api/v1/graph/edges/${encodeURIComponent(edgeId)}/bootstrap`, {
      method: 'POST',
    }),
  listGraphTemplates: () => req<{ templates: RuleTemplate[] }>('/api/v1/graph/templates'),
  upsertGraphTemplate: (tpl: RuleTemplate) =>
    req<GraphStateResponse>('/api/v1/graph/templates', {
      method: 'POST',
      body: JSON.stringify(tpl),
    }),
  deleteGraphTemplate: (id: string) =>
    req<GraphStateResponse>(`/api/v1/graph/templates/${encodeURIComponent(id)}`, {
      method: 'DELETE',
    }),
}
