export interface BastionConfig {
  enabled: boolean
  host: string
  port: number
  username: string
  password?: string
  private_key_path?: string
}

export interface DBConfig {
  driver: string
  dsn?: string
  schema?: string
  capture_mode: 'trigger_outbox' | 'mysql_binlog' | 'watermark_poll'
}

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
  failover_active: boolean
  failover_via?: string
  config_version: number
  outbox_seq: number
  applied_count: number
  pending_conflicts: number
  pending_dlq: number
  avg_latency_ms: number
  last_sync_at: string
  hlc: string
}

export interface TopologyLink {
  from_id: string
  to_id: string
  transport_mode: string
  dial_direction: string
  active: boolean
  is_failover: boolean
  policy_note: string
}

export interface ClusterOverview {
  config_version: number
  nodes: NodeRuntimeStats[]
  links: TopologyLink[]
  total_outbox: number
  total_applied: number
  pending_conflicts: number
  pending_dlq: number
  online_nodes: number
  total_nodes: number
  failover_active: boolean
}

export interface FilterCondition {
  column: string
  op: string
  value: unknown
}

export interface SyncRule {
  id: string
  name: string
  table_name: string
  enabled: boolean
  primary_key: string
  scope_type: 'BROADCAST' | 'SUBTREE_ROUTED'
  owner_column?: string
  owner_mapping?: Record<string, string>
  cascade_to_descendants: boolean
  direction: 'BIDIRECTIONAL' | 'UP_ONLY' | 'DOWN_ONLY'
  include_columns?: string[]
  exclude_columns?: string[]
  row_filters?: FilterCondition[]
  conflict_strategy: 'HLC_LWW' | 'HIGHER_LEVEL_WINS' | 'LOWER_LEVEL_WINS' | 'FIELD_MERGE' | 'MANUAL_REVIEW'
  schema_mismatch_policy: 'IGNORE_EXTRA_COLS' | 'SEND_TO_DLQ'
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
}

export interface WorkbenchData {
  node_id: string
  table: string
  pk_col: string
  columns: string[]
  rows: Record<string, unknown>[]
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

export interface AuditReport {
  source_node_id: string
  target_node_id: string
  table_name: string
  checked_at: string
  consistent: boolean
  source_row_count: number
  target_row_count: number
  matched_count: number
  missing_on_target: AuditRowDiff[]
  extra_on_target: AuditRowDiff[]
  mismatched_rows: AuditRowDiff[]
  buckets: AuditBucket[]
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
  payload: Record<string, unknown>
}

declare global {
  interface Window {
    __TREESYNC_CONFIG__?: {
      apiBase?: string
      docsUrl?: string
    }
  }
}

export function getApiBase(): string {
  const runtimeBase = typeof window !== 'undefined' ? window.__TREESYNC_CONFIG__?.apiBase : undefined
  const envBase = (import.meta as unknown as { env?: Record<string, string> }).env?.VITE_API_BASE
  const raw = (runtimeBase !== undefined && runtimeBase !== '' ? runtimeBase : envBase) || ''
  return raw.replace(/\/+$/, '')
}

export function getMetricsUrl(): string {
  const base = getApiBase()
  return `${base}/metrics`
}

export function getDocsUrl(): string {
  const runtimeDocs = typeof window !== 'undefined' ? window.__TREESYNC_CONFIG__?.docsUrl : undefined
  return runtimeDocs || '/docs/index.html'
}

async function req<T>(path: string, init?: RequestInit): Promise<T> {
  const base = getApiBase()
  const res = await fetch(`${base}${path}`, {
    headers: { 'Content-Type': 'application/json', ...(init?.headers || {}) },
    ...init,
  })
  const text = await res.text()
  const data = text ? JSON.parse(text) : {}
  if (!res.ok) {
    throw new Error(data.error || `HTTP ${res.status}`)
  }
  return data as T
}

export const api = {
  overview: () => req<ClusterOverview>('/api/v1/cluster/overview'),
  listNodes: () => req<{ version: number; nodes: TopologyNode[] }>('/api/v1/topology/nodes'),
  addNode: (node: Partial<TopologyNode>) =>
    req<TopologyNode>('/api/v1/topology/nodes', { method: 'POST', body: JSON.stringify(node) }),
  updateNode: (id: string, patch: Partial<TopologyNode>) =>
    req<TopologyNode>(`/api/v1/topology/nodes/${encodeURIComponent(id)}`, {
      method: 'PUT',
      body: JSON.stringify(patch),
    }),
  deleteNode: (id: string) =>
    req<{ deleted: string }>(`/api/v1/topology/nodes/${encodeURIComponent(id)}`, { method: 'DELETE' }),
  toggleNode: (id: string, online: boolean) =>
    req<{ node_id: string; online: boolean }>(`/api/v1/topology/nodes/${encodeURIComponent(id)}/toggle`, {
      method: 'POST',
      body: JSON.stringify({ online }),
    }),
  syncConfig: () =>
    req<{ status: string; config_version: number; errors: Record<string, string> }>('/api/v1/topology/config/sync', {
      method: 'POST',
    }),
  networkMatrix: () => req<{ nodes: TopologyNode[]; matrix: NetworkCell[] }>('/api/v1/topology/network-matrix'),

  listRules: () => req<{ version: number; rules: SyncRule[] }>('/api/v1/rules'),
  upsertRule: (rule: SyncRule) =>
    req<SyncRule>('/api/v1/rules', { method: 'POST', body: JSON.stringify(rule) }),
  deleteRule: (id: string) =>
    req<{ deleted: string }>(`/api/v1/rules/${encodeURIComponent(id)}`, { method: 'DELETE' }),
  listTables: () => req<{ tables: TableMeta[] }>('/api/v1/tables'),

  triggerSync: () => req<{ status: string; overview: ClusterOverview }>('/api/v1/sync/trigger', { method: 'POST' }),
  triggerSnapshot: (table_name: string, source_node_id: string, target_node_id: string) =>
    req<{ applied_rows: number }>('/api/v1/sync/snapshot', {
      method: 'POST',
      body: JSON.stringify({ table_name, source_node_id, target_node_id }),
    }),

  workbenchQuery: (nodeId: string, table: string) =>
    req<WorkbenchData>(`/api/v1/workbench/${encodeURIComponent(nodeId)}/tables/${encodeURIComponent(table)}/rows`),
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

  listConflicts: (status = 'ALL') =>
    req<{ conflicts: ConflictItem[] }>(`/api/v1/conflicts?status=${encodeURIComponent(status)}`),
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
      body: JSON.stringify({ source_node_id, target_node_id, table_name }),
    }),
  reconcileRepair: (source_node_id: string, target_node_id: string, table_name: string) =>
    req<{ repaired_count: number; report: AuditReport }>('/api/v1/reconcile/repair', {
      method: 'POST',
      body: JSON.stringify({ source_node_id, target_node_id, table_name }),
    }),

  listEvents: (nodeId = 'ALL', limit = 80) =>
    req<{ events: EventItem[] }>(`/api/v1/events?node_id=${encodeURIComponent(nodeId)}&limit=${limit}`),
  listDLQ: (status = 'ALL') => req<{ items: DLQItem[] }>(`/api/v1/dlq?status=${encodeURIComponent(status)}`),
  retryDLQ: (nodeId: string, dlqId: string) =>
    req<{ status: string }>(`/api/v1/dlq/${encodeURIComponent(nodeId)}/${encodeURIComponent(dlqId)}/retry`, {
      method: 'POST',
    }),
  dismissDLQ: (nodeId: string, dlqId: string) =>
    req<{ status: string }>(`/api/v1/dlq/${encodeURIComponent(nodeId)}/${encodeURIComponent(dlqId)}/dismiss`, {
      method: 'POST',
    }),
}
