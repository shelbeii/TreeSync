import { NodeRuntimeStats, NodeStatus, SyncRule, TopologyNode } from '../api/client'

export type ToastType = 'success' | 'warning' | 'error' | 'info'

type NodeStatusLike = {
  online?: boolean
  configured_online?: boolean
  reachable?: boolean
  status?: NodeStatus
}

export function resolveNodeStatus(n?: NodeStatusLike | null): NodeStatus {
  if (!n) return 'unreachable'
  if (
    n.status === 'online' ||
    n.status === 'paused' ||
    n.status === 'unreachable' ||
    n.status === 'policy_restricted'
  ) {
    return n.status
  }
  if (n.configured_online === false) return 'paused'
  if (n.online) return 'online'
  return n.configured_online === true ? 'unreachable' : 'paused'
}

export function isNodeConfiguredOnline(n?: NodeStatusLike | null): boolean {
  if (!n) return false
  if (typeof n.configured_online === 'boolean') return n.configured_online
  return resolveNodeStatus(n) !== 'paused'
}

export function nodeStatusLabel(status: NodeStatus, short = false): string {
  switch (status) {
    case 'online':
      return short ? '在线' : '在线运行'
    case 'paused':
      return short ? '已暂停' : '已手动暂停'
    case 'policy_restricted':
      return short ? '策略受限' : '策略受限（当前控制台未探测）'
    case 'unreachable':
      return short ? '不可达' : '网络不可达'
  }
}

export function nodeStatusBadgeClass(status: NodeStatus): string {
  switch (status) {
    case 'online':
      return 'badge-green'
    case 'paused':
      return 'badge-slate'
    case 'policy_restricted':
      return 'badge-purple'
    case 'unreachable':
      return 'badge-red'
  }
}

export function formatProbeError(raw?: string): string {
  if (!raw) return '目标节点暂不可达'
  const lower = raw.toLowerCase()
  if (lower.includes('i/o timeout') || lower.includes('context deadline exceeded') || lower.includes('client.timeout')) {
    return '连接超时（端口可能被防火墙拦截或网络不通）'
  }
  if (lower.includes('connection refused')) {
    return '连接被拒绝（目标服务未启动或端口未监听）'
  }
  if (lower.includes('no route to host') || lower.includes('network is unreachable')) {
    return '网络不可达（路由不通）'
  }
  if (lower.includes('401') || lower.includes('unauthorized') || lower.includes('signature')) {
    return '节点鉴权失败（请检查 cluster_secret 集群密钥是否一致）'
  }
  if (lower.includes('firewall denied') || lower.includes('requires ssh bastion')) {
    return '受跨级网络策略限制，当前控制台无法直连探测（不代表目标节点故障）'
  }
  return raw.length > 96 ? raw.slice(0, 96) + '…' : raw
}

export const TRANSPORT_LABELS: Record<string, string> = {
  '': '根节点',
  reverse_ws_tunnel: '上级反拨隧道（免跳板·低延迟）',
  parent_pull_push: '上级定时拉推（免跳板）',
  direct_push_pull: '上下级双向直连',
  ssh_bastion: 'SSH 跳板机隧道',
  failover_direct: '容灾直连旁路',
}

export const TRANSPORT_SHORT_LABELS: Record<string, string> = {
  '': '根节点',
  reverse_ws_tunnel: '上级反拨隧道',
  parent_pull_push: '上级定时拉推',
  direct_push_pull: '上下级直连',
  ssh_bastion: 'SSH 跳板机',
  failover_direct: '容灾直连旁路',
}

export const CAPTURE_LABELS: Record<string, string> = {
  trigger_outbox: '触发器实时捕获',
  mysql_binlog: 'MySQL 日志流捕获',
  watermark_poll: '时间戳轮询兜底',
}

export const DRIVER_LABELS: Record<string, string> = {
  mysql: 'MySQL (5.6~9.x)',
  mariadb: 'MariaDB (10.2+)',
  postgres: 'PostgreSQL (10+)',
  postgresql: 'PostgreSQL (10+)',
  pg: 'PostgreSQL (10+)',
  sqlite: 'SQLite（轻量库）',
}

export const DIRECTION_LABELS: Record<string, string> = {
  BIDIRECTIONAL: '上下双向同步',
  UP_ONLY: '仅向上汇聚',
  DOWN_ONLY: '仅向下分发',
}

export const SCOPE_LABELS: Record<string, string> = {
  SUBTREE_ROUTED: '按归属子树精准路由',
  BROADCAST: '全树全局广播',
}

export const CONFLICT_STRATEGY_LABELS: Record<string, string> = {
  HLC_LWW: '最新写入优先 (HLC)',
  NODE_PRIORITY_WINS: '节点权重优先',
  SOURCE_WINS: '源端权威覆盖（仅单向）',
  TARGET_WINS: '目标端保留（仅单向）',
  HIGHER_LEVEL_WINS: '上级权威优先',
  LOWER_LEVEL_WINS: '下级节点优先',
  FIELD_MERGE: '字段无损合并',
  MANUAL_REVIEW: '人工仲裁队列',
}

export const DIAL_DIRECTION_LABELS: Record<string, string> = {
  source_to_target: '源端主动拨号（正向推/拉）',
  target_to_source: '目标端主动拨号（穿透反向防火墙）',
  mutual: '双向直连互通',
}

export const EDGE_SYNC_MODE_LABELS: Record<string, string> = {
  realtime_ws: '实时隧道 (WS)',
  interval_poll: '周期轮询',
  cron_batch: 'Cron 定时批处理',
  manual_once: '手动触发',
}

export const RELAY_POLICY_LABELS: Record<string, string> = {
  relay_all: '多跳级联中继 (Relay All)',
  local_only: '仅同步本端变更 (Local Only)',
  relay_from_edges: '仅中继指定入边',
}

export const TRANSFORM_TYPE_LABELS: Record<string, string> = {
  MASK_PHONE: '手机号脱敏 (138****5678)',
  MASK_IDCARD: '证件号脱敏 (保留首6尾4)',
  MASK_EMAIL: '邮箱脱敏 (ab***@domain)',
  SHA256: 'SHA-256 不可逆哈希',
  CONST_VALUE: '固定常量赋值',
  SOURCE_NODE_TAG: '注入源节点 ID（防汇聚主键冲突）',
}

export const TOPOLOGY_SHAPE_LABELS: Record<string, string> = {
  isolated: '独立单节点',
  tree: '层次树形',
  dag: '有向汇聚 DAG',
  bidirectional_pair: '双活对等主主',
  mesh_cycle: '多跳网状/环形',
}

export const GRAPH_NODE_ROLE_LABELS: Record<string, string> = {
  group: '集团总部',
  branch: '区域分支',
  station: '边缘站级',
  primary: '双活主库',
  replica: '只读副本',
  source: '业务源库',
  warehouse: '分析数仓',
  analytics: '实时分析',
  archive: '归档冷库',
  custom: '自定义节点',
}

export const SCHEMA_POLICY_LABELS: Record<string, string> = {
  IGNORE_EXTRA_COLS: '忽略新增列（平滑兼容）',
  SEND_TO_DLQ: '严格校验（差异入异常队列）',
}

export const FILTER_OP_LABELS: Record<string, string> = {
  '=': '等于',
  '!=': '不等于',
  '>': '大于',
  '>=': '大于等于',
  '<': '小于',
  '<=': '小于等于',
  contains: '包含',
  in: '在列表中',
  not_in: '不在列表中',
  is_null: '为空 (IS NULL)',
  is_not_null: '非空 (IS NOT NULL)',
}

export const EVENT_OP_LABELS: Record<string, string> = {
  INSERT: '新增',
  UPDATE: '修改',
  DELETE: '删除',
  REVOKE_DELETE: '作用域撤回',
  REPAIR_UPSERT: '对账修复',
  SNAPSHOT: '快照初始化',
  DDL: '表结构变更',
}

export const CONFLICT_STATUS_LABELS: Record<string, string> = {
  ALL: '全部',
  PENDING: '待人工处理',
  AUTO_RESOLVED: '系统自动解决',
  RESOLVED: '人工已裁决',
}

export const DLQ_STATUS_LABELS: Record<string, string> = {
  ALL: '全部',
  PENDING: '待处理',
  RETRIED: '已重试成功',
  RESOLVED: '已恢复',
  DISMISSED: '已忽略',
}

export const RESOLUTION_LABELS: Record<string, string> = {
  KEEP_LOCAL: '保留本节点数据',
  ACCEPT_REMOTE: '采纳远端数据',
  CUSTOM_MERGE: '手工合并裁决',
}

const LEVEL_NAMES = [
  '根节点',
  '一级节点',
  '二级节点',
  '三级节点',
  '四级节点',
  '五级节点',
  '六级节点',
  '七级节点',
  '八级节点',
  '九级节点',
]

export function levelLabel(level: number): string {
  if (level >= 0 && level < LEVEL_NAMES.length) return LEVEL_NAMES[level]
  return `${level} 级节点`
}

export function levelBadgeClass(level: number): string {
  if (level === 0) return 'badge-blue'
  if (level === 1) return 'badge-purple'
  if (level === 2) return 'badge-green'
  return 'badge-amber'
}

export function transportLabel(mode?: string, short = false): string {
  const key = mode || ''
  if (short) return TRANSPORT_SHORT_LABELS[key] || key
  return TRANSPORT_LABELS[key] || key
}

export function captureLabel(mode?: string): string {
  if (!mode) return '触发器实时捕获'
  return CAPTURE_LABELS[mode] || mode
}

export function driverLabel(driver?: string): string {
  if (!driver) return 'MySQL'
  return DRIVER_LABELS[driver.toLowerCase()] || driver.toUpperCase()
}

export function directionLabel(dir?: string): string {
  if (!dir) return '上下双向同步'
  return DIRECTION_LABELS[dir] || dir
}

export function scopeLabel(scope?: string): string {
  if (!scope) return '按归属子树精准路由'
  return SCOPE_LABELS[scope] || scope
}

export function conflictStrategyLabel(strategy?: string): string {
  if (!strategy) return '最新写入优先'
  return CONFLICT_STRATEGY_LABELS[strategy] || strategy
}

export function eventOpLabel(op?: string): string {
  if (!op) return '-'
  return EVENT_OP_LABELS[op] || op
}

export function eventOpBadgeClass(op?: string): string {
  switch (op) {
    case 'INSERT':
      return 'badge-green'
    case 'UPDATE':
      return 'badge-blue'
    case 'DELETE':
    case 'REVOKE_DELETE':
      return 'badge-red'
    case 'DDL':
      return 'badge-purple'
    case 'REPAIR_UPSERT':
    case 'SNAPSHOT':
      return 'badge-amber'
    default:
      return 'badge-slate'
  }
}

export function filterOpLabel(op?: string): string {
  if (!op) return ''
  return FILTER_OP_LABELS[op] || op
}

export function resolutionLabel(choice?: string, nodeNameMap?: Map<string, string>): string {
  if (!choice) return ''
  if (choice.startsWith('CONVERGED_BY_')) {
    const srcId = choice.slice('CONVERGED_BY_'.length)
    const label = nodeNameMap ? displayNodeName(nodeNameMap, srcId) : srcId
    return `已随「${label}」权威裁决收敛`
  }
  return RESOLUTION_LABELS[choice] || choice
}

export function formatTimestampMs(ms?: number): string {
  if (!ms || ms <= 0) return '尚未同步'
  const d = new Date(ms)
  if (Number.isNaN(d.getTime())) return '尚未同步'
  const pad = (n: number) => String(n).padStart(2, '0')
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`
}

/** Human-readable duration formatter for millisecond latency / RTT values. */
export function formatLatencyMS(ms?: number): string {
  if (ms === undefined || ms === null || !Number.isFinite(ms) || ms < 0) return '--'
  if (ms < 1000) return `${Math.round(ms)}ms`
  if (ms < 60_000) return `${(ms / 1000).toFixed(1)}s`
  const mins = Math.floor(ms / 60_000)
  const secs = Math.round((ms % 60_000) / 1000)
  if (secs === 60) return `${mins + 1}m0s`
  return `${mins}m${secs}s`
}

export function formatIsoTime(iso?: string): string {
  if (!iso) return '-'
  const ms = Date.parse(iso)
  if (!Number.isFinite(ms) || ms <= 0) return '-'
  return formatTimestampMs(ms)
}

export function formatHLCString(hlc?: string): string {
  if (!hlc) return '尚未产生同步事件'
  const parts = hlc.split(':')
  const ms = Number(parts[0])
  if (!Number.isFinite(ms) || ms <= 0) return '尚未产生同步事件'
  return formatTimestampMs(ms)
}

export function buildNodeNameMap(nodes: (TopologyNode | NodeRuntimeStats)[]): Map<string, string> {
  const m = new Map<string, string>()
  for (const n of nodes) {
    const id = 'node_id' in n ? n.node_id : n.id
    m.set(id, n.name || id)
  }
  return m
}

export function displayNodeName(nameMap: Map<string, string>, nodeId?: string): string {
  if (!nodeId) return '-'
  return nameMap.get(nodeId) || nodeId
}

/** Check whether a table_name contains glob wildcards (e.g. "*", "biz_*"). */
export function isWildcardPattern(pattern?: string): boolean {
  if (!pattern) return false
  return /[*?[]/.test(pattern)
}

/** Lightweight glob matcher matching backend Go path.Match semantics for table names. */
export function globMatch(pattern: string, text: string): boolean {
  if (pattern === '*') return true
  let out = '^'
  for (let i = 0; i < pattern.length; i++) {
    const ch = pattern[i]
    if (ch === '*') {
      out += '.*'
    } else if (ch === '?') {
      out += '.'
    } else if (ch === '[') {
      const closeIdx = pattern.indexOf(']', i + 1)
      if (closeIdx > i + 1) {
        let cls = pattern.slice(i + 1, closeIdx)
        if (cls.startsWith('!')) cls = '^' + cls.slice(1)
        out += '[' + cls.replace(/\\/g, '\\\\') + ']'
        i = closeIdx
      } else {
        out += '\\['
      }
    } else if (/[.+^${}()|\\[\]]/.test(ch)) {
      out += '\\' + ch
    } else {
      out += ch
    }
  }
  out += '$'
  try {
    return new RegExp(out, 'i').test(text)
  } catch {
    return pattern.toLowerCase() === text.toLowerCase()
  }
}

/** Match a concrete table against a SyncRule (honoring ExcludeTables & skipping internal _sync_* tables). */
export function ruleMatchesTable(rule: SyncRule, tableName: string): boolean {
  if (!rule.enabled || !tableName) return false
  const lower = tableName.toLowerCase()
  if (lower.startsWith('_sync_') || lower.startsWith('sqlite_')) return false
  for (const ex of rule.exclude_tables || []) {
    const trimmed = ex.trim()
    if (trimmed && globMatch(trimmed, tableName)) return false
  }
  return globMatch(rule.table_name, tableName)
}

/** Find effective SyncRule for a table: concrete rule takes precedence over wildcard rule. */
export function findEffectiveRule(rules: SyncRule[], tableName: string): SyncRule | undefined {
  const exact = rules.find((r) => r.enabled && !isWildcardPattern(r.table_name) && r.table_name === tableName)
  if (exact) return exact
  return rules.find((r) => isWildcardPattern(r.table_name) && ruleMatchesTable(r, tableName))
}

export interface FieldDiffEntry {
  column: string
  sourceVal: string
  targetVal: string
  changed: boolean
}

/** Compute column-by-column visual diff between two row snapshots. */
export function diffRowObjects(
  sourceRow?: Record<string, unknown>,
  targetRow?: Record<string, unknown>,
): FieldDiffEntry[] {
  const keys = Array.from(new Set([...Object.keys(sourceRow || {}), ...Object.keys(targetRow || {})]))
  return keys.map((column) => {
    const sv = sourceRow?.[column]
    const tv = targetRow?.[column]
    const aNull = sv === undefined || sv === null
    const bNull = tv === undefined || tv === null
    const sourceVal = aNull ? 'NULL' : typeof sv === 'object' ? JSON.stringify(sv) : String(sv)
    const targetVal = bNull ? 'NULL' : typeof tv === 'object' ? JSON.stringify(tv) : String(tv)
    return { column, sourceVal, targetVal, changed: aNull !== bNull || (!aNull && sourceVal !== targetVal) }
  })
}
