import { NodeRuntimeStats, TopologyNode } from '../api/client'

export type ToastType = 'success' | 'warning' | 'error' | 'info'

export const TRANSPORT_LABELS: Record<string, string> = {
  '': '集团根节点',
  reverse_ws_tunnel: '上级反拨隧道（免跳板·低延迟）',
  parent_pull_push: '上级定时拉推（免跳板）',
  direct_push_pull: '上下级双向直连',
  ssh_bastion: 'SSH 跳板机隧道',
  failover_direct: '容灾直连旁路',
}

export const TRANSPORT_SHORT_LABELS: Record<string, string> = {
  '': '集团根节点',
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
  mysql: 'MySQL',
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
  HLC_LWW: '最新写入优先',
  HIGHER_LEVEL_WINS: '上级权威优先',
  LOWER_LEVEL_WINS: '现场站级优先',
  FIELD_MERGE: '字段无损合并',
  MANUAL_REVIEW: '人工仲裁队列',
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
}

export const EVENT_OP_LABELS: Record<string, string> = {
  INSERT: '新增',
  UPDATE: '修改',
  DELETE: '删除',
  REPAIR_UPSERT: '对账修复',
  SNAPSHOT: '快照初始化',
}

export const CONFLICT_STATUS_LABELS: Record<string, string> = {
  ALL: '全部',
  PENDING: '待人工处理',
  AUTO_RESOLVED: '系统自动解决',
  RESOLVED: '人工已裁决',
}

export const DLQ_STATUS_LABELS: Record<string, string> = {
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

export function levelLabel(level: number): string {
  if (level === 0) return '集团级'
  if (level === 1) return '分公司级'
  if (level === 2) return '站级'
  return `${level} 级子站`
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
