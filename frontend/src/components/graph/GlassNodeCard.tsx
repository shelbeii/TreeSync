import React from 'react'
import { Handle, NodeProps, Position } from '@xyflow/react'
import { AlertTriangle, Database, Radio, ShieldAlert, Zap } from 'lucide-react'
import { GraphNode, NodeRuntimeStats } from '../../api/client'
import { formatLatencyMS, GRAPH_NODE_ROLE_LABELS, resolveNodeStatus } from '../../utils/labels'

export interface GlassNodeData extends Record<string, unknown> {
  graphNode: GraphNode
  stats?: NodeRuntimeStats
  accentColor: string
  editMode: boolean
  isNewDraft?: boolean
  isEditedDraft?: boolean
  hasError?: boolean
  hasWarning?: boolean
  dimmed?: boolean
  highlighted?: boolean
  onQuickEdit?: (nodeId: string) => void
}

export const GlassNodeCard: React.FC<NodeProps> = React.memo(({ data, selected }) => {
  const d = data as unknown as GlassNodeData
  const gn = d.graphNode
  const st = d.stats
  const status = st ? resolveNodeStatus(st) : gn.online ? 'online' : 'paused'
  const roleLabel = GRAPH_NODE_ROLE_LABELS[gn.role || ''] || gn.role || '节点'

  const statusColor =
    status === 'online'
      ? '#34d399'
      : status === 'paused'
        ? '#94a3b8'
        : status === 'policy_restricted'
          ? '#8b5cf6'
          : '#f87171'

  const driverShort = (gn.db?.driver || st?.driver || 'sqlite').toUpperCase()
  const outbox = st?.outbox_seq ?? 0
  const applied = st?.applied_count ?? 0
  const conflicts = st?.pending_conflicts ?? 0
  const dlq = st?.pending_dlq ?? 0
  const rtt = st?.probe_rtt_ms ?? st?.avg_latency_ms

  const cls = [
    'gs-node-card',
    selected ? 'is-selected' : '',
    d.editMode ? 'is-edit-mode' : '',
    d.hasError ? 'has-error' : d.hasWarning ? 'has-warning' : '',
    d.dimmed ? 'is-dimmed' : '',
    d.highlighted ? 'is-highlighted' : '',
    status === 'paused' ? 'is-paused' : '',
    status === 'unreachable' ? 'is-offline' : '',
  ]
    .filter(Boolean)
    .join(' ')

  return (
    <div
      className={cls}
      style={{ '--gs-accent': d.accentColor || '#38bdf8' } as React.CSSProperties}
      tabIndex={0}
      role="button"
      aria-label={`节点 ${gn.name} (${gn.id})，${roleLabel}`}
      onKeyDown={(e) => {
        if (e.key === 'Enter' || e.key === ' ') {
          e.preventDefault()
          e.stopPropagation()
          d.onQuickEdit?.(gn.id)
        }
      }}
    >
      {/* 4-way magnetic drag ports for free-form Neo4j-style connection dragging */}
      <Handle id="top" type="source" position={Position.Top} className="gs-handle gs-handle-top" />
      <Handle id="right" type="source" position={Position.Right} className="gs-handle gs-handle-right" />
      <Handle id="bottom" type="source" position={Position.Bottom} className="gs-handle gs-handle-bottom" />
      <Handle id="left" type="source" position={Position.Left} className="gs-handle gs-handle-left" />

      <div className="gs-node-accent-bar" />

      <div className="gs-node-head">
        <div className="gs-node-title-row">
          <span
            className={`gs-status-dot ${status === 'online' ? 'is-pulse' : ''}`}
            style={{ background: statusColor, boxShadow: `0 0 10px ${statusColor}` }}
          />
          <span className="gs-node-name" title={gn.name}>
            {gn.name}
          </span>
        </div>
        <div className="gs-node-badges">
          {d.isNewDraft && <span className="gs-mini-pill gs-pill-new">新增</span>}
          {!d.isNewDraft && d.isEditedDraft && <span className="gs-mini-pill gs-pill-edit">待发</span>}
          <span className="gs-mini-pill gs-pill-prio" title="节点权重（NODE_PRIORITY_WINS 冲突仲裁依据）">
            P{gn.priority ?? 50}
          </span>
        </div>
      </div>

      <div className="gs-node-sub">
        <span className="mono gs-node-id" title={gn.id}>
          {gn.id}
        </span>
        <span className="gs-node-role">{roleLabel}</span>
      </div>

      <div className="gs-node-meta-row">
        <span className="gs-meta-chip">
          <Database size={10} />
          {driverShort}
        </span>
        {gn.network_zone ? (
          <span className="gs-meta-chip" title={`网络区域：${gn.network_zone}`}>
            <Radio size={10} />
            {gn.network_zone}
          </span>
        ) : null}
        {rtt !== undefined && rtt > 0 ? (
          <span className="gs-meta-chip gs-meta-rtt">
            <Zap size={10} />
            {formatLatencyMS(rtt)}
          </span>
        ) : null}
      </div>

      <div className="gs-node-metrics">
        <div className="gs-metric-cell">
          <span className="gs-metric-k">Outbox</span>
          <span className="gs-metric-v mono">{outbox}</span>
        </div>
        <div className="gs-metric-sep" />
        <div className="gs-metric-cell">
          <span className="gs-metric-k">已应用</span>
          <span className="gs-metric-v mono">{applied}</span>
        </div>
        {(conflicts > 0 || dlq > 0 || d.hasError) && (
          <>
            <div className="gs-metric-sep" />
            <div className="gs-metric-alerts">
              {conflicts > 0 && (
                <span className="gs-alert-tag gs-alert-warn" title={`待仲裁冲突 ${conflicts}`}>
                  <AlertTriangle size={10} /> {conflicts}
                </span>
              )}
              {dlq > 0 && (
                <span className="gs-alert-tag gs-alert-err" title={`异常死信 ${dlq}`}>
                  <ShieldAlert size={10} /> {dlq}
                </span>
              )}
              {d.hasError && conflicts === 0 && dlq === 0 && (
                <span className="gs-alert-tag gs-alert-err" title="存在静态校验错误">
                  <AlertTriangle size={10} /> 异常
                </span>
              )}
            </div>
          </>
        )}
      </div>
    </div>
  )
})
