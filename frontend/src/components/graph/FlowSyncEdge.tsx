import React from 'react'
import { BaseEdge, EdgeLabelRenderer, EdgeProps, getBezierPath } from '@xyflow/react'
import { AlertTriangle, CalendarClock, Hand, PauseCircle, RefreshCw, Shield, Zap } from 'lucide-react'
import { EdgeTableRule, SyncEdge } from '../../api/client'

export interface FlowSyncEdgeData extends Record<string, unknown> {
  syncEdge: SyncEdge
  effectiveRules: EdgeTableRule[]
  status: string
  hasLossyTransform: boolean
  wsConnected?: boolean
  lastError?: string
  curvatureOffset: number
  labelT?: number
  labelOffsetX?: number
  labelOffsetY?: number
  isNewDraft?: boolean
  isEditedDraft?: boolean
  hasError?: boolean
  hasWarning?: boolean
  dimmed?: boolean
  highlighted?: boolean
  onSelectEdge?: (edgeId: string) => void
}

function getOffsetBezierPath(
  sourceX: number,
  sourceY: number,
  targetX: number,
  targetY: number,
  offset: number,
  t = 0.5,
): [string, number, number] {
  const mx = (sourceX + targetX) / 2
  const my = (sourceY + targetY) / 2
  const dx = targetX - sourceX
  const dy = targetY - sourceY
  const dist = Math.hypot(dx, dy) || 1
  const nx = -dy / dist
  const ny = dx / dist
  const cx = mx + nx * offset
  const cy = my + ny * offset
  const path = `M ${sourceX},${sourceY} Q ${cx},${cy} ${targetX},${targetY}`
  const mt = 1 - t
  const labelX = mt * mt * sourceX + 2 * mt * t * cx + t * t * targetX
  const labelY = mt * mt * sourceY + 2 * mt * t * cy + t * t * targetY
  return [path, labelX, labelY]
}

/**
 * Evaluates the exact point B(t) on a cubic SVG path "M sx,sy C c1x,c1y c2x,c2y tx,ty"
 * returned by React Flow's getBezierPath so staggered edge pills sit precisely on their own curve.
 */
function pointOnCubicSVGPath(svgPath: string, t: number): [number, number] | null {
  const nums = svgPath.match(/-?\d+(?:\.\d+)?(?:e[+-]?\d+)?/gi)
  if (!nums || nums.length < 8) return null
  const [sx, sy, c1x, c1y, c2x, c2y, tx, ty] = nums.map(Number)
  const mt = 1 - t
  const x = mt * mt * mt * sx + 3 * mt * mt * t * c1x + 3 * mt * t * t * c2x + t * t * t * tx
  const y = mt * mt * mt * sy + 3 * mt * mt * t * c1y + 3 * mt * t * t * c2y + t * t * t * ty
  return [x, y]
}

export const FlowSyncEdge: React.FC<EdgeProps> = React.memo(
  ({
    id,
    sourceX,
    sourceY,
    targetX,
    targetY,
    sourcePosition,
    targetPosition,
    selected,
    data,
    markerEnd,
    markerStart,
  }) => {
    const d = (data || {}) as unknown as FlowSyncEdgeData
    const edge = d.syncEdge
    const offset = d.curvatureOffset || 0
    const labelT = typeof d.labelT === 'number' ? d.labelT : 0.5

    let edgePath = ''
    let labelX = 0
    let labelY = 0

    if (Math.abs(offset) > 1) {
      ;[edgePath, labelX, labelY] = getOffsetBezierPath(sourceX, sourceY, targetX, targetY, offset, labelT)
    } else {
      ;[edgePath, labelX, labelY] = getBezierPath({
        sourceX,
        sourceY,
        sourcePosition,
        targetX,
        targetY,
        targetPosition,
        curvature: 0.34,
      })
      if (Math.abs(labelT - 0.5) > 0.01) {
        const pt = pointOnCubicSVGPath(edgePath, labelT)
        if (pt) {
          labelX = pt[0]
          labelY = pt[1]
        }
      }
    }
    labelX += d.labelOffsetX || 0
    labelY += d.labelOffsetY || 0

    const enabled = edge?.enabled !== false
    const syncMode = edge?.sync_mode || 'interval_poll'

    let stroke = '#38bdf8'
    if (d.hasError) {
      stroke = '#fb7185'
    } else if (!enabled || d.status === 'paused') {
      stroke = '#64748b'
    } else if (d.status === 'error' || d.status === 'circuit_open') {
      stroke = '#f87171'
    } else if (syncMode === 'realtime_ws') {
      stroke = '#22d3ee'
    } else if (syncMode === 'interval_poll') {
      stroke = '#34d399'
    } else if (syncMode === 'cron_batch') {
      stroke = '#fbbf24'
    } else if (syncMode === 'manual_once') {
      stroke = '#94a3b8'
    }

    const strokeDasharray = !enabled
      ? '6 6'
      : syncMode === 'cron_batch'
        ? '8 5'
        : syncMode === 'manual_once'
          ? '3 5'
          : undefined

    const activeFlow =
      enabled &&
      !d.hasError &&
      d.status !== 'paused' &&
      d.status !== 'error' &&
      d.status !== 'circuit_open' &&
      (syncMode === 'realtime_ws' || syncMode === 'interval_poll')

    const enabledRules = (d.effectiveRules || []).filter((r) => r.enabled)
    const labelText = edge?.name || `${enabledRules.length} 张表`

    const modeIcon = !enabled ? (
      <PauseCircle size={11} />
    ) : d.hasError ? (
      <AlertTriangle size={11} />
    ) : syncMode === 'realtime_ws' ? (
      <Zap size={11} />
    ) : syncMode === 'cron_batch' ? (
      <CalendarClock size={11} />
    ) : syncMode === 'manual_once' ? (
      <Hand size={11} />
    ) : (
      <RefreshCw size={11} />
    )

    return (
      <>
        {/* Soft glow under-path for selected / highlighted / realtime edges */}
        {(selected || d.highlighted || d.hasError) && (
          <path
            d={edgePath}
            fill="none"
            stroke={stroke}
            strokeWidth={selected ? 7 : 5}
            strokeOpacity={d.hasError ? 0.35 : 0.24}
            className="react-flow__edge-path"
            style={{ pointerEvents: 'none' }}
          />
        )}

        <BaseEdge
          id={id}
          path={edgePath}
          markerEnd={markerEnd}
          markerStart={edge?.bidirectional ? markerStart : undefined}
          style={{
            stroke,
            strokeWidth: selected ? 2.8 : d.highlighted ? 2.5 : 2,
            strokeDasharray,
            opacity: d.dimmed ? 0.18 : enabled ? 0.94 : 0.52,
            transition: 'stroke 0.2s, stroke-width 0.2s, opacity 0.2s',
          }}
        />

        {/* Smooth CSS-animated flow stream along active edges (never strobes/resets during 60fps node dragging) */}
        {activeFlow && !d.dimmed && (
          <>
            <path
              d={edgePath}
              fill="none"
              stroke={stroke}
              strokeWidth={selected ? 3 : 2.4}
              strokeLinecap="round"
              className="gs-edge-flow-stream"
              style={{
                pointerEvents: 'none',
                animationDuration: syncMode === 'realtime_ws' ? '1.2s' : '2.2s',
              }}
            />
            {edge?.bidirectional && (
              <path
                d={edgePath}
                fill="none"
                stroke="#c084fc"
                strokeWidth={2.2}
                strokeLinecap="round"
                className="gs-edge-flow-stream-rev"
                style={{
                  pointerEvents: 'none',
                  animationDuration: syncMode === 'realtime_ws' ? '1.5s' : '2.6s',
                }}
              />
            )}
          </>
        )}

        <EdgeLabelRenderer>
          <div
            style={{
              position: 'absolute',
              transform: `translate(-50%, -50%) translate(${labelX}px, ${labelY}px)`,
              pointerEvents: 'all',
              opacity: d.dimmed ? 0.22 : 1,
              zIndex: selected ? 40 : d.highlighted ? 30 : d.dimmed ? 1 : 10,
            }}
            className="nodrag nopan"
          >
            <button
              type="button"
              onClick={(ev) => {
                ev.stopPropagation()
                d.onSelectEdge?.(id)
              }}
              className={[
                'gs-edge-pill',
                selected ? 'is-selected' : '',
                d.hasError ? 'has-error' : d.hasWarning ? 'has-warning' : '',
                !enabled ? 'is-paused' : '',
              ]
                .filter(Boolean)
                .join(' ')}
              style={{ '--gs-edge-color': stroke } as React.CSSProperties}
              title={`${edge?.name || id} · ${edge?.bidirectional ? '双向' : '单向'} · ${enabledRules.length} 条生效规则${
                edge?.dial_direction === 'target_to_source' ? ' · 目标端反拨拉取' : ''
              }${d.lastError ? ` · 最近错误：${d.lastError}` : ''}`}
            >
              <span className="gs-edge-pill-icon">{modeIcon}</span>
              <span className="gs-edge-pill-text">{labelText}</span>
              <span className="gs-edge-pill-count">{enabledRules.length}表</span>
              {d.hasLossyTransform && (
                <span className="gs-edge-pill-tag" title="含脱敏/映射/改名等数据转换规则">
                  <Shield size={10} />
                </span>
              )}
              {edge?.dial_direction === 'target_to_source' && (
                <span className="gs-edge-pill-tag gs-tag-rev" title="目标端主动反拨拉取（穿透反向防火墙）">
                  反拨
                </span>
              )}
              {d.isNewDraft && <span className="gs-edge-pill-tag gs-tag-new">新</span>}
            </button>
          </div>
        </EdgeLabelRenderer>
      </>
    )
  },
)
