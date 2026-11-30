import React, { useMemo } from 'react'
import { NodeRuntimeStats, TopologyLink } from '../api/client'
import { driverLabel, levelLabel } from '../utils/labels'

interface Props {
  nodes: NodeRuntimeStats[]
  links: TopologyLink[]
  selectedId: string | null
  onSelect: (node: NodeRuntimeStats) => void
}

const TRANSPORT_STYLE: Record<string, { color: string; label: string }> = {
  reverse_ws_tunnel: { color: '#7c3aed', label: '上级反拨隧道' },
  parent_pull_push: { color: '#2563eb', label: '上级定时拉推' },
  direct_push_pull: { color: '#059669', label: '上下级直连' },
  ssh_bastion: { color: '#0891b2', label: 'SSH 跳板机' },
  failover_direct: { color: '#d97706', label: '容灾直连旁路' },
}

export const TopologyGraph: React.FC<Props> = ({ nodes, links, selectedId, onSelect }) => {
  const layout = useMemo(() => {
    const byLevel = new Map<number, NodeRuntimeStats[]>()
    let maxLevel = 0
    for (const n of nodes) {
      if (n.level > maxLevel) maxLevel = n.level
      const arr = byLevel.get(n.level) || []
      arr.push(n)
      byLevel.set(n.level, arr)
    }

    const width = 980
    const rowHeight = 148
    const height = Math.max(360, (maxLevel + 1) * rowHeight + 60)
    const pos = new Map<string, { x: number; y: number }>()

    for (let lvl = 0; lvl <= maxLevel; lvl++) {
      const row = byLevel.get(lvl) || []
      const count = row.length
      row.forEach((n, idx) => {
        const x = (width / (count + 1)) * (idx + 1)
        const y = 78 + lvl * rowHeight
        pos.set(n.node_id, { x, y })
      })
    }

    return { width, height, pos, maxLevel }
  }, [nodes])

  return (
    <div>
      <div style={{ display: 'flex', gap: 16, flexWrap: 'wrap', marginBottom: 10, fontSize: 12, color: '#475569' }}>
        {Object.entries(TRANSPORT_STYLE).map(([k, v]) => (
          <span key={k} style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
            <span
              style={{
                width: 18,
                height: 3,
                background: v.color,
                display: 'inline-block',
                borderRadius: 2,
              }}
            />
            {v.label}
          </span>
        ))}
        <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
          <span style={{ width: 9, height: 9, borderRadius: '50%', background: '#10b981', display: 'inline-block' }} />
          正常运行
        </span>
        <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
          <span style={{ width: 9, height: 9, borderRadius: '50%', background: '#ef4444', display: 'inline-block' }} />
          离线 / 已暂停
        </span>
      </div>

      <svg
        className="topo-svg"
        viewBox={`0 0 ${layout.width} ${layout.height}`}
        style={{ height: Math.min(520, layout.height) }}
      >
        <defs>
          <marker id="arrow-blue" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
            <path d="M 0 1 L 10 5 L 0 9 z" fill="#2563eb" />
          </marker>
          <marker id="arrow-amber" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
            <path d="M 0 1 L 10 5 L 0 9 z" fill="#d97706" />
          </marker>
        </defs>

        {/* Level divider labels */}
        {Array.from({ length: layout.maxLevel + 1 }).map((_, lvl) => {
          const y = 78 + lvl * 148
          return (
            <g key={lvl}>
              <line x1={12} y1={y} x2={layout.width - 12} y2={y} stroke="#e2e8f0" strokeDasharray="3 6" />
              <text x={18} y={y - 44} fontSize={11} fill="#64748b" fontWeight={600}>
                {levelLabel(lvl)}
              </text>
            </g>
          )
        })}

        {/* Links */}
        {links.map((lk, i) => {
          const from = layout.pos.get(lk.from_id)
          const to = layout.pos.get(lk.to_id)
          if (!from || !to) return null
          const st = TRANSPORT_STYLE[lk.transport_mode] || { color: '#64748b', label: lk.transport_mode }
          const stroke = lk.active ? st.color : '#cbd5e1'

          const dx = to.x - from.x
          const midX = (from.x + to.x) / 2 + (lk.is_failover ? (dx <= 0 ? -125 : 125) : 0)
          const midY = (from.y + to.y) / 2
          const d = `M ${from.x} ${from.y + 34} Q ${midX} ${midY} ${to.x} ${to.y - 34}`

          return (
            <g key={`${lk.from_id}-${lk.to_id}-${i}`}>
              <path
                d={d}
                fill="none"
                stroke={stroke}
                strokeWidth={lk.is_failover ? 2.8 : 2.2}
                className={lk.active ? 'flow-animated' : ''}
                strokeOpacity={lk.active ? 0.92 : 0.45}
                markerEnd={lk.is_failover ? 'url(#arrow-amber)' : 'url(#arrow-blue)'}
              />
              <rect
                x={midX - 48}
                y={midY - 10}
                width={96}
                height={18}
                rx={9}
                fill={lk.is_failover ? '#fffbeb' : '#ffffff'}
                stroke={stroke}
                strokeWidth={1}
              />
              <text x={midX} y={midY + 3} textAnchor="middle" fontSize={10} fontWeight={600} fill={lk.active ? st.color : '#94a3b8'}>
                {st.label}
              </text>
            </g>
          )
        })}

        {/* Nodes */}
        {nodes.map((n) => {
          const p = layout.pos.get(n.node_id)
          if (!p) return null
          const selected = selectedId === n.node_id
          const borderColor = !n.online
            ? '#ef4444'
            : selected
              ? '#2563eb'
              : n.failover_active
                ? '#d97706'
                : n.level === 0
                  ? '#1d4ed8'
                  : n.level === 1
                    ? '#7c3aed'
                    : '#059669'

          return (
            <g
              key={n.node_id}
              transform={`translate(${p.x - 98}, ${p.y - 34})`}
              style={{ cursor: 'pointer' }}
              onClick={() => onSelect(n)}
            >
              <rect
                width={196}
                height={68}
                rx={10}
                fill={!n.online ? '#fef2f2' : '#ffffff'}
                stroke={borderColor}
                strokeWidth={selected ? 2.8 : 1.7}
                filter="drop-shadow(0 2px 4px rgba(15,23,42,0.08))"
              />
              <circle cx={16} cy={19} r={5} fill={n.online ? '#10b981' : '#ef4444'} />
              <text x={27} y={23} fontSize={12.5} fontWeight={700} fill="#0f172a">
                {n.name.length > 13 ? n.name.slice(0, 13) + '…' : n.name}
              </text>
              <text x={14} y={40} fontSize={10.5} fill="#64748b">
                {driverLabel(n.driver)} · {n.node_id}
              </text>
              <text x={14} y={56} fontSize={10.5} fill="#475569">
                已发变更 {n.outbox_seq} · 已同步 {n.applied_count}
              </text>
              {n.failover_active && (
                <g transform="translate(128, 44)">
                  <rect width={60} height={16} rx={8} fill="#fef3c7" stroke="#f59e0b" />
                  <text x={30} y={11.5} textAnchor="middle" fontSize={9.5} fontWeight={700} fill="#b45309">
                    容灾直连
                  </text>
                </g>
              )}
            </g>
          )
        })}
      </svg>
    </div>
  )
}
