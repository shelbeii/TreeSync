import React from 'react'
import { NodeProps } from '@xyflow/react'
import { Focus, Layers } from 'lucide-react'
import { TOPOLOGY_SHAPE_LABELS } from '../../utils/labels'

export interface SubgraphGroupData extends Record<string, unknown> {
  label: string
  color: string
  shape: string
  nodeCount: number
  edgeCount: number
  hasCycle: boolean
  hasFanIn: boolean
  width: number
  height: number
  onFocusSubgraph?: (subgraphId: string) => void
}

export const SubgraphGroupNode: React.FC<NodeProps> = React.memo(({ id, data }) => {
  const d = data as unknown as SubgraphGroupData
  const shapeText = TOPOLOGY_SHAPE_LABELS[d.shape] || d.shape

  return (
    <div
      className="gs-subgraph-box"
      style={
        {
          width: d.width,
          height: d.height,
          '--gs-sg-color': d.color || '#38bdf8',
        } as React.CSSProperties
      }
    >
      <div className="gs-subgraph-header">
        <div
          className="gs-subgraph-title-wrap"
          title={`${d.label} · ${shapeText} · ${d.nodeCount} 节点 · ${d.edgeCount} 边`}
        >
          <span className="gs-subgraph-dot" />
          <Layers size={13} style={{ flexShrink: 0 }} />
          <span className="gs-subgraph-title" title={d.label}>
            {d.label}
          </span>
          <span className="gs-subgraph-chip">{shapeText}</span>
          <span className="gs-subgraph-count">
            {d.nodeCount} 节点 · {d.edgeCount} 边
          </span>
        </div>
        {d.onFocusSubgraph && (
          <button
            type="button"
            className="gs-subgraph-focus-btn nodrag nopan"
            onClick={(e) => {
              e.stopPropagation()
              d.onFocusSubgraph?.(id.replace(/^sg-box-/, ''))
            }}
            title="聚焦缩放至此子图"
          >
            <Focus size={12} /> 聚焦
          </button>
        )}
      </div>
    </div>
  )
})
