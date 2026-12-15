import React from 'react'
import { AlertTriangle, WifiOff } from 'lucide-react'
import { NodeQueryStatus, QueryCoverage } from '../api/client'
import { displayNodeName } from '../utils/labels'

interface Props {
  coverage: QueryCoverage | null
  totalCount: number
  pendingCount?: number
  showPending?: boolean
  metricLabel: string
  nodeNameMap: Map<string, string>
}

function queryStatusLabel(st: string): string {
  switch (st) {
    case 'ok':
      return '正常'
    case 'offline':
      return '离线/不可达'
    case 'timeout':
      return '查询超时'
    case 'policy_restricted':
      return '策略受限'
    default:
      return '查询失败'
  }
}

function queryStatusBadgeClass(st: string): string {
  switch (st) {
    case 'ok':
      return 'badge-green'
    case 'timeout':
      return 'badge-amber'
    case 'policy_restricted':
      return 'badge-purple'
    default:
      return 'badge-red'
  }
}

export const QueryCoverageBanner: React.FC<Props> = ({
  coverage,
  totalCount,
  pendingCount = 0,
  showPending = false,
  metricLabel,
  nodeNameMap,
}) => {
  if (!coverage || coverage.requested_nodes === 0) return null

  const missingDetails: NodeQueryStatus[] = (coverage.nodes || []).filter((n) => n.status !== 'ok')

  if (coverage.complete) {
    return (
      <div
        style={{
          fontSize: 12,
          color: 'var(--text-secondary)',
          padding: '8px 14px',
          background: 'rgba(6, 15, 32, 0.42)',
          borderBottom: '1px solid var(--border)',
          display: 'flex',
          justifyContent: 'space-between',
          flexWrap: 'wrap',
          gap: 8,
        }}
      >
        <span>
          节点覆盖范围：已查询 <strong>{coverage.queried_nodes}/{coverage.requested_nodes}</strong> 个节点（全部可达，统计覆盖请求范围内的全部节点）
        </span>
        {showPending && (
          <span>
            全范围待处理 <strong>{pendingCount.toLocaleString()}</strong> 条 · 当前筛选共{' '}
            <strong>{totalCount.toLocaleString()}</strong> 条
          </span>
        )}
      </div>
    )
  }

  // Single-node query where the selected node itself is unreachable / failed
  if (coverage.scope === 'single' && coverage.queried_nodes === 0) {
    const target = missingDetails[0]
    const label = target ? target.node_name || displayNodeName(nodeNameMap, target.node_id) : '目标节点'
    const stText = target ? queryStatusLabel(target.status) : '不可达'
    return (
      <div
        className="banner banner-danger"
        style={{ margin: '10px 14px', fontSize: 12.5, display: 'grid', gap: 4 }}
      >
        <div style={{ display: 'flex', alignItems: 'center', gap: 6, fontWeight: 600 }}>
          <WifiOff size={15} />
          <span>
            目标节点「{label}」当前不可达（{stText}），无法获取{metricLabel}记录（已查询 0/1 个节点）
          </span>
        </div>
        {target?.error && (
          <div style={{ fontSize: 12, opacity: 0.9 }}>
            原因：<span className="mono">{target.error}</span> — 请恢复该节点连接后重新查询，切勿据此判断无待处理事项。
          </div>
        )}
      </div>
    )
  }

  // Partial cluster coverage (e.g. 5/6 nodes reachable or non-root observer policy-restricted nodes)
  const allMissingPolicyRestricted =
    missingDetails.length > 0 && missingDetails.every((m) => m.status === 'policy_restricted')

  return (
    <div
      className={`banner ${allMissingPolicyRestricted ? 'banner-info' : 'banner-warning'}`}
      style={{ margin: '10px 14px', fontSize: 12.5, display: 'grid', gap: 6 }}
    >
      <div style={{ display: 'flex', alignItems: 'center', gap: 6, fontWeight: 600, flexWrap: 'wrap' }}>
        <AlertTriangle size={15} />
        <span>
          已查询 {coverage.queried_nodes}/{coverage.requested_nodes} 个节点，
          {showPending
            ? `已查询节点待处理 ${pendingCount.toLocaleString()} 条（当前筛选共 ${totalCount.toLocaleString()} 条）`
            : `已查询节点共 ${totalCount.toLocaleString()} 条`}
          ；
          {allMissingPolicyRestricted
            ? '其余节点受当前控制台跨级网络策略限制未直接查询（不代表节点故障）。'
            : '统计范围仅包含可达节点，缺失节点可能仍有积压！'}
        </span>
      </div>
      <div style={{ display: 'flex', gap: 6, flexWrap: 'wrap', alignItems: 'center' }}>
        <span style={{ fontSize: 12, fontWeight: 600 }}>缺失节点（{missingDetails.length}）：</span>
        {missingDetails.map((n) => (
          <span
            key={n.node_id}
            className={`badge ${queryStatusBadgeClass(n.status)}`}
            title={n.error || queryStatusLabel(n.status)}
          >
            {n.node_name || displayNodeName(nodeNameMap, n.node_id)} ({n.node_id}) · {queryStatusLabel(n.status)}
          </span>
        ))}
      </div>
    </div>
  )
}
