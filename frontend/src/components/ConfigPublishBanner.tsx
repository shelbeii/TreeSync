import React from 'react'
import { RefreshCw } from 'lucide-react'
import { ConfigPublishResult } from '../api/client'
import { ToastType } from '../utils/labels'

export function formatPublishToast(baseMsg: string, pub?: ConfigPublishResult): { msg: string; type: ToastType } {
  if (!pub) {
    return { msg: baseMsg, type: 'success' }
  }
  const offlineCnt = (pub.nodes || []).filter((x) => x.status === 'offline').length
  const pendingCnt = (pub.nodes || []).filter((x) => x.status === 'pending').length
  if (pub.failed_nodes > 0) {
    const failedNames = (pub.nodes || [])
      .filter((x) => x.status === 'failed')
      .map((x) => x.node_name || x.node_id)
      .join('、')
    return {
      msg: `${baseMsg}（配置 v${pub.config_version} 已生效 ${pub.applied_nodes}/${pub.total_nodes}，${pub.failed_nodes} 个节点待重试：${failedNames}）`,
      type: 'warning',
    }
  }
  if (pendingCnt > 0 || pub.persist_error) {
    return {
      msg: `${baseMsg}（配置 v${pub.config_version} 已确认 ${pub.applied_nodes}/${pub.total_nodes}，待确认 ${pendingCnt}）${pub.persist_error ? '，发布报告保存失败' : ''}`,
      type: 'warning',
    }
  }
  if (offlineCnt > 0) {
    return {
      msg: `${baseMsg}（配置 v${pub.config_version} 已下发 ${pub.applied_nodes} 台在线节点，${offlineCnt} 台暂停/离线节点将在恢复上线后自动追平）`,
      type: 'warning',
    }
  }
  return {
    msg: `${baseMsg}（配置 v${pub.config_version} 已在全部 ${pub.applied_nodes}/${pub.total_nodes} 个节点生效）`,
    type: 'success',
  }
}

interface Props {
  publishReport: ConfigPublishResult | null
  retrying: boolean
  canWrite?: boolean
  onRetry: () => void
  onDismiss: () => void
}

export const ConfigPublishBanner: React.FC<Props> = ({ publishReport, retrying, canWrite = true, onRetry, onDismiss }) => {
  if (!publishReport || !publishReport.nodes || publishReport.nodes.length === 0) {
    return null
  }
  const hasIncomplete = publishReport.applied_nodes < publishReport.total_nodes
  const offlineCount = publishReport.nodes.filter((n) => n.status === 'offline').length
  const failedNodes = publishReport.nodes.filter((n) => n.status === 'failed')

  return (
    <div
      className={`banner ${publishReport.failed_nodes > 0 || hasIncomplete ? 'banner-warning' : 'banner-info'}`}
      style={{ flexDirection: 'column', alignItems: 'stretch', gap: 8 }}
    >
      <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', flexWrap: 'wrap', gap: 8 }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: 8, flexWrap: 'wrap', fontSize: 12.5 }}>
          <strong>最近配置发布 v{publishReport.config_version}</strong>
          {publishReport.config_digest && <code className="mono">#{publishReport.config_digest}</code>}
          <span className="badge badge-green">
            已生效 {publishReport.applied_nodes}/{publishReport.total_nodes}
          </span>
          {hasIncomplete && (
            <span className="badge badge-red">
              待生效 {publishReport.total_nodes - publishReport.applied_nodes}
            </span>
          )}
          {publishReport.persist_error && (
            <span className="badge badge-amber" title={publishReport.persist_error}>
              报告保存失败
            </span>
          )}
          {offlineCount > 0 && <span className="badge badge-slate">离线/暂停 {offlineCount}</span>}
        </div>
        <div style={{ display: 'flex', gap: 6 }}>
          {canWrite && hasIncomplete && (
            <button
              type="button"
              className="btn btn-sm btn-primary"
              disabled={retrying}
              onClick={onRetry}
            >
              <RefreshCw size={12} className={retrying ? 'spin' : ''} />
              {retrying ? '重推中...' : `重试下发 v${publishReport.config_version}`}
            </button>
          )}
          <button type="button" className="btn btn-sm" onClick={onDismiss}>
            收起
          </button>
        </div>
      </div>

      <div style={{ display: 'flex', gap: 6, flexWrap: 'wrap' }}>
        {publishReport.nodes.map((np) => {
          const actTime = np.activated_at
            ? new Date(np.activated_at).toLocaleTimeString('zh-CN', { hour12: false })
            : ''
          return (
            <span
              key={np.node_id}
              className={`badge ${
                np.status === 'applied'
                  ? 'badge-green'
                  : np.status === 'failed'
                    ? 'badge-red'
                    : np.status === 'pending'
                      ? 'badge-amber'
                      : 'badge-slate'
              }`}
              title={
                np.error ||
                `已生效 v${np.active_version || publishReport.config_version}${actTime ? ` · 生效时间 ${actTime}` : ''}${np.config_digest ? ` · 摘要 ${np.config_digest}` : ''}`
              }
            >
              {np.node_name || np.node_id}：
              {np.status === 'applied'
                ? `已生效${actTime ? ` (${actTime})` : ''}`
                : np.status === 'failed'
                  ? '下发失败'
                  : np.status === 'pending'
                    ? '待确认'
                    : '暂停/离线'}
            </span>
          )
        })}
      </div>

      {failedNodes.length > 0 && (
        <div style={{ fontSize: 12, color: 'var(--warning)', display: 'grid', gap: 2 }}>
          {failedNodes.map((np) => (
            <div key={np.node_id}>
              <strong>{np.node_name || np.node_id}</strong>：{np.error || '下发失败'}
            </div>
          ))}
        </div>
      )}
    </div>
  )
}
