import React, { useEffect, useMemo, useState } from 'react'
import { AlertTriangle, CheckCircle2, RefreshCw } from 'lucide-react'
import { api, ConflictItem, TopologyNode } from '../api/client'
import {
  buildNodeNameMap,
  CONFLICT_STATUS_LABELS,
  conflictStrategyLabel,
  displayNodeName,
  resolutionLabel,
  ToastType,
} from '../utils/labels'

interface Props {
  onRefresh: () => void
  notify: (msg: string, type?: ToastType) => void
}

const STATUS_TABS = ['ALL', 'PENDING', 'AUTO_RESOLVED', 'RESOLVED'] as const

export const ConflictsPage: React.FC<Props> = ({ onRefresh, notify }) => {
  const [items, setItems] = useState<ConflictItem[]>([])
  const [nodes, setNodes] = useState<TopologyNode[]>([])
  const [filter, setFilter] = useState<string>('ALL')
  const [busy, setBusy] = useState(false)

  const nodeNameMap = useMemo(() => buildNodeNameMap(nodes), [nodes])

  const load = async (st = filter) => {
    const [cRes, nRes] = await Promise.all([api.listConflicts(st), api.listNodes()])
    setItems(cRes.conflicts || [])
    setNodes(nRes.nodes || [])
  }

  useEffect(() => {
    load(filter).catch(() => {})
  }, [filter])

  const resolve = async (c: ConflictItem, choice: 'KEEP_LOCAL' | 'ACCEPT_REMOTE' | 'CUSTOM_MERGE') => {
    setBusy(true)
    try {
      let custom: Record<string, unknown> | undefined
      if (choice === 'CUSTOM_MERGE') {
        custom = { ...(c.local_data || {}), ...(c.remote_data || {}), remark: '管理员手工合并裁决' }
      }
      await api.resolveConflict(c.node_id, c.conflict_id, choice, custom)
      notify(
        `冲突 ${c.table_name}[${c.pk_value}] 已按「${resolutionLabel(choice)}」裁决，权威结果已广播全网收敛！`,
        'success',
      )
      await load(filter)
      onRefresh()
    } catch (e: unknown) {
      notify(`裁决失败：${(e as Error).message}`, 'error')
    } finally {
      setBusy(false)
    }
  }

  return (
    <div>
      <div className="page-tip">
        <strong>使用说明：</strong>
        当多台服务器在离线或并发期间同时修改同一行数据时，系统会按该表配置的冲突策略自动处理并留下审计记录；若配置为「人工仲裁队列」，则会暂停在此处等待管理员对比左右快照后一键裁决，裁决结果将自动同步至全网。
      </div>

      <div className="card">
        <div className="card-header">
          <div className="card-title">
            <AlertTriangle size={17} color="#d97706" />
            <span>冲突审计记录与人工仲裁 ({items.length} 条)</span>
          </div>
          <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap' }}>
            {STATUS_TABS.map((st) => (
              <button
                key={st}
                className={`btn btn-sm ${filter === st ? 'btn-primary' : ''}`}
                onClick={() => setFilter(st)}
              >
                {CONFLICT_STATUS_LABELS[st]}
              </button>
            ))}
            <button className="btn btn-sm" onClick={() => load(filter)}>
              <RefreshCw size={13} /> 刷新
            </button>
          </div>
        </div>
        <div className="card-body">
          {items.length === 0 ? (
            <div style={{ textAlign: 'center', padding: 36, color: '#64748b' }}>
              <CheckCircle2 size={32} color="#10b981" style={{ marginBottom: 8 }} />
              <div>当前没有「{CONFLICT_STATUS_LABELS[filter] || filter}」冲突记录，全网数据同步正常。</div>
            </div>
          ) : (
            items.map((c) => {
              const allKeys = Array.from(
                new Set([
                  ...Object.keys(c.local_data || {}),
                  ...Object.keys(c.remote_data || {}),
                  ...Object.keys(c.merged_data || {}),
                ]),
              ).sort()

              return (
                <div
                  key={`${c.node_id}-${c.conflict_id}`}
                  style={{
                    border: `1px solid ${c.status === 'PENDING' ? '#f59e0b' : '#e2e8f0'}`,
                    borderRadius: 8,
                    marginBottom: 14,
                    overflow: 'hidden',
                  }}
                >
                  <div
                    style={{
                      padding: '10px 14px',
                      background: c.status === 'PENDING' ? '#fffbeb' : '#f8fafc',
                      display: 'flex',
                      justifyContent: 'space-between',
                      alignItems: 'center',
                      flexWrap: 'wrap',
                      gap: 10,
                    }}
                  >
                    <div style={{ display: 'flex', alignItems: 'center', gap: 8, flexWrap: 'wrap' }}>
                      <span
                        className={`badge ${
                          c.status === 'PENDING'
                            ? 'badge-amber'
                            : c.status === 'RESOLVED'
                              ? 'badge-green'
                              : 'badge-blue'
                        }`}
                      >
                        {CONFLICT_STATUS_LABELS[c.status] || c.status}
                      </span>
                      <strong className="mono">
                        {c.table_name}[{c.pk_value}]
                      </strong>
                      <span className="badge badge-purple">{conflictStrategyLabel(c.strategy)}</span>
                      <span style={{ fontSize: 12, color: '#475569' }}>
                        检测节点：<strong>{displayNodeName(nodeNameMap, c.node_id)}</strong> · 本地来源：
                        {displayNodeName(nodeNameMap, c.local_node)} 对比 远端来源：
                        {displayNodeName(nodeNameMap, c.remote_node)}
                      </span>
                    </div>

                    {c.status === 'PENDING' ? (
                      <div style={{ display: 'flex', gap: 6, flexWrap: 'wrap' }}>
                        <button className="btn btn-sm" disabled={busy} onClick={() => resolve(c, 'KEEP_LOCAL')}>
                          保留本节点数据
                        </button>
                        <button
                          className="btn btn-sm btn-primary"
                          disabled={busy}
                          onClick={() => resolve(c, 'ACCEPT_REMOTE')}
                        >
                          采纳远端数据
                        </button>
                        <button
                          className="btn btn-sm btn-success"
                          disabled={busy}
                          onClick={() => resolve(c, 'CUSTOM_MERGE')}
                        >
                          手工合并裁决
                        </button>
                      </div>
                    ) : (
                      <span style={{ fontSize: 12, color: '#059669', fontWeight: 600 }}>
                        处理结论：{resolutionLabel(c.resolution, nodeNameMap) || c.summary || '已收敛'}
                      </span>
                    )}
                  </div>

                  <div className="table-wrap">
                    <table>
                      <thead>
                        <tr>
                          <th>字段名</th>
                          <th>本地快照（{displayNodeName(nodeNameMap, c.local_node)}）</th>
                          <th>远端快照（{displayNodeName(nodeNameMap, c.remote_node)}）</th>
                          <th>最终收敛结果</th>
                        </tr>
                      </thead>
                      <tbody>
                        {allKeys.map((k) => {
                          const lv = String(c.local_data?.[k] ?? '')
                          const rv = String(c.remote_data?.[k] ?? '')
                          const mv = c.merged_data ? String(c.merged_data[k] ?? '') : '-'
                          const diff = lv !== rv
                          return (
                            <tr key={k} className={diff ? 'diff-changed' : ''}>
                              <td className="mono">{k}</td>
                              <td>{lv}</td>
                              <td>{rv}</td>
                              <td style={{ fontWeight: 600, color: '#059669' }}>{mv}</td>
                            </tr>
                          )
                        })}
                      </tbody>
                    </table>
                  </div>
                </div>
              )
            })
          )}
        </div>
      </div>
    </div>
  )
}
