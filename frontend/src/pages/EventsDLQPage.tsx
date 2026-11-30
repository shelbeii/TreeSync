import React, { useEffect, useMemo, useState } from 'react'
import { FileClock, RefreshCw, RotateCcw, ShieldAlert, XCircle } from 'lucide-react'
import { api, DLQItem, EventItem, TopologyNode } from '../api/client'
import {
  buildNodeNameMap,
  displayNodeName,
  DLQ_STATUS_LABELS,
  eventOpLabel,
  formatTimestampMs,
  levelLabel,
  ToastType,
} from '../utils/labels'

interface Props {
  onRefresh: () => void
  notify: (msg: string, type?: ToastType) => void
}

export const EventsDLQPage: React.FC<Props> = ({ onRefresh, notify }) => {
  const [nodes, setNodes] = useState<TopologyNode[]>([])
  const [nodeFilter, setNodeFilter] = useState('ALL')
  const [events, setEvents] = useState<EventItem[]>([])
  const [dlq, setDlq] = useState<DLQItem[]>([])
  const [busy, setBusy] = useState(false)

  const nodeNameMap = useMemo(() => buildNodeNameMap(nodes), [nodes])

  const load = async (nf = nodeFilter) => {
    const [n, e, d] = await Promise.all([api.listNodes(), api.listEvents(nf, 80), api.listDLQ('ALL')])
    setNodes(n.nodes || [])
    setEvents(e.events || [])
    setDlq(d.items || [])
  }

  useEffect(() => {
    load(nodeFilter).catch(() => {})
  }, [nodeFilter])

  const retry = async (item: DLQItem) => {
    setBusy(true)
    try {
      await api.retryDLQ(item.node_id, item.dlq_id)
      notify(`异常记录 ${item.table_name}[${item.pk_value}] 已重试同步成功！`, 'success')
      await load()
      onRefresh()
    } catch (e: unknown) {
      notify(`重试仍失败：${(e as Error).message}`, 'error')
    } finally {
      setBusy(false)
    }
  }

  const dismiss = async (item: DLQItem) => {
    if (!window.confirm(`确定要忽略异常记录 ${item.table_name}[${item.pk_value}] 吗？忽略后将不再自动重试。`)) {
      return
    }
    setBusy(true)
    try {
      await api.dismissDLQ(item.node_id, item.dlq_id)
      notify(`异常记录 ${item.table_name}[${item.pk_value}] 已标记为忽略`, 'info')
      await load()
      onRefresh()
    } catch (e: unknown) {
      notify(`操作失败：${(e as Error).message}`, 'error')
    } finally {
      setBusy(false)
    }
  }

  return (
    <div>
      <div className="page-tip">
        <strong>使用说明：</strong>
        上方「异常重试队列」用于隔离单条同步失败的异常数据（如目标表缺列、约束冲突等），排除故障后点「重试」即可恢复，不会拖慢其他正常业务表；下方「全网同步流水」可追踪每条变更的源头节点、转发路径与具体修改列。
      </div>

      {/* DLQ Section */}
      <div className="card">
        <div className="card-header">
          <div className="card-title">
            <ShieldAlert size={17} color="#dc2626" />
            <span>异常重试队列（死信，共 {dlq.length} 条）</span>
          </div>
          <button className="btn btn-sm" onClick={() => load()}>
            <RefreshCw size={13} /> 刷新
          </button>
        </div>
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>处理状态</th>
                <th>所在节点</th>
                <th>业务表与主键</th>
                <th>失败原因</th>
                <th>重试次数</th>
                <th>操作</th>
              </tr>
            </thead>
            <tbody>
              {dlq.length === 0 ? (
                <tr>
                  <td colSpan={6} style={{ textAlign: 'center', color: '#94a3b8', padding: 20 }}>
                    异常重试队列为空，全链路零异常积压
                  </td>
                </tr>
              ) : (
                dlq.map((item) => (
                  <tr key={item.dlq_id}>
                    <td>
                      <span className={`badge ${item.status === 'PENDING' ? 'badge-red' : 'badge-green'}`}>
                        {DLQ_STATUS_LABELS[item.status] || item.status}
                      </span>
                    </td>
                    <td>{displayNodeName(nodeNameMap, item.node_id)}</td>
                    <td className="mono">
                      {item.table_name}[{item.pk_value}]
                    </td>
                    <td style={{ color: '#b91c1c', fontSize: 12 }}>{item.error_msg}</td>
                    <td>{item.retry_count} 次</td>
                    <td>
                      {item.status === 'PENDING' && (
                        <div style={{ display: 'flex', gap: 6 }}>
                          <button className="btn btn-sm btn-primary" disabled={busy} onClick={() => retry(item)}>
                            <RotateCcw size={12} /> 立即重试
                          </button>
                          <button className="btn btn-sm" disabled={busy} onClick={() => dismiss(item)}>
                            <XCircle size={12} /> 忽略
                          </button>
                        </div>
                      )}
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </div>

      {/* Event Ledger */}
      <div className="card">
        <div className="card-header">
          <div className="card-title">
            <FileClock size={17} color="#2563eb" />
            <span>全网数据同步流水记录（最近 {events.length} 条）</span>
          </div>
          <div style={{ display: 'flex', gap: 8, alignItems: 'center' }}>
            <select className="select" value={nodeFilter} onChange={(e) => setNodeFilter(e.target.value)}>
              <option value="ALL">全部节点流水</option>
              {nodes.map((n) => (
                <option key={n.id} value={n.id}>
                  {levelLabel(n.level)} · {n.name}
                </option>
              ))}
            </select>
            <button className="btn btn-sm" onClick={() => load(nodeFilter)}>
              <RefreshCw size={13} /> 刷新
            </button>
          </div>
        </div>
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>记录节点 / 序号</th>
                <th>操作类型</th>
                <th>业务表 / 主键 / 归属</th>
                <th>传播链路路径</th>
                <th>发生时间</th>
                <th>变更字段</th>
              </tr>
            </thead>
            <tbody>
              {events.length === 0 ? (
                <tr>
                  <td colSpan={6} style={{ textAlign: 'center', color: '#94a3b8', padding: 20 }}>
                    暂无同步流水记录
                  </td>
                </tr>
              ) : (
                events.map((ev, i) => {
                  const hopIds = ev.hops && ev.hops.length > 0 ? ev.hops : [ev.origin_node_id]
                  const hopsDisplay = hopIds.map((id) => displayNodeName(nodeNameMap, id)).join(' → ')
                  return (
                    <tr key={`${ev.observed_on}-${ev.event_id}-${i}`}>
                      <td>
                        <div style={{ fontWeight: 500 }}>{displayNodeName(nodeNameMap, ev.observed_on)}</div>
                        <div className="mono" style={{ fontSize: 11, color: '#64748b' }}>
                          序号 #{ev.seq_id}
                        </div>
                      </td>
                      <td>
                        <span
                          className={`badge ${
                            ev.op === 'INSERT'
                              ? 'badge-green'
                              : ev.op === 'UPDATE'
                                ? 'badge-blue'
                                : ev.op === 'REPAIR_UPSERT'
                                  ? 'badge-purple'
                                  : 'badge-red'
                          }`}
                        >
                          {eventOpLabel(ev.op)}
                        </span>
                      </td>
                      <td>
                        <div className="mono">
                          {ev.table_name}[{ev.pk_value}]
                        </div>
                        {ev.owner_node_id && (
                          <div style={{ fontSize: 11, color: '#64748b' }}>
                            归属节点：{displayNodeName(nodeNameMap, ev.owner_node_id)}
                          </div>
                        )}
                      </td>
                      <td style={{ fontSize: 12 }}>{hopsDisplay}</td>
                      <td
                        className="mono"
                        style={{ fontSize: 12, color: '#475569' }}
                        title={`逻辑时钟：${ev.hlc.physical_ms}:${ev.hlc.logical}@${ev.hlc.node_id}`}
                      >
                        {formatTimestampMs(ev.hlc.physical_ms)}
                      </td>
                      <td className="mono" style={{ fontSize: 11.5 }}>
                        {ev.changed_cols?.join('、') || '全字段'}
                      </td>
                    </tr>
                  )
                })
              )}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  )
}
