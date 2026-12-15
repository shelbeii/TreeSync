import { Navigate, NavigationContext } from '../utils/navigation'
import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import {
  Code2,
  FileClock,
  RefreshCw,
  RotateCcw,
  Search,
  ShieldAlert,
  XCircle,
} from 'lucide-react'
import { api, DLQItem, EventItem, QueryCoverage, TopologyNode } from '../api/client'
import { TableSkeleton } from '../components/Loading'
import { ConfirmDialog, ConfirmOptions, JsonViewerModal } from '../components/Modal'
import { Pagination } from '../components/Pagination'
import { QueryCoverageBanner } from '../components/QueryCoverageBanner'
import { ThemeSelect } from '../components/ThemeSelect'
import {
  buildNodeNameMap,
  displayNodeName,
  DLQ_STATUS_LABELS,
  eventOpBadgeClass,
  eventOpLabel,
  formatTimestampMs,
  levelLabel,
  ToastType,
} from '../utils/labels'

interface Props {
  context: NavigationContext
  onNavigate: Navigate
  onRefresh: () => void
  notify: (msg: string, type?: ToastType) => void
}

const DLQ_TABS = ['ALL', 'PENDING', 'RETRIED', 'DISMISSED'] as const
const FEDERATED_WINDOW_CAP = 1000

export const EventsDLQPage: React.FC<Props> = React.memo(({ onRefresh, notify, context, onNavigate }) => {
  const [nodes, setNodes] = useState<TopologyNode[]>([])

  // Independent DLQ server-side pagination & filter state
  const [dlqFilter, setDlqFilter] = useState<string>('ALL')
  const [dlqNodeFilter, setDlqNodeFilter] = useState(context.nodeId || 'ALL')
  const [dlqSearchInput, setDlqSearchInput] = useState(context.table || '')
  const [debouncedDlqSearch, setDebouncedDlqSearch] = useState(context.table || '')
  const [dlqPage, setDlqPage] = useState(1)
  const [dlqPageSize, setDlqPageSize] = useState(10)
  const [dlq, setDlq] = useState<DLQItem[]>([])
  const [dlqTotal, setDlqTotal] = useState(0)
  const [pendingDlqTotal, setPendingDlqTotal] = useState(0)
  const [dlqCoverage, setDlqCoverage] = useState<QueryCoverage | null>(null)
  const [dlqLoading, setDlqLoading] = useState(true)

  // Independent Event Ledger server-side pagination & filter state
  const [nodeFilter, setNodeFilter] = useState(context.nodeId || 'ALL')
  const [opFilter, setOpFilter] = useState('ALL')
  const [eventSearchInput, setEventSearchInput] = useState(context.table || '')
  const [debouncedEventSearch, setDebouncedEventSearch] = useState(context.table || '')
  const [eventPage, setEventPage] = useState(1)
  const [eventPageSize, setEventPageSize] = useState(20)
  const [events, setEvents] = useState<EventItem[]>([])
  const [eventTotal, setEventTotal] = useState(0)
  const [eventCoverage, setEventCoverage] = useState<QueryCoverage | null>(null)
  const [eventsLoading, setEventsLoading] = useState(true)

  const [detailLoadingKey, setDetailLoadingKey] = useState<string | null>(null)
  const [inspectJson, setInspectJson] = useState<{ title: string; subtitle?: string; data: unknown } | null>(null)
  const [confirmState, setConfirmState] = useState<{
    options: ConfirmOptions
    action: () => Promise<void>
  } | null>(null)
  const [busy, setBusy] = useState(false)

  const dlqSeqRef = useRef(0)
  const eventSeqRef = useRef(0)

  const nodeNameMap = useMemo(() => buildNodeNameMap(nodes), [nodes])

  useEffect(() => {
    const t = window.setTimeout(() => setDebouncedDlqSearch(dlqSearchInput.trim()), 280)
    return () => window.clearTimeout(t)
  }, [dlqSearchInput])

  useEffect(() => {
    const t = window.setTimeout(() => setDebouncedEventSearch(eventSearchInput.trim()), 280)
    return () => window.clearTimeout(t)
  }, [eventSearchInput])

  useEffect(() => {
    api
      .listNodes()
      .then((res) => setNodes(res.nodes || []))
      .catch(() => {})
  }, [])

  const loadDLQ = useCallback(
    async (
      st = dlqFilter,
      nf = dlqNodeFilter,
      q = debouncedDlqSearch,
      pg = dlqPage,
      ps = dlqPageSize,
    ) => {
      const seq = ++dlqSeqRef.current
      setDlqLoading(true)
      try {
        const res = await api.listDLQ({
          status: st,
          node_id: nf,
          q,
          page: pg,
          page_size: ps,
          include_payload: false,
        })
        if (seq !== dlqSeqRef.current) return
        const items = res.items || []
        setDlq(items)
        setDlqTotal(typeof res.total === 'number' ? res.total : items.length)
        setPendingDlqTotal(typeof res.pending_total === 'number' ? res.pending_total : 0)
        setDlqCoverage(res.coverage || null)
      } catch (e: unknown) {
        if (seq === dlqSeqRef.current) {
          notify(`拉取异常死信队列失败：${(e as Error).message}`, 'error')
        }
      } finally {
        if (seq === dlqSeqRef.current) {
          setDlqLoading(false)
        }
      }
    },
    [dlqFilter, dlqNodeFilter, debouncedDlqSearch, dlqPage, dlqPageSize, notify],
  )

  const loadEvents = useCallback(
    async (
      nf = nodeFilter,
      op = opFilter,
      q = debouncedEventSearch,
      pg = eventPage,
      ps = eventPageSize,
    ) => {
      const seq = ++eventSeqRef.current
      setEventsLoading(true)
      try {
        const res = await api.listEvents({
          node_id: nf,
          op,
          q,
          page: pg,
          page_size: ps,
          include_payload: false,
        })
        if (seq !== eventSeqRef.current) return
        const list = res.events || []
        setEvents(list)
        setEventTotal(typeof res.total === 'number' ? res.total : list.length)
        setEventCoverage(res.coverage || null)
      } catch (e: unknown) {
        if (seq === eventSeqRef.current) {
          notify(`拉取同步流水失败：${(e as Error).message}`, 'error')
        }
      } finally {
        if (seq === eventSeqRef.current) {
          setEventsLoading(false)
        }
      }
    },
    [nodeFilter, opFilter, debouncedEventSearch, eventPage, eventPageSize, notify],
  )

  useEffect(() => {
    loadDLQ(dlqFilter, dlqNodeFilter, debouncedDlqSearch, dlqPage, dlqPageSize).catch(() => {})
  }, [dlqFilter, dlqNodeFilter, debouncedDlqSearch, dlqPage, dlqPageSize, loadDLQ])

  useEffect(() => {
    loadEvents(nodeFilter, opFilter, debouncedEventSearch, eventPage, eventPageSize).catch(() => {})
  }, [nodeFilter, opFilter, debouncedEventSearch, eventPage, eventPageSize, loadEvents])

  const inspectDLQPayload = async (item: DLQItem) => {
    const key = `dlq:${item.node_id}:${item.dlq_id}`
    setDetailLoadingKey(key)
    try {
      const res = await api.getDLQDetail(item.node_id, item.dlq_id)
      setInspectJson({
        title: `死信载荷：${item.table_name}[${item.pk_value}]`,
        subtitle: `节点：${displayNodeName(nodeNameMap, item.node_id)} · DLQ ID：${item.dlq_id}`,
        data: res.item || item,
      })
    } catch (e: unknown) {
      notify(`加载完整死信载荷失败，已展示摘要：${(e as Error).message}`, 'warning')
      setInspectJson({
        title: `死信摘要：${item.table_name}[${item.pk_value}]`,
        subtitle: `节点：${displayNodeName(nodeNameMap, item.node_id)} · DLQ ID：${item.dlq_id}`,
        data: item,
      })
    } finally {
      setDetailLoadingKey(null)
    }
  }

  const inspectEventDetail = async (ev: EventItem) => {
    const key = `evt:${ev.observed_on}:${ev.event_id}`
    setDetailLoadingKey(key)
    try {
      const res = await api.getEventDetail(ev.observed_on, ev.event_id)
      setInspectJson({
        title: `同步事件详情：${ev.table_name}[${ev.pk_value}]`,
        subtitle: `事件 ID：${ev.event_id} · 操作：${eventOpLabel(ev.op)} · 节点：${displayNodeName(nodeNameMap, ev.observed_on)}`,
        data: res.event || ev,
      })
    } catch (e: unknown) {
      notify(`加载完整事件载荷失败，已展示摘要：${(e as Error).message}`, 'warning')
      setInspectJson({
        title: `同步事件摘要：${ev.table_name}[${ev.pk_value}]`,
        subtitle: `事件 ID：${ev.event_id} · 操作：${eventOpLabel(ev.op)}`,
        data: ev,
      })
    } finally {
      setDetailLoadingKey(null)
    }
  }

  const retry = async (item: DLQItem) => {
    setBusy(true)
    try {
      await api.retryDLQ(item.node_id, item.dlq_id)
      notify(`异常记录 ${item.table_name}[${item.pk_value}] 已重试同步成功！`, 'success')
      await loadDLQ()
      onRefresh()
    } catch (e: unknown) {
      notify(`重试仍失败：${(e as Error).message}`, 'error')
    } finally {
      setBusy(false)
    }
  }

  const requestRetryAll = () => {
    setConfirmState({
      options: {
        title: `批量重试全部 ${pendingDlqTotal} 条待处理死信`,
        message: '系统将依次重放所有处于「待处理」状态的异常记录。请确保导致失败的底层原因（如目标表缺列或权限问题）已修复。',
        confirmText: '确认批量重试',
        tone: 'primary',
      },
      action: async () => {
        setBusy(true)
        try {
          const res = await api.retryAllDLQ()
          const failed = (res.errors || []).length
          notify(
            failed === 0
              ? `批量重试完成：全部 ${res.retried} 条待处理异常记录已成功恢复！`
              : `批量重试完成：成功 ${res.retried} 条，仍有 ${failed} 条失败，请检查具体报错原因`,
            failed === 0 ? 'success' : 'warning',
          )
          await loadDLQ()
          onRefresh()
        } catch (e: unknown) {
          notify(`批量重试失败：${(e as Error).message}`, 'error')
        } finally {
          setBusy(false)
        }
      },
    })
  }

  const requestDismiss = (item: DLQItem) => {
    setConfirmState({
      options: {
        title: `忽略异常记录 ${item.table_name}[${item.pk_value}]`,
        message: '确定要忽略此异常记录吗？标记为「已忽略」后，系统将不再对其重试，且达到留存期后会被有界 GC 自动清理。',
        confirmText: '确认忽略',
        tone: 'warning',
      },
      action: async () => {
        setBusy(true)
        try {
          await api.dismissDLQ(item.node_id, item.dlq_id)
          notify(`异常记录 ${item.table_name}[${item.pk_value}] 已标记为忽略`, 'info')
          await loadDLQ()
          onRefresh()
        } catch (e: unknown) {
          notify(`操作失败：${(e as Error).message}`, 'error')
        } finally {
          setBusy(false)
        }
      },
    })
  }

  const dlqFederatedNote =
    dlqNodeFilter === 'ALL' && dlqTotal > FEDERATED_WINDOW_CAP
      ? `跨节点汇总支持翻阅前 ${FEDERATED_WINDOW_CAP.toLocaleString()} 条，选择单节点可查全部`
      : undefined

  const eventFederatedNote =
    nodeFilter === 'ALL' && eventTotal > FEDERATED_WINDOW_CAP
      ? `跨节点汇总支持翻阅前 ${FEDERATED_WINDOW_CAP.toLocaleString()} 条，选择单节点可翻阅全部历史`
      : undefined

  return (
    <div>
      <div className="page-tip">
        <strong>使用说明：</strong>
        上方「异常重试队列（死信）」与下方「全网同步流水」均已采用<strong>服务端分页、服务端检索与按需加载完整载荷</strong>：列表仅传输轻量摘要字段，点击「载荷 / 详情」时才按需拉取完整变更 JSON，大数据量下依然流畅。
      </div>

      {/* DLQ Section */}
      <div className="card">
        <div className="card-header">
          <div className="card-title">
            <ShieldAlert size={17} color="var(--danger)" />
            <span>
              异常重试队列（死信，
              {dlqCoverage && !dlqCoverage.complete
                ? `已查询 ${dlqCoverage.queried_nodes}/${dlqCoverage.requested_nodes} 个节点，可达节点共 ${dlqTotal.toLocaleString()} 条`
                : `共 ${dlqTotal.toLocaleString()} 条`}
              ）
            </span>
          </div>
          <div style={{ display: 'flex', gap: 6, flexWrap: 'wrap', alignItems: 'center' }}>
            <div className="search-box" style={{ minWidth: 210 }}>
              <Search size={14} />
              <input
                placeholder="搜索表名 / 主键 / 报错信息..."
                value={dlqSearchInput}
                onChange={(e) => {
                  setDlqSearchInput(e.target.value)
                  setDlqPage(1)
                }}
              />
            </div>
            <ThemeSelect
              className="select"
              style={{ width: 155 }}
              value={dlqNodeFilter}
              onChange={(e) => {
                setDlqNodeFilter(e.target.value)
                setDlqPage(1)
              }}
            >
              <option value="ALL">全部节点死信</option>
              {nodes.map((n) => (
                <option key={n.id} value={n.id}>
                  {levelLabel(n.level)} · {n.name}
                </option>
              ))}
            </ThemeSelect>
            {DLQ_TABS.map((st) => (
              <button
                key={st}
                className={`btn btn-sm ${dlqFilter === st ? 'btn-primary' : ''}`}
                onClick={() => {
                  setDlqFilter(st)
                  setDlqPage(1)
                }}
              >
                {DLQ_STATUS_LABELS[st] || st}
                {st === 'PENDING' && pendingDlqTotal > 0 ? ` (${pendingDlqTotal})` : ''}
              </button>
            ))}
            {pendingDlqTotal > 0 && (
              <button className="btn btn-sm btn-success" disabled={busy} onClick={requestRetryAll}>
                <RotateCcw size={12} /> 批量重试全部待处理
              </button>
            )}
            <button className="btn btn-sm" disabled={dlqLoading} onClick={() => loadDLQ()}>
              <RefreshCw size={13} className={dlqLoading ? 'spin' : ''} /> 刷新
            </button>
          </div>
        </div>
        <QueryCoverageBanner
          coverage={dlqCoverage}
          totalCount={dlqTotal}
          pendingCount={pendingDlqTotal}
          showPending
          metricLabel="死信"
          nodeNameMap={nodeNameMap}
        />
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
              {dlqLoading && dlq.length === 0 ? (
                <TableSkeleton rows={3} cols={6} />
              ) : dlq.length === 0 ? (
                <tr>
                  <td colSpan={6} style={{ textAlign: 'center', color: dlqCoverage && !dlqCoverage.complete ? 'var(--warning)' : 'var(--text-muted)', padding: 20 }}>
                    {dlqCoverage && !dlqCoverage.complete
                      ? dlqCoverage.queried_nodes === 0
                        ? '目标节点当前不可达，未能获取异常死信记录'
                        : `已查询 ${dlqCoverage.queried_nodes}/${dlqCoverage.requested_nodes} 个节点，可达节点无异常死信记录（缺失节点可能仍有积压）`
                      : '当前筛选条件下无异常死信记录，全链路运行健康'}
                  </td>
                </tr>
              ) : (
                dlq.map((item) => {
                  const isLoadingDetail = detailLoadingKey === `dlq:${item.node_id}:${item.dlq_id}`
                  return (
                    <tr key={`${item.node_id}-${item.dlq_id}`}>
                      <td>
                        <span
                          className={`badge ${
                            item.status === 'PENDING'
                              ? 'badge-red'
                              : item.status === 'DISMISSED'
                                ? 'badge-slate'
                                : 'badge-green'
                          }`}
                        >
                          {DLQ_STATUS_LABELS[item.status] || item.status}
                        </span>
                      </td>
                      <td>{displayNodeName(nodeNameMap, item.node_id)}</td>
                      <td className="mono">
                        {item.table_name}[{item.pk_value}]
                      </td>
                      <td style={{ color: '#fda4af', fontSize: 12, maxWidth: 360 }}>{item.error_msg}</td>
                      <td>{item.retry_count} 次</td>
                      <td>
                        <div style={{ display: 'flex', gap: 6, flexWrap: 'wrap' }}>
                          <button
                            className="btn btn-sm"
                            disabled={isLoadingDetail}
                            onClick={() => inspectDLQPayload(item)}
                          >
                            {isLoadingDetail ? (
                              <RefreshCw size={12} className="spin" />
                            ) : (
                              <Code2 size={12} />
                            )}{' '}
                            载荷
                          </button>
                          {item.table_name && (
                            <button className="btn btn-sm" disabled={busy} onClick={() => onNavigate('reconcile', { nodeId: item.node_id, table: item.table_name })}>
                              对账
                            </button>
                          )}
                          {item.status === 'PENDING' && (
                            <>
                              <button className="btn btn-sm btn-primary" disabled={busy} onClick={() => retry(item)}>
                                <RotateCcw size={12} /> 重试
                              </button>
                              <button className="btn btn-sm" disabled={busy} onClick={() => requestDismiss(item)}>
                                <XCircle size={12} /> 忽略
                              </button>
                            </>
                          )}
                        </div>
                      </td>
                    </tr>
                  )
                })
              )}
            </tbody>
          </table>
        </div>
        <Pagination
          page={dlqPage}
          pageSize={dlqPageSize}
          total={dlqTotal}
          loading={dlqLoading}
          pageSizeOptions={[10, 20, 50]}
          maxBrowsableTotal={dlqNodeFilter === 'ALL' ? FEDERATED_WINDOW_CAP : undefined}
          note={dlqFederatedNote}
          onPageChange={setDlqPage}
          onPageSizeChange={(sz) => {
            setDlqPageSize(sz)
            setDlqPage(1)
          }}
        />
      </div>

      {/* Event Ledger */}
      <div className="card">
        <div className="card-header">
          <div className="card-title">
            <FileClock size={17} color="var(--cyan)" />
            <span>
              全网数据同步流水记录（
              {eventCoverage && !eventCoverage.complete
                ? `已查询 ${eventCoverage.queried_nodes}/${eventCoverage.requested_nodes} 个节点，可达节点共 ${eventTotal.toLocaleString()} 条`
                : `共 ${eventTotal.toLocaleString()} 条`}
              ）
            </span>
          </div>
          <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap', alignItems: 'center' }}>
            <div className="search-box">
              <Search size={14} />
              <input
                placeholder="服务端搜索表名 / 主键 / 列名 / 事件ID..."
                value={eventSearchInput}
                onChange={(e) => {
                  setEventSearchInput(e.target.value)
                  setEventPage(1)
                }}
              />
            </div>
            <ThemeSelect
              className="select"
              style={{ width: 148 }}
              value={opFilter}
              onChange={(e) => {
                setOpFilter(e.target.value)
                setEventPage(1)
              }}
            >
              <option value="ALL">全部操作类型</option>
              <option value="INSERT">新增 (INSERT)</option>
              <option value="UPDATE">修改 (UPDATE)</option>
              <option value="DELETE">删除 (DELETE)</option>
              <option value="REVOKE_DELETE">作用域撤回</option>
              <option value="DDL">表结构变更 (DDL)</option>
              <option value="REPAIR_UPSERT">对账修复</option>
            </ThemeSelect>
            <ThemeSelect
              className="select"
              style={{ width: 170 }}
              value={nodeFilter}
              onChange={(e) => {
                setNodeFilter(e.target.value)
                setEventPage(1)
              }}
            >
              <option value="ALL">全部节点流水</option>
              {nodes.map((n) => (
                <option key={n.id} value={n.id}>
                  {levelLabel(n.level)} · {n.name}
                </option>
              ))}
            </ThemeSelect>
            <button className="btn btn-sm" disabled={eventsLoading} onClick={() => loadEvents()}>
              <RefreshCw size={13} className={eventsLoading ? 'spin' : ''} /> 刷新
            </button>
          </div>
        </div>
        <QueryCoverageBanner
          coverage={eventCoverage}
          totalCount={eventTotal}
          metricLabel="同步流水"
          nodeNameMap={nodeNameMap}
        />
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
                <th>载荷</th>
              </tr>
            </thead>
            <tbody>
              {eventsLoading && events.length === 0 ? (
                <TableSkeleton rows={5} cols={7} />
              ) : events.length === 0 ? (
                <tr>
                  <td colSpan={7} style={{ textAlign: 'center', color: eventCoverage && !eventCoverage.complete ? 'var(--warning)' : 'var(--text-muted)', padding: 20 }}>
                    {eventCoverage && !eventCoverage.complete
                      ? eventCoverage.queried_nodes === 0
                        ? '目标节点当前不可达，未能获取同步流水记录'
                        : `已查询 ${eventCoverage.queried_nodes}/${eventCoverage.requested_nodes} 个节点，可达节点暂无匹配同步流水`
                      : '暂无匹配的同步流水记录'}
                  </td>
                </tr>
              ) : (
                events.map((ev, i) => {
                  const hopIds = ev.hops && ev.hops.length > 0 ? ev.hops : [ev.origin_node_id]
                  const hopsDisplay = hopIds.map((id) => displayNodeName(nodeNameMap, id)).join(' → ')
                  const isLoadingDetail = detailLoadingKey === `evt:${ev.observed_on}:${ev.event_id}`
                  return (
                    <tr key={`${ev.observed_on}-${ev.event_id}-${i}`}>
                      <td>
                        <div style={{ fontWeight: 500 }}>{displayNodeName(nodeNameMap, ev.observed_on)}</div>
                        <div className="mono" style={{ fontSize: 11, color: 'var(--text-muted)' }}>
                          序号 #{ev.seq_id}
                        </div>
                      </td>
                      <td>
                        <span className={`badge ${eventOpBadgeClass(ev.op)}`}>{eventOpLabel(ev.op)}</span>
                      </td>
                      <td>
                        <div className="mono">
                          {ev.table_name}[{ev.pk_value}]
                        </div>
                        {ev.owner_node_id && (
                          <div style={{ fontSize: 11, color: 'var(--text-muted)' }}>
                            归属：{displayNodeName(nodeNameMap, ev.owner_node_id)}
                          </div>
                        )}
                      </td>
                      <td style={{ fontSize: 12 }}>{hopsDisplay}</td>
                      <td
                        className="mono"
                        style={{ fontSize: 12, color: 'var(--text-secondary)' }}
                        title={`逻辑时钟：${ev.hlc.physical_ms}:${ev.hlc.logical}@${ev.hlc.node_id}`}
                      >
                        {formatTimestampMs(ev.hlc.physical_ms)}
                      </td>
                      <td className="mono" style={{ fontSize: 11.5 }}>
                        {ev.changed_cols?.join('、') || (ev.op === 'DDL' ? '表结构定义' : '全字段')}
                      </td>
                      <td>
                        <button
                          className="btn btn-sm"
                          disabled={isLoadingDetail}
                          onClick={() => inspectEventDetail(ev)}
                        >
                          {isLoadingDetail ? (
                            <RefreshCw size={12} className="spin" />
                          ) : (
                            <Code2 size={12} />
                          )}{' '}
                          详情
                        </button>
                      </td>
                    </tr>
                  )
                })
              )}
            </tbody>
          </table>
        </div>
        <Pagination
          page={eventPage}
          pageSize={eventPageSize}
          total={eventTotal}
          loading={eventsLoading}
          pageSizeOptions={[20, 50, 100]}
          maxBrowsableTotal={nodeFilter === 'ALL' ? FEDERATED_WINDOW_CAP : undefined}
          note={eventFederatedNote}
          onPageChange={setEventPage}
          onPageSizeChange={(sz) => {
            setEventPageSize(sz)
            setEventPage(1)
          }}
        />
      </div>

      <JsonViewerModal
        open={!!inspectJson}
        onClose={() => setInspectJson(null)}
        title={inspectJson?.title || ''}
        subtitle={inspectJson?.subtitle}
        data={inspectJson?.data}
      />

      <ConfirmDialog
        open={!!confirmState}
        options={confirmState?.options || null}
        busy={busy}
        onCancel={() => setConfirmState(null)}
        onConfirm={async () => {
          if (!confirmState) return
          await confirmState.action()
          setConfirmState(null)
        }}
      />
    </div>
  )
})
