import { NavigationContext } from '../utils/navigation'
import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import {
  AlertTriangle,
  CheckCircle2,
  ChevronDown,
  ChevronRight,
  GitMerge,
  RefreshCw,
  Search,
} from 'lucide-react'
import { api, ConflictItem, QueryCoverage, TopologyNode } from '../api/client'
import { LoadingBanner } from '../components/Loading'
import { ConfirmDialog, ConfirmOptions } from '../components/Modal'
import { Pagination } from '../components/Pagination'
import { QueryCoverageBanner } from '../components/QueryCoverageBanner'
import { ThemeSelect } from '../components/ThemeSelect'
import {
  buildNodeNameMap,
  CONFLICT_STATUS_LABELS,
  conflictStrategyLabel,
  displayNodeName,
  formatHLCString,
  levelLabel,
  resolutionLabel,
  ToastType,
} from '../utils/labels'

interface Props {
  context: NavigationContext
  onRefresh: () => void
  notify: (msg: string, type?: ToastType) => void
}

const STATUS_TABS = ['ALL', 'PENDING', 'AUTO_RESOLVED', 'RESOLVED'] as const
const FEDERATED_WINDOW_CAP = 1000

function buildInitialMergeDraft(c: ConflictItem): Record<string, string> {
  const keys = Array.from(
    new Set([...Object.keys(c.local_data || {}), ...Object.keys(c.remote_data || {})]),
  )
  const out: Record<string, string> = {}
  for (const k of keys) {
    const val = c.local_data?.[k] !== undefined ? c.local_data[k] : c.remote_data?.[k]
    out[k] = val === null || val === undefined ? '' : String(val)
  }
  return out
}

export const ConflictsPage: React.FC<Props> = React.memo(({ onRefresh, notify, context }) => {
  const [items, setItems] = useState<ConflictItem[]>([])
  const [total, setTotal] = useState(0)
  const [pendingTotal, setPendingTotal] = useState(0)
  const [coverage, setCoverage] = useState<QueryCoverage | null>(null)
  const [nodes, setNodes] = useState<TopologyNode[]>([])
  const [loading, setLoading] = useState(true)

  const [filter, setFilter] = useState<string>('ALL')
  const [nodeFilter, setNodeFilter] = useState(context.nodeId || 'ALL')
  const [searchInput, setSearchInput] = useState('')
  const [debouncedSearch, setDebouncedSearch] = useState('')
  const [page, setPage] = useState(1)
  const [pageSize, setPageSize] = useState(10)

  const [onlyDiffFields, setOnlyDiffFields] = useState(false)
  const [expandedMap, setExpandedMap] = useState<Record<string, boolean>>({})
  const [mergeDrafts, setMergeDrafts] = useState<Record<string, Record<string, string>>>({})
  const mergeBaselines = useRef(new Map<string, string>())
  const [confirmState, setConfirmState] = useState<{
    options: ConfirmOptions
    action: () => Promise<void>
  } | null>(null)
  const [busy, setBusy] = useState(false)

  const reqSeqRef = useRef(0)
  const nodeNameMap = useMemo(() => buildNodeNameMap(nodes), [nodes])

  useEffect(() => {
    const timer = window.setTimeout(() => {
      setDebouncedSearch(searchInput.trim())
    }, 280)
    return () => window.clearTimeout(timer)
  }, [searchInput])

  // Load topology nodes once on mount
  useEffect(() => {
    api
      .listNodes()
      .then((res) => setNodes(res.nodes || []))
      .catch(() => {})
  }, [])

  const loadConflicts = useCallback(
    async (
      st = filter,
      nf = nodeFilter,
      q = debouncedSearch,
      pg = page,
      ps = pageSize,
      refreshNodes = false,
    ) => {
      const seq = ++reqSeqRef.current
      setLoading(true)
      try {
        const [cRes, nRes] = await Promise.all([
          api.listConflicts({
            status: st,
            node_id: nf,
            q,
            page: pg,
            page_size: ps,
          }),
          refreshNodes ? api.listNodes() : Promise.resolve(null),
        ])
        if (seq !== reqSeqRef.current) return
        const list = cRes.conflicts || []
        setItems(list)
        setTotal(typeof cRes.total === 'number' ? cRes.total : list.length)
        setPendingTotal(typeof cRes.pending_total === 'number' ? cRes.pending_total : 0)
        setCoverage(cRes.coverage || null)
        if (nRes) setNodes(nRes.nodes || [])
        const changedBaselines = new Set<string>()
        for (const c of list) {
          const key = `${c.node_id}-${c.conflict_id}`
          if (c.status !== 'PENDING') {
            mergeBaselines.current.delete(key)
            continue
          }
          const baseline = JSON.stringify([c.local_hlc, c.local_data])
          if (mergeBaselines.current.get(key) !== baseline) changedBaselines.add(key)
          mergeBaselines.current.set(key, baseline)
        }
        setMergeDrafts((prev) => {
          const next = { ...prev }
          for (const c of list) {
            const key = `${c.node_id}-${c.conflict_id}`
            if (c.status === 'PENDING' && (!next[key] || changedBaselines.has(key))) {
              next[key] = buildInitialMergeDraft(c)
            }
          }
          return next
        })
      } catch (e: unknown) {
        if (seq === reqSeqRef.current) {
          notify(`拉取冲突记录失败：${(e as Error).message}`, 'error')
        }
      } finally {
        if (seq === reqSeqRef.current) {
          setLoading(false)
        }
      }
    },
    [filter, nodeFilter, debouncedSearch, page, pageSize, notify],
  )

  useEffect(() => {
    loadConflicts(filter, nodeFilter, debouncedSearch, page, pageSize).catch(() => {})
  }, [filter, nodeFilter, debouncedSearch, page, pageSize, loadConflicts])

  const handleFilterChange = (st: string) => {
    setFilter(st)
    setPage(1)
  }

  const handleNodeChange = (nf: string) => {
    setNodeFilter(nf)
    setPage(1)
  }

  const handleSearchChange = (val: string) => {
    setSearchInput(val)
    setPage(1)
  }

  const handlePageSizeChange = (nextSize: number) => {
    setPageSize(nextSize)
    setPage(1)
  }

  const isExpanded = (c: ConflictItem) => {
    const key = `${c.node_id}-${c.conflict_id}`
    if (key in expandedMap) return expandedMap[key]
    return c.status === 'PENDING'
  }

  const toggleExpanded = (c: ConflictItem) => {
    const key = `${c.node_id}-${c.conflict_id}`
    const cur = isExpanded(c)
    setExpandedMap((prev) => ({ ...prev, [key]: !cur }))
  }

  const hasCollapsedOnPage = useMemo(
    () => items.some((c) => !isExpanded(c)),
    [items, expandedMap],
  )

  const toggleAllOnPage = () => {
    const nextVal = hasCollapsedOnPage
    setExpandedMap((prev) => {
      const next = { ...prev }
      for (const c of items) {
        const key = `${c.node_id}-${c.conflict_id}`
        next[key] = nextVal ? true : c.status === 'PENDING'
      }
      return next
    })
  }

  const setMergeField = (conflictKey: string, field: string, value: string) => {
    setMergeDrafts((prev) => ({
      ...prev,
      [conflictKey]: { ...(prev[conflictKey] || {}), [field]: value },
    }))
  }

  const coerceMergedData = (c: ConflictItem, draft: Record<string, string>): Record<string, unknown> => {
    const out: Record<string, unknown> = {}
    for (const [k, raw] of Object.entries(draft)) {
      const ref = c.local_data?.[k] ?? c.remote_data?.[k]
      if (typeof ref === 'number' && raw !== '' && !Number.isNaN(Number(raw))) {
        out[k] = Number(raw)
      } else if (typeof ref === 'boolean') {
        out[k] = raw === 'true' || raw === '1'
      } else {
        out[k] = raw
      }
    }
    return out
  }

  const requestResolve = (c: ConflictItem, choice: 'KEEP_LOCAL' | 'ACCEPT_REMOTE' | 'CUSTOM_MERGE') => {
    const conflictKey = `${c.node_id}-${c.conflict_id}`
    setConfirmState({
      options: {
        title: `确认执行「${resolutionLabel(choice)}」`,
        message: (
          <>
            确定对表 <code>{c.table_name}</code> 主键 <code>{c.pk_value}</code> 按{' '}
            <strong>{resolutionLabel(choice)}</strong> 进行权威裁决吗？
            <div style={{ marginTop: 8, fontSize: 12.5, color: 'var(--text-muted)' }}>
              {choice === 'KEEP_LOCAL' ? '保留提交时本节点的最新值，并将裁决结果同步到关联节点。' : '提交时会核对本节点数据；数据已变化时请复核最新记录后再提交。'}
            </div>
          </>
        ),
        confirmText: '确认并广播全网',
        tone: choice === 'CUSTOM_MERGE' ? 'primary' : 'warning',
      },
      action: async () => {
        setBusy(true)
        try {
          let custom: Record<string, unknown> | undefined
          if (choice === 'CUSTOM_MERGE') {
            const draft = mergeDrafts[conflictKey] || buildInitialMergeDraft(c)
            custom = coerceMergedData(c, draft)
          }
          await api.resolveConflict(c.node_id, c.conflict_id, choice, custom)
          notify(
            `冲突 ${c.table_name}[${c.pk_value}] 已按「${resolutionLabel(choice)}」裁决，权威结果已广播全网收敛！`,
            'success',
          )
          await loadConflicts(filter, nodeFilter, debouncedSearch, page, pageSize)
          onRefresh()
        } catch (e: unknown) {
          notify(`裁决失败：${(e as Error).message}`, 'error')
          await loadConflicts(filter, nodeFilter, debouncedSearch, page, pageSize)
        } finally {
          setBusy(false)
        }
      },
    })
  }

  const federatedNote =
    nodeFilter === 'ALL' && total > FEDERATED_WINDOW_CAP
      ? `跨节点汇总支持翻阅前 ${FEDERATED_WINDOW_CAP.toLocaleString()} 条，选择单节点可查全部历史`
      : undefined

  return (
    <div>
      <div className="page-tip">
        <strong>逐字段交互合并说明：</strong>
        对待人工处理的冲突，您既可以一键选择「保留本节点」或「采纳远端」，也可以<strong>直接点击对比表格中的“本地值”或“远端值”单元格</strong>，或直接在右侧「最终合并值」输入框中手动修订后，点击「提交自定义合并」广播全网收敛。已收敛的历史记录默认折叠为摘要行，点击卡片标题即可随时展开字段对比。
      </div>

      <div className="card">
        <div className="card-header">
          <div className="card-title">
            <AlertTriangle size={17} color="var(--warning)" />
            <span>
              冲突审计记录与人工仲裁（
              {coverage && !coverage.complete
                ? `已查询 ${coverage.queried_nodes}/${coverage.requested_nodes} 个节点，可达节点共 ${total.toLocaleString()} 条`
                : `共 ${total.toLocaleString()} 条`}
              ）
            </span>
          </div>
          <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap', alignItems: 'center' }}>
            <div className="search-box">
              <Search size={14} />
              <input
                placeholder="服务端搜索表名 / 主键 / 冲突ID..."
                value={searchInput}
                onChange={(e) => handleSearchChange(e.target.value)}
              />
            </div>
            <ThemeSelect
              className="select"
              style={{ width: 165 }}
              value={nodeFilter}
              onChange={(e) => handleNodeChange(e.target.value)}
            >
              <option value="ALL">全部节点冲突</option>
              {nodes.map((n) => (
                <option key={n.id} value={n.id}>
                  {levelLabel(n.level)} · {n.name}
                </option>
              ))}
            </ThemeSelect>
            <label style={{ display: 'inline-flex', alignItems: 'center', gap: 5, fontSize: 12.5, color: 'var(--text-secondary)' }}>
              <input
                type="checkbox"
                checked={onlyDiffFields}
                onChange={(e) => setOnlyDiffFields(e.target.checked)}
              />
              仅看差异字段
            </label>
            {items.length > 0 && (
              <button className="btn btn-sm" onClick={toggleAllOnPage}>
                {hasCollapsedOnPage ? '展开本页全部' : '折叠已处理'}
              </button>
            )}
            {STATUS_TABS.map((st) => (
              <button
                key={st}
                className={`btn btn-sm ${filter === st ? 'btn-primary' : ''}`}
                onClick={() => handleFilterChange(st)}
              >
                {CONFLICT_STATUS_LABELS[st]}
                {st === 'PENDING' && pendingTotal > 0 ? ` (${pendingTotal})` : ''}
              </button>
            ))}
            <button
              className="btn btn-sm"
              disabled={loading}
              onClick={() => loadConflicts(filter, nodeFilter, debouncedSearch, page, pageSize, true)}
            >
              <RefreshCw size={13} className={loading ? 'spin' : ''} /> 刷新
            </button>
          </div>
        </div>
        <QueryCoverageBanner
          coverage={coverage}
          totalCount={total}
          pendingCount={pendingTotal}
          showPending
          metricLabel="冲突"
          nodeNameMap={nodeNameMap}
        />
        <div className="card-body">
          {loading ? (
            <LoadingBanner text="正在按条件分页拉取冲突审计记录与待仲裁队列..." />
          ) : items.length === 0 ? (
            <div className="empty-state">
              {coverage && !coverage.complete ? (
                <>
                  <AlertTriangle size={32} color="var(--warning)" />
                  <div>
                    {coverage.queried_nodes === 0
                      ? '所选节点当前不可达，未能查询到冲突记录；请恢复连接后重新查询。'
                      : `已查询 ${coverage.queried_nodes}/${coverage.requested_nodes} 个节点，可达节点暂无「${CONFLICT_STATUS_LABELS[filter] || filter}」冲突记录（缺失节点可能存在待处理冲突）。`}
                  </div>
                </>
              ) : (
                <>
                  <CheckCircle2 size={32} color="var(--success)" />
                  <div>
                    当前筛选条件下没有「{CONFLICT_STATUS_LABELS[filter] || filter}」冲突记录，全网数据同步正常。
                  </div>
                </>
              )}
            </div>
          ) : (
            items.map((c) => {
              const conflictKey = `${c.node_id}-${c.conflict_id}`
              const expanded = isExpanded(c)
              const draft = mergeDrafts[conflictKey] || buildInitialMergeDraft(c)
              const allKeys = Array.from(
                new Set([
                  ...Object.keys(c.local_data || {}),
                  ...Object.keys(c.remote_data || {}),
                  ...Object.keys(c.merged_data || {}),
                ]),
              ).sort()
              const diffCount = allKeys.filter(
                (k) => String(c.local_data?.[k] ?? '') !== String(c.remote_data?.[k] ?? ''),
              ).length
              const visibleKeys = onlyDiffFields
                ? allKeys.filter((k) => String(c.local_data?.[k] ?? '') !== String(c.remote_data?.[k] ?? ''))
                : allKeys

              return (
                <div
                  key={conflictKey}
                  style={{
                    border: `1px solid ${c.status === 'PENDING' ? 'rgba(251, 191, 36, 0.42)' : 'var(--border)'}`,
                    borderRadius: 12,
                    marginBottom: 12,
                    overflow: 'hidden',
                  }}
                >
                  <div
                    className="conflict-card-header-clickable"
                    onClick={() => toggleExpanded(c)}
                    style={{
                      padding: '10px 14px',
                      background: c.status === 'PENDING' ? 'rgba(251, 191, 36, 0.12)' : 'rgba(10, 22, 42, 0.55)',
                      display: 'flex',
                      justifyContent: 'space-between',
                      alignItems: 'center',
                      flexWrap: 'wrap',
                      gap: 10,
                    }}
                  >
                    <div style={{ display: 'flex', alignItems: 'center', gap: 8, flexWrap: 'wrap' }}>
                      {expanded ? (
                        <ChevronDown size={15} color="var(--text-muted)" />
                      ) : (
                        <ChevronRight size={15} color="var(--text-muted)" />
                      )}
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
                      <span style={{ fontSize: 12, color: 'var(--text-secondary)' }}>
                        检测节点：<strong>{displayNodeName(nodeNameMap, c.node_id)}</strong>
                      </span>
                      {!expanded && diffCount > 0 && (
                        <span style={{ fontSize: 11.5, color: 'var(--text-muted)' }}>
                          ({diffCount} 个差异字段，点击展开详情)
                        </span>
                      )}
                    </div>

                    {c.status === 'PENDING' ? (
                      <div
                        style={{ display: 'flex', gap: 6, flexWrap: 'wrap' }}
                        onClick={(e) => e.stopPropagation()}
                      >
                        <button className="btn btn-sm" disabled={busy} onClick={() => requestResolve(c, 'KEEP_LOCAL')}>
                          全部保留本节点
                        </button>
                        <button
                          className="btn btn-sm btn-primary"
                          disabled={busy}
                          onClick={() => requestResolve(c, 'ACCEPT_REMOTE')}
                        >
                          全部采纳远端
                        </button>
                        <button
                          className="btn btn-sm btn-success"
                          disabled={busy}
                          onClick={() => requestResolve(c, 'CUSTOM_MERGE')}
                        >
                          <GitMerge size={12} /> 提交自定义合并
                        </button>
                      </div>
                    ) : (
                      <span style={{ fontSize: 12, color: 'var(--success)', fontWeight: 600 }}>
                        处理结论：{resolutionLabel(c.resolution, nodeNameMap) || c.summary || '已收敛'}
                      </span>
                    )}
                  </div>

                  {expanded && (
                    <div className="table-wrap">
                      <table>
                        <thead>
                          <tr>
                            <th style={{ width: '16%' }}>字段名</th>
                            <th style={{ width: '28%' }}>
                              本地快照（{displayNodeName(nodeNameMap, c.local_node)}）
                              <div style={{ fontSize: 10.5, fontWeight: 400, color: 'var(--text-muted)' }}>
                                HLC: {formatHLCString(c.local_hlc)}
                              </div>
                            </th>
                            <th style={{ width: '28%' }}>
                              远端快照（{displayNodeName(nodeNameMap, c.remote_node)}）
                              <div style={{ fontSize: 10.5, fontWeight: 400, color: 'var(--text-muted)' }}>
                                HLC: {formatHLCString(c.remote_hlc)}
                              </div>
                            </th>
                            <th style={{ width: '28%' }}>
                              {c.status === 'PENDING' ? '最终合并值（点击左侧快选或直接编辑）' : '最终收敛结果'}
                            </th>
                          </tr>
                        </thead>
                        <tbody>
                          {visibleKeys.map((k) => {
                            const lv = String(c.local_data?.[k] ?? '')
                            const rv = String(c.remote_data?.[k] ?? '')
                            const mv = c.merged_data ? String(c.merged_data[k] ?? '') : '-'
                            const diff = lv !== rv
                            const pickedVal = draft[k] ?? ''
                            const isPending = c.status === 'PENDING'
                            const isPKField = c.pk_column
                              .split(',')
                              .map((s) => s.trim())
                              .includes(k)

                            return (
                              <tr key={k} className={diff ? 'diff-changed' : ''}>
                                <td className="mono">
                                  {k}
                                  {diff && (
                                    <span className="badge badge-amber" style={{ marginLeft: 5, fontSize: 10 }}>
                                      冲突
                                    </span>
                                  )}
                                </td>
                                <td
                                  className={
                                    isPending && !isPKField
                                      ? `merge-pick-cell ${pickedVal === lv && diff ? 'merge-pick-active' : ''}`
                                      : ''
                                  }
                                  title={isPending && !isPKField ? '点击采用本节点值' : undefined}
                                  onClick={() => isPending && !isPKField && setMergeField(conflictKey, k, lv)}
                                >
                                  {lv}
                                </td>
                                <td
                                  className={
                                    isPending && !isPKField
                                      ? `merge-pick-cell ${pickedVal === rv && diff ? 'merge-pick-active' : ''}`
                                      : ''
                                  }
                                  title={isPending && !isPKField ? '点击采用远端值' : undefined}
                                  onClick={() => isPending && !isPKField && setMergeField(conflictKey, k, rv)}
                                >
                                  {rv}
                                </td>
                                <td>
                                  {isPending ? (
                                    <input
                                      className="input"
                                      style={{ padding: '4px 8px', fontSize: 12.5 }}
                                      disabled={isPKField}
                                      value={pickedVal}
                                      onChange={(e) => setMergeField(conflictKey, k, e.target.value)}
                                    />
                                  ) : (
                                    <span style={{ fontWeight: 600, color: 'var(--success)' }}>{mv}</span>
                                  )}
                                </td>
                              </tr>
                            )
                          })}
                        </tbody>
                      </table>
                    </div>
                  )}
                </div>
              )
            })
          )}
        </div>
        <Pagination
          page={page}
          pageSize={pageSize}
          total={total}
          loading={loading}
          pageSizeOptions={[10, 20, 50]}
          maxBrowsableTotal={nodeFilter === 'ALL' ? FEDERATED_WINDOW_CAP : undefined}
          note={federatedNote}
          onPageChange={setPage}
          onPageSizeChange={handlePageSizeChange}
        />
      </div>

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
