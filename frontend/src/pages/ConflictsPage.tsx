import { NavigationContext } from '../utils/navigation'
import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import {
  AlertTriangle,
  CheckCircle2,
  ChevronDown,
  ChevronRight,
  GitMerge,
  HelpCircle,
  RefreshCw,
  Search,
} from 'lucide-react'
import { api, ConflictItem, QueryCoverage, TopologyNode } from '../api/client'
import { HoverTip } from '../components/HoverTip'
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
  GRAPH_NODE_ROLE_LABELS,
  levelLabel,
  resolutionLabel,
  ToastType,
} from '../utils/labels'

interface Props {
  context: NavigationContext
  mode?: 'tree' | 'graph'
  canWrite?: boolean
  onRefresh: () => void
  notify: (msg: string, type?: ToastType) => void
}

const STATUS_TABS = ['ALL', 'PENDING', 'AUTO_RESOLVED', 'RESOLVED'] as const
const FEDERATED_WINDOW_CAP = 1000

interface MergeFieldDraft {
  value: string
  isNull: boolean
}

function serializeSnapshotValue(val: unknown): string {
  if (val === null || val === undefined) return ''
  return typeof val === 'object' ? JSON.stringify(val) : String(val)
}

function buildInitialMergeDraft(c: ConflictItem): Record<string, MergeFieldDraft> {
  const keys = Array.from(
    new Set([...Object.keys(c.local_data || {}), ...Object.keys(c.remote_data || {})]),
  )
  const out: Record<string, MergeFieldDraft> = {}
  for (const k of keys) {
    const val = c.local_data?.[k] !== undefined ? c.local_data[k] : c.remote_data?.[k]
    out[k] = {
      value: serializeSnapshotValue(val),
      isNull: val === null || val === undefined,
    }
  }
  return out
}

function formatSnapshotCell(val: unknown): string {
  if (val === null || val === undefined) return 'NULL'
  return serializeSnapshotValue(val)
}

function valuesDiffer(a: unknown, b: unknown): boolean {
  const aNull = a === null || a === undefined
  const bNull = b === null || b === undefined
  if (aNull !== bNull) return true
  if (aNull && bNull) return false
  return serializeSnapshotValue(a) !== serializeSnapshotValue(b)
}

export const ConflictsPage: React.FC<Props> = React.memo(({ onRefresh, notify, context, mode, canWrite = true }) => {
  const isGraphMode = mode === 'graph'
  const [items, setItems] = useState<ConflictItem[]>([])
  const [total, setTotal] = useState(0)
  const [pendingTotal, setPendingTotal] = useState(0)
  const [coverage, setCoverage] = useState<QueryCoverage | null>(null)
  const [nodes, setNodes] = useState<TopologyNode[]>([])
  const [loading, setLoading] = useState(true)
  const [dataSeq, setDataSeq] = useState(0)

  const [filter, setFilter] = useState<string>('ALL')
  const [nodeFilter, setNodeFilter] = useState(context.nodeId || 'ALL')
  const [searchInput, setSearchInput] = useState('')
  const [debouncedSearch, setDebouncedSearch] = useState('')
  const [page, setPage] = useState(1)
  const [pageSize, setPageSize] = useState(10)

  const [onlyDiffFields, setOnlyDiffFields] = useState(false)
  const [expandedMap, setExpandedMap] = useState<Record<string, boolean>>({})
  const [mergeDrafts, setMergeDrafts] = useState<Record<string, Record<string, MergeFieldDraft>>>({})
  const mergeBaselines = useRef(new Map<string, string>())
  const [confirmState, setConfirmState] = useState<{
    options: ConfirmOptions
    action: () => Promise<void>
  } | null>(null)
  const [busy, setBusy] = useState(false)

  const reqSeqRef = useRef(0)
  const prevSearchRef = useRef('')
  const nodeNameMap = useMemo(() => buildNodeNameMap(nodes), [nodes])

  useEffect(() => {
    const timer = window.setTimeout(() => {
      const trimmed = searchInput.trim()
      if (trimmed !== prevSearchRef.current) {
        prevSearchRef.current = trimmed
        setDebouncedSearch(trimmed)
        setPage(1)
      }
    }, 280)
    return () => window.clearTimeout(timer)
  }, [searchInput])

  // Load topology nodes once on mount and invalidate in-flight conflict loads on unmount
  useEffect(() => {
    let active = true
    api
      .listNodes()
      .then((res) => {
        if (active) setNodes(res.nodes || [])
      })
      .catch(() => {})
    return () => {
      active = false
      reqSeqRef.current++
    }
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
        const nextTotal = typeof cRes.total === 'number' ? cRes.total : list.length
        if (list.length === 0 && pg > 1) {
          const maxPg = nextTotal > 0 ? Math.max(1, Math.ceil(nextTotal / ps)) : 1
          setPage(Math.min(pg - 1, maxPg))
          return
        }
        setItems(list)
        setDataSeq((n) => n + 1)
        setTotal(nextTotal)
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

  const setMergeField = (conflictKey: string, field: string, value: string, isNull = false) => {
    setMergeDrafts((prev) => ({
      ...prev,
      [conflictKey]: { ...(prev[conflictKey] || {}), [field]: { value, isNull } },
    }))
  }

  const coerceMergedData = (c: ConflictItem, draft: Record<string, MergeFieldDraft>): Record<string, unknown> => {
    const out: Record<string, unknown> = {}
    for (const [k, entry] of Object.entries(draft)) {
      if (entry.isNull) {
        out[k] = null
        continue
      }
      const raw = entry.value
      const trimmed = raw.trim()
      const ref = c.local_data?.[k] ?? c.remote_data?.[k]
      if (typeof ref === 'number' && trimmed !== '') {
        const num = Number(trimmed)
        const digits = trimmed.match(/\d/g)?.length ?? 0
        if (Number.isFinite(num) && (Number.isSafeInteger(num) || (!Number.isInteger(num) && digits <= 15))) {
          out[k] = num
        } else {
          out[k] = trimmed
        }
      } else if (typeof ref === 'boolean') {
        const lower = trimmed.toLowerCase()
        out[k] = lower === 'true' || lower === '1'
      } else if (typeof ref === 'object' && ref !== null) {
        try {
          out[k] = JSON.parse(raw)
        } catch {
          throw new Error(`字段「${k}」需要合法的 JSON 格式，请检查语法后再提交`)
        }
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
      <div className="card">
        <div className="card-header">
          <div className="card-title">
            <AlertTriangle size={17} color="var(--warning)" />
            <span>
              冲突审计记录与人工仲裁（
              {coverage && !coverage.complete
                ? `已查询 ${coverage.queried_nodes}/${coverage.requested_nodes} 节点，共 ${total.toLocaleString()} 条`
                : `共 ${total.toLocaleString()} 条`}
              ）
            </span>
            <HoverTip
              preferPlacement="bottom"
              maxWidth={380}
              content={
                <div className="tip-card">
                  <div className="tip-card-title">逐字段交互合并说明</div>
                  <p className="tip-card-desc">
                    对待人工处理的冲突，可一键「保留本节点」或「采纳远端」，也可<strong>直接点击“本地值”或“远端值”单元格</strong>或在右侧手动编辑后点击「提交自定义合并」广播全网收敛。历史记录默认折叠为摘要行，点击标题即可展开。
                  </p>
                </div>
              }
            >
              <span className="title-help-btn" aria-label="冲突仲裁说明">
                <HelpCircle size={12} />
              </span>
            </HoverTip>
          </div>
          <div className="card-toolbar">
            <div className="search-box">
              <Search size={14} />
              <input
                placeholder="搜索表名 / 主键 / ID..."
                value={searchInput}
                onChange={(e) => handleSearchChange(e.target.value)}
              />
            </div>
            <ThemeSelect
              className="select"
              style={{ width: 158 }}
              value={nodeFilter}
              onChange={(e) => handleNodeChange(e.target.value)}
            >
              <option value="ALL">全部节点冲突</option>
              {nodes.map((n) => (
                <option key={n.id} value={n.id}>
                  {isGraphMode ? GRAPH_NODE_ROLE_LABELS[n.role] || n.id : levelLabel(n.level)} · {n.name}
                </option>
              ))}
            </ThemeSelect>
            <div className="segmented" role="tablist" aria-label="冲突状态筛选">
              {STATUS_TABS.map((st) => (
                <button
                  key={st}
                  type="button"
                  role="tab"
                  aria-selected={filter === st}
                  className={`segmented-btn ${filter === st ? 'active' : ''}`}
                  onClick={() => handleFilterChange(st)}
                >
                  {CONFLICT_STATUS_LABELS[st]}
                  {st === 'PENDING' && pendingTotal > 0 ? ` (${pendingTotal})` : ''}
                </button>
              ))}
            </div>
            {items.length > 0 && (
              <>
                <label style={{ display: 'inline-flex', alignItems: 'center', gap: 5, fontSize: 12, color: 'var(--text-secondary)' }}>
                  <input
                    type="checkbox"
                    checked={onlyDiffFields}
                    onChange={(e) => setOnlyDiffFields(e.target.checked)}
                  />
                  仅看差异
                </label>
                <button className="btn btn-sm" onClick={toggleAllOnPage}>
                  {hasCollapsedOnPage ? '展开全部' : '折叠已处理'}
                </button>
              </>
            )}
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
          ) : (
            <div key={`conflicts-${dataSeq}`} className="data-stagger-list">
              {items.length === 0 ? (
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
              const diffCount = allKeys.filter((k) => valuesDiffer(c.local_data?.[k], c.remote_data?.[k])).length
              const visibleKeys = onlyDiffFields
                ? allKeys.filter((k) => valuesDiffer(c.local_data?.[k], c.remote_data?.[k]))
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
                      <button
                        type="button"
                        className="btn btn-sm"
                        style={{ padding: '2px 5px', minWidth: 26 }}
                        aria-expanded={expanded}
                        aria-label={expanded ? `收起冲突 ${c.table_name}[${c.pk_value}] 详情` : `展开冲突 ${c.table_name}[${c.pk_value}] 详情`}
                        onClick={(e) => {
                          e.stopPropagation()
                          toggleExpanded(c)
                        }}
                      >
                        {expanded ? (
                          <ChevronDown size={15} color="var(--text-muted)" />
                        ) : (
                          <ChevronRight size={15} color="var(--text-muted)" />
                        )}
                      </button>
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
                      canWrite ? (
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
                        <span className="badge badge-slate">只读权限（待运维裁决）</span>
                      )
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
                              {c.status === 'PENDING'
                                ? canWrite
                                  ? '最终合并值（点击左侧快选或直接编辑）'
                                  : '最终合并值（只读）'
                                : '最终收敛结果'}
                            </th>
                          </tr>
                        </thead>
                        <tbody>
                          {visibleKeys.map((k) => {
                            const lRaw = c.local_data?.[k]
                            const rRaw = c.remote_data?.[k]
                            const lNull = lRaw === null || lRaw === undefined
                            const rNull = rRaw === null || rRaw === undefined
                            const lv = formatSnapshotCell(lRaw)
                            const rv = formatSnapshotCell(rRaw)
                            const mv = c.merged_data ? formatSnapshotCell(c.merged_data[k]) : '-'
                            const diff = valuesDiffer(lRaw, rRaw)
                            const picked = draft[k] || { value: '', isNull: false }
                            const isPending = c.status === 'PENDING' && canWrite
                            const isPKField = c.pk_column
                              .split(',')
                              .map((s) => s.trim())
                              .includes(k)
                            const matchesLocal =
                              picked.isNull === lNull && (lNull || picked.value === serializeSnapshotValue(lRaw))
                            const matchesRemote =
                              picked.isNull === rNull && (rNull || picked.value === serializeSnapshotValue(rRaw))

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
                                      ? `merge-pick-cell ${matchesLocal && diff ? 'merge-pick-active' : ''}`
                                      : ''
                                  }
                                  title={isPending && !isPKField ? '点击采用本节点值' : undefined}
                                  onClick={() =>
                                    isPending &&
                                    !isPKField &&
                                    setMergeField(conflictKey, k, serializeSnapshotValue(lRaw), lNull)
                                  }
                                >
                                  {lNull ? <span className="badge badge-slate" style={{ fontSize: 10 }}>NULL</span> : lv}
                                </td>
                                <td
                                  className={
                                    isPending && !isPKField
                                      ? `merge-pick-cell ${matchesRemote && diff ? 'merge-pick-active' : ''}`
                                      : ''
                                  }
                                  title={isPending && !isPKField ? '点击采用远端值' : undefined}
                                  onClick={() =>
                                    isPending &&
                                    !isPKField &&
                                    setMergeField(conflictKey, k, serializeSnapshotValue(rRaw), rNull)
                                  }
                                >
                                  {rNull ? <span className="badge badge-slate" style={{ fontSize: 10 }}>NULL</span> : rv}
                                </td>
                                <td>
                                  {isPending ? (
                                    <div style={{ display: 'flex', alignItems: 'center', gap: 6 }}>
                                      <input
                                        className="input"
                                        style={{ padding: '4px 8px', fontSize: 12.5, flex: 1 }}
                                        disabled={isPKField || picked.isNull}
                                        placeholder={picked.isNull ? 'NULL' : ''}
                                        value={picked.isNull ? '' : picked.value}
                                        onChange={(e) => setMergeField(conflictKey, k, e.target.value, false)}
                                      />
                                      {!isPKField && (
                                        <label
                                          style={{
                                            display: 'inline-flex',
                                            alignItems: 'center',
                                            gap: 3,
                                            fontSize: 11,
                                            color: 'var(--text-muted)',
                                            whiteSpace: 'nowrap',
                                            cursor: 'pointer',
                                          }}
                                        >
                                          <input
                                            type="checkbox"
                                            checked={picked.isNull}
                                            onChange={(e) => setMergeField(conflictKey, k, picked.value, e.target.checked)}
                                          />
                                          NULL
                                        </label>
                                      )}
                                    </div>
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
