import { NavigationContext } from '../utils/navigation'
import React, { useEffect, useMemo, useRef, useState } from 'react'
import {
  AlertTriangle,
  ArrowLeftRight,
  CheckCircle2,
  ChevronDown,
  ChevronRight,
  Code2,
  Globe,
  HelpCircle,
  Search,
  ShieldCheck,
  Table2,
  Wrench,
} from 'lucide-react'
import {
  api,
  APIError,
  AuditDetailPage,
  AuditReport,
  AuditRowDiff,
  GraphEdgeStatusView,
  NetworkCell,
  ReconcileRepairMode,
  ReconcileRepairResult,
  TableMeta,
  TopologyNode,
  WholeDBReconcileReport,
} from '../api/client'
import { HoverTip } from '../components/HoverTip'
import { LoadingBanner, Spinner } from '../components/Loading'
import { ConfirmDialog, ConfirmOptions, JsonViewerModal } from '../components/Modal'
import { Pagination } from '../components/Pagination'
import { ThemeSelect } from '../components/ThemeSelect'
import {
  buildNodeNameMap,
  diffRowObjects,
  displayNodeName,
  levelLabel,
  ToastType,
} from '../utils/labels'

interface Props {
  context: NavigationContext
  mode?: 'tree' | 'graph'
  localNodeId?: string
  canWrite?: boolean
  onRefresh: () => void
  notify: (msg: string, type?: ToastType) => void
}

const REPAIR_MODES: {
  key: ReconcileRepairMode
  title: string
  badge: string
  badgeClass: string
  desc: string
  danger?: boolean
}[] = [
  {
    key: 'MERGE_KEEP_SOURCE',
    title: '双向安全补齐（冲突以基准为准）',
    badge: '推荐 · 零删除',
    badgeClass: 'badge-green',
    desc: '基准独有行 → 补给目标；目标独有行 → 反向回补给基准（绝不删数据）；字段值冲突行以基准为准。',
  },
  {
    key: 'MERGE_KEEP_TARGET',
    title: '双向安全补齐（冲突以目标为准）',
    badge: '安全 · 零删除',
    badgeClass: 'badge-blue',
    desc: '基准独有行 → 补给目标；目标独有行 → 反向回补给基准（绝不删数据）；字段值冲突行以目标为准。',
  },
  {
    key: 'SOURCE_WINS',
    title: '强制单向覆盖（完全以基准为准）',
    badge: '⚠ 会删目标多余行',
    badgeClass: 'badge-red',
    desc: '使目标严格等于基准：基准独有/冲突行覆盖目标，同时会删除目标节点上多余的行（请确认基准数据最完整）。',
    danger: true,
  },
]

type DiffKind = 'ALL' | 'MISSING' | 'MISMATCH' | 'EXTRA'
const diffKinds = ['ALL', 'MISSING', 'MISMATCH', 'EXTRA'] as const

interface FlatDiffRow {
  kind: Exclude<DiffKind, 'ALL'>
  diff: AuditRowDiff
  id?: number
  previewOmitted?: boolean
}

function differenceCounts(report: AuditReport) {
  return report.difference_counts || {
    missing: (report.missing_on_target || []).length,
    mismatch: (report.mismatched_rows || []).length,
    extra: (report.extra_on_target || []).length,
  }
}

const AuditDetailsPanel: React.FC<{
  rep: AuditReport
  repairMode: ReconcileRepairMode
  onInspect: (payload: { title: string; data: unknown }) => void
}> = ({ rep, repairMode, onInspect }) => {
  const [kindFilter, setKindFilter] = useState<DiffKind>('ALL')
  const [pkSearch, setPkSearch] = useState('')
  const [page, setPage] = useState(1)
  const [pageSize, setPageSize] = useState(20)
  const [remotePage, setRemotePage] = useState<AuditDetailPage | null>(null)
  const [pageLoading, setPageLoading] = useState(!!rep.detail_id)
  const [diffSeq, setDiffSeq] = useState(0)
  const [detailError, setDetailError] = useState('')
  const [inspecting, setInspecting] = useState(false)
  const inspection = useRef<AbortController | null>(null)
  const detailId = rep.detail_id
  const counts = differenceCounts(rep)
  useEffect(() => () => inspection.current?.abort(), [])

  useEffect(() => {
    setRemotePage(null)
  }, [detailId, rep.table_name])

  useEffect(() => {
    if (!detailId) return
    const controller = new AbortController()
    setPageLoading(true)
    setDetailError('')
    const timeout = window.setTimeout(() => {
      api.reconcileDetails(detailId, {
        table: rep.table_name, kind: diffKinds.indexOf(kindFilter), q: pkSearch.trim(), page, size: pageSize,
      }, controller.signal).then((result) => {
        if (!controller.signal.aborted) {
          setRemotePage(result)
          setDiffSeq((n) => n + 1)
        }
      }).catch((error) => {
        if (!controller.signal.aborted) setDetailError((error as Error).message)
      }).finally(() => {
        if (!controller.signal.aborted) setPageLoading(false)
      })
    }, pkSearch ? 200 : 0)
    return () => {
      window.clearTimeout(timeout)
      controller.abort()
    }
  }, [detailId, rep.table_name, kindFilter, pkSearch, page, pageSize])

  const allDiffs = useMemo<FlatDiffRow[]>(() => {
    const out: FlatDiffRow[] = []
    for (const d of rep.missing_on_target || []) out.push({ kind: 'MISSING', diff: d })
    for (const d of rep.mismatched_rows || []) out.push({ kind: 'MISMATCH', diff: d })
    for (const d of rep.extra_on_target || []) out.push({ kind: 'EXTRA', diff: d })
    return out
  }, [rep])

  const filteredDiffs = useMemo(() => {
    const q = pkSearch.trim().toLowerCase()
    return allDiffs.filter((item) => {
      if (kindFilter !== 'ALL' && item.kind !== kindFilter) return false
      if (!q) return true
      return item.diff.pk_value.toLowerCase().includes(q)
    })
  }, [allDiffs, kindFilter, pkSearch])

  const total = detailId ? (remotePage?.total || 0) : filteredDiffs.length
  const safePage = detailId ? (remotePage?.page || 1) : Math.min(page, Math.max(1, Math.ceil(total / pageSize)))
  const pageRows: FlatDiffRow[] = detailId
    ? (remotePage?.items || []).map((row) => ({ kind: diffKinds[row.kind], diff: row, id: row.id, previewOmitted: row.preview_omitted }))
    : filteredDiffs.slice((safePage - 1) * pageSize, safePage * pageSize)

  const inspect = async ({ diff, id, previewOmitted }: FlatDiffRow) => {
    inspection.current?.abort()
    const controller = new AbortController()
    inspection.current = controller
    setInspecting(true)
    setDetailError('')
    try {
      const row = detailId && id && previewOmitted ? await api.reconcileDetailRow(detailId, rep.table_name, id, controller.signal) : diff
      if (!controller.signal.aborted) onInspect({ title: `${rep.table_name}[${row.pk_value}] 差异行数据`, data: { source_row: row.source_row, target_row: row.target_row } })
    } catch (error) {
      if (!controller.signal.aborted) setDetailError((error as Error).message)
    } finally {
      if (inspection.current === controller && !controller.signal.aborted) setInspecting(false)
    }
  }

  return (
    <div>
      <div style={{ fontSize: 12.5, fontWeight: 600, marginBottom: 8 }}>
        16 分桶 Merkle 摘要视图（绿色一致，红色漂移）
      </div>
      <div className="bucket-grid" style={{ marginBottom: 16 }}>
        {(rep.buckets || []).map((b) => (
          <div key={b.bucket_id} className={`bucket-cell ${b.divergent ? 'bucket-drift' : 'bucket-ok'}`}>
            <div style={{ fontWeight: 700 }}>分桶 #{b.bucket_id}</div>
            <div>{b.row_count} 行</div>
            <div className="mono" style={{ fontSize: 10, opacity: 0.8 }} title={`摘要值：${b.hash}`}>
              {b.hash.slice(0, 8)}
            </div>
          </div>
        ))}
      </div>

      {!rep.consistent && (
        <div style={{ border: '1px solid var(--border)', borderRadius: 12, overflow: 'hidden', background: 'rgba(8, 18, 36, 0.56)' }}>
          {rep.details_truncated && !detailId && (
            <div className="page-tip">当前修复结果含差异统计及有限预览。可重新对账，按页查看完整差异。</div>
          )}
          <div
            style={{
              padding: '10px 14px',
              background: 'rgba(10, 22, 43, 0.72)',
              borderBottom: '1px solid var(--border)',
              display: 'flex',
              alignItems: 'center',
              justifyContent: 'space-between',
              flexWrap: 'wrap',
              gap: 8,
            }}
          >
            <div style={{ display: 'flex', gap: 6, flexWrap: 'wrap' }}>
              <button
                type="button"
                className={`btn btn-sm ${kindFilter === 'ALL' ? 'btn-primary' : ''}`}
                onClick={() => {
                  setKindFilter('ALL')
                  setPage(1)
                }}
              >
                全部差异 ({counts.missing + counts.mismatch + counts.extra})
              </button>
              <button
                type="button"
                className={`btn btn-sm ${kindFilter === 'MISSING' ? 'btn-primary' : ''}`}
                onClick={() => {
                  setKindFilter('MISSING')
                  setPage(1)
                }}
              >
                目标缺失 ({counts.missing})
              </button>
              <button
                type="button"
                className={`btn btn-sm ${kindFilter === 'MISMATCH' ? 'btn-primary' : ''}`}
                onClick={() => {
                  setKindFilter('MISMATCH')
                  setPage(1)
                }}
              >
                字段不一致 ({counts.mismatch})
              </button>
              <button
                type="button"
                className={`btn btn-sm ${kindFilter === 'EXTRA' ? 'btn-primary' : ''}`}
                onClick={() => {
                  setKindFilter('EXTRA')
                  setPage(1)
                }}
              >
                目标独有 ({counts.extra})
              </button>
            </div>
            <div className="search-box" style={{ minWidth: 200 }}>
              <Search size={13} />
              <input
                placeholder="按主键值筛选差异行..."
                maxLength={256}
                value={pkSearch}
                onChange={(e) => {
                  setPkSearch(e.target.value)
                  setPage(1)
                }}
              />
            </div>
          </div>

          <div className="table-wrap">
            {detailError && <div role="alert" style={{ padding: 12, color: '#fda4af' }}>{detailError}</div>}
            <table>
              <thead>
                <tr>
                  <th style={{ width: 120 }}>差异类型</th>
                  <th style={{ width: 150 }}>主键值</th>
                  <th>差异字段高亮对比（基准 → 目标）</th>
                  <th style={{ width: 90 }}>完整行</th>
                </tr>
              </thead>
              <tbody
                key={pageLoading ? 'loading' : `diff-${diffSeq}`}
                className={pageLoading ? undefined : 'data-fade-in-flat'}
              >
                {pageLoading || pageRows.length === 0 ? (
                  <tr>
                    <td colSpan={4} style={{ textAlign: 'center', color: 'var(--text-muted)', padding: 18 }}>
                      {pageLoading ? '正在加载差异明细…' : detailError ? '差异明细不可用' : '当前筛选条件下无匹配差异行'}
                    </td>
                  </tr>
                ) : (
                  pageRows.map((item) => {
                    const { kind, diff: d, previewOmitted } = item
                    if (kind === 'MISSING') {
                      return (
                        <tr key={item.id ?? `miss-${d.pk_value}`}>
                          <td>
                            <span className="badge badge-red">目标缺失</span>
                          </td>
                          <td className="mono">{d.pk_value}</td>
                          <td style={{ fontSize: 12, color: '#fda4af' }}>
                            目标节点缺少此归属行{previewOmitted ? '，可打开完整行查看' : `（基准存在 ${Object.keys(d.source_row || {}).length} 列）`}
                          </td>
                          <td>
                            <button
                              className="btn btn-sm"
                              disabled={inspecting}
                              onClick={() => void inspect(item)}
                            >
                              <Code2 size={11} /> JSON
                            </button>
                          </td>
                        </tr>
                      )
                    }
                    if (kind === 'MISMATCH') {
                      const diffs = diffRowObjects(d.source_row, d.target_row).filter((x) => x.changed)
                      return (
                        <tr key={item.id ?? `mis-${d.pk_value}`}>
                          <td>
                            <span className="badge badge-amber">字段不一致</span>
                          </td>
                          <td className="mono">{d.pk_value}</td>
                          <td>
                            <div style={{ display: 'flex', flexDirection: 'column', gap: 4 }}>
                              {previewOmitted && <span>此行较宽，请打开完整行查看</span>}
                              {diffs.map((f) => (
                                <div key={f.column} style={{ fontSize: 12 }}>
                                  <span className="mono" style={{ fontWeight: 700, color: 'var(--text-primary)' }}>
                                    {f.column}
                                  </span>
                                  ：
                                  <span className="badge badge-green" style={{ fontSize: 11, marginRight: 4 }}>
                                    基准: {f.sourceVal}
                                  </span>
                                  →
                                  <span className="badge badge-red" style={{ fontSize: 11, marginLeft: 4 }}>
                                    目标: {f.targetVal}
                                  </span>
                                </div>
                              ))}
                            </div>
                          </td>
                          <td>
                            <button
                              className="btn btn-sm"
                              disabled={inspecting}
                              onClick={() => void inspect(item)}
                            >
                              <Code2 size={11} /> JSON
                            </button>
                          </td>
                        </tr>
                      )
                    }
                    return (
                      <tr key={item.id ?? `ext-${d.pk_value}`}>
                        <td>
                          <span className="badge badge-purple">目标独有行</span>
                        </td>
                        <td className="mono">{d.pk_value}</td>
                        <td style={{ fontSize: 12, color: '#ddd6fe' }}>
                          {repairMode === 'SOURCE_WINS'
                            ? '基准库无此记录（当前为强制单向覆盖，修复时将从目标清理）'
                            : '基准库无此记录（当前为双向安全补齐，修复时将反向回补给基准，不会删除！）'}
                        </td>
                        <td>
                          <button
                            className="btn btn-sm"
                            disabled={inspecting}
                            onClick={() => void inspect(item)}
                          >
                            <Code2 size={11} /> JSON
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
            page={safePage}
            pageSize={pageSize}
            total={total}
            loading={pageLoading}
            pageSizeOptions={[10, 20, 50, 100]}
            unitLabel="行"
            onPageChange={setPage}
            onPageSizeChange={(sz) => {
              setPageSize(sz)
              setPage(1)
            }}
          />
        </div>
      )}
    </div>
  )
}

export const ReconcilePage: React.FC<Props> = React.memo(({ mode: clusterMode, localNodeId = '', canWrite = true, onRefresh, notify, context }) => {
  const isGraphMode = clusterMode === 'graph'
  const [mode, setMode] = useState<'single' | 'whole' | 'edge'>(isGraphMode ? 'edge' : 'single')
  const [repairMode, setRepairMode] = useState<ReconcileRepairMode>('MERGE_KEEP_SOURCE')
  const [edgeRepairMode, setEdgeRepairMode] = useState<ReconcileRepairMode>('MERGE_KEEP_SOURCE')
  const [nodes, setNodes] = useState<TopologyNode[]>([])
  const [graphEdges, setGraphEdges] = useState<GraphEdgeStatusView[]>([])
  const [selectedEdgeId, setSelectedEdgeId] = useState('')
  const [edgeTableFilter, setEdgeTableFilter] = useState(context.table || '')
  const [edgeReports, setEdgeReports] = useState<AuditReport[]>([])
  const [edgeReportEdgeId, setEdgeReportEdgeId] = useState('')
  const [edgeConsistent, setEdgeConsistent] = useState<boolean | null>(null)
  const edgeCompareSeqRef = useRef(0)
  const treeCompareSeqRef = useRef(0)
  const mountedRef = useRef(true)
  useEffect(() => {
    mountedRef.current = true
    return () => {
      mountedRef.current = false
      edgeCompareSeqRef.current += 1
      treeCompareSeqRef.current += 1
    }
  }, [])
  const [matrix, setMatrix] = useState<NetworkCell[]>([])
  const [syncedTables, setSyncedTables] = useState<TableMeta[]>([])
  const [sourceId, setSourceId] = useState('')
  const [targetId, setTargetId] = useState('')
  const [tableName, setTableName] = useState('')
  const [initialLoading, setInitialLoading] = useState(true)

  // Single-table report & Whole-DB report
  const [report, setReport] = useState<AuditReport | null>(null)
  const [reportSeq, setReportSeq] = useState(0)
  const [lastSingleRepair, setLastSingleRepair] = useState<ReconcileRepairResult | null>(null)
  const [wholeReport, setWholeReport] = useState<WholeDBReconcileReport | null>(null)
  const [wholeReportSeq, setWholeReportSeq] = useState(0)
  const [expandedTable, setExpandedTable] = useState<string | null>(null)
  const [wholeSearch, setWholeSearch] = useState('')
  const [wholeOnlyDrifted, setWholeOnlyDrifted] = useState(false)
  const [wholePage, setWholePage] = useState(1)
  const [wholePageSize, setWholePageSize] = useState(20)

  const [inspectJson, setInspectJson] = useState<{ title: string; data: unknown } | null>(null)
  const [confirmState, setConfirmState] = useState<{
    options: ConfirmOptions
    action: () => Promise<void>
  } | null>(null)
  const [busyAction, setBusyAction] = useState<string | null>(null)

  const nodeNameMap = useMemo(() => buildNodeNameMap(nodes), [nodes])
  const initialLocalNodeIdRef = useRef(localNodeId)
  if (!initialLocalNodeIdRef.current && localNodeId) initialLocalNodeIdRef.current = localNodeId
  const didInitRef = useRef(false)

  const reachMap = useMemo(() => {
    const m = new Map<string, NetworkCell>()
    for (const c of matrix) {
      m.set(`${c.from_id}|${c.to_id}`, c)
    }
    return m
  }, [matrix])

  const canLocalReach = (peerId: string): boolean => {
    if (!localNodeId || !peerId || peerId === localNodeId) return true
    const cell = reachMap.get(`${localNodeId}|${peerId}`)
    return cell ? cell.allowed : true
  }

  useEffect(() => {
    let cancelled = false
    setInitialLoading(true)
    Promise.all([
      api.listNodes(),
      isGraphMode ? Promise.resolve({ tables: [] as TableMeta[] }) : api.listTables(),
      isGraphMode ? Promise.resolve({ nodes: [], matrix: [] as NetworkCell[] }) : api.networkMatrix().catch(() => ({ nodes: [], matrix: [] as NetworkCell[] })),
      clusterMode === 'tree' ? Promise.resolve(null) : api.graphOverview().catch(() => null),
    ])
      .then(([n, t, mat, gov]) => {
        if (cancelled) return
        const nl = n.nodes || []
        const tl = (t.tables || []).filter((x) => !!x.matched_rule_id)
        const cells = mat.matrix || []
        setNodes(nl)
        setSyncedTables(tl)
        setMatrix(cells)
        if (gov?.mode === 'graph') {
          const edgesList = gov.edges || []
          setGraphEdges(edgesList)
          if (edgesList.length > 0) {
            const matchRuleTable = (pattern: string, tbl: string) => {
              if (!pattern || !tbl) return false
              if (pattern === tbl || pattern === '*') return true
              const escaped = pattern.replace(/[.+^${}()|[\]\\]/g, '\\$&').replace(/\*/g, '.*').replace(/\?/g, '.')
              return new RegExp(`^${escaped}$`, 'i').test(tbl)
            }
            const nodeEdges = context.nodeId
              ? edgesList.filter(
                  (ev) => ev.edge.source_node_id === context.nodeId || ev.edge.target_node_id === context.nodeId,
                )
              : edgesList
            let matchedByCtx: GraphEdgeStatusView | undefined
            let resolvedSourceTable: string | undefined
            if (context.table) {
              for (const ev of nodeEdges) {
                const hit = (ev.effective_rules || []).find(
                  (r) =>
                    r.enabled &&
                    (matchRuleTable(r.source_table, context.table!) ||
                      (r.target_table && r.target_table.toLowerCase() === context.table!.toLowerCase())),
                )
                if (hit) {
                  matchedByCtx = ev
                  if (hit.target_table && hit.target_table.toLowerCase() === context.table!.toLowerCase() && !hit.source_table.includes('*')) {
                    resolvedSourceTable = hit.source_table
                  }
                  break
                }
              }
            }
            if (!matchedByCtx && context.nodeId) {
              matchedByCtx = nodeEdges[0]
            }
            setSelectedEdgeId((prev) => prev || matchedByCtx?.edge.id || edgesList[0].edge.id)
            if (resolvedSourceTable) {
              setEdgeTableFilter(resolvedSourceTable)
            }
          }
          setMode('edge')
        }

        const cellLookup = new Map<string, NetworkCell>()
        for (const c of cells) cellLookup.set(`${c.from_id}|${c.to_id}`, c)

        const effectiveLocal = initialLocalNodeIdRef.current || localNodeId
        const sourceCandidates = nl.filter((x) => x.id !== context.nodeId)
        const preferredSource = sourceCandidates.find((x) => x.id === effectiveLocal)?.id || sourceCandidates[0]?.id || ''
        setSourceId((prev) => prev || preferredSource)

        if (nl.length > 1) {
          // Pick first peer that the current node is allowed to dial by network policy!
          const reachablePeer = nl.find((x) => {
            if (x.id === preferredSource) return false
            if (!effectiveLocal) return true
            const c = cellLookup.get(`${effectiveLocal}|${x.id}`)
            return !c || c.allowed
          })
          const fallbackPeer = nl.find((x) => x.id !== preferredSource)
          const preferredTarget = context.nodeId
            ? nl.find((x) => x.id === context.nodeId)?.id
            : reachablePeer?.id || fallbackPeer?.id
          setTargetId((prev) => prev || preferredTarget || '')
        }
        const preferredTable = context.table ? tl.find((t) => t.name === context.table) : tl[0]
        if (preferredTable) setTableName((prev) => prev || preferredTable.name)
      })
      .catch((e: unknown) => {
        if (!cancelled) notify(`加载对账配置失败：${(e as Error).message}`, 'error')
      })
      .finally(() => {
        if (cancelled) return
        didInitRef.current = true
        setInitialLoading(false)
      })
    return () => {
      cancelled = true
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [context.nodeId, context.table, isGraphMode])

  // If runtime.node_id arrives slightly after initial fetch, prefer it as sourceId only when user hasn't picked a custom pair
  useEffect(() => {
    if (!didInitRef.current || !localNodeId) return
    setSourceId((prev) => (prev ? prev : localNodeId))
  }, [localNodeId])

  const blockedReason = useMemo(() => {
    if (!localNodeId || !sourceId || !targetId) return null
    const srcCell = sourceId !== localNodeId ? reachMap.get(`${localNodeId}|${sourceId}`) : null
    if (srcCell && !srcCell.allowed) {
      return {
        nodeName: displayNodeName(nodeNameMap, sourceId),
        reason: srcCell.reason,
      }
    }
    const tgtCell = targetId !== localNodeId ? reachMap.get(`${localNodeId}|${targetId}`) : null
    if (tgtCell && !tgtCell.allowed) {
      return {
        nodeName: displayNodeName(nodeNameMap, targetId),
        reason: tgtCell.reason,
      }
    }
    return null
  }, [localNodeId, sourceId, targetId, reachMap, nodeNameMap])

  const swapDirection = () => {
    const oldSrc = sourceId
    const oldTgt = targetId
    setSourceId(oldTgt)
    setTargetId(oldSrc)
    setReport(null)
    setLastSingleRepair(null)
    setWholeReport(null)
    notify(
      `已切换基准方向：当前以「${displayNodeName(nodeNameMap, oldTgt)}」为基准 ⇄「${displayNodeName(nodeNameMap, oldSrc)}」为目标`,
      'info',
    )
  }

  const runCompareSingle = async () => {
    if (!sourceId || !targetId || !tableName) {
      notify('请先选择基准节点、待校验节点和业务表', 'warning')
      return
    }
    const reqSeq = ++treeCompareSeqRef.current
    setLastSingleRepair(null)
    setBusyAction(`正在对表 ${tableName} 执行 16 分桶 Merkle 摘要比对...`)
    try {
      const res = await api.reconcileCompare(sourceId, targetId, tableName)
      if (reqSeq !== treeCompareSeqRef.current) return
      const counts = differenceCounts(res)
      setReport(res)
      setReportSeq((n) => n + 1)
      const srcName = displayNodeName(nodeNameMap, sourceId)
      const tgtName = displayNodeName(nodeNameMap, targetId)
      notify(
        res.consistent
          ? `对账通过：「${srcName}」与「${tgtName}」在表 ${tableName} 的共享作用域数据 100% 完全一致！`
          : `检测到数据差异！目标缺失 ${counts.missing} 行 / 目标独有 ${counts.extra} 行 / 字段不一致 ${counts.mismatch} 行`,
        res.consistent ? 'success' : 'warning',
      )
    } catch (e: unknown) {
      if (reqSeq !== treeCompareSeqRef.current) return
      notify(`对账失败：${(e as Error).message}`, 'error')
    } finally {
      if (reqSeq === treeCompareSeqRef.current) setBusyAction(null)
    }
  }

  const [repairSessionTick, setRepairSessionTick] = useState(0)
  const repairRequestKey = (table: string) => JSON.stringify(['treesync.repair', sourceId, targetId, table, repairMode])

  const readRepairSession = (key: string): string | null => {
    void repairSessionTick
    try {
      return window.sessionStorage.getItem(key)
    } catch {
      return null
    }
  }

  const clearRepairSession = (key: string) => {
    try {
      window.sessionStorage.removeItem(key)
    } catch {
      // ignore storage errors
    }
    setRepairSessionTick((t) => t + 1)
  }

  const getRepairID = (key: string) => {
    const pending = readRepairSession(key)
    if (pending) return pending
    const created = Array.from(crypto.getRandomValues(new Uint8Array(16)), (n) => n.toString(16).padStart(2, '0')).join('')
    try {
      window.sessionStorage.setItem(key, created)
    } catch {
      // ignore storage errors in private mode
    }
    setRepairSessionTick((t) => t + 1)
    return created
  }

  const requestRepairSingle = () => {
    const srcName = displayNodeName(nodeNameMap, sourceId)
    const tgtName = displayNodeName(nodeNameMap, targetId)
    const meta = REPAIR_MODES.find((m) => m.key === repairMode)!
    setConfirmState({
      options: {
        title: `确认修复单表差异：${tableName}`,
        message: (
          <div style={{ display: 'grid', gap: 8 }}>
            <div>
              修复模式：<strong>{meta.title}</strong>
            </div>
            <div>
              基准节点：<strong>{srcName}</strong> ⇄ 目标节点：<strong>{tgtName}</strong>
            </div>
            <div style={{ fontSize: 12.5, color: meta.danger ? '#fda4af' : 'var(--text-secondary)' }}>{meta.desc}</div>
          </div>
        ),
        confirmText: meta.danger ? '确认强制单向覆盖' : '确认安全双向修复',
        tone: meta.danger ? 'danger' : 'primary',
      },
      action: async () => {
        setBusyAction(`正在按「${meta.title}」修复表 ${tableName}...`)
        const key = repairRequestKey(tableName)
        try {
          const res = await api.reconcileRepair(sourceId, targetId, tableName, repairMode, getRepairID(key))
          if (res.verified !== false) clearRepairSession(key)
          setReport(res.report)
          setReportSeq((n) => n + 1)
          setLastSingleRepair(res)
          const applied = res.applied_count ?? res.repaired_count
          const planned = res.planned_count ?? res.repaired_count
          const parts: string[] = [`实际应用 ${applied}/${planned} 行`]
          if (res.verified_count !== undefined) parts.push(`复核一致 ${res.verified_count} 行`)
          if ((res.skipped_count ?? 0) > 0) parts.push(`跳过/保留本地 ${res.skipped_count} 行`)
          if ((res.concurrent_skipped_count ?? 0) > 0) parts.push(`并发变更跳过 ${res.concurrent_skipped_count} 行`)
          if ((res.tombstone_protected_count ?? 0) > 0) parts.push(`墓碑防复活 ${res.tombstone_protected_count} 行`)
          if ((res.dlq_count ?? 0) > 0) parts.push(`进入死信 ${res.dlq_count} 行`)
          if (res.verified === false || res.verify_status === 'VERIFY_FAILED') {
            notify(
              `修复已投递（${parts.join(' · ')}），但复核失败（待复核）：${res.verify_error || '请稍后重新对账'}`,
              'warning',
            )
          } else {
            notify(
              `修复完成（${parts.join(' · ')}），复核结果：${res.report.consistent ? '100% 一致' : '仍有差异'}`,
              res.report.consistent ? 'success' : 'warning',
            )
          }
          onRefresh()
        } catch (e: unknown) {
          if (e instanceof APIError && [400, 403, 404, 410].includes(e.status)) {
            clearRepairSession(key)
          }
          notify(`修复失败：${(e as Error).message}`, 'error')
        } finally {
          setBusyAction(null)
        }
      },
    })
  }

  const runCompareWholeDB = async () => {
    if (!sourceId || !targetId) {
      notify('请先选择基准节点和待校验目标节点', 'warning')
      return
    }
    const reqSeq = ++treeCompareSeqRef.current
    setBusyAction('正在按外键拓扑顺序执行整库全表 16 分桶 Merkle 巡检...')
    try {
      const res = await api.reconcileCompareDB(sourceId, targetId)
      if (reqSeq !== treeCompareSeqRef.current) return
      setWholeReport(res)
      setWholeReportSeq((n) => n + 1)
      const firstDrift = (res.reports || []).find((r) => !r.consistent)
      setExpandedTable(firstDrift?.table_name || null)
      notify(
        res.consistent
          ? `整库巡检通过！共核验 ${res.total_tables} 张表（${res.total_matched_rows} 行），100% 完全一致（耗时 ${res.duration_ms}ms）`
          : `整库巡检完成：${res.total_tables} 张表中有 ${res.drifted_tables} 张存在差异，请选择修复模式后一键修复！`,
        res.consistent ? 'success' : 'warning',
      )
    } catch (e: unknown) {
      if (reqSeq !== treeCompareSeqRef.current) return
      notify(`整库巡检失败：${(e as Error).message}`, 'error')
    } finally {
      if (reqSeq === treeCompareSeqRef.current) setBusyAction(null)
    }
  }

  const requestRepairWholeDB = () => {
    const srcName = displayNodeName(nodeNameMap, sourceId)
    const tgtName = displayNodeName(nodeNameMap, targetId)
    const meta = REPAIR_MODES.find((m) => m.key === repairMode)!
    setConfirmState({
      options: {
        title: '确认执行整库全表自动修复',
        message: (
          <div style={{ display: 'grid', gap: 8 }}>
            <div>
              修复模式：<strong>{meta.title}</strong>
            </div>
            <div>
              基准节点：<strong>{srcName}</strong> ⇄ 目标节点：<strong>{tgtName}</strong>（自动按外键父→子顺序执行）
            </div>
            <div style={{ fontSize: 12.5, color: meta.danger ? '#fda4af' : 'var(--text-secondary)' }}>{meta.desc}</div>
          </div>
        ),
        confirmText: meta.danger ? '确认强制覆盖整库' : '确认双向安全修复整库',
        tone: meta.danger ? 'danger' : 'primary',
      },
      action: async () => {
        setBusyAction(`正在按外键拓扑顺序执行整库「${meta.title}」...`)
        const key = repairRequestKey('')
        try {
          const res = await api.reconcileRepairDB(sourceId, targetId, repairMode, getRepairID(key))
          if (res.verified !== false) clearRepairSession(key)
          setWholeReport(res)
          setWholeReportSeq((n) => n + 1)
          const applied = res.total_applied_rows ?? res.total_repaired_rows
          const planned = res.total_planned_rows ?? res.total_repaired_rows
          const parts: string[] = [`实际应用 ${applied}/${planned} 行`]
          if (res.total_verified_rows !== undefined) parts.push(`复核一致 ${res.total_verified_rows} 行`)
          if ((res.total_skipped_rows ?? 0) > 0) parts.push(`跳过 ${res.total_skipped_rows} 行`)
          if ((res.total_concurrent_skipped ?? 0) > 0) parts.push(`并发变更跳过 ${res.total_concurrent_skipped} 行`)
          if ((res.total_tombstone_protected ?? 0) > 0) parts.push(`墓碑防复活 ${res.total_tombstone_protected} 行`)
          if ((res.total_dlq_rows ?? 0) > 0) parts.push(`死信 ${res.total_dlq_rows} 行`)
          if (res.verified === false || res.verify_status === 'VERIFY_FAILED') {
            notify(
              `整库修复已投递（${parts.join(' · ')}，耗时 ${res.duration_ms}ms），但复核失败（待复核）：${res.verify_error || '请重新巡检'}`,
              'warning',
            )
          } else {
            notify(
              `整库修复完成（${parts.join(' · ')}，耗时 ${res.duration_ms}ms），当前状态：${res.consistent ? '全库 100% 一致' : `仍有 ${res.drifted_tables} 张表存在差异`}`,
              res.consistent ? 'success' : 'warning',
            )
          }
          onRefresh()
        } catch (e: unknown) {
          if (e instanceof APIError && [400, 403, 404, 410].includes(e.status)) {
            clearRepairSession(key)
          }
          notify(`整库修复失败：${(e as Error).message}`, 'error')
        } finally {
          setBusyAction(null)
        }
      },
    })
  }

  const renderRepairModePicker = () => (
    <div style={{ marginTop: 14, paddingTop: 14, borderTop: '1px dashed var(--border)' }}>
      <div style={{ fontSize: 12.5, fontWeight: 600, color: 'var(--text-secondary)' }}>
        选择差异修复策略（默认采用「双向安全补齐」，绝不误删任意一方独有数据）：
      </div>
      <div className="repair-mode-grid">
        {REPAIR_MODES.map((m) => {
          const active = repairMode === m.key
          return (
            <button
              key={m.key}
              type="button"
              className={`repair-mode-card ${active ? (m.danger ? 'active-danger' : 'active') : ''}`}
              onClick={() => setRepairMode(m.key)}
            >
              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: 6, marginBottom: 4 }}>
                <strong style={{ fontSize: 12.8, color: m.danger && active ? '#fda4af' : 'var(--text-primary)' }}>{m.title}</strong>
                <span className={`badge ${m.badgeClass}`} style={{ fontSize: 10.5 }}>
                  {m.badge}
                </span>
              </div>
              <div style={{ fontSize: 11.8, color: 'var(--text-secondary)', lineHeight: 1.5 }}>{m.desc}</div>
            </button>
          )
        })}
      </div>
    </div>
  )

  const filteredWholeReports = useMemo(() => {
    const list = wholeReport?.reports || []
    const q = wholeSearch.trim().toLowerCase()
    return list.filter((r) => {
      if (wholeOnlyDrifted && r.consistent) return false
      if (!q) return true
      return r.table_name.toLowerCase().includes(q)
    })
  }, [wholeReport, wholeSearch, wholeOnlyDrifted])

  const safeWholePage = Math.min(
    wholePage,
    Math.max(1, Math.ceil(filteredWholeReports.length / wholePageSize)),
  )
  const pagedWholeReports = useMemo(
    () =>
      filteredWholeReports.slice(
        (safeWholePage - 1) * wholePageSize,
        safeWholePage * wholePageSize,
      ),
    [filteredWholeReports, safeWholePage, wholePageSize],
  )

  const renderAuditDetails = (rep: AuditReport, modeOverride?: ReconcileRepairMode) => (
    <AuditDetailsPanel
      key={`${rep.table_name}:${rep.detail_id || rep.checked_at}`}
      rep={rep}
      repairMode={modeOverride ?? repairMode}
      onInspect={setInspectJson}
    />
  )

  const runCompareEdge = async (edgeIdOverride?: string) => {
    if (!canWrite) {
      notify('当前账号为只读观察员（viewer），执行对账与查看行级差异需要 operator 或 admin 权限', 'warning')
      return
    }
    const targetEdgeId = edgeIdOverride || selectedEdgeId
    if (!targetEdgeId) {
      notify('请先选择要对账的同步边', 'warning')
      return
    }
    const switchedEdge = Boolean(edgeIdOverride && edgeIdOverride !== selectedEdgeId)
    if (switchedEdge) {
      setSelectedEdgeId(edgeIdOverride!)
      setEdgeTableFilter('')
      setEdgeReports([])
      setEdgeReportEdgeId('')
      setEdgeConsistent(null)
    }
    const reqSeq = ++edgeCompareSeqRef.current
    const tableFilterToUse = switchedEdge ? undefined : edgeTableFilter.trim() || undefined
    setBusyAction(`正在对同步边 ${targetEdgeId} 执行 16 分桶 Merkle v2 投影对账...`)
    try {
      const res = await api.graphCompareEdge(targetEdgeId, tableFilterToUse)
      if (reqSeq !== edgeCompareSeqRef.current) return
      const list = res.reports || []
      setEdgeReports(list)
      setEdgeReportEdgeId(targetEdgeId)
      setEdgeConsistent(res.consistent)
      notify(
        res.consistent
          ? `边级对账 100% 一致（共 ${list.length} 张表，已自动对齐脱敏、裁剪、过滤与多源汇聚主键）！`
          : `检测到该同步边存在数据漂移，可点击下方「一键修复」精准恢复`,
        res.consistent ? 'success' : 'warning',
      )
    } catch (e: unknown) {
      if (reqSeq !== edgeCompareSeqRef.current) return
      setEdgeReports([])
      setEdgeReportEdgeId('')
      setEdgeConsistent(null)
      notify(`边级对账失败：${(e as Error).message}`, 'error')
    } finally {
      if (reqSeq === edgeCompareSeqRef.current) {
        setBusyAction(null)
      }
    }
  }

  const selectedEdgeView = useMemo(
    () => graphEdges.find((ev) => ev.edge.id === selectedEdgeId) || null,
    [graphEdges, selectedEdgeId],
  )
  const edgeSupportsMerge = Boolean(selectedEdgeView?.edge?.bidirectional && !selectedEdgeView?.has_lossy_transform)
  const effectiveEdgeRepairMode: ReconcileRepairMode = edgeSupportsMerge ? edgeRepairMode : 'SOURCE_WINS'
  const edgeReportsRef = useRef(edgeReports)
  edgeReportsRef.current = edgeReports

  // Reset repair mode to safe MERGE_KEEP_SOURCE whenever the active edge changes so destructive SOURCE_WINS never leaks across edges.
  useEffect(() => {
    setEdgeRepairMode('MERGE_KEEP_SOURCE')
  }, [selectedEdgeId])

  const requestRepairEdgeTable = (tbl: string) => {
    if (!selectedEdgeId || !canWrite || edgeReportEdgeId !== selectedEdgeId) return
    const targetEdgeId = selectedEdgeId
    const meta = REPAIR_MODES.find((m) => m.key === effectiveEdgeRepairMode)!
    setConfirmState({
      options: {
        title: `确认按边投影修复表 ${tbl}`,
        message: (
          <div style={{ display: 'grid', gap: 8 }}>
            <div>
              同步边：<strong>{selectedEdgeView?.edge.name || targetEdgeId}</strong>
            </div>
            <div>
              修复模式：<strong>{meta.title}</strong>
            </div>
            <div style={{ fontSize: 12.5, color: meta.danger ? '#fda4af' : 'var(--text-secondary)' }}>{meta.desc}</div>
          </div>
        ),
        confirmText: meta.danger ? '确认覆盖修复' : '确认安全双向修复',
        tone: meta.danger ? 'danger' : 'primary',
      },
      action: async () => {
        const reqSeq = edgeCompareSeqRef.current
        setBusyAction(`正在修复同步边 ${targetEdgeId} 的表 ${tbl}...`)
        try {
          const res = await api.graphRepairEdge(targetEdgeId, tbl, effectiveEdgeRepairMode)
          if (!mountedRef.current || reqSeq !== edgeCompareSeqRef.current) return
          const nextReports = edgeReportsRef.current.map((r) => (r.table_name === tbl ? res.report : r))
          setEdgeReports(nextReports)
          setEdgeConsistent(nextReports.length > 0 ? nextReports.every((r) => r.consistent) : null)
          notify(
            res.report.consistent
              ? `表 ${tbl} 已修复并复核 100% 一致（应用 ${res.breakdown?.applied_count ?? 0} 行）`
              : `表 ${tbl} 修复后仍有差异`,
            res.report.consistent ? 'success' : 'warning',
          )
          onRefresh()
        } catch (e: unknown) {
          if (mountedRef.current) notify(`边级修复失败：${(e as Error).message}`, 'error')
        } finally {
          if (mountedRef.current) setBusyAction(null)
        }
      },
    })
  }

  const busy = !!busyAction

  return (
    <div>
      {initialLoading && <LoadingBanner text="正在加载集群拓扑、网络可达策略与已纳管业务表..." />}
      {busyAction && (
        <LoadingBanner
          text={busyAction}
          subtext="跨节点计算 16 分桶哈希摘要并校验字段差异，请稍候..."
        />
      )}

      {blockedReason && mode !== 'edge' && (
        <div className="banner banner-warning">
          <div style={{ display: 'flex', alignItems: 'flex-start', gap: 8 }}>
            <AlertTriangle size={17} style={{ flexShrink: 0, marginTop: 2 }} />
            <div style={{ fontSize: 12.5 }}>
              <strong>跨级防火墙单向隔离提示：</strong>
              当前控制面运行在 <code>{displayNodeName(nodeNameMap, localNodeId)}</code>，受企业非对称网络策略限制，无法主动拨号连接「
              <strong>{blockedReason.nodeName}</strong>」（{blockedReason.reason}）。
              <br />
              建议：① 在<strong>根节点控制台</strong>发起此对账（根节点支持「基准为准」「目标为准」及「双向安全补齐」全部方向）；② 在当前下级节点可直接与直连上级或下属子节点进行双向对账。
            </div>
          </div>
        </div>
      )}

      <div className="card">
        <div className="card-header">
          <div className="card-title">
            <ShieldCheck size={17} color="var(--success)" />
            <span>双向一致性巡检与安全修复</span>
            <HoverTip
              preferPlacement="bottom"
              maxWidth={400}
              content={
                <div className="tip-card">
                  <div className="tip-card-title">Merkle v2 双向对账与防误删保障</div>
                  <p className="tip-card-desc">
                    支持双向安全补齐（双方独有行互相回补、绝不误删），自由多子图模式下按同步边直接执行 Merkle v2 投影对账，自动兼容字段脱敏、表改名、列裁剪与多源 Fan-In 汇聚主键。
                  </p>
                </div>
              }
            >
              <span className="title-help-btn" aria-label="对账原理说明">
                <HelpCircle size={12} />
              </span>
            </HoverTip>
          </div>
          <div className="segmented">
            {(isGraphMode || graphEdges.length > 0) ? (
              <button
                type="button"
                className="segmented-btn active"
                onClick={() => setMode('edge')}
              >
                <ArrowLeftRight size={13} /> 按同步边对账 (GraphSync)
              </button>
            ) : (
              <>
                <button
                  type="button"
                  disabled={busy}
                  className={`segmented-btn ${mode === 'single' ? 'active' : ''}`}
                  onClick={() => setMode('single')}
                >
                  <Table2 size={13} /> 单表 16 分桶对账
                </button>
                <button
                  type="button"
                  disabled={busy}
                  className={`segmented-btn ${mode === 'whole' ? 'active' : ''}`}
                  onClick={() => setMode('whole')}
                >
                  <Globe size={13} /> 一键整库全表巡检
                </button>
              </>
            )}
          </div>
        </div>
        <div className={initialLoading ? 'card-body data-loading-dim' : 'card-body data-fade-in'}>
          {mode === 'edge' || isGraphMode ? (
            graphEdges.length === 0 ? (
              <div className="gs-empty-box">当前拓扑暂无已发布的同步边，请在拓扑画布创建并发布连线后再执行边级对账。</div>
            ) : (
            <div style={{ display: 'flex', flexDirection: 'column', gap: 14 }}>
              <div style={{ display: 'flex', gap: 12, flexWrap: 'wrap', alignItems: 'flex-end' }}>
                <div className="field" style={{ flex: '2 1 340px' }}>
                  <label>待校验同步边（自动适配脱敏 / 改名 / 过滤 / 联合主键）</label>
                  <ThemeSelect
                    value={selectedEdgeId}
                    disabled={busy}
                    options={graphEdges.map((ev) => ({
                      value: ev.edge.id,
                      label: `${ev.edge.name || ev.edge.id} (${ev.edge.source_node_id} ${ev.edge.bidirectional ? '⇄' : '→'} ${ev.edge.target_node_id})${
                        ev.has_lossy_transform ? ' [含脱敏/转换]' : ''
                      }`,
                    }))}
                    onValueChange={(v) => {
                      edgeCompareSeqRef.current += 1
                      setBusyAction(null)
                      setSelectedEdgeId(v)
                      setEdgeTableFilter('')
                      setEdgeReports([])
                      setEdgeReportEdgeId('')
                      setEdgeConsistent(null)
                    }}
                  />
                </div>
                <div className="field" style={{ flex: '1 1 200px' }}>
                  <label>指定源表（留空校验该边全部表）</label>
                  <input
                    className="input"
                    style={{ height: 36 }}
                    value={edgeTableFilter}
                    onChange={(e) => setEdgeTableFilter(e.target.value)}
                    placeholder="留空 = 该边全部激活表"
                  />
                </div>
                {canWrite && (
                  <button
                    type="button"
                    className="btn btn-primary"
                    style={{ height: 36 }}
                    disabled={busy || !selectedEdgeId}
                    onClick={() => void runCompareEdge()}
                  >
                    {busy ? <Spinner size={14} /> : <ShieldCheck size={14} />} 开始边级 Merkle v2 对账
                  </button>
                )}
              </div>

              {!canWrite && (
                <div className="banner banner-info" style={{ margin: 0 }}>
                  当前账号为只读观察员（viewer），仅支持查看同步边清单；发起 Merkle v2 对账、查看行级差异与执行修复需 operator 或 admin 权限。
                </div>
              )}

              {canWrite && edgeSupportsMerge && (
                <div style={{ display: 'flex', alignItems: 'center', gap: 10, flexWrap: 'wrap' }}>
                  <span style={{ fontSize: 12, color: 'var(--text-secondary)', fontWeight: 600 }}>双向无损边修复策略：</span>
                  <div style={{ minWidth: 290 }}>
                    <ThemeSelect
                      value={edgeRepairMode}
                      options={[
                        { value: 'MERGE_KEEP_SOURCE', label: '双向安全补齐（冲突以源端为准 · 零删除）' },
                        { value: 'MERGE_KEEP_TARGET', label: '双向安全补齐（冲突以目标为准 · 零删除）' },
                        { value: 'SOURCE_WINS', label: '强制单向覆盖（SOURCE_WINS · 会删多余行）' },
                      ]}
                      onValueChange={(v) => setEdgeRepairMode(v as ReconcileRepairMode)}
                    />
                  </div>
                </div>
              )}

              {edgeReports.length > 0 && edgeReportEdgeId === selectedEdgeId && (
                <div style={{ display: 'flex', flexDirection: 'column', gap: 14 }}>
                  <div className={`banner ${edgeConsistent ? 'banner-success' : 'banner-warning'}`} style={{ margin: 0 }}>
                    {edgeConsistent ? <CheckCircle2 size={16} color="var(--success)" style={{ flexShrink: 0 }} /> : <AlertTriangle size={16} color="var(--warning)" style={{ flexShrink: 0 }} />}
                    <span>
                      同步边 <code className="mono">{selectedEdgeId}</code> 共校验 {edgeReports.length} 张表：
                      <strong>{edgeConsistent ? '100% 完全一致（零误报）' : '存在数据漂移，请检查下方分桶明细'}</strong>
                    </span>
                  </div>
                  {edgeReports.map((rep) => (
                    <div key={rep.table_name} className="gs-section-card">
                      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 10, flexWrap: 'wrap', gap: 8 }}>
                        <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
                          <strong className="mono">{rep.table_name}</strong>
                          <span className="badge badge-slate">
                            源 {rep.source_row_count} 行 · 目标 {rep.target_row_count} 行
                          </span>
                          <span className={`badge ${rep.consistent ? 'badge-green' : 'badge-red'}`}>
                            {rep.consistent ? '100% 一致' : '存在漂移'}
                          </span>
                        </div>
                        {!rep.consistent && canWrite && (
                          <button
                            type="button"
                            className={`btn btn-sm ${effectiveEdgeRepairMode === 'SOURCE_WINS' ? 'btn-danger' : 'btn-primary'}`}
                            disabled={busy}
                            onClick={() => requestRepairEdgeTable(rep.table_name)}
                          >
                            <Wrench size={13} />{' '}
                            {effectiveEdgeRepairMode === 'SOURCE_WINS'
                              ? '按边投影覆盖修复 (SOURCE_WINS)'
                              : '双向安全补齐修复'}
                          </button>
                        )}
                      </div>
                      {renderAuditDetails(rep, effectiveEdgeRepairMode)}
                    </div>
                  ))}
                </div>
              )}
            </div>
            )
          ) : (
          <>
          {!initialLoading && context.nodeId && !nodes.some((n) => n.id === context.nodeId) && (
            <div className="page-tip">来源节点 {context.nodeId} 已不在拓扑中，请选择目标节点。</div>
          )}
          {!initialLoading && context.table && !syncedTables.some((t) => t.name === context.table) && (
            <div className="page-tip">来源业务表 {context.table} 当前未纳入对账范围，请选择同步表。</div>
          )}
          <div className="reconcile-pair-row">
            <div className="field" style={{ flex: '1 1 220px' }}>
              <label>基准节点（Source，可设为根节点或下级节点）</label>
              <ThemeSelect
                className="select"
                value={sourceId}
                disabled={busy}
                onChange={(e) => {
                  const next = e.target.value
                  treeCompareSeqRef.current += 1
                  setSourceId(next)
                  setReport(null)
                  setLastSingleRepair(null)
                  setWholeReport(null)
                  if (next === targetId) {
                    const alt = nodes.find((n) => n.id !== next)
                    if (alt) setTargetId(alt.id)
                  }
                }}
              >
                {nodes.map((n) => (
                  <option key={n.id} value={n.id}>
                    {levelLabel(n.level)} · {n.name}
                    {n.id === localNodeId ? ' (本机)' : !canLocalReach(n.id) ? ' (防火墙受限)' : ''}
                  </option>
                ))}
              </ThemeSelect>
            </div>

            <button
              type="button"
              className="swap-btn"
              title="一键互换基准节点与目标节点方向（支持以子级为准反向对账）"
              onClick={swapDirection}
              disabled={!sourceId || !targetId || busy}
            >
              <ArrowLeftRight size={14} /> 互换方向
            </button>

            <div className="field" style={{ flex: '1 1 220px' }}>
              <label>校验目标节点（Target）</label>
              <ThemeSelect
                className="select"
                value={targetId}
                disabled={busy}
                onChange={(e) => {
                  treeCompareSeqRef.current += 1
                  setTargetId(e.target.value)
                  setReport(null)
                  setLastSingleRepair(null)
                  setWholeReport(null)
                }}
              >
                <option value="" disabled>请选择目标节点</option>
                {nodes
                  .filter((n) => n.id !== sourceId)
                  .map((n) => (
                    <option key={n.id} value={n.id}>
                      {levelLabel(n.level)} · {n.name}
                      {n.id === localNodeId ? ' (本机)' : !canLocalReach(n.id) ? ' (防火墙受限)' : ''}
                    </option>
                  ))}
              </ThemeSelect>
            </div>

            {mode === 'single' && (
              <div className="field" style={{ flex: '1 1 210px' }}>
                <label>校验业务表（已纳管 {syncedTables.length} 张）</label>
                <ThemeSelect
                  className="select"
                  value={tableName}
                  disabled={busy}
                  onChange={(e) => {
                    treeCompareSeqRef.current += 1
                    setTableName(e.target.value)
                    setReport(null)
                    setLastSingleRepair(null)
                  }}
                >
                  <option value="" disabled>请选择同步表</option>
                  {syncedTables.map((t) => (
                    <option key={t.name} value={t.name}>
                      {t.name}
                      {t.is_wildcard_match ? '（整库通配）' : ''}
                    </option>
                  ))}
                </ThemeSelect>
              </div>
            )}

            <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap' }}>
              {canWrite ? (
              mode === 'single' ? (
                <>
                  <button className="btn btn-primary" disabled={busy || initialLoading} onClick={runCompareSingle}>
                    {busy ? <Spinner size={14} color="#fff" /> : <ShieldCheck size={14} />}
                    {busy ? '对账中...' : '运行分桶对账'}
                  </button>
                  {tableName &&
                    (readRepairSession(repairRequestKey(tableName)) ||
                      (report &&
                        !report.consistent &&
                        report.source_node_id === sourceId &&
                        report.target_node_id === targetId &&
                        report.table_name === tableName)) && (
                    <>
                      <button
                        className={`btn ${repairMode === 'SOURCE_WINS' ? 'btn-danger' : 'btn-success'}`}
                        disabled={busy}
                        onClick={requestRepairSingle}
                      >
                        {busy ? <Spinner size={14} color="#fff" /> : <Wrench size={14} />}
                        {readRepairSession(repairRequestKey(tableName)) ? '继续上次修复' : repairMode === 'SOURCE_WINS' ? '强制覆盖修复' : '一键安全修复'}
                      </button>
                      {readRepairSession(repairRequestKey(tableName)) && (
                        <button
                          type="button"
                          className="btn btn-sm"
                          disabled={busy}
                          onClick={() => {
                            clearRepairSession(repairRequestKey(tableName))
                            notify('已清除上次未完成的修复批次标记，下次修复将生成新批次', 'info')
                          }}
                        >
                          放弃上次批次
                        </button>
                      )}
                    </>
                  )}
                </>
              ) : (
                <>
                  <button className="btn btn-primary" disabled={busy || initialLoading} onClick={runCompareWholeDB}>
                    {busy ? <Spinner size={14} color="#fff" /> : <Globe size={14} />}
                    {busy ? '整库巡检中...' : '一键巡检整库全部表'}
                  </button>
                  {(readRepairSession(repairRequestKey('')) ||
                      (wholeReport &&
                        !wholeReport.consistent &&
                        wholeReport.source_node_id === sourceId &&
                        wholeReport.target_node_id === targetId)) && (
                    <>
                      <button
                        className={`btn ${repairMode === 'SOURCE_WINS' ? 'btn-danger' : 'btn-success'}`}
                        disabled={busy}
                        onClick={requestRepairWholeDB}
                      >
                        {busy ? <Spinner size={14} color="#fff" /> : <Wrench size={14} />}
                        {readRepairSession(repairRequestKey('')) ? '继续上次整库修复' : repairMode === 'SOURCE_WINS' ? '强制覆盖整库' : '一键安全修复整库'}
                      </button>
                      {readRepairSession(repairRequestKey('')) && (
                        <button
                          type="button"
                          className="btn btn-sm"
                          disabled={busy}
                          onClick={() => {
                            clearRepairSession(repairRequestKey(''))
                            notify('已清除上次未完成的整库修复批次标记', 'info')
                          }}
                        >
                          放弃上次批次
                        </button>
                      )}
                    </>
                  )}
                </>
              )
              ) : (
                <span className="badge badge-slate">只读观察员无权发起对账或修复</span>
              )}
            </div>
          </div>

          {canWrite && renderRepairModePicker()}
          </>
          )}
        </div>
      </div>

      {/* GraphSync Quick-Audit Edge Roster (fills idle space with 1-click actionable edge overview) */}
      {(mode === 'edge' || isGraphMode) && graphEdges.length > 0 && (
        <div className="card">
          <div className="card-header">
            <div className="card-title">
              <ArrowLeftRight size={17} color="var(--cyan)" />
              <span>全图同步边快捷对账清单 ({graphEdges.length} 条同步边)</span>
            </div>
            <span style={{ fontSize: 12, color: 'var(--text-muted)' }}>
              点击任意同步边右侧「立即对账」直接执行 16 分桶 Merkle v2 投影校验
            </span>
          </div>
          <div className="card-body">
            <div className="reconcile-edge-grid">
              {graphEdges.map((ev) => {
                const isSelected = ev.edge.id === selectedEdgeId
                const rulesList = ev.effective_rules || []
                return (
                  <div
                    key={ev.edge.id}
                    className={`reconcile-edge-card ${isSelected ? 'is-selected' : ''}`}
                  >
                    <div>
                      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: 8, marginBottom: 6 }}>
                        <strong style={{ fontSize: 13.5, color: 'var(--text-primary)' }}>
                          {ev.edge.name || ev.edge.id}
                        </strong>
                        <span className={`badge ${ev.edge.enabled ? 'badge-green' : 'badge-slate'}`}>
                          {ev.edge.enabled ? '运行中' : '已暂停'}
                        </span>
                      </div>
                      <div className="mono" style={{ fontSize: 11.5, color: 'var(--text-secondary)', marginBottom: 8 }}>
                        {displayNodeName(nodeNameMap, ev.edge.source_node_id)}{' '}
                        {ev.edge.bidirectional ? '⇄' : '→'}{' '}
                        {displayNodeName(nodeNameMap, ev.edge.target_node_id)}
                      </div>
                      <div style={{ display: 'flex', flexWrap: 'wrap', gap: 5 }}>
                        {rulesList.map((tr, i) => (
                          <span key={`${tr.id || tr.source_table}-${i}`} className="badge badge-blue mono" style={{ fontSize: 10.5 }}>
                            {tr.source_table}
                            {tr.target_table && tr.target_table !== tr.source_table ? ` → ${tr.target_table}` : ''}
                          </span>
                        ))}
                        {ev.has_lossy_transform && (
                          <span className="badge badge-amber" style={{ fontSize: 10.5 }}>
                            含脱敏/投影
                          </span>
                        )}
                      </div>
                    </div>
                    <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: 8, paddingTop: 8, borderTop: '1px solid rgba(186, 218, 255, 0.1)' }}>
                      <span style={{ fontSize: 11.5, color: 'var(--text-muted)' }}>
                        {ev.edge.bidirectional && !ev.has_lossy_transform ? '支持双向安全补齐' : '支持边投影覆盖修复'}
                      </span>
                      {canWrite && (
                        <button
                          type="button"
                          className={`btn btn-sm ${isSelected ? 'btn-primary' : ''}`}
                          disabled={busy}
                          onClick={() => void runCompareEdge(ev.edge.id)}
                        >
                          <ShieldCheck size={12} /> 立即对账
                        </button>
                      )}
                    </div>
                  </div>
                )
              })}
            </div>
          </div>
        </div>
      )}

      {/* Single Table Report */}
      {mode === 'single' && report && (
        <div key={`single-report-${reportSeq}`} className="card data-fade-in">
          <div className="card-header">
            <div className="card-title">
              {report.consistent ? (
                <CheckCircle2 size={18} color="var(--success)" />
              ) : (
                <Wrench size={18} color="var(--danger)" />
              )}
              <span>
                对账报告：基准【{displayNodeName(nodeNameMap, report.source_node_id)}】 ⇄ 目标【
                {displayNodeName(nodeNameMap, report.target_node_id)}】 · 表 {report.table_name}
              </span>
            </div>
            <div style={{ display: 'flex', alignItems: 'center', gap: 6 }}>
              {report.hash_version && (
                <span className="badge badge-blue" title="Merkle 行哈希协议版本（v2 保留文本精度与 NULL 隔离）">
                  Merkle v{report.hash_version}
                </span>
              )}
              <span className={`badge ${report.consistent ? 'badge-green' : 'badge-red'}`}>
                {report.consistent ? '100% 完全一致' : '检测到数据差异'}
              </span>
            </div>
          </div>
          <div className="card-body">
            {lastSingleRepair && lastSingleRepair.report.table_name === report.table_name && (
              <div
                className={`banner ${
                  lastSingleRepair.verified === false || lastSingleRepair.verify_status === 'VERIFY_FAILED'
                    ? 'banner-warning'
                    : (lastSingleRepair.dlq_count ?? 0) > 0
                      ? 'banner-danger'
                      : 'banner-info'
                }`}
                style={{ fontSize: 12.5, marginBottom: 14 }}
              >
                <div style={{ display: 'flex', gap: 10, flexWrap: 'wrap', alignItems: 'center' }}>
                  <strong>最近修复结果</strong>
                  {lastSingleRepair.repair_id && <code className="mono">{lastSingleRepair.repair_id.slice(0, 8)}</code>}
                  <span>
                    计划 <strong>{lastSingleRepair.planned_count ?? lastSingleRepair.repaired_count}</strong> · 实际应用{' '}
                    <strong>{lastSingleRepair.applied_count ?? lastSingleRepair.repaired_count}</strong>
                    {(lastSingleRepair.skipped_count ?? 0) > 0 && ` · 跳过/保留本地 ${lastSingleRepair.skipped_count}`}
                    {(lastSingleRepair.concurrent_skipped_count ?? 0) > 0 &&
                      ` · 并发变更跳过 ${lastSingleRepair.concurrent_skipped_count}`}
                    {(lastSingleRepair.tombstone_protected_count ?? 0) > 0 &&
                      ` · 墓碑防复活 ${lastSingleRepair.tombstone_protected_count}`}
                    {(lastSingleRepair.dlq_count ?? 0) > 0 && ` · 死信 ${lastSingleRepair.dlq_count}`}
                  </span>
                  <span
                    className={`badge ${
                      lastSingleRepair.verified === false || lastSingleRepair.verify_status === 'VERIFY_FAILED'
                        ? 'badge-amber'
                        : report.consistent
                          ? 'badge-green'
                          : 'badge-red'
                    }`}
                  >
                    {lastSingleRepair.verified === false || lastSingleRepair.verify_status === 'VERIFY_FAILED'
                      ? '已投递 · 待复核'
                      : report.consistent
                        ? '已复核一致'
                        : '复核仍有差异'}
                  </span>
                  {lastSingleRepair.verified_count !== undefined && <span>复核一致 {lastSingleRepair.verified_count} 行</span>}
                  {lastSingleRepair.verify_error && (
                    <span style={{ color: 'var(--warning)' }}>复核异常：{lastSingleRepair.verify_error}</span>
                  )}
                </div>
              </div>
            )}
            <div className="kpi-grid">
              <div className="kpi-card">
                <div className="kpi-label">基准作用域行数</div>
                <div className="kpi-value">{report.source_row_count}</div>
              </div>
              <div className="kpi-card">
                <div className="kpi-label">目标作用域行数</div>
                <div className="kpi-value">{report.target_row_count}</div>
              </div>
              <div className="kpi-card">
                <div className="kpi-label">校验一致行数</div>
                <div className="kpi-value" style={{ color: 'var(--success)' }}>
                  {report.matched_count}
                </div>
              </div>
              <div className="kpi-card">
                <div className="kpi-label">目标缺失 / 目标独有 / 值偏差</div>
                <div className="kpi-value" style={{ color: report.consistent ? 'var(--success)' : 'var(--danger)' }}>
                  {differenceCounts(report).missing} / {differenceCounts(report).extra} / {differenceCounts(report).mismatch}
                </div>
              </div>
            </div>
            {renderAuditDetails(report)}
          </div>
        </div>
      )}

      {/* Whole-DB Report */}
      {mode === 'whole' && wholeReport && (
        <div key={`whole-report-${wholeReportSeq}`} className="card data-fade-in">
          <div className="card-header">
            <div className="card-title">
              {wholeReport.consistent ? (
                <CheckCircle2 size={18} color="var(--success)" />
              ) : (
                <Wrench size={18} color="var(--danger)" />
              )}
              <span>
                整库巡检报告：基准【{displayNodeName(nodeNameMap, wholeReport.source_node_id)}】 ⇄ 目标【
                {displayNodeName(nodeNameMap, wholeReport.target_node_id)}】（耗时 {wholeReport.duration_ms}ms）
              </span>
            </div>
            <span
              className={`badge ${
                wholeReport.verified === false || wholeReport.verify_status === 'VERIFY_FAILED'
                  ? 'badge-amber'
                  : wholeReport.consistent
                    ? 'badge-green'
                    : 'badge-red'
              }`}
            >
              {wholeReport.verified === false || wholeReport.verify_status === 'VERIFY_FAILED'
                ? '已投递 · 待复核'
                : wholeReport.consistent
                  ? '全库 100% 一致'
                  : `${wholeReport.drifted_tables} 张表存在差异`}
            </span>
          </div>
          <div className="card-body">
            {(wholeReport.repair_id || wholeReport.verify_status === 'VERIFY_FAILED') && (
              <div
                className={`banner ${
                  wholeReport.verified === false || wholeReport.verify_status === 'VERIFY_FAILED'
                    ? 'banner-warning'
                    : (wholeReport.total_dlq_rows ?? 0) > 0
                      ? 'banner-danger'
                      : 'banner-info'
                }`}
                style={{ fontSize: 12.5, marginBottom: 14 }}
              >
                <div style={{ display: 'flex', gap: 10, flexWrap: 'wrap', alignItems: 'center' }}>
                  <strong>整库修复执行摘要</strong>
                  {wholeReport.repair_id && <code className="mono">{wholeReport.repair_id.slice(0, 8)}</code>}
                  <span>
                    计划 <strong>{wholeReport.total_planned_rows ?? wholeReport.total_repaired_rows}</strong> · 实际应用{' '}
                    <strong>{wholeReport.total_applied_rows ?? wholeReport.total_repaired_rows}</strong>
                    {(wholeReport.total_skipped_rows ?? 0) > 0 && ` · 跳过/保留本地 ${wholeReport.total_skipped_rows}`}
                    {(wholeReport.total_concurrent_skipped ?? 0) > 0 &&
                      ` · 并发变更跳过 ${wholeReport.total_concurrent_skipped}`}
                    {(wholeReport.total_tombstone_protected ?? 0) > 0 &&
                      ` · 墓碑防复活 ${wholeReport.total_tombstone_protected}`}
                    {(wholeReport.total_dlq_rows ?? 0) > 0 && ` · 死信 ${wholeReport.total_dlq_rows}`}
                  </span>
                  {wholeReport.verify_error && (
                    <span style={{ color: 'var(--warning)' }}>复核异常：{wholeReport.verify_error}</span>
                  )}
                </div>
              </div>
            )}
            <div className="kpi-grid">
              <div className="kpi-card">
                <div className="kpi-label">巡检总表数</div>
                <div className="kpi-value">{wholeReport.total_tables}</div>
              </div>
              <div className="kpi-card">
                <div className="kpi-label">存在差异表数</div>
                <div className="kpi-value" style={{ color: wholeReport.drifted_tables > 0 ? 'var(--danger)' : 'var(--success)' }}>
                  {wholeReport.drifted_tables}
                </div>
              </div>
              <div className="kpi-card">
                <div className="kpi-label">全库一致总行数</div>
                <div className="kpi-value" style={{ color: 'var(--success)' }}>
                  {wholeReport.total_matched_rows}
                </div>
              </div>
              <div className="kpi-card">
                <div className="kpi-label">补齐目标 / 回补基准 / 清理</div>
                <div className="kpi-value" style={{ fontSize: 20 }}>
                  {wholeReport.total_to_target_rows ?? 0} / {wholeReport.total_to_source_rows ?? 0} /{' '}
                  {wholeReport.total_deleted_rows ?? 0}
                </div>
              </div>
            </div>

            <div className="toolbar-row" style={{ marginTop: 4 }}>
              <div className="search-box">
                <Search size={14} />
                <input
                  placeholder="搜索巡检表名..."
                  value={wholeSearch}
                  onChange={(e) => {
                    setWholeSearch(e.target.value)
                    setWholePage(1)
                  }}
                />
              </div>
              <label style={{ display: 'inline-flex', alignItems: 'center', gap: 6, fontSize: 12.5, color: 'var(--text-secondary)' }}>
                <input
                  type="checkbox"
                  checked={wholeOnlyDrifted}
                  onChange={(e) => {
                    setWholeOnlyDrifted(e.target.checked)
                    setWholePage(1)
                  }}
                />
                仅看差异表（{wholeReport.drifted_tables} 张）
              </label>
            </div>

            <div className="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th style={{ width: 32 }}></th>
                    <th>业务表</th>
                    <th>一致性结论</th>
                    <th>基准 / 目标 / 一致行</th>
                    <th>缺失 / 独有 / 值偏差</th>
                  </tr>
                </thead>
                <tbody key={`whole-rows-${wholeReportSeq}-p${safeWholePage}`} className="data-fade-in-flat">
                  {pagedWholeReports.length === 0 ? (
                    <tr>
                      <td colSpan={5} style={{ textAlign: 'center', color: 'var(--text-muted)', padding: 20 }}>
                        当前筛选条件下无匹配业务表
                      </td>
                    </tr>
                  ) : (
                    pagedWholeReports.map((rep) => {
                      const isOpen = expandedTable === rep.table_name
                      return (
                        <React.Fragment key={rep.table_name}>
                          <tr
                            style={{ cursor: 'pointer', background: isOpen ? 'rgba(115, 231, 255, 0.08)' : undefined }}
                            onClick={() => setExpandedTable(isOpen ? null : rep.table_name)}
                          >
                            <td>
                              <button
                                type="button"
                                className="btn btn-sm"
                                style={{ padding: '2px 6px', minWidth: 26 }}
                                aria-expanded={isOpen}
                                aria-label={isOpen ? `收起表 ${rep.table_name} 差异详情` : `展开表 ${rep.table_name} 差异详情`}
                                onClick={(e) => {
                                  e.stopPropagation()
                                  setExpandedTable(isOpen ? null : rep.table_name)
                                }}
                              >
                                {isOpen ? <ChevronDown size={14} /> : <ChevronRight size={14} />}
                              </button>
                            </td>
                            <td className="mono" style={{ fontWeight: 600 }}>
                              {rep.table_name}
                            </td>
                            <td>
                              <span className={`badge ${rep.consistent ? 'badge-green' : 'badge-red'}`}>
                                {rep.consistent ? '100% 一致' : '存在差异'}
                              </span>
                            </td>
                            <td>
                              {rep.source_row_count} / {rep.target_row_count} /{' '}
                              <strong style={{ color: 'var(--success)' }}>{rep.matched_count}</strong>
                            </td>
                            <td
                              style={{
                                color: rep.consistent ? 'var(--text-muted)' : 'var(--danger)',
                                fontWeight: rep.consistent ? 400 : 600,
                              }}
                            >
                              {differenceCounts(rep).missing} / {differenceCounts(rep).extra} / {differenceCounts(rep).mismatch}
                            </td>
                          </tr>
                          {isOpen && (
                            <tr>
                              <td colSpan={5} style={{ background: 'rgba(6, 15, 32, 0.65)', padding: 14 }}>
                                {renderAuditDetails(rep)}
                              </td>
                            </tr>
                          )}
                        </React.Fragment>
                      )
                    })
                  )}
                </tbody>
              </table>
            </div>
            <Pagination
              page={safeWholePage}
              pageSize={wholePageSize}
              total={filteredWholeReports.length}
              pageSizeOptions={[10, 20, 50, 100]}
              unitLabel="张表"
              onPageChange={setWholePage}
              onPageSizeChange={(sz) => {
                setWholePageSize(sz)
                setWholePage(1)
              }}
            />
          </div>
        </div>
      )}

      <JsonViewerModal
        open={!!inspectJson}
        onClose={() => setInspectJson(null)}
        title={inspectJson?.title || ''}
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
