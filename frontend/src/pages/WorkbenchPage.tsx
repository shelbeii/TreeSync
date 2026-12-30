import React, { useEffect, useMemo, useRef, useState } from 'react'
import { Navigate, NavigationContext } from '../utils/navigation'
import {
  ArrowRightLeft,
  ChevronDown,
  ChevronLeft,
  ChevronRight,
  ChevronUp,
  Code2,
  Columns,
  Database,
  Edit3,
  GitMerge,
  HelpCircle,
  LayoutGrid,
  LayoutList,
  Play,
  Plus,
  RefreshCw,
  Search,
  ShieldAlert,
  Trash2,
  X,
  Zap,
} from 'lucide-react'
import { api, SyncRule, TableMeta, TopologyNode, WorkbenchData, WorkbenchQueryOptions } from '../api/client'
import { CardSkeleton, LoadingBanner, Spinner } from '../components/Loading'
import { HoverTip } from '../components/HoverTip'
import { ConfirmDialog, ConfirmOptions, Drawer, JsonViewerModal, Modal } from '../components/Modal'
import { ThemeSelect } from '../components/ThemeSelect'
import {
  buildNodeNameMap,
  displayNodeName,
  filterOpLabel,
  findEffectiveRule,
  globMatch,
  GRAPH_NODE_ROLE_LABELS,
  levelBadgeClass,
  levelLabel,
  nodeStatusBadgeClass,
  nodeStatusLabel,
  resolveNodeStatus,
  scopeLabel,
  ToastType,
} from '../utils/labels'

interface Props {
  context?: NavigationContext
  mode?: 'tree' | 'graph'
  canWrite?: boolean
  demoEndpoints?: boolean
  onRefresh: () => void
  notify: (msg: string, type?: ToastType) => void
  onNavigate: Navigate
}

type SearchMode = 'keyword' | 'pk'
type LayoutMode = 'single' | 'double'

const PAGE_SIZE_OPTIONS = [20, 50, 100, 200] as const
const WB_LAYOUT_STORAGE_KEY = 'treesync_wb_layout_mode'

function readInitialLayoutMode(): LayoutMode {
  try {
    const saved = window.localStorage.getItem(WB_LAYOUT_STORAGE_KEY)
    if (saved === 'single' || saved === 'double') return saved
  } catch {
    // ignore storage errors in restricted environments
  }
  return 'single'
}

export const WorkbenchPage: React.FC<Props> = React.memo(({ context, mode, canWrite = true, demoEndpoints, onRefresh, notify, onNavigate }) => {
  const isGraphMode = mode === 'graph'
  const [tables, setTables] = useState<TableMeta[]>([])
  const [rules, setRules] = useState<SyncRule[]>([])
  const [graphSyncedPatterns, setGraphSyncedPatterns] = useState<string[]>([])
  const [nodes, setNodes] = useState<TopologyNode[]>([])
  const [selectedTable, setSelectedTable] = useState(context?.table || '')
  const tableRef = useRef(context?.table || '')
  const contextNodeAppliedRef = useRef<string | undefined>(undefined)
  const queryGeneration = useRef(0)
  const nodeRequests = useRef(new Map<string, number>())
  useEffect(() => () => {
    queryGeneration.current += 1
  }, [])
  const [nodeData, setNodeData] = useState<Record<string, WorkbenchData>>({})
  const [nodeErrors, setNodeErrors] = useState<Record<string, string>>({})
  const [nodeLoading, setNodeLoading] = useState<Record<string, boolean>>({})
  const [cursorStackByNode, setCursorStackByNode] = useState<Record<string, string[]>>({})
  const [pageSize, setPageSize] = useState<number>(50)
  const [searchMode, setSearchMode] = useState<SearchMode>('keyword')
  const [searchInput, setSearchInput] = useState('')
  const [appliedSearch, setAppliedSearch] = useState<{ mode: SearchMode; value: string }>({
    mode: 'keyword',
    value: '',
  })
  const [selectedNodeIds, setSelectedNodeIds] = useState<string[] | null>(null)
  const [tableNodeIndex, setTableNodeIndex] = useState<Record<string, string[]>>({})
  const tableNodeIndexRef = useRef<Record<string, string[]>>({})
  tableNodeIndexRef.current = tableNodeIndex
  const [autoScopeNodes, setAutoScopeNodes] = useState(true)
  const [collapsedNodes, setCollapsedNodes] = useState<Record<string, boolean>>({})
  const [showAllCols, setShowAllCols] = useState(false)
  const [layoutMode, setLayoutMode] = useState<LayoutMode>(readInitialLayoutMode)
  const [loading, setLoading] = useState(true)
  const [gridSeq, setGridSeq] = useState(0)
  const [nodeSeqMap, setNodeSeqMap] = useState<Record<string, number>>({})
  const [busy, setBusy] = useState(false)
  const [busyRowKeys, setBusyRowKeys] = useState<Record<string, boolean>>({})

  // Write/Edit Slide-over Drawer state
  const [drawerOpen, setDrawerOpen] = useState(false)
  const [drawerTitle, setDrawerTitle] = useState('新增 / 写入业务数据')
  const [editPKColumns, setEditPKColumns] = useState<string[]>([])
  const [writeNodeId, setWriteNodeId] = useState('')
  const [formValues, setFormValues] = useState<Record<string, string>>({})
  const [nullCols, setNullCols] = useState<Record<string, boolean>>({})
  const [sourceRowTypes, setSourceRowTypes] = useState<Record<string, string>>({})

  // Inspect JSON Modal, Ownership Transfer Modal & Confirm Dialog
  const [inspectRow, setInspectRow] = useState<{ title: string; subtitle: string; data: unknown } | null>(null)
  const [transferTarget, setTransferTarget] = useState<{
    table: string
    sourceNodeId: string
    pkVal: string
    currentOwner: string
    targetOwner: string
  } | null>(null)
  const [confirmState, setConfirmState] = useState<{
    options: ConfirmOptions
    action: () => Promise<void>
  } | null>(null)

  const selectTable = (table: string, bumpGeneration = true) => {
    if (tableRef.current === table) return
    tableRef.current = table
    if (bumpGeneration) queryGeneration.current++
    setSelectedTable(table)
    setNodeData({})
    setNodeErrors({})
    setNodeLoading({})
    setDrawerOpen(false)
    setTransferTarget(null)
    setConfirmState(null)
  }

  const nodeNameMap = useMemo(() => buildNodeNameMap(nodes), [nodes])

  const isDemoCluster = useMemo(
    () =>
      demoEndpoints !== false &&
      !isGraphMode &&
      nodes.some((n) => n.id === 'station-e1') &&
      tables.some((t) => t.name === 'biz_work_orders'),
    [demoEndpoints, isGraphMode, nodes, tables],
  )

  const isGraphSyncedTable = (tableName: string): boolean => {
    if (!isGraphMode || !tableName) return false
    return graphSyncedPatterns.some((pat) => globMatch(pat, tableName))
  }

  const groupedTables = useMemo(() => {
    const enabled: TableMeta[] = []
    const disabled: TableMeta[] = []
    const localOnly: TableMeta[] = []
    for (const t of tables) {
      if (isGraphMode) {
        if (graphSyncedPatterns.some((pat) => globMatch(pat, t.name))) enabled.push(t)
        else localOnly.push(t)
        continue
      }
      const eff = findEffectiveRule(rules, t.name)
      const disabledExact = rules.find((r) => !r.enabled && r.table_name === t.name)
      if (eff) enabled.push(t)
      else if (disabledExact) disabled.push(t)
      else localOnly.push(t)
    }
    return { enabled, disabled, localOnly }
  }, [tables, rules, isGraphMode, graphSyncedPatterns])

  const buildQueryOpts = (
    afterPK: string,
    limit: number,
    filter: { mode: SearchMode; value: string },
  ): WorkbenchQueryOptions => {
    const opts: WorkbenchQueryOptions = { limit, max_cell_len: 512 }
    if (afterPK) opts.after_pk = afterPK
    const trimmed = filter.value.trim()
    if (trimmed) {
      if (filter.mode === 'pk') opts.pk = trimmed
      else opts.q = trimmed
    }
    return opts
  }

  const fetchSingleNode = async (
    nodeId: string,
    table: string,
    afterPK: string,
    limit = pageSize,
    filter = appliedSearch,
  ): Promise<boolean> => {
    if (!table || table !== tableRef.current) return false
    const generation = queryGeneration.current
    const request = (nodeRequests.current.get(nodeId) ?? 0) + 1
    nodeRequests.current.set(nodeId, request)
    const isCurrent = () => generation === queryGeneration.current && nodeRequests.current.get(nodeId) === request
    setNodeLoading((prev) => ({ ...prev, [nodeId]: true }))
    try {
      const d = await api.workbenchQuery(nodeId, table, buildQueryOpts(afterPK, limit, filter))
      if (!isCurrent()) return false
      if (d.table !== table || d.node_id !== nodeId) throw new Error('查询结果与选定的服务器或表不一致')
      setNodeData((prev) => ({ ...prev, [nodeId]: d }))
      setNodeSeqMap((prev) => ({ ...prev, [nodeId]: (prev[nodeId] ?? 0) + 1 }))
      setNodeErrors((prev) => {
        if (!prev[nodeId]) return prev
        const next = { ...prev }
        delete next[nodeId]
        return next
      })
      return true
    } catch (err: unknown) {
      if (isCurrent()) setNodeErrors((prev) => ({ ...prev, [nodeId]: (err as Error).message || '查询失败' }))
      return false
    } finally {
      if (isCurrent()) setNodeLoading((prev) => ({ ...prev, [nodeId]: false }))
    }
  }

  const catalogLoadedRef = useRef(false)
  const skipNextTableEffectRef = useRef(false)
  const nodesRef = useRef<TopologyNode[]>([])
  const tablesRef = useRef<TableMeta[]>([])
  const rulesRef = useRef<SyncRule[]>([])

  const loadAll = async (
    tbl = selectedTable,
    opts?: {
      limit?: number
      filter?: { mode: SearchMode; value: string }
      resetCursors?: boolean
      targetIds?: string[] | null
      refreshCatalog?: boolean
    },
  ) => {
    if (tbl !== tableRef.current) return
    const generation = ++queryGeneration.current
    const isCurrent = () => generation === queryGeneration.current
    const effectiveLimit = opts?.limit ?? pageSize
    const effectiveFilter = opts?.filter ?? appliedSearch
    const shouldReset = opts?.resetCursors ?? true
    const shouldFetchCatalog = opts?.refreshCatalog ?? !catalogLoadedRef.current

    setLoading(true)
    setNodeLoading({})
    try {
      let ruleList = rulesRef.current
      let nodeList = nodesRef.current
      let sortedTables = tablesRef.current
      let graphActive = isGraphMode
      let syncedPats = graphSyncedPatterns
      let syncedPatsByNode = new Map<string, Set<string>>()
      let nextTableNodeIndex = tableNodeIndexRef.current
      let onlineIds = nodeList.filter((n) => resolveNodeStatus(n) === 'online').map((n) => n.id)

      if (shouldFetchCatalog) {
        const [tRes, nRes, rRes, gOv] = await Promise.all([
          api.listTables(),
          api.listNodes(),
          api.listRules(),
          api.graphOverview().catch(() => null),
        ])
        if (!isCurrent()) return
        ruleList = rRes.rules || []
        rulesRef.current = ruleList
        setRules(ruleList)
        nodeList = nRes.nodes || []
        nodesRef.current = nodeList
        setNodes(nodeList)

        graphActive = isGraphMode || gOv?.mode === 'graph'
        const syncedPatSet = new Set<string>()
        syncedPatsByNode = new Map<string, Set<string>>()
        const addNodePat = (nid: string, pat?: string) => {
          if (!nid || !pat) return
          let s = syncedPatsByNode.get(nid)
          if (!s) {
            s = new Set<string>()
            syncedPatsByNode.set(nid, s)
          }
          s.add(pat)
        }
        if (graphActive && gOv?.edges) {
          for (const ev of gOv.edges) {
            if (!ev.edge?.enabled) continue
            for (const er of ev.effective_rules || []) {
              if (!er.enabled) continue
              if (er.source_table) {
                syncedPatSet.add(er.source_table)
                addNodePat(ev.edge.source_node_id, er.source_table)
                if (ev.edge.bidirectional) addNodePat(ev.edge.target_node_id, er.source_table)
              }
              const tgtTbl = er.target_table || er.source_table
              if (tgtTbl) {
                syncedPatSet.add(tgtTbl)
                addNodePat(ev.edge.target_node_id, tgtTbl)
                if (ev.edge.bidirectional) addNodePat(ev.edge.source_node_id, tgtTbl)
              }
            }
          }
        }
        syncedPats = Array.from(syncedPatSet)
        setGraphSyncedPatterns(syncedPats)

        // Fetch per-node table catalog for all online nodes in Graph mode so we know
        // exactly which nodes actually host each table (avoiding bogus 403/502 error cards).
        onlineIds = nodeList.filter((n) => resolveNodeStatus(n) === 'online').map((n) => n.id)
        const nodeActualTables = new Map<string, Set<string>>()
        const mergedTableMap = new Map<string, TableMeta>()
        for (const t of tRes.tables || []) mergedTableMap.set(t.name, t)
        if (graphActive && onlineIds.length > 0) {
          const perNodeTables: { node_id: string; tables: { name: string; columns: string[]; primary_keys?: string[]; has_auto_inc_pk?: boolean }[] }[] = []
          const batchSize = 8
          for (let i = 0; i < onlineIds.length; i += batchSize) {
            const chunk = onlineIds.slice(i, i + batchSize)
            const chunkRes = await Promise.all(
              chunk.map((nid) => api.graphNodeTables(nid).catch(() => ({ node_id: nid, tables: [] }))),
            )
            if (!isCurrent()) return
            perNodeTables.push(...chunkRes)
          }
          for (const res of perNodeTables) {
            const set = new Set<string>()
            for (const gt of res.tables || []) {
              set.add(gt.name)
              if (!mergedTableMap.has(gt.name)) {
                mergedTableMap.set(gt.name, {
                  name: gt.name,
                  columns: gt.columns || [],
                  primary_keys: gt.primary_keys || [],
                  has_auto_inc_pk: gt.has_auto_inc_pk,
                })
              }
            }
            nodeActualTables.set(res.node_id, set)
          }
        }

        // Build table -> relevant online nodes index for smart Graph-mode node scoping
        nextTableNodeIndex = {}
        if (graphActive) {
          for (const t of mergedTableMap.values()) {
            const syncedAndPresent = onlineIds.filter((nid) => {
              const pats = Array.from(syncedPatsByNode.get(nid) || [])
              const matchesEdge = pats.some((p) => globMatch(p, t.name))
              const actual = nodeActualTables.get(nid)
              return matchesEdge && (!actual || actual.size === 0 || actual.has(t.name))
            })
            const presentOnly =
              syncedAndPresent.length > 0
                ? syncedAndPresent
                : onlineIds.filter((nid) => nodeActualTables.get(nid)?.has(t.name))
            nextTableNodeIndex[t.name] = presentOnly.length > 0 ? presentOnly : onlineIds
          }
          setTableNodeIndex(nextTableNodeIndex)
          tableNodeIndexRef.current = nextTableNodeIndex
        }

        sortedTables = Array.from(mergedTableMap.values()).sort((a, b) => {
          const aSynced = graphActive ? syncedPats.some((p) => globMatch(p, a.name)) : Boolean(findEffectiveRule(ruleList, a.name))
          const bSynced = graphActive ? syncedPats.some((p) => globMatch(p, b.name)) : Boolean(findEffectiveRule(ruleList, b.name))
          const aScore = aSynced ? 0 : 1
          const bScore = bSynced ? 0 : 1
          if (aScore !== bScore) return aScore - bScore
          if (graphActive) {
            const aCnt = nextTableNodeIndex[a.name]?.length || 0
            const bCnt = nextTableNodeIndex[b.name]?.length || 0
            if (aCnt !== bCnt) return bCnt - aCnt
          }
          return a.name.localeCompare(b.name)
        })
        tablesRef.current = sortedTables
        setTables(sortedTables)
        catalogLoadedRef.current = true
      }

      // Determine active table BEFORE deciding active node IDs so Graph mode auto-scopes cleanly!
      let activeTable = tbl
      const ctxNodeMatch =
        opts?.targetIds === undefined &&
        context?.nodeId &&
        contextNodeAppliedRef.current !== context.nodeId &&
        nodeList.some((n) => n.id === context.nodeId)
          ? context.nodeId
          : ''

      if (!activeTable || !sortedTables.some((t) => t.name === activeTable)) {
        const focusedNodePats =
          graphActive && ctxNodeMatch ? Array.from(syncedPatsByNode.get(ctxNodeMatch) || []) : []
        const syncedCandidates = sortedTables.filter((t) =>
          graphActive ? syncedPats.some((p) => globMatch(p, t.name)) : Boolean(findEffectiveRule(ruleList, t.name)),
        )
        // Prefer operational biz_* tables with broad multi-node coverage (e.g. biz_work_orders / biz_orders)
        const preferredBiz = syncedCandidates.find((t) => /^biz_(orders|work_orders)/i.test(t.name))
        activeTable =
          (focusedNodePats.length > 0
            ? sortedTables.find((t) => focusedNodePats.some((p) => globMatch(p, t.name)))?.name
            : undefined) ||
          preferredBiz?.name ||
          syncedCandidates[0]?.name ||
          sortedTables[0]?.name ||
          ''
        if (activeTable && activeTable !== tbl) {
          // Select auto-detected table WITHOUT bumping queryGeneration so this in-flight loadAll
          // remains current and populates node cards cleanly instead of deadlocking in loading state!
          skipNextTableEffectRef.current = true
          selectTable(activeTable, false)
        }
      }

      // Honor deep-link context.nodeId or smart Graph-mode relevant-node scoping
      let activeIds = opts?.targetIds !== undefined ? opts.targetIds : selectedNodeIds
      if (ctxNodeMatch) {
        contextNodeAppliedRef.current = ctxNodeMatch
        activeIds = [ctxNodeMatch]
        setAutoScopeNodes(false)
        setSelectedNodeIds(activeIds)
        setWriteNodeId(ctxNodeMatch)
      } else if (opts?.targetIds === undefined && graphActive && autoScopeNodes && activeTable) {
        const relevant = nextTableNodeIndex[activeTable]
        activeIds = relevant && relevant.length > 0 ? relevant : onlineIds.length > 0 ? onlineIds : nodeList.map((n) => n.id)
        setSelectedNodeIds(activeIds)
      } else if (activeIds === null) {
        activeIds = onlineIds.length > 0 ? onlineIds : nodeList.map((n) => n.id)
        setSelectedNodeIds(activeIds)
      } else {
        const validSet = new Set(nodeList.map((n) => n.id))
        activeIds = activeIds.filter((id) => validSet.has(id))
      }

      if ((!writeNodeId || !nodeList.some((n) => n.id === writeNodeId) || (activeIds.length > 0 && !activeIds.includes(writeNodeId))) && nodeList.length > 0) {
        setWriteNodeId(activeIds[0] || nodeList[nodeList.length - 1].id)
      }
      if (!activeTable) return

      const nextStacks: Record<string, string[]> = shouldReset ? {} : { ...cursorStackByNode }
      if (shouldReset) {
        for (const n of nodeList) nextStacks[n.id] = ['']
        setCursorStackByNode(nextStacks)
      }

      const activeIdSet = new Set(activeIds)
      const queryNodes = nodeList.filter((n) => activeIdSet.has(n.id))
      const entries = await Promise.all(
        queryNodes.map(async (n) => {
          const stack = nextStacks[n.id] || ['']
          const cursor = stack[stack.length - 1] || ''
          try {
            const d = await api.workbenchQuery(n.id, activeTable, buildQueryOpts(cursor, effectiveLimit, effectiveFilter))
            if (d.table !== activeTable || d.node_id !== n.id) throw new Error('查询结果与选定的服务器或表不一致')
            return { id: n.id, data: d, error: '' }
          } catch (err: unknown) {
            return { id: n.id, data: null as WorkbenchData | null, error: (err as Error).message || '查询失败' }
          }
        }),
      )
      if (!isCurrent()) return
      const dataMap: Record<string, WorkbenchData> = {}
      const errMap: Record<string, string> = {}
      for (const item of entries) {
        if (item.data) dataMap[item.id] = item.data
        if (item.error) errMap[item.id] = item.error
      }
      setNodeData(dataMap)
      setNodeErrors(errMap)
      setGridSeq((n) => n + 1)
    } catch (err: unknown) {
      if (isCurrent()) {
        notify(`加载数据台失败：${(err as Error).message}`, 'error')
      }
    } finally {
      if (isCurrent()) setLoading(false)
    }
  }

  useEffect(() => {
    if (skipNextTableEffectRef.current) {
      skipNextTableEffectRef.current = false
      return
    }
    void loadAll(selectedTable, { resetCursors: true })
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [selectedTable])

  const handleApplySearch = (e?: React.FormEvent) => {
    if (e) e.preventDefault()
    const nextFilter = { mode: searchMode, value: searchInput.trim() }
    setAppliedSearch(nextFilter)
    void loadAll(selectedTable, { filter: nextFilter, resetCursors: true, refreshCatalog: false })
  }

  const handleClearSearch = () => {
    setSearchInput('')
    const cleared = { mode: searchMode, value: '' }
    setAppliedSearch(cleared)
    void loadAll(selectedTable, { filter: cleared, resetCursors: true, refreshCatalog: false })
  }

  const handlePageSizeChange = (nextSize: number) => {
    setPageSize(nextSize)
    void loadAll(selectedTable, { limit: nextSize, resetCursors: true, refreshCatalog: false })
  }

  const handleToggleVisibleNode = (nodeId: string) => {
    const current = selectedNodeIds ?? nodes.map((n) => n.id)
    const exists = current.includes(nodeId)
    if (exists && current.length <= 1) {
      notify('至少保留一个显示节点', 'info')
      return
    }
    setAutoScopeNodes(false)
    const next = exists ? current.filter((id) => id !== nodeId) : [...current, nodeId]
    setSelectedNodeIds(next)
    if (!exists && selectedTable) {
      setCursorStackByNode((prev) => ({ ...prev, [nodeId]: [''] }))
      fetchSingleNode(nodeId, selectedTable, '').catch(() => {})
    }
  }

  const handleSelectRelevantNodes = () => {
    const relevant = tableNodeIndexRef.current[selectedTable]
    const nextIds = relevant && relevant.length > 0 ? relevant : nodes.map((n) => n.id)
    setAutoScopeNodes(true)
    setSelectedNodeIds(nextIds)
    void loadAll(selectedTable, { resetCursors: true, targetIds: nextIds, refreshCatalog: false })
  }

  const handleSelectAllNodes = () => {
    const allIds = nodes.map((n) => n.id)
    setAutoScopeNodes(false)
    setSelectedNodeIds(allIds)
    void loadAll(selectedTable, { resetCursors: true, targetIds: allIds, refreshCatalog: false })
  }

  const handleNextPage = async (nodeId: string) => {
    const data = nodeData[nodeId]
    if (loading || data?.table !== selectedTable || !data.has_more || !data.next_after_pk) return
    const nextCursor = data.next_after_pk
    const ok = await fetchSingleNode(nodeId, selectedTable, nextCursor)
    if (ok) {
      setCursorStackByNode((prev) => ({
        ...prev,
        [nodeId]: [...(prev[nodeId] || ['']), nextCursor],
      }))
    }
  }

  const handlePrevPage = async (nodeId: string) => {
    if (loading) return
    const stack = cursorStackByNode[nodeId] || ['']
    if (stack.length <= 1) return
    const nextStack = stack.slice(0, -1)
    const prevCursor = nextStack[nextStack.length - 1] || ''
    const ok = await fetchSingleNode(nodeId, selectedTable, prevCursor)
    if (ok) {
      setCursorStackByNode((prev) => ({ ...prev, [nodeId]: nextStack }))
    }
  }

  const handleFirstPage = async (nodeId: string) => {
    if (loading) return
    const ok = await fetchSingleNode(nodeId, selectedTable, '')
    if (ok) {
      setCursorStackByNode((prev) => ({ ...prev, [nodeId]: [''] }))
    }
  }

  const currentTableMeta = tables.find((t) => t.name === selectedTable)
  const currentCols = currentTableMeta?.columns || []
  const writeCols = editPKColumns.length > 0 ? Object.keys(formValues) : currentCols
  const currentRule = useMemo(() => findEffectiveRule(rules, selectedTable), [rules, selectedTable])

  // Build root node row map for instant cross-node visual drift highlight
  const rootNodeId = nodes.find((n) => n.level === 0)?.id || nodes[0]?.id || ''
  const rootRowsByPK = useMemo(() => {
    const m = new Map<string, Record<string, unknown>>()
    const rd = nodeData[rootNodeId]
    if (!rd || rd.table !== selectedTable) return m
    rd.row_keys?.forEach((key, index) => m.set(key, rd.rows[index]))
    return m
  }, [nodeData, rootNodeId, selectedTable])

  const buildDefaultForm = (targetNodeId: string) => {
    const defaults: Record<string, string> = {}
    if (selectedTable === 'biz_work_orders') {
      defaults.order_id = `WO-NEW-${Math.floor(Math.random() * 900 + 100)}`
      defaults.station_id = targetNodeId.startsWith('station-') ? targetNodeId : 'station-e1'
      defaults.title = '跨级联动抢修工单'
      defaults.status = 'OPEN'
      defaults.amount = '5200'
      defaults.notes = `由 ${displayNodeName(nodeNameMap, targetNodeId)} 发起写入`
      defaults.local_cache_tag = 'LOCAL-TAG-NOT-SYNCED'
      defaults.updated_by = targetNodeId
    } else if (selectedTable === 'sys_dict') {
      defaults.dict_key = `DICT_${Math.floor(Math.random() * 900 + 100)}`
      defaults.dict_group = 'GLOBAL_PARAM'
      defaults.dict_value = '新广播参数值'
      defaults.remark = `由 ${displayNodeName(nodeNameMap, targetNodeId)} 发布`
    } else if (selectedTable === 'biz_pricing_policy') {
      defaults.policy_id = `POL-${Math.floor(Math.random() * 900 + 100)}`
      defaults.org_id = 'branch-west'
      defaults.product_name = '华西绿电优惠价'
      defaults.unit_price = '0.72'
      defaults.effective_date = '2026-12-15'
    } else if (selectedTable === 'biz_device_telemetry') {
      defaults.device_id = `DEV-${Math.floor(Math.random() * 900 + 100)}`
      defaults.station_id = 'station-e1'
      defaults.metric_name = '电流(A)'
      defaults.metric_value = '128.5'
      defaults.health_status = 'NORMAL'
      defaults.updated_by = targetNodeId
    } else if (selectedTable === 'biz_finance_audit') {
      defaults.audit_id = `FIN-${Math.floor(Math.random() * 900 + 100)}`
      defaults.station_id = 'station-e1'
      defaults.subject = '季度检修费用核销'
      defaults.amount = '8800'
      defaults.approval_state = 'PENDING'
      defaults.remark = `由 ${displayNodeName(nodeNameMap, targetNodeId)} 提交`
    } else {
      for (const c of currentCols) defaults[c] = ''
    }
    return defaults
  }

  const handleTransferOwner = async () => {
    if (!transferTarget || transferTarget.table !== tableRef.current || !transferTarget.targetOwner) return
    const table = transferTarget.table
    setBusy(true)
    try {
      await api.assignRowOwner({
        node_id: transferTarget.sourceNodeId,
        table_name: table,
        pk_value: transferTarget.pkVal,
        owner_node_id: transferTarget.targetOwner,
        sync: true,
      })
      notify(
        `记录 ${table}[${transferTarget.pkVal}] 边车归属已调拨至「${displayNodeName(nodeNameMap, transferTarget.targetOwner)}」，已触发同步。`,
        'success',
      )
      setTransferTarget(null)
      await loadAll(table, { resetCursors: false })
      onRefresh()
    } catch (err: unknown) {
      notify(`归属调拨失败：${(err as Error).message}`, 'error')
    } finally {
      setBusy(false)
    }
  }

  const openNewRowDrawer = () => {
    const target = writeNodeId || nodes[nodes.length - 1]?.id || ''
    setWriteNodeId(target)
    setFormValues(buildDefaultForm(target))
    setNullCols({})
    setSourceRowTypes({})
    setEditPKColumns([])
    setDrawerTitle(`新增 / 写入记录：${selectedTable}`)
    setDrawerOpen(true)
  }

  const resolveFullRowIfTruncated = async (
    nodeId: string,
    table: string,
    row: Record<string, unknown>,
    pkVal: string,
    truncated?: boolean,
  ): Promise<Record<string, unknown> | null> => {
    if (!truncated) return row
    const key = `${table}:${nodeId}:${pkVal}`
    setBusyRowKeys((prev) => ({ ...prev, [key]: true }))
    try {
      const full = await api.workbenchGetRow(nodeId, table, pkVal)
      if (!full) throw new Error('未取得匹配的完整记录')
      return full
    } catch (err: unknown) {
      notify(`加载完整记录失败：${(err as Error).message}`, 'warning')
      return null
    } finally {
      setBusyRowKeys((prev) => {
        if (!prev[key]) return prev
        const next = { ...prev }
        delete next[key]
        return next
      })
    }
  }

  const openInspectRowModal = async (
    n: TopologyNode,
    data: WorkbenchData,
    row: Record<string, unknown>,
    pkVal: string,
  ) => {
    if (data.table !== tableRef.current) return
    const generation = queryGeneration.current
    const fullRow = await resolveFullRowIfTruncated(n.id, data.table, row, pkVal, data.truncated_cols)
    if (!fullRow || generation !== queryGeneration.current || data.table !== tableRef.current) return
    setInspectRow({
      title: `${n.name} · ${data.table}[${pkVal}]`,
      subtitle: `主键列：${data.pk_col}${data.truncated_cols ? ' · 已按主键拉取未截断完整内容' : ''}`,
      data: fullRow,
    })
  }

  const openEditRowDrawer = async (
    nodeId: string,
    data: WorkbenchData,
    row: Record<string, unknown>,
    pkVal: string,
  ) => {
    if (data.table !== tableRef.current) return
    const generation = queryGeneration.current
    const fullRow = await resolveFullRowIfTruncated(nodeId, data.table, row, pkVal, data.truncated_cols)
    if (!fullRow || generation !== queryGeneration.current || data.table !== tableRef.current) return
    setWriteNodeId(nodeId)
    const vals: Record<string, string> = {}
    const types: Record<string, string> = {}
    const nulls: Record<string, boolean> = {}
    for (const k of data.columns) {
      const v = fullRow[k]
      if (v === null || v === undefined) {
        vals[k] = ''
        nulls[k] = true
        types[k] = 'null'
      } else if (typeof v === 'object') {
        vals[k] = JSON.stringify(v)
        nulls[k] = false
        types[k] = 'object'
      } else {
        vals[k] = String(v)
        nulls[k] = false
        types[k] = typeof v
      }
    }
    setFormValues(vals)
    setNullCols(nulls)
    setSourceRowTypes(types)
    setEditPKColumns(data.pk_col.split(',').map((col) => col.trim()).filter(Boolean))
    setDrawerTitle(`编辑记录：${data.table}[${pkVal}]`)
    setDrawerOpen(true)
  }

  const handleWrite = async (e: React.FormEvent) => {
    e.preventDefault()
    const table = selectedTable
    if (!table || table !== tableRef.current || !drawerOpen) return
    setBusy(true)
    try {
      const payload: Record<string, unknown> = {}
      const isNewInsert = editPKColumns.length === 0
      const knownPKSet = new Set(currentTableMeta?.primary_keys || [])
      for (const col of writeCols) {
        if (nullCols[col]) {
          payload[col] = null
          continue
        }
        const raw = formValues[col] ?? ''
        // On brand-new row insert, omit untouched blank non-PK fields so DB DEFAULTs / nullable columns work naturally.
        if (isNewInsert && raw === '' && !knownPKSet.has(col) && !(col in sourceRowTypes)) {
          continue
        }
        const origType = sourceRowTypes[col]
        if (origType === 'number') {
          const digits = raw.match(/\d/g)?.length ?? 0
          const number = Number(raw)
          payload[col] = raw !== '' && Number.isFinite(number) && (Number.isSafeInteger(number) || (!Number.isInteger(number) && digits <= 15)) ? number : raw
        } else if (origType === 'boolean') {
          const norm = raw.trim().toLowerCase()
          payload[col] = norm === 'true' || norm === '1'
        } else if (origType === 'object') {
          try {
            payload[col] = JSON.parse(raw)
          } catch {
            notify(`字段「${col}」的 JSON 格式不合法，请检查后再保存`, 'warning')
            return
          }
        } else {
          payload[col] = raw
        }
      }
      await api.workbenchUpsert(writeNodeId, table, payload, true)
      notify(
        `已向「${displayNodeName(nodeNameMap, writeNodeId)}」写入表 ${selectedTable}，并触发跨级同步！`,
        'success',
      )
      setDrawerOpen(false)
      await loadAll(table)
      onRefresh()
    } catch (err: unknown) {
      notify(`写入失败：${(err as Error).message}`, 'error')
    } finally {
      setBusy(false)
    }
  }

  const requestDelete = (nodeId: string, table: string, pk: string) => {
    if (table !== tableRef.current) return
    const nodeName = displayNodeName(nodeNameMap, nodeId)
    setConfirmState({
      options: {
        title: `删除数据行 ${table}[${pk}]`,
        message: (
          <>
            确定要从节点 <strong>{nodeName}</strong> 删除表 <code>{table}</code> 主键为 <code>{pk}</code> 的记录吗？
            <div style={{ marginTop: 8, fontSize: 12.5, color: 'var(--text-muted)' }}>
              若该表已开启同步，删除事件会自动同步至关联的上/下级服务器数据库。
            </div>
          </>
        ),
        confirmText: '确认删除',
        tone: 'danger',
      },
      action: async () => {
        if (table !== tableRef.current) return
        setBusy(true)
        try {
          await api.workbenchDelete(nodeId, table, pk, true)
          notify(`已从「${nodeName}」删除 ${table}[${pk}]，并触发同步。`, 'success')
          await loadAll(table)
          onRefresh()
        } catch (err: unknown) {
          notify(`删除失败：${(err as Error).message}`, 'error')
        } finally {
          setBusy(false)
        }
      },
    })
  }

  const handleSimConflict = async (scenario: 'manual_finance' | 'field_merge_order') => {
    setBusy(true)
    try {
      await api.simulateConflict(scenario)
      if (scenario === 'field_merge_order') {
        const alreadyOnTable = tableRef.current === 'biz_work_orders'
        if (!alreadyOnTable) selectTable('biz_work_orders')
        notify('已模拟根节点修改状态 + 下级节点离线修改备注的并发冲突，字段无损合并已自动完成！', 'success')
        if (alreadyOnTable) {
          await loadAll('biz_work_orders', { refreshCatalog: false })
        }
        onRefresh()
      } else {
        selectTable('biz_finance_audit')
        notify('已模拟根节点与下级节点并发修改金额字段，已进入人工仲裁队列！', 'warning')
        onRefresh()
        onNavigate('conflicts')
      }
    } catch (err: unknown) {
      notify(`演练失败：${(err as Error).message}`, 'error')
    } finally {
      setBusy(false)
    }
  }

  const handleInjectDrift = async () => {
    setBusy(true)
    try {
      const res = await api.injectDrift('station-e1', 'biz_work_orders')
      notify(`已在上海一号站注入静默底层篡改（${res.pk_value}），可前往【一致性对账与修复】一键检出并修复！`, 'warning')
      await loadAll('biz_work_orders')
      onNavigate('reconcile', { nodeId: 'station-e1', table: 'biz_work_orders' })
    } catch (err: unknown) {
      notify(`注入失败：${(err as Error).message}`, 'error')
    } finally {
      setBusy(false)
    }
  }

  const excludeColSet = useMemo(() => new Set(currentRule?.exclude_columns || []), [currentRule])

  const rowDiffersFromRoot = (nodeId: string, row: Record<string, unknown>, pkVal: string, cols: string[]) => {
    // Only compare against root when Tree mode is active AND root node is actually loaded/selected on screen!
    if (isGraphMode || !rootNodeId || nodeId === rootNodeId || rootRowsByPK.size === 0) return false
    const rootRow = rootRowsByPK.get(pkVal)
    if (!rootRow) {
      // Only flag absence from rootRowsByPK as drift when root holds the complete unfiltered result on page 1;
      // otherwise child page 2+ rows are simply outside root's currently loaded page slice.
      const rootCompleteOnPage1 = !nodeData[rootNodeId]?.has_more && (cursorStackByNode[rootNodeId]?.length ?? 1) === 1
      return rootCompleteOnPage1
    }
    for (const c of cols) {
      if (excludeColSet.has(c)) continue
      const a = row[c]
      const b = rootRow[c]
      const aNull = a === null || a === undefined
      const bNull = b === null || b === undefined
      if (aNull !== bNull) return true
      if (!aNull) {
        const aStr = typeof a === 'object' ? JSON.stringify(a) : String(a)
        const bStr = typeof b === 'object' ? JSON.stringify(b) : String(b)
        if (aStr !== bStr) return true
      }
    }
    return false
  }

  const activeSearchVal = appliedSearch.value.trim()
  const visibleNodeList = useMemo(() => {
    if (!selectedNodeIds) return nodes
    const set = new Set(selectedNodeIds)
    return nodes.filter((n) => set.has(n.id))
  }, [nodes, selectedNodeIds])

  const tableSelectOptions = useMemo(
    () => (
      <>
        {groupedTables.enabled.length > 0 && (
          <optgroup label="已启用同步的业务表（含整库通配）">
            {groupedTables.enabled.map((t) => (
              <option key={t.name} value={t.name}>
                【已同步】{t.name}
              </option>
            ))}
          </optgroup>
        )}
        {groupedTables.disabled.length > 0 && (
          <optgroup label="已停用规则的表">
            {groupedTables.disabled.map((t) => (
              <option key={t.name} value={t.name}>
                【已停用】{t.name}
              </option>
            ))}
          </optgroup>
        )}
        {groupedTables.localOnly.length > 0 && (
          <optgroup label="未配置同步的表（仅本地）">
            {groupedTables.localOnly.map((t) => (
              <option key={t.name} value={t.name}>
                【未同步】{t.name}
              </option>
            ))}
          </optgroup>
        )}
      </>
    ),
    [groupedTables],
  )

  const wbActionsRef = useRef({
    fetchSingleNode,
    openInspectRowModal,
    openEditRowDrawer,
    requestDelete,
    handleFirstPage,
    handlePrevPage,
    handleNextPage,
    setCollapsedNodes,
    setTransferTarget,
    rowDiffersFromRoot,
  })
  wbActionsRef.current = {
    fetchSingleNode,
    openInspectRowModal,
    openEditRowDrawer,
    requestDelete,
    handleFirstPage,
    handlePrevPage,
    handleNextPage,
    setCollapsedNodes,
    setTransferTarget,
    rowDiffersFromRoot,
  }

  const handleChangeLayoutMode = (mode: LayoutMode) => {
    setLayoutMode(mode)
    try {
      window.localStorage.setItem(WB_LAYOUT_STORAGE_KEY, mode)
    } catch {
      // ignore storage errors
    }
  }

  const effectiveLayoutMode: LayoutMode = visibleNodeList.length <= 1 ? 'single' : layoutMode

  // Memoize multi-node tables grid so typing in search input or Edit/Write Drawer never re-renders hundreds of table rows!
  const multiNodeGrid = useMemo(
    () => (
      <div className={effectiveLayoutMode === 'single' ? 'wb-grid-single data-stagger-list' : 'grid-2 data-stagger-grid'}>
        {visibleNodeList.map((n) => {
          const data = nodeData[n.id]?.table === selectedTable ? nodeData[n.id] : undefined
          const errMsg = nodeErrors[n.id]
          const isCardLoading = !!nodeLoading[n.id]
          const isCollapsed = !!collapsedNodes[n.id]
          const stack = cursorStackByNode[n.id] || ['']
          const pageNum = stack.length
          const cols = data?.columns || currentCols
          const visibleCols = showAllCols ? cols : cols.slice(0, 6)
          const showOwnerCol = currentRule?.scope_type === 'SUBTREE_ROUTED'
          const effectiveOwnerMode =
            data?.owner_mode ||
            currentRule?.owner_mode ||
            (currentRule?.owner_lookup?.table ? 'LOOKUP' : currentRule?.owner_column ? 'COLUMN' : 'AUTO_ORIGIN')
          const canTransferOwner = showOwnerCol && effectiveOwnerMode === 'AUTO_ORIGIN'
          const totalColSpan = visibleCols.length + (showOwnerCol ? 2 : 1)
          const pkColSet = new Set(
            (data?.pk_col || '')
              .split(',')
              .map((c) => c.trim())
              .filter(Boolean),
          )
          const rows = data?.rows || []
          const countLabel = errMsg
            ? '查询失败'
            : !data
              ? '加载中...'
              : data.has_more
                ? `第 ${pageNum} 页 · 本页 ${rows.length} 行${data.total_approx && data.total_approx > 0 ? ` / 约 ${data.total_approx.toLocaleString()} 行` : ' · 还有更多'}`
                : pageNum > 1
                  ? `第 ${pageNum} 页 · 本页 ${rows.length} 行（末页）`
                  : activeSearchVal
                    ? `命中 ${rows.length} 行`
                    : `共 ${rows.length} 行`

          return (
            <div className="card" key={n.id} style={{ marginBottom: 0 }}>
              <div className="card-header">
                <div className="card-title">
                  <Database size={15} color={n.level === 0 ? 'var(--cyan)' : n.level === 1 ? 'var(--primary-bright)' : 'var(--success)'} />
                  <span>{n.name}</span>
                  <span className={`badge ${isGraphMode ? 'badge-purple' : levelBadgeClass(n.level)}`}>
                    {isGraphMode ? GRAPH_NODE_ROLE_LABELS[n.role] || n.role || n.id : levelLabel(n.level)}
                  </span>
                  <span className={`badge ${nodeStatusBadgeClass(resolveNodeStatus(n))}`}>
                    {nodeStatusLabel(resolveNodeStatus(n), true)}
                  </span>
                </div>
                <div style={{ display: 'flex', alignItems: 'center', gap: 6, flexWrap: 'wrap' }}>
                  {data?.truncated_cols && (
                    <span
                      className="badge badge-amber"
                      title="本页含超过 512 字符的大字段，列表已截断预览；点击「查看 JSON」或「编辑」时会自动拉取完整原值"
                    >
                      长字段已截断预览
                    </span>
                  )}
                  <span className={`badge ${errMsg ? 'badge-red' : 'badge-slate'}`}>{countLabel}</span>
                  <button
                    type="button"
                    className="btn btn-sm"
                    style={{ padding: '2px 6px' }}
                    title="仅刷新该节点当前页"
                    aria-label={`刷新 ${n.name} 当前页`}
                    disabled={isCardLoading || loading}
                    onClick={() => wbActionsRef.current.fetchSingleNode(n.id, selectedTable, stack[stack.length - 1] || '')}
                  >
                    <RefreshCw size={11} className={isCardLoading ? 'spin' : ''} />
                  </button>
                  <button
                    type="button"
                    className="btn btn-sm"
                    style={{ padding: '2px 6px' }}
                    title={isCollapsed ? '展开数据表' : '折叠数据表'}
                    aria-label={isCollapsed ? `展开 ${n.name} 数据表` : `折叠 ${n.name} 数据表`}
                    aria-expanded={!isCollapsed}
                    onClick={() =>
                      wbActionsRef.current.setCollapsedNodes((prev) => ({ ...prev, [n.id]: !prev[n.id] }))
                    }
                  >
                    {isCollapsed ? <ChevronDown size={12} /> : <ChevronUp size={12} />}
                  </button>
                </div>
              </div>
              {!isCollapsed && (
                <>
                  <div className="wb-table-wrap">
                    <table className="wb-table">
                      <thead>
                        <tr>
                          {visibleCols.map((c) => (
                            <th key={c}>
                              {c}
                              {pkColSet.has(c) && (
                                <span style={{ color: 'var(--cyan)', fontSize: 10, marginLeft: 3 }}>PK</span>
                              )}
                            </th>
                          ))}
                          {showOwnerCol && (
                            <th title="由 TreeSync 管理的记录归属节点（零侵入业务表）">归属节点</th>
                          )}
                          <th className="wb-col-actions">操作</th>
                        </tr>
                      </thead>
                      <tbody
                        key={isCardLoading && rows.length === 0 ? 'loading' : `wb-${n.id}-${nodeSeqMap[n.id] ?? 0}-${gridSeq}`}
                        className={isCardLoading && rows.length > 0 ? 'data-loading-dim' : isCardLoading ? undefined : 'data-fade-in-flat'}
                      >
                        {errMsg ? (
                          <tr>
                            <td colSpan={totalColSpan} style={{ textAlign: 'center', color: '#fda4af', padding: 18, fontSize: 12.5, whiteSpace: 'normal' }}>
                              查询节点数据失败：{errMsg}
                              {appliedSearch.mode === 'keyword' && activeSearchVal && (
                                <div style={{ color: 'var(--text-muted)', marginTop: 4, fontSize: 11.5 }}>
                                  提示：大表全列关键字检索超过 5 秒会自动中止以保护数据库，建议切换为「按主键精查 (索引)」。
                                </div>
                              )}
                            </td>
                          </tr>
                        ) : !data || rows.length === 0 ? (
                          <tr>
                            <td colSpan={totalColSpan} style={{ textAlign: 'center', color: 'var(--text-muted)', padding: 18, whiteSpace: 'normal' }}>
                              {isCardLoading
                                ? '正在查询当前页...'
                                : activeSearchVal
                                  ? `当前节点未匹配到${appliedSearch.mode === 'pk' ? `主键为「${activeSearchVal}」` : `包含「${activeSearchVal}」`}的记录`
                                  : '该节点数据库中暂无此表数据（受归属隔离或行过滤规则保护）'}
                            </td>
                          </tr>
                        ) : (
                          rows.map((row, idx) => {
                            const pkVal = data.row_keys?.[idx] ?? ''
                            const isDiff = pkVal !== '' && wbActionsRef.current.rowDiffersFromRoot(n.id, row, pkVal, cols)
                            const isRowBusy = Boolean(busyRowKeys[`${data.table}:${n.id}:${pkVal}`])
                            const rowOwner = data.row_owners?.[pkVal] || ''
                            return (
                              <tr key={pkVal || `preview-${idx}`} className={isDiff ? 'row-diff-highlight' : ''}>
                                {visibleCols.map((c) => {
                                  const rawVal = row[c]
                                  const isNull = rawVal === null || rawVal === undefined
                                  const textVal = isNull
                                    ? ''
                                    : typeof rawVal === 'object'
                                      ? JSON.stringify(rawVal)
                                      : String(rawVal)
                                  return (
                                    <td key={c} className={pkColSet.has(c) ? 'mono' : ''}>
                                      <div
                                        className={`wb-cell${pkColSet.has(c) ? ' wb-cell-pk' : ''}`}
                                        title={isNull ? 'NULL' : textVal}
                                      >
                                        {isNull ? <span className="wb-null">NULL</span> : textVal}
                                      </div>
                                    </td>
                                  )
                                })}
                                {showOwnerCol && (
                                  <td>
                                    {rowOwner ? (
                                      <span
                                        className="badge badge-cyan wb-owner-badge"
                                        title={`${displayNodeName(nodeNameMap, rowOwner)} · 归属节点 ID：${rowOwner}（识别模式：${effectiveOwnerMode}）`}
                                      >
                                        {displayNodeName(nodeNameMap, rowOwner)}
                                      </span>
                                    ) : (
                                      <span style={{ color: 'var(--text-muted)', fontSize: 11.5 }}>-</span>
                                    )}
                                  </td>
                                )}
                                <td className="wb-col-actions">
                                  <div className="wb-actions-group">
                                    <button
                                      className="btn btn-sm"
                                      title="查看完整行 JSON"
                                      aria-label={`查看 ${pkVal || '该行'} 完整 JSON`}
                                      disabled={!pkVal || isRowBusy}
                                      onClick={() => wbActionsRef.current.openInspectRowModal(n, data, row, pkVal)}
                                    >
                                      <Code2 size={11} />
                                    </button>
                                    {canWrite && canTransferOwner && (
                                      <button
                                        className="btn btn-sm"
                                        title="在 TreeSync 边车内在线调拨该行归属节点（零修改业务表，自动撤回旧分支并同步至新分支）"
                                        disabled={!pkVal || busy || isRowBusy || loading}
                                        onClick={() =>
                                          wbActionsRef.current.setTransferTarget({
                                            table: data.table,
                                            sourceNodeId: n.id,
                                            pkVal,
                                            currentOwner: rowOwner || n.id,
                                            targetOwner:
                                              nodes.find((cand) => cand.id !== (rowOwner || n.id) && cand.level > 0)?.id ||
                                              nodes[0]?.id ||
                                              '',
                                          })
                                        }
                                      >
                                        <ArrowRightLeft size={11} /> 调拨
                                      </button>
                                    )}
                                    {canWrite && (
                                      <>
                                        <button
                                          className="btn btn-sm"
                                          title="在侧边抽屉中编辑此行"
                                          disabled={!pkVal || isRowBusy || loading}
                                          onClick={() =>
                                            wbActionsRef.current.openEditRowDrawer(n.id, data, row, pkVal)
                                          }
                                        >
                                          <Edit3 size={11} /> 编辑
                                        </button>
                                        <button
                                          className="btn btn-sm btn-danger"
                                          title="删除此行并触发同步删除"
                                          aria-label={`删除 ${n.name} 主键 ${pkVal || '该行'}`}
                                          disabled={!pkVal || busy || isRowBusy || loading}
                                          onClick={() => wbActionsRef.current.requestDelete(n.id, data.table, pkVal)}
                                        >
                                          <Trash2 size={11} />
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
                  {(pageNum > 1 || data?.has_more) && (
                    <div
                      style={{
                        display: 'flex',
                        alignItems: 'center',
                        justifyContent: 'space-between',
                        padding: '8px 14px',
                        borderTop: '1px solid var(--border)',
                        background: 'rgba(6, 15, 32, 0.5)',
                        fontSize: 12,
                        color: 'var(--text-secondary)',
                      }}
                    >
                      <span>
                        第 <strong>{pageNum}</strong> 页 · 每页 {data?.limit || pageSize} 行
                        {data?.next_after_pk ? (
                          <span style={{ color: 'var(--text-muted)', marginLeft: 8 }}>
                            游标：<code className="mono">{data.next_after_pk}</code>
                          </span>
                        ) : null}
                      </span>
                      <div style={{ display: 'flex', gap: 6 }}>
                        {pageNum > 2 && (
                          <button
                            type="button"
                            className="btn btn-sm"
                            disabled={isCardLoading || loading}
                            onClick={() => wbActionsRef.current.handleFirstPage(n.id)}
                          >
                            首页
                          </button>
                        )}
                        <button
                          type="button"
                          className="btn btn-sm"
                          disabled={pageNum <= 1 || isCardLoading || loading}
                          onClick={() => wbActionsRef.current.handlePrevPage(n.id)}
                        >
                          <ChevronLeft size={12} /> 上一页
                        </button>
                        <button
                          type="button"
                          className="btn btn-sm"
                          disabled={!data?.has_more || isCardLoading || loading}
                          onClick={() => wbActionsRef.current.handleNextPage(n.id)}
                        >
                          下一页 <ChevronRight size={12} />
                        </button>
                      </div>
                    </div>
                  )}
                </>
              )}
            </div>
          )
        })}
      </div>
    ),
    [
      visibleNodeList,
      nodes,
      nodeData,
      nodeErrors,
      nodeLoading,
      collapsedNodes,
      cursorStackByNode,
      currentCols,
      showAllCols,
      effectiveLayoutMode,
      currentRule,
      nodeNameMap,
      rootRowsByPK,
      excludeColSet,
      activeSearchVal,
      appliedSearch.mode,
      pageSize,
      selectedTable,
      loading,
      gridSeq,
      nodeSeqMap,
      busy,
      busyRowKeys,
      canWrite,
      isGraphMode,
    ],
  )

  return (
    <div>
      {/* Compact Focus-First Control Bar */}
      <div className="card" style={{ marginBottom: 14 }}>
        <div className="card-header">
          <div className="card-title">
            <Zap size={17} color="var(--warning)" />
            <span>多节点实时数据工作台</span>
            {isGraphMode ? (
              isGraphSyncedTable(selectedTable) ? (
                <span className="badge badge-green">已由同步边纳管</span>
              ) : (
                <span className="badge badge-slate">节点本地表</span>
              )
            ) : currentRule ? (
              <span className="badge badge-green">
                已同步 · {scopeLabel(currentRule.scope_type)}
                {currentRule.owner_column ? ` (${currentRule.owner_column})` : ''}
              </span>
            ) : (
              <span className="badge badge-slate">仅本地未同步</span>
            )}
            <HoverTip
              preferPlacement="bottom"
              maxWidth={380}
              content={
                <div className="tip-card">
                  <div className="tip-card-title">多节点数据查询与比对说明</div>
                  <ul className="tip-card-list">
                    <li>采用主键游标分页，百万级大表建议切换为「按主键精查」直走主键索引</li>
                    <li>琥珀色高亮行表示该节点当前记录与基准节点主库存在差异</li>
                    {isGraphMode && <li>自由多子图模式下默认自动筛选拥有当前业务表的关联节点，可随时切回「全部节点」</li>}
                    {currentRule && (
                      <li>
                        当前规则主键：<code>{currentRule.primary_key || currentTableMeta?.primary_keys?.join(',') || '自动'}</code>
                        {currentRule.exclude_columns?.length ? ` · 排除列：${currentRule.exclude_columns.join('、')}` : ''}
                        {currentRule.row_filters?.length
                          ? ` · 行过滤：${currentRule.row_filters.map((f) => `${f.column} ${filterOpLabel(f.op)} ${String(f.value)}`).join(' 且 ')}`
                          : ''}
                      </li>
                    )}
                  </ul>
                </div>
              }
            >
              <span className="title-help-btn" aria-label="工作台使用说明">
                <HelpCircle size={12} />
              </span>
            </HoverTip>
          </div>
          <div className="card-toolbar">
            {isDemoCluster && canWrite && (
              <>
                <button className="btn btn-sm btn-success" disabled={busy} onClick={() => handleSimConflict('field_merge_order')}>
                  <GitMerge size={13} /> 演练合并
                </button>
                <button className="btn btn-sm btn-warning" disabled={busy} onClick={() => handleSimConflict('manual_finance')}>
                  <ShieldAlert size={13} /> 演练仲裁
                </button>
                <button className="btn btn-sm btn-danger" disabled={busy} onClick={handleInjectDrift}>
                  <Play size={13} /> 注入漂移
                </button>
              </>
            )}
            <div className="wb-layout-toggle" role="group" aria-label="节点列表排版切换">
              <button
                type="button"
                className={layoutMode === 'single' ? 'active' : ''}
                onClick={() => handleChangeLayoutMode('single')}
                title="每行展示 1 个节点全宽数据表"
              >
                <LayoutList size={13} /> 单列宽表
              </button>
              <button
                type="button"
                className={layoutMode === 'double' ? 'active' : ''}
                onClick={() => handleChangeLayoutMode('double')}
                title="每行并排对比 2 个节点数据表"
              >
                <LayoutGrid size={13} /> 双列对比
              </button>
            </div>
            <button className="btn btn-sm" onClick={() => setShowAllCols((v) => !v)}>
              <Columns size={13} /> {showAllCols ? '精简列' : `全部列 (${currentCols.length})`}
            </button>
            <button className="btn btn-sm" disabled={loading} onClick={() => void loadAll(selectedTable, { resetCursors: false, refreshCatalog: true })}>
              <RefreshCw size={13} className={loading ? 'spin' : ''} /> {loading ? '查询中...' : '刷新'}
            </button>
            {canWrite && (
              <button className="btn btn-primary btn-sm" onClick={openNewRowDrawer} disabled={!selectedTable}>
                <Plus size={14} /> 新增记录
              </button>
            )}
          </div>
        </div>
        <div className="card-body" style={{ padding: '10px 16px' }}>
          <div className="wb-toolbar-row">
            <form onSubmit={handleApplySearch} className="wb-query-form">
              <ThemeSelect
                className="select"
                style={{ width: 230 }}
                value={selectedTable}
                onChange={(e) => {
                  setSearchInput('')
                  setAppliedSearch({ mode: searchMode, value: '' })
                  selectTable(e.target.value)
                }}
              >
                {tableSelectOptions}
              </ThemeSelect>

              <ThemeSelect
                className="select"
                style={{ width: 152 }}
                value={searchMode}
                onChange={(e) => setSearchMode(e.target.value as SearchMode)}
                title="大表推荐使用「按主键精查」直走主键索引；「关键字检索」将在各节点数据库服务端执行筛选"
              >
                <option value="keyword">服务端关键字</option>
                <option value="pk">按主键精查 (索引)</option>
              </ThemeSelect>

              <div className="search-box" style={{ width: 224 }}>
                <Search size={14} />
                <input
                  placeholder={searchMode === 'pk' ? '输入主键值回车查询...' : '输入关键字回车查询...'}
                  value={searchInput}
                  onChange={(e) => setSearchInput(e.target.value)}
                />
                {searchInput && (
                  <button
                    type="button"
                    onClick={handleClearSearch}
                    title="清空检索条件"
                    aria-label="清空检索条件"
                    style={{
                      background: 'transparent',
                      border: 'none',
                      cursor: 'pointer',
                      color: 'var(--text-muted)',
                      padding: 0,
                      position: 'absolute',
                      right: 8,
                      display: 'inline-flex',
                    }}
                  >
                    <X size={13} />
                  </button>
                )}
              </div>

              <button type="submit" className="btn btn-sm" disabled={loading || !selectedTable}>
                <Search size={13} /> 查询
              </button>

              <ThemeSelect
                className="select"
                style={{ width: 112 }}
                value={pageSize}
                onChange={(e) => handlePageSizeChange(Number(e.target.value))}
                title="每节点单页加载行数（采用主键游标分页，大表不卡顿）"
              >
                {PAGE_SIZE_OPTIONS.map((sz) => (
                  <option key={sz} value={sz}>
                    {sz} 行 / 页
                  </option>
                ))}
              </ThemeSelect>
            </form>
          </div>

          {/* Compact single-row scrollable node selector */}
          {nodes.length > 0 && (
            <div className="wb-node-strip">
              <span style={{ fontSize: 11.5, color: 'var(--text-muted)', fontWeight: 600 }}>
                节点 ({visibleNodeList.length}/{nodes.length})：
              </span>
              {isGraphMode && tableNodeIndex[selectedTable] && tableNodeIndex[selectedTable].length < nodes.length && (
                <button
                  type="button"
                  className={`wb-node-pill ${autoScopeNodes ? 'active' : ''}`}
                  onClick={handleSelectRelevantNodes}
                  title="仅展示同步或拥有当前业务表的关联节点"
                >
                  仅关联 ({tableNodeIndex[selectedTable].length})
                </button>
              )}
              {selectedNodeIds && selectedNodeIds.length < nodes.length && (
                <button
                  type="button"
                  className="wb-node-pill"
                  onClick={handleSelectAllNodes}
                >
                  全部
                </button>
              )}
              {nodes.map((n) => {
                const checked = !selectedNodeIds || selectedNodeIds.includes(n.id)
                const st = resolveNodeStatus(n)
                const dotCls = st === 'online' ? '' : st === 'unreachable' ? 'is-err' : 'is-warn'
                return (
                  <button
                    key={n.id}
                    type="button"
                    className={`wb-node-pill ${checked ? 'active' : ''}`}
                    style={{ opacity: st === 'online' ? 1 : 0.72 }}
                    onClick={() => handleToggleVisibleNode(n.id)}
                    title={`${n.name}（${nodeStatusLabel(st)}）— 点击${checked ? '隐藏并停止查询' : '显示并加载'}`}
                  >
                    <span className={`wb-node-pill-dot ${dotCls}`} />
                    <span>{n.name}</span>
                  </button>
                )
              })}
            </div>
          )}
        </div>
      </div>

      {/* Live Multi-Node Side-by-Side DB State */}
      {loading && nodes.length === 0 ? (
        <CardSkeleton count={4} />
      ) : (
        <>
          {loading && <LoadingBanner text={`正在并行分页查询已选节点业务表 ${selectedTable} 数据...`} />}
          {multiNodeGrid}
        </>
      )}

      {/* Write / Edit Slide-over Drawer */}
      <Drawer
        open={drawerOpen}
        closeDisabled={busy}
        onClose={() => {
          if (!busy) setDrawerOpen(false)
        }}
        title={drawerTitle}
        subtitle="写入后立即触发本地变更捕获并按同步规则自动收敛至关联上/下级服务器"
        width={600}
        footer={
          <>
            <button className="btn" onClick={() => setDrawerOpen(false)} disabled={busy}>
              取消
            </button>
            <button className="btn btn-primary" form="workbench-write-form" type="submit" disabled={busy}>
              {busy ? <Spinner size={14} color="#fff" /> : <Plus size={14} />}{' '}
              {busy ? '写入中...' : `写入「${displayNodeName(nodeNameMap, writeNodeId)}」并同步`}
            </button>
          </>
        }
      >
        <form id="workbench-write-form" onSubmit={handleWrite}>
          <div className="field" style={{ marginBottom: 14 }}>
            <label>目标写入服务器</label>
            <ThemeSelect
              className="select"
              value={writeNodeId}
              disabled={editPKColumns.length > 0}
              onChange={(e) => setWriteNodeId(e.target.value)}
            >
              {nodes.map((n) => (
                <option key={n.id} value={n.id}>
                  {isGraphMode ? GRAPH_NODE_ROLE_LABELS[n.role] || n.id : levelLabel(n.level)} · {n.name}（
                  {nodeStatusLabel(resolveNodeStatus(n), true)}）
                </option>
              ))}
            </ThemeSelect>
          </div>

          <div className="form-grid">
            {writeCols.map((col) => {
              const isNull = !!nullCols[col]
              const isEditKey = editPKColumns.includes(col)
              return (
                <div className="field" key={col}>
                  <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: 6 }}>
                    <label style={{ marginBottom: 0 }}>
                      {col}
                      {excludeColSet.has(col) && (
                        <span style={{ color: 'var(--warning)', fontWeight: 400, marginLeft: 4 }}>（本地排除列）</span>
                      )}
                    </label>
                    <label
                      style={{
                        display: 'inline-flex',
                        alignItems: 'center',
                        gap: 4,
                        fontSize: 11,
                        fontWeight: 500,
                        color: isNull ? 'var(--cyan)' : 'var(--text-muted)',
                        cursor: 'pointer',
                        marginBottom: 0,
                      }}
                    >
                      <input
                        type="checkbox"
                        checked={isNull}
                        disabled={isEditKey}
                        onChange={(e) => setNullCols((prev) => ({ ...prev, [col]: e.target.checked }))}
                      />
                      NULL
                    </label>
                  </div>
                  <input
                    className="input"
                    disabled={isNull}
                    readOnly={isEditKey}
                    placeholder={isNull ? '<SQL NULL>' : ''}
                    value={isNull ? '' : (formValues[col] ?? '')}
                    onChange={(e) => {
                      setNullCols((prev) => (prev[col] ? { ...prev, [col]: false } : prev))
                      setFormValues({ ...formValues, [col]: e.target.value })
                    }}
                  />
                </div>
              )
            })}
          </div>
        </form>
      </Drawer>

      <JsonViewerModal
        open={!!inspectRow}
        onClose={() => setInspectRow(null)}
        title={inspectRow?.title || ''}
        subtitle={inspectRow?.subtitle}
        data={inspectRow?.data}
      />

      <Modal
        open={!!transferTarget}
        closeDisabled={busy}
        onClose={() => {
          if (!busy) setTransferTarget(null)
        }}
        title="在线调拨记录归属节点（零侵入业务表）"
        subtitle={
          transferTarget
            ? `${transferTarget.table}[${transferTarget.pkVal}] · 当前归属：${displayNodeName(nodeNameMap, transferTarget.currentOwner)}`
            : undefined
        }
        width={480}
        footer={
          <>
            <button className="btn" onClick={() => setTransferTarget(null)} disabled={busy}>
              取消
            </button>
            <button
              className="btn btn-primary"
              disabled={busy || !transferTarget?.targetOwner}
              onClick={handleTransferOwner}
            >
              {busy ? <Spinner size={14} color="#fff" /> : <ArrowRightLeft size={14} />}{' '}
              {busy ? '调拨同步中...' : '确认调拨并立即同步'}
            </button>
          </>
        }
      >
        {transferTarget && (
          <div style={{ display: 'grid', gap: 12 }}>
            <div
              style={{
                padding: '10px 12px',
                background: 'rgba(115, 231, 255, 0.09)',
                border: '1px solid rgba(115, 231, 255, 0.25)',
                borderRadius: 10,
                fontSize: 12.5,
                color: 'var(--cyan-soft)',
                lineHeight: 1.6,
              }}
            >
              此操作仅更新 TreeSync 边车表 <code>_sync_row_meta.owner_node_id</code>，<strong>不改动业务表任何字段</strong>。确认后，原归属分支会自动撤回该行，新归属分支及其所有上级会自动收到该行。
            </div>
            <div className="field">
              <label>选择新的归属节点 *</label>
              <ThemeSelect
                className="select"
                value={transferTarget.targetOwner}
                onChange={(e) =>
                  setTransferTarget({ ...transferTarget, targetOwner: e.target.value })
                }
              >
                {nodes.map((nd) => (
                  <option key={nd.id} value={nd.id}>
                    {levelLabel(nd.level)} · {nd.name} ({nd.id})
                  </option>
                ))}
              </ThemeSelect>
            </div>
          </div>
        )}
      </Modal>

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
