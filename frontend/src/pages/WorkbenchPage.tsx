import React, { useEffect, useMemo, useRef, useState } from 'react'
import { Navigate } from '../utils/navigation'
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
import { ConfirmDialog, ConfirmOptions, Drawer, JsonViewerModal, Modal } from '../components/Modal'
import {
  buildNodeNameMap,
  displayNodeName,
  extractRowPK,
  filterOpLabel,
  findEffectiveRule,
  levelBadgeClass,
  levelLabel,
  nodeStatusBadgeClass,
  nodeStatusLabel,
  resolveNodeStatus,
  scopeLabel,
  ToastType,
} from '../utils/labels'

interface Props {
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

export const WorkbenchPage: React.FC<Props> = React.memo(({ onRefresh, notify, onNavigate }) => {
  const [tables, setTables] = useState<TableMeta[]>([])
  const [rules, setRules] = useState<SyncRule[]>([])
  const [nodes, setNodes] = useState<TopologyNode[]>([])
  const [selectedTable, setSelectedTable] = useState('')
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
  const [collapsedNodes, setCollapsedNodes] = useState<Record<string, boolean>>({})
  const [showAllCols, setShowAllCols] = useState(false)
  const [layoutMode, setLayoutMode] = useState<LayoutMode>(readInitialLayoutMode)
  const [loading, setLoading] = useState(true)
  const [busy, setBusy] = useState(false)
  const [rowBusyKey, setRowBusyKey] = useState<string | null>(null)

  // Write/Edit Slide-over Drawer state
  const [drawerOpen, setDrawerOpen] = useState(false)
  const [drawerTitle, setDrawerTitle] = useState('新增 / 写入业务数据')
  const [writeNodeId, setWriteNodeId] = useState('')
  const [formValues, setFormValues] = useState<Record<string, string>>({})
  const [nullCols, setNullCols] = useState<Record<string, boolean>>({})
  const [sourceRowTypes, setSourceRowTypes] = useState<Record<string, string>>({})

  // Inspect JSON Modal, Ownership Transfer Modal & Confirm Dialog
  const [inspectRow, setInspectRow] = useState<{ title: string; subtitle: string; data: unknown } | null>(null)
  const [transferTarget, setTransferTarget] = useState<{
    sourceNodeId: string
    pkVal: string
    currentOwner: string
    targetOwner: string
  } | null>(null)
  const [confirmState, setConfirmState] = useState<{
    options: ConfirmOptions
    action: () => Promise<void>
  } | null>(null)

  const nodeNameMap = useMemo(() => buildNodeNameMap(nodes), [nodes])

  const isDemoCluster = useMemo(
    () => nodes.some((n) => n.id === 'station-e1') && tables.some((t) => t.name === 'biz_work_orders'),
    [nodes, tables],
  )

  const groupedTables = useMemo(() => {
    const enabled: TableMeta[] = []
    const disabled: TableMeta[] = []
    const localOnly: TableMeta[] = []
    for (const t of tables) {
      const eff = findEffectiveRule(rules, t.name)
      const disabledExact = rules.find((r) => !r.enabled && r.table_name === t.name)
      if (eff) enabled.push(t)
      else if (disabledExact) disabled.push(t)
      else localOnly.push(t)
    }
    return { enabled, disabled, localOnly }
  }, [tables, rules])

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
  ) => {
    if (!table) return
    setNodeLoading((prev) => ({ ...prev, [nodeId]: true }))
    try {
      const d = await api.workbenchQuery(nodeId, table, buildQueryOpts(afterPK, limit, filter))
      setNodeData((prev) => ({ ...prev, [nodeId]: d }))
      setNodeErrors((prev) => {
        if (!prev[nodeId]) return prev
        const next = { ...prev }
        delete next[nodeId]
        return next
      })
    } catch (err: unknown) {
      setNodeErrors((prev) => ({ ...prev, [nodeId]: (err as Error).message || '查询失败' }))
    } finally {
      setNodeLoading((prev) => ({ ...prev, [nodeId]: false }))
    }
  }

  const loadAll = async (
    tbl = selectedTable,
    opts?: {
      limit?: number
      filter?: { mode: SearchMode; value: string }
      resetCursors?: boolean
      targetIds?: string[] | null
    },
  ) => {
    const effectiveLimit = opts?.limit ?? pageSize
    const effectiveFilter = opts?.filter ?? appliedSearch
    const shouldReset = opts?.resetCursors ?? true

    setLoading(true)
    try {
      const [tRes, nRes, rRes] = await Promise.all([api.listTables(), api.listNodes(), api.listRules()])
      const ruleList = rRes.rules || []
      setRules(ruleList)

      const sortedTables = [...(tRes.tables || [])].sort((a, b) => {
        const aScore = findEffectiveRule(ruleList, a.name) ? 0 : 1
        const bScore = findEffectiveRule(ruleList, b.name) ? 0 : 1
        if (aScore !== bScore) return aScore - bScore
        return a.name.localeCompare(b.name)
      })
      setTables(sortedTables)
      const nodeList = nRes.nodes || []
      setNodes(nodeList)

      // Default to querying online nodes so opening the workbench does not block on offline/firewalled nodes.
      let activeIds = opts?.targetIds !== undefined ? opts.targetIds : selectedNodeIds
      if (activeIds === null) {
        const onlineIds = nodeList.filter((n) => resolveNodeStatus(n) === 'online').map((n) => n.id)
        activeIds = onlineIds.length > 0 ? onlineIds : nodeList.map((n) => n.id)
        setSelectedNodeIds(activeIds)
      } else {
        const validSet = new Set(nodeList.map((n) => n.id))
        activeIds = activeIds.filter((id) => validSet.has(id))
      }

      let activeTable = tbl
      if (!activeTable || !sortedTables.some((t) => t.name === activeTable)) {
        activeTable = sortedTables.find((t) => findEffectiveRule(ruleList, t.name))?.name || sortedTables[0]?.name || ''
        if (activeTable) setSelectedTable(activeTable)
      }
      if ((!writeNodeId || !nodeList.some((n) => n.id === writeNodeId)) && nodeList.length > 0) {
        setWriteNodeId(nodeList[nodeList.length - 1].id)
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
            return { id: n.id, data: d, error: '' }
          } catch (err: unknown) {
            return { id: n.id, data: null as WorkbenchData | null, error: (err as Error).message || '查询失败' }
          }
        }),
      )
      const dataMap: Record<string, WorkbenchData> = {}
      const errMap: Record<string, string> = {}
      for (const item of entries) {
        if (item.data) dataMap[item.id] = item.data
        if (item.error) errMap[item.id] = item.error
      }
      setNodeData(dataMap)
      setNodeErrors(errMap)
    } finally {
      setLoading(false)
    }
  }

  useEffect(() => {
    loadAll(selectedTable, { resetCursors: true }).catch(() => {})
  }, [selectedTable])

  const handleApplySearch = (e?: React.FormEvent) => {
    if (e) e.preventDefault()
    const nextFilter = { mode: searchMode, value: searchInput.trim() }
    setAppliedSearch(nextFilter)
    loadAll(selectedTable, { filter: nextFilter, resetCursors: true }).catch(() => {})
  }

  const handleClearSearch = () => {
    setSearchInput('')
    const cleared = { mode: searchMode, value: '' }
    setAppliedSearch(cleared)
    loadAll(selectedTable, { filter: cleared, resetCursors: true }).catch(() => {})
  }

  const handlePageSizeChange = (nextSize: number) => {
    setPageSize(nextSize)
    loadAll(selectedTable, { limit: nextSize, resetCursors: true }).catch(() => {})
  }

  const handleToggleVisibleNode = (nodeId: string) => {
    const current = selectedNodeIds ?? nodes.map((n) => n.id)
    const exists = current.includes(nodeId)
    if (exists && current.length <= 1) {
      notify('至少保留一个显示节点', 'info')
      return
    }
    const next = exists ? current.filter((id) => id !== nodeId) : [...current, nodeId]
    setSelectedNodeIds(next)
    if (!exists && selectedTable) {
      setCursorStackByNode((prev) => ({ ...prev, [nodeId]: [''] }))
      fetchSingleNode(nodeId, selectedTable, '').catch(() => {})
    }
  }

  const handleSelectAllNodes = () => {
    const allIds = nodes.map((n) => n.id)
    setSelectedNodeIds(allIds)
    loadAll(selectedTable, { resetCursors: true, targetIds: allIds }).catch(() => {})
  }

  const handleNextPage = (nodeId: string) => {
    const data = nodeData[nodeId]
    if (!data?.has_more || !data.next_after_pk) return
    const nextCursor = data.next_after_pk
    setCursorStackByNode((prev) => ({
      ...prev,
      [nodeId]: [...(prev[nodeId] || ['']), nextCursor],
    }))
    fetchSingleNode(nodeId, selectedTable, nextCursor).catch(() => {})
  }

  const handlePrevPage = (nodeId: string) => {
    const stack = cursorStackByNode[nodeId] || ['']
    if (stack.length <= 1) return
    const nextStack = stack.slice(0, -1)
    const prevCursor = nextStack[nextStack.length - 1] || ''
    setCursorStackByNode((prev) => ({ ...prev, [nodeId]: nextStack }))
    fetchSingleNode(nodeId, selectedTable, prevCursor).catch(() => {})
  }

  const handleFirstPage = (nodeId: string) => {
    setCursorStackByNode((prev) => ({ ...prev, [nodeId]: [''] }))
    fetchSingleNode(nodeId, selectedTable, '').catch(() => {})
  }

  const currentTableMeta = tables.find((t) => t.name === selectedTable)
  const currentCols = currentTableMeta?.columns || []
  const currentRule = useMemo(() => findEffectiveRule(rules, selectedTable), [rules, selectedTable])

  // Build root node row map for instant cross-node visual drift highlight
  const rootNodeId = nodes.find((n) => n.level === 0)?.id || nodes[0]?.id || ''
  const rootRowsByPK = useMemo(() => {
    const m = new Map<string, Record<string, unknown>>()
    const rd = nodeData[rootNodeId]
    if (!rd) return m
    for (const row of rd.rows) {
      m.set(extractRowPK(row, rd.pk_col), row)
    }
    return m
  }, [nodeData, rootNodeId])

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
    if (!transferTarget || !selectedTable || !transferTarget.targetOwner) return
    setBusy(true)
    try {
      await api.assignRowOwner({
        node_id: transferTarget.sourceNodeId,
        table_name: selectedTable,
        pk_value: transferTarget.pkVal,
        owner_node_id: transferTarget.targetOwner,
        sync: true,
      })
      notify(
        `记录 ${selectedTable}[${transferTarget.pkVal}] 边车归属已调拨至「${displayNodeName(nodeNameMap, transferTarget.targetOwner)}」，已自动触发跨分支撤回与同步（零改动业务表）！`,
        'success',
      )
      setTransferTarget(null)
      await loadAll(selectedTable, { resetCursors: false })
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
    setDrawerTitle(`新增 / 写入记录：${selectedTable}`)
    setDrawerOpen(true)
  }

  const resolveFullRowIfTruncated = async (
    nodeId: string,
    row: Record<string, unknown>,
    pkVal: string,
    truncated?: boolean,
  ): Promise<Record<string, unknown>> => {
    if (!truncated) return row
    const key = `${nodeId}:${pkVal}`
    setRowBusyKey(key)
    try {
      const full = await api.workbenchGetRow(nodeId, selectedTable, pkVal)
      return full || row
    } catch (err: unknown) {
      notify(`加载完整记录失败，暂显示预览值：${(err as Error).message}`, 'warning')
      return row
    } finally {
      setRowBusyKey(null)
    }
  }

  const openInspectRowModal = async (
    n: TopologyNode,
    data: WorkbenchData,
    row: Record<string, unknown>,
    pkVal: string,
  ) => {
    const fullRow = await resolveFullRowIfTruncated(n.id, row, pkVal, data.truncated_cols)
    setInspectRow({
      title: `${n.name} · ${selectedTable}[${pkVal}]`,
      subtitle: `主键列：${data.pk_col}${data.truncated_cols ? ' · 已按主键拉取未截断完整内容' : ''}`,
      data: fullRow,
    })
  }

  const openEditRowDrawer = async (
    nodeId: string,
    cols: string[],
    row: Record<string, unknown>,
    pkVal: string,
    truncated?: boolean,
  ) => {
    const fullRow = await resolveFullRowIfTruncated(nodeId, row, pkVal, truncated)
    setWriteNodeId(nodeId)
    const vals: Record<string, string> = {}
    const types: Record<string, string> = {}
    const nulls: Record<string, boolean> = {}
    for (const k of cols) {
      const v = fullRow[k]
      if (v === null || v === undefined) {
        vals[k] = ''
        nulls[k] = true
        types[k] = 'null'
      } else {
        vals[k] = String(v)
        nulls[k] = false
        types[k] = typeof v
      }
    }
    setFormValues(vals)
    setNullCols(nulls)
    setSourceRowTypes(types)
    setDrawerTitle(`编辑记录：${selectedTable}[${pkVal}]`)
    setDrawerOpen(true)
  }

  const handleWrite = async (e: React.FormEvent) => {
    e.preventDefault()
    setBusy(true)
    try {
      const knownNumeric = new Set(['amount', 'unit_price', 'metric_value', 'id', 'site_id', 'qty', 'price', 'count'])
      const payload: Record<string, unknown> = {}
      for (const col of currentCols) {
        if (nullCols[col]) {
          payload[col] = null
          continue
        }
        const raw = formValues[col] ?? ''
        const origType = sourceRowTypes[col]
        if (origType === 'number' || (knownNumeric.has(col) && origType !== 'string')) {
          payload[col] = raw !== '' && !Number.isNaN(Number(raw)) ? Number(raw) : raw
        } else if (origType === 'boolean') {
          payload[col] = raw === 'true' || raw === '1'
        } else {
          payload[col] = raw
        }
      }
      await api.workbenchUpsert(writeNodeId, selectedTable, payload, true)
      notify(
        `已向「${displayNodeName(nodeNameMap, writeNodeId)}」写入表 ${selectedTable}，并触发跨级同步！`,
        'success',
      )
      setDrawerOpen(false)
      await loadAll(selectedTable)
      onRefresh()
    } catch (err: unknown) {
      notify(`写入失败：${(err as Error).message}`, 'error')
    } finally {
      setBusy(false)
    }
  }

  const requestDelete = (nodeId: string, pk: string) => {
    const nodeName = displayNodeName(nodeNameMap, nodeId)
    setConfirmState({
      options: {
        title: `删除数据行 ${selectedTable}[${pk}]`,
        message: (
          <>
            确定要从节点 <strong>{nodeName}</strong> 删除表 <code>{selectedTable}</code> 主键为 <code>{pk}</code> 的记录吗？
            <div style={{ marginTop: 8, fontSize: 12.5, color: '#64748b' }}>
              若该表已开启同步，删除事件会自动同步至关联的上/下级服务器数据库。
            </div>
          </>
        ),
        confirmText: '确认删除',
        tone: 'danger',
      },
      action: async () => {
        setBusy(true)
        try {
          await api.workbenchDelete(nodeId, selectedTable, pk, true)
          notify(`已从「${nodeName}」删除 ${selectedTable}[${pk}]，删除事件已同步！`, 'success')
          await loadAll(selectedTable)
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
        setSelectedTable('biz_work_orders')
        notify('已模拟集团修改状态 + 站级离线修改备注的并发冲突，字段无损合并已自动完成！', 'success')
      } else {
        setSelectedTable('biz_finance_audit')
        notify('已模拟集团与站级并发修改财务金额，已进入人工仲裁队列！', 'warning')
        onNavigate('conflicts')
      }
      await loadAll(scenario === 'field_merge_order' ? 'biz_work_orders' : 'biz_finance_audit')
      onRefresh()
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
    if (!rootNodeId || nodeId === rootNodeId) return false
    const rootRow = rootRowsByPK.get(pkVal)
    if (!rootRow) return true
    for (const c of cols) {
      if (excludeColSet.has(c)) continue
      if (String(row[c] ?? '') !== String(rootRow[c] ?? '')) return true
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
      <div className={effectiveLayoutMode === 'single' ? 'wb-grid-single' : 'grid-2'}>
        {visibleNodeList.map((n) => {
          const data = nodeData[n.id]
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
                  <Database size={15} color={n.level === 0 ? '#2563eb' : n.level === 1 ? '#7c3aed' : '#059669'} />
                  <span>{n.name}</span>
                  <span className={`badge ${levelBadgeClass(n.level)}`}>{levelLabel(n.level)}</span>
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
                                <span style={{ color: '#2563eb', fontSize: 10, marginLeft: 3 }}>PK</span>
                              )}
                            </th>
                          ))}
                          {showOwnerCol && (
                            <th title="由 TreeSync 管理的记录归属节点（零侵入业务表）">归属节点</th>
                          )}
                          <th className="wb-col-actions">操作</th>
                        </tr>
                      </thead>
                      <tbody>
                        {errMsg ? (
                          <tr>
                            <td colSpan={totalColSpan} style={{ textAlign: 'center', color: '#dc2626', padding: 18, fontSize: 12.5, whiteSpace: 'normal' }}>
                              查询节点数据失败：{errMsg}
                              {appliedSearch.mode === 'keyword' && activeSearchVal && (
                                <div style={{ color: '#64748b', marginTop: 4, fontSize: 11.5 }}>
                                  提示：大表全列关键字检索超过 5 秒会自动中止以保护数据库，建议切换为「按主键精查 (索引)」。
                                </div>
                              )}
                            </td>
                          </tr>
                        ) : !data || rows.length === 0 ? (
                          <tr>
                            <td colSpan={totalColSpan} style={{ textAlign: 'center', color: '#94a3b8', padding: 18, whiteSpace: 'normal' }}>
                              {isCardLoading
                                ? '正在查询当前页...'
                                : activeSearchVal
                                  ? `当前节点未匹配到${appliedSearch.mode === 'pk' ? `主键为「${activeSearchVal}」` : `包含「${activeSearchVal}」`}的记录`
                                  : '该节点数据库中暂无此表数据（受归属隔离或行过滤规则保护）'}
                            </td>
                          </tr>
                        ) : (
                          rows.map((row, idx) => {
                            const pkVal = extractRowPK(row, data.pk_col) || String(idx)
                            const isDiff = wbActionsRef.current.rowDiffersFromRoot(n.id, row, pkVal, cols)
                            const isRowBusy = rowBusyKey === `${n.id}:${pkVal}`
                            const rowOwner = data.row_owners?.[pkVal] || ''
                            return (
                              <tr key={pkVal} className={isDiff ? 'row-diff-highlight' : ''}>
                                {visibleCols.map((c) => {
                                  const rawVal = row[c]
                                  const isNull = rawVal === null || rawVal === undefined
                                  const textVal = isNull ? '' : String(rawVal)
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
                                      <span style={{ color: '#94a3b8', fontSize: 11.5 }}>-</span>
                                    )}
                                  </td>
                                )}
                                <td className="wb-col-actions">
                                  <div className="wb-actions-group">
                                    <button
                                      className="btn btn-sm"
                                      title="查看完整行 JSON"
                                      disabled={isRowBusy}
                                      onClick={() => wbActionsRef.current.openInspectRowModal(n, data, row, pkVal)}
                                    >
                                      <Code2 size={11} />
                                    </button>
                                    {canTransferOwner && (
                                      <button
                                        className="btn btn-sm"
                                        title="在 TreeSync 边车内在线调拨该行归属节点（零修改业务表，自动撤回旧分支并同步至新分支）"
                                        disabled={busy || isRowBusy}
                                        onClick={() =>
                                          wbActionsRef.current.setTransferTarget({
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
                                    <button
                                      className="btn btn-sm"
                                      title="在侧边抽屉中编辑此行"
                                      disabled={isRowBusy}
                                      onClick={() =>
                                        wbActionsRef.current.openEditRowDrawer(n.id, data.columns, row, pkVal, data.truncated_cols)
                                      }
                                    >
                                      <Edit3 size={11} /> 编辑
                                    </button>
                                    <button
                                      className="btn btn-sm btn-danger"
                                      title="删除此行并触发同步删除"
                                      disabled={busy || isRowBusy}
                                      onClick={() => wbActionsRef.current.requestDelete(n.id, pkVal)}
                                    >
                                      <Trash2 size={11} />
                                    </button>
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
                        borderTop: '1px solid #f1f5f9',
                        background: '#f8fafc',
                        fontSize: 12,
                        color: '#475569',
                      }}
                    >
                      <span>
                        第 <strong>{pageNum}</strong> 页 · 每页 {data?.limit || pageSize} 行
                        {data?.next_after_pk ? (
                          <span style={{ color: '#94a3b8', marginLeft: 8 }}>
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
      busy,
      rowBusyKey,
    ],
  )

  return (
    <div>
      {/* Compact Sticky-like Control Bar */}
      <div className="card" style={{ marginBottom: 16 }}>
        <div className="card-header">
          <div className="card-title">
            <Zap size={17} color="#d97706" />
            <span>多节点实时数据工作台</span>
            {currentRule ? (
              <span className="badge badge-green">
                已同步 · {scopeLabel(currentRule.scope_type)}
                {currentRule.owner_column ? ` (${currentRule.owner_column})` : ''}
              </span>
            ) : (
              <span className="badge badge-slate">仅本地未同步</span>
            )}
          </div>
          <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap' }}>
            {isDemoCluster && (
              <>
                <button className="btn btn-sm btn-success" disabled={busy} onClick={() => handleSimConflict('field_merge_order')}>
                  <GitMerge size={13} /> 演练字段无损合并
                </button>
                <button className="btn btn-sm btn-warning" disabled={busy} onClick={() => handleSimConflict('manual_finance')}>
                  <ShieldAlert size={13} /> 演练高敏人工仲裁
                </button>
                <button className="btn btn-sm btn-danger" disabled={busy} onClick={handleInjectDrift}>
                  <Play size={13} /> 注入漂移测试对账
                </button>
              </>
            )}
          </div>
        </div>
        <div className="card-body" style={{ padding: '14px 18px' }}>
          <div style={{ display: 'flex', gap: 10, flexWrap: 'wrap', alignItems: 'center', justifyContent: 'space-between' }}>
            <form
              onSubmit={handleApplySearch}
              style={{ display: 'flex', gap: 8, flexWrap: 'wrap', alignItems: 'center' }}
            >
              <select
                className="select"
                style={{ minWidth: 230 }}
                value={selectedTable}
                onChange={(e) => {
                  setSearchInput('')
                  setAppliedSearch({ mode: searchMode, value: '' })
                  setSelectedTable(e.target.value)
                }}
              >
                {tableSelectOptions}
              </select>

              <select
                className="select"
                style={{ width: 152 }}
                value={searchMode}
                onChange={(e) => setSearchMode(e.target.value as SearchMode)}
                title="大表推荐使用「按主键精查」直走主键索引；「关键字检索」将在各节点数据库服务端执行筛选"
              >
                <option value="keyword">服务端关键字</option>
                <option value="pk">按主键精查 (索引)</option>
              </select>

              <div className="search-box" style={{ minWidth: 230 }}>
                <Search size={14} />
                <input
                  placeholder={
                    searchMode === 'pk'
                      ? '输入主键值（复合主键用 | 分隔）回车查询...'
                      : '服务端关键字检索，按回车查询...'
                  }
                  value={searchInput}
                  onChange={(e) => setSearchInput(e.target.value)}
                />
                {searchInput && (
                  <button
                    type="button"
                    onClick={handleClearSearch}
                    title="清空检索条件"
                    style={{
                      background: 'transparent',
                      border: 'none',
                      cursor: 'pointer',
                      color: '#94a3b8',
                      padding: 0,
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

              <select
                className="select"
                style={{ width: 108 }}
                value={pageSize}
                onChange={(e) => handlePageSizeChange(Number(e.target.value))}
                title="每节点单页加载行数（采用主键游标分页，大表不卡顿）"
              >
                {PAGE_SIZE_OPTIONS.map((sz) => (
                  <option key={sz} value={sz}>
                    {sz} 行 / 页
                  </option>
                ))}
              </select>
            </form>

            <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap', alignItems: 'center' }}>
              <div className="wb-layout-toggle" role="group" aria-label="节点列表排版切换">
                <button
                  type="button"
                  className={layoutMode === 'single' ? 'active' : ''}
                  onClick={() => handleChangeLayoutMode('single')}
                  title="每行展示 1 个节点全宽数据表，适合字段较多的业务表完整浏览"
                >
                  <LayoutList size={13} /> 单列宽表
                </button>
                <button
                  type="button"
                  className={layoutMode === 'double' ? 'active' : ''}
                  onClick={() => handleChangeLayoutMode('double')}
                  title="每行并排展示 2 个节点数据表，支持横向滚动与右侧固定操作列"
                >
                  <LayoutGrid size={13} /> 双列对比
                </button>
              </div>
              <button className="btn btn-sm" onClick={() => setShowAllCols((v) => !v)}>
                <Columns size={13} /> {showAllCols ? '精简列 (前 6 列)' : `全部列 (${currentCols.length})`}
              </button>
              <button className="btn btn-sm" disabled={loading} onClick={() => loadAll(selectedTable, { resetCursors: false })}>
                <RefreshCw size={13} className={loading ? 'spin' : ''} /> {loading ? '查询中...' : '刷新已选节点'}
              </button>
              <button className="btn btn-primary btn-sm" onClick={openNewRowDrawer} disabled={!selectedTable}>
                <Plus size={14} /> 新增 / 写入记录
              </button>
            </div>
          </div>

          {/* Node selector pills (avoid querying unneeded or offline nodes on large tables) */}
          {nodes.length > 0 && (
            <div style={{ display: 'flex', alignItems: 'center', gap: 6, flexWrap: 'wrap', marginTop: 10 }}>
              <span style={{ fontSize: 12, color: '#64748b' }}>显示节点 ({visibleNodeList.length}/{nodes.length})：</span>
              {nodes.map((n) => {
                const checked = !selectedNodeIds || selectedNodeIds.includes(n.id)
                const st = resolveNodeStatus(n)
                return (
                  <button
                    key={n.id}
                    type="button"
                    className={`btn btn-sm ${checked ? 'btn-primary' : ''}`}
                    style={{
                      padding: '2px 9px',
                      fontSize: 11.5,
                      opacity: st === 'online' ? 1 : 0.78,
                    }}
                    onClick={() => handleToggleVisibleNode(n.id)}
                    title={`${n.name}（${nodeStatusLabel(st)}）— 点击${checked ? '隐藏并停止查询' : '显示并加载'}`}
                  >
                    {n.name}
                    {st !== 'online' ? ` · ${nodeStatusLabel(st, true)}` : ''}
                  </button>
                )
              })}
              {selectedNodeIds && selectedNodeIds.length < nodes.length && (
                <button
                  type="button"
                  className="btn btn-sm"
                  style={{ padding: '2px 8px', fontSize: 11.5 }}
                  onClick={handleSelectAllNodes}
                >
                  全部显示
                </button>
              )}
            </div>
          )}

          {currentRule && (
            <div style={{ fontSize: 12, color: '#475569', marginTop: 8 }}>
              规则摘要：主键 <code className="mono">{currentRule.primary_key || currentTableMeta?.primary_keys?.join(',') || '自动'}</code>
              {currentRule.exclude_columns && currentRule.exclude_columns.length > 0
                ? ` · 排除列：${currentRule.exclude_columns.join('、')}`
                : ''}
              {currentRule.row_filters && currentRule.row_filters.length > 0
                ? ` · 行过滤：${currentRule.row_filters.map((f) => `${f.column} ${filterOpLabel(f.op)} ${String(f.value)}`).join(' 且 ')}`
                : ''}
              {' · '}
              <span>主键游标分页（走主键索引，百万级表建议切换「按主键精查」）</span>
              {' · '}
              <span style={{ color: '#b45309' }}>浅黄高亮行表示与集团主库当前页存在差异</span>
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
        onClose={() => setDrawerOpen(false)}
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
            <select
              className="select"
              value={writeNodeId}
              onChange={(e) => setWriteNodeId(e.target.value)}
            >
              {nodes.map((n) => (
                <option key={n.id} value={n.id}>
                  {levelLabel(n.level)} · {n.name}（{nodeStatusLabel(resolveNodeStatus(n), true)}）
                </option>
              ))}
            </select>
          </div>

          <div className="form-grid">
            {currentCols.map((col) => {
              const isNull = !!nullCols[col]
              return (
                <div className="field" key={col}>
                  <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: 6 }}>
                    <label style={{ marginBottom: 0 }}>
                      {col}
                      {excludeColSet.has(col) && (
                        <span style={{ color: '#d97706', fontWeight: 400, marginLeft: 4 }}>（本地排除列）</span>
                      )}
                    </label>
                    <label
                      style={{
                        display: 'inline-flex',
                        alignItems: 'center',
                        gap: 4,
                        fontSize: 11,
                        fontWeight: 500,
                        color: isNull ? '#2563eb' : '#64748b',
                        cursor: 'pointer',
                        marginBottom: 0,
                      }}
                    >
                      <input
                        type="checkbox"
                        checked={isNull}
                        onChange={(e) => setNullCols((prev) => ({ ...prev, [col]: e.target.checked }))}
                      />
                      NULL
                    </label>
                  </div>
                  <input
                    className="input"
                    disabled={isNull}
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
        onClose={() => setTransferTarget(null)}
        title="在线调拨记录归属节点（零侵入业务表）"
        subtitle={
          transferTarget
            ? `${selectedTable}[${transferTarget.pkVal}] · 当前归属：${displayNodeName(nodeNameMap, transferTarget.currentOwner)}`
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
                background: '#f0f9ff',
                border: '1px solid #bae6fd',
                borderRadius: 6,
                fontSize: 12.5,
                color: '#0369a1',
                lineHeight: 1.6,
              }}
            >
              此操作仅更新 TreeSync 边车表 <code>_sync_row_meta.owner_node_id</code>，<strong>不改动业务表任何字段</strong>。确认后，原归属分支会自动撤回该行，新归属分支及其所有上级会自动收到该行。
            </div>
            <div className="field">
              <label>选择新的归属节点 *</label>
              <select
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
              </select>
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
