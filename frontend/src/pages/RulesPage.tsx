import React, { useEffect, useMemo, useRef, useState } from 'react'
import {
  Check,
  Database,
  Download,
  Edit3,
  Globe,
  HelpCircle,
  Layers,
  Network,
  Plus,
  Radar,
  RefreshCw,
  Save,
  Search,
  Shield,
  Sliders,
  Trash2,
} from 'lucide-react'
import {
  api,
  APIError,
  ClusterOverview,
  GraphOverview,
  GraphStateResponse,
  RuleImpactPreview,
  ConfigPublishResult,
  OwnerMode,
  SchemaDiscoveryReport,
  SyncRule,
  TableMeta,
  TopologyNode,
} from '../api/client'
import { Navigate } from '../utils/navigation'
import { FieldHelp } from '../components/FieldHelp'
import { RULE_FIELD_HELP } from '../components/RuleFieldHelp'
import { HoverTip } from '../components/HoverTip'
import { LoadingBanner, Spinner, TableSkeleton } from '../components/Loading'
import { ConfirmDialog, ConfirmOptions, Drawer, Modal } from '../components/Modal'
import { ConfigPublishBanner, formatPublishToast } from '../components/ConfigPublishBanner'
import { RulePublishReview } from '../components/RulePublishReview'
import { Pagination } from '../components/Pagination'
import { ThemeSelect } from '../components/ThemeSelect'

const BootstrapDialog = React.lazy(() =>
  import('../components/BootstrapDialog').then((m) => ({ default: m.BootstrapDialog })),
)
import {
  buildNodeNameMap,
  CONFLICT_STRATEGY_LABELS,
  conflictStrategyLabel,
  DIAL_DIRECTION_LABELS,
  directionLabel,
  displayNodeName,
  EDGE_SYNC_MODE_LABELS,
  filterOpLabel,
  isWildcardPattern,
  levelLabel,
  nodeStatusLabel,
  resolveNodeStatus,
  ToastType,
} from '../utils/labels'

interface Props {
  overview?: ClusterOverview | null
  canWrite?: boolean
  onRefresh: () => void
  onNavigate?: Navigate
  notify: (msg: string, type?: ToastType) => void
}

const resolveRuleOwnerMode = (r: SyncRule): OwnerMode => {
  if (r.owner_mode === 'AUTO_ORIGIN' || r.owner_mode === 'LOOKUP' || r.owner_mode === 'COLUMN') {
    return r.owner_mode
  }
  if (r.owner_lookup?.table) return 'LOOKUP'
  if (r.owner_column) return 'COLUMN'
  return 'AUTO_ORIGIN'
}

const EMPTY_RULE: SyncRule = {
  id: '',
  name: '',
  table_name: '',
  exclude_tables: [],
  enabled: true,
  primary_key: 'id',
  scope_type: 'SUBTREE_ROUTED',
  owner_mode: 'AUTO_ORIGIN',
  owner_column: '',
  owner_mapping: {},
  cascade_to_descendants: false,
  direction: 'BIDIRECTIONAL',
  include_columns: [],
  exclude_columns: [],
  row_filters: [],
  conflict_strategy: 'FIELD_MERGE',
  schema_mismatch_policy: 'IGNORE_EXTRA_COLS',
  sync_ddl: false,
  auto_discover: false,
  description: '',
}

const RULE_SCENARIOS: { name: string; description: string; defaults: Partial<SyncRule> }[] = [
  { name: '全局字典下发', description: '上级维护字典、参数，下级接收更新。',
    defaults: { scope_type: 'BROADCAST', direction: 'DOWN_ONLY', conflict_strategy: 'HIGHER_LEVEL_WINS' } },
  { name: '下级业务汇聚', description: '各下级节点录入数据，按写入节点归属向上汇总。',
    defaults: { scope_type: 'SUBTREE_ROUTED', direction: 'UP_ONLY', owner_mode: 'AUTO_ORIGIN' } },
  { name: '按归属双向协作', description: '上下级节点都可编辑，需指定业务表中的归属列。',
    defaults: { scope_type: 'SUBTREE_ROUTED', direction: 'BIDIRECTIONAL', owner_mode: 'COLUMN' } },
  { name: '自定义', description: '从完整设置开始，可自定义路由、过滤和结构同步。',
    defaults: {} },
]

const UNARY_FILTER_OPS = new Set(['is_null', 'is_not_null'])

function areRulesPagePropsEqual(prev: Props, next: Props): boolean {
  if (
    prev.onRefresh !== next.onRefresh ||
    prev.onNavigate !== next.onNavigate ||
    prev.notify !== next.notify ||
    prev.canWrite !== next.canWrite ||
    prev.overview?.mode !== next.overview?.mode ||
    prev.overview?.config_version !== next.overview?.config_version
  ) {
    return false
  }
  const pNodes = prev.overview?.nodes
  const nNodes = next.overview?.nodes
  if (pNodes === nNodes) return true
  if (!pNodes || !nNodes || pNodes.length !== nNodes.length) return false
  for (let i = 0; i < pNodes.length; i++) {
    const a = pNodes[i]
    const b = nNodes[i]
    if (
      a.node_id !== b.node_id ||
      a.online !== b.online ||
      a.configured_online !== b.configured_online ||
      a.reachable !== b.reachable ||
      a.status !== b.status
    ) {
      return false
    }
  }
  return true
}

export const RulesPage: React.FC<Props> = React.memo(({ overview, canWrite = true, onRefresh, onNavigate, notify }) => {
  const [graphOverview, setGraphOverview] = useState<GraphOverview | null>(null)
  const [graphState, setGraphState] = useState<GraphStateResponse | null>(null)
  const isGraphMode = overview?.mode === 'graph' || graphState?.mode === 'graph' || graphOverview?.mode === 'graph'
  const [rules, setRules] = useState<SyncRule[]>([])
  const [dataSeq, setDataSeq] = useState(0)
  const [rulesVersion, setRulesVersion] = useState<number>(0)
  const [tables, setTables] = useState<TableMeta[]>([])
  const [nodes, setNodes] = useState<TopologyNode[]>([])
  const [loading, setLoading] = useState(true)
  const [search, setSearch] = useState('')
  const [statusFilter, setStatusFilter] = useState<'ALL' | 'ENABLED' | 'DISABLED'>('ALL')
  const [rulesPage, setRulesPage] = useState(1)
  const [rulesPageSize, setRulesPageSize] = useState(20)
  const [showTableCoverage, setShowTableCoverage] = useState(false)
  const [coverageSearch, setCoverageSearch] = useState('')
  const [coverageFilter, setCoverageFilter] = useState<'ALL' | 'COVERED' | 'UNCOVERED' | 'NO_PK'>('ALL')
  const [coverageShowAll, setCoverageShowAll] = useState(false)

  // Slide-over Rule Editor state
  const [scenario, setScenario] = useState<{ table?: TableMeta } | null>(null)
  const [preset, setPreset] = useState('')
  const [review, setReview] = useState<{ payload: SyncRule; preview: RuleImpactPreview } | null>(null)
  const [reviewError, setReviewError] = useState('')
  const reviewPending = useRef(false)
  const editBase = useRef<{ original: SyncRule; version: number } | null>(null)
  const [editing, setEditing] = useState<SyncRule | null>(null)
  const [editorMode, setEditorMode] = useState<'single' | 'wildcard'>('single')
  const [excludeTablesText, setExcludeTablesText] = useState('')
  const [excludeColsText, setExcludeColsText] = useState('')
  const [includeColsText, setIncludeColsText] = useState('')
  const [mapKey, setMapKey] = useState('')
  const [mapNodeId, setMapNodeId] = useState('')
  const [filterCol, setFilterCol] = useState('')
  const [filterOp, setFilterOp] = useState('!=')
  const [filterVal, setFilterVal] = useState('')

  // Snapshot Modal state
  const [snapshotRule, setSnapshotRule] = useState<SyncRule | null>(null)

  // Schema Discovery Modal state
  const [discoveryReports, setDiscoveryReports] = useState<SchemaDiscoveryReport[] | null>(null)
  const [discovering, setDiscovering] = useState(false)

  // Confirm Dialog state
  const [confirmState, setConfirmState] = useState<{
    options: ConfirmOptions
    action: () => Promise<void>
  } | null>(null)
  const [busy, setBusy] = useState(false)
  const [publishReport, setPublishReport] = useState<ConfigPublishResult | null>(null)
  const [retryingPublish, setRetryingPublish] = useState(false)

  const enrichedNodes = useMemo(() => {
    if (!overview?.nodes?.length) return nodes
    const liveMap = new Map(overview.nodes.map((st) => [st.node_id, st]))
    return nodes.map((n) => {
      const live = liveMap.get(n.id)
      if (!live) return n
      return {
        ...n,
        online: live.online,
        configured_online: live.configured_online ?? n.configured_online,
        reachable: live.reachable ?? live.online,
        status: live.status ?? n.status,
      }
    })
  }, [nodes, overview])

  const nodeNameMap = useMemo(() => buildNodeNameMap(enrichedNodes), [enrichedNodes])
  const childNodes = useMemo(() => enrichedNodes.filter((n) => n.level > 0), [enrichedNodes])

  const [discoveryErrors, setDiscoveryErrors] = useState<Record<string, string>>({})
  const loadSeqRef = useRef(0)
  useEffect(() => {
    return () => {
      loadSeqRef.current += 1
    }
  }, [])

  const load = async () => {
    const seq = ++loadSeqRef.current
    setLoading(true)
    const knownGraph = overview?.mode === 'graph'
    const knownTree = overview?.mode === 'tree'
    try {
      const [r, t, n, pub, gov, gst] = await Promise.all([
        knownGraph ? Promise.resolve({ version: 0, rules: [] as SyncRule[] }) : api.listRules(),
        knownGraph ? Promise.resolve({ tables: [] as TableMeta[] }) : api.listTables(),
        api.listNodes(),
        api.configPublishStatus().catch(() => ({ publish: null })),
        knownTree ? Promise.resolve(null) : api.graphOverview().catch(() => null),
        knownTree ? Promise.resolve(null) : api.graphState().catch(() => null),
      ])
      if (seq !== loadSeqRef.current) return
      setRules(r.rules || [])
      setRulesVersion(typeof r.version === 'number' ? r.version : 0)
      setTables(t.tables || [])
      const nodeList = n.nodes || []
      setNodes(nodeList)
      if (gov) setGraphOverview(gov)
      if (gst) setGraphState(gst)
      setDataSeq((seqNum) => seqNum + 1)
      if (pub.publish) setPublishReport(pub.publish)
      if (!mapNodeId && nodeList.length > 0) {
        setMapNodeId(nodeList[nodeList.length - 1].id)
      }
    } catch (e: unknown) {
      if (seq === loadSeqRef.current) {
        notify(`加载同步规则失败：${(e as Error).message}`, 'error')
      }
    } finally {
      if (seq === loadSeqRef.current) setLoading(false)
    }
  }

  const notifyPublishOutcome = (baseMsg: string, pub?: ConfigPublishResult) => {
    if (pub) setPublishReport(pub)
    const outcome = formatPublishToast(baseMsg, pub)
    notify(outcome.msg, outcome.type)
  }

  const handleRetryPublish = async () => {
    setRetryingPublish(true)
    try {
      const res = await api.syncConfig()
      if (res.publish) {
        notifyPublishOutcome(`已重试下发配置 v${res.config_version}`, res.publish)
      } else {
        notify(`配置 v${res.config_version} 重试下发完成`, 'success')
      }
      onRefresh()
    } catch (e: unknown) {
      notify(`重试下发配置失败：${(e as Error).message}`, 'error')
    } finally {
      setRetryingPublish(false)
    }
  }

  useEffect(() => {
    void load()
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [overview?.config_version])

  const filteredRules = useMemo(() => {
    const q = search.trim().toLowerCase()
    return rules.filter((r) => {
      if (statusFilter === 'ENABLED' && !r.enabled) return false
      if (statusFilter === 'DISABLED' && r.enabled) return false
      if (!q) return true
      return (
        r.table_name.toLowerCase().includes(q) ||
        (r.name || '').toLowerCase().includes(q) ||
        (r.owner_column || '').toLowerCase().includes(q) ||
        (r.owner_lookup?.table || '').toLowerCase().includes(q)
      )
    })
  }, [rules, search, statusFilter])

  const safeRulesPage = Math.min(rulesPage, Math.max(1, Math.ceil(filteredRules.length / rulesPageSize)))
  const pagedRules = useMemo(
    () => filteredRules.slice((safeRulesPage - 1) * rulesPageSize, safeRulesPage * rulesPageSize),
    [filteredRules, safeRulesPage, rulesPageSize],
  )

  const filteredCoverageTables = useMemo(() => {
    const q = coverageSearch.trim().toLowerCase()
    return tables.filter((t) => {
      const hasPK = (t.primary_keys?.length || 0) > 0
      const synced = !!t.matched_rule_id
      if (coverageFilter === 'COVERED' && (!hasPK || !synced)) return false
      if (coverageFilter === 'UNCOVERED' && (!hasPK || synced)) return false
      if (coverageFilter === 'NO_PK' && hasPK) return false
      if (!q) return true
      return t.name.toLowerCase().includes(q)
    })
  }, [tables, coverageSearch, coverageFilter])

  const editingTableMeta = useMemo(
    () => (editing ? tables.find((t) => t.name === editing.table_name) : undefined),
    [editing, tables],
  )
  const lookupTableMeta = useMemo(
    () => (editing?.owner_lookup?.table ? tables.find((t) => t.name === editing.owner_lookup?.table) : undefined),
    [editing?.owner_lookup?.table, tables],
  )

  const openEditor = (r: SyncRule, mode?: 'single' | 'wildcard', initialPreset = '') => {
    setScenario(null)
    setPreset(initialPreset)
    setReview(null)
    setReviewError('')
    editBase.current = r.id ? { original: r, version: rulesVersion } : null
    const inferredMode = mode || (isWildcardPattern(r.table_name) ? 'wildcard' : 'single')
    setEditorMode(inferredMode)
    setEditing({
      ...r,
      owner_mode: r.scope_type === 'SUBTREE_ROUTED' ? resolveRuleOwnerMode(r) : undefined,
      owner_lookup: r.owner_lookup ? { ...r.owner_lookup } : undefined,
      owner_mapping: { ...(r.owner_mapping || {}) },
      row_filters: [...(r.row_filters || [])],
      include_columns: [...(r.include_columns || [])],
      exclude_columns: [...(r.exclude_columns || [])],
      exclude_tables: [...(r.exclude_tables || [])],
    })
    setExcludeTablesText((r.exclude_tables || []).join(', '))
    setExcludeColsText((r.exclude_columns || []).join(', '))
    setIncludeColsText((r.include_columns || []).join(', '))
    setFilterCol('')
    setFilterVal('')
    setMapKey('')
  }

  const openWholeDBPreset = () => {
    openEditor(
      {
        ...EMPTY_RULE,
        name: '整库通配同步',
        table_name: '*',
        exclude_tables: ['tmp_*', 'sys_audit_log'],
        primary_key: '',
        scope_type: 'BROADCAST',
        direction: 'BIDIRECTIONAL',
        conflict_strategy: 'FIELD_MERGE',
        sync_ddl: true,
        auto_discover: true,
      },
      'wildcard',
      '整库通配同步',
    )
  }

  const handleToggleEnabled = (r: SyncRule) => {
    openEditor(r)
    const base = { original: r, version: rulesVersion }
    const payload = { ...r, enabled: !r.enabled }
    setEditing(payload)
    void startReview(payload, base)
  }

  const requestDeleteRule = (r: SyncRule) => {
    setConfirmState({
      options: {
        title: `删除同步规则「${r.table_name}」`,
        message: (
          <>
            确定要删除规则 <strong>{r.name || r.table_name}</strong>（匹配表 <code>{r.table_name}</code>）吗？
            <div style={{ marginTop: 8, fontSize: 12.5, color: 'var(--text-muted)' }}>
              删除后将停止对应同步并自动清理托管触发器，不会删除业务表已有数据。
            </div>
          </>
        ),
        confirmText: '确认删除规则',
        tone: 'danger',
      },
      action: async () => {
        setBusy(true)
        try {
          const res = await api.deleteRule(r.id)
          notifyPublishOutcome(`已删除规则「${r.table_name}」`, res.publish)
          if (editing?.id === r.id) setEditing(null)
          await load()
          onRefresh()
        } catch (e: unknown) {
          notify(`删除规则失败：${(e as Error).message}`, 'error')
        } finally {
          setBusy(false)
        }
      },
    })
  }

  const handlePreview = () => {
    if (!editing) return
    if (!editing.table_name.trim()) {
      notify(editorMode === 'wildcard' ? '请填写表名通配符（如 * 或 biz_*）' : '请先选择需要同步的业务表', 'warning')
      return
    }
    const mode = editing.scope_type === 'SUBTREE_ROUTED' ? resolveRuleOwnerMode(editing) : undefined
    if (editing.scope_type === 'SUBTREE_ROUTED' && mode === 'LOOKUP') {
      if (!editing.owner_column?.trim()) {
        notify('「按维度表动态查表路由」需要选择业务表关联外键列（如 site_id）', 'warning')
        return
      }
      if (
        !editing.owner_lookup?.table?.trim() ||
        !editing.owner_lookup?.key_column?.trim() ||
        !editing.owner_lookup?.value_column?.trim()
      ) {
        notify('请完整填写维度表名、维度表匹配键列与归属码列', 'warning')
        return
      }
    }
    if (mode === 'COLUMN' && !editing.owner_column?.trim()) {
      notify('请选择业务表的归属列，再预览发布影响。', 'warning')
      return
    }
    const splitList = (raw: string) =>
      raw
        .split(/[,，\n]/)
        .map((s) => s.trim())
        .filter(Boolean)
    const excludeCols = splitList(excludeColsText)
    const includeCols = splitList(includeColsText)
    const excludeTables = editorMode === 'wildcard' ? splitList(excludeTablesText) : []
    const payload: SyncRule = {
      ...editing,
      table_name: editing.table_name.trim(),
      primary_key: editing.primary_key.trim(),
      owner_mode: mode,
      owner_column:
        editing.scope_type === 'SUBTREE_ROUTED' && mode !== 'AUTO_ORIGIN'
          ? (editing.owner_column || '').trim()
          : '',
      owner_mapping:
        editing.scope_type === 'SUBTREE_ROUTED' && mode !== 'AUTO_ORIGIN'
          ? editing.owner_mapping
          : {},
      owner_lookup:
        editing.scope_type === 'SUBTREE_ROUTED' && mode === 'LOOKUP' && editing.owner_lookup
          ? {
              table: editing.owner_lookup.table.trim(),
              key_column: editing.owner_lookup.key_column.trim(),
              value_column: editing.owner_lookup.value_column.trim(),
              cache_ttl_sec: editing.owner_lookup.cache_ttl_sec || 60,
            }
          : undefined,
      exclude_tables: excludeTables,
      include_columns: includeCols,
      exclude_columns: excludeCols,
    }
    void startReview(payload, editBase.current)
  }

  const startReview = async (payload: SyncRule, base: typeof editBase.current) => {
    if (reviewPending.current) return
    reviewPending.current = true
    setBusy(true)
    setReviewError('')
    try {
      const preview = await api.previewRule(payload)
      if (!(preview.config_version > 0)) throw new Error('预览缺少有效的配置版本。')
      if (base && preview.config_version !== base.version) {
        const latest = await api.listRules()
        const original = latest.rules.find((r) => r.id === base.original.id)
        if (latest.version !== preview.config_version || JSON.stringify(original) !== JSON.stringify(base.original)) {
          throw new Error('正在编辑的规则可能已被更新。请重新加载列表并打开最新规则。')
        }
      }
      setReview({ payload, preview })
    } catch (e: unknown) {
      setReviewError((e as Error).message)
    } finally {
      reviewPending.current = false
      setBusy(false)
    }
  }

  const handlePublish = async () => {
    if (!review || reviewPending.current) return
    reviewPending.current = true
    setBusy(true)
    setReviewError('')
    try {
      const res = await api.upsertRule(review.payload, review.preview.config_version)
      notifyPublishOutcome('同步规则「' + review.payload.table_name + '」已发布', res.publish)
      setReview(null)
      setEditing(null)
      onRefresh()
      await load().catch((e: Error) => notify('已提交发布，列表刷新失败：' + e.message, 'warning'))
    } catch (e: unknown) {
      if (e instanceof APIError && e.status === 409) {
        setReview(null)
        setReviewError('配置版本已更新。草稿已保留，请重新预览发布影响。')
      } else {
        setReviewError((e as Error).message)
      }
    } finally {
      reviewPending.current = false
      setBusy(false)
    }
  }

  const handleDiscoverSchema = async () => {
    setDiscovering(true)
    try {
      const res = await api.discoverSchema()
      const reps = res.reports || []
      const errs = res.errors || {}
      const errNodes = Object.keys(errs)
      setDiscoveryReports(reps)
      setDiscoveryErrors(errs)
      const newTables = reps.reduce((acc, r) => acc + (r.discovered_tables?.length || 0), 0)
      const ddlEmitted = reps.reduce((acc, r) => acc + (r.ddl_events_emitted || 0), 0)
      if (errNodes.length > 0) {
        notify(
          `结构扫描部分节点失败（${errNodes.join('、')}）；已扫描 ${reps.length} 台节点（新纳管 ${newTables} 表，DDL ${ddlEmitted} 条）`,
          'warning',
        )
      } else {
        notify(
          newTables > 0 || ddlEmitted > 0
            ? `结构扫描完成：新纳管 ${newTables} 张表，已广播 ${ddlEmitted} 条安全 DDL 事件！`
            : `全网结构扫描完成（已扫描 ${reps.length} 台在线节点），暂无新增未纳管表或新增列`,
          'success',
        )
      }
      await load()
      onRefresh()
    } catch (e: unknown) {
      notify(`扫描新表/新列失败：${(e as Error).message}`, 'error')
    } finally {
      setDiscovering(false)
    }
  }

  // Interactive column chip helpers for single-table mode
  const selectedPKCols = useMemo(
    () =>
      (editing?.primary_key || '')
        .split(',')
        .map((c) => c.trim())
        .filter(Boolean),
    [editing?.primary_key],
  )

  const togglePKColumn = (col: string) => {
    if (!editing) return
    const exists = selectedPKCols.includes(col)
    const next = exists ? selectedPKCols.filter((c) => c !== col) : [...selectedPKCols, col]
    setEditing({ ...editing, primary_key: next.join(',') })
  }

  const toggleExcludeCol = (col: string) => {
    const list = excludeColsText
      .split(/[,，]/)
      .map((s) => s.trim())
      .filter(Boolean)
    const next = list.includes(col) ? list.filter((c) => c !== col) : [...list, col]
    setExcludeColsText(next.join(', '))
  }

  const toggleIncludeCol = (col: string) => {
    const list = includeColsText
      .split(/[,，]/)
      .map((s) => s.trim())
      .filter(Boolean)
    const next = list.includes(col) ? list.filter((c) => c !== col) : [...list, col]
    setIncludeColsText(next.join(', '))
  }

  const addFilter = () => {
    if (!editing || !filterCol.trim()) return
    const isUnary = UNARY_FILTER_OPS.has(filterOp)
    setEditing({
      ...editing,
      row_filters: [
        ...(editing.row_filters || []),
        { column: filterCol.trim(), op: filterOp, value: isUnary ? null : filterVal },
      ],
    })
    setFilterCol('')
    setFilterVal('')
  }

  const addOwnerMapping = () => {
    if (!editing || !mapKey.trim() || !mapNodeId) return
    setEditing({
      ...editing,
      owner_mapping: { ...(editing.owner_mapping || {}), [mapKey.trim()]: mapNodeId },
    })
    setMapKey('')
  }

  const coveredCount = useMemo(() => tables.filter((t) => !!t.matched_rule_id).length, [tables])

  const tableOptions = useMemo(
    () =>
      tables.map((t) => (
        <option key={t.name} value={t.name}>
          {t.name}
          {t.primary_keys && t.primary_keys.length > 0 ? ` (PK: ${t.primary_keys.join(',')})` : ' (⚠ 无主键)'}
        </option>
      )),
    [tables],
  )

  const lookupTableOptions = useMemo(
    () =>
      tables.map((t) => (
        <option key={t.name} value={t.name}>
          {t.name}
        </option>
      )),
    [tables],
  )

  const ruleRowActionsRef = useRef({
    openEditor,
    setScenario,
    handleToggleEnabled,
    requestDeleteRule,
    setSnapshotRule,
  })
  ruleRowActionsRef.current = {
    openEditor,
    setScenario,
    handleToggleEnabled,
    requestDeleteRule,
    setSnapshotRule,
  }

  const coverageItems = useMemo(() => {
    if (!showTableCoverage) return null
    const limit = coverageShowAll ? filteredCoverageTables.length : 100
    const slice = filteredCoverageTables.slice(0, limit)
    if (slice.length === 0) {
      return <div style={{ fontSize: 12, color: 'var(--text-muted)', padding: '8px 0' }}>当前筛选条件下无匹配业务表</div>
    }
    return (
      <>
        {slice.map((t) => {
          const hasPK = (t.primary_keys?.length || 0) > 0
          const synced = !!t.matched_rule_id
          return (
            <div
              key={t.name}
              style={{
                padding: '6px 10px',
                borderRadius: 6,
                border: `1px solid ${!hasPK ? 'rgba(251, 113, 133, 0.42)' : synced ? 'rgba(52, 211, 153, 0.36)' : 'var(--border)'}`,
                background: !hasPK ? 'rgba(251, 113, 133, 0.14)' : synced ? 'rgba(52, 211, 153, 0.12)' : 'rgba(15, 29, 54, 0.62)',
                fontSize: 12,
                display: 'inline-flex',
                alignItems: 'center',
                gap: 6,
                cursor: !canWrite || synced || !hasPK ? 'default' : 'pointer',
              }}
              onClick={() => {
                if (canWrite && !synced && hasPK) {
                  ruleRowActionsRef.current.setScenario({ table: t })
                }
              }}
            >
              <span className="mono" style={{ fontWeight: 600 }}>
                {t.name}
              </span>
              {!hasPK ? (
                <span className="badge badge-red" style={{ fontSize: 10.5 }}>
                  无主键（跳过）
                </span>
              ) : synced ? (
                <span className={`badge ${t.is_wildcard_match ? 'badge-purple' : 'badge-green'}`} style={{ fontSize: 10.5 }}>
                  {t.is_wildcard_match ? '整库通配纳管' : '单表已纳管'}
                </span>
              ) : (
                <span className="badge badge-slate" style={{ fontSize: 10.5 }}>
                  {canWrite ? '+ 点击纳管' : '未纳管'}
                </span>
              )}
              {hasPK && <span style={{ fontSize: 11, color: 'var(--text-muted)' }}>PK: {t.primary_keys?.join(',')}</span>}
            </div>
          )
        })}
        {!coverageShowAll && filteredCoverageTables.length > limit && (
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => setCoverageShowAll(true)}
          >
            展开剩余 {filteredCoverageTables.length - limit} 张表
          </button>
        )}
      </>
    )
  }, [showTableCoverage, filteredCoverageTables, coverageShowAll, canWrite])

  const rulesTableBody = useMemo(() => {
    if (loading && rules.length === 0) {
      return <TableSkeleton rows={4} cols={7} />
    }
    if (filteredRules.length === 0) {
      return (
        <tr>
          <td colSpan={7}>
            <div className="empty-state">
              <div>暂无符合条件的同步规则</div>
              <div style={{ fontSize: 12 }}>点击右上角「一键整库同步 (*)」或「新增单表规则」开始配置</div>
            </div>
          </td>
        </tr>
      )
    }
    return pagedRules.map((r) => {
      const mapEntries = Object.entries(r.owner_mapping || {})
      const wildcard = isWildcardPattern(r.table_name)
      const oMode = resolveRuleOwnerMode(r)
      return (
        <tr key={r.id}>
          <td>
            <button
              className={`btn btn-sm ${r.enabled ? 'btn-success' : ''}`}
              disabled={busy || !canWrite}
              onClick={() => canWrite && ruleRowActionsRef.current.handleToggleEnabled(r)}
            >
              {r.enabled ? '已启用' : '已停用'}
            </button>
          </td>
          <td>
            <div style={{ display: 'flex', alignItems: 'center', gap: 6, flexWrap: 'wrap' }}>
              <span className="mono" style={{ fontWeight: 700 }}>
                {r.table_name}
              </span>
              {wildcard && <span className="badge badge-purple">整库通配</span>}
            </div>
            <div style={{ fontSize: 11.5, color: 'var(--text-muted)', marginTop: 2 }}>
              {r.name || '未命名规则'} · 主键：
              <span className="mono">{r.primary_key || '自动探测（含联合主键）'}</span>
            </div>
            {wildcard && r.exclude_tables && r.exclude_tables.length > 0 && (
              <div style={{ fontSize: 11, color: 'var(--warning)', marginTop: 2 }}>
                排除表：{r.exclude_tables.join('、')}
              </div>
            )}
          </td>
          <td>
            {r.scope_type === 'BROADCAST' ? (
              <span className="badge badge-purple">全树全局广播</span>
            ) : (
              <div style={{ display: 'flex', flexDirection: 'column', gap: 4 }}>
                <div style={{ display: 'flex', gap: 4, flexWrap: 'wrap', alignItems: 'center' }}>
                  {oMode === 'AUTO_ORIGIN' ? (
                    <span
                      className="badge badge-green"
                      title="由 TreeSync 边车表 _sync_row_meta 自动管理归属节点，业务表零侵入"
                    >
                      边车自动归属（零侵入）
                    </span>
                  ) : oMode === 'LOOKUP' ? (
                    <span
                      className="badge badge-cyan"
                      title={`按维度表动态查表：${r.owner_column} → ${r.owner_lookup?.table}.${r.owner_lookup?.key_column} ⇒ ${r.owner_lookup?.value_column}`}
                    >
                      维度表查表 · {r.owner_column} → {r.owner_lookup?.table}.{r.owner_lookup?.value_column}
                    </span>
                  ) : (
                    <span className="badge badge-blue">
                      业务列路由 · {r.owner_column || '-'}
                    </span>
                  )}
                  {r.cascade_to_descendants && <span className="badge badge-green">级联下发</span>}
                </div>
                {mapEntries.length > 0 && (
                  <div style={{ display: 'flex', gap: 4, flexWrap: 'wrap' }}>
                    {mapEntries.slice(0, 3).map(([k, v]) => (
                      <span key={k} className="badge badge-slate" style={{ fontSize: 11 }}>
                        {k} → {displayNodeName(nodeNameMap, v)}
                      </span>
                    ))}
                    {mapEntries.length > 3 && (
                      <span className="badge badge-slate" style={{ fontSize: 11 }}>
                        等 {mapEntries.length} 项
                      </span>
                    )}
                  </div>
                )}
              </div>
            )}
          </td>
          <td>
            <div style={{ display: 'flex', flexDirection: 'column', gap: 4, alignItems: 'flex-start' }}>
              <span className="badge badge-slate">{directionLabel(r.direction)}</span>
              <div style={{ display: 'flex', gap: 4, flexWrap: 'wrap' }}>
                {r.sync_ddl && <span className="badge badge-cyan">安全 DDL</span>}
                {r.auto_discover && <span className="badge badge-green">自动发现</span>}
              </div>
            </div>
          </td>
          <td style={{ fontSize: 12 }}>
            {r.include_columns && r.include_columns.length > 0 && (
              <div style={{ marginBottom: 2, color: 'var(--cyan)' }}>仅同步列：{r.include_columns.join('、')}</div>
            )}
            {r.exclude_columns && r.exclude_columns.length > 0 && (
              <div style={{ marginBottom: 2 }}>排除列：{r.exclude_columns.join('、')}</div>
            )}
            {r.row_filters && r.row_filters.length > 0 ? (
              <div style={{ display: 'flex', gap: 4, flexWrap: 'wrap' }}>
                {r.row_filters.map((f, i) => (
                  <span key={i} className="badge badge-amber">
                    {f.column} {filterOpLabel(f.op)}
                    {!UNARY_FILTER_OPS.has(f.op) ? ` ${String(f.value ?? '')}` : ''}
                  </span>
                ))}
              </div>
            ) : (
              !r.include_columns?.length &&
              !r.exclude_columns?.length && <span style={{ color: 'var(--text-muted)' }}>同步全部列与行</span>
            )}
          </td>
          <td>
            <span
              className={`badge ${
                r.conflict_strategy === 'MANUAL_REVIEW'
                  ? 'badge-red'
                  : r.conflict_strategy === 'FIELD_MERGE'
                    ? 'badge-green'
                    : 'badge-blue'
              }`}
            >
              {conflictStrategyLabel(r.conflict_strategy)}
            </span>
          </td>
          <td>
            {canWrite ? (
              <div style={{ display: 'flex', gap: 6, flexWrap: 'wrap' }}>
                <button className="btn btn-sm" onClick={() => ruleRowActionsRef.current.openEditor(r)}>
                  <Edit3 size={12} /> 编辑
                </button>
                {r.enabled && childNodes.length > 0 && (
                  <button
                    className="btn btn-sm"
                    title={wildcard ? '按外键拓扑推送整库存量与表结构' : '将根节点历史数据按作用域初始化到下级节点'}
                    disabled={busy}
                    onClick={() => ruleRowActionsRef.current.setSnapshotRule(r)}
                  >
                    <Download size={12} /> {wildcard ? '整库灌数' : '初始化快照'}
                  </button>
                )}
                <button
                  className="btn btn-sm btn-danger"
                  disabled={busy}
                  onClick={() => ruleRowActionsRef.current.requestDeleteRule(r)}
                >
                  <Trash2 size={12} /> 删除
                </button>
              </div>
            ) : (
              <span style={{ fontSize: 12, color: 'var(--text-muted)' }}>只读</span>
            )}
          </td>
        </tr>
      )
    })
  }, [loading, rules.length, filteredRules.length, pagedRules, busy, canWrite, nodeNameMap, childNodes.length])

  if (isGraphMode) {
    const q = search.trim().toLowerCase()
    const edgeViews = (graphOverview?.edges || []).filter((ev) => {
      if (statusFilter === 'ENABLED' && !ev.edge.enabled) return false
      if (statusFilter === 'DISABLED' && ev.edge.enabled) return false
      if (!q) return true
      return (
        ev.edge.id.toLowerCase().includes(q) ||
        (ev.edge.name || '').toLowerCase().includes(q) ||
        ev.edge.source_node_id.toLowerCase().includes(q) ||
        ev.edge.target_node_id.toLowerCase().includes(q) ||
        (ev.effective_rules || []).some(
          (tr) =>
            tr.source_table.toLowerCase().includes(q) ||
            (tr.target_table || '').toLowerCase().includes(q),
        )
      )
    })
    const templates = graphState?.live?.rule_templates || []
    return (
      <div>
        <div className="page-mode-bar">
          <div className="page-mode-bar-main">
            <span className="badge badge-cyan">GraphSync</span>
            <span
              className="page-mode-bar-text"
              title="在自由多子图模式下，同步规则直接绑定在每条连线（Edge）及可复用规则模板（Rule Templates）上，每条连线可独立设置单/双向、脱敏、改名、过滤与冲突策略。"
            >
              规则绑定在每条同步连线与可复用模板上，每条边独立配置单/双向、脱敏、表改名与冲突策略
            </span>
          </div>
          {onNavigate && (
            <button type="button" className="btn btn-sm btn-primary page-mode-bar-cta" onClick={() => onNavigate('overview')}>
              <Network size={13} /> 前往拓扑画布编排
            </button>
          )}
        </div>

        {discovering && <LoadingBanner text="正在扫描全网在线节点新增表与新增列并检查安全 DDL..." />}

        <div className="card">
          <div className="card-header">
            <div className="card-title">
              <Sliders size={17} color="var(--cyan)" />
              <span>全图生效连线规则总览 ({edgeViews.length} 条连线)</span>
            </div>
            <div className="card-toolbar">
              <div className="search-box">
                <Search size={14} />
                <input
                  placeholder="搜索连线 / 节点 / 表名..."
                  value={search}
                  onChange={(e) => setSearch(e.target.value)}
                />
              </div>
              <ThemeSelect
                className="select"
                style={{ width: 118 }}
                value={statusFilter}
                onChange={(e) => setStatusFilter(e.target.value as 'ALL' | 'ENABLED' | 'DISABLED')}
              >
                <option value="ALL">全部状态</option>
                <option value="ENABLED">仅已启用</option>
                <option value="DISABLED">仅已暂停</option>
              </ThemeSelect>
              {canWrite && (
                <button className="btn btn-sm" disabled={discovering} onClick={handleDiscoverSchema}>
                  {discovering ? <Spinner size={13} /> : <Radar size={13} />} {discovering ? '扫描中...' : '扫描新表/新列'}
                </button>
              )}
              <button className="btn btn-sm" disabled={loading} onClick={() => void load()}>
                <RefreshCw size={13} className={loading ? 'spin' : ''} /> 刷新
              </button>
            </div>
          </div>
          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  <th style={{ width: 82 }}>状态</th>
                  <th>同步连线与流向</th>
                  <th>调度与建连策略</th>
                  <th>生效表规则（改名 / 脱敏 / 过滤 / 冲突策略）</th>
                </tr>
              </thead>
              <tbody>
                {loading && edgeViews.length === 0 ? (
                  <TableSkeleton rows={4} cols={4} />
                ) : edgeViews.length === 0 ? (
                  <tr>
                    <td colSpan={4} style={{ textAlign: 'center', color: 'var(--text-muted)', padding: 24 }}>
                      未找到匹配的同步边规则
                    </td>
                  </tr>
                ) : (
                  edgeViews.map((ev) => (
                    <tr key={ev.edge.id}>
                      <td className="cell-nowrap">
                        <span className={`badge ${ev.edge.enabled ? 'badge-green' : 'badge-slate'}`}>
                          {ev.edge.enabled ? '已启用' : '已暂停'}
                        </span>
                      </td>
                      <td>
                        <div style={{ fontWeight: 600, color: 'var(--text-primary)' }}>{ev.edge.name || ev.edge.id}</div>
                        <div className="mono" style={{ fontSize: 11.5, color: 'var(--text-secondary)', marginTop: 2 }}>
                          {displayNodeName(nodeNameMap, ev.edge.source_node_id)}{' '}
                          {ev.edge.bidirectional ? '⇄' : '→'}{' '}
                          {displayNodeName(nodeNameMap, ev.edge.target_node_id)}
                        </div>
                        {ev.edge.template_id && (
                          <span className="badge badge-purple" style={{ marginTop: 4, fontSize: 10.5 }}>
                            模板: {ev.edge.template_id}
                          </span>
                        )}
                      </td>
                      <td className="cell-nowrap" style={{ fontSize: 12 }}>
                        <div style={{ display: 'flex', alignItems: 'center', gap: 6, flexWrap: 'wrap' }}>
                          <span style={{ fontWeight: 600, color: 'var(--text-primary)' }}>
                            {EDGE_SYNC_MODE_LABELS[ev.edge.sync_mode] || ev.edge.sync_mode}
                          </span>
                          {ev.edge.cron_expr && (
                            <span className="badge badge-amber mono cell-nowrap" style={{ fontSize: 10.5 }}>
                              Cron: {ev.edge.cron_expr}
                            </span>
                          )}
                        </div>
                        <div style={{ fontSize: 11.5, color: 'var(--text-muted)', marginTop: 3 }}>
                          {DIAL_DIRECTION_LABELS[ev.edge.dial_direction] || ev.edge.dial_direction}
                        </div>
                      </td>
                      <td>
                        <div style={{ display: 'flex', flexWrap: 'wrap', gap: 6 }}>
                          {(ev.effective_rules || []).map((tr, idx) => (
                            <span key={`${tr.id || tr.source_table}-${idx}`} className="gs-rule-pill">
                              <span className="mono gs-rule-pill-table">
                                {tr.source_table}
                                {tr.target_table && tr.target_table !== tr.source_table ? ` → ${tr.target_table}` : ''}
                              </span>
                              <span className="gs-rule-pill-meta">
                                {CONFLICT_STRATEGY_LABELS[tr.conflict_strategy] || tr.conflict_strategy}
                              </span>
                              {(tr.column_transforms?.length || 0) > 0 && (
                                <span className="gs-rule-pill-tag" title={`包含 ${tr.column_transforms!.length} 项字段脱敏/转换规则`}>
                                  <Shield size={10} /> {tr.column_transforms!.length} 转换
                                </span>
                              )}
                              {(tr.row_filters?.length || 0) > 0 && (
                                <span className="gs-rule-pill-tag is-filter">
                                  {tr.row_filters!.length} 过滤
                                </span>
                              )}
                            </span>
                          ))}
                        </div>
                      </td>
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>
        </div>

        <div className="card">
          <div className="card-header">
            <div className="card-title">
              <Layers size={17} color="var(--purple)" />
              <span>可复用边规则模板库 ({templates.length} 个模板)</span>
            </div>
          </div>
          <div className="card-body">
            {templates.length === 0 ? (
              <div className="gs-empty-box">暂无规则模板，可在拓扑画布的编排模式中创建并复用。</div>
            ) : (
              <div className="grid-2">
                {templates.map((tpl) => (
                  <div key={tpl.id} className="gs-section-card">
                    <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: 8, marginBottom: 6 }}>
                      <strong style={{ color: 'var(--text-primary)' }}>{tpl.name}</strong>
                      <span className="badge badge-slate mono">{tpl.id}</span>
                    </div>
                    {tpl.description && (
                      <div style={{ fontSize: 12, color: 'var(--text-muted)', marginBottom: 8 }}>{tpl.description}</div>
                    )}
                    <div style={{ display: 'flex', flexWrap: 'wrap', gap: 6 }}>
                      {(tpl.table_rules || []).map((tr, i) => (
                        <span key={`${tr.id || i}`} className="gs-rule-pill">
                          <span className="mono gs-rule-pill-table">
                            {tr.source_table}
                            {tr.target_table && tr.target_table !== tr.source_table ? ` → ${tr.target_table}` : ''}
                          </span>
                          <span className="gs-rule-pill-meta">
                            {CONFLICT_STRATEGY_LABELS[tr.conflict_strategy] || tr.conflict_strategy}
                          </span>
                        </span>
                      ))}
                    </div>
                  </div>
                ))}
              </div>
            )}
          </div>
        </div>

        <Modal
          open={!!discoveryReports}
          onClose={() => { setDiscoveryReports(null); setDiscoveryErrors({}) }}
          title="全网结构扫描结果"
          width={680}
          footer={
            <button className="btn btn-primary" onClick={() => { setDiscoveryReports(null); setDiscoveryErrors({}) }}>
              关闭
            </button>
          }
        >
          {Object.keys(discoveryErrors).length > 0 && (
            <div className="banner banner-warning" style={{ marginBottom: 10, fontSize: 12 }}>
              <div>
                <strong>以下节点扫描失败：</strong>
                {Object.entries(discoveryErrors).map(([nid, msg]) => (
                  <div key={nid} className="mono" style={{ marginTop: 2 }}>
                    {displayNodeName(nodeNameMap, nid)}: {msg}
                  </div>
                ))}
              </div>
            </div>
          )}
          {(discoveryReports || []).map((rep) => (
            <div key={rep.node_id} className="gs-section-card" style={{ marginBottom: 10 }}>
              <strong>{displayNodeName(nodeNameMap, rep.node_id)}</strong>
              <div style={{ fontSize: 12, color: 'var(--text-secondary)', marginTop: 4 }}>
                新纳管表：{rep.discovered_tables?.join(', ') || '无'} · 广播 DDL：{rep.ddl_events_emitted} 条 · 托管表总数：
                {rep.active_synced_tables?.length || 0}
              </div>
            </div>
          ))}
        </Modal>
      </div>
    )
  }

  return (
    <div>
      {discovering && <LoadingBanner text="正在扫描全网在线节点新增表与新增列并检查安全 DDL..." />}

      {/* Per-Node Config Publish Rollout Status */}
      <ConfigPublishBanner
        publishReport={publishReport}
        retrying={retryingPublish}
        canWrite={canWrite}
        onRetry={handleRetryPublish}
        onDismiss={() => setPublishReport(null)}
      />

      {/* Main Rules Card */}
      <div className="card">
        <div className="card-header">
          <div className="card-title">
            <Sliders size={17} color="var(--cyan)" />
            <span>同步规则清单 ({filteredRules.length} / {rules.length} 条)</span>
            <HoverTip
              preferPlacement="bottom"
              maxWidth={360}
              content={
                <div className="tip-card">
                  <div className="tip-card-title">规则优先级与安全 DDL</div>
                  <p className="tip-card-desc">
                    支持<strong>单表精准规则</strong>与<strong>整库通配规则（<code>*</code> / <code>biz_*</code>）</strong>混合配置。单表精准规则优先级高于通配规则；开启「安全 DDL 同步 + 自动发现」后，新增表与新增列可在异构库间自动无损翻译并同步。
                  </p>
                </div>
              }
            >
              <span className="title-help-btn" aria-label="同步规则说明">
                <HelpCircle size={12} />
              </span>
            </HoverTip>
            <button
              type="button"
              className="badge badge-blue"
              style={{ border: 'none', cursor: 'pointer' }}
              onClick={() => setShowTableCoverage((v) => !v)}
              title="点击展开查看当前业务库全部表的纳管覆盖明细"
            >
              <Database size={11} /> 已覆盖 {coveredCount}/{tables.length} 张表 {showTableCoverage ? '▲' : '▼'}
            </button>
          </div>
          <div className="card-toolbar">
            <div className="search-box">
              <Search size={14} />
              <input
                placeholder="搜索表名 / 规则名..."
                value={search}
                onChange={(e) => {
                  setSearch(e.target.value)
                  setRulesPage(1)
                }}
              />
            </div>
            <ThemeSelect
              className="select"
              style={{ width: 120 }}
              value={statusFilter}
              onChange={(e) => {
                setStatusFilter(e.target.value as 'ALL' | 'ENABLED' | 'DISABLED')
                setRulesPage(1)
              }}
            >
              <option value="ALL">全部状态</option>
              <option value="ENABLED">仅已启用</option>
              <option value="DISABLED">仅已停用</option>
            </ThemeSelect>
            {canWrite && (
              <>
                <button className="btn btn-sm" disabled={discovering} onClick={handleDiscoverSchema}>
                  {discovering ? <Spinner size={13} /> : <Radar size={13} />} {discovering ? '扫描中...' : '扫描新表/新列'}
                </button>
                <button className="btn btn-sm" onClick={openWholeDBPreset}>
                  <Globe size={13} /> 整库通配规则
                </button>
                <button className="btn btn-primary btn-sm" onClick={() => setScenario({})}>
                  <Plus size={13} /> 新建规则
                </button>
              </>
            )}
          </div>
        </div>

        {/* Collapsible Database Table Coverage Overview */}
        {showTableCoverage && (
          <div className="data-fade-in" style={{ padding: '12px 18px', background: 'rgba(6, 15, 32, 0.45)', borderBottom: '1px solid var(--border)' }}>
            <div
              style={{
                display: 'flex',
                alignItems: 'center',
                justifyContent: 'space-between',
                flexWrap: 'wrap',
                gap: 8,
                marginBottom: 10,
              }}
            >
              <div style={{ fontSize: 12.5, fontWeight: 600, color: 'var(--text-secondary)' }}>
                根节点主库业务表纳管状态总览（显示 {filteredCoverageTables.length} / {tables.length} 张
                {canWrite ? '，点击未纳管表可快速创建规则' : ''}）：
              </div>
              <div style={{ display: 'flex', gap: 6, flexWrap: 'wrap', alignItems: 'center' }}>
                <div className="search-box" style={{ minWidth: 180 }}>
                  <Search size={13} />
                  <input
                    placeholder="筛选表名..."
                    value={coverageSearch}
                    onChange={(e) => {
                      setCoverageSearch(e.target.value)
                      setCoverageShowAll(false)
                    }}
                  />
                </div>
                {(
                  [
                    ['ALL', '全部'],
                    ['COVERED', '已纳管'],
                    ['UNCOVERED', '未纳管'],
                    ['NO_PK', '无主键'],
                  ] as const
                ).map(([val, lbl]) => (
                  <button
                    key={val}
                    type="button"
                    className={`btn btn-sm ${coverageFilter === val ? 'btn-primary' : ''}`}
                    onClick={() => {
                      setCoverageFilter(val)
                      setCoverageShowAll(false)
                    }}
                  >
                    {lbl}
                  </button>
                ))}
              </div>
            </div>
            <div
              className="data-stagger-grid"
              style={{ display: 'flex', flexWrap: 'wrap', gap: 8, maxHeight: 260, overflowY: 'auto', paddingRight: 4 }}
            >
              {coverageItems}
            </div>
          </div>
        )}

        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>启停状态</th>
                <th>业务表 / 匹配模式与主键</th>
                <th>同步范围与归属路由</th>
                <th>方向与 DDL</th>
                <th>列控制与行过滤</th>
                <th>冲突策略</th>
                <th>操作</th>
              </tr>
            </thead>
            <tbody
              key={loading && rules.length === 0 ? 'skeleton' : `rules-${dataSeq}-p${safeRulesPage}`}
              className={loading && rules.length > 0 ? 'data-loading-dim' : loading ? undefined : 'data-fade-in-flat'}
            >
              {rulesTableBody}
            </tbody>
          </table>
        </div>
        <Pagination
          page={safeRulesPage}
          pageSize={rulesPageSize}
          total={filteredRules.length}
          pageSizeOptions={[10, 20, 50, 100]}
          unitLabel="条规则"
          onPageChange={setRulesPage}
          onPageSizeChange={(sz) => {
            setRulesPageSize(sz)
            setRulesPage(1)
          }}
        />
      </div>

      <Drawer open={!!scenario} onClose={() => setScenario(null)} title="选择同步场景"
        subtitle={scenario?.table ? '业务表 · ' + scenario.table.name : '选择最接近实际用法的场景，可在下一步调整。'}>
        <div className="operation-presets">
          {RULE_SCENARIOS.map((item) => (
            <button key={item.name} className="operation-preset" onClick={() => {
              const table = scenario?.table
              openEditor({
                ...EMPTY_RULE, ...item.defaults,
                name: table ? table.name + ' 同步规则' : '',
                table_name: table?.name || '',
                primary_key: table?.primary_keys?.join(',') || 'id',
              }, 'single', item.name === '自定义' ? '' : item.name)
            }}>
              <strong>{item.name}</strong><span>{item.description}</span>
            </button>
          ))}
        </div>
      </Drawer>

      <Drawer
        open={!!editing}
        onClose={() => { if (!busy && !reviewPending.current) setEditing(null) }}
        closeDisabled={busy}
        title={review ? '确认规则发布' : editing?.id ? '编辑同步规则 · ' + editing.table_name : '新建同步规则'}
        subtitle={review ? '确认表与节点范围后再发布。' : preset ? '场景 · ' + preset : undefined}
        width={740}
        footer={(
          <>
            <button className="btn" onClick={() => {
              if (review) {
                setReview(null)
                setReviewError('')
              } else {
                setEditing(null)
              }
            }} disabled={busy}>
              {review ? '返回编辑' : '取消'}
            </button>
            <button className="btn btn-primary" disabled={busy} onClick={review ? handlePublish : handlePreview}>
              {busy ? <Spinner size={14} color="#fff" /> : <Save size={14} />}
              {review ? (busy ? '发布中…' : '确认发布') : (busy ? '预览中…' : '预览发布影响')}
            </button>
          </>
        )}
      >
        {reviewError && <div className="page-tip operation-error" role="alert">{reviewError}</div>}
        {review && <RulePublishReview preview={review.preview} nodeNames={nodeNameMap} />}
        {editing && !review && (
          <div inert={busy}>
            {/* Mode Switcher */}
            <div style={{ marginBottom: 16, display: 'flex', alignItems: 'center', justifyContent: 'space-between', flexWrap: 'wrap', gap: 10 }}>
              <div style={{ display: 'inline-flex', alignItems: 'center', gap: 8, flexWrap: 'wrap' }}>
                <div className="segmented">
                  <button
                    type="button"
                    className={`segmented-btn ${editorMode === 'single' ? 'active' : ''}`}
                    onClick={() => {
                      setEditorMode('single')
                      if (isWildcardPattern(editing.table_name) && tables[0]) {
                        const t = tables[0]
                        setEditing({
                          ...editing,
                          table_name: t.name,
                          primary_key: t.primary_keys?.join(',') || t.columns[0] || 'id',
                        })
                      }
                    }}
                  >
                    <Sliders size={13} /> 单表精准同步
                  </button>
                  <button
                    type="button"
                    className={`segmented-btn ${editorMode === 'wildcard' ? 'active' : ''}`}
                    onClick={() => {
                      setEditorMode('wildcard')
                      if (!isWildcardPattern(editing.table_name)) {
                        setEditing({
                          ...editing,
                          table_name: '*',
                          primary_key: '',
                          sync_ddl: true,
                          auto_discover: true,
                        })
                      }
                    }}
                  >
                    <Globe size={13} /> 整库通配规则 (* / 前缀)
                  </button>
                </div>
                <FieldHelp doc={RULE_FIELD_HELP.ruleMode} buttonLabel="模式说明" />
              </div>
              <label style={{ display: 'inline-flex', alignItems: 'center', gap: 6, fontSize: 13 }}>
                <input
                  type="checkbox"
                  checked={editing.enabled}
                  onChange={(e) => setEditing({ ...editing, enabled: e.target.checked })}
                />
                立即启用此规则
              </label>
            </div>

            <div className="form-grid">
              <div className="field">
                <div className="field-label-row">
                  <span>规则说明名称</span>
                  <FieldHelp doc={RULE_FIELD_HELP.ruleName} />
                </div>
                <input
                  className="input"
                  placeholder={editorMode === 'wildcard' ? '例如：整库业务表自动双向同步' : '例如：工单表按站点归属双向同步'}
                  value={editing.name}
                  onChange={(e) => setEditing({ ...editing, name: e.target.value })}
                />
              </div>

              {editorMode === 'single' ? (
                <div className="field">
                  <div className="field-label-row">
                    <span>选择业务表名 *</span>
                    <FieldHelp doc={RULE_FIELD_HELP.tableNameSingle} />
                  </div>
                  <ThemeSelect
                    className="select"
                    value={editing.table_name}
                    onChange={(e) => {
                      const tbl = tables.find((t) => t.name === e.target.value)
                      const nextOwnerCol =
                        editing.owner_column && tbl?.columns.includes(editing.owner_column) ? editing.owner_column : ''
                      setEditing({
                        ...editing,
                        table_name: e.target.value,
                        primary_key:
                          tbl?.primary_keys && tbl.primary_keys.length > 0
                            ? tbl.primary_keys.join(',')
                            : tbl?.columns[0] || editing.primary_key,
                        owner_column: nextOwnerCol,
                      })
                    }}
                  >
                    <option value="" disabled>请选择业务表</option>
                    {!tables.some((t) => t.name === editing.table_name) && editing.table_name && (
                      <option value={editing.table_name}>{editing.table_name}</option>
                    )}
                    {tableOptions}
                  </ThemeSelect>
                </div>
              ) : (
                <div className="field">
                  <div className="field-label-row">
                    <span>表名通配模式（如 * 或 biz_*）*</span>
                    <FieldHelp doc={RULE_FIELD_HELP.tableNameWildcard} />
                  </div>
                  <input
                    className="input mono"
                    placeholder="* 或 biz_* 或 t_order_*"
                    value={editing.table_name}
                    onChange={(e) => setEditing({ ...editing, table_name: e.target.value })}
                  />
                </div>
              )}

              {editorMode === 'wildcard' && (
                <div className="field" style={{ gridColumn: '1 / -1' }}>
                  <div className="field-label-row">
                    <span>排除表黑名单（支持通配符，逗号分隔；系统自动排除 _sync_* 内部表）</span>
                    <FieldHelp doc={RULE_FIELD_HELP.excludeTables} />
                  </div>
                  <input
                    className="input mono"
                    placeholder="例如：tmp_*, sys_audit_log, bak_*"
                    value={excludeTablesText}
                    onChange={(e) => setExcludeTablesText(e.target.value)}
                  />
                </div>
              )}

              <div className="field" style={{ gridColumn: '1 / -1' }}>
                <div className="field-label-row">
                  <span>
                    主键列
                    {editorMode === 'wildcard'
                      ? '（通配规则留空即可自动探测单/联合主键）'
                      : '（支持逗号分隔联合主键，可点击下方字段快选）'}
                  </span>
                  <FieldHelp doc={RULE_FIELD_HELP.primaryKey} />
                </div>
                <input
                  className="input mono"
                  placeholder={editorMode === 'wildcard' ? '留空自动探测' : 'id 或 tenant_id,order_id'}
                  value={editing.primary_key}
                  onChange={(e) => setEditing({ ...editing, primary_key: e.target.value })}
                />
                {editorMode === 'single' && editingTableMeta && editingTableMeta.columns.length > 0 && (
                  <div className="chip-group" style={{ marginTop: 6 }}>
                    {editingTableMeta.columns.map((col) => {
                      const active = selectedPKCols.includes(col)
                      return (
                        <button
                          key={col}
                          type="button"
                          className={`chip ${active ? 'chip-selected' : ''}`}
                          onClick={() => togglePKColumn(col)}
                        >
                          {active && <Check size={11} />}
                          {col}
                        </button>
                      )
                    })}
                  </div>
                )}
              </div>

              <div className="field">
                <div className="field-label-row">
                  <span>数据路由范围</span>
                  <FieldHelp doc={RULE_FIELD_HELP.scopeType} buttonLabel="说明与举例" />
                </div>
                <ThemeSelect
                  className="select"
                  value={editing.scope_type}
                  onChange={(e) =>
                    setEditing({ ...editing, scope_type: e.target.value as 'BROADCAST' | 'SUBTREE_ROUTED' })
                  }
                >
                  <option value="SUBTREE_ROUTED">按归属子树精准路由（仅同步所属分站与上级）</option>
                  <option value="BROADCAST">全树全局广播（所有服务器同步一致）</option>
                </ThemeSelect>
              </div>

              <div className="field">
                <div className="field-label-row">
                  <span>同步方向</span>
                  <FieldHelp doc={RULE_FIELD_HELP.direction} />
                </div>
                <ThemeSelect
                  className="select"
                  value={editing.direction}
                  onChange={(e) =>
                    setEditing({
                      ...editing,
                      direction: e.target.value as 'BIDIRECTIONAL' | 'UP_ONLY' | 'DOWN_ONLY',
                    })
                  }
                >
                  <option value="BIDIRECTIONAL">上下双向同步</option>
                  <option value="UP_ONLY">仅向上汇聚（下级 → 上级）</option>
                  <option value="DOWN_ONLY">仅向下分发（上级 → 下级）</option>
                </ThemeSelect>
              </div>

            </div>

            <details className="operation-advanced" open={!preset || (editing.scope_type === 'SUBTREE_ROUTED' && resolveRuleOwnerMode(editing) !== 'AUTO_ORIGIN')}>
              <summary>{editing.scope_type === 'SUBTREE_ROUTED' && resolveRuleOwnerMode(editing) !== 'AUTO_ORIGIN' ? '归属与高级设置' : '高级设置'}</summary>
              <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 12, marginTop: 12 }}>
              <div className="field">
                <div className="field-label-row">
                  <span>并发写入冲突策略</span>
                  <FieldHelp doc={RULE_FIELD_HELP.conflictStrategy} buttonLabel="5种策略详解" />
                </div>
                <ThemeSelect
                  className="select"
                  value={editing.conflict_strategy}
                  onChange={(e) =>
                    setEditing({
                      ...editing,
                      conflict_strategy: e.target.value as SyncRule['conflict_strategy'],
                    })
                  }
                >
                  <option value="FIELD_MERGE">字段无损合并（不同列自动合并）</option>
                  <option value="HLC_LWW">最新写入优先（逻辑时钟胜出）</option>
                  <option value="HIGHER_LEVEL_WINS">上级权威优先（高一级节点覆盖下级）</option>
                  <option value="LOWER_LEVEL_WINS">下级节点优先（基层写入节点覆盖上级）</option>
                  <option value="MANUAL_REVIEW">人工仲裁队列（暂停覆盖等待人工裁决）</option>
                </ThemeSelect>
              </div>

              <div className="field">
                <div className="field-label-row">
                  <span>表结构列差异兼容策略</span>
                  <FieldHelp doc={RULE_FIELD_HELP.schemaMismatchPolicy} />
                </div>
                <ThemeSelect
                  className="select"
                  value={editing.schema_mismatch_policy}
                  onChange={(e) =>
                    setEditing({
                      ...editing,
                      schema_mismatch_policy: e.target.value as 'IGNORE_EXTRA_COLS' | 'SEND_TO_DLQ',
                    })
                  }
                >
                  <option value="IGNORE_EXTRA_COLS">忽略多出列（平滑兼容不同版本表结构）</option>
                  <option value="SEND_TO_DLQ">严格校验（结构不匹配转入异常队列）</option>
                </ThemeSelect>
              </div>
            </div>

            {/* DDL & Auto-Discovery Toggles */}
            <div
              style={{
                marginTop: 14,
                padding: '12px 14px',
                background: 'rgba(45, 212, 191, 0.1)',
                border: '1px solid rgba(45, 212, 191, 0.28)',
                borderRadius: 12,
                display: 'flex',
                flexDirection: 'column',
                gap: 8,
              }}
            >
              <div style={{ display: 'flex', alignItems: 'flex-start', gap: 8, fontSize: 13 }}>
                <input
                  type="checkbox"
                  style={{ marginTop: 4 }}
                  checked={!!editing.sync_ddl}
                  onChange={(e) => setEditing({ ...editing, sync_ddl: e.target.checked })}
                />
                <div style={{ flex: 1 }}>
                  <span className="field-label-row" style={{ marginBottom: 2 }}>
                    <strong>同步安全表结构变更（DDL）</strong>
                    <FieldHelp doc={RULE_FIELD_HELP.syncDDL} />
                  </span>
                  <div style={{ fontSize: 12, color: 'var(--text-secondary)' }}>
                    自动跨库翻译并执行安全增表（CREATE TABLE）与安全增列（ADD COLUMN），支持 MySQL ↔ PostgreSQL ↔ SQLite 异构库，永久拦截 DROP/TRUNCATE 等高危操作
                  </div>
                </div>
              </div>
              <div style={{ display: 'flex', alignItems: 'flex-start', gap: 8, fontSize: 13 }}>
                <input
                  type="checkbox"
                  style={{ marginTop: 4 }}
                  checked={!!editing.auto_discover}
                  onChange={(e) => setEditing({ ...editing, auto_discover: e.target.checked })}
                />
                <div style={{ flex: 1 }}>
                  <span className="field-label-row" style={{ marginBottom: 2 }}>
                    <strong>运行期自动发现新表与新列</strong>
                    <FieldHelp doc={RULE_FIELD_HELP.autoDiscover} />
                  </span>
                  <div style={{ fontSize: 12, color: 'var(--text-secondary)' }}>
                    周期扫描业务库，新创建的符合规则表自动安装触发器并广播同步，无需手动维护规则清单
                  </div>
                </div>
              </div>
            </div>

            {/* Owner Routing Config */}
            {editing.scope_type === 'SUBTREE_ROUTED' &&
              (() => {
                const activeOwnerMode = resolveRuleOwnerMode(editing)
                return (
                  <div
                    style={{
                      marginTop: 14,
                      padding: 14,
                      background: 'rgba(10, 22, 43, 0.52)',
                      border: '1px solid var(--border)',
                      borderRadius: 12,
                    }}
                  >
                    <div
                      style={{
                        display: 'flex',
                        alignItems: 'center',
                        justifyContent: 'space-between',
                        gap: 8,
                        flexWrap: 'wrap',
                        marginBottom: 10,
                      }}
                    >
                      <div style={{ fontWeight: 600, fontSize: 13 }}>按归属子树路由配置（零侵入业务表）</div>
                      <label style={{ display: 'inline-flex', alignItems: 'center', gap: 6, fontSize: 12.5, cursor: 'pointer' }}>
                        <input
                          type="checkbox"
                          checked={editing.cascade_to_descendants}
                          onChange={(e) => setEditing({ ...editing, cascade_to_descendants: e.target.checked })}
                        />
                        归属上级节点的数据同时级联下发给其下属子节点
                        <FieldHelp doc={RULE_FIELD_HELP.cascadeToDescendants} />
                      </label>
                    </div>

                    <div className="field" style={{ marginBottom: 12 }}>
                      <div className="field-label-row">
                        <span>归属识别方式</span>
                        <FieldHelp doc={RULE_FIELD_HELP.ownerMode} buttonLabel="3种模式详解" />
                      </div>
                      <ThemeSelect
                        className="select"
                        value={activeOwnerMode}
                        onChange={(e) => {
                          const nextMode = e.target.value as OwnerMode
                          setEditing({
                            ...editing,
                            owner_mode: nextMode,
                            owner_lookup:
                              nextMode === 'LOOKUP'
                                ? editing.owner_lookup || { table: '', key_column: '', value_column: '', cache_ttl_sec: 60 }
                                : editing.owner_lookup,
                          })
                        }}
                      >
                        <option value="AUTO_ORIGIN">边车自动追踪归属（零侵入 · 推荐，业务表无需任何归属列）</option>
                        <option value="LOOKUP">按维度表动态查表路由（零改业务表 · 解决万级 site_id 场景）</option>
                        <option value="COLUMN">按业务表字段直接路由（业务表已有组织/节点列）</option>
                      </ThemeSelect>
                    </div>

                    {activeOwnerMode === 'AUTO_ORIGIN' && (
                      <div
                        style={{
                          padding: '10px 12px',
                          background: 'rgba(52, 211, 153, 0.12)',
                          border: '1px solid rgba(52, 211, 153, 0.3)',
                          borderRadius: 10,
                          fontSize: 12.5,
                          color: '#a7f3d0',
                          lineHeight: 1.6,
                        }}
                      >
                        <strong>零侵入托管模式已启用：</strong>
                        业务表无需新增任何列！TreeSync 会在边车表 <code>_sync_row_meta.owner_node_id</code> 中自动记录每条数据的归属节点：
                        下级节点新增的数据自动绑定该节点并仅向上汇总，<strong>严格隔离所有兄弟分支</strong>；
                        上级修改时自动回推原归属分支；如需跨分支调拨单条记录，可在「多节点数据工作台」直接点击「调拨归属」在线完成。
                      </div>
                    )}

                    {activeOwnerMode === 'LOOKUP' && (
                      <div style={{ display: 'grid', gap: 10 }}>
                        <div className="field-label-row" style={{ fontSize: 12, color: 'var(--cyan-soft)' }}>
                          <span>维度表动态关联查表（自动匹配「节点与网络配置」中绑定的节点业务编码 BizCodes）</span>
                          <FieldHelp doc={RULE_FIELD_HELP.ownerLookup} buttonLabel="配置举例" />
                        </div>
                        <div className="form-grid">
                          <div className="field">
                            <label>业务表关联外键列（如 site_id）*</label>
                            {editorMode === 'single' && editingTableMeta ? (
                              <ThemeSelect
                                className="select"
                                value={editing.owner_column || ''}
                                onChange={(e) => setEditing({ ...editing, owner_column: e.target.value })}
                              >
                                <option value="">请选择业务表外键列...</option>
                                {editingTableMeta.columns.map((c) => (
                                  <option key={c} value={c}>
                                    {c}
                                  </option>
                                ))}
                              </ThemeSelect>
                            ) : (
                              <input
                                className="input mono"
                                placeholder="例如：site_id"
                                value={editing.owner_column || ''}
                                onChange={(e) => setEditing({ ...editing, owner_column: e.target.value })}
                              />
                            )}
                          </div>
                          <div className="field">
                            <label>维度 / 映射表名（如 tnl_site）*</label>
                            <ThemeSelect
                              className="select"
                              value={editing.owner_lookup?.table || ''}
                              onChange={(e) => {
                                const tbl = tables.find((t) => t.name === e.target.value)
                                const prevValCol = editing.owner_lookup?.value_column || ''
                                const nextValCol = prevValCol && tbl?.columns.includes(prevValCol) ? prevValCol : ''
                                setEditing({
                                  ...editing,
                                  owner_lookup: {
                                    table: e.target.value,
                                    key_column: tbl?.primary_keys?.[0] || tbl?.columns[0] || '',
                                    value_column: nextValCol,
                                    cache_ttl_sec: editing.owner_lookup?.cache_ttl_sec || 60,
                                  },
                                })
                              }}
                            >
                              <option value="">请选择维度/映射表...</option>
                              {editing.owner_lookup?.table &&
                                !tables.some((t) => t.name === editing.owner_lookup?.table) && (
                                  <option value={editing.owner_lookup.table}>{editing.owner_lookup.table}</option>
                                )}
                              {lookupTableOptions}
                            </ThemeSelect>
                          </div>
                          <div className="field">
                            <label>维度表匹配键列（如 id / site_id）*</label>
                            {lookupTableMeta ? (
                              <ThemeSelect
                                className="select"
                                value={editing.owner_lookup?.key_column || ''}
                                onChange={(e) =>
                                  setEditing({
                                    ...editing,
                                    owner_lookup: {
                                      table: editing.owner_lookup?.table || '',
                                      key_column: e.target.value,
                                      value_column: editing.owner_lookup?.value_column || '',
                                      cache_ttl_sec: editing.owner_lookup?.cache_ttl_sec || 60,
                                    },
                                  })
                                }
                              >
                                <option value="">请选择匹配键列...</option>
                                {lookupTableMeta.columns.map((c) => (
                                  <option key={c} value={c}>
                                    {c}
                                  </option>
                                ))}
                              </ThemeSelect>
                            ) : (
                              <input
                                className="input mono"
                                placeholder="例如：id 或 site_id"
                                value={editing.owner_lookup?.key_column || ''}
                                onChange={(e) =>
                                  setEditing({
                                    ...editing,
                                    owner_lookup: {
                                      table: editing.owner_lookup?.table || '',
                                      key_column: e.target.value,
                                      value_column: editing.owner_lookup?.value_column || '',
                                      cache_ttl_sec: editing.owner_lookup?.cache_ttl_sec || 60,
                                    },
                                  })
                                }
                              />
                            )}
                          </div>
                          <div className="field">
                            <label>维度表归属码列（如 dept_id / section_id）*</label>
                            {lookupTableMeta ? (
                              <ThemeSelect
                                className="select"
                                value={editing.owner_lookup?.value_column || ''}
                                onChange={(e) =>
                                  setEditing({
                                    ...editing,
                                    owner_lookup: {
                                      table: editing.owner_lookup?.table || '',
                                      key_column: editing.owner_lookup?.key_column || '',
                                      value_column: e.target.value,
                                      cache_ttl_sec: editing.owner_lookup?.cache_ttl_sec || 60,
                                    },
                                  })
                                }
                              >
                                <option value="">请选择归属码列...</option>
                                {lookupTableMeta.columns.map((c) => (
                                  <option key={c} value={c}>
                                    {c}
                                  </option>
                                ))}
                              </ThemeSelect>
                            ) : (
                              <input
                                className="input mono"
                                placeholder="例如：dept_id 或 section_id"
                                value={editing.owner_lookup?.value_column || ''}
                                onChange={(e) =>
                                  setEditing({
                                    ...editing,
                                    owner_lookup: {
                                      table: editing.owner_lookup?.table || '',
                                      key_column: editing.owner_lookup?.key_column || '',
                                      value_column: e.target.value,
                                      cache_ttl_sec: editing.owner_lookup?.cache_ttl_sec || 60,
                                    },
                                  })
                                }
                              />
                            )}
                          </div>
                        </div>
                        <div style={{ fontSize: 12, color: 'var(--text-secondary)' }}>
                          💡 提示：只需在「节点与网络配置」中为目标节点绑定一次 <strong>节点业务编码 (BizCodes)</strong>（如 <code>3313</code>），此处即可自动命中，无需维护成千上万条映射；未命中时自动安全兜底为边车归属。
                        </div>
                      </div>
                    )}

                    {activeOwnerMode === 'COLUMN' && (
                      <div className="field">
                        <div className="field-label-row">
                          <span>归属标识列（如 station_id / dept_id）</span>
                          <FieldHelp doc={RULE_FIELD_HELP.ownerColumn} />
                        </div>
                        {editorMode === 'single' && editingTableMeta ? (
                          <ThemeSelect
                            className="select"
                            value={editing.owner_column || ''}
                            onChange={(e) => setEditing({ ...editing, owner_column: e.target.value })}
                          >
                            <option value="">请选择归属列...</option>
                            {editingTableMeta.columns.map((c) => (
                              <option key={c} value={c}>
                                {c}
                              </option>
                            ))}
                          </ThemeSelect>
                        ) : (
                          <input
                            className="input mono"
                            placeholder="如 station_id 或 dept_id"
                            value={editing.owner_column || ''}
                            onChange={(e) => setEditing({ ...editing, owner_column: e.target.value })}
                          />
                        )}
                      </div>
                    )}

                    {activeOwnerMode !== 'AUTO_ORIGIN' && (
                      <div style={{ marginTop: 12 }}>
                        <div className="field-label-row" style={{ fontSize: 12, color: 'var(--text-secondary)', marginBottom: 6 }}>
                          <span>业务编码 → 节点标识映射（表级覆写，选填；已配置节点 BizCodes 时可留空）</span>
                          <FieldHelp doc={RULE_FIELD_HELP.ownerMapping} />
                        </div>
                        <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap', marginBottom: 8 }}>
                          <input
                            className="input"
                            style={{ width: 160 }}
                            placeholder="业务编码值，如 3313"
                            value={mapKey}
                            onChange={(e) => setMapKey(e.target.value)}
                          />
                          <ThemeSelect
                            className="select"
                            style={{ width: 230 }}
                            value={mapNodeId}
                            onChange={(e) => setMapNodeId(e.target.value)}
                          >
                            {nodes.map((n) => (
                              <option key={n.id} value={n.id}>
                                {levelLabel(n.level)} · {n.name}
                              </option>
                            ))}
                          </ThemeSelect>
                          <button className="btn btn-sm" type="button" onClick={addOwnerMapping}>
                            + 添加映射
                          </button>
                        </div>
                        {Object.entries(editing.owner_mapping || {}).length > 0 && (
                          <div style={{ display: 'flex', gap: 6, flexWrap: 'wrap' }}>
                            {Object.entries(editing.owner_mapping || {}).map(([k, v]) => (
                              <span key={k} className="badge badge-blue" style={{ gap: 6 }}>
                                {k} → {displayNodeName(nodeNameMap, v)}
                                <button
                                  type="button"
                                  style={{ background: 'none', border: 'none', color: 'inherit', cursor: 'pointer', padding: 0 }}
                                  onClick={() => {
                                    const next = { ...(editing.owner_mapping || {}) }
                                    delete next[k]
                                    setEditing({ ...editing, owner_mapping: next })
                                  }}
                                >
                                  ×
                                </button>
                              </span>
                            ))}
                          </div>
                        )}
                      </div>
                    )}
                  </div>
                )
              })()}

            {/* Column Include/Exclude */}
            <div style={{ marginTop: 14, display: 'grid', gap: 12 }}>
              <div className="field">
                <div className="field-label-row">
                  <span>排除不同步的列（黑名单，如本机缓存列、敏感列）</span>
                  <FieldHelp doc={RULE_FIELD_HELP.excludeColumns} />
                </div>
                <input
                  className="input mono"
                  placeholder="逗号分隔，例如：local_cache_tag, internal_secret"
                  value={excludeColsText}
                  onChange={(e) => setExcludeColsText(e.target.value)}
                />
                {editorMode === 'single' && editingTableMeta && (
                  <div className="chip-group" style={{ marginTop: 6 }}>
                    {editingTableMeta.columns.map((col) => {
                      const active = excludeColsText
                        .split(/[,，]/)
                        .map((s) => s.trim())
                        .includes(col)
                      return (
                        <button
                          key={col}
                          type="button"
                          className={`chip ${active ? 'chip-danger-selected' : ''}`}
                          onClick={() => toggleExcludeCol(col)}
                        >
                          {active && <Check size={11} />}
                          {col}
                        </button>
                      )
                    })}
                  </div>
                )}
              </div>

              <div className="field">
                <div className="field-label-row">
                  <span>仅同步指定列（白名单，留空代表同步除黑名单外全部列）</span>
                  <FieldHelp doc={RULE_FIELD_HELP.includeColumns} />
                </div>
                <input
                  className="input mono"
                  placeholder="留空同步全部列"
                  value={includeColsText}
                  onChange={(e) => setIncludeColsText(e.target.value)}
                />
                {editorMode === 'single' && editingTableMeta && (
                  <div className="chip-group" style={{ marginTop: 6 }}>
                    {editingTableMeta.columns.map((col) => {
                      const active = includeColsText
                        .split(/[,，]/)
                        .map((s) => s.trim())
                        .includes(col)
                      return (
                        <button
                          key={col}
                          type="button"
                          className={`chip ${active ? 'chip-selected' : ''}`}
                          onClick={() => toggleIncludeCol(col)}
                        >
                          {active && <Check size={11} />}
                          {col}
                        </button>
                      )
                    })}
                  </div>
                )}
              </div>
            </div>

            {/* Row Filters */}
            <div
              style={{
                marginTop: 14,
                padding: 14,
                background: 'rgba(251, 191, 36, 0.1)',
                border: '1px solid rgba(251, 191, 36, 0.3)',
                borderRadius: 12,
              }}
            >
              <div className="field-label-row" style={{ fontWeight: 600, fontSize: 13, color: '#fde68a', marginBottom: 8 }}>
                <span>行级条件过滤（仅同步满足条件的数据行；行退出作用域将自动撤回）</span>
                <FieldHelp doc={RULE_FIELD_HELP.rowFilters} buttonLabel="过滤举例" />
              </div>
              <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap', marginBottom: 8 }}>
                {editorMode === 'single' && editingTableMeta ? (
                  <ThemeSelect
                    className="select"
                    style={{ width: 170 }}
                    value={filterCol}
                    onChange={(e) => setFilterCol(e.target.value)}
                  >
                    <option value="">选择字段...</option>
                    {editingTableMeta.columns.map((c) => (
                      <option key={c} value={c}>
                        {c}
                      </option>
                    ))}
                  </ThemeSelect>
                ) : (
                  <input
                    className="input"
                    style={{ width: 160 }}
                    placeholder="字段名，如 status"
                    value={filterCol}
                    onChange={(e) => setFilterCol(e.target.value)}
                  />
                )}
                <ThemeSelect
                  className="select"
                  style={{ width: 150 }}
                  value={filterOp}
                  onChange={(e) => {
                    const nextOp = e.target.value
                    setFilterOp(nextOp)
                    if (UNARY_FILTER_OPS.has(nextOp)) setFilterVal('')
                  }}
                >
                  <option value="=">等于 (=)</option>
                  <option value="!=">不等于 (!=)</option>
                  <option value=">">大于 (&gt;)</option>
                  <option value=">=">大于等于 (&gt;=)</option>
                  <option value="<">小于 (&lt;)</option>
                  <option value="<=">小于等于 (&lt;=)</option>
                  <option value="contains">包含</option>
                  <option value="in">在列表中 (in)</option>
                  <option value="not_in">不在列表中</option>
                  <option value="is_null">为空 (IS NULL)</option>
                  <option value="is_not_null">非空 (IS NOT NULL)</option>
                </ThemeSelect>
                {!UNARY_FILTER_OPS.has(filterOp) && (
                  <input
                    className="input"
                    style={{ flex: 1, minWidth: 140 }}
                    placeholder="对比值，如 DRAFT"
                    value={filterVal}
                    onChange={(e) => setFilterVal(e.target.value)}
                  />
                )}
                <button className="btn btn-sm" type="button" onClick={addFilter}>
                  + 添加条件
                </button>
              </div>
              {(editing.row_filters || []).length > 0 && (
                <div style={{ display: 'flex', gap: 6, flexWrap: 'wrap' }}>
                  {(editing.row_filters || []).map((f, idx) => (
                    <span key={idx} className="badge badge-amber" style={{ gap: 6 }}>
                      {f.column} {filterOpLabel(f.op)}
                      {!UNARY_FILTER_OPS.has(f.op) ? ` ${String(f.value ?? '')}` : ''}
                      <button
                        type="button"
                        style={{ background: 'none', border: 'none', color: 'inherit', cursor: 'pointer', padding: 0 }}
                        onClick={() =>
                          setEditing({
                            ...editing,
                            row_filters: (editing.row_filters || []).filter((_, i) => i !== idx),
                          })
                        }
                      >
                        ×
                      </button>
                    </span>
                  ))}
                </div>
              )}
            </div>
            </details>
          </div>
        )}
      </Drawer>

      {snapshotRule && (
        <React.Suspense fallback={null}>
          <BootstrapDialog
            sources={enrichedNodes.filter((n) => n.level === 0)}
            targets={childNodes.filter((n) => resolveNodeStatus(n) === 'online')}
            rule={snapshotRule}
            onClose={() => setSnapshotRule(null)}
            onRefresh={onRefresh}
          />
        </React.Suspense>
      )}

      {/* Schema Discovery Result Modal */}
      <Modal
        open={!!discoveryReports}
        onClose={() => { setDiscoveryReports(null); setDiscoveryErrors({}) }}
        title={
          <span style={{ display: 'inline-flex', alignItems: 'center', gap: 8 }}>
            <Radar size={17} color="var(--cyan)" />
            全网表结构扫描与 DDL 自动发现报告
          </span>
        }
        width={680}
        footer={
          <button className="btn btn-primary" onClick={() => { setDiscoveryReports(null); setDiscoveryErrors({}) }}>
            知道了
          </button>
        }
      >
        {discoveryReports && (
          <div style={{ display: 'grid', gap: 12 }}>
            {Object.keys(discoveryErrors).length > 0 && (
              <div className="banner banner-warning" style={{ fontSize: 12 }}>
                <div>
                  <strong>以下节点扫描失败：</strong>
                  {Object.entries(discoveryErrors).map(([nid, msg]) => (
                    <div key={nid} className="mono" style={{ marginTop: 2 }}>
                      {displayNodeName(nodeNameMap, nid)}: {msg}
                    </div>
                  ))}
                </div>
              </div>
            )}
            {discoveryReports.map((rep) => {
              const addedColEntries = Object.entries(rep.added_columns || {})
              return (
                <div
                  key={rep.node_id}
                  style={{ padding: 12, borderRadius: 10, border: '1px solid var(--border)', background: 'rgba(10, 22, 43, 0.56)' }}
                >
                  <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 6 }}>
                    <strong>{displayNodeName(nodeNameMap, rep.node_id)}</strong>
                    <div style={{ display: 'flex', gap: 6 }}>
                      <span className="badge badge-blue">纳管 {rep.active_synced_tables?.length || 0} 表</span>
                      {rep.ddl_events_emitted > 0 && (
                        <span className="badge badge-purple">广播 DDL {rep.ddl_events_emitted} 条</span>
                      )}
                    </div>
                  </div>
                  <div style={{ fontSize: 12.5, color: 'var(--text-secondary)', display: 'grid', gap: 4 }}>
                    <div>
                      新发现纳管表：
                      {rep.discovered_tables && rep.discovered_tables.length > 0 ? (
                        <span className="mono" style={{ color: 'var(--success)', fontWeight: 600 }}>
                          {rep.discovered_tables.join(', ')}
                        </span>
                      ) : (
                        <span style={{ color: 'var(--text-muted)' }}>无</span>
                      )}
                    </div>
                    {addedColEntries.length > 0 && (
                      <div>
                        检测到新增列：
                        {addedColEntries.map(([t, cols]) => (
                          <span key={t} className="badge badge-cyan" style={{ marginLeft: 4 }}>
                            {t}: +{cols.join(',')}
                          </span>
                        ))}
                      </div>
                    )}
                    {rep.skipped_no_pk_tables && rep.skipped_no_pk_tables.length > 0 && (
                      <div style={{ color: 'var(--warning)' }}>
                        跳过无主键表：<span className="mono">{rep.skipped_no_pk_tables.join(', ')}</span>
                      </div>
                    )}
                    {rep.auto_inc_warn_tables && rep.auto_inc_warn_tables.length > 0 && (
                      <div style={{ color: 'var(--warning)' }}>
                        双写自增主键提醒：<span className="mono">{rep.auto_inc_warn_tables.join(', ')}</span>
                      </div>
                    )}
                  </div>
                </div>
              )
            })}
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
}, areRulesPagePropsEqual)
