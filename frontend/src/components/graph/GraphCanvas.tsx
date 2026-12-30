import React, { Suspense, useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { createPortal } from 'react-dom'
import {
  Background,
  BackgroundVariant,
  Connection,
  ConnectionMode,
  ControlButton,
  Controls,
  Edge,
  MarkerType,
  MiniMap,
  Node,
  OnNodesChange,
  ReactFlow,
  ReactFlowProvider,
  useReactFlow,
} from '@xyflow/react'
import '@xyflow/react/dist/style.css'
import '../../styles/graph-studio.css'
import {
  AlertTriangle,
  Check,
  Edit3,
  Eye,
  GitFork,
  HelpCircle,
  Layers,
  LayoutGrid,
  Maximize,
  Maximize2,
  Minimize2,
  Map as MapIcon,
  Moon,
  Orbit,
  Plus,
  RefreshCw,
  Rocket,
  RotateCcw,
  Save,
  Search,
  Shield,
  Sparkles,
  Sun,
} from 'lucide-react'
import {
  api,
  APIError,
  BastionConfig,
  DBConfig,
  EdgeRuleBinding,
  EdgeTableRule,
  GraphDiagnostic,
  GraphDiff,
  GraphDraftPayload,
  GraphEdgeStatusView,
  GraphNode,
  GraphNodePosition,
  GraphOverview,
  GraphStateResponse,
  GraphValidationReport,
  RuleTemplate,
  SubgraphGroup,
  SubgraphSummary,
  SyncEdge,
  ZonePolicy,
} from '../../api/client'
import { Navigate } from '../../utils/navigation'
import { ToastType } from '../../utils/labels'
import { Spinner } from '../Loading'
import { acquireBodyScrollLock, ConfirmDialog, ConfirmOptions, hasActiveModalOverlay } from '../Modal'
import { GlassNodeCard, GlassNodeData } from './GlassNodeCard'
import { FlowSyncEdge, FlowSyncEdgeData } from './FlowSyncEdge'
import { SubgraphGroupData, SubgraphGroupNode } from './SubgraphGroupNode'
import { GraphLintBar } from './GraphLintBar'
import { isEdgeTableRuleLossy, sanitizeDraftForAPI } from './graphRuleUtils'

const loadGraphNodeDrawer = () => import('./GraphNodeDrawer').then((m) => ({ default: m.GraphNodeDrawer }))
const loadEdgeRuleDrawer = () => import('./EdgeRuleDrawer').then((m) => ({ default: m.EdgeRuleDrawer }))
const loadRuleTemplatesModal = () => import('./RuleTemplatesModal').then((m) => ({ default: m.RuleTemplatesModal }))
const loadGraphPolicyGroupsModal = () =>
  import('./GraphPolicyGroupsModal').then((m) => ({ default: m.GraphPolicyGroupsModal }))
const loadGraphPublishModal = () => import('./GraphPublishModal').then((m) => ({ default: m.GraphPublishModal }))

const GraphNodeDrawer = React.lazy(loadGraphNodeDrawer)
const EdgeRuleDrawer = React.lazy(loadEdgeRuleDrawer)
const RuleTemplatesModal = React.lazy(loadRuleTemplatesModal)
const GraphPolicyGroupsModal = React.lazy(loadGraphPolicyGroupsModal)
const GraphPublishModal = React.lazy(loadGraphPublishModal)
import {
  BlueprintKind,
  buildBlueprintSubgraph,
  computeEdgeLabelPlacements,
  computeMultiSubgraphElkLayout,
  computeOrganicClusterLayout,
  computeParallelEdgeMap,
  computeSubgraphBounds,
  EdgeLabelInput,
  NODE_CARD_HEIGHT,
  NODE_CARD_WIDTH,
  pickSmartHandles,
  resolveEffectiveEdgeRulesClient,
  resolveSubgraphCollisions,
  SUBGRAPH_PALETTE,
} from './layoutUtils'

interface Props {
  graphOverview: GraphOverview | null
  graphState: GraphStateResponse | null
  canWrite?: boolean
  refreshing?: boolean
  onRefreshGraph: () => Promise<void> | void
  onGraphStateChange?: React.Dispatch<React.SetStateAction<GraphStateResponse | null>>
  onRefreshCluster: () => void
  onUnsavedStateChange?: (unsaved: boolean) => void
  onNavigate?: Navigate
  notify: (msg: string, type?: ToastType) => void
}

const NODE_TYPES = {
  glassNode: GlassNodeCard,
  subgraphBox: SubgraphGroupNode,
}

const EDGE_TYPES = {
  syncEdge: FlowSyncEdge,
}

const TOPO_THEME_KEY = 'treesync_topo_theme'
const EMPTY_SUBGRAPHS: SubgraphSummary[] = []
const EMPTY_NODES_MAP: Record<string, GraphNode> = {}
const EMPTY_RF_NODES: Node[] = []
const EMPTY_DIFF: GraphDiff = { has_changes: false }
const EMPTY_TEMPLATES: RuleTemplate[] = []
const EMPTY_BINDINGS: Record<string, EdgeRuleBinding> = {}
const EMPTY_GROUPS: Record<string, SubgraphGroup> = {}
const EMPTY_ZONE_POLICIES: ZonePolicy[] = []

function canonicalizeValue(v: unknown): unknown {
  if (Array.isArray(v)) return v.map(canonicalizeValue)
  if (v && typeof v === 'object') {
    const out: Record<string, unknown> = {}
    for (const key of Object.keys(v as Record<string, unknown>).sort()) {
      const child = (v as Record<string, unknown>)[key]
      if (child !== undefined) {
        out[key] = canonicalizeValue(child)
      }
    }
    return out
  }
  return v
}

function canonicalJSON(v: unknown): string {
  return JSON.stringify(canonicalizeValue(v))
}

function stripEmptyObjectFields(obj: Record<string, unknown>): Record<string, unknown> {
  const out: Record<string, unknown> = {}
  for (const [k, v] of Object.entries(obj)) {
    if (v === undefined || v === null || v === '' || v === 0 || v === false) continue
    if (Array.isArray(v) && v.length === 0) continue
    if (typeof v === 'object' && !Array.isArray(v) && Object.keys(v as Record<string, unknown>).length === 0) continue
    out[k] = v
  }
  return out
}

function normalizeBastionForDiff(b?: BastionConfig): Record<string, unknown> | undefined {
  if (!b) return undefined
  const clean = stripEmptyObjectFields(b as unknown as Record<string, unknown>)
  if (Object.keys(clean).length === 0) return undefined
  return clean
}

function normalizeDBForDiff(db?: DBConfig): Record<string, unknown> {
  if (!db) return {}
  return stripEmptyObjectFields(db as unknown as Record<string, unknown>)
}

function normalizeNodeForDiff(n: GraphNode): Record<string, unknown> {
  const { position: _pos, db, ...rest } = n
  void _pos
  return {
    ...stripEmptyObjectFields(rest as unknown as Record<string, unknown>),
    id: n.id,
    name: n.name,
    priority: n.priority ?? 0,
    endpoint: n.endpoint ?? '',
    online: Boolean(n.online),
    db: normalizeDBForDiff(db),
  }
}

function normalizeRuleForDiff(r: EdgeTableRule): Record<string, unknown> {
  const clean = stripEmptyObjectFields(r as unknown as Record<string, unknown>)
  return {
    ...clean,
    id: r.id,
    enabled: Boolean(r.enabled),
    source_table: r.source_table,
    conflict_strategy: r.conflict_strategy,
    schema_mismatch_policy: r.schema_mismatch_policy,
  }
}

function normalizeEdgeForDiff(e: SyncEdge): Record<string, unknown> {
  const { bastion, ...rest } = e
  const cleanBastion = normalizeBastionForDiff(bastion)
  return {
    ...stripEmptyObjectFields(rest as unknown as Record<string, unknown>),
    id: e.id,
    source_node_id: e.source_node_id,
    target_node_id: e.target_node_id,
    bidirectional: Boolean(e.bidirectional),
    enabled: Boolean(e.enabled),
    dial_direction: e.dial_direction,
    sync_mode: e.sync_mode,
    relay_policy: e.relay_policy,
    ...(cleanBastion ? { bastion: cleanBastion } : {}),
  }
}

function normalizeBindingForDiff(b?: EdgeRuleBinding): Record<string, unknown> | undefined {
  if (!b) return undefined
  const tplId = (b.template_id || '').trim()
  const rules = (b.table_rules || []).map(normalizeRuleForDiff)
  if (!tplId && rules.length === 0) return undefined
  return {
    edge_id: b.edge_id,
    ...(tplId ? { template_id: tplId } : {}),
    ...(rules.length > 0 ? { table_rules: rules } : {}),
  }
}

function normalizeTemplateForDiff(t: RuleTemplate): Record<string, unknown> {
  return {
    id: t.id,
    name: t.name,
    ...(t.description ? { description: t.description } : {}),
    table_rules: (t.table_rules || []).map(normalizeRuleForDiff),
  }
}

function normalizeGroupForDiff(g: SubgraphGroup): Record<string, unknown> {
  return {
    ...stripEmptyObjectFields(g as unknown as Record<string, unknown>),
    id: g.id,
    name: g.name,
  }
}

function normalizeZonePolicyForDiff(z: ZonePolicy): Record<string, unknown> {
  return {
    ...stripEmptyObjectFields(z as unknown as Record<string, unknown>),
    from_zone: z.from_zone,
    to_zone: z.to_zone,
    allowed: Boolean(z.allowed),
  }
}

function deepClone<T>(v: T): T {
  return JSON.parse(JSON.stringify(v)) as T
}

function pruneDanglingEdgeRefs(edges: Record<string, SyncEdge>, removedIds: Set<string>) {
  if (removedIds.size === 0) return
  for (const e of Object.values(edges)) {
    if (e.relay_from_edge_ids?.length) {
      e.relay_from_edge_ids = e.relay_from_edge_ids.filter((id) => !removedIds.has(id))
    }
    if (e.failover_edge_ids?.length) {
      e.failover_edge_ids = e.failover_edge_ids.filter((id) => !removedIds.has(id))
    }
  }
}

const GraphCanvasInner: React.FC<Props> = ({
  graphOverview,
  graphState,
  canWrite = true,
  refreshing,
  onRefreshGraph,
  onGraphStateChange,
  onRefreshCluster,
  onUnsavedStateChange,
  onNavigate,
  notify,
}) => {
  const rf = useReactFlow()
  const [editMode, setEditMode] = useState(false)
  const editModeRef = useRef(false)
  editModeRef.current = editMode
  const graphStateRef = useRef<GraphStateResponse | null>(graphState)
  graphStateRef.current = graphState
  const [workingDraft, setWorkingDraft] = useState<GraphDraftPayload | null>(null)
  const workingDraftRef = useRef<GraphDraftPayload | null>(null)
  workingDraftRef.current = workingDraft

  // Monitor-mode local layout position overrides (kept strictly separate from unpublished Edit drafts!)
  const [monitorPositions, setMonitorPositions] = useState<Record<string, GraphNodePosition>>({})
  const monitorPositionsRef = useRef<Record<string, GraphNodePosition>>({})
  monitorPositionsRef.current = monitorPositions

  const [liveValidation, setLiveValidation] = useState<GraphValidationReport | null>(null)
  const [layoutDirty, setLayoutDirty] = useState(false)
  const [savingLayout, setSavingLayout] = useState(false)
  const [layoutSaveStatus, setLayoutSaveStatus] = useState<'idle' | 'saving' | 'saved' | 'error'>('idle')
  const [savingDraft, setSavingDraft] = useState(false)
  const [draftSaveError, setDraftSaveError] = useState<string | null>(null)
  const draftSaveErrorRef = useRef<string | null>(null)
  draftSaveErrorRef.current = draftSaveError
  const [blueprintMenuOpen, setBlueprintMenuOpen] = useState(false)
  const [blueprintMenuPos, setBlueprintMenuPos] = useState<{ top: number; left: number } | null>(null)
  const [stripHelpOpen, setStripHelpOpen] = useState(false)
  const blueprintTriggerRef = useRef<HTMLButtonElement | null>(null)
  const blueprintMenuRef = useRef<HTMLDivElement | null>(null)
  const stripHelpWrapRef = useRef<HTMLDivElement | null>(null)
  const fitTimerRef = useRef<number>(0)
  const [searchQuery, setSearchQuery] = useState('')
  const [lineageNodeId, setLineageNodeId] = useState<string | null>(null)
  const [focusedDiagIds, setFocusedDiagIds] = useState<{ nodes: Set<string>; edges: Set<string> } | null>(null)
  const [fullscreen, setFullscreen] = useState(false)
  const [showMinimap, setShowMinimap] = useState(false)
  const [lightCanvas, setLightCanvas] = useState(() => {
    try {
      return localStorage.getItem(TOPO_THEME_KEY) === 'light'
    } catch {
      return false
    }
  })

  // Drawers & Modals (store nodeId rather than a point-in-time GraphNode snapshot so Monitor/Edit live updates never go stale!)
  const [nodeDrawer, setNodeDrawer] = useState<{ open: boolean; mode: 'create' | 'edit'; nodeId: string | null }>({
    open: false,
    mode: 'create',
    nodeId: null,
  })
  const [edgeDrawer, setEdgeDrawer] = useState<{ open: boolean; edgeId: string | null }>({
    open: false,
    edgeId: null,
  })
  const [templatesOpen, setTemplatesOpen] = useState(false)
  const [policyGroupsOpen, setPolicyGroupsOpen] = useState(false)
  const [publishOpen, setPublishOpen] = useState(false)
  const [confirmState, setConfirmState] = useState<{
    options: ConfirmOptions
    action: () => Promise<void> | void
  } | null>(null)
  const [confirmBusy, setConfirmBusy] = useState(false)

  const mountedRef = useRef(true)
  const validateTimerRef = useRef<number>(0)
  const validateSeqRef = useRef<number>(0)
  const draftEpochRef = useRef<number>(0)
  const layoutRunSeqRef = useRef<number>(0)
  const layoutSaveSeqRef = useRef<number>(0)
  const pendingLayoutSavesRef = useRef<number>(0)
  const layoutSaveTimerRef = useRef<number>(0)
  const layoutBadgeTimerRef = useRef<number>(0)
  const draftSaveChainRef = useRef<Promise<void>>(Promise.resolve())
  const pendingDraftSavesRef = useRef(0)
  const didInitialFitRef = useRef(false)
  const isDraggingRef = useRef(false)
  const [dragEndTick, setDragEndTick] = useState(0)
  const viewportRef = useRef<HTMLDivElement | null>(null)
  const [flowNodes, setFlowNodes] = useState<Node[]>([])
  const flowNodesRef = useRef<Node[]>([])
  flowNodesRef.current = flowNodes

  /**
   * Computes exact world bounding box for target nodes (including translucent subgraph boxes)
   * and centers them inside the SAFE visible canvas region (clearing the bottom floating GraphLintBar
   * and bottom-left zoom controls so neither full-graph load nor single-subgraph focus ever clips!).
   */
  const fitNodesCleanly = useCallback(
    (targetIds?: string[], duration = 340, nodesOverride?: Node[]) => {
      const el = viewportRef.current
      const list = nodesOverride ?? flowNodesRef.current
      if (!el || list.length === 0) return
      const rect = el.getBoundingClientRect()
      if (rect.width < 80 || rect.height < 80) return

      const idSet = targetIds && targetIds.length > 0 ? new Set(targetIds) : null
      let minX = Infinity
      let minY = Infinity
      let maxX = -Infinity
      let maxY = -Infinity

      for (const n of list) {
        if (idSet && !idSet.has(n.id)) continue
        const x = n.position?.x ?? 0
        const y = n.position?.y ?? 0
        let w = NODE_CARD_WIDTH
        let h = NODE_CARD_HEIGHT
        if (n.type === 'subgraphBox') {
          const d = n.data as SubgraphGroupData | undefined
          w = d?.width || Number(n.style?.width) || 380
          h = d?.height || Number(n.style?.height) || 260
        } else {
          w = n.measured?.width || NODE_CARD_WIDTH
          h = n.measured?.height || NODE_CARD_HEIGHT
        }
        minX = Math.min(minX, x)
        minY = Math.min(minY, y)
        maxX = Math.max(maxX, x + w)
        maxY = Math.max(maxY, y + h)
      }
      if (!Number.isFinite(minX) || !Number.isFinite(maxX)) return

      const padLeft = 58
      const padRight = 24
      const padTop = 20
      // If the canvas partially extends below the browser window fold (e.g. draft banner or compact DPI),
      // frame strictly inside the currently visible above-the-fold height too.
      const isFs = Boolean(el.closest('.is-fullscreen'))
      const visibleH =
        !isFs && rect.top >= 0 && rect.bottom > window.innerHeight
          ? Math.max(200, window.innerHeight - rect.top - 8)
          : rect.height
      const padBottom = visibleH < rect.height ? 20 : 68 // Clears bottom floating GraphLintBar cleanly!
      const availW = Math.max(120, rect.width - padLeft - padRight)
      const availH = Math.max(120, visibleH - padTop - padBottom)
      const boxW = Math.max(1, maxX - minX)
      const boxH = Math.max(1, maxY - minY)

      const maxZoom = idSet ? 1.15 : 1.05
      const zoom = Math.max(0.15, Math.min(maxZoom, availW / boxW, availH / boxH))
      const centerX = (minX + maxX) / 2
      const centerY = (minY + maxY) / 2
      const targetScreenX = padLeft + availW / 2
      const targetScreenY = padTop + availH / 2

      rf.setViewport(
        {
          x: Math.round(targetScreenX - centerX * zoom),
          y: Math.round(targetScreenY - centerY * zoom),
          zoom,
        },
        { duration },
      )
    },
    [rf],
  )

  // Ensure timers are always cleared on unmount and cancel late async callbacks
  useEffect(() => {
    mountedRef.current = true
    return () => {
      mountedRef.current = false
      window.clearTimeout(validateTimerRef.current)
      window.clearTimeout(layoutSaveTimerRef.current)
      window.clearTimeout(layoutBadgeTimerRef.current)
      window.clearTimeout(fitTimerRef.current)
    }
  }, [])

  // Notify parent (App.tsx tab-switch guard) & register browser beforeunload protection while draft save is pending/failed
  const hasUnsavedDraftChanges = editMode && (savingDraft || Boolean(draftSaveError))
  useEffect(() => {
    onUnsavedStateChange?.(hasUnsavedDraftChanges)
    return () => {
      onUnsavedStateChange?.(false)
    }
  }, [hasUnsavedDraftChanges, onUnsavedStateChange])

  useEffect(() => {
    if (!hasUnsavedDraftChanges) return
    const onBeforeUnload = (e: BeforeUnloadEvent) => {
      e.preventDefault()
      e.returnValue = ''
    }
    window.addEventListener('beforeunload', onBeforeUnload)
    return () => window.removeEventListener('beforeunload', onBeforeUnload)
  }, [hasUnsavedDraftChanges])

  // Opportunistically prefetch edit overlays when entering Edit mode so first drawer/modal click feels instant
  useEffect(() => {
    if (!editMode) return
    void loadGraphNodeDrawer()
    void loadEdgeRuleDrawer()
    void loadGraphPublishModal()
  }, [editMode])

  // Reset isDraggingRef if drag is interrupted by window blur, fullscreen toggle, or permission change
  useEffect(() => {
    const clearDrag = () => {
      if (isDraggingRef.current) {
        isDraggingRef.current = false
        setDragEndTick((t) => t + 1)
      }
    }
    window.addEventListener('blur', clearDrag)
    return () => window.removeEventListener('blur', clearDrag)
  }, [])

  useEffect(() => {
    if (isDraggingRef.current) {
      isDraggingRef.current = false
      setDragEndTick((t) => t + 1)
    }
  }, [fullscreen, canWrite])

  // Force exit editMode if permissions downgrade to read-only viewer
  useEffect(() => {
    if (!canWrite && editMode) setEditMode(false)
  }, [canWrite, editMode])

  // Persist LIVE canvas node positions (Monitor mode ONLY — sequence-guarded to prevent drag snap-back!)
  const autoSaveLivePositions = useCallback(
    (nodesMap: Record<string, GraphNode>, groups?: Record<string, SubgraphGroup>) => {
      if (!canWrite) return
      const positions: Record<string, GraphNodePosition> = {}
      for (const [id, n] of Object.entries(nodesMap)) {
        if (n?.position) positions[id] = { x: Math.round(n.position.x), y: Math.round(n.position.y) }
      }
      window.clearTimeout(layoutSaveTimerRef.current)
      window.clearTimeout(layoutBadgeTimerRef.current)
      const seq = ++layoutSaveSeqRef.current
      setLayoutDirty(true)
      setLayoutSaveStatus('saving')
      layoutSaveTimerRef.current = window.setTimeout(() => {
        layoutSaveTimerRef.current = 0
        pendingLayoutSavesRef.current += 1
        api
          .saveGraphLayout(positions, groups)
          .then(() => {
            if (!mountedRef.current || seq !== layoutSaveSeqRef.current) return
            setLayoutDirty(false)
            setLayoutSaveStatus('saved')
            // Sync saved live positions via functional updater so stale graphState closures never snap back!
            onGraphStateChange?.((prev) => {
              if (!prev?.live?.graph) return prev
              const nextLiveNodes: Record<string, GraphNode> = {}
              for (const [id, gn] of Object.entries(prev.live.graph.nodes || {})) {
                nextLiveNodes[id] = positions[id] ? { ...gn, position: positions[id] } : gn
              }
              return {
                ...prev,
                live: {
                  ...prev.live,
                  graph: {
                    ...prev.live.graph,
                    nodes: nextLiveNodes,
                    ...(groups ? { groups } : {}),
                  },
                },
              }
            })
            layoutBadgeTimerRef.current = window.setTimeout(() => {
              if (mountedRef.current && seq === layoutSaveSeqRef.current) {
                setLayoutSaveStatus('idle')
              }
            }, 2200)
          })
          .catch(() => {
            if (!mountedRef.current || seq !== layoutSaveSeqRef.current) return
            setLayoutDirty(true)
            setLayoutSaveStatus('error')
          })
          .finally(() => {
            pendingLayoutSavesRef.current = Math.max(0, pendingLayoutSavesRef.current - 1)
          })
      }, 150)
    },
    [canWrite, onGraphStateChange],
  )

  // Synchronize workingDraft from server when NOT actively editing (keep monitorPositions while a save is pending/in-flight!)
  useEffect(() => {
    if (!graphState) return
    if (!editMode) {
      const source = graphState.draft || graphState.live
      setWorkingDraft(deepClone(source))
      setLiveValidation(graphState.validation || null)
      if (!layoutDirty && pendingLayoutSavesRef.current === 0 && layoutSaveTimerRef.current === 0) {
        setMonitorPositions({})
      }
    }
  }, [graphState, editMode, layoutDirty])

  // Debounced server-side static validation whenever workingDraft mutates in Edit mode
  const runValidation = useCallback((draft: GraphDraftPayload) => {
    window.clearTimeout(validateTimerRef.current)
    const seq = ++validateSeqRef.current
    const epoch = draftEpochRef.current
    validateTimerRef.current = window.setTimeout(() => {
      api
        .validateGraphDraft(sanitizeDraftForAPI(draft))
        .then((rep) => {
          if (mountedRef.current && seq === validateSeqRef.current && epoch === draftEpochRef.current) {
            setLiveValidation(rep)
          }
        })
        .catch(() => {})
    }, 180)
  }, [])

  // Serialized draft persistence — ref-counted savingDraft, epoch-guarded, mounted-guarded, enforcing expected_version!
  const persistDraftSerialized = useCallback(
    (nextDraft: GraphDraftPayload) => {
      const epoch = draftEpochRef.current
      pendingDraftSavesRef.current += 1
      setSavingDraft(true)
      draftSaveChainRef.current = draftSaveChainRef.current
        .then(() => {
          if (!mountedRef.current || epoch !== draftEpochRef.current) return
          const payload = sanitizeDraftForAPI(nextDraft)
          const expectedVer = payload.base_version && payload.base_version > 0 ? payload.base_version : undefined
          return api
            .saveGraphDraft(payload, expectedVer)
            .then((st) => {
              if (!mountedRef.current || epoch !== draftEpochRef.current) return
              setDraftSaveError(null)
              if (st.validation) setLiveValidation(st.validation)
              onGraphStateChange?.(st)
            })
            .catch((e: unknown) => {
              if (!mountedRef.current || epoch !== draftEpochRef.current) return
              if (e instanceof APIError && e.status === 409) {
                const conflictMsg = '草稿版本冲突：其他管理员已发布更新版本的拓扑配置，请点击「放弃草稿」或打开发布弹窗处理冲突。'
                setDraftSaveError(conflictMsg)
                notify(conflictMsg, 'warning')
                onRefreshGraph()
                return
              }
              const errMsg = `草稿保存失败：${(e as Error).message}`
              setDraftSaveError(errMsg)
              notify(errMsg, 'error')
            })
        })
        .finally(() => {
          pendingDraftSavesRef.current = Math.max(0, pendingDraftSavesRef.current - 1)
          if (mountedRef.current && pendingDraftSavesRef.current === 0) setSavingDraft(false)
        })
    },
    [notify, onGraphStateChange, onRefreshGraph],
  )

  const handleRetrySaveDraft = useCallback(() => {
    if (!canWrite || !workingDraftRef.current) return
    persistDraftSerialized(workingDraftRef.current)
  }, [canWrite, persistDraftSerialized])

  const handleExitEditMode = useCallback(async () => {
    if (!editModeRef.current) return
    if (pendingDraftSavesRef.current > 0) {
      await draftSaveChainRef.current.catch(() => {})
      if (!mountedRef.current) return
    }
    if (draftSaveErrorRef.current) {
      setConfirmState({
        options: {
          title: '存在未成功保存至服务端的草稿修改',
          message: (
            <div style={{ display: 'grid', gap: 6 }}>
              <div>当前编排草稿最近一次保存失败：{draftSaveErrorRef.current}</div>
              <div>直接退出监控视图将丢弃本地未保存修改；建议先取消并点击右下角「重试保存」。</div>
            </div>
          ),
          confirmText: '强制退出并丢弃未保存修改',
          cancelText: '返回编排并重试',
          tone: 'warning',
        },
        action: () => {
          setDraftSaveError(null)
          setEditMode(false)
          setFocusedDiagIds(null)
        },
      })
      return
    }
    setEditMode(false)
    setFocusedDiagIds(null)
  }, [])

  const mutateDraft = useCallback(
    (updater: (prev: GraphDraftPayload) => GraphDraftPayload, autoPersist = true) => {
      const base = workingDraftRef.current || graphState?.draft || graphState?.live
      if (!base) return
      const next = updater(deepClone(base))
      workingDraftRef.current = next
      setWorkingDraft(next)
      runValidation(next)
      if (autoPersist && canWrite) {
        persistDraftSerialized(next)
      }
    },
    [canWrite, graphState, persistDraftSerialized, runValidation],
  )

  // Monitor mode ALWAYS displays LIVE published topology (+ any local Monitor layout drags).
  // Edit mode ALWAYS displays workingDraft (seeded from draft || live).
  const livePayloadWithLocalPositions = useMemo<GraphDraftPayload | null>(() => {
    const live = graphState?.live
    if (!live?.graph) return null
    const posKeys = Object.keys(monitorPositions)
    if (posKeys.length === 0) return live
    const nextNodes: Record<string, GraphNode> = {}
    for (const [id, n] of Object.entries(live.graph.nodes || {})) {
      const override = monitorPositions[id]
      nextNodes[id] = override ? { ...n, position: override } : n
    }
    return { ...live, graph: { ...live.graph, nodes: nextNodes } }
  }, [graphState?.live, monitorPositions])

  const activePayload = useMemo<GraphDraftPayload | null>(() => {
    if (editMode) return workingDraft || graphState?.draft || graphState?.live || null
    return livePayloadWithLocalPositions
  }, [editMode, workingDraft, graphState, livePayloadWithLocalPositions])

  const activeGraph = activePayload?.graph
  const activeValidation = editMode
    ? liveValidation || graphState?.validation || null
    : graphOverview?.validation || graphState?.validation || liveValidation

  // Compute client-side quick diff between live and workingDraft (separating pure layout moves from structural edits!)
  const liveDiff = useMemo<GraphDiff>(() => {
    const live = graphState?.live
    if (!editMode || !live?.graph || !workingDraft?.graph) {
      return EMPTY_DIFF
    }
    const addedNodes: string[] = []
    const updatedNodes: string[] = []
    const removedNodes: string[] = []
    const addedEdges: string[] = []
    const updatedEdges: string[] = []
    const removedEdges: string[] = []
    let posChanged = false

    for (const [id, n] of Object.entries(workingDraft.graph.nodes || {})) {
      const liveNode = live.graph.nodes[id]
      if (!liveNode) {
        addedNodes.push(id)
      } else {
        if (
          Math.round(liveNode.position?.x ?? 0) !== Math.round(n.position?.x ?? 0) ||
          Math.round(liveNode.position?.y ?? 0) !== Math.round(n.position?.y ?? 0)
        ) {
          posChanged = true
        }
        if (canonicalJSON(normalizeNodeForDiff(liveNode)) !== canonicalJSON(normalizeNodeForDiff(n))) {
          updatedNodes.push(id)
        }
      }
    }
    for (const id of Object.keys(live.graph.nodes || {})) {
      if (!workingDraft.graph.nodes[id]) removedNodes.push(id)
    }
    for (const [id, e] of Object.entries(workingDraft.graph.edges || {})) {
      if (!live.graph.edges[id]) addedEdges.push(id)
      else if (
        canonicalJSON(normalizeEdgeForDiff(live.graph.edges[id])) !== canonicalJSON(normalizeEdgeForDiff(e)) ||
        canonicalJSON(normalizeBindingForDiff(live.edge_bindings?.[id])) !==
          canonicalJSON(normalizeBindingForDiff(workingDraft.edge_bindings?.[id]))
      ) {
        updatedEdges.push(id)
      }
    }
    for (const id of Object.keys(live.graph.edges || {})) {
      if (!workingDraft.graph.edges[id]) removedEdges.push(id)
    }
    const tplChange =
      canonicalJSON((live.rule_templates || []).map(normalizeTemplateForDiff)) !==
      canonicalJSON((workingDraft.rule_templates || []).map(normalizeTemplateForDiff))
    const liveGroupsNorm: Record<string, unknown> = {}
    for (const [gid, g] of Object.entries(live.graph.groups || {})) liveGroupsNorm[gid] = normalizeGroupForDiff(g)
    const draftGroupsNorm: Record<string, unknown> = {}
    for (const [gid, g] of Object.entries(workingDraft.graph.groups || {})) draftGroupsNorm[gid] = normalizeGroupForDiff(g)
    const groupChange = canonicalJSON(liveGroupsNorm) !== canonicalJSON(draftGroupsNorm)
    const zoneChange =
      canonicalJSON((live.graph.zone_policies || []).map(normalizeZonePolicyForDiff)) !==
      canonicalJSON((workingDraft.graph.zone_policies || []).map(normalizeZonePolicyForDiff))
    const structuralChange =
      addedNodes.length > 0 ||
      updatedNodes.length > 0 ||
      removedNodes.length > 0 ||
      addedEdges.length > 0 ||
      updatedEdges.length > 0 ||
      removedEdges.length > 0 ||
      tplChange ||
      zoneChange
    const hasChanges = structuralChange || posChanged || groupChange
    return {
      has_changes: hasChanges,
      added_nodes: addedNodes,
      updated_nodes: updatedNodes,
      removed_nodes: removedNodes,
      added_edges: addedEdges,
      updated_edges: updatedEdges,
      removed_edges: removedEdges,
      template_change: tplChange || zoneChange,
      layout_only: hasChanges && !structuralChange,
    }
  }, [editMode, graphState, workingDraft])

  const statsMap = useMemo(() => {
    const m = new Map<string, NonNullable<typeof graphOverview>['nodes'][number]>()
    for (const st of graphOverview?.nodes || []) {
      m.set(st.node_id, st)
    }
    return m
  }, [graphOverview])

  const edgeStatusMap = useMemo(() => {
    const m = new Map<string, GraphEdgeStatusView>()
    for (const ev of graphOverview?.edges || []) {
      if (ev.edge) m.set(ev.edge.id, ev)
    }
    return m
  }, [graphOverview])

  const diagSets = useMemo(() => {
    const errNodes = new Set<string>()
    const errEdges = new Set<string>()
    const warnNodes = new Set<string>()
    const warnEdges = new Set<string>()
    for (const d of activeValidation?.errors || []) {
      d.node_ids?.forEach((id) => errNodes.add(id))
      d.edge_ids?.forEach((id) => errEdges.add(id))
    }
    for (const d of activeValidation?.warnings || []) {
      d.node_ids?.forEach((id) => warnNodes.add(id))
      d.edge_ids?.forEach((id) => warnEdges.add(id))
    }
    return { errNodes, errEdges, warnNodes, warnEdges }
  }, [activeValidation])

  // Upstream & downstream lineage highlighting in Monitor mode
  const lineageSets = useMemo(() => {
    if (!lineageNodeId || !activeGraph) return null
    const visitedNodes = new Set<string>([lineageNodeId])
    const visitedEdges = new Set<string>()
    const allEdges = Object.values(activeGraph.edges || {})

    const fwdQ = [lineageNodeId]
    const fwdSeen = new Set<string>([lineageNodeId])
    while (fwdQ.length > 0) {
      const cur = fwdQ.shift()!
      for (const e of allEdges) {
        if (!e.enabled) continue
        if (e.source_node_id === cur) {
          visitedEdges.add(e.id)
          visitedNodes.add(e.target_node_id)
          if (!fwdSeen.has(e.target_node_id)) {
            fwdSeen.add(e.target_node_id)
            fwdQ.push(e.target_node_id)
          }
        } else if (e.bidirectional && e.target_node_id === cur) {
          visitedEdges.add(e.id)
          visitedNodes.add(e.source_node_id)
          if (!fwdSeen.has(e.source_node_id)) {
            fwdSeen.add(e.source_node_id)
            fwdQ.push(e.source_node_id)
          }
        }
      }
    }
    const bwdQ = [lineageNodeId]
    const bwdSeen = new Set<string>([lineageNodeId])
    while (bwdQ.length > 0) {
      const cur = bwdQ.shift()!
      for (const e of allEdges) {
        if (!e.enabled) continue
        if (e.target_node_id === cur) {
          visitedEdges.add(e.id)
          visitedNodes.add(e.source_node_id)
          if (!bwdSeen.has(e.source_node_id)) {
            bwdSeen.add(e.source_node_id)
            bwdQ.push(e.source_node_id)
          }
        } else if (e.bidirectional && e.source_node_id === cur) {
          visitedEdges.add(e.id)
          visitedNodes.add(e.target_node_id)
          if (!bwdSeen.has(e.target_node_id)) {
            bwdSeen.add(e.target_node_id)
            bwdQ.push(e.target_node_id)
          }
        }
      }
    }
    return { nodes: visitedNodes, edges: visitedEdges }
  }, [lineageNodeId, activeGraph])

  const rawSubgraphs =
    (editMode ? activeValidation?.subgraphs : graphOverview?.subgraphs || activeValidation?.subgraphs) || EMPTY_SUBGRAPHS
  const prevSubgraphsRef = useRef<{ sig: string; list: SubgraphSummary[] }>({ sig: '', list: EMPTY_SUBGRAPHS })
  const subgraphs = useMemo(() => {
    const sig = rawSubgraphs
      .map(
        (sg) =>
          `${sg.id}|${sg.name || ''}|${sg.topology_shape || ''}|${sg.has_cycle ? 1 : 0}${sg.has_diamond ? 1 : 0}${sg.has_fan_in ? 1 : 0}|${(sg.node_ids || []).join(',')}|${(sg.edge_ids || []).join(',')}`,
      )
      .join(';')
    if (sig === prevSubgraphsRef.current.sig) {
      return prevSubgraphsRef.current.list
    }
    prevSubgraphsRef.current = { sig, list: rawSubgraphs }
    return rawSubgraphs
  }, [rawSubgraphs])

  const handleFocusSubgraph = useCallback(
    (sgId: string) => {
      const sg = subgraphs.find((s) => s.id === sgId)
      const nids = sg?.node_ids || []
      if (nids.length === 0) return
      // Include BOTH the translucent subgraph container box (header + padding) AND all member nodes
      fitNodesCleanly([`sg-box-${sgId}`, ...nids], 420)
    },
    [fitNodesCleanly, subgraphs],
  )

  const handleSelectEdge = useCallback((edgeId: string) => {
    setEdgeDrawer({ open: true, edgeId })
  }, [])

  const handleQuickEditNode = useCallback(
    (nodeId: string) => {
      if (!activeGraph?.nodes?.[nodeId]) return
      setNodeDrawer({ open: true, mode: 'edit', nodeId })
    },
    [activeGraph],
  )

  // Auto-prune stale lineage highlight & ghost edit nodeDrawer if node disappears or switching into Edit mode
  useEffect(() => {
    if (lineageNodeId && (editMode || !activeGraph?.nodes?.[lineageNodeId])) {
      setLineageNodeId(null)
    }
  }, [lineageNodeId, editMode, activeGraph])

  useEffect(() => {
    if (nodeDrawer.open && nodeDrawer.mode === 'edit' && nodeDrawer.nodeId && !activeGraph?.nodes?.[nodeDrawer.nodeId]) {
      setNodeDrawer({ open: false, mode: 'create', nodeId: null })
    }
  }, [nodeDrawer, activeGraph])

  const nodeColorMap = useMemo(() => {
    const m = new Map<string, string>()
    subgraphs.forEach((sg, idx) => {
      const color = SUBGRAPH_PALETTE[idx % SUBGRAPH_PALETTE.length]
      ;(sg.node_ids || []).forEach((id) => {
        const gn = activeGraph?.nodes?.[id]
        const grpColor = gn?.group_id ? activeGraph?.groups?.[gn.group_id]?.color : undefined
        m.set(id, grpColor || color)
      })
    })
    return m
  }, [subgraphs, activeGraph])

  const searchTerm = searchQuery.trim().toLowerCase()

  const displayNodesMap = useMemo<Record<string, GraphNode>>(() => {
    if (!activeGraph?.nodes) return EMPTY_NODES_MAP
    if (subgraphs.length < 2) return activeGraph.nodes
    return resolveSubgraphCollisions(activeGraph.nodes, subgraphs, activeGraph.groups).nodes
  }, [activeGraph, subgraphs])

  const desiredNodes = useMemo<Node[]>(() => {
    if (!activeGraph) return EMPTY_RF_NODES
    const out: Node[] = []

    const bounds = computeSubgraphBounds(displayNodesMap, subgraphs, activeGraph.groups)
    const boxNameCounts = new Map<string, number>()
    for (const b of bounds) boxNameCounts.set(b.name, (boxNameCounts.get(b.name) || 0) + 1)
    const sgById = new Map(subgraphs.map((s) => [s.id, s]))

    for (const b of bounds) {
      const sgObj = sgById.get(b.id)
      const firstNode = sgObj?.node_ids?.[0] ? displayNodesMap[sgObj.node_ids[0]] : undefined
      const boxLabel =
        (boxNameCounts.get(b.name) || 0) > 1 && b.nodeCount === 1 && firstNode
          ? `${firstNode.name} (独立)`
          : b.name
      out.push({
        id: `sg-box-${b.id}`,
        type: 'subgraphBox',
        position: { x: b.x, y: b.y },
        draggable: false,
        selectable: false,
        focusable: false,
        zIndex: -10,
        style: { width: b.width, height: b.height, pointerEvents: 'none' },
        data: {
          label: boxLabel,
          color: b.color,
          shape: b.shape,
          nodeCount: b.nodeCount,
          edgeCount: b.edgeCount,
          hasCycle: b.hasCycle,
          hasFanIn: b.hasFanIn,
          width: b.width,
          height: b.height,
          onFocusSubgraph: handleFocusSubgraph,
        } satisfies SubgraphGroupData,
      })
    }

    const addedNodeSet = new Set(liveDiff.added_nodes || [])
    const editedNodeSet = new Set(liveDiff.updated_nodes || [])
    const highlightSet = focusedDiagIds || lineageSets

    for (const gn of Object.values(displayNodesMap)) {
      const matchesSearch =
        !searchTerm ||
        gn.id.toLowerCase().includes(searchTerm) ||
        gn.name.toLowerCase().includes(searchTerm) ||
        (gn.role || '').toLowerCase().includes(searchTerm)

      const dimmed = Boolean((highlightSet && !highlightSet.nodes.has(gn.id)) || (searchTerm && !matchesSearch))
      const highlighted = Boolean((highlightSet && highlightSet.nodes.has(gn.id)) || (searchTerm && matchesSearch))

      out.push({
        id: gn.id,
        type: 'glassNode',
        position: { x: gn.position?.x ?? 100, y: gn.position?.y ?? 100 },
        zIndex: 10,
        data: {
          graphNode: gn,
          stats: statsMap.get(gn.id),
          accentColor: nodeColorMap.get(gn.id) || '#38bdf8',
          editMode,
          isNewDraft: addedNodeSet.has(gn.id),
          isEditedDraft: editedNodeSet.has(gn.id),
          hasError: diagSets.errNodes.has(gn.id),
          hasWarning: diagSets.warnNodes.has(gn.id),
          dimmed,
          highlighted,
          onQuickEdit: handleQuickEditNode,
        } satisfies GlassNodeData,
      })
    }
    return out
  }, [
    activeGraph,
    displayNodesMap,
    subgraphs,
    liveDiff,
    focusedDiagIds,
    lineageSets,
    searchTerm,
    statsMap,
    nodeColorMap,
    editMode,
    diagSets,
    handleFocusSubgraph,
    handleQuickEditNode,
  ])

  // Separate geometry + O(E^2) AABB label placement from live status polls (edgeStatusMap)
  // so 3.5s monitoring refreshes do not re-solve edge label collision layout.
  const edgeGeometry = useMemo(() => {
    if (!activeGraph || !activePayload) return []
    const allEdges = Object.values(activeGraph.edges || {})
    const parallelMap = computeParallelEdgeMap(allEdges)
    const addedEdgeSet = new Set(liveDiff.added_edges || [])

    const prepared = allEdges.map((e) => {
      const binding = activePayload.edge_bindings?.[e.id]
      const staticEffRules = resolveEffectiveEdgeRulesClient(e, activePayload.rule_templates || [], binding)
      const enabledRules = staticEffRules.filter((r) => r.enabled)
      const staticHasLossy = enabledRules.some((r) => isEdgeTableRuleLossy(r))
      const smart = pickSmartHandles(
        displayNodesMap[e.source_node_id]?.position,
        displayNodesMap[e.target_node_id]?.position,
      )
      const sourceHandle = e.source_handle || smart.sourceHandle
      const targetHandle = e.target_handle || smart.targetHandle
      const curvatureOffset = parallelMap.get(e.id)?.curvatureOffset || 0

      return {
        edge: e,
        staticEffRules,
        enabledCount: enabledRules.length,
        staticHasLossy,
        sourceHandle,
        targetHandle,
        curvatureOffset,
        labelText: e.name || `${enabledRules.length} 张表`,
      }
    })

    const labelInputs: EdgeLabelInput[] = prepared.map((p) => ({
      edge: p.edge,
      labelText: p.labelText,
      ruleCount: p.enabledCount,
      hasLossy: p.staticHasLossy,
      isNewDraft: addedEdgeSet.has(p.edge.id),
      curvatureOffset: p.curvatureOffset,
      sourceHandle: p.sourceHandle,
      targetHandle: p.targetHandle,
    }))
    const placementMap = computeEdgeLabelPlacements(labelInputs, displayNodesMap)

    return prepared.map((p) => ({
      ...p,
      place: placementMap.get(p.edge.id),
    }))
  }, [
    activeGraph,
    displayNodesMap,
    activePayload?.rule_templates,
    activePayload?.edge_bindings,
    liveDiff.added_edges,
  ])

  const rfEdges = useMemo<Edge[]>(() => {
    if (edgeGeometry.length === 0) return []
    const addedEdgeSet = new Set(liveDiff.added_edges || [])
    const editedEdgeSet = new Set(liveDiff.updated_edges || [])
    const highlightSet = focusedDiagIds || lineageSets

    return edgeGeometry.map((p) => {
      const e = p.edge
      const ev = edgeStatusMap.get(e.id)
      const effRules = ev?.effective_rules && !editMode ? ev.effective_rules : p.staticEffRules
      const hasLossy =
        !editMode && ev && typeof ev.has_lossy_transform === 'boolean'
          ? ev.has_lossy_transform
          : p.staticHasLossy
      const hasErr = diagSets.errEdges.has(e.id)
      const evStatus = ev?.status
      const strokeColor = hasErr
        ? '#fb7185'
        : !e.enabled || evStatus === 'paused'
          ? '#64748b'
          : evStatus === 'error' || evStatus === 'circuit_open'
            ? '#f87171'
            : e.sync_mode === 'realtime_ws'
              ? '#22d3ee'
              : e.sync_mode === 'cron_batch'
                ? '#fbbf24'
                : e.sync_mode === 'manual_once'
                  ? '#94a3b8'
                  : '#34d399'

      const dimmed = Boolean(highlightSet && !highlightSet.edges.has(e.id))
      const highlighted = Boolean(highlightSet && highlightSet.edges.has(e.id))

      return {
        id: e.id,
        source: e.source_node_id,
        target: e.target_node_id,
        sourceHandle: p.sourceHandle,
        targetHandle: p.targetHandle,
        type: 'syncEdge',
        zIndex: highlighted ? 30 : 20,
        markerEnd: { type: MarkerType.ArrowClosed, width: 18, height: 18, color: strokeColor },
        markerStart: e.bidirectional
          ? { type: MarkerType.ArrowClosed, width: 16, height: 16, color: strokeColor }
          : undefined,
        data: {
          syncEdge: e,
          effectiveRules: effRules,
          status: ev?.status || (e.enabled ? 'active' : 'paused'),
          hasLossyTransform: hasLossy,
          wsConnected: ev?.ws_connected,
          lastError: ev?.last_error,
          curvatureOffset: p.curvatureOffset,
          labelT: p.place?.labelT ?? 0.5,
          labelOffsetX: p.place?.offsetX ?? 0,
          labelOffsetY: p.place?.offsetY ?? 0,
          isNewDraft: addedEdgeSet.has(e.id),
          isEditedDraft: editedEdgeSet.has(e.id),
          hasError: hasErr,
          hasWarning: diagSets.warnEdges.has(e.id),
          dimmed,
          highlighted,
          onSelectEdge: handleSelectEdge,
        } satisfies FlowSyncEdgeData,
      }
    })
  }, [
    edgeGeometry,
    edgeStatusMap,
    editMode,
    liveDiff.added_edges,
    liveDiff.updated_edges,
    focusedDiagIds,
    lineageSets,
    diagSets,
    handleSelectEdge,
  ])

  useEffect(() => {
    if (isDraggingRef.current) return
    setFlowNodes((prev) => {
      if (desiredNodes.length === 0 && prev.length === 0) return prev
      const prevMap = new Map<string, Node>()
      for (const n of prev) prevMap.set(n.id, n)
      return desiredNodes.map((dn) => {
        const existing = prevMap.get(dn.id)
        if (!existing) return dn
        return {
          ...existing,
          type: dn.type,
          position: existing.dragging ? existing.position : dn.position,
          zIndex: dn.zIndex,
          draggable: dn.draggable,
          selectable: dn.selectable,
          focusable: dn.focusable,
          style: dn.style,
          data: dn.data,
        }
      })
    })
  }, [desiredNodes, dragEndTick])

  // Initial clean viewport framing once nodes arrive (including a short settle pass after DOM layout)
  const hasFlowNodes = flowNodes.length > 0
  useEffect(() => {
    if (didInitialFitRef.current || !hasFlowNodes) return
    didInitialFitRef.current = true
    const raf = window.requestAnimationFrame(() => {
      fitNodesCleanly(undefined, 0)
    })
    const settle = window.setTimeout(() => {
      fitNodesCleanly(undefined, 260)
    }, 220)
    return () => {
      window.cancelAnimationFrame(raf)
      window.clearTimeout(settle)
    }
  }, [fitNodesCleanly, hasFlowNodes])

  const blueprintWrapRef = useRef<HTMLDivElement>(null)
  const updateBlueprintMenuPos = useCallback(() => {
    const rect = blueprintTriggerRef.current?.getBoundingClientRect()
    if (!rect) return
    const menuW = 268
    const margin = 8
    const maxLeft = Math.max(margin, window.innerWidth - menuW - margin)
    setBlueprintMenuPos({
      top: Math.round(rect.bottom + 6),
      left: Math.round(Math.min(Math.max(margin, rect.left), maxLeft)),
    })
  }, [])

  useEffect(() => {
    if (!blueprintMenuOpen) return
    updateBlueprintMenuPos()
    const onOutside = (e: MouseEvent) => {
      const target = e.target as globalThis.Node | null
      const inTrigger = Boolean(blueprintWrapRef.current && target && blueprintWrapRef.current.contains(target))
      const inMenu = Boolean(blueprintMenuRef.current && target && blueprintMenuRef.current.contains(target))
      if (!inTrigger && !inMenu) {
        setBlueprintMenuOpen(false)
      }
    }
    const onEsc = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        e.stopPropagation()
        setBlueprintMenuOpen(false)
        blueprintTriggerRef.current?.focus({ preventScroll: true })
      }
    }
    const onViewportChange = () => updateBlueprintMenuPos()
    document.addEventListener('mousedown', onOutside)
    window.addEventListener('keydown', onEsc, true)
    window.addEventListener('resize', onViewportChange)
    window.addEventListener('scroll', onViewportChange, true)
    return () => {
      document.removeEventListener('mousedown', onOutside)
      window.removeEventListener('keydown', onEsc, true)
      window.removeEventListener('resize', onViewportChange)
      window.removeEventListener('scroll', onViewportChange, true)
    }
  }, [blueprintMenuOpen, updateBlueprintMenuPos])

  useEffect(() => {
    if (!stripHelpOpen) return
    const onOutside = (e: MouseEvent) => {
      if (stripHelpWrapRef.current && !stripHelpWrapRef.current.contains(e.target as HTMLElement)) {
        setStripHelpOpen(false)
      }
    }
    const onEsc = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        e.stopPropagation()
        setStripHelpOpen(false)
      }
    }
    document.addEventListener('mousedown', onOutside)
    window.addEventListener('keydown', onEsc, true)
    return () => {
      document.removeEventListener('mousedown', onOutside)
      window.removeEventListener('keydown', onEsc, true)
    }
  }, [stripHelpOpen])

  const hasAnyOverlayOpen =
    nodeDrawer.open ||
    edgeDrawer.open ||
    templatesOpen ||
    policyGroupsOpen ||
    publishOpen ||
    blueprintMenuOpen ||
    stripHelpOpen ||
    Boolean(confirmState)

  // Re-fit smoothly only when toggling fullscreen (never when opening/closing side drawers)
  const prevFullscreenRef = useRef(fullscreen)
  useEffect(() => {
    if (prevFullscreenRef.current === fullscreen) return
    prevFullscreenRef.current = fullscreen
    const t = window.setTimeout(() => {
      fitNodesCleanly(undefined, 260)
    }, 110)
    return () => window.clearTimeout(t)
  }, [fullscreen, fitNodesCleanly])

  // Ref-counted body scroll lock coordinated with Modal/Drawer so nested unmounts never wedge scroll
  useEffect(() => {
    if (!fullscreen) return
    return acquireBodyScrollLock()
  }, [fullscreen])

  // Escape exits fullscreen ONLY when no local OR external modal/drawer/confirm dialog is currently open
  useEffect(() => {
    if (!fullscreen) return
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape' && !hasAnyOverlayOpen && !hasActiveModalOverlay()) {
        setFullscreen(false)
      }
    }
    window.addEventListener('keydown', onKey)
    return () => {
      window.removeEventListener('keydown', onKey)
    }
  }, [fullscreen, hasAnyOverlayOpen])

  const onNodesChange = useCallback<OnNodesChange>((changes) => {
    setFlowNodes((prev) => (Array.isArray(changes) ? prev : changes.applyTo(prev)))
  }, [])

  const onNodeDragStart = useCallback(() => {
    isDraggingRef.current = true
  }, [])

  // Commit final dragged positions ONCE on drop with strict Monitor vs Edit separation (NO side effects inside state updaters!)
  const onNodeDragStop = useCallback(
    (_event: unknown, draggedNode: Node, draggedNodes?: Node[]) => {
      isDraggingRef.current = false
      layoutRunSeqRef.current += 1
      setDragEndTick((t) => t + 1)
      if (!canWrite) return
      const moved = (draggedNodes && draggedNodes.length > 0 ? draggedNodes : [draggedNode]).filter(
        (n) => n && !n.id.startsWith('sg-box-'),
      )
      if (moved.length === 0) return

      const anchorSubgraphId = subgraphs.find((sg) => (sg.node_ids || []).includes(moved[0].id))?.id

      if (editMode) {
        const curDraft = workingDraftRef.current
        if (!curDraft?.graph?.nodes) return
        let changed = false
        const nextNodes = deepClone(curDraft.graph.nodes)
        for (const n of moved) {
          const cur = nextNodes[n.id]
          if (!cur) continue
          const nx = Math.round(n.position.x)
          const ny = Math.round(n.position.y)
          if (cur.position?.x !== nx || cur.position?.y !== ny) {
            nextNodes[n.id] = { ...cur, position: { x: nx, y: ny } }
            changed = true
          }
        }
        if (!changed) return
        const resolved = resolveSubgraphCollisions(nextNodes, subgraphs, curDraft.graph.groups, anchorSubgraphId)
        const nextDraft: GraphDraftPayload = {
          ...curDraft,
          graph: { ...curDraft.graph, nodes: resolved.nodes },
        }
        workingDraftRef.current = nextDraft
        setWorkingDraft(nextDraft)
        persistDraftSerialized(nextDraft)
      } else {
        const live = graphState?.live
        if (!live?.graph?.nodes) return
        const mergedNodes: Record<string, GraphNode> = {}
        for (const [id, gn] of Object.entries(live.graph.nodes)) {
          const prevOverride = monitorPositionsRef.current[id]
          mergedNodes[id] = prevOverride ? { ...gn, position: prevOverride } : deepClone(gn)
        }
        let changed = false
        for (const n of moved) {
          const cur = mergedNodes[n.id]
          if (!cur) continue
          const nx = Math.round(n.position.x)
          const ny = Math.round(n.position.y)
          if (cur.position?.x !== nx || cur.position?.y !== ny) {
            mergedNodes[n.id] = { ...cur, position: { x: nx, y: ny } }
            changed = true
          }
        }
        if (!changed) return
        const resolved = resolveSubgraphCollisions(mergedNodes, subgraphs, live.graph.groups, anchorSubgraphId)
        const nextPosMap: Record<string, GraphNodePosition> = {}
        for (const [id, gn] of Object.entries(resolved.nodes)) {
          nextPosMap[id] = { x: Math.round(gn.position.x), y: Math.round(gn.position.y) }
        }
        monitorPositionsRef.current = nextPosMap
        setMonitorPositions(nextPosMap)
        autoSaveLivePositions(resolved.nodes, live.graph.groups)
      }
    },
    [canWrite, editMode, subgraphs, graphState?.live, persistDraftSerialized, autoSaveLivePositions],
  )

  const onConnect = useCallback(
    (conn: Connection) => {
      if (!canWrite) return
      if (!editMode) {
        notify('请先切换至「编排画布」后再拖拽新建同步连线', 'info')
        return
      }
      if (!conn.source || !conn.target) return
      if (conn.source === conn.target) {
        notify('不允许将节点拖拽连线至其自身', 'warning')
        return
      }
      const existingEdges = workingDraftRef.current?.graph?.edges || activeGraph?.edges || {}
      const baseEdgeId = `edge-${conn.source.slice(0, 8)}-${conn.target.slice(0, 8)}`
      let seq = 1
      let edgeId = `${baseEdgeId}-${seq}`
      while (existingEdges[edgeId]) {
        seq += 1
        edgeId = `${baseEdgeId}-${seq}`
      }
      const srcName = activeGraph?.nodes?.[conn.source]?.name || conn.source
      const tgtName = activeGraph?.nodes?.[conn.target]?.name || conn.target
      const defaultTpl = workingDraftRef.current?.rule_templates?.[0]?.id || ''

      const newEdge: SyncEdge = {
        id: edgeId,
        name: `${srcName} → ${tgtName}`,
        source_node_id: conn.source,
        target_node_id: conn.target,
        bidirectional: false,
        enabled: true,
        dial_direction: 'source_to_target',
        transport_mode: 'direct_push_pull',
        sync_mode: 'interval_poll',
        interval_ms: 1500,
        relay_policy: 'relay_all',
        template_id: defaultTpl || undefined,
        init_mode: 'from_now',
        source_handle: conn.sourceHandle || undefined,
        target_handle: conn.targetHandle || undefined,
      }
      const newBinding: EdgeRuleBinding = {
        edge_id: edgeId,
        template_id: defaultTpl || undefined,
        table_rules: [],
      }

      mutateDraft((prev) => {
        prev.graph.edges[edgeId] = newEdge
        prev.edge_bindings = { ...(prev.edge_bindings || {}), [edgeId]: newBinding }
        return prev
      })
      setEdgeDrawer({ open: true, edgeId })
      notify(`已创建同步连线「${newEdge.name}」，请按需调整双向/定时/脱敏规则后发布`, 'success')
    },
    [canWrite, editMode, activeGraph, mutateDraft, notify],
  )

  const handleSaveNode = (node: GraphNode, newGroup?: SubgraphGroup) => {
    mutateDraft((prev) => {
      if (!prev.graph.nodes[node.id]) {
        const all = Object.values(prev.graph.nodes || {})
        let maxX = 120
        for (const n of all) maxX = Math.max(maxX, (n.position?.x ?? 0) + 290)
        node.position = { x: maxX, y: 120 + (all.length % 3) * 160 }
      }
      prev.graph.nodes[node.id] = node
      if (newGroup) {
        prev.graph.groups = { ...(prev.graph.groups || {}), [newGroup.id]: newGroup }
      }
      return prev
    })
    notify(`节点「${node.name}」已写入草稿，拖动其四侧锚点即可连线`, 'success')
  }

  const handleDeleteNode = (nodeId: string) => {
    mutateDraft((prev) => {
      delete prev.graph.nodes[nodeId]
      const removedEdgeIds = new Set<string>()
      for (const [eid, e] of Object.entries(prev.graph.edges || {})) {
        if (e.source_node_id === nodeId || e.target_node_id === nodeId) {
          removedEdgeIds.add(eid)
          delete prev.graph.edges[eid]
          if (prev.edge_bindings) delete prev.edge_bindings[eid]
        }
      }
      pruneDanglingEdgeRefs(prev.graph.edges, removedEdgeIds)
      return prev
    })
    notify(`已从草稿移除节点 ${nodeId} 及关联连线`, 'warning')
  }

  const handleSaveEdge = (edge: SyncEdge, binding: EdgeRuleBinding) => {
    mutateDraft((prev) => {
      prev.graph.edges[edge.id] = edge
      prev.edge_bindings = { ...(prev.edge_bindings || {}), [edge.id]: binding }
      return prev
    })
    notify(`同步边「${edge.name || edge.id}」规则已更新至草稿`, 'success')
  }

  const handleDeleteEdge = (edgeId: string) => {
    mutateDraft((prev) => {
      delete prev.graph.edges[edgeId]
      if (prev.edge_bindings) delete prev.edge_bindings[edgeId]
      pruneDanglingEdgeRefs(prev.graph.edges, new Set([edgeId]))
      return prev
    })
    notify(`已从草稿删除同步边 ${edgeId}`, 'warning')
  }

  const handleSaveTemplates = (nextTemplates: RuleTemplate[]) => {
    mutateDraft((prev) => {
      prev.rule_templates = nextTemplates
      return prev
    })
    notify(`规则模板库已保存至草稿（共 ${nextTemplates.length} 个模板）`, 'success')
  }

  const handleSaveGroupsAndPolicies = (nextGroups: Record<string, SubgraphGroup>, nextPolicies: ZonePolicy[]) => {
    mutateDraft((prev) => {
      prev.graph.groups = nextGroups
      prev.graph.zone_policies = nextPolicies
      // Clear dangling group_id references on nodes whose group was deleted
      for (const n of Object.values(prev.graph.nodes || {})) {
        if (n.group_id && !nextGroups[n.group_id]) {
          n.group_id = ''
        }
      }
      return prev
    })
    notify(`已更新子图分组（${Object.keys(nextGroups).length} 个）与跨区策略（${nextPolicies.length} 条）至草稿`, 'success')
  }

  const handleInsertBlueprint = (kind: BlueprintKind) => {
    if (!canWrite) return
    setBlueprintMenuOpen(false)
    setLineageNodeId(null)
    layoutRunSeqRef.current += 1
    if (!editMode) setEditMode(true)
    mutateDraft((prev) => {
      const bp = buildBlueprintSubgraph(kind, prev.graph, Boolean(graphState?.demo_mode), prev.rule_templates)
      prev.graph.groups = { ...(prev.graph.groups || {}), [bp.group.id]: bp.group }
      for (const n of bp.nodes) prev.graph.nodes[n.id] = n
      for (const e of bp.edges) prev.graph.edges[e.id] = e
      prev.edge_bindings = { ...(prev.edge_bindings || {}), ...bp.bindings }
      return prev
    })
    window.clearTimeout(fitTimerRef.current)
    fitTimerRef.current = window.setTimeout(() => {
      if (mountedRef.current) fitNodesCleanly(undefined, 420)
    }, 220)
    notify('已将预设子图蓝图插入画布草稿！可自由继续连线或点击发布生效', 'success')
  }

  const handleAutoLayout = async (style: 'elk' | 'organic') => {
    if (!activeGraph) return
    const startedInEditMode = editModeRef.current
    const startedEpoch = draftEpochRef.current
    const layoutSeq = ++layoutRunSeqRef.current
    const nextPos =
      style === 'elk'
        ? await computeMultiSubgraphElkLayout(activeGraph, subgraphs, 'DOWN')
        : computeOrganicClusterLayout(activeGraph, subgraphs)
    if (
      !mountedRef.current ||
      editModeRef.current !== startedInEditMode ||
      draftEpochRef.current !== startedEpoch ||
      layoutRunSeqRef.current !== layoutSeq
    ) {
      return
    }

    if (editModeRef.current) {
      const cur = workingDraftRef.current
      if (!cur?.graph) return
      const copy = deepClone(cur)
      for (const [id, pos] of Object.entries(nextPos)) {
        if (copy.graph.nodes[id]) copy.graph.nodes[id].position = pos
      }
      const resolved = resolveSubgraphCollisions(copy.graph.nodes, subgraphs, copy.graph.groups)
      copy.graph.nodes = resolved.nodes
      workingDraftRef.current = copy
      setWorkingDraft(copy)
      if (canWrite) persistDraftSerialized(copy)
    } else {
      const live = graphStateRef.current?.live
      if (!live?.graph) return
      const nodesCopy = deepClone(live.graph.nodes)
      for (const [id, pos] of Object.entries(nextPos)) {
        if (nodesCopy[id]) nodesCopy[id].position = pos
      }
      const resolved = resolveSubgraphCollisions(nodesCopy, subgraphs, live.graph.groups)
      const posMap: Record<string, GraphNodePosition> = {}
      for (const [id, gn] of Object.entries(resolved.nodes)) {
        posMap[id] = { x: Math.round(gn.position.x), y: Math.round(gn.position.y) }
      }
      monitorPositionsRef.current = posMap
      setMonitorPositions(posMap)
      if (canWrite) autoSaveLivePositions(resolved.nodes, live.graph.groups)
    }
    window.clearTimeout(fitTimerRef.current)
    fitTimerRef.current = window.setTimeout(() => {
      if (mountedRef.current) fitNodesCleanly(undefined, 360)
    }, 140)
    notify(
      style === 'elk'
        ? canWrite
          ? '已完成多子图层次自动排布并记住位置'
          : '已完成多子图层次自动排布（仅本地视图）'
        : canWrite
          ? '已完成 Neo4j 风格聚类排布并记住位置'
          : '已完成 Neo4j 风格聚类排布（仅本地视图）',
      'success',
    )
  }

  const handlePersistLayoutOnly = async () => {
    if (!canWrite || !livePayloadWithLocalPositions?.graph) return
    window.clearTimeout(layoutSaveTimerRef.current)
    window.clearTimeout(layoutBadgeTimerRef.current)
    const seq = ++layoutSaveSeqRef.current
    setSavingLayout(true)
    setLayoutSaveStatus('saving')
    try {
      const positions: Record<string, GraphNodePosition> = {}
      for (const [id, n] of Object.entries(livePayloadWithLocalPositions.graph.nodes || {})) {
        positions[id] = { x: Math.round(n.position.x), y: Math.round(n.position.y) }
      }
      const groups = livePayloadWithLocalPositions.graph.groups
      await api.saveGraphLayout(positions, groups)
      if (!mountedRef.current || seq !== layoutSaveSeqRef.current) return
      setLayoutDirty(false)
      setLayoutSaveStatus('saved')
      onGraphStateChange?.((prev) => {
        if (!prev?.live?.graph) return prev
        const nextLiveNodes: Record<string, GraphNode> = {}
        for (const [id, gn] of Object.entries(prev.live.graph.nodes || {})) {
          nextLiveNodes[id] = positions[id] ? { ...gn, position: positions[id] } : gn
        }
        return {
          ...prev,
          live: {
            ...prev.live,
            graph: {
              ...prev.live.graph,
              nodes: nextLiveNodes,
              ...(groups ? { groups } : {}),
            },
          },
        }
      })
      layoutBadgeTimerRef.current = window.setTimeout(() => {
        if (mountedRef.current && seq === layoutSaveSeqRef.current) {
          setLayoutSaveStatus('idle')
        }
      }, 2200)
      notify('画布布局坐标已持久化（零触发器抖动）', 'success')
      onRefreshGraph()
    } catch (e: unknown) {
      if (!mountedRef.current || seq !== layoutSaveSeqRef.current) return
      setLayoutDirty(true)
      setLayoutSaveStatus('error')
      notify(`保存布局失败：${(e as Error).message}`, 'error')
    } finally {
      if (mountedRef.current) setSavingLayout(false)
    }
  }

  const requestDiscardDraft = () => {
    setConfirmState({
      options: {
        title: '确认放弃未发布的编排草稿？',
        message: '放弃后将丢弃草稿中所有未发布的节点、连线、模板和策略修改，恢复为当前已发布的运行态拓扑。',
        confirmText: '确认放弃草稿',
        tone: 'danger',
      },
      action: async () => {
        window.clearTimeout(validateTimerRef.current)
        await draftSaveChainRef.current.catch(() => {})
        try {
          const st = await api.discardGraphDraft()
          if (!mountedRef.current) return
          draftEpochRef.current += 1
          validateSeqRef.current += 1
          setDraftSaveError(null)
          onGraphStateChange?.(st)
          setEditMode(false)
          setLayoutDirty(false)
          setFocusedDiagIds(null)
          await onRefreshGraph()
          notify('已放弃草稿并恢复至当前已发布拓扑', 'info')
        } catch (e: unknown) {
          if (mountedRef.current) notify(`丢弃草稿失败：${(e as Error).message}`, 'error')
        }
      },
    })
  }

  const handleFocusDiagnostic = (diag: GraphDiagnostic) => {
    const nSet = new Set(diag.node_ids || [])
    const eSet = new Set(diag.edge_ids || [])
    if (activeGraph) {
      for (const eid of eSet) {
        const e = activeGraph.edges[eid]
        if (e) {
          nSet.add(e.source_node_id)
          nSet.add(e.target_node_id)
        }
      }
    }
    setFocusedDiagIds(nSet.size > 0 || eSet.size > 0 ? { nodes: nSet, edges: eSet } : null)
    if (nSet.size > 0) {
      fitNodesCleanly(Array.from(nSet), 380)
    }
    if (diag.edge_ids?.[0] && activeGraph?.edges?.[diag.edge_ids[0]]) {
      setEdgeDrawer({ open: true, edgeId: diag.edge_ids[0] })
    }
  }

  const toggleCanvasTheme = () => {
    setLightCanvas((prev) => {
      const next = !prev
      try {
        localStorage.setItem(TOPO_THEME_KEY, next ? 'light' : 'dark')
      } catch {
        // ignore
      }
      return next
    })
  }

  // Memoize arrays passed to drawers so 3.5s polls don't trigger unnecessary child prop churn
  const groupsList = useMemo(() => Object.values(activeGraph?.groups || {}), [activeGraph?.groups])
  const existingNodeIds = useMemo(() => Object.keys(activeGraph?.nodes || {}), [activeGraph?.nodes])
  const allEdgesList = useMemo(() => Object.values(activeGraph?.edges || {}), [activeGraph?.edges])

  const selectedNodeObj = nodeDrawer.mode === 'edit' && nodeDrawer.nodeId ? activeGraph?.nodes?.[nodeDrawer.nodeId] || null : null
  const selectedEdgeObj = edgeDrawer.edgeId ? activeGraph?.edges?.[edgeDrawer.edgeId] || null : null
  const selectedBindingObj = edgeDrawer.edgeId ? activePayload?.edge_bindings?.[edgeDrawer.edgeId] || null : null
  const isPublishedEdge = Boolean(edgeDrawer.edgeId && graphState?.live?.graph?.edges?.[edgeDrawer.edgeId])
  const isPublishedDrawerNode = Boolean(selectedNodeObj?.id && graphState?.live?.graph?.nodes?.[selectedNodeObj.id])

  const showDraftNotice = Boolean(!editMode && graphState?.draft)
  const prevDraftNoticeRef = useRef(showDraftNotice)
  useEffect(() => {
    if (prevDraftNoticeRef.current === showDraftNotice) return
    prevDraftNoticeRef.current = showDraftNotice
    const t = window.setTimeout(() => {
      fitNodesCleanly(undefined, 240)
    }, 120)
    return () => window.clearTimeout(t)
  }, [showDraftNotice, fitNodesCleanly])

  const subgraphNameCounts = useMemo(() => {
    const counts = new Map<string, number>()
    for (const sg of subgraphs) {
      const sampleNode = activeGraph?.nodes?.[sg.node_ids?.[0]]
      const grp = sampleNode?.group_id ? activeGraph?.groups?.[sampleNode.group_id] : undefined
      const base = grp?.name || sg.name
      counts.set(base, (counts.get(base) || 0) + 1)
    }
    return counts
  }, [subgraphs, activeGraph])

  const studioBody = (
    <div
      className={`gs-studio-shell ${fullscreen ? 'is-fullscreen' : ''} ${lightCanvas ? 'is-light' : 'is-dark'} ${
        showDraftNotice ? 'has-draft-banner' : ''
      }`}
    >
      {/* TOP TOOLBAR */}
      <div className="gs-toolbar">
        <div className="gs-toolbar-left">
          <div className="gs-mode-switch" role="tablist" aria-label="画布操作模式">
            <button
              type="button"
              role="tab"
              aria-selected={!editMode}
              className={`gs-mode-btn ${!editMode ? 'active' : ''}`}
              onClick={() => void handleExitEditMode()}
            >
              <Eye size={13} /> 监控视图
            </button>
            {canWrite && (
              <button
                type="button"
                role="tab"
                aria-selected={editMode}
                className={`gs-mode-btn ${editMode ? 'active is-edit' : ''}`}
                onClick={() => {
                  setLineageNodeId(null)
                  if (graphState) {
                    const seed = deepClone(graphState.draft || livePayloadWithLocalPositions || graphState.live)
                    workingDraftRef.current = seed
                    setWorkingDraft(seed)
                    setDraftSaveError(null)
                    runValidation(seed)
                  }
                  setEditMode(true)
                }}
              >
                <Edit3 size={13} /> 编排画布
                {graphState?.draft && <span className="gs-dot-indicator" title="存在未发布草稿" />}
              </button>
            )}
          </div>

          {editMode && canWrite && (
            <>
              <button
                type="button"
                className="btn btn-sm btn-primary"
                onMouseEnter={() => void loadGraphNodeDrawer()}
                onFocus={() => void loadGraphNodeDrawer()}
                onClick={() => setNodeDrawer({ open: true, mode: 'create', nodeId: null })}
              >
                <Plus size={13} /> 添加节点
              </button>

              <div className="gs-dropdown-wrap" ref={blueprintWrapRef}>
                <button
                  ref={blueprintTriggerRef}
                  type="button"
                  className="btn btn-sm"
                  aria-haspopup="menu"
                  aria-expanded={blueprintMenuOpen}
                  onClick={() => {
                    setBlueprintMenuOpen((v) => {
                      const next = !v
                      if (next) updateBlueprintMenuPos()
                      return next
                    })
                  }}
                >
                  <Sparkles size={13} /> 插入子图蓝图
                </button>
                {blueprintMenuOpen &&
                  blueprintMenuPos &&
                  typeof document !== 'undefined' &&
                  createPortal(
                    <div
                      ref={blueprintMenuRef}
                      className={`gs-dropdown-menu gs-dropdown-portal ${lightCanvas ? 'is-light' : ''}`}
                      role="menu"
                      style={{ top: blueprintMenuPos.top, left: blueprintMenuPos.left }}
                    >
                      <button type="button" role="menuitem" onClick={() => handleInsertBlueprint('active_active')}>
                        <strong>双活对等主主子图</strong>
                        <span>2 节点双向实时 WS + 字段无损合并</span>
                      </button>
                      <button type="button" role="menuitem" onClick={() => handleInsertBlueprint('fan_in_dag')}>
                        <strong>多源脱敏汇聚数仓 DAG</strong>
                        <span>2 源库 Fan-In 联合主键防冲突 + 手机脱敏</span>
                      </button>
                      <button type="button" role="menuitem" onClick={() => handleInsertBlueprint('three_tier_tree')}>
                        <strong>经典三级组织树子图</strong>
                        <span>总部 → 分支 → 站级多跳双向级联</span>
                      </button>
                    </div>,
                    document.body,
                  )}
              </div>

              <button
                type="button"
                className="btn btn-sm"
                onMouseEnter={() => void loadRuleTemplatesModal()}
                onFocus={() => void loadRuleTemplatesModal()}
                onClick={() => setTemplatesOpen(true)}
              >
                <Layers size={13} /> 规则模板 ({activePayload?.rule_templates?.length || 0})
              </button>

              <button
                type="button"
                className="btn btn-sm"
                onMouseEnter={() => void loadGraphPolicyGroupsModal()}
                onFocus={() => void loadGraphPolicyGroupsModal()}
                onClick={() => setPolicyGroupsOpen(true)}
              >
                <Shield size={13} /> 分组与策略
              </button>
            </>
          )}

          {!editMode && canWrite && layoutSaveStatus === 'saving' && (
            <span className="gs-sg-pill" style={{ cursor: 'default', opacity: 0.85 }}>
              <Spinner size={11} /> 正在记住位置…
            </span>
          )}
          {!editMode && canWrite && layoutSaveStatus === 'saved' && (
            <span className="gs-sg-pill gs-sg-pill-saved">
              <Check size={12} /> 位置已自动记住
            </span>
          )}
          {!editMode && canWrite && layoutDirty && layoutSaveStatus === 'error' && (
            <button type="button" className="btn btn-sm btn-primary" disabled={savingLayout} onClick={handlePersistLayoutOnly}>
              {savingLayout ? <Spinner size={12} /> : <Save size={12} />} 重试保存位置
            </button>
          )}
        </div>

        <div className="gs-toolbar-right">
          <div className="gs-search-box">
            <Search size={13} />
            <input
              aria-label="搜索节点 ID 或名称"
              value={searchQuery}
              onChange={(e) => setSearchQuery(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === 'Escape') {
                  e.stopPropagation()
                  if (searchQuery) setSearchQuery('')
                  else e.currentTarget.blur()
                }
              }}
              placeholder="搜索节点 ID / 名称..."
            />
          </div>

          <button type="button" className="btn btn-sm" onClick={() => void handleAutoLayout('elk')} title="按子图自动层次排布 (ELK)">
            <LayoutGrid size={13} /> 层次排布
          </button>
          <button type="button" className="btn btn-sm" onClick={() => void handleAutoLayout('organic')} title="Neo4j 风格多子图星型聚类排布">
            <Orbit size={13} /> 聚类排布
          </button>

          {editMode && canWrite && (liveDiff.has_changes || graphState?.draft) && (
            <button type="button" className="btn btn-sm" onClick={requestDiscardDraft} title="放弃所有未发布修改">
              <RotateCcw size={13} /> 放弃草稿
            </button>
          )}

          {editMode && canWrite && (
            <button
              type="button"
              className="btn btn-sm btn-primary"
              disabled={savingDraft || !liveDiff.has_changes || (activeValidation?.errors?.length || 0) > 0}
              onClick={() => setPublishOpen(true)}
            >
              <Rocket size={13} /> 发布变更
            </button>
          )}

          <button
            type="button"
            className="icon-btn"
            aria-label={showMinimap ? '隐藏缩略图' : '显示缩略图'}
            aria-pressed={showMinimap}
            onClick={() => setShowMinimap((v) => !v)}
            title={showMinimap ? '隐藏右下角缩略图（释放画布视野）' : '显示右下角缩略图'}
          >
            <MapIcon size={14} style={{ opacity: showMinimap ? 1 : 0.45 }} />
          </button>
          <button
            type="button"
            className="icon-btn"
            aria-label={lightCanvas ? '切换深色画布' : '切换浅色画布'}
            onClick={toggleCanvasTheme}
            title={lightCanvas ? '切换深色液态玻璃画布' : '切换浅色白板画布'}
          >
            {lightCanvas ? <Moon size={14} /> : <Sun size={14} />}
          </button>
          <button
            type="button"
            className="icon-btn"
            aria-label="刷新全图实时指标"
            onClick={() => onRefreshGraph()}
            title="刷新全图实时指标"
          >
            <RefreshCw size={14} className={refreshing ? 'spin' : ''} />
          </button>
          <button
            type="button"
            className={`btn btn-sm ${fullscreen ? 'btn-primary' : ''}`}
            onClick={() => setFullscreen((v) => !v)}
            title={fullscreen ? '退出全屏 (Esc)' : '全屏沉浸编排画布'}
          >
            {fullscreen ? <Minimize2 size={13} /> : <Maximize2 size={13} />}
            <span>{fullscreen ? '退出全屏' : '全屏'}</span>
          </button>
        </div>
      </div>

      {/* UNPUBLISHED DRAFT NOTICE IN MONITOR MODE (strict separation: Monitor always displays LIVE!) */}
      {!editMode && graphState?.draft && (
        <div className="gs-draft-notice-banner">
          <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
            <AlertTriangle size={14} />
            <strong>存在未发布的编排草稿：</strong>
            <span>当前监控视图严格展示线上已发布拓扑（v{graphState.config_version}），未发布变更尚未生效。</span>
          </span>
          {canWrite && (
            <button
              type="button"
              className="btn btn-sm btn-primary"
              onClick={() => {
                setLineageNodeId(null)
                const seed = deepClone(graphState.draft || graphState.live)
                workingDraftRef.current = seed
                setWorkingDraft(seed)
                runValidation(seed)
                setEditMode(true)
              }}
            >
              <Edit3 size={12} /> 进入编排模式继续编辑 / 发布
            </button>
          )}
        </div>
      )}

      {/* SUBGRAPH QUICK-JUMP STRIP */}
      <div className="gs-subgraph-strip">
        <div className="gs-subgraph-pills-scroll">
          <span className="gs-strip-label">
            <GitFork size={12} /> 独立子图 ({subgraphs.length})：
          </span>
          <button
            type="button"
            className="gs-sg-pill"
            onClick={() => {
              setLineageNodeId(null)
              setFocusedDiagIds(null)
              fitNodesCleanly(undefined, 360)
            }}
          >
            全部视图
          </button>
          {subgraphs.map((sg, idx) => {
            const nids = sg.node_ids || []
            const sampleNode = activeGraph?.nodes?.[nids[0]]
            const grp = sampleNode?.group_id ? activeGraph?.groups?.[sampleNode.group_id] : undefined
            const color = grp?.color || SUBGRAPH_PALETTE[idx % SUBGRAPH_PALETTE.length]
            const rawName = grp?.name || sg.name
            const isDup = (subgraphNameCounts.get(rawName) || 0) > 1
            const displayName =
              isDup && nids.length === 1 && sampleNode
                ? `${sampleNode.name} (独立)`
                : rawName
            return (
              <button
                key={sg.id}
                type="button"
                className="gs-sg-pill"
                style={{ '--sg-dot': color } as React.CSSProperties}
                title={`${rawName}（${nids.length} 节点 · 点击聚焦定位）`}
                onClick={() => handleFocusSubgraph(sg.id)}
              >
                <span className="gs-sg-pill-dot" />
                <span className="gs-sg-pill-name">{displayName}</span>
                <span className="gs-sg-pill-cnt">{nids.length}</span>
              </button>
            )
          })}
        </div>

        {!editMode && lineageNodeId ? (
          <button
            type="button"
            className="gs-sg-pill is-active"
            onClick={() => setLineageNodeId(null)}
          >
            已高亮「{activeGraph?.nodes?.[lineageNodeId]?.name || lineageNodeId}」血缘 · 清除
          </button>
        ) : (
          <div className="gs-strip-help-wrap" ref={stripHelpWrapRef}>
            <button
              type="button"
              className={`gs-strip-help-btn ${stripHelpOpen ? 'active' : ''}`}
              aria-expanded={stripHelpOpen}
              onClick={() => setStripHelpOpen((v) => !v)}
            >
              <HelpCircle size={12} /> 操作提示
            </button>
            {stripHelpOpen && (
              <div className="gs-strip-help-popover" role="dialog" aria-label={editMode ? '画布编排操作指引' : '实时监控交互指引'}>
                <div className="tip-card-title">{editMode ? '画布编排操作指引' : '实时监控交互指引'}</div>
                {editMode ? (
                  <ul className="tip-card-list">
                    <li>拖动任意节点四侧发光锚点至另一节点即可自由创建同步连线</li>
                    <li>单击连线标签或节点可配置双向、定时、脱敏与冲突策略</li>
                    <li>拖拽调整节点位置后点击「发布变更」执行静态校验与原子发布</li>
                  </ul>
                ) : (
                  <ul className="tip-card-list">
                    <li>单击节点高亮上下游血缘链路；双击节点查看运行详情与查表</li>
                    <li>单击连线标签可执行边级实时监控、触发同步与 Merkle v2 对账</li>
                    <li>拖拽任意节点调整布局位置后会自动保存记住</li>
                  </ul>
                )}
              </div>
            )}
          </div>
        )}
      </div>

      {/* REACT FLOW INTERACTIVE CANVAS */}
      <div className="gs-flow-viewport" ref={viewportRef}>
        <ReactFlow
          nodes={flowNodes}
          edges={rfEdges}
          nodeTypes={NODE_TYPES}
          edgeTypes={EDGE_TYPES}
          connectionMode={ConnectionMode.Loose}
          nodesDraggable={canWrite}
          nodesConnectable={editMode && canWrite}
          onNodesChange={onNodesChange}
          onNodeDragStart={onNodeDragStart}
          onNodeDragStop={onNodeDragStop}
          onConnect={onConnect}
          onNodeClick={(_, node) => {
            if (node.id.startsWith('sg-box-')) return
            setFocusedDiagIds(null)
            if (editMode) {
              handleQuickEditNode(node.id)
            } else {
              setLineageNodeId((cur) => (cur === node.id ? null : node.id))
            }
          }}
          onNodeDoubleClick={(_, node) => {
            if (node.id.startsWith('sg-box-')) return
            handleQuickEditNode(node.id)
          }}
          onPaneClick={() => {
            setLineageNodeId(null)
            setFocusedDiagIds(null)
            setBlueprintMenuOpen(false)
          }}
          minZoom={0.15}
          maxZoom={1.85}
          deleteKeyCode={null}
          proOptions={{ hideAttribution: true }}
        >
          <Background
            variant={BackgroundVariant.Dots}
            gap={22}
            size={1.4}
            color={lightCanvas ? 'rgba(100, 116, 139, 0.28)' : 'rgba(148, 197, 255, 0.2)'}
          />
          <Controls showInteractive={false} showFitView={false}>
            <ControlButton onClick={() => fitNodesCleanly(undefined, 320)} title="自适应居中完整显示全图">
              <Maximize size={12} />
            </ControlButton>
          </Controls>
          {showMinimap && (
            <MiniMap
              pannable
              zoomable
              style={{ width: 148, height: 92 }}
              nodeColor={(n) => {
                if (n.type === 'subgraphBox') return 'rgba(56, 189, 248, 0.08)'
                return ((n.data as GlassNodeData)?.accentColor as string) || '#38bdf8'
              }}
              maskColor={lightCanvas ? 'rgba(241, 245, 249, 0.72)' : 'rgba(4, 12, 26, 0.72)'}
            />
          )}
        </ReactFlow>

        <GraphLintBar
          validation={activeValidation}
          diff={liveDiff}
          nodeCount={Object.keys(activeGraph?.nodes || {}).length}
          edgeCount={Object.keys(activeGraph?.edges || {}).length}
          subgraphCount={subgraphs.length}
          editMode={editMode && canWrite}
          savingDraft={savingDraft}
          draftSaveError={draftSaveError}
          onRetrySaveDraft={handleRetrySaveDraft}
          onFocusDiagnostic={handleFocusDiagnostic}
          onOpenPublish={() => setPublishOpen(true)}
        />
      </div>
    </div>
  )

  // Keep drawers/modals outside studioBody so toggling fullscreen portal never unmounts open drawers,
  // and lazy-load all 5 heavy edit/ops overlays strictly on demand to cut GraphCanvas chunk size ~55%!
  const studioOverlays = (
    <>
      {nodeDrawer.open && (
        <Suspense fallback={null}>
          <GraphNodeDrawer
            open={nodeDrawer.open}
            mode={nodeDrawer.mode}
            initialNode={selectedNodeObj}
            stats={selectedNodeObj ? statsMap.get(selectedNodeObj.id) : undefined}
            groups={groupsList}
            existingNodeIds={existingNodeIds}
            controlPlaneNodeId={activeGraph?.control_plane_node_id}
            demoMode={Boolean(graphState?.demo_mode)}
            editMode={editMode}
            canWrite={canWrite}
            isPublishedNode={isPublishedDrawerNode}
            onClose={() => setNodeDrawer({ open: false, mode: 'create', nodeId: null })}
            onSave={handleSaveNode}
            onDelete={handleDeleteNode}
            onOpenWorkbench={(nid) => onNavigate?.('workbench', { nodeId: nid })}
            onRefreshLive={() => {
              onRefreshGraph()
              onRefreshCluster()
            }}
            notify={notify}
          />
        </Suspense>
      )}

      {edgeDrawer.open && (
        <Suspense fallback={null}>
          <EdgeRuleDrawer
            open={edgeDrawer.open}
            edge={selectedEdgeObj}
            binding={selectedBindingObj}
            edgeStatus={edgeDrawer.edgeId ? edgeStatusMap.get(edgeDrawer.edgeId) : null}
            nodes={activeGraph?.nodes || EMPTY_NODES_MAP}
            templates={activePayload?.rule_templates || EMPTY_TEMPLATES}
            allEdges={allEdgesList}
            editMode={editMode}
            canWrite={canWrite}
            isPublishedEdge={isPublishedEdge}
            onClose={() => setEdgeDrawer({ open: false, edgeId: null })}
            onSave={handleSaveEdge}
            onDelete={handleDeleteEdge}
            onRefreshLive={() => {
              onRefreshGraph()
              onRefreshCluster()
            }}
            notify={notify}
          />
        </Suspense>
      )}

      {templatesOpen && (
        <Suspense fallback={null}>
          <RuleTemplatesModal
            open={templatesOpen}
            templates={activePayload?.rule_templates || EMPTY_TEMPLATES}
            edges={allEdgesList}
            edgeBindings={activePayload?.edge_bindings || EMPTY_BINDINGS}
            editMode={editMode && canWrite}
            onClose={() => setTemplatesOpen(false)}
            onSaveTemplates={handleSaveTemplates}
          />
        </Suspense>
      )}

      {policyGroupsOpen && (
        <Suspense fallback={null}>
          <GraphPolicyGroupsModal
            open={policyGroupsOpen}
            groups={activeGraph?.groups || EMPTY_GROUPS}
            zonePolicies={activeGraph?.zone_policies || EMPTY_ZONE_POLICIES}
            nodes={activeGraph?.nodes || EMPTY_NODES_MAP}
            editMode={editMode && canWrite}
            onClose={() => setPolicyGroupsOpen(false)}
            onSave={handleSaveGroupsAndPolicies}
          />
        </Suspense>
      )}

      {publishOpen && (
        <Suspense fallback={null}>
          <GraphPublishModal
            open={publishOpen}
            draft={workingDraft}
            expectedVersion={graphState?.config_version || 1}
            onClose={() => setPublishOpen(false)}
            onRefreshState={onRefreshGraph}
            onDiscardConflict={async () => {
              window.clearTimeout(validateTimerRef.current)
              await draftSaveChainRef.current.catch(() => {})
              const st = await api.discardGraphDraft()
              if (!mountedRef.current) return
              draftEpochRef.current += 1
              validateSeqRef.current += 1
              setDraftSaveError(null)
              onGraphStateChange?.(st)
              setEditMode(false)
              setLayoutDirty(false)
              setFocusedDiagIds(null)
              await onRefreshGraph()
              notify('已放弃冲突草稿并重新加载线上最新版本', 'info')
            }}
            onPublished={(_pub, nextState) => {
              draftEpochRef.current += 1
              validateSeqRef.current += 1
              window.clearTimeout(validateTimerRef.current)
              setDraftSaveError(null)
              // Synchronously hydrate published state before exiting editMode to eliminate pre-publish flicker!
              if (nextState) {
                onGraphStateChange?.(nextState)
              }
              setEditMode(false)
              setLayoutDirty(false)
              setMonitorPositions({})
              setFocusedDiagIds(null)
              onRefreshGraph()
              onRefreshCluster()
            }}
            notify={notify}
          />
        </Suspense>
      )}

      <ConfirmDialog
        open={Boolean(confirmState)}
        options={confirmState?.options || null}
        busy={confirmBusy}
        onCancel={() => {
          if (!confirmBusy) setConfirmState(null)
        }}
        onConfirm={async () => {
          if (!confirmState) return
          setConfirmBusy(true)
          try {
            await confirmState.action()
            setConfirmState(null)
          } finally {
            setConfirmBusy(false)
          }
        }}
      />
    </>
  )

  if (fullscreen && typeof document !== 'undefined') {
    return (
      <>
        <div className="gs-fullscreen-placeholder">
          <span>全屏编排画布已开启（按 Esc 或点击右上角「退出全屏」返回）</span>
        </div>
        {createPortal(studioBody, document.body)}
        {studioOverlays}
      </>
    )
  }

  return (
    <>
      {studioBody}
      {studioOverlays}
    </>
  )
}

export const GraphCanvas: React.FC<Props> = React.memo((props) => (
  <ReactFlowProvider>
    <GraphCanvasInner {...props} />
  </ReactFlowProvider>
))
