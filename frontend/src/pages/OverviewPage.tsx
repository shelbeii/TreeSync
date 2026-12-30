import { Navigate } from '../utils/navigation'
import React, { Suspense, useCallback, useEffect, useMemo, useRef, useState } from 'react'
import {
  Activity,
  AlertTriangle,
  ArrowRight,
  CheckCircle2,
  ChevronDown,
  ChevronUp,
  Compass,
  HardDrive,
  Network,
  Pause,
  Play,
  Power,
  RefreshCw,
  Search,
  Server,
  Shield,
  Sparkles,
} from 'lucide-react'
import {
  api,
  ClusterOverview,
  ClusterRuntimeInfo,
  GapRecoveryJob,
  getOnboardingDocsUrl,
  GraphOverview,
  GraphStateResponse,
  HistoryGapRecord,
  NetworkCell,
  NodeRuntimeStats,
  TopologyNode,
} from '../api/client'
import { ConfirmDialog, ConfirmOptions } from '../components/Modal'
import { HoverTip } from '../components/HoverTip'
import { LoadingBanner, Spinner } from '../components/Loading'
import { Pagination } from '../components/Pagination'

const TopologyGraph = React.lazy(() =>
  import('../components/TopologyGraph').then((m) => ({ default: m.TopologyGraph })),
)
const GraphCanvas = React.lazy(() =>
  import('../components/graph/GraphCanvas').then((m) => ({ default: m.GraphCanvas })),
)
import {
  captureLabel,
  driverLabel,
  formatHLCString,
  formatLatencyMS,
  formatProbeError,
  isNodeConfiguredOnline,
  levelBadgeClass,
  levelLabel,
  nodeStatusBadgeClass,
  nodeStatusLabel,
  resolveNodeStatus,
  ToastType,
  transportLabel,
} from '../utils/labels'

interface Props {
  overview: ClusterOverview | null
  runtime: ClusterRuntimeInfo | null
  canWrite?: boolean
  autoRefresh: boolean
  apiError: string | null
  lastRefreshedAt?: number
  onToggleAutoRefresh: () => void
  onRefresh: () => Promise<ClusterOverview | null> | void
  onUnsavedStateChange?: (unsaved: boolean) => void
  notify: (msg: string, type?: ToastType) => void
  onNavigate?: Navigate
}

function formatClockHMS(ts?: number): string {
  if (!ts || ts <= 0) return ''
  const d = new Date(ts)
  const pad = (n: number) => String(n).padStart(2, '0')
  return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`
}

const GUIDE_STORAGE_KEY = 'treesync_show_quickstart_guide'

export const OverviewPage: React.FC<Props> = React.memo(
  ({ overview, runtime, canWrite = true, autoRefresh, apiError, lastRefreshedAt, onToggleAutoRefresh, onRefresh, onUnsavedStateChange, notify, onNavigate }) => {
  const hadInitialRuntimeRef = useRef(Boolean(runtime))
  const prevGraphOvJsonRef = useRef('')
  const prevGraphStateJsonRef = useRef('')
  const graphStateSeqRef = useRef(0)
  const graphOvSeqRef = useRef(0)
  const [selectedId, setSelectedId] = useState<string | null>(null)
  const [matrix, setMatrix] = useState<{ nodes: TopologyNode[]; matrix: NetworkCell[] } | null>(null)
  const [matrixOpen, setMatrixOpen] = useState<boolean | null>(null)
  const [matrixSearch, setMatrixSearch] = useState('')
  const [matrixPage, setMatrixPage] = useState(1)
  const [matrixPageSize, setMatrixPageSize] = useState(15)
  const [busy, setBusy] = useState(false)
  const [probingId, setProbingId] = useState<string | null>(null)
  const [gcBusy, setGcBusy] = useState(false)
  const [refreshing, setRefreshing] = useState(false)
  const [historyGaps, setHistoryGaps] = useState<HistoryGapRecord[]>([])
  const [gapJobs, setGapJobs] = useState<Record<string, GapRecoveryJob>>({})
  const [resolvingGapId, setResolvingGapId] = useState<string | null>(null)
  const [rebuildingGapId, setRebuildingGapId] = useState<string | null>(null)
  const [graphState, setGraphState] = useState<GraphStateResponse | null>(null)
  const [graphOverview, setGraphOverview] = useState<GraphOverview | null>(null)
  const [upgradingToGraph, setUpgradingToGraph] = useState(false)
  const [confirmState, setConfirmState] = useState<{
    options: ConfirmOptions
    action: () => Promise<void>
  } | null>(null)

  const refreshGraphData = useCallback(async () => {
    const seq = ++graphStateSeqRef.current
    const ovSeq = ++graphOvSeqRef.current
    try {
      const [st, gov] = await Promise.all([
        api.graphState().catch(() => null),
        api.graphOverview().catch(() => null),
      ])
      if (seq !== graphStateSeqRef.current) return
      if (st) {
        const stJson = JSON.stringify(st)
        if (stJson !== prevGraphStateJsonRef.current) {
          prevGraphStateJsonRef.current = stJson
          setGraphState(st)
        }
      }
      if (gov && ovSeq === graphOvSeqRef.current) {
        const serialized = JSON.stringify(gov)
        if (serialized !== prevGraphOvJsonRef.current) {
          prevGraphOvJsonRef.current = serialized
          setGraphOverview(gov)
        }
      }
    } catch {
      // ignore fallback errors
    }
  }, [])

  const handleGraphStateChange = useCallback<React.Dispatch<React.SetStateAction<GraphStateResponse | null>>>((next) => {
    setGraphState((prev) => {
      const resolved = typeof next === 'function' ? next(prev) : next
      prevGraphStateJsonRef.current = resolved ? JSON.stringify(resolved) : ''
      return resolved
    })
  }, [])

  const handleRefreshClusterFromGraph = useCallback(() => {
    void onRefresh()
  }, [onRefresh])

  useEffect(() => {
    void refreshGraphData()
  }, [refreshGraphData, overview?.config_version])

  useEffect(() => {
    if (!autoRefresh || graphState?.mode !== 'graph') return
    let active = true
    const tick = () => {
      if (!active || (typeof document !== 'undefined' && document.hidden)) return
      const ovSeq = ++graphOvSeqRef.current
      api
        .graphOverview()
        .then((gov) => {
          if (!active || ovSeq !== graphOvSeqRef.current) return
          const serialized = JSON.stringify(gov)
          if (serialized !== prevGraphOvJsonRef.current) {
            prevGraphOvJsonRef.current = serialized
            setGraphOverview(gov)
          }
        })
        .catch(() => {})
    }
    const timer = window.setInterval(tick, 3500)
    const onVis = () => {
      if (!document.hidden) tick()
    }
    document.addEventListener('visibilitychange', onVis)
    return () => {
      active = false
      window.clearInterval(timer)
      document.removeEventListener('visibilitychange', onVis)
    }
  }, [autoRefresh, graphState?.mode])

  const handleUpgradeToGraph = () => {
    setConfirmState({
      options: {
        title: '无损升级为自由多子图拓扑 (GraphSync)',
        message: (
          <>
            将把当前树形拓扑的所有节点、链路与同步规则<strong>无损自动转换</strong>为多子图自由连线模型，升级后支持：
            <ul style={{ marginTop: 8, paddingLeft: 18, fontSize: 12.5 }}>
              <li>自由动态添加独立节点、手动拖拽连线、任意组合单/多子图</li>
              <li>每条连线独立配置单/双向、反拨穿墙、实时/轮询/Cron、脱敏/表改名</li>
              <li>Tarjan 环路静态检测 + 草稿差分预览与原子热发布</li>
            </ul>
          </>
        ),
        confirmText: '确认无损升级',
        tone: 'primary',
      },
      action: async () => {
        setUpgradingToGraph(true)
        try {
          const res = await api.convertTreeToGraph(true)
          setGraphState(res.state)
          await refreshGraphData()
          onRefresh()
          notify('已无损升级为 GraphSync 自由多子图拓扑模式！', 'success')
        } catch (e: unknown) {
          notify(`升级失败：${(e as Error).message}`, 'error')
        } finally {
          setUpgradingToGraph(false)
        }
      },
    })
  }

  const [guideOpen, setGuideOpen] = useState(() => {
    try {
      return localStorage.getItem(GUIDE_STORAGE_KEY) === '1'
    } catch {
      return false
    }
  })

  useEffect(() => {
    let active = true
    api
      .networkMatrix()
      .then((res) => {
        if (active) setMatrix(res)
      })
      .catch(() => {})
    return () => {
      active = false
    }
  }, [overview?.config_version])

  const openGapCount = overview?.open_history_gaps ?? 0
  useEffect(() => {
    if (openGapCount <= 0) {
      setHistoryGaps([])
      setGapJobs({})
      return
    }
    let active = true
    Promise.all([
      api.listHistoryGaps().catch(() => ({ gaps: [], open_count: 0 })),
      api.listGapRecoveryJobs().catch(() => ({ jobs: [] })),
    ]).then(([gRes, jRes]) => {
      if (!active) return
      setHistoryGaps((gRes.gaps || []).filter((g) => g.status === 'OPEN'))
      const jm: Record<string, GapRecoveryJob> = {}
      for (const job of jRes.jobs || []) {
        jm[`${job.node_id}:${job.gap_id}`] = job
      }
      setGapJobs(jm)
    })
    return () => {
      active = false
    }
  }, [openGapCount, overview?.config_version])

  const requestRebuildGap = (g: HistoryGapRecord) => {
    setConfirmState({
      options: {
        title: `确认执行断点重建：${g.node_id}`,
        message: (
          <div style={{ display: 'grid', gap: 6 }}>
            <div>
              将对节点 <strong>{g.node_id}</strong> 的历史缺口（<code>{g.expected_pos} → {g.actual_pos}</code>）按外键顺序逐表执行 Merkle v2 安全双向重建（<code>MERGE_KEEP_SOURCE</code>）。
            </div>
            <div style={{ fontSize: 12.5, color: 'var(--text-muted)' }}>
              每完成一张表都会持久化进度，中断后可随时断点续跑；全部核对一致后自动核销缺口。
            </div>
          </div>
        ),
        confirmText: '确认开始断点重建',
        tone: 'primary',
      },
      action: async () => {
        setRebuildingGapId(g.gap_id)
        try {
          const res = await api.rebuildHistoryGap(g.node_id, g.gap_id, {
            repair_mode: 'MERGE_KEEP_SOURCE',
          })
          const job = res.job
          if (job) {
            setGapJobs((prev) => ({ ...prev, [`${g.node_id}:${g.gap_id}`]: job }))
          }
          if (job?.status === 'VERIFIED') {
            setHistoryGaps((prev) => prev.filter((item) => item.gap_id !== g.gap_id))
            notify(
              `断点重建已完成（应用 ${job.rows_repaired} 行）：当前状态已 100% 核对一致（注：历史事件区间不完整）`,
              'success',
            )
            onRefresh()
          } else {
            const done = job?.completed_tables?.length ?? 0
            const total = job?.tables?.length ?? 0
            notify(
              `断点重建已保存进度（已完成 ${done}/${total} 表，可随时续跑）：${res.error || job?.error || '存在待核对项'}`,
              'warning',
            )
          }
        } catch (e: unknown) {
          notify(`断点重建失败：${(e as Error).message}`, 'error')
        } finally {
          setRebuildingGapId(null)
        }
      },
    })
  }

  const requestResolveGap = (g: HistoryGapRecord) => {
    setConfirmState({
      options: {
        title: `确认标记历史缺口为已解决？`,
        message: (
          <div style={{ display: 'grid', gap: 6 }}>
            <div>
              节点 <strong>{g.node_id}</strong> 的缺口（<code>{g.expected_pos} → {g.actual_pos}</code>）将被人工核销为 <strong>RESOLVED</strong>。
            </div>
            <div style={{ fontSize: 12.5, color: '#fda4af' }}>
              请确认您已完成全量快照或 Merkle 对账核验，直接标记不会自动修复缺失的数据。
            </div>
          </div>
        ),
        confirmText: '确认标记已解决',
        tone: 'warning',
      },
      action: async () => {
        setResolvingGapId(g.gap_id)
        try {
          await api.resolveHistoryGap(g.node_id, g.gap_id)
          setHistoryGaps((prev) => prev.filter((item) => item.gap_id !== g.gap_id))
          notify(`已将节点「${g.node_id}」的历史缺口标记为已核对解决`, 'success')
          onRefresh()
        } catch (e: unknown) {
          notify(`标记历史缺口失败：${(e as Error).message}`, 'error')
        } finally {
          setResolvingGapId(null)
        }
      },
    })
  }

  const toggleGuide = () => {
    const next = !guideOpen
    setGuideOpen(next)
    try {
      localStorage.setItem(GUIDE_STORAGE_KEY, next ? '1' : '0')
    } catch {
      // ignore storage errors
    }
  }

  const nodes = overview?.nodes
  const runtimeNodeId = runtime?.node_id
  const selectedNode = useMemo(() => {
    if (!nodes?.length) return undefined

    const manuallySelected = nodes.find((node) => node.node_id === selectedId)
    if (manuallySelected) return manuallySelected

    if (typeof window !== 'undefined') {
      const configuredId = window.__TREESYNC_CONFIG__?.localNodeId?.trim()
      const configuredNode = nodes.find((node) => node.node_id === configuredId)
      if (configuredNode) return configuredNode

      const pageHost = window.location.hostname.toLowerCase().replace(/\.$/, '')
      if (pageHost) {
        // The console and data plane use different ports. Only a unique host identifies a node.
        const hostMatches = nodes.filter((node) => {
          try {
            return new URL(node.endpoint).hostname.toLowerCase().replace(/\.$/, '') === pageHost
          } catch {
            return false
          }
        })
        if (hostMatches.length === 1) return hostMatches[0]
      }
    }

    return nodes.find((node) => node.node_id === runtimeNodeId) ?? nodes[0]
  }, [nodes, runtimeNodeId, selectedId])

  const handleProbe = async (n: NodeRuntimeStats) => {
    setProbingId(n.node_id)
    try {
      const res = await api.probeNode(n.node_id)
      if (res.reachable) {
        notify(
          res.config_synced
            ? `节点「${n.name}」连接正常，最新配置 v${res.config_version} 已下发并触发同步！`
            : `节点「${n.name}」探测连通，已恢复在线！`,
          'success',
        )
      } else if (res.status === 'paused') {
        notify(`节点「${n.name}」当前处于手动暂停状态，如需同步请点击「恢复节点上线并补齐」。`, 'warning')
      } else if (res.status === 'policy_restricted') {
        notify(`节点「${n.name}」受网络策略限制，当前控制台无法探测。`, 'warning')
      } else {
        notify(`节点「${n.name}」仍不可达：${formatProbeError(res.probe_error)}`, 'warning')
      }
      onRefresh()
    } catch (e: unknown) {
      notify(`连接探测失败：${(e as Error).message}`, 'error')
    } finally {
      setProbingId(null)
    }
  }

  const requestToggle = (n: NodeRuntimeStats) => {
    const configuredOnline = isNodeConfiguredOnline(n)
    setConfirmState({
      options: {
        title: configuredOnline ? `暂停节点「${n.name}」同步` : `恢复节点「${n.name}」上线`,
        message: configuredOnline ? (
          <>
            确定要将节点 <strong>{n.name}</strong>（<code>{n.node_id}</code>）手动暂停吗？
            <div style={{ marginTop: 8, fontSize: 12.5, color: 'var(--text-muted)' }}>
              若该节点为中间汇聚层，暂停后更上级节点将自动启用直连容灾旁路接管其下属节点同步。
            </div>
          </>
        ) : (
          <>
            确定要解除节点 <strong>{n.name}</strong> 的暂停状态并恢复上线吗？若网络连通，系统会自动下发最新配置并按位点补齐断网期间的增量变更。
          </>
        ),
        confirmText: configuredOnline ? '确认暂停' : '确认恢复上线',
        tone: configuredOnline ? 'danger' : 'primary',
      },
      action: async () => {
        setBusy(true)
        try {
          const res = await api.toggleNode(n.node_id, !configuredOnline)
          if (configuredOnline) {
            notify(
              `节点「${n.name}」已手动暂停同步。若为中间层节点，上级已自动启用直连容灾旁路。`,
              'warning',
            )
          } else if (res.reachable) {
            notify(`节点「${n.name}」已恢复上线，系统正在自动补齐断网期间的增量数据！`, 'success')
          } else if (res.status === 'policy_restricted') {
            notify(`节点「${n.name}」已解除暂停，当前控制台受网络策略限制，无法确认连接。`, 'warning')
          } else {
            notify(
              `节点「${n.name}」已解除暂停，但当前网络不可达：${formatProbeError(res.probe_error)}`,
              'warning',
            )
          }
          onRefresh()
        } catch (e: unknown) {
          notify(`操作失败：${(e as Error).message}`, 'error')
        } finally {
          setBusy(false)
        }
      },
    })
  }

  const handleRunGC = async () => {
    setGcBusy(true)
    try {
      const res = await api.runGC()
      const r = res.report
      const total =
        r.outbox_deleted + r.applied_deleted + r.conflicts_deleted + r.dlq_deleted + r.tombstones_deleted
      notify(
        total > 0
          ? `有界存储 GC 完成：本次安全回收 ${total} 条历史边车记录（Outbox ${r.outbox_deleted} / 去重 ${r.applied_deleted} / 冲突 ${r.conflicts_deleted} / 死信 ${r.dlq_deleted} / 墓碑 ${r.tombstones_deleted}）`
          : `有界存储 GC 巡检完成：当前边车表无需清理（Outbox 待消费积压 ${r.outbox_backlog_rows} 条）`,
        'success',
      )
      onRefresh()
    } catch (e: unknown) {
      notify(`执行边车 GC 失败：${(e as Error).message}`, 'error')
    } finally {
      setGcBusy(false)
    }
  }

  const handleSelectTopologyNode = useCallback((n: NodeRuntimeStats) => {
    setSelectedId(n.node_id)
  }, [])

  const cellMap = useMemo(() => {
    const m = new Map<string, NetworkCell>()
    ;(matrix?.matrix || []).forEach((c) => m.set(`${c.from_id}|${c.to_id}`, c))
    return m
  }, [matrix])

  const gc = runtime?.gc_stats
  const gcTotalReclaimed = gc
    ? gc.outbox_deleted + gc.applied_deleted + gc.conflicts_deleted + gc.dlq_deleted + gc.tombstones_deleted
    : 0

  const bypassRoutes = useMemo(() => {
    if (!overview?.failover_active) return []

    const links = overview.links || []
    const nodesById = new Map((overview.nodes || []).map((node) => [node.node_id, node]))
    const interruptedTargets = new Set(
      links.filter((link) => !link.is_failover && !link.active).map((link) => link.to_id),
    )

    return links.filter((link) => link.is_failover && link.active).map((link) => {
      const target = nodesById.get(link.to_id)
      const sourceName = nodesById.get(link.from_id)?.name || link.from_id
      const targetName = target?.name || link.to_id
      const parent = target && nodesById.get(target.parent_id)
      const route = `${sourceName}与${targetName}正在通过直连旁路同步。`
      const key = `${link.from_id}:${link.to_id}`
      if (!parent) return { key, message: route }

      const parentStatus = resolveNodeStatus(parent)
      if (parentStatus !== 'online') {
        return { key, message: `${parent.name}${nodeStatusLabel(parentStatus, true)}。${route}` }
      }
      if (interruptedTargets.has(link.to_id) || parent.unreachable_peers?.includes(link.to_id)) {
        return { key, message: `${parent.name}在线，至${targetName}的主链路中断。${route}` }
      }
      return { key, message: route }
    })
  }, [overview])

  const handleManualTopologyRefresh = async () => {
    if (refreshing) return
    setRefreshing(true)
    const minSpin = new Promise((resolve) => window.setTimeout(resolve, 460))
    try {
      const [ov, nextMatrix] = await Promise.all([
        Promise.resolve(onRefresh()),
        api.networkMatrix().catch(() => null),
        refreshGraphData(),
        minSpin,
      ])
      if (nextMatrix) setMatrix(nextMatrix)
      const latest = ov || overview
      if (ov === null) {
        notify('刷新拓扑失败：无法连接控制面服务，请检查网络或服务状态', 'error')
      } else if (latest) {
        const observable =
          (latest.policy_restricted_nodes ?? 0) > 0
            ? latest.observable_nodes ?? latest.total_nodes
            : latest.total_nodes
        notify(
          `拓扑状态已刷新：在线 ${latest.online_nodes}/${observable} 台 · 配置 v${latest.config_version} · 累计应用 ${latest.total_applied} 条`,
          'success',
        )
      } else {
        notify('拓扑状态已刷新', 'success')
      }
    } catch (e: unknown) {
      await minSpin
      notify(`刷新拓扑失败：${(e as Error).message}`, 'error')
    } finally {
      setRefreshing(false)
    }
  }

  const maxTreeLevel = useMemo(
    () => (overview?.nodes || []).reduce((m, n) => Math.max(m, n.level), 0),
    [overview?.nodes],
  )
  const topoTailDelayMs = 360 + Math.min(maxTreeLevel, 4) * 340

  const isGraphMode =
    overview?.mode === 'graph' ||
    graphState?.mode === 'graph' ||
    graphOverview?.mode === 'graph'

  return (
    <div>
      {/* Topology Canvas & Inspector */}
      <div className={`card topo-card ${isGraphMode ? 'is-graph-mode' : ''} ${refreshing ? 'is-refreshing' : ''}`.trim()}>
        <div className="card-header">
          <div className="card-title">
            <Network size={17} color="var(--cyan)" />
            <span>{isGraphMode ? '自由多子图同步拓扑画布（GraphSync Studio）' : '多级树形实时同步拓扑图'}</span>
            {isGraphMode ? (
              <span className="badge badge-blue" style={{ fontWeight: 500 }}>
                {graphOverview?.total_subgraphs ?? 0} 个子图 · {graphOverview?.total_nodes ?? 0} 节点 · {graphOverview?.total_edges ?? 0} 条连线
              </span>
            ) : (
              <span className="badge badge-slate" style={{ fontWeight: 500 }}>
                点击节点查详情 · 悬停链路查策略
              </span>
            )}
          </div>
          <div style={{ display: 'flex', alignItems: 'center', gap: 8, flexWrap: 'wrap' }}>
            {!isGraphMode && canWrite && graphState?.can_convert_from_tree && (
              <button
                type="button"
                className="btn btn-sm btn-primary"
                disabled={upgradingToGraph}
                onClick={handleUpgradeToGraph}
              >
                <Sparkles size={13} /> {upgradingToGraph ? '升级中...' : '升级为自由多子图拓扑'}
              </button>
            )}
            {lastRefreshedAt ? (
              <span className="topo-updated-at" title="最近一次拉取拓扑与运行态的时间">
                已更新 {formatClockHMS(lastRefreshedAt)}
              </span>
            ) : null}
            <HoverTip
              preferPlacement="bottom"
              maxWidth={340}
              content={
                <div className="tip-card">
                  <div className="tip-card-title">
                    {autoRefresh ? '实时监控中（每 3 秒自动刷新）' : '实时监控已暂停'}
                  </div>
                  <p className="tip-card-desc">
                    定时拉取控制面 <code>/cluster/overview</code> 与 <code>/cluster/runtime</code>，自动更新：
                  </p>
                  <ul className="tip-card-list">
                    <li>拓扑图各节点在线状态、捕获/应用条数与同步延迟</li>
                    <li>跨级链路通断、断链熔断与容灾直连旁路状态</li>
                    <li>待仲裁冲突数、异常死信数及主备节点运行指标</li>
                  </ul>
                  <div className="tip-card-note">
                    {autoRefresh ? '点击可暂停自动刷新（排查页面细节时更安静）。' : '点击可恢复每 3 秒自动监控刷新。'}
                  </div>
                </div>
              }
            >
              <button
                type="button"
                className={`status-pill ${
                  apiError ? 'status-pill-error' : autoRefresh ? 'status-pill-live' : 'status-pill-paused'
                }`}
                style={{ cursor: 'pointer' }}
                onClick={onToggleAutoRefresh}
              >
                {apiError ? (
                  <>连接断开</>
                ) : autoRefresh ? (
                  <>
                    <span className="pulse-dot" />
                    <span>实时监控中</span>
                    <Pause size={11} />
                  </>
                ) : (
                  <>
                    <Play size={11} />
                    <span>已暂停监控</span>
                  </>
                )}
              </button>
            </HoverTip>
            <button
              type="button"
              className={`btn btn-sm topo-refresh-btn ${refreshing ? 'topo-refresh-btn-active' : ''}`.trim()}
              disabled={refreshing}
              onClick={handleManualTopologyRefresh}
            >
              <RefreshCw size={13} className={refreshing ? 'spin' : ''} />{' '}
              {refreshing ? '刷新中...' : '刷新拓扑'}
            </button>
          </div>
        </div>
        <div className={`card-body ${isGraphMode ? 'gs-card-body-flush' : ''}`.trim()} style={{ position: 'relative' }}>
          {refreshing && (
            <div className="topo-refresh-progress" aria-hidden="true">
              <span />
            </div>
          )}
          {refreshing && (
            <div className="topo-refresh-pill" role="status" aria-live="polite">
              <RefreshCw size={12} className="spin" />
              <span>正在刷新拓扑节点与链路状态…</span>
            </div>
          )}
          {overview && (overview.policy_restricted_nodes ?? 0) > 0 && (
            <div
              className="banner banner-info"
              style={{ marginBottom: 12, fontSize: 12.5, alignItems: 'center' }}
            >
              <Shield size={16} />
              <span>
                <strong>
                  观测视角：{overview.observer_node_name || overview.observer_node_id || '当前节点'}（{levelLabel(overview.observer_level ?? 0)}）
                </strong>
                {' — '}
                共 {overview.policy_restricted_nodes} 个上级/跨分支节点受单向防火墙策略限制未直连探测（标记为「策略受限」，不代表节点故障）；当前在线统计覆盖{' '}
                {overview.observable_nodes ?? Math.max(0, overview.total_nodes - (overview.policy_restricted_nodes ?? 0))} 个可观测节点。
              </span>
            </div>
          )}
          {isGraphMode ? (
            <Suspense fallback={<LoadingBanner text="正在加载自由多子图编排画布 (GraphSync Studio)..." />}>
              <GraphCanvas
                graphOverview={graphOverview}
                graphState={graphState}
                canWrite={canWrite}
                refreshing={refreshing}
                onRefreshGraph={refreshGraphData}
                onGraphStateChange={handleGraphStateChange}
                onRefreshCluster={handleRefreshClusterFromGraph}
                onUnsavedStateChange={onUnsavedStateChange}
                onNavigate={onNavigate}
                notify={notify}
              />
            </Suspense>
          ) : !overview ? (
            <LoadingBanner text="正在加载多级树形拓扑与各节点运行指标..." />
          ) : (
            <Suspense fallback={<LoadingBanner text="正在加载多级树形拓扑画布..." />}>
              <TopologyGraph
                nodes={overview.nodes}
                links={overview.links}
                selectedId={selectedNode?.node_id ?? null}
                onSelect={handleSelectTopologyNode}
                clusterConfigVersion={overview.config_version}
                failoverActive={overview.failover_active}
              />
            </Suspense>
          )}

          {!isGraphMode && selectedNode && (() => {
            const selectedStatus = resolveNodeStatus(selectedNode)
            const selectedConfiguredOnline = isNodeConfiguredOnline(selectedNode)
            const isProbing = probingId === selectedNode.node_id
            const cfgLag =
              selectedStatus === 'online' &&
              !!overview?.config_version &&
              selectedNode.config_version > 0 &&
              selectedNode.config_version !== overview.config_version
            return (
              <div
                className="topo-inspector overview-enter-inspector"
                style={{ '--topo-tail-delay': `${topoTailDelayMs}ms` } as React.CSSProperties}
              >
                <div style={{ flex: 1, minWidth: 280 }}>
                  <div style={{ display: 'flex', alignItems: 'center', gap: 8, marginBottom: 8, flexWrap: 'wrap' }}>
                    <strong style={{ fontSize: 14 }}>{selectedNode.name}</strong>
                    <span className={`badge ${levelBadgeClass(selectedNode.level)}`}>{levelLabel(selectedNode.level)}</span>
                    <span className={`badge ${nodeStatusBadgeClass(selectedStatus)}`}>
                      {nodeStatusLabel(selectedStatus)}
                    </span>
                    {selectedNode.level === 0 && selectedNode.leader_active && selectedStatus === 'online' && (
                      <span className="badge badge-amber">★ 主节点 Leader</span>
                    )}
                    {selectedNode.failover_active &&
                      (overview?.failover_active ||
                        (overview?.links || []).some(
                          (lk) =>
                            lk.is_failover &&
                            lk.active &&
                            (lk.from_id === selectedNode.node_id || lk.to_id === selectedNode.node_id),
                        )) && <span className="badge badge-amber">⚡ 容灾直连旁路中</span>}
                    {cfgLag && (
                      <span className="badge badge-amber">
                        配置待追平 v{selectedNode.config_version} → v{overview?.config_version}
                      </span>
                    )}
                    {selectedNode.pending_conflicts > 0 && (
                      <button
                        type="button"
                        className="badge badge-amber"
                        style={{ border: 'none', cursor: onNavigate ? 'pointer' : 'default' }}
                        onClick={() => onNavigate?.('conflicts', { nodeId: selectedNode.node_id })}
                      >
                        待仲裁冲突 {selectedNode.pending_conflicts} →
                      </button>
                    )}
                    {selectedNode.pending_dlq > 0 && (
                      <button
                        type="button"
                        className="badge badge-red"
                        style={{ border: 'none', cursor: onNavigate ? 'pointer' : 'default' }}
                        onClick={() => onNavigate?.('events', { nodeId: selectedNode.node_id })}
                      >
                        异常死信 {selectedNode.pending_dlq} →
                      </button>
                    )}
                    {selectedNode.unreachable_peers && selectedNode.unreachable_peers.length > 0 && (
                      <span className="badge badge-red">
                        暂不可达对端：{selectedNode.unreachable_peers.join(', ')}
                      </span>
                    )}
                  </div>
                  <div className="topo-inspector-meta">
                    <span>
                      节点标识：<code className="mono">{selectedNode.node_id}</code>
                    </span>
                    <span>
                      访问地址：<code className="mono">{selectedNode.endpoint || '-'}</code>
                    </span>
                    <span>数据库：{driverLabel(selectedNode.driver)}</span>
                    <span>变更捕获：{captureLabel(selectedNode.capture_mode)}</span>
                    <span>链路模式：{transportLabel(selectedNode.transport_mode)}</span>
                    <span>
                      捕获 / 应用：
                      <strong>↑ {selectedNode.outbox_seq.toLocaleString()}</strong> /{' '}
                      <strong>↓ {selectedNode.applied_count.toLocaleString()}</strong>
                    </span>
                    {selectedNode.probe_rtt_ms && selectedNode.probe_rtt_ms > 0 ? (
                      <span>
                        探活 RTT：<strong>{formatLatencyMS(selectedNode.probe_rtt_ms)}</strong>
                      </span>
                    ) : null}
                    <span>
                      同步延迟：
                      <strong>
                        {selectedNode.latency_samples && selectedNode.latency_samples > 0
                          ? selectedNode.avg_latency_ms > 0
                            ? `${formatLatencyMS(selectedNode.avg_latency_ms)} (近 ${selectedNode.latency_samples} 条)`
                            : `<1ms (近 ${selectedNode.latency_samples} 条)`
                          : selectedNode.avg_latency_ms > 0
                            ? formatLatencyMS(selectedNode.avg_latency_ms)
                            : '--'}
                      </strong>
                    </span>
                    {selectedNode.config_version > 0 && <span>配置版本：v{selectedNode.config_version}</span>}
                    <span title={selectedNode.hlc || ''}>最近同步：{formatHLCString(selectedNode.hlc)}</span>
                  </div>
                  {selectedStatus === 'unreachable' && (
                    <div
                      style={{
                        marginTop: 8,
                        padding: '6px 10px',
                        background: 'rgba(251, 113, 133, 0.14)',
                        border: '1px solid rgba(251, 113, 133, 0.34)',
                        borderRadius: 8,
                        color: '#fecdd3',
                        fontSize: 12,
                      }}
                      title={selectedNode.probe_error || ''}
                    >
                      <strong>连通性诊断：</strong>
                      {formatProbeError(selectedNode.probe_error)}
                      {selectedNode.probe_error && (
                        <span className="mono" style={{ marginLeft: 6, fontSize: 11, color: '#fda4af', opacity: 0.9 }}>
                          ({selectedNode.probe_error})
                        </span>
                      )}
                    </div>
                  )}
                  {selectedStatus === 'policy_restricted' && (
                    <div
                      style={{
                        marginTop: 8,
                        padding: '6px 10px',
                        background: 'rgba(139, 92, 246, 0.16)',
                        border: '1px solid rgba(167, 139, 250, 0.34)',
                        borderRadius: 8,
                        color: '#ddd6fe',
                        fontSize: 12,
                      }}
                      title={selectedNode.probe_error || ''}
                    >
                      <strong>策略视角说明：</strong>
                      受跨级单向网络访问策略限制，当前控制台无法直连探测该节点，不代表该节点故障或同步中断；如需全树探测请登录根节点控制台。
                      {selectedNode.probe_error && (
                        <span className="mono" style={{ marginLeft: 6, fontSize: 11, color: '#c4b5fd', opacity: 0.9 }}>
                          ({selectedNode.probe_error})
                        </span>
                      )}
                    </div>
                  )}
                </div>
                {selectedNode.level > 0 && canWrite && (
                  <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap' }}>
                    {selectedStatus === 'unreachable' && (
                      <button
                        className="btn btn-sm btn-primary"
                        disabled={busy || isProbing}
                        onClick={() => handleProbe(selectedNode)}
                      >
                        <RefreshCw size={13} className={isProbing ? 'spin' : ''} />
                        {isProbing ? '探测中...' : '重新检测连接'}
                      </button>
                    )}
                    <button
                      className={`btn btn-sm ${selectedConfiguredOnline ? 'btn-danger' : 'btn-success'}`}
                      disabled={busy || isProbing}
                      onClick={() => requestToggle(selectedNode)}
                    >
                      <Power size={13} />
                      {selectedConfiguredOnline ? '暂停该节点同步' : '恢复节点上线并补齐'}
                    </button>
                  </div>
                )}
              </div>
            )
          })()}
        </div>
      </div>

      {overview?.failover_active && (
        <div className="banner banner-warning" style={{ alignItems: 'flex-start', flexDirection: 'column', gap: 6 }}>
          <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
            <AlertTriangle size={18} />
            <strong>容灾旁路已激活</strong>
          </div>
          {bypassRoutes.length > 0 ? (
            <ul style={{ margin: 0, paddingLeft: 26, maxHeight: 120, overflowY: 'auto' }}>
              {bypassRoutes.map(({ key, message }) => <li key={key}>{message}</li>)}
            </ul>
          ) : (
            <span>部分节点正在通过直连旁路同步。</span>
          )}
        </div>
      )}

      {openGapCount > 0 && (
        <div className="banner banner-danger data-fade-in" style={{ display: 'flex', flexDirection: 'column', gap: 10 }}>
          <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', flexWrap: 'wrap', gap: 8 }}>
            <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
              <AlertTriangle size={18} />
              <strong>检测到 {openGapCount} 项持久化历史缺口（需对账重建）：</strong>
              <span>部分节点发生 Binlog 过期截断或离线过久触发 Outbox 强制回收，增量追平可能遗漏窗口内变更。</span>
            </div>
            {onNavigate && (
              <button className="btn btn-sm btn-primary" type="button" onClick={() => onNavigate('reconcile')}>
                前往对账重建 <ArrowRight size={12} />
              </button>
            )}
          </div>
          {historyGaps.length > 0 && (
            <div style={{ display: 'grid', gap: 6 }}>
              {historyGaps.map((g) => {
                const job = gapJobs[`${g.node_id}:${g.gap_id}`]
                const doneTables = job?.completed_tables?.length ?? 0
                const totalTables = job?.tables?.length ?? 0
                const isRebuilding = rebuildingGapId === g.gap_id
                return (
                  <div
                    key={`${g.node_id}-${g.gap_id}`}
                    style={{
                      display: 'flex',
                      alignItems: 'center',
                      justifyContent: 'space-between',
                      gap: 10,
                      flexWrap: 'wrap',
                      padding: '8px 12px',
                      borderRadius: 10,
                      background: 'rgba(127, 29, 29, 0.24)',
                      border: '1px solid rgba(251, 113, 133, 0.34)',
                      fontSize: 12.2,
                    }}
                  >
                    <div style={{ display: 'flex', flexDirection: 'column', gap: 3, minWidth: 0, flex: '1 1 320px' }}>
                      <div style={{ display: 'flex', alignItems: 'center', gap: 6, flexWrap: 'wrap' }}>
                        <span className="badge badge-red">
                          {g.kind === 'BINLOG_PURGED' ? 'Binlog 截断' : g.kind === 'OUTBOX_REPLAY_GAP' ? 'Outbox 续传缺口' : 'Outbox 强清理'}
                        </span>
                        <strong>{g.node_id}</strong>
                        {g.peer_id && (
                          <span style={{ color: 'var(--text-muted)' }}>
                            对端：<code>{g.peer_id}</code>
                          </span>
                        )}
                        <code className="mono" style={{ fontSize: 11.5 }}>
                          {g.expected_pos} → {g.actual_pos}
                        </code>
                        {job && totalTables > 0 && (
                          <span className="badge badge-amber">
                            断点进度 {doneTables}/{totalTables} 表（{job.status === 'PAUSED' ? '可续跑' : job.status}）
                          </span>
                        )}
                      </div>
                      <div style={{ color: '#fecdd3' }}>{g.message}</div>
                      {job?.error && (
                        <div style={{ color: '#fde68a', fontSize: 11.5 }}>最近重建提示：{job.error}</div>
                      )}
                    </div>
                    {canWrite && (
                    <div style={{ display: 'flex', gap: 6, flexWrap: 'wrap' }}>
                      <button
                        className="btn btn-sm btn-primary"
                        type="button"
                        disabled={isRebuilding || resolvingGapId === g.gap_id}
                        onClick={() => requestRebuildGap(g)}
                        title="按外键顺序逐表断点对账重建（安全双向模式 + 删除墓碑防复活），全部核对一致后自动核销"
                      >
                        {isRebuilding ? <Spinner size={12} color="#fff" /> : <RefreshCw size={12} />}{' '}
                        {isRebuilding ? '重建核对中...' : job && doneTables > 0 ? '断点续跑重建' : '一键断点重建'}
                      </button>
                      {g.kind !== 'OUTBOX_REPLAY_GAP' && <button
                        className="btn btn-sm"
                        type="button"
                        disabled={isRebuilding || resolvingGapId === g.gap_id}
                        onClick={() => requestResolveGap(g)}
                        title="完成人工核对或快照重建后点击标记为已解决"
                      >
                        {resolvingGapId === g.gap_id ? <Spinner size={12} /> : <CheckCircle2 size={12} />}{' '}
                        标记已解决
                      </button>}
                    </div>
                    )}
                  </div>
                )
              })}
            </div>
          )}
        </div>
      )}

      {/* Collapsible 4-Step Quick Start Guide */}
      <div className="card">
        <div className="card-header" style={{ cursor: 'pointer' }} onClick={toggleGuide}>
          <div className="card-title">
            <Compass size={17} color="var(--cyan)" />
            <span>
              {overview?.mode === 'graph' || graphState?.mode === 'graph'
                ? '快速上手：4 步编排多子图拓扑与边级同步'
                : '快速上手：4 步接入新服务器与配置单表 / 整库同步'}
            </span>
            <span className="badge badge-blue">操作指南</span>
          </div>
          <button
            className="btn btn-sm"
            type="button"
            onClick={(e) => {
              e.stopPropagation()
              toggleGuide()
            }}
          >
            {guideOpen ? (
              <>
                <ChevronUp size={13} /> 收起指引
              </>
            ) : (
              <>
                <ChevronDown size={13} /> 展开指引
              </>
            )}
          </button>
        </div>
        {guideOpen && (
          <div className="card-body">
            {overview?.mode === 'graph' || graphState?.mode === 'graph' ? (
            <div className="guide-grid">
              <div className="guide-step">
                <div>
                  <div className="guide-step-title">
                    <span className="guide-step-num">1</span>
                    <span>部署同步节点服务</span>
                  </div>
                  <div className="guide-step-desc" style={{ marginTop: 6 }}>
                    在目标服务器上启动 <code>treesync serve</code>，配置本机 MySQL / PostgreSQL / MariaDB / SQLite 连接与相同集群密钥。
                  </div>
                </div>
                <a className="btn btn-sm" href={getOnboardingDocsUrl()} target="_blank" rel="noreferrer">
                  上线步骤与建库 SQL <ArrowRight size={12} />
                </a>
              </div>
              <div className="guide-step">
                <div>
                  <div className="guide-step-title">
                    <span className="guide-step-num">2</span>
                    <span>画布编排节点与同步边</span>
                  </div>
                  <div className="guide-step-desc" style={{ marginTop: 6 }}>
                    在上方 GraphSync 画布切换「编排模式」，新增节点、四侧拖拽建边并配置反拨穿墙、SSH 跳板机、实时/Cron 调度与脱敏规则。
                  </div>
                </div>
              </div>
              <div className="guide-step">
                <div>
                  <div className="guide-step-title">
                    <span className="guide-step-num">3</span>
                    <span>静态校验与原子热发布</span>
                  </div>
                  <div className="guide-step-desc" style={{ marginTop: 6 }}>
                    点击「发布变更」执行 Tarjan 环路与投影校验，原子热发布至全图节点，并可按需对新增边执行存量 Bootstrap。
                  </div>
                </div>
                {onNavigate && (
                  <button className="btn btn-sm" type="button" onClick={() => onNavigate('rules')}>
                    查看边规则 <ArrowRight size={12} />
                  </button>
                )}
              </div>
              <div className="guide-step">
                <div>
                  <div className="guide-step-title">
                    <span className="guide-step-num">4</span>
                    <span>实时验证与按边对账修复</span>
                  </div>
                  <div className="guide-step-desc" style={{ marginTop: 6 }}>
                    在多节点数据台比对异构库实时数据，或在一致性对账页按同步边执行 16 分桶 Merkle v2 投影对账与修复。
                  </div>
                </div>
                {onNavigate && (
                  <div style={{ display: 'flex', gap: 6 }}>
                    <button className="btn btn-sm" type="button" onClick={() => onNavigate('workbench')}>
                      数据台 <ArrowRight size={12} />
                    </button>
                    <button className="btn btn-sm" type="button" onClick={() => onNavigate('reconcile')}>
                      边对账 <ArrowRight size={12} />
                    </button>
                  </div>
                )}
              </div>
            </div>
            ) : (
            <div className="guide-grid">
              <div className="guide-step">
                <div>
                  <div className="guide-step-title">
                    <span className="guide-step-num">1</span>
                    <span>部署下级同步服务</span>
                  </div>
                  <div className="guide-step-desc" style={{ marginTop: 6 }}>
                    在目标下级服务器上启动 <code>treesync serve</code>（systemd 服务名 <code>treesync-node</code>），配置本机 MySQL / PostgreSQL / SQLite 连接与相同集群密钥。
                  </div>
                </div>
                <a className="btn btn-sm" href={getOnboardingDocsUrl()} target="_blank" rel="noreferrer">
                  上线步骤与建库 SQL <ArrowRight size={12} />
                </a>
              </div>

              <div className="guide-step">
                <div>
                  <div className="guide-step-title">
                    <span className="guide-step-num">2</span>
                    <span>登记节点与一键整库初始化</span>
                  </div>
                  <div className="guide-step-desc" style={{ marginTop: 6 }}>
                    填写新服务器名称、上级节点与访问地址（<code>http://IP:27310</code>），新空库可直接点击「整库初始化」自动建表并灌数。
                  </div>
                </div>
                {onNavigate && (
                  <button className="btn btn-sm" type="button" onClick={() => onNavigate('nodes')}>
                    前往节点配置 <ArrowRight size={12} />
                  </button>
                )}
              </div>

              <div className="guide-step">
                <div>
                  <div className="guide-step-title">
                    <span className="guide-step-num">3</span>
                    <span>配置单表或整库 (`*`) 规则</span>
                  </div>
                  <div className="guide-step-desc" style={{ marginTop: 6 }}>
                    支持单表精准同步与 <code>*</code> / <code>biz_*</code> 整库通配规则，自动探测单/联合主键并同步异构安全增表/增列 DDL。
                  </div>
                </div>
                {onNavigate && (
                  <button className="btn btn-sm" type="button" onClick={() => onNavigate('rules')}>
                    前往同步规则 <ArrowRight size={12} />
                  </button>
                )}
              </div>

              <div className="guide-step">
                <div>
                  <div className="guide-step-title">
                    <span className="guide-step-num">4</span>
                    <span>实时验证与全库一致巡检</span>
                  </div>
                  <div className="guide-step-desc" style={{ marginTop: 6 }}>
                    在多节点数据台同时比对各库实时行数据，或在一致性对账页一键执行单表 / 整库 Merkle 巡检与自动修复。
                  </div>
                </div>
                {onNavigate && (
                  <div style={{ display: 'flex', gap: 6 }}>
                    <button className="btn btn-sm" type="button" onClick={() => onNavigate('workbench')}>
                      数据台 <ArrowRight size={12} />
                    </button>
                    <button className="btn btn-sm" type="button" onClick={() => onNavigate('reconcile')}>
                      对账巡检 <ArrowRight size={12} />
                    </button>
                  </div>
                )}
              </div>
            </div>
            )}
          </div>
        )}
      </div>

      {/* Clickable KPI Cards */}
      <div
        className="kpi-grid data-stagger-grid overview-kpi-cascade"
        style={{ '--topo-tail-delay': `${topoTailDelayMs}ms` } as React.CSSProperties}
      >
        <div
          className="kpi-card kpi-card-clickable"
          role="button"
          tabIndex={0}
          onClick={() => onNavigate?.('nodes')}
          onKeyDown={(e) => {
            if (e.key === 'Enter' || e.key === ' ') {
              e.preventDefault()
              onNavigate?.('nodes')
            }
          }}
          title="点击前往节点与网络配置"
        >
          <div className="kpi-label">
            <span>{(overview?.policy_restricted_nodes ?? 0) > 0 ? '可测在线 / 可观测节点' : '在线节点 / 总节点'}</span>
            <Server size={16} color="var(--cyan)" />
          </div>
          <div className="kpi-value">
            {overview?.online_nodes ?? 0} /{' '}
            {(overview?.policy_restricted_nodes ?? 0) > 0
              ? overview?.observable_nodes ?? 0
              : overview?.total_nodes ?? 0}
          </div>
          <div className="kpi-sub">
            {(overview?.policy_restricted_nodes ?? 0) > 0
              ? `共 ${overview?.total_nodes ?? 0} 台 · ${overview?.policy_restricted_nodes} 台策略受限 →`
              : overview?.mode === 'graph' || graphState?.mode === 'graph'
                ? '支持自由多子图节点与连线扩展 →'
                : '支持无限多级树形动态扩展 →'}
          </div>
        </div>

        <div
          className="kpi-card kpi-card-clickable"
          role="button"
          tabIndex={0}
          onClick={() => onNavigate?.('events')}
          onKeyDown={(e) => {
            if (e.key === 'Enter' || e.key === ' ') {
              e.preventDefault()
              onNavigate?.('events')
            }
          }}
          title="点击查看实时同步流水"
        >
          <div className="kpi-label">
            <span>累计成功同步事件</span>
            <Activity size={16} color="var(--success)" />
          </div>
          <div className="kpi-value">{overview?.total_applied ?? 0}</div>
          <div className="kpi-sub">累计捕获变更：{overview?.total_outbox ?? 0} 条 →</div>
        </div>

        <div
          className="kpi-card kpi-card-clickable"
          role="button"
          tabIndex={0}
          onClick={() => onNavigate?.('rules')}
          onKeyDown={(e) => {
            if (e.key === 'Enter' || e.key === ' ') {
              e.preventDefault()
              onNavigate?.('rules')
            }
          }}
          title="点击前往同步规则与整库管理"
        >
          <div className="kpi-label">
            <span>当前配置版本</span>
            <CheckCircle2 size={16} color="var(--primary-bright)" />
          </div>
          <div className="kpi-value">v{overview?.config_version ?? 1}</div>
          <div className="kpi-sub">
            已纳管 {runtime?.active_synced_tables.length ?? 0} 张业务表 · 修改热生效 →
          </div>
        </div>

        <div
          className="kpi-card kpi-card-clickable"
          role="button"
          tabIndex={0}
          onClick={() => onNavigate?.('conflicts')}
          onKeyDown={(e) => {
            if (e.key === 'Enter' || e.key === ' ') {
              e.preventDefault()
              onNavigate?.('conflicts')
            }
          }}
          title="点击前往冲突仲裁中心"
        >
          <div className="kpi-label">
            <span>待人工处理冲突</span>
            <AlertTriangle size={16} color={(overview?.pending_conflicts ?? 0) > 0 ? 'var(--warning)' : 'var(--text-muted)'} />
          </div>
          <div className="kpi-value" style={{ color: (overview?.pending_conflicts ?? 0) > 0 ? 'var(--warning)' : undefined }}>
            {overview?.pending_conflicts ?? 0}
          </div>
          <div className="kpi-sub">支持 5 种自动策略 + 逐字段手工合并 →</div>
        </div>

        <div
          className="kpi-card kpi-card-clickable"
          role="button"
          tabIndex={0}
          onClick={() => onNavigate?.('events')}
          onKeyDown={(e) => {
            if (e.key === 'Enter' || e.key === ' ') {
              e.preventDefault()
              onNavigate?.('events')
            }
          }}
          title="点击前往异常重试队列"
        >
          <div className="kpi-label">
            <span>异常重试队列 (DLQ)</span>
            <Shield size={16} color={(overview?.pending_dlq ?? 0) > 0 ? 'var(--danger)' : 'var(--text-muted)'} />
          </div>
          <div className="kpi-value" style={{ color: (overview?.pending_dlq ?? 0) > 0 ? 'var(--danger)' : undefined }}>
            {overview?.pending_dlq ?? 0}
          </div>
          <div className="kpi-sub">异常单条隔离，支持一键批量重试 →</div>
        </div>
      </div>

      {/* Runtime Health, Active-Standby HA & Bounded 9-Table Sidecar GC Panel */}
      {runtime && (
        <div className={hadInitialRuntimeRef.current ? 'card' : 'card data-fade-in'}>
          <div className="card-header">
            <div className="card-title">
              <HardDrive size={17} color="var(--success)" />
              <span>运行健康 · 主备 HA 与 9 表有界存储 (GC) 状态</span>
              <span className={`badge ${runtime.is_leader ? 'badge-green' : 'badge-amber'}`}>
                {runtime.is_leader ? 'Leader 主节点活跃' : 'Standby 热备待命'}
              </span>
              {runtime.open_peers.length > 0 && (
                <span className="badge badge-red">熔断节点：{runtime.open_peers.join(', ')}</span>
              )}
            </div>
            {canWrite && (
            <HoverTip
              preferPlacement="top"
              maxWidth={420}
              content={
                <div className="tip-card">
                  <div className="tip-card-title">立即执行有界 GC · 边车表安全分块回收</div>
                  <p className="tip-card-desc">
                    手动触发当前节点执行一轮<strong>有界分块清理（Chunked GC）</strong>，仅按小批量事务清理 <code>_sync_*</code> 内部边车表中的过期历史记录，<strong>绝不修改或删除任何业务表数据</strong>。
                  </p>
                  <div className="tip-card-sub">点击后依次执行以下操作</div>
                  <ul className="tip-card-list">
                    <li>
                      <strong>Outbox 增量日志（<code>_sync_outbox</code>）</strong>：按安全水位仅清理<strong>全部对端节点已确认消费</strong>且超期的旧事件（若当前存在活跃快照任务会自动跳过）。
                    </li>
                    <li>
                      <strong>幂等去重记录（<code>_sync_applied_events</code>）</strong>：回收超过保留期的已应用事件去重记录。
                    </li>
                    <li>
                      <strong>历史冲突与死信（<code>_sync_conflicts</code> / <code>_sync_dlq</code>）</strong>：仅清理已解决、已重试成功或已忽略且超期的历史条目，<strong>待人工处理项绝不删除</strong>。
                    </li>
                    <li>
                      <strong>删除墓碑与空间回收（<code>_sync_row_meta</code>）</strong>：仅清理已删除行留下的超期逻辑墓碑（保留现存行元数据），SQLite 引擎还会顺带执行增量空间回收（<code>incremental_vacuum</code>）。
                    </li>
                  </ul>
                  <div className="tip-card-note">
                    完成后将通过顶部提示展示本次各表实际回收条数及当前 Outbox 待消费积压；正常运行时后台也会定期自动执行，无需频繁手动触发。
                  </div>
                </div>
              }
            >
              <button className="btn btn-sm" disabled={gcBusy} onClick={handleRunGC}>
                {gcBusy ? <Spinner size={13} /> : <Sparkles size={13} />}{' '}
                {gcBusy ? '正在清理边车...' : '立即执行有界 GC'}
              </button>
            </HoverTip>
            )}
          </div>
          <div className="card-body">
            <div className="runtime-strip">
              <div className="runtime-metric">
                <div className="runtime-metric-label">累计安全回收边车记录</div>
                <div className="runtime-metric-value" style={{ color: 'var(--success)' }}>
                  {gcTotalReclaimed}
                </div>
                <div style={{ fontSize: 11, color: 'var(--text-muted)', marginTop: 2 }}>
                  Outbox {gc?.outbox_deleted ?? 0} · 去重 {gc?.applied_deleted ?? 0} · 墓碑 {gc?.tombstones_deleted ?? 0}
                </div>
              </div>
              <div className="runtime-metric">
                <div className="runtime-metric-label">Outbox 待消费安全水位积压</div>
                <div
                  className="runtime-metric-value"
                  style={{ color: (gc?.outbox_backlog_rows ?? 0) > 5000 ? 'var(--warning)' : 'var(--text-primary)' }}
                >
                  {gc?.outbox_backlog_rows ?? 0}
                </div>
                <div style={{ fontSize: 11, color: 'var(--text-muted)', marginTop: 2 }}>
                  仅清理全部对端均已确认消费的旧事件
                </div>
              </div>
              <div className="runtime-metric">
                <div className="runtime-metric-label">已纳管业务表</div>
                <div className="runtime-metric-value">{runtime.active_synced_tables.length}</div>
                <div style={{ fontSize: 11, color: 'var(--text-muted)', marginTop: 2 }}>
                  无主键跳过 {runtime.skipped_no_pk_tables.length} · 自增告警 {runtime.auto_inc_warn_tables.length}
                </div>
              </div>
              <div className="runtime-metric">
                <div className="runtime-metric-label">反拨隧道推送帧 / 跳板回退</div>
                <div className="runtime-metric-value">
                  {runtime.ws_frames_sent} <span style={{ fontSize: 13, color: 'var(--text-muted)' }}>/ {runtime.bastion_fallback_total}</span>
                </div>
                <div style={{ fontSize: 11, color: 'var(--text-muted)', marginTop: 2 }}>
                  后台对账累计发现漂移：{runtime.reconcile_drift_total} 次
                </div>
              </div>
            </div>

            {(runtime.skipped_no_pk_tables.length > 0 || runtime.auto_inc_warn_tables.length > 0) && (
              <div className="banner banner-warning" style={{ marginTop: 12, marginBottom: 0, fontSize: 12.5 }}>
                <div>
                  {runtime.skipped_no_pk_tables.length > 0 && (
                    <div>
                      <strong>已自动跳过无主键表：</strong>
                      <span className="mono">{runtime.skipped_no_pk_tables.join(', ')}</span>（为避免无确定标识的误覆盖，整库同步仅纳管带主键的业务表）
                    </div>
                  )}
                  {runtime.auto_inc_warn_tables.length > 0 && (
                    <div style={{ marginTop: runtime.skipped_no_pk_tables.length > 0 ? 4 : 0 }}>
                      <strong>双写自增主键提示：</strong>
                      <span className="mono">{runtime.auto_inc_warn_tables.join(', ')}</span>（建议多端同时写入时改用雪花 ID / UUID 或按节点分步长防撞号）
                    </div>
                  )}
                </div>
              </div>
            )}
          </div>
        </div>
      )}

      {/* Asymmetric Network Reachability Matrix */}
      {matrix && (() => {
        const matrixNodes = matrix.nodes || []
        const nodeCount = matrixNodes.length
        const isLargeMatrix = nodeCount > 6
        const expanded = matrixOpen !== null ? matrixOpen : !isLargeMatrix
        const q = matrixSearch.trim().toLowerCase()
        const filteredRows = q
          ? matrixNodes.filter(
              (n) => n.name.toLowerCase().includes(q) || n.id.toLowerCase().includes(q),
            )
          : matrixNodes
        const safeMatrixPage = Math.min(
          matrixPage,
          Math.max(1, Math.ceil(filteredRows.length / matrixPageSize)),
        )
        const visibleRows = isLargeMatrix
          ? filteredRows.slice((safeMatrixPage - 1) * matrixPageSize, safeMatrixPage * matrixPageSize)
          : filteredRows

        return (
          <div className="card">
            <div className="card-header">
              <div className="card-title">
                <Shield size={17} color="var(--success)" />
                <span>
                  跨级网络连通性策略矩阵（{nodeCount} × {nodeCount}，传输层自动适配）
                </span>
              </div>
              <div className="card-toolbar">
                {expanded && isLargeMatrix && (
                  <div className="search-box" style={{ width: 196 }}>
                    <Search size={13} />
                    <input
                      placeholder="筛选发起节点..."
                      value={matrixSearch}
                      onChange={(e) => {
                        setMatrixSearch(e.target.value)
                        setMatrixPage(1)
                      }}
                    />
                  </div>
                )}
                <button
                  type="button"
                  className="btn btn-sm"
                  onClick={() => setMatrixOpen(!expanded)}
                >
                  {expanded ? (
                    <>
                      <ChevronUp size={13} /> 收起矩阵
                    </>
                  ) : (
                    <>
                      <ChevronDown size={13} /> 展开矩阵（{nodeCount}×{nodeCount}）
                    </>
                  )}
                </button>
              </div>
            </div>
            {expanded ? (
              <>
                <div style={{ padding: '7px 16px', fontSize: 12, color: 'var(--text-muted)', borderBottom: '1px solid var(--border)' }}>
                  {overview?.mode === 'graph' || graphState?.mode === 'graph'
                    ? '行 = 发起连接方，列 = 被连接目标方 — 基于图拓扑网络区域策略（ZonePolicy）与边级建连方向 / SSH 跳板机自动适配'
                    : '行 = 发起连接方，列 = 被连接目标方 — 通过“上级反拨隧道 / 上级定时拉推”自动绕开下级无法直连上级的网络限制'}
                </div>
                <div className="table-wrap matrix-table">
                  <table>
                    <thead>
                      <tr>
                        <th>发起方 \ 目标方</th>
                        {matrixNodes.map((n) => (
                          <th key={n.id} title={`${n.name} (${n.id})`}>
                            {n.name}
                          </th>
                        ))}
                      </tr>
                    </thead>
                    <tbody key={`matrix-p${safeMatrixPage}`} className="data-fade-in-flat">
                      {visibleRows.length === 0 ? (
                        <tr>
                          <td colSpan={nodeCount + 1} style={{ textAlign: 'center', color: 'var(--text-muted)', padding: 18 }}>
                            未找到匹配的发起节点
                          </td>
                        </tr>
                      ) : (
                        visibleRows.map((from) => (
                          <tr key={from.id}>
                            <td title={`${from.name} (${from.id})`}>
                              <strong>{from.name}</strong>
                            </td>
                            {matrixNodes.map((to) => {
                              const c = cellMap.get(`${from.id}|${to.id}`)
                              if (!c) return <td key={to.id}>-</td>
                              if (from.id === to.id) {
                                return (
                                  <td key={to.id} style={{ color: 'var(--text-muted)' }}>
                                    本机
                                  </td>
                                )
                              }
                              return (
                                <td key={to.id} title={c.reason}>
                                  {c.allowed ? (
                                    c.require_bastion ? (
                                      <span className="badge badge-cyan">SSH 跳板</span>
                                    ) : (
                                      <span className="badge badge-green">直连</span>
                                    )
                                  ) : (
                                    <span className="badge badge-red">禁连</span>
                                  )}
                                </td>
                              )
                            })}
                          </tr>
                        ))
                      )}
                    </tbody>
                  </table>
                </div>
                {isLargeMatrix && (
                  <Pagination
                    page={safeMatrixPage}
                    pageSize={matrixPageSize}
                    total={filteredRows.length}
                    pageSizeOptions={[10, 15, 30, 50]}
                    unitLabel="行"
                    onPageChange={setMatrixPage}
                    onPageSizeChange={(sz) => {
                      setMatrixPageSize(sz)
                      setMatrixPage(1)
                    }}
                  />
                )}
              </>
            ) : (
              <div style={{ padding: '10px 16px', fontSize: 12, color: 'var(--text-muted)' }}>
                当前集群共 {nodeCount} 台节点（{nodeCount * nodeCount} 组连通策略），默认折叠以保持监控大屏清爽，点击右上角「展开矩阵」可按需检索。
              </div>
            )}
          </div>
        )
      })()}

      <ConfirmDialog
        open={!!confirmState}
        options={confirmState?.options || null}
        busy={busy || upgradingToGraph || rebuildingGapId !== null || resolvingGapId !== null}
        onCancel={() => {
          if (!busy && !upgradingToGraph && rebuildingGapId === null && resolvingGapId === null) {
            setConfirmState(null)
          }
        }}
        onConfirm={async () => {
          if (!confirmState) return
          await confirmState.action()
          setConfirmState(null)
        }}
      />
    </div>
  )
})
