import React, { useEffect, useMemo, useRef, useState } from 'react'
import {
  DatabaseZap,
  Edit3,
  Network,
  Plus,
  Power,
  Radar,
  RefreshCw,
  Rocket,
  Save,
  Search,
  Server,
  Trash2,
} from 'lucide-react'
import {
  api,
  ClusterOverview,
  ClusterRuntimeInfo,
  ConfigPublishResult,
  getOnboardingDocsUrl,
  GraphStateResponse,
  TopologyNode,
  NodeProbeResult,
} from '../api/client'
import { Navigate } from '../utils/navigation'
import { ConfigPublishBanner, formatPublishToast } from '../components/ConfigPublishBanner'
import { FieldHelp } from '../components/FieldHelp'
import { NODE_FIELD_HELP } from '../components/NodeFieldHelp'
import { LoadingBanner, Spinner, TableSkeleton } from '../components/Loading'
import { ConfirmDialog, ConfirmOptions, Drawer } from '../components/Modal'
import { Pagination } from '../components/Pagination'
import { ThemeSelect } from '../components/ThemeSelect'

const BootstrapDialog = React.lazy(() =>
  import('../components/BootstrapDialog').then((m) => ({ default: m.BootstrapDialog })),
)
import {
  captureLabel,
  driverLabel,
  formatProbeError,
  GRAPH_NODE_ROLE_LABELS,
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
  onRefresh: () => void
  onNavigate?: Navigate
  notify: (msg: string, type?: ToastType) => void
}

interface NodeDraft {
  id: string
  name: string
  role: string
  parent_id: string
  endpoint: string
  transport_mode: TopologyNode['transport_mode']
  allow_direct_failover: boolean
  driver: string
  schema: string
  meta_db: string
  capture_mode: 'trigger_outbox' | 'mysql_binlog' | 'watermark_poll'
  bastion_host: string
  bastion_port: string
  bastion_username: string
  bastion_private_key_pem: string
  bastion_host_key_fingerprint: string
  bastion_password: string
  biz_codes: string
}

const parseBizCodes = (raw: string): string[] => {
  const seen = new Set<string>()
  const out: string[] = []
  for (const part of raw.split(/[,，\n\s]+/)) {
    const c = part.trim()
    if (!c || seen.has(c)) continue
    seen.add(c)
    out.push(c)
  }
  return out
}

const DEFAULT_DRAFT: NodeDraft = {
  id: '',
  name: '',
  role: 'station',
  parent_id: '',
  endpoint: '',
  transport_mode: 'direct_push_pull',
  allow_direct_failover: true,
  driver: 'mysql',
  schema: '',
  meta_db: '',
  capture_mode: 'trigger_outbox',
  bastion_host: '',
  bastion_port: '22',
  bastion_username: 'root',
  bastion_private_key_pem: '',
  bastion_host_key_fingerprint: '',
  bastion_password: '',
  biz_codes: '',
}

function areNodesPagePropsEqual(prev: Props, next: Props): boolean {
  if (
    prev.onRefresh !== next.onRefresh ||
    prev.onNavigate !== next.onNavigate ||
    prev.notify !== next.notify ||
    prev.canWrite !== next.canWrite ||
    prev.overview?.mode !== next.overview?.mode ||
    prev.overview?.config_version !== next.overview?.config_version ||
    prev.runtime?.node_id !== next.runtime?.node_id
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
      a.status !== b.status ||
      a.probe_error !== b.probe_error
    ) {
      return false
    }
  }
  return true
}

export const NodesPage: React.FC<Props> = React.memo(({ overview, runtime, canWrite = true, onRefresh, onNavigate, notify }) => {
  const [nodes, setNodes] = useState<TopologyNode[]>([])
  const [graphState, setGraphState] = useState<GraphStateResponse | null>(null)
  const isGraphMode = overview?.mode === 'graph' || graphState?.mode === 'graph'
  const [loading, setLoading] = useState(true)
  const [dataSeq, setDataSeq] = useState(0)
  const [search, setSearch] = useState('')
  const [statusFilter, setStatusFilter] = useState<'ALL' | 'online' | 'unreachable' | 'policy_restricted' | 'paused'>('ALL')
  const [page, setPage] = useState(1)
  const [pageSize, setPageSize] = useState(20)
  const [addOpen, setAddOpen] = useState(false)
  const [draft, setDraft] = useState<NodeDraft>(DEFAULT_DRAFT)
  const [editing, setEditing] = useState<TopologyNode | null>(null)
  const [editBizCodesText, setEditBizCodesText] = useState('')
  const [editBastionPortText, setEditBastionPortText] = useState('22')
  const [bootstrapTarget, setBootstrapTarget] = useState<TopologyNode | null>(null)
  const [onboarding, setOnboarding] = useState<{ node: TopologyNode; probe?: NodeProbeResult; initialized?: boolean } | null>(null)
  const [confirmState, setConfirmState] = useState<{
    options: ConfirmOptions
    action: () => Promise<void>
  } | null>(null)
  const [busy, setBusy] = useState(false)
  const [probingId, setProbingId] = useState<string | null>(null)
  const [publishReport, setPublishReport] = useState<ConfigPublishResult | null>(null)
  const [retryingPublish, setRetryingPublish] = useState(false)

  const notifyPublishOutcome = (baseMsg: string, pub?: ConfigPublishResult) => {
    if (pub) setPublishReport(pub)
    const outcome = formatPublishToast(baseMsg, pub)
    notify(outcome.msg, outcome.type)
  }

  const loadSeqRef = useRef(0)
  useEffect(() => {
    return () => {
      loadSeqRef.current += 1
    }
  }, [])

  const load = async () => {
    const seq = ++loadSeqRef.current
    setLoading(true)
    try {
      const [res, pubRes, gs] = await Promise.all([
        api.listNodes(),
        api.configPublishStatus().catch(() => ({ publish: null })),
        overview?.mode === 'tree' ? Promise.resolve(null) : api.graphState().catch(() => null),
      ])
      if (seq !== loadSeqRef.current) return
      const list = res.nodes || []
      setNodes(list)
      if (gs) setGraphState(gs)
      setDataSeq((n) => n + 1)
      if (pubRes.publish) setPublishReport(pubRes.publish)
      setDraft((prev) => {
        if (prev.parent_id && list.some((n) => n.id === prev.parent_id)) return prev
        return { ...prev, parent_id: list[0]?.id || '' }
      })
    } catch (err: unknown) {
      if (seq === loadSeqRef.current) {
        notify(`加载节点清单失败：${(err as Error).message}`, 'error')
      }
    } finally {
      if (seq === loadSeqRef.current) setLoading(false)
    }
  }

  useEffect(() => {
    void load()
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [overview?.config_version])

  // Merge live probed status from the auto-refreshing overview so node states stay synced in real time.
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
        probe_error: live.probe_error ?? n.probe_error,
      }
    })
  }, [nodes, overview])

  const filteredNodes = useMemo(() => {
    const q = search.trim().toLowerCase()
    return enrichedNodes.filter((n) => {
      if (statusFilter !== 'ALL' && resolveNodeStatus(n) !== statusFilter) return false
      if (!q) return true
      return (
        n.name.toLowerCase().includes(q) ||
        n.id.toLowerCase().includes(q) ||
        (n.endpoint || '').toLowerCase().includes(q) ||
        (n.db?.driver || '').toLowerCase().includes(q) ||
        (n.biz_codes || []).some((c) => c.toLowerCase().includes(q))
      )
    })
  }, [enrichedNodes, search, statusFilter])

  const safePage = Math.min(page, Math.max(1, Math.ceil(filteredNodes.length / pageSize)))
  const pagedNodes = useMemo(
    () => filteredNodes.slice((safePage - 1) * pageSize, safePage * pageSize),
    [filteredNodes, safePage, pageSize],
  )
  const parentNodeOptions = useMemo(
    () =>
      nodes.map((n) => (
        <option key={n.id} value={n.id}>
          {levelLabel(n.level)} · {n.name}
        </option>
      )),
    [nodes],
  )

  const openAddDrawer = () => {
    setDraft({
      ...DEFAULT_DRAFT,
      parent_id: nodes[0]?.id || '',
    })
    setAddOpen(true)
  }

  const handleRoleChange = (role: string) => {
    setDraft((prev) => {
      const nextTransport: TopologyNode['transport_mode'] =
        role === 'branch' ? 'reverse_ws_tunnel' : 'direct_push_pull'
      const nextFailover = role !== 'branch'
      return {
        ...prev,
        role,
        transport_mode: nextTransport,
        allow_direct_failover: nextFailover,
      }
    })
  }

  const isValidHttpEndpoint = (raw: string): boolean => {
    if (!raw || /\s/.test(raw)) return false
    try {
      const u = new URL(raw)
      return (u.protocol === 'http:' || u.protocol === 'https:') && Boolean(u.hostname)
    } catch {
      return false
    }
  }

  const handleAdd = async (e: React.FormEvent) => {
    e.preventDefault()
    if (busy) return
    const cleanId = draft.id.trim()
    const cleanEndpoint = draft.endpoint.trim()
    if (!cleanId || !draft.name.trim() || !cleanEndpoint) {
      notify('请完整填写节点标识、显示名称与访问地址', 'warning')
      return
    }
    if (/[/\\|\s]/.test(cleanId)) {
      notify('节点标识不能包含斜杠（/、\\）、竖线（|）或空格', 'warning')
      return
    }
    if (!isValidHttpEndpoint(cleanEndpoint)) {
      notify('访问地址必须是合法的 http:// 或 https:// 地址（含主机名且不含空格）', 'warning')
      return
    }
    const useBastion = draft.transport_mode === 'ssh_bastion'
    if (useBastion && !draft.bastion_host.trim()) {
      notify('启用 SSH 跳板机隧道时必须填写跳板机地址', 'warning')
      return
    }
    const parsedBastionPort = draft.bastion_port.trim() === '' ? 22 : Number(draft.bastion_port.trim())
    if (useBastion && (!Number.isInteger(parsedBastionPort) || parsedBastionPort < 1 || parsedBastionPort > 65535)) {
      notify('SSH 跳板机端口必须为 1 ~ 65535 之间的整数', 'warning')
      return
    }
    setBusy(true)
    try {
      const created = await api.addNode({
        id: draft.id.trim(),
        name: draft.name.trim(),
        role: draft.role.trim() || 'station',
        parent_id: draft.parent_id,
        endpoint: draft.endpoint.trim(),
        transport_mode: draft.transport_mode,
        allow_direct_failover: draft.allow_direct_failover,
        biz_codes: parseBizCodes(draft.biz_codes),
        bastion: useBastion
          ? {
              enabled: true,
              host: draft.bastion_host.trim(),
              port: parsedBastionPort,
              username: draft.bastion_username.trim() || 'root',
              private_key_pem: draft.bastion_private_key_pem.trim() || undefined,
              host_key_fingerprint: draft.bastion_host_key_fingerprint.trim() || undefined,
              password: draft.bastion_password || undefined,
            }
          : { enabled: false, host: '', port: 22, username: '' },
        db: {
          driver: draft.driver,
          schema: draft.driver === 'postgres' ? draft.schema.trim() || undefined : undefined,
          meta_db: draft.meta_db.trim() || undefined,
          capture_mode: draft.capture_mode,
        },
      })
      setOnboarding({ node: created })
      notifyPublishOutcome(`节点「${created.name || created.id}」已登记`, created.publish)
      setAddOpen(false)
      await load()
      onRefresh()
    } catch (err: unknown) {
      notify(`添加失败：${(err as Error).message}`, 'error')
    } finally {
      setBusy(false)
    }
  }

  const handleSaveEdit = async () => {
    if (!editing || busy) return
    const cleanName = (editing.name || '').trim()
    if (!cleanName) {
      notify('节点显示名称不能为空', 'warning')
      return
    }
    const cleanEndpoint = (editing.endpoint || '').trim()
    if (!isValidHttpEndpoint(cleanEndpoint)) {
      notify('访问地址必须是非空且合法的 http:// 或 https:// 地址（含主机名且不含空格）', 'warning')
      return
    }
    if (editing.transport_mode === 'ssh_bastion' && !(editing.bastion?.host || '').trim()) {
      notify('启用 SSH 跳板机隧道时必须填写跳板机地址', 'warning')
      return
    }
    const parsedEditPort = editBastionPortText.trim() === '' ? 22 : Number(editBastionPortText.trim())
    if (
      editing.transport_mode === 'ssh_bastion' &&
      (!Number.isInteger(parsedEditPort) || parsedEditPort < 1 || parsedEditPort > 65535)
    ) {
      notify('SSH 跳板机端口必须为 1 ~ 65535 之间的整数', 'warning')
      return
    }
    setBusy(true)
    try {
      const cleanBastion =
        editing.transport_mode === 'ssh_bastion'
          ? {
              enabled: true,
              host: (editing.bastion?.host || '').trim(),
              port: parsedEditPort,
              username: (editing.bastion?.username || '').trim() || 'root',
              password: editing.bastion?.password || undefined,
              private_key_pem: editing.bastion?.private_key_pem?.trim() || undefined,
              host_key_fingerprint: editing.bastion?.host_key_fingerprint?.trim() || undefined,
            }
          : { enabled: false, host: '', port: 22, username: '' }
      const payload: TopologyNode = {
        ...editing,
        name: cleanName,
        endpoint: cleanEndpoint,
        biz_codes: parseBizCodes(editBizCodesText),
        bastion: cleanBastion,
      }
      const res = await api.updateNode(editing.id, payload)
      notifyPublishOutcome(`节点「${cleanName}」配置已保存`, res.publish)
      setEditing(null)
      await load()
      onRefresh()
    } catch (err: unknown) {
      notify(`更新失败：${(err as Error).message}`, 'error')
    } finally {
      setBusy(false)
    }
  }

  const handleSyncConfigAll = async () => {
    setBusy(true)
    setRetryingPublish(true)
    try {
      const res = await api.syncConfig()
      if (res.publish) {
        notifyPublishOutcome(`最新集群配置 v${res.config_version} 下发完成`, res.publish)
      } else {
        const errKeys = Object.keys(res.errors || {})
        if (errKeys.length === 0) {
          notify(`最新集群配置 v${res.config_version} 已全部同步至所有下级节点！`, 'success')
        } else {
          notify(
            `配置 v${res.config_version} 已下发，以下节点暂未响应（待其启动后可再次推送）：${errKeys.join('、')}`,
            'warning',
          )
        }
      }
      onRefresh()
    } catch (err: unknown) {
      notify(`下发配置失败：${(err as Error).message}`, 'error')
    } finally {
      setBusy(false)
      setRetryingPublish(false)
    }
  }

  const requestDelete = (n: TopologyNode) => {
    setConfirmState({
      options: {
        title: `移除节点「${n.name}」`,
        message: (
          <>
            确定要从同步拓扑中移除叶子节点 <strong>{n.name}</strong>（<code>{n.id}</code>）吗？
            <div style={{ marginTop: 8, fontSize: 12.5, color: 'var(--text-muted)' }}>
              移除后该服务器将不再参与集群同步，不会删除该服务器本地已有的业务表数据。
            </div>
          </>
        ),
        confirmText: '确认移除',
        tone: 'danger',
      },
      action: async () => {
        setBusy(true)
        try {
          const res = await api.deleteNode(n.id)
          setOnboarding((prev) => (prev?.node.id === n.id ? null : prev))
          notifyPublishOutcome(`节点「${n.name}」已从拓扑中移除`, res.publish)
          await load()
          onRefresh()
        } catch (err: unknown) {
          notify(`移除失败：${(err as Error).message}`, 'error')
        } finally {
          setBusy(false)
        }
      },
    })
  }

  const handleProbe = async (n: TopologyNode) => {
    if (probingId) return
    setProbingId(n.id)
    try {
      const res = await api.probeNode(n.id)
      setOnboarding((prev) => prev?.node.id === n.id ? { ...prev, probe: res } : prev)
      if (res.reachable) {
        notify(
          res.config_synced
            ? `节点「${n.name}」连接正常，最新配置 v${res.config_version} 已下发并触发同步！`
            : `节点「${n.name}」连接正常，配置送达待确认。`,
          res.config_synced ? 'success' : 'warning',
        )
      } else if (res.status === 'paused') {
        notify(`节点「${n.name}」当前处于手动暂停状态，如需同步请点击「恢复」。`, 'warning')
      } else if (res.status === 'policy_restricted') {
        notify(`节点「${n.name}」受网络策略限制，当前控制台无法探测。`, 'warning')
      } else {
        notify(`节点「${n.name}」仍不可达：${formatProbeError(res.probe_error)}`, 'warning')
      }
      await load()
      onRefresh()
    } catch (err: unknown) {
      notify(`连接探测失败：${(err as Error).message}`, 'error')
    } finally {
      setProbingId(null)
    }
  }

  const requestToggle = (n: TopologyNode) => {
    const configuredOnline = isNodeConfiguredOnline(n)
    setConfirmState({
      options: {
        title: configuredOnline ? `暂停节点「${n.name}」` : `恢复节点「${n.name}」上线`,
        message: configuredOnline
          ? `确定要手动暂停节点「${n.name}」的同步吗？暂停后该节点将停止参与同步并触发容灾旁路（如适用）。`
          : `确定要解除节点「${n.name}」的手动暂停状态吗？若网络连通将自动下发最新配置并补齐增量变更。`,
        confirmText: configuredOnline ? '确认暂停' : '确认恢复',
        tone: configuredOnline ? 'warning' : 'primary',
      },
      action: async () => {
        setBusy(true)
        try {
          const res = await api.toggleNode(n.id, !configuredOnline)
          if (configuredOnline) {
            notify(`节点「${n.name}」已切换为手动暂停`, 'warning')
          } else if (res.reachable) {
            notify(`节点「${n.name}」已恢复在线运行并触发增量补齐`, 'success')
          } else if (res.status === 'policy_restricted') {
            notify(`节点「${n.name}」已解除暂停，当前控制台受网络策略限制，无法确认连接。`, 'warning')
          } else {
            notify(
              `节点「${n.name}」已解除手动暂停，但当前网络不可达：${formatProbeError(res.probe_error)}`,
              'warning',
            )
          }
          await load()
          onRefresh()
        } catch (err: unknown) {
          notify(`操作失败：${(err as Error).message}`, 'error')
        } finally {
          setBusy(false)
        }
      },
    })
  }

  const onboardingNode = enrichedNodes.find((n) => n.id === onboarding?.node.id) || onboarding?.node

  return (
    <div>
      {isGraphMode && (
        <div className="page-mode-bar">
          <div className="page-mode-bar-main">
            <span className="badge badge-cyan">GraphSync</span>
            <span className="page-mode-bar-text" title="新增/编辑/移除节点及自由拖拽连线请在「拓扑与监控大屏」的画布编排模式中原子发布；本页提供全部节点的集中巡检、连通性探测与暂停/恢复控制。">
              节点增删与拖拽连线请在拓扑画布编排并原子发布；本页提供全网节点巡检、探测与启停控制
            </span>
          </div>
          {onNavigate && (
            <button type="button" className="btn btn-sm btn-primary page-mode-bar-cta" onClick={() => onNavigate('overview')}>
              <Network size={13} /> 前往拓扑画布编排
            </button>
          )}
        </div>
      )}

      {!isGraphMode && onboarding && onboardingNode && (
        <section className="card operation-onboarding" aria-label="节点接入进度">
          <div className="card-header">
            <strong>接入进度 · {onboardingNode.name}</strong>
            <button className="btn btn-sm" onClick={() => setOnboarding(null)}>收起</button>
          </div>
          <ol>
            <li><strong>登记节点</strong><span>已登记 {onboardingNode.id}</span></li>
            <li>
              <strong>连接与配置</strong>
              <span>{onboarding.probe
                ? onboarding.probe.config_synced && onboarding.probe.reachable
                  ? '已确认收到配置 v' + onboarding.probe.config_version
                  : onboarding.probe.reachable ? '连接正常，配置送达待确认' : formatProbeError(onboarding.probe.probe_error)
                : '待检查连接与配置送达'}</span>
              {onboarding.probe?.reachable && !onboarding.probe.config_synced && onboarding.probe.probe_error && (
                <p className="operation-error">{formatProbeError(onboarding.probe.probe_error)}</p>
              )}
              <button className="btn btn-sm" disabled={!!probingId || busy} onClick={() => handleProbe(onboardingNode)}>
                {probingId === onboardingNode.id ? '检查中…' : '检查连接与配置'}
              </button>
            </li>
            <li>
              <strong>初始化存量</strong><span>{onboarding.initialized ? '已完成所选表初始化' : '新空库或重装库可从源节点补齐存量'}</span>
              <button className="btn btn-sm" disabled={!onboarding.probe?.config_synced || resolveNodeStatus(onboardingNode) !== 'online' || busy}
                onClick={() => setBootstrapTarget(onboardingNode)}>预检并初始化</button>
            </li>
          </ol>
        </section>
      )}

      {/* Existing Nodes Table */}
      <ConfigPublishBanner
        publishReport={publishReport}
        retrying={retryingPublish}
        canWrite={canWrite}
        onRetry={handleSyncConfigAll}
        onDismiss={() => setPublishReport(null)}
      />

      <div className="card">
        <div className="card-header">
          <div className="card-title">
            <Server size={17} color="var(--primary-bright)" />
            <span>已接入节点清单 ({filteredNodes.length} / {nodes.length} 台)</span>
          </div>
          <div className="card-toolbar">
            <div className="search-box">
              <Search size={14} />
              <input
                placeholder="搜索名称 / ID / 地址..."
                value={search}
                onChange={(e) => {
                  setSearch(e.target.value)
                  setPage(1)
                }}
              />
            </div>
            <ThemeSelect
              className="select"
              style={{ width: 132 }}
              value={statusFilter}
              onChange={(e) => {
                setStatusFilter(e.target.value as 'ALL' | 'online' | 'unreachable' | 'policy_restricted' | 'paused')
                setPage(1)
              }}
            >
              <option value="ALL">全部状态</option>
              <option value="online">运行正常</option>
              <option value="unreachable">不可达</option>
              <option value="policy_restricted">策略受限</option>
              <option value="paused">已暂停</option>
            </ThemeSelect>
            <a className="btn btn-sm" href={getOnboardingDocsUrl()} target="_blank" rel="noreferrer">
              <Rocket size={13} /> 上线步骤与 SQL
            </a>
            {canWrite && (
              <button className="btn btn-sm" disabled={busy} onClick={handleSyncConfigAll}>
                <RefreshCw size={13} className={busy ? 'spin' : ''} /> 推送配置至全网
              </button>
            )}
            {!isGraphMode && canWrite && (
              <button className="btn btn-primary btn-sm" onClick={openAddDrawer}>
                <Plus size={14} /> 新增下级节点
              </button>
            )}
          </div>
        </div>
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>{isGraphMode ? '节点与业务角色' : '层级与名称'}</th>
                <th>节点访问地址</th>
                <th>{isGraphMode ? '隔离区与子图分组' : '与上级通信方式'}</th>
                <th>数据库与捕获方式</th>
                <th>{isGraphMode ? '仲裁权重' : '容灾旁路'}</th>
                <th>运行状态</th>
                <th className="col-actions">操作</th>
              </tr>
            </thead>
            <tbody
              key={loading && nodes.length === 0 ? 'skeleton' : `nodes-${dataSeq}-p${safePage}`}
              className={loading && nodes.length > 0 ? 'data-loading-dim' : loading ? undefined : 'data-fade-in-flat'}
            >
              {loading && nodes.length === 0 ? (
                <TableSkeleton rows={4} cols={7} />
              ) : filteredNodes.length === 0 ? (
                <tr>
                  <td colSpan={7}>
                    <div className="empty-state">
                      <div>未找到匹配的节点</div>
                    </div>
                  </td>
                </tr>
              ) : (
                pagedNodes.map((n) => {
                  const gNode = isGraphMode ? graphState?.live?.graph?.nodes?.[n.id] : undefined
                  const gGroup = gNode?.group_id ? graphState?.live?.graph?.groups?.[gNode.group_id] : undefined
                  const isControlPlane = isGraphMode && graphState?.live?.graph?.control_plane_node_id === n.id
                  return (
                  <tr key={n.id}>
                    <td>
                      <div style={{ paddingLeft: isGraphMode ? 0 : n.level * 18, display: 'flex', alignItems: 'center', gap: 8 }}>
                        {!isGraphMode && n.level > 0 && <span style={{ color: 'var(--text-muted)' }}>└</span>}
                        {isGraphMode ? (
                          <span className={`badge ${isControlPlane ? 'badge-blue' : 'badge-purple'}`}>
                            {GRAPH_NODE_ROLE_LABELS[gNode?.role || n.role] || gNode?.role || n.role || '节点'}
                          </span>
                        ) : (
                          <span className={`badge ${levelBadgeClass(n.level)}`}>{levelLabel(n.level)}</span>
                        )}
                        <div style={{ minWidth: 0 }}>
                          <div style={{ fontWeight: 600, display: 'flex', alignItems: 'center', gap: 6 }}>
                            <span className="cell-ellipsis" style={{ maxWidth: 185 }} title={n.name}>
                              {n.name}
                            </span>
                            {isControlPlane && (
                              <span className="badge badge-cyan" style={{ fontSize: 10 }}>
                                控制面
                              </span>
                            )}
                          </div>
                          <div style={{ display: 'flex', alignItems: 'center', gap: 5, flexWrap: 'wrap', marginTop: 1 }}>
                            <span className="mono" style={{ fontSize: 11, color: 'var(--text-muted)' }}>
                              {n.id}
                            </span>
                            {n.biz_codes && n.biz_codes.length > 0 && (
                              <span
                                className="badge badge-cyan"
                                style={{ fontSize: 10.5, padding: '1px 6px' }}
                                title={`已绑定业务归属编码（BizCodes）：${n.biz_codes.join(', ')}`}
                              >
                                编码: {n.biz_codes.slice(0, 3).join(', ')}
                                {n.biz_codes.length > 3 ? ` +${n.biz_codes.length - 3}` : ''}
                              </span>
                            )}
                          </div>
                        </div>
                      </div>
                    </td>
                    <td className="mono cell-nowrap" style={{ fontSize: 12, color: 'var(--text-primary)' }}>
                      <span className="cell-ellipsis" style={{ maxWidth: 192 }} title={n.endpoint || '-'}>
                        {n.endpoint || '-'}
                      </span>
                    </td>
                    <td>
                      {isGraphMode ? (
                        <div style={{ display: 'flex', flexDirection: 'column', gap: 3, alignItems: 'flex-start' }}>
                          <span className="badge badge-slate">Zone: {gNode?.network_zone || 'default'}</span>
                          {gGroup && (
                            <span
                              className="badge badge-purple badge-ellipsis"
                              style={{ fontSize: 10.5, maxWidth: 168 }}
                              title={gGroup.name}
                            >
                              <span>{gGroup.name}</span>
                            </span>
                          )}
                        </div>
                      ) : (
                        <>
                          <span className="badge badge-purple">{transportLabel(n.transport_mode, true)}</span>
                          {n.bastion?.enabled && (
                            <div className="mono" style={{ fontSize: 11, color: 'var(--cyan)', marginTop: 2 }}>
                              跳板机：{n.bastion.username}@{n.bastion.host}:{n.bastion.port}
                            </div>
                          )}
                        </>
                      )}
                    </td>
                    <td className="cell-nowrap" style={{ fontSize: 12.5 }}>
                      <div>
                        {driverLabel(n.db?.driver)}
                        {n.db?.schema && (
                          <span className="badge badge-slate" style={{ marginLeft: 5, fontSize: 10.5 }}>
                            schema: {n.db.schema}
                          </span>
                        )}
                      </div>
                      <div style={{ fontSize: 11.5, color: 'var(--text-muted)' }}>
                        {captureLabel(n.db?.capture_mode)}
                        {n.db?.meta_db && ` · 独立边车库: ${n.db.meta_db}`}
                      </div>
                    </td>
                    <td className="cell-nowrap">
                      {isGraphMode ? (
                        <span className="badge badge-blue mono">P{gNode?.priority ?? 50}</span>
                      ) : n.allow_direct_failover ? (
                        <span className="badge badge-green">已开启</span>
                      ) : (
                        <span className="badge badge-slate">未开启</span>
                      )}
                    </td>
                    <td className="cell-nowrap">
                      {(() => {
                        const st = resolveNodeStatus(n)
                        return (
                          <div>
                            <span
                              className={`badge ${nodeStatusBadgeClass(st)}`}
                              title={st === 'unreachable' || st === 'policy_restricted' ? n.probe_error || nodeStatusLabel(st) : undefined}
                            >
                              {nodeStatusLabel(st, st === 'policy_restricted')}
                            </span>
                            {st === 'unreachable' && (
                              <div
                                style={{ fontSize: 11, color: '#fda4af', marginTop: 3, maxWidth: 210, whiteSpace: 'normal' }}
                                title={n.probe_error || ''}
                              >
                                {formatProbeError(n.probe_error)}
                              </div>
                            )}
                            {st === 'policy_restricted' && (
                              <div
                                style={{ fontSize: 11, color: '#c4b5fd', marginTop: 3, maxWidth: 220, whiteSpace: 'normal' }}
                                title={n.probe_error || ''}
                              >
                                受跨级网络策略限制未探测（不代表故障）
                              </div>
                            )}
                          </div>
                        )
                      })()}
                    </td>
                    <td className="col-actions">
                      {(() => {
                        const st = resolveNodeStatus(n)
                        const configuredOnline = isNodeConfiguredOnline(n)
                        const isProbing = probingId === n.id
                        if (!canWrite) {
                          return <span style={{ fontSize: 12, color: 'var(--text-muted)' }}>只读</span>
                        }
                        if (isGraphMode) {
                          return (
                            <div className="row-actions">
                              <button
                                className="btn btn-sm"
                                disabled={busy || !!probingId}
                                onClick={() => handleProbe(n)}
                              >
                                <Radar size={12} className={isProbing ? 'spin' : ''} /> {isProbing ? '探测中...' : '探测'}
                              </button>
                              {!isControlPlane && (
                                <button
                                  className={`btn btn-sm ${configuredOnline ? 'btn-warning' : 'btn-success'}`}
                                  disabled={busy || isProbing}
                                  onClick={() => requestToggle(n)}
                                >
                                  <Power size={12} /> {configuredOnline ? '暂停' : '恢复'}
                                </button>
                              )}
                            </div>
                          )
                        }
                        return (
                          <div className="row-actions">
                            <button
                              className="btn btn-sm"
                              onClick={() => {
                                setEditBizCodesText((n.biz_codes || []).join(', '))
                                setEditBastionPortText(String(n.bastion?.port ?? 22))
                                setEditing({
                                  ...n,
                                  db: { ...n.db },
                                  bastion: {
                                    ...n.bastion,
                                    enabled: n.bastion?.enabled ?? false,
                                    host: n.bastion?.host ?? '',
                                    port: n.bastion?.port ?? 22,
                                    username: n.bastion?.username ?? 'root',
                                    password: '',
                                    private_key_pem: '',
                                    private_key_path: undefined,
                                    known_hosts_path: undefined,
                                  },
                                })
                              }}
                            >
                              <Edit3 size={12} /> 编辑
                            </button>
                            {n.level > 0 && (
                              <>
                                <button
                                  className="btn btn-sm"
                                  title={st === 'online' ? '预检所选源库的同步表及目标库结构' : '节点在线后可初始化'}
                                  disabled={busy || st !== 'online'}
                                  onClick={() => setBootstrapTarget(n)}
                                >
                                  <DatabaseZap size={12} /> 整库初始化
                                </button>
                                {configuredOnline && (
                                  <button
                                    className="btn btn-sm"
                                    disabled={busy || !!probingId}
                                    onClick={() => {
                                      setOnboarding((prev) => prev?.node.id === n.id ? prev : { node: n })
                                      window.scrollTo({ top: 0, behavior: 'smooth' })
                                    }}
                                  >
                                    接入检查
                                  </button>
                                )}
                                <button
                                  className={`btn btn-sm ${configuredOnline ? 'btn-warning' : 'btn-success'}`}
                                  disabled={busy || isProbing}
                                  onClick={() => requestToggle(n)}
                                >
                                  <Power size={12} /> {configuredOnline ? '暂停' : '恢复'}
                                </button>
                                <button
                                  className="btn btn-sm btn-danger"
                                  disabled={busy || isProbing}
                                  onClick={() => requestDelete(n)}
                                >
                                  <Trash2 size={12} /> 移除
                                </button>
                              </>
                            )}
                          </div>
                        )
                      })()}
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
          total={filteredNodes.length}
          pageSizeOptions={[10, 20, 50, 100]}
          unitLabel="台节点"
          onPageChange={setPage}
          onPageSizeChange={(sz) => {
            setPageSize(sz)
            setPage(1)
          }}
        />
      </div>

      {/* Add Node Drawer */}
      <Drawer
        open={addOpen}
        onClose={() => {
          if (!busy) setAddOpen(false)
        }}
        closeDisabled={busy}
        title="新增下级节点"
        subtitle="支持一级、二级及任意多级子节点动态挂载，保存后自动热同步至全网"
        width={680}
        footer={
          <>
            <button className="btn" onClick={() => setAddOpen(false)} disabled={busy}>
              取消
            </button>
            <button className="btn btn-primary" form="add-node-form" type="submit" disabled={busy}>
              {busy ? <Spinner size={14} color="#fff" /> : <Plus size={14} />} {busy ? '挂载中...' : '挂载节点并同步配置'}
            </button>
          </>
        }
      >
        <form id="add-node-form" onSubmit={handleAdd}>
          <div className="form-grid">
            <div className="field">
              <div className="field-label-row">
                <span>节点唯一标识（英文/数字）*</span>
                <FieldHelp doc={NODE_FIELD_HELP.nodeId} />
              </div>
              <input
                className="input"
                placeholder="例如：branch-north 或 station-n1"
                value={draft.id}
                onChange={(e) => setDraft({ ...draft, id: e.target.value })}
                required
              />
            </div>
            <div className="field">
              <div className="field-label-row">
                <span>节点显示名称 *</span>
                <FieldHelp doc={NODE_FIELD_HELP.nodeName} />
              </div>
              <input
                className="input"
                placeholder="例如：华北区域节点 (10.10.2.21)"
                value={draft.name}
                onChange={(e) => setDraft({ ...draft, name: e.target.value })}
                required
              />
            </div>
            <div className="field">
              <div className="field-label-row">
                <span>节点层级角色</span>
                <FieldHelp doc={NODE_FIELD_HELP.nodeRole} />
              </div>
              <ThemeSelect
                className="select"
                value={draft.role}
                onChange={(e) => handleRoleChange(e.target.value)}
              >
                <option value="branch">一级节点（中间汇聚层，推荐上级反拨隧道）</option>
                <option value="station">二级节点（边缘/终端层，推荐上下级双向直连）</option>
                <option value="sub_station">三级及以下节点（多级扩展子树）</option>
              </ThemeSelect>
            </div>
            <div className="field">
              <div className="field-label-row">
                <span>归属上级节点</span>
                <FieldHelp doc={NODE_FIELD_HELP.parentId} />
              </div>
              <ThemeSelect
                className="select"
                value={draft.parent_id}
                onChange={(e) => setDraft({ ...draft, parent_id: e.target.value })}
              >
                {parentNodeOptions}
              </ThemeSelect>
            </div>
            <div className="field" style={{ gridColumn: '1 / -1' }}>
              <div className="field-label-row">
                <span>节点访问地址（数据面端口，默认 27310）*</span>
                <FieldHelp doc={NODE_FIELD_HELP.endpoint} buttonLabel="端口说明" />
              </div>
              <input
                className="input"
                placeholder="http://10.10.2.21:27310"
                value={draft.endpoint}
                onChange={(e) => setDraft({ ...draft, endpoint: e.target.value })}
                required
              />
            </div>
            <div className="field" style={{ gridColumn: '1 / -1' }}>
              <div className="field-label-row">
                <span>与上级的通信方式</span>
                <FieldHelp doc={NODE_FIELD_HELP.transportMode} buttonLabel="4种通道详解" />
              </div>
              <ThemeSelect
                className="select"
                value={draft.transport_mode}
                onChange={(e) =>
                  setDraft({ ...draft, transport_mode: e.target.value as TopologyNode['transport_mode'] })
                }
              >
                <option value="reverse_ws_tunnel">上级反拨隧道（推荐·免跳板低延迟）</option>
                <option value="parent_pull_push">上级定时拉推（免跳板机）</option>
                <option value="direct_push_pull">上下级双向直连（同网段/专线互通时常用）</option>
                <option value="ssh_bastion">SSH 跳板机隧道</option>
              </ThemeSelect>
            </div>
            <div className="field">
              <div className="field-label-row">
                <span>数据库类型</span>
                <FieldHelp doc={NODE_FIELD_HELP.dbDriver} />
              </div>
              <ThemeSelect
                className="select"
                value={draft.driver}
                onChange={(e) => setDraft({ ...draft, driver: e.target.value })}
              >
                <option value="mysql">MySQL（5.6 ~ 9.x）</option>
                <option value="mariadb">MariaDB（10.2+）</option>
                <option value="postgres">PostgreSQL（10+）</option>
                <option value="sqlite">SQLite（轻量本地库）</option>
              </ThemeSelect>
            </div>
            <div className="field">
              <div className="field-label-row">
                <span>数据变更捕获方式</span>
                <FieldHelp doc={NODE_FIELD_HELP.captureMode} buttonLabel="3种模式说明" />
              </div>
              <ThemeSelect
                className="select"
                value={draft.capture_mode}
                onChange={(e) =>
                  setDraft({
                    ...draft,
                    capture_mode: e.target.value as 'trigger_outbox' | 'mysql_binlog' | 'watermark_poll',
                  })
                }
              >
                <option value="trigger_outbox">触发器实时捕获（默认·零侵入）</option>
                <option value="mysql_binlog">MySQL 日志流捕获</option>
                <option value="watermark_poll">时间戳轮询兜底</option>
              </ThemeSelect>
            </div>
            {draft.driver === 'postgres' && (
              <div className="field">
                <div className="field-label-row">
                  <span>PostgreSQL 业务 Schema（选填）</span>
                  <FieldHelp doc={NODE_FIELD_HELP.dbSchema} />
                </div>
                <input
                  className="input"
                  placeholder="默认 public"
                  value={draft.schema}
                  onChange={(e) => setDraft({ ...draft, schema: e.target.value })}
                />
              </div>
            )}
            <div className="field">
              <div className="field-label-row">
                <span>独立边车元数据库 / Schema（选填）</span>
                <FieldHelp doc={NODE_FIELD_HELP.metaDb} />
              </div>
              <input
                className="input"
                placeholder="留空则与业务库同库存放 _sync_* 表"
                value={draft.meta_db}
                onChange={(e) => setDraft({ ...draft, meta_db: e.target.value })}
              />
            </div>
            <div className="field" style={{ gridColumn: '1 / -1' }}>
              <div className="field-label-row">
                <span>节点业务归属编码（BizCodes，选填 · 逗号分隔）</span>
                <FieldHelp doc={NODE_FIELD_HELP.bizCodes} buttonLabel="用途举例" />
              </div>
              <input
                className="input mono"
                placeholder="例如：3313, 325（绑定该节点的组织/部门/标段编号，全库所有表自动生效，无需逐表填映射）"
                value={draft.biz_codes}
                onChange={(e) => setDraft({ ...draft, biz_codes: e.target.value })}
              />
            </div>
          </div>

          {draft.transport_mode === 'ssh_bastion' && (
            <div
              style={{
                marginTop: 16,
                padding: 14,
                background: 'rgba(115, 231, 255, 0.08)',
                border: '1px solid rgba(115, 231, 255, 0.24)',
                borderRadius: 12,
              }}
            >
              <div className="field-label-row" style={{ fontSize: 13, color: 'var(--cyan-soft)', marginBottom: 10 }}>
                <span>SSH 跳板机隧道配置</span>
                <FieldHelp doc={NODE_FIELD_HELP.bastion} buttonLabel="跳板机说明" />
              </div>
              <div className="form-grid">
                <div className="field">
                  <label>跳板机地址 *</label>
                  <input
                    className="input"
                    placeholder="10.0.0.10"
                    value={draft.bastion_host}
                    onChange={(e) => setDraft({ ...draft, bastion_host: e.target.value })}
                    required
                  />
                </div>
                <div className="field">
                  <label>SSH 端口</label>
                  <input
                    className="input mono"
                    type="text"
                    inputMode="numeric"
                    placeholder="22"
                    value={draft.bastion_port}
                    onChange={(e) => setDraft({ ...draft, bastion_port: e.target.value })}
                  />
                </div>
                <div className="field">
                  <label>SSH 用户名</label>
                  <input
                    className="input"
                    value={draft.bastion_username}
                    onChange={(e) => setDraft({ ...draft, bastion_username: e.target.value })}
                  />
                </div>
                <div className="field" style={{ gridColumn: '1 / -1' }}>
                  <label>SSH 私钥内容（PEM 内联·仅写入不回显；本地路径请在节点 YAML 配置）</label>
                  <textarea
                    className="input mono"
                    rows={2}
                    placeholder="-----BEGIN OPENSSH PRIVATE KEY-----"
                    value={draft.bastion_private_key_pem}
                    onChange={(e) => setDraft({ ...draft, bastion_private_key_pem: e.target.value })}
                  />
                </div>
                <div className="field">
                  <label>主机公钥指纹 SHA256（可选·防 MITM）</label>
                  <input
                    className="input mono"
                    placeholder="SHA256:..."
                    value={draft.bastion_host_key_fingerprint}
                    onChange={(e) => setDraft({ ...draft, bastion_host_key_fingerprint: e.target.value })}
                  />
                </div>
                <div className="field">
                  <label>SSH 密码（选填·仅写入不回显）</label>
                  <input
                    className="input"
                    type="password"
                    placeholder="若使用密码登录跳板机请填写"
                    value={draft.bastion_password}
                    onChange={(e) => setDraft({ ...draft, bastion_password: e.target.value })}
                  />
                </div>
              </div>
            </div>
          )}

          <div style={{ marginTop: 14, display: 'inline-flex', alignItems: 'center', gap: 8, flexWrap: 'wrap' }}>
            <label style={{ display: 'inline-flex', alignItems: 'center', gap: 8, fontSize: 13, cursor: 'pointer' }}>
              <input
                type="checkbox"
                checked={draft.allow_direct_failover}
                onChange={(e) => setDraft({ ...draft, allow_direct_failover: e.target.checked })}
              />
              允许上级越级直连容灾旁路（当直接上级宕机时，由更上级节点直接接管同步）
            </label>
            <FieldHelp doc={NODE_FIELD_HELP.allowDirectFailover} buttonLabel="容灾举例" />
          </div>
        </form>
      </Drawer>

      {/* Edit Node Drawer */}
      <Drawer
        open={!!editing}
        onClose={() => {
          if (!busy) setEditing(null)
        }}
        closeDisabled={busy}
        title={editing ? `编辑节点配置：${editing.name}` : '编辑节点'}
        subtitle={editing ? `节点标识：${editing.id} · ${levelLabel(editing.level)}` : undefined}
        width={680}
        footer={
          <>
            <button className="btn" onClick={() => setEditing(null)} disabled={busy}>
              取消
            </button>
            <button className="btn btn-primary" disabled={busy} onClick={handleSaveEdit}>
              {busy ? <Spinner size={14} color="#fff" /> : <Save size={14} />} {busy ? '保存中...' : '保存修改并热同步全网'}
            </button>
          </>
        }
      >
        {editing && (
          <>
            <div className="form-grid">
              <div className="field">
                <div className="field-label-row">
                  <span>节点显示名称</span>
                  <FieldHelp doc={NODE_FIELD_HELP.nodeName} />
                </div>
                <input
                  className="input"
                  value={editing.name}
                  onChange={(e) => setEditing({ ...editing, name: e.target.value })}
                />
              </div>
              <div className="field">
                <div className="field-label-row">
                  <span>节点访问地址</span>
                  <FieldHelp doc={NODE_FIELD_HELP.endpoint} />
                </div>
                <input
                  className="input"
                  placeholder="http://10.10.2.21:27310"
                  value={editing.endpoint || ''}
                  onChange={(e) => setEditing({ ...editing, endpoint: e.target.value })}
                />
              </div>
              {editing.level > 0 && (
                <div className="field" style={{ gridColumn: '1 / -1' }}>
                  <div className="field-label-row">
                    <span>与上级的通信方式</span>
                    <FieldHelp doc={NODE_FIELD_HELP.transportMode} buttonLabel="4种通道详解" />
                  </div>
                  <ThemeSelect
                    className="select"
                    value={editing.transport_mode}
                    onChange={(e) =>
                      setEditing({ ...editing, transport_mode: e.target.value as TopologyNode['transport_mode'] })
                    }
                  >
                    <option value="reverse_ws_tunnel">上级反拨隧道（推荐·免跳板低延迟）</option>
                    <option value="parent_pull_push">上级定时拉推（免跳板机）</option>
                    <option value="direct_push_pull">上下级双向直连</option>
                    <option value="ssh_bastion">SSH 跳板机隧道</option>
                  </ThemeSelect>
                </div>
              )}
              <div className="field">
                <div className="field-label-row">
                  <span>数据库类型</span>
                  <FieldHelp doc={NODE_FIELD_HELP.dbDriver} />
                </div>
                <ThemeSelect
                  className="select"
                  value={editing.db?.driver || 'mysql'}
                  onChange={(e) => setEditing({ ...editing, db: { ...editing.db, driver: e.target.value } })}
                >
                  <option value="mysql">MySQL（5.6 ~ 9.x）</option>
                  <option value="mariadb">MariaDB（10.2+）</option>
                  <option value="postgres">PostgreSQL（10+）</option>
                  <option value="sqlite">SQLite</option>
                </ThemeSelect>
              </div>
              <div className="field">
                <div className="field-label-row">
                  <span>数据变更捕获方式</span>
                  <FieldHelp doc={NODE_FIELD_HELP.captureMode} buttonLabel="3种模式说明" />
                </div>
                <ThemeSelect
                  className="select"
                  value={editing.db?.capture_mode || 'trigger_outbox'}
                  disabled
                  aria-describedby="capture-mode-restart"
                >
                  <option value="trigger_outbox">触发器实时捕获（默认）</option>
                  <option value="mysql_binlog">MySQL 日志流捕获</option>
                  <option value="watermark_poll">时间戳轮询兜底</option>
                </ThemeSelect>
                <small id="capture-mode-restart">修改节点启动配置并重启后生效。</small>
              </div>
              {(editing.db?.driver === 'postgres' || editing.db?.schema) && (
                <div className="field">
                  <div className="field-label-row">
                    <span>PostgreSQL 业务 Schema</span>
                    <FieldHelp doc={NODE_FIELD_HELP.dbSchema} />
                  </div>
                  <input
                    className="input"
                    placeholder="默认 public"
                    value={editing.db?.schema || ''}
                    onChange={(e) =>
                      setEditing({ ...editing, db: { ...editing.db, schema: e.target.value } })
                    }
                  />
                </div>
              )}
              <div className="field">
                <div className="field-label-row">
                  <span>独立边车元数据库 / Schema</span>
                  <FieldHelp doc={NODE_FIELD_HELP.metaDb} />
                </div>
                <input
                  className="input"
                  placeholder="留空则与业务库同库存放"
                  value={editing.db?.meta_db || ''}
                  onChange={(e) =>
                    setEditing({ ...editing, db: { ...editing.db, meta_db: e.target.value } })
                  }
                />
              </div>
              <div className="field" style={{ gridColumn: '1 / -1' }}>
                <div className="field-label-row">
                  <span>节点业务归属编码（BizCodes，选填 · 逗号分隔）</span>
                  <FieldHelp doc={NODE_FIELD_HELP.bizCodes} buttonLabel="用途举例" />
                </div>
                <input
                  className="input mono"
                  placeholder="例如：3313, 325（绑定该节点的组织/部门/标段编号，全库所有表自动生效）"
                  value={editBizCodesText}
                  onChange={(e) => setEditBizCodesText(e.target.value)}
                />
              </div>
            </div>

            {editing.transport_mode === 'ssh_bastion' && (
              <div
                style={{
                  marginTop: 16,
                  padding: 14,
                  background: 'rgba(115, 231, 255, 0.08)',
                  border: '1px solid rgba(115, 231, 255, 0.24)',
                  borderRadius: 12,
                }}
              >
                <div className="field-label-row" style={{ fontSize: 13, color: 'var(--cyan-soft)', marginBottom: 10 }}>
                  <span>SSH 跳板机隧道配置</span>
                  <FieldHelp doc={NODE_FIELD_HELP.bastion} buttonLabel="跳板机说明" />
                </div>
                <div className="form-grid">
                  <div className="field">
                    <label>跳板机地址</label>
                    <input
                      className="input"
                      value={editing.bastion?.host || ''}
                      onChange={(e) =>
                        setEditing({ ...editing, bastion: { ...editing.bastion, enabled: true, host: e.target.value } })
                      }
                    />
                  </div>
                  <div className="field">
                    <label>SSH 端口</label>
                    <input
                      className="input mono"
                      type="text"
                      inputMode="numeric"
                      placeholder="22"
                      value={editBastionPortText}
                      onChange={(e) => setEditBastionPortText(e.target.value)}
                    />
                  </div>
                  <div className="field">
                    <label>SSH 用户名</label>
                    <input
                      className="input"
                      value={editing.bastion?.username || ''}
                      onChange={(e) =>
                        setEditing({
                          ...editing,
                          bastion: { ...editing.bastion, enabled: true, username: e.target.value },
                        })
                      }
                    />
                  </div>
                  <div className="field" style={{ gridColumn: '1 / -1' }}>
                    <label>
                      SSH 私钥内容（PEM 内联·留空保留原值）
                      {editing.bastion?.has_private_key && (
                        <span className="badge badge-green" style={{ marginLeft: 6, fontSize: 10 }}>
                          已配置私钥
                        </span>
                      )}
                    </label>
                    <textarea
                      className="input mono"
                      rows={2}
                      placeholder={
                        editing.bastion?.has_private_key
                          ? '留空将保留已保存的跳板机私钥（本地路径请在节点 YAML 配置）'
                          : '-----BEGIN OPENSSH PRIVATE KEY-----'
                      }
                      value={editing.bastion?.private_key_pem || ''}
                      onChange={(e) =>
                        setEditing({
                          ...editing,
                          bastion: { ...editing.bastion, enabled: true, private_key_pem: e.target.value },
                        })
                      }
                    />
                  </div>
                  <div className="field">
                    <label>主机公钥指纹 SHA256（可选·防 MITM）</label>
                    <input
                      className="input mono"
                      placeholder="SHA256:..."
                      value={editing.bastion?.host_key_fingerprint || ''}
                      onChange={(e) =>
                        setEditing({
                          ...editing,
                          bastion: { ...editing.bastion, enabled: true, host_key_fingerprint: e.target.value },
                        })
                      }
                    />
                  </div>
                  <div className="field">
                    <label>
                      SSH 密码（选填·留空保留原值）
                      {editing.bastion?.has_password && (
                        <span className="badge badge-green" style={{ marginLeft: 6, fontSize: 10 }}>
                          已配置
                        </span>
                      )}
                    </label>
                    <input
                      className="input"
                      type="password"
                      placeholder={editing.bastion?.has_password ? '留空将保留已保存的跳板机密码' : '输入新密码（可选）'}
                      value={editing.bastion?.password || ''}
                      onChange={(e) =>
                        setEditing({
                          ...editing,
                          bastion: { ...editing.bastion, enabled: true, password: e.target.value },
                        })
                      }
                    />
                  </div>
                </div>
              </div>
            )}

            {editing.level > 0 && (
              <div style={{ marginTop: 14, display: 'inline-flex', alignItems: 'center', gap: 8, flexWrap: 'wrap' }}>
                <label style={{ display: 'inline-flex', alignItems: 'center', gap: 8, fontSize: 13, cursor: 'pointer' }}>
                  <input
                    type="checkbox"
                    checked={editing.allow_direct_failover}
                    onChange={(e) => setEditing({ ...editing, allow_direct_failover: e.target.checked })}
                  />
                  允许上级越级直连容灾旁路
                </label>
                <FieldHelp doc={NODE_FIELD_HELP.allowDirectFailover} buttonLabel="容灾举例" />
              </div>
            )}
          </>
        )}
      </Drawer>

      {bootstrapTarget && (
        <React.Suspense fallback={null}>
          <BootstrapDialog
            sources={enrichedNodes.filter((n) => n.id !== bootstrapTarget.id && resolveNodeStatus(n) === 'online')}
            targets={enrichedNodes.filter((n) => n.id === bootstrapTarget.id && resolveNodeStatus(n) === 'online')}
            preferredSource={runtime?.node_id || enrichedNodes.find((n) => n.level === 0)?.id}
            onClose={() => setBootstrapTarget(null)}
            onRefresh={onRefresh}
            onComplete={() => setOnboarding((prev) => prev?.node.id === bootstrapTarget.id ? { ...prev, initialized: true } : prev)}
          />
        </React.Suspense>
      )}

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
}, areNodesPagePropsEqual)
