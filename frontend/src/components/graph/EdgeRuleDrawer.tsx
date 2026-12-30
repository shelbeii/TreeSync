import React, { useEffect, useMemo, useRef, useState } from 'react'
import {
  Activity,
  ArrowLeftRight,
  ArrowRight,
  CheckCircle2,
  Database,
  GitBranch,
  Play,
  Plus,
  Radar,
  Shield,
  ShieldCheck,
  Sliders,
  Trash2,
  Wrench,
} from 'lucide-react'
import {
  api,
  AuditReport,
  DialDirection,
  EdgeInitMode,
  EdgeProbeResult,
  EdgeRuleBinding,
  EdgeSyncMode,
  EdgeTableRule,
  GraphEdgeStatusView,
  GraphNode,
  GraphNodeTableInfo,
  ReconcileRepairMode,
  RelayPolicy,
  RuleTemplate,
  SyncEdge,
} from '../../api/client'
import { ConfirmDialog, ConfirmOptions, Drawer } from '../Modal'
import { ThemeSelect } from '../ThemeSelect'
import { Spinner } from '../Loading'
import {
  CONFLICT_STRATEGY_LABELS,
  DIAL_DIRECTION_LABELS,
  EDGE_SYNC_MODE_LABELS,
  formatIsoTime,
  RELAY_POLICY_LABELS,
  ToastType,
} from '../../utils/labels'
import { EdgeTableRuleEditor, isEdgeTableRuleLossy } from './EdgeTableRuleEditor'
import { resolveEffectiveEdgeRulesClient } from './layoutUtils'

interface Props {
  open: boolean
  edge: SyncEdge | null
  binding?: EdgeRuleBinding | null
  edgeStatus?: GraphEdgeStatusView | null
  nodes: Record<string, GraphNode>
  templates: RuleTemplate[]
  allEdges: SyncEdge[]
  editMode: boolean
  canWrite?: boolean
  isPublishedEdge: boolean
  onClose: () => void
  onSave: (edge: SyncEdge, binding: EdgeRuleBinding) => void
  onDelete?: (edgeId: string) => void
  onRefreshLive: () => void
  notify: (msg: string, type?: ToastType) => void
}

const CRON_PRESETS = [
  { label: '每日凌晨 2 点', expr: '0 2 * * *' },
  { label: '每 15 分钟', expr: '*/15 * * * *' },
  { label: '每 4 小时', expr: '0 */4 * * *' },
  { label: '每周日凌晨 3 点', expr: '0 3 * * 0' },
]

const CRON_MACROS = new Set(['@hourly', '@daily', '@midnight', '@weekly', '@monthly', '@yearly', '@annually'])

function makeEmptyTableRule(existingIds: Set<string>, sourceTable = 'biz_orders', pk = 'order_id'): EdgeTableRule {
  let seq = existingIds.size + 1
  let id = `tr-${Date.now().toString(36)}-${seq}`
  while (existingIds.has(id)) {
    seq += 1
    id = `tr-${Date.now().toString(36)}-${seq}`
  }
  return {
    id,
    name: `${sourceTable} 同步规则`,
    enabled: true,
    source_table: sourceTable,
    target_table: '',
    primary_key: pk,
    target_primary_key: '',
    include_columns: [],
    exclude_columns: [],
    exclude_tables: [],
    column_mapping: {},
    column_transforms: [],
    row_filters: [],
    conflict_strategy: 'HLC_LWW',
    schema_mismatch_policy: 'IGNORE_EXTRA_COLS',
  }
}

export const EdgeRuleDrawer: React.FC<Props> = ({
  open,
  edge,
  binding,
  edgeStatus,
  nodes,
  templates,
  allEdges,
  editMode,
  canWrite = true,
  isPublishedEdge,
  onClose,
  onSave,
  onDelete,
  onRefreshLive,
  notify,
}) => {
  const [tab, setTab] = useState<'conn' | 'rules' | 'ops'>('conn')
  const [draftEdge, setDraftEdge] = useState<SyncEdge | null>(null)
  const [templateId, setTemplateId] = useState('')
  const [customRules, setCustomRules] = useState<EdgeTableRule[]>([])
  const [sourceTables, setSourceTables] = useState<GraphNodeTableInfo[]>([])
  const [loadingTables, setLoadingTables] = useState(false)

  // Probe & Ops states
  const [probing, setProbing] = useState(false)
  const [probeRes, setProbeRes] = useState<EdgeProbeResult | null>(null)
  const [opsBusy, setOpsBusy] = useState<string | null>(null)
  const [auditReports, setAuditReports] = useState<AuditReport[]>([])
  const [repairMode, setRepairMode] = useState<ReconcileRepairMode>('MERGE_KEEP_SOURCE')
  const [portInput, setPortInput] = useState('22')
  const [intervalInput, setIntervalInput] = useState('1500')
  const [confirmState, setConfirmState] = useState<{
    options: ConfirmOptions
    action: () => Promise<void> | void
  } | null>(null)

  const edgeId = edge?.id || ''
  const mountedRef = useRef(true)
  const activeEdgeIdRef = useRef(edgeId)
  activeEdgeIdRef.current = edgeId
  useEffect(() => {
    mountedRef.current = true
    return () => {
      mountedRef.current = false
    }
  }, [])

  // Key reset strictly on [open, edgeId, editMode] so 3.5s live refreshes NEVER wipe user edits or Merkle audit results!
  // Always clear draftEdge on close/missing edge and auto-close if the edited edge was deleted externally.
  useEffect(() => {
    if (!open || !edge) {
      setDraftEdge(null)
      setConfirmState(null)
      if (open && !edge) {
        onClose()
      }
      return
    }
    setTab(editMode ? 'conn' : isPublishedEdge ? 'ops' : 'conn')
    setDraftEdge(JSON.parse(JSON.stringify(edge)))
    setPortInput(String(edge.bastion?.port || 22))
    setIntervalInput(String(edge.interval_ms || 1500))
    setTemplateId(binding?.template_id || edge.template_id || '')
    setCustomRules(JSON.parse(JSON.stringify(binding?.table_rules || [])))
    setProbeRes(null)
    setAuditReports([])
    setConfirmState(null)
    setSourceTables([])

    let cancelled = false
    setLoadingTables(true)
    api
      .graphNodeTables(edge.source_node_id)
      .then((res) => {
        if (!cancelled) setSourceTables(res.tables || [])
      })
      .catch(() => {
        if (!cancelled) setSourceTables([])
      })
      .finally(() => {
        if (!cancelled) setLoadingTables(false)
      })
    return () => {
      cancelled = true
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [open, edgeId, editMode])

  const selectedTemplate = useMemo(
    () => templates.find((t) => t.id === templateId),
    [templates, templateId],
  )

  const effectiveRules = useMemo(
    () =>
      resolveEffectiveEdgeRulesClient(
        draftEdge ? { ...draftEdge, template_id: templateId || undefined } : null,
        templates,
        {
          edge_id: draftEdge?.id || '',
          template_id: templateId || undefined,
          table_rules: customRules,
        },
      ),
    [draftEdge, templates, templateId, customRules],
  )

  const hasAnyLossy = useMemo(
    () => effectiveRules.some((r) => r.enabled && isEdgeTableRuleLossy(r)),
    [effectiveRules],
  )

  const canBidirectionalMergeRepair = Boolean(draftEdge?.bidirectional && !hasAnyLossy)

  useEffect(() => {
    setRepairMode(canBidirectionalMergeRepair ? 'MERGE_KEEP_SOURCE' : 'SOURCE_WINS')
  }, [canBidirectionalMergeRepair, edgeId])

  // Candidate upstream edges eligible for `relay_from_edges` (other edges touching this edge's endpoints)
  const incidentCandidateEdges = useMemo(() => {
    if (!draftEdge) return []
    return allEdges.filter((e) => {
      if (e.id === draftEdge.id) return false
      const touchesSource = e.target_node_id === draftEdge.source_node_id || (e.bidirectional && e.source_node_id === draftEdge.source_node_id)
      const touchesTarget =
        draftEdge.bidirectional &&
        (e.target_node_id === draftEdge.target_node_id || (e.bidirectional && e.source_node_id === draftEdge.target_node_id))
      return touchesSource || touchesTarget
    })
  }, [allEdges, draftEdge])

  if (!open || !draftEdge) return null

  const srcNode = nodes[draftEdge.source_node_id]
  const tgtNode = nodes[draftEdge.target_node_id]
  const readOnly = !editMode || !canWrite

  const updateEdge = (patch: Partial<SyncEdge>) => {
    setDraftEdge((prev) => (prev ? { ...prev, ...patch } : prev))
  }

  const updateBastion = (patch: Partial<NonNullable<SyncEdge['bastion']>>) => {
    setDraftEdge((prev) => {
      if (!prev) return prev
      const cur = prev.bastion || { enabled: true, host: '', port: 22, username: 'jumpuser' }
      return {
        ...prev,
        bastion: { ...cur, enabled: true, ...patch },
      }
    })
  }

  const addCustomRule = () => {
    const firstTbl = sourceTables[0]
    const tblName = firstTbl?.name || 'biz_orders'
    const pk = firstTbl?.primary_keys?.join(',') || 'order_id'
    setCustomRules((prev) => {
      const existing = new Set(prev.map((r) => r.id))
      return [...prev, makeEmptyTableRule(existing, tblName, pk)]
    })
  }

  const toggleRelayFromEdge = (candidateId: string) => {
    const cur = draftEdge.relay_from_edge_ids || []
    const next = cur.includes(candidateId) ? cur.filter((id) => id !== candidateId) : [...cur, candidateId]
    updateEdge({ relay_from_edge_ids: next })
  }

  const handleSave = () => {
    let validatedPort = 22
    if (draftEdge.transport_mode === 'ssh_bastion') {
      if (!(draftEdge.bastion?.host || '').trim()) {
        notify('启用 SSH 跳板机隧道时必须填写跳板机主机地址', 'warning')
        return
      }
      const rawPort = portInput.trim()
      const parsedPort = rawPort === '' ? 22 : Number(rawPort)
      if (!Number.isInteger(parsedPort) || parsedPort < 1 || parsedPort > 65535) {
        notify('SSH 跳板机端口必须为 1 ~ 65535 之间的整数', 'warning')
        return
      }
      validatedPort = parsedPort
    }
    let validatedIntervalMs = draftEdge.interval_ms
    if (draftEdge.sync_mode === 'interval_poll') {
      const rawMs = intervalInput.trim()
      const parsedMs = rawMs === '' ? 1500 : Number(rawMs)
      if (!Number.isFinite(parsedMs) || parsedMs < 200) {
        notify('轮询周期不能小于 200 毫秒', 'warning')
        return
      }
      validatedIntervalMs = Math.round(parsedMs)
    }
    if (draftEdge.sync_mode === 'cron_batch') {
      const trimmedCron = (draftEdge.cron_expr || '').trim()
      const fields = trimmedCron.split(/\s+/).filter(Boolean)
      const isMacro = CRON_MACROS.has(trimmedCron.toLowerCase())
      if (!isMacro && fields.length !== 5) {
        notify('Cron 表达式必须为标准 5 段格式（分 时 日 月 周，如 0 2 * * *）或标准宏（如 @hourly / @daily）', 'warning')
        return
      }
    }
    if (draftEdge.relay_policy === 'relay_from_edges' && (draftEdge.relay_from_edge_ids || []).length === 0) {
      notify('选择「仅中继指定入边」时，请至少勾选 1 条上游入边', 'warning')
      return
    }
    const emptyTableRuleIdx = customRules.findIndex((r) => !r.source_table || !r.source_table.trim())
    if (emptyTableRuleIdx >= 0) {
      setTab('rules')
      notify(`第 ${emptyTableRuleIdx + 1} 条自定义表规则缺少源端表名，请填写后再保存`, 'warning')
      return
    }
    const cleanBastion =
      draftEdge.transport_mode === 'ssh_bastion'
        ? {
            enabled: true,
            host: (draftEdge.bastion?.host || '').trim(),
            port: validatedPort,
            username: (draftEdge.bastion?.username || '').trim() || 'jumpuser',
            password: draftEdge.bastion?.password || undefined,
            private_key_pem: draftEdge.bastion?.private_key_pem?.trim() || undefined,
            host_key_fingerprint: draftEdge.bastion?.host_key_fingerprint?.trim() || undefined,
            has_password: draftEdge.bastion?.has_password,
            has_private_key: draftEdge.bastion?.has_private_key,
          }
        : undefined

    const finalEdge: SyncEdge = {
      ...draftEdge,
      interval_ms: validatedIntervalMs,
      bastion: cleanBastion,
      relay_from_edge_ids: draftEdge.relay_policy === 'relay_from_edges' ? draftEdge.relay_from_edge_ids || [] : undefined,
      template_id: templateId || undefined,
    }
    const finalBinding: EdgeRuleBinding = {
      edge_id: finalEdge.id,
      template_id: templateId || undefined,
      table_rules: customRules.length > 0 ? customRules : undefined,
    }
    onSave(finalEdge, finalBinding)
    onClose()
  }

  const requestDeleteEdge = () => {
    if (!onDelete) return
    setConfirmState({
      options: {
        title: `删除同步边「${draftEdge.name || draftEdge.id}」`,
        message: (
          <>
            确定从草稿中删除连线 <strong>{draftEdge.name || draftEdge.id}</strong>（
            <code>
              {draftEdge.source_node_id} {draftEdge.bidirectional ? '⇄' : '→'} {draftEdge.target_node_id}
            </code>
            ）吗？
            <div style={{ marginTop: 8, fontSize: 12.5, color: 'var(--text-muted)' }}>
              删除后其他边对该边的中继引用也会自动清理；不会删除业务库已有数据。
            </div>
          </>
        ),
        confirmText: '确认删除连线',
        tone: 'danger',
      },
      action: () => {
        onDelete(draftEdge.id)
        onClose()
      },
    })
  }

  const handleProbe = async () => {
    const reqEdgeId = draftEdge.id
    setProbing(true)
    try {
      const res = await api.graphProbeEdge(reqEdgeId)
      if (!mountedRef.current || activeEdgeIdRef.current !== reqEdgeId) return
      setProbeRes(res)
      notify(`边连通性探测完成：${res.recommendation_summary}`, 'info')
    } catch (e: unknown) {
      if (!mountedRef.current || activeEdgeIdRef.current !== reqEdgeId) return
      notify(`连通性探测失败：${(e as Error).message}`, 'error')
    } finally {
      if (mountedRef.current && activeEdgeIdRef.current === reqEdgeId) setProbing(false)
    }
  }

  const handleTriggerSync = async () => {
    const reqEdgeId = draftEdge.id
    setOpsBusy('sync')
    try {
      await api.graphTriggerEdge(reqEdgeId)
      if (!mountedRef.current || activeEdgeIdRef.current !== reqEdgeId) return
      notify(`已触发边「${draftEdge.name || draftEdge.id}」立即执行同步`, 'success')
      onRefreshLive()
    } catch (e: unknown) {
      if (!mountedRef.current || activeEdgeIdRef.current !== reqEdgeId) return
      notify(`触发边同步失败：${(e as Error).message}`, 'error')
    } finally {
      if (mountedRef.current && activeEdgeIdRef.current === reqEdgeId) setOpsBusy(null)
    }
  }

  const handleCompareEdge = async () => {
    const reqEdgeId = draftEdge.id
    setOpsBusy('compare')
    try {
      const res = await api.graphCompareEdge(reqEdgeId)
      if (!mountedRef.current || activeEdgeIdRef.current !== reqEdgeId) return
      const reports = res.reports || []
      setAuditReports(reports)
      notify(
        res.consistent
          ? `边级 Merkle v2 对账通过：${reports.length} 张表 100% 一致（已自动对齐脱敏/过滤/表改名）`
          : `检测到数据漂移，请查看下方分桶明细并可一键修复`,
        res.consistent ? 'success' : 'warning',
      )
    } catch (e: unknown) {
      if (!mountedRef.current || activeEdgeIdRef.current !== reqEdgeId) return
      notify(`边级对账失败：${(e as Error).message}`, 'error')
    } finally {
      if (mountedRef.current && activeEdgeIdRef.current === reqEdgeId) setOpsBusy(null)
    }
  }

  const requestRepairTable = (tableName: string) => {
    const modeToUse: ReconcileRepairMode = canBidirectionalMergeRepair ? repairMode : 'SOURCE_WINS'
    const isDestructive = modeToUse === 'SOURCE_WINS'
    setConfirmState({
      options: {
        title: `确认修复边「${draftEdge.name || draftEdge.id}」表 ${tableName}`,
        message: (
          <div style={{ display: 'grid', gap: 6 }}>
            <div>
              修复模式：
              <strong>
                {modeToUse === 'MERGE_KEEP_SOURCE'
                  ? '双向安全补齐（冲突以源端为准，零删除）'
                  : modeToUse === 'MERGE_KEEP_TARGET'
                    ? '双向安全补齐（冲突以目标为准，零删除）'
                    : '强制以源端投影为准 (SOURCE_WINS)'}
              </strong>
            </div>
            {isDestructive && (
              <div style={{ fontSize: 12.5, color: '#fda4af' }}>
                注意：SOURCE_WINS 会按本边源端投影覆盖目标差异行，并清理本边作用域内目标端多余的行（Fan-In 模式下其他源库归属行受隔离保护）。
              </div>
            )}
          </div>
        ),
        confirmText: isDestructive ? '确认覆盖修复' : '确认安全修复',
        tone: isDestructive ? 'danger' : 'primary',
      },
      action: async () => {
        const reqEdgeId = draftEdge.id
        setOpsBusy(`repair:${tableName}`)
        try {
          const res = await api.graphRepairEdge(reqEdgeId, tableName, modeToUse)
          if (!mountedRef.current || activeEdgeIdRef.current !== reqEdgeId) return
          setAuditReports((prev) => prev.map((r) => (r.table_name === tableName ? res.report : r)))
          notify(
            res.report.consistent
              ? `表 ${tableName} 漂移已修复并验证 100% 一致（应用 ${res.breakdown?.applied_count ?? 0} 行）`
              : `表 ${tableName} 修复后仍存在差异，请检查目标库状态`,
            res.report.consistent ? 'success' : 'warning',
          )
          onRefreshLive()
        } catch (e: unknown) {
          if (!mountedRef.current || activeEdgeIdRef.current !== reqEdgeId) return
          notify(`修复失败：${(e as Error).message}`, 'error')
        } finally {
          if (mountedRef.current && activeEdgeIdRef.current === reqEdgeId) setOpsBusy(null)
        }
      },
    })
  }

  const requestBootstrapEdge = () => {
    setConfirmState({
      options: {
        title: `确认执行边级存量初始化：${draftEdge.name || draftEdge.id}`,
        message: (
          <div style={{ display: 'grid', gap: 6 }}>
            <div>
              将以源端 <strong>{srcNode?.name || draftEdge.source_node_id}</strong> 的当前快照初始化目标端{' '}
              <strong>{tgtNode?.name || draftEdge.target_node_id}</strong> 的全部激活同步表，并无缝衔接增量位点。
            </div>
            <div style={{ fontSize: 12.5, color: '#fda4af' }}>
              注意：边级存量初始化采用 <strong>SOURCE_WINS</strong> 投影覆盖模式，目标端本边作用域内多余或差异行将被源端覆盖或清理，请确认源端数据权威完整。
            </div>
          </div>
        ),
        confirmText: '确认执行边级初始化',
        tone: 'danger',
      },
      action: async () => {
        const reqEdgeId = draftEdge.id
        setOpsBusy('bootstrap')
        try {
          const res = await api.graphBootstrapEdge(reqEdgeId)
          if (!mountedRef.current || activeEdgeIdRef.current !== reqEdgeId) return
          notify(`边级存量初始化完成：同步 ${res.tables_synced} 张表，共应用 ${res.applied_rows} 行！`, 'success')
          onRefreshLive()
        } catch (e: unknown) {
          if (!mountedRef.current || activeEdgeIdRef.current !== reqEdgeId) return
          notify(`边级初始化失败：${(e as Error).message}`, 'error')
        } finally {
          if (mountedRef.current && activeEdgeIdRef.current === reqEdgeId) setOpsBusy(null)
        }
      },
    })
  }

  return (
    <>
      <Drawer
        open={open}
        onClose={probing || opsBusy !== null ? () => {} : onClose}
        closeDisabled={probing || opsBusy !== null}
        width={840}
        title={
          <span style={{ display: 'inline-flex', alignItems: 'center', gap: 8 }}>
            {draftEdge.bidirectional ? <ArrowLeftRight size={17} color="#c084fc" /> : <ArrowRight size={17} color="var(--cyan)" />}
            <span>{draftEdge.name || draftEdge.id}</span>
          </span>
        }
        subtitle={`${srcNode?.name || draftEdge.source_node_id} ${draftEdge.bidirectional ? '⇄' : '→'} ${
          tgtNode?.name || draftEdge.target_node_id
        } · 边 ID: ${draftEdge.id}`}
        footer={
          <div style={{ display: 'flex', justifyContent: 'space-between', width: '100%', gap: 8 }}>
            <div>
              {editMode && canWrite && onDelete && (
                <button type="button" className="btn btn-danger" disabled={probing || opsBusy !== null} onClick={requestDeleteEdge}>
                  <Trash2 size={14} /> 删除此同步边
                </button>
              )}
            </div>
            <div style={{ display: 'flex', gap: 8 }}>
              <button type="button" className="btn" disabled={probing || opsBusy !== null} onClick={onClose}>
                {readOnly ? '关闭' : '取消'}
              </button>
              {!readOnly && (
                <button type="button" className="btn btn-primary" disabled={probing || opsBusy !== null} onClick={handleSave}>
                  应用至画布草稿
                </button>
              )}
            </div>
          </div>
        }
      >
        <div className="gs-drawer-tabs">
          <button type="button" className={`gs-tab-btn ${tab === 'conn' ? 'active' : ''}`} onClick={() => setTab('conn')}>
            <GitBranch size={14} /> 连接与调度
          </button>
          <button type="button" className={`gs-tab-btn ${tab === 'rules' ? 'active' : ''}`} onClick={() => setTab('rules')}>
            <Sliders size={14} /> 表规则与脱敏转换 ({effectiveRules.length})
          </button>
          {isPublishedEdge && (
            <button type="button" className={`gs-tab-btn ${tab === 'ops' ? 'active' : ''}`} onClick={() => setTab('ops')}>
              <Activity size={14} /> 运行监控与边级对账
            </button>
          )}
        </div>

        {/* TAB 1: CONNECTION & SCHEDULING */}
        {tab === 'conn' && (
          <div style={{ display: 'flex', flexDirection: 'column', gap: 15 }}>
            <div className="form-grid-2">
              <div className="form-field">
                <label>同步边显示名称</label>
                <input
                  className="input"
                  value={draftEdge.name || ''}
                  disabled={readOnly}
                  onChange={(e) => updateEdge({ name: e.target.value })}
                  placeholder="如 华东订单脱敏汇聚"
                />
              </div>
              <div className="form-field">
                <label>同步流向模式</label>
                <div className="gs-seg-full" role="group" aria-label="同步流向模式">
                  <button
                    type="button"
                    disabled={readOnly}
                    className={`segmented-btn ${!draftEdge.bidirectional ? 'active' : ''}`}
                    onClick={() => updateEdge({ bidirectional: false })}
                  >
                    <ArrowRight size={13} /> 单向同步 (A → B)
                  </button>
                  <button
                    type="button"
                    disabled={readOnly}
                    className={`segmented-btn ${draftEdge.bidirectional ? 'active' : ''}`}
                    onClick={() => updateEdge({ bidirectional: true })}
                  >
                    <ArrowLeftRight size={13} /> 双向同步 (A ⇄ B)
                  </button>
                </div>
              </div>
            </div>

            <label className="gs-switch-row">
              <input
                type="checkbox"
                disabled={readOnly}
                checked={draftEdge.enabled}
                onChange={(e) => updateEdge({ enabled: e.target.checked })}
              />
              <span>启用该同步边（取消勾选将暂停此边流转，但不影响其他并行边）</span>
            </label>

            {/* Network Dial Direction & Transport */}
            <div className="gs-section-card">
              <div className="gs-section-head">
                <div className="gs-section-title">
                  <Radar size={14} color="var(--cyan)" /> 网络建连方向（与数据流向完全解耦，原生穿透单向防火墙）
                </div>
                {canWrite && (
                  <button type="button" className="btn btn-sm" disabled={probing} onClick={handleProbe}>
                    {probing ? <Spinner size={12} /> : <Radar size={12} />} 一键探测双向连通性
                  </button>
                )}
              </div>

              {probeRes && (
                <div className="gs-probe-box">
                  <div style={{ display: 'flex', gap: 14, flexWrap: 'wrap', fontSize: 12.5 }}>
                    <span>
                      {probeRes.source_node_id} → {probeRes.target_node_id}：
                      {probeRes.source_to_target_ok ? (
                        <strong style={{ color: '#34d399' }}>✓ 可达 ({probeRes.source_to_target_rtt_ms}ms)</strong>
                      ) : (
                        <strong style={{ color: '#fb7185' }}>✗ 阻断 ({probeRes.source_to_target_error})</strong>
                      )}
                    </span>
                    <span>
                      {probeRes.target_node_id} → {probeRes.source_node_id}：
                      {probeRes.target_to_source_ok ? (
                        <strong style={{ color: '#34d399' }}>✓ 可达 ({probeRes.target_to_source_rtt_ms}ms)</strong>
                      ) : (
                        <strong style={{ color: '#fb7185' }}>✗ 阻断 ({probeRes.target_to_source_error})</strong>
                      )}
                    </span>
                  </div>
                  <div style={{ marginTop: 6, fontSize: 12, color: 'var(--text-secondary)', display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: 8 }}>
                    <span>推荐方案：{probeRes.recommendation_summary}</span>
                    {!readOnly && (
                      <button
                        type="button"
                        className="btn btn-sm btn-primary"
                        onClick={() =>
                          updateEdge({
                            dial_direction: probeRes.recommended_dial,
                            transport_mode: probeRes.recommended_transport,
                          })
                        }
                      >
                        一键采纳推荐
                      </button>
                    )}
                  </div>
                </div>
              )}

              <div className="form-grid-2" style={{ marginTop: 10 }}>
                <div className="form-field">
                  <label>TCP 建连拨号方向 (Dial Direction)</label>
                  <ThemeSelect
                    value={draftEdge.dial_direction}
                    disabled={readOnly}
                    options={Object.entries(DIAL_DIRECTION_LABELS).map(([value, label]) => ({ value, label }))}
                    onValueChange={(v) => updateEdge({ dial_direction: v as DialDirection })}
                  />
                </div>
                <div className="form-field">
                  <label>传输通道协议 (Transport)</label>
                  <ThemeSelect
                    value={draftEdge.transport_mode || 'direct_push_pull'}
                    disabled={readOnly}
                    options={[
                      { value: 'reverse_ws_tunnel', label: '全双工实时 WebSocket 隧道（亚秒）' },
                      { value: 'direct_push_pull', label: 'HTTP/HTTPS 直连批量推拉' },
                      { value: 'parent_pull_push', label: '反拨拉推模式（穿透单向防火墙）' },
                      { value: 'ssh_bastion', label: '独立 SSH 跳板机加密隧道' },
                    ]}
                    onValueChange={(v) => {
                      const nextMode = v as SyncEdge['transport_mode']
                      const nextBastion =
                        nextMode === 'ssh_bastion'
                          ? {
                              ...(draftEdge.bastion || {}),
                              enabled: true,
                              host: draftEdge.bastion?.host || '',
                              port: draftEdge.bastion?.port || 22,
                              username: draftEdge.bastion?.username || 'jumpuser',
                            }
                          : draftEdge.bastion
                            ? { ...draftEdge.bastion, enabled: false }
                            : undefined
                      if (nextMode === 'ssh_bastion') {
                        setPortInput(String(nextBastion?.port || 22))
                      }
                      updateEdge({
                        transport_mode: nextMode,
                        bastion: nextBastion,
                      })
                    }}
                  />
                </div>
              </div>

              {draftEdge.transport_mode === 'ssh_bastion' && (
                <div style={{ display: 'flex', flexDirection: 'column', gap: 10, marginTop: 10 }}>
                  <div className="form-grid-3">
                    <div className="form-field">
                      <label>跳板机主机 *</label>
                      <input
                        className="input"
                        disabled={readOnly}
                        value={draftEdge.bastion?.host || ''}
                        onChange={(e) => updateBastion({ host: e.target.value })}
                        placeholder="10.0.0.10"
                      />
                    </div>
                    <div className="form-field">
                      <label>SSH 端口</label>
                      <input
                        className="input mono"
                        type="number"
                        min={1}
                        max={65535}
                        disabled={readOnly}
                        value={portInput}
                        onChange={(e) => {
                          const raw = e.target.value
                          setPortInput(raw)
                          const parsed = Number.parseInt(raw, 10)
                          if (Number.isFinite(parsed) && parsed >= 1 && parsed <= 65535) {
                            updateBastion({ port: parsed })
                          }
                        }}
                      />
                    </div>
                    <div className="form-field">
                      <label>SSH 用户名 *</label>
                      <input
                        className="input"
                        disabled={readOnly}
                        value={draftEdge.bastion?.username || ''}
                        onChange={(e) => updateBastion({ username: e.target.value })}
                        placeholder="jumpuser"
                      />
                    </div>
                  </div>
                  <div className="form-grid-2">
                    <div className="form-field">
                      <label>
                        SSH 私钥内容（PEM 内联，仅写入不回显）
                        {draftEdge.bastion?.has_private_key && (
                          <span className="badge badge-green" style={{ marginLeft: 6, fontSize: 10 }}>
                            已配置私钥
                          </span>
                        )}
                      </label>
                      <textarea
                        rows={2}
                        className="textarea mono"
                        disabled={readOnly}
                        value={draftEdge.bastion?.private_key_pem || ''}
                        onChange={(e) => updateBastion({ private_key_pem: e.target.value })}
                        placeholder={
                          draftEdge.bastion?.has_private_key
                            ? '已安全保存私钥（留空保持不变；本地文件路径请在节点 YAML 配置）'
                            : '-----BEGIN OPENSSH PRIVATE KEY-----\n...'
                        }
                      />
                    </div>
                    <div className="form-field">
                      <label>
                        SSH 密码（可选，私钥优先）
                        {draftEdge.bastion?.has_password && (
                          <span className="badge badge-green" style={{ marginLeft: 6, fontSize: 10 }}>
                            已配置
                          </span>
                        )}
                      </label>
                      <input
                        className="input"
                        type="password"
                        disabled={readOnly}
                        value={draftEdge.bastion?.password || ''}
                        onChange={(e) => updateBastion({ password: e.target.value })}
                        placeholder={draftEdge.bastion?.has_password ? '已安全保存（留空保持不变）' : '输入跳板机密码'}
                      />
                    </div>
                  </div>
                  <div className="form-field">
                    <label>主机公钥指纹 SHA256（防 MITM 推荐）</label>
                    <input
                      className="input mono"
                      disabled={readOnly}
                      value={draftEdge.bastion?.host_key_fingerprint || ''}
                      onChange={(e) => updateBastion({ host_key_fingerprint: e.target.value })}
                      placeholder="SHA256:..."
                    />
                  </div>
                </div>
              )}
            </div>

            {/* Sync Mode & Relay */}
            <div className="gs-section-card">
              <div className="gs-section-title">调度策略、多跳级联中继与积压隔离</div>
              <div className="form-grid-2">
                <div className="form-field">
                  <label>同步触发模式 (Sync Mode)</label>
                  <ThemeSelect
                    value={draftEdge.sync_mode}
                    disabled={readOnly}
                    options={Object.entries(EDGE_SYNC_MODE_LABELS).map(([value, label]) => ({ value, label }))}
                    onValueChange={(v) => {
                      const mode = v as EdgeSyncMode
                      const patch: Partial<SyncEdge> = { sync_mode: mode }
                      if (mode === 'interval_poll' && !draftEdge.interval_ms) {
                        patch.interval_ms = 1500
                        setIntervalInput('1500')
                      }
                      if (mode === 'cron_batch' && !draftEdge.cron_expr) patch.cron_expr = '0 2 * * *'
                      updateEdge(patch)
                    }}
                  />
                </div>

                {draftEdge.sync_mode === 'interval_poll' && (
                  <div className="form-field">
                    <label>轮询周期（毫秒 ms）</label>
                    <input
                      className="input mono"
                      type="number"
                      min={200}
                      step={200}
                      disabled={readOnly}
                      value={intervalInput}
                      onChange={(e) => {
                        const raw = e.target.value
                        setIntervalInput(raw)
                        const parsed = Number.parseInt(raw, 10)
                        if (Number.isFinite(parsed) && parsed >= 200) {
                          updateEdge({ interval_ms: parsed })
                        }
                      }}
                    />
                  </div>
                )}

                {draftEdge.sync_mode === 'cron_batch' && (
                  <div className="form-field">
                    <label>5 段式 Cron 表达式（分 时 日 月 周）</label>
                    <input
                      className="input mono"
                      disabled={readOnly}
                      value={draftEdge.cron_expr || ''}
                      onChange={(e) => updateEdge({ cron_expr: e.target.value })}
                      placeholder="0 2 * * *"
                    />
                    {!readOnly && (
                      <div style={{ display: 'flex', gap: 5, flexWrap: 'wrap', marginTop: 6 }}>
                        {CRON_PRESETS.map((p) => (
                          <button
                            key={p.expr}
                            type="button"
                            className="btn btn-sm"
                            style={{ fontSize: 11, padding: '2px 7px' }}
                            onClick={() => updateEdge({ cron_expr: p.expr })}
                          >
                            {p.label}
                          </button>
                        ))}
                      </div>
                    )}
                  </div>
                )}

                {draftEdge.sync_mode !== 'interval_poll' && draftEdge.sync_mode !== 'cron_batch' && (
                  <div className="form-field">
                    <label>多跳中继策略 (Relay Policy)</label>
                    <ThemeSelect
                      value={draftEdge.relay_policy || 'relay_all'}
                      disabled={readOnly}
                      options={Object.entries(RELAY_POLICY_LABELS).map(([value, label]) => ({ value, label }))}
                      onValueChange={(v) => updateEdge({ relay_policy: v as RelayPolicy })}
                    />
                  </div>
                )}
              </div>

              <div className="form-grid-3" style={{ marginTop: 10 }}>
                {(draftEdge.sync_mode === 'interval_poll' || draftEdge.sync_mode === 'cron_batch') && (
                  <div className="form-field">
                    <label>多跳中继策略</label>
                    <ThemeSelect
                      value={draftEdge.relay_policy || 'relay_all'}
                      disabled={readOnly}
                      options={Object.entries(RELAY_POLICY_LABELS).map(([value, label]) => ({ value, label }))}
                      onValueChange={(v) => updateEdge({ relay_policy: v as RelayPolicy })}
                    />
                  </div>
                )}
                <div className="form-field">
                  <label>新建连线初始化策略</label>
                  <ThemeSelect
                    value={draftEdge.init_mode || 'from_now'}
                    disabled={readOnly}
                    options={[
                      { value: 'from_now', label: '仅同步增量 (从当前位点起)' },
                      { value: 'snapshot_and_cdc', label: '存量快照 + 增量无缝衔接' },
                    ]}
                    onValueChange={(v) => updateEdge({ init_mode: v as EdgeInitMode })}
                  />
                </div>
                <div className="form-field">
                  <label title="0 表示不限制保留时长">慢边 Outbox 保留（小时，0=不限）</label>
                  <input
                    className="input mono"
                    type="number"
                    min={0}
                    disabled={readOnly}
                    value={draftEdge.max_lag_retention_hours ?? 72}
                    onChange={(e) => {
                      const raw = e.target.value
                      updateEdge({ max_lag_retention_hours: raw === '' ? 0 : Math.max(0, Number(raw)) })
                    }}
                  />
                </div>
              </div>

              {draftEdge.relay_policy === 'relay_from_edges' && (
                <div className="gs-sub-builder" style={{ marginTop: 12 }}>
                  <div className="gs-sub-builder-head">
                    <span>允许从此列表中的上游入边中继转发（至少选择 1 条）：</span>
                  </div>
                  {incidentCandidateEdges.length === 0 ? (
                    <div style={{ fontSize: 12, color: 'var(--text-muted)' }}>
                      当前节点暂无其他可作为上游来源的关联边，请改用「全量中继」或「仅本地变更」。
                    </div>
                  ) : (
                    <div style={{ display: 'flex', flexWrap: 'wrap', gap: 8 }}>
                      {incidentCandidateEdges.map((cand) => {
                        const checked = (draftEdge.relay_from_edge_ids || []).includes(cand.id)
                        return (
                          <label
                            key={cand.id}
                            className="gs-switch-row"
                            style={{
                              padding: '4px 10px',
                              borderRadius: 8,
                              border: `1px solid ${checked ? 'rgba(56, 189, 248, 0.5)' : 'rgba(148, 197, 255, 0.2)'}`,
                              background: checked ? 'rgba(56, 189, 248, 0.14)' : 'rgba(15, 29, 54, 0.45)',
                              fontSize: 12,
                            }}
                          >
                            <input
                              type="checkbox"
                              disabled={readOnly}
                              checked={checked}
                              onChange={() => toggleRelayFromEdge(cand.id)}
                            />
                            <span>
                              {cand.name || cand.id} (<code>{cand.source_node_id} → {cand.target_node_id}</code>)
                            </span>
                          </label>
                        )
                      })}
                    </div>
                  )}
                </div>
              )}
            </div>
          </div>
        )}

        {/* TAB 2: TABLE RULES & TRANSFORMS */}
        {tab === 'rules' && (
          <div style={{ display: 'flex', flexDirection: 'column', gap: 14 }}>
            <div className="gs-section-card">
              <div className="gs-section-head">
                <div className="gs-section-title">
                  <Database size={14} color="var(--cyan)" /> 复用同步规则模板 (Rule Template)
                </div>
              </div>
              <ThemeSelect
                value={templateId}
                disabled={readOnly}
                options={[
                  { value: '', label: '不绑定模板（完全使用下方本边自定义表规则）' },
                  ...templates.map((t) => ({
                    value: t.id,
                    label: `${t.name}（${t.table_rules?.length || 0} 条表规则）`,
                  })),
                ]}
                onValueChange={(v) => {
                  setTemplateId(v)
                  updateEdge({ template_id: v || undefined })
                }}
              />
              {selectedTemplate && (
                <div className="gs-tpl-preview">
                  <div style={{ fontSize: 12, color: 'var(--text-muted)', marginBottom: 6 }}>
                    {selectedTemplate.description || '继承自模板的表规则（可在下方追加或按同名表覆写）：'}
                  </div>
                  <div style={{ display: 'flex', flexWrap: 'wrap', gap: 6 }}>
                    {(selectedTemplate.table_rules || []).map((tr, trIdx) => (
                      <span key={tr.id || `${tr.source_table}-${trIdx}`} className="gs-rule-pill">
                        <span className="mono gs-rule-pill-table">
                          {tr.source_table}
                          {tr.target_table ? ` → ${tr.target_table}` : ''}
                        </span>
                        <span className="gs-rule-pill-meta">
                          {CONFLICT_STRATEGY_LABELS[tr.conflict_strategy] || tr.conflict_strategy}
                        </span>
                        {(tr.column_transforms?.length || 0) > 0 && (
                          <span className="gs-rule-pill-tag">
                            <Shield size={10} /> {tr.column_transforms!.length} 转换
                          </span>
                        )}
                      </span>
                    ))}
                  </div>
                </div>
              )}
            </div>

            <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between' }}>
              <div style={{ fontSize: 13, fontWeight: 600 }}>
                本边自定义 / 覆写表规则 ({customRules.length} 条自定义 · 合并生效 {effectiveRules.length} 条)
                {loadingTables && <span style={{ marginLeft: 8, fontSize: 12, color: 'var(--text-muted)' }}>正在拉取源端表清单…</span>}
              </div>
              {!readOnly && (
                <button type="button" className="btn btn-sm btn-primary" onClick={addCustomRule}>
                  <Plus size={13} /> 添加同步表规则
                </button>
              )}
            </div>

            {customRules.length === 0 ? (
              <div className="gs-empty-box">
                {selectedTemplate
                  ? '当前边完全继承上方所选模板的全部表规则。如需针对该边单独增减表或覆写脱敏/过滤，点击右上角「添加同步表规则」。'
                  : '尚未配置任何同步表规则。请选择上方规则模板或点击「添加同步表规则」。'}
              </div>
            ) : (
              <EdgeTableRuleEditor
                key={draftEdge.id}
                rules={customRules}
                onChange={setCustomRules}
                sourceTables={sourceTables}
                isBidirectional={draftEdge.bidirectional}
                readOnly={readOnly}
                idPrefix={`edge-${draftEdge.id}`}
              />
            )}
          </div>
        )}

        {/* TAB 3: LIVE TELEMETRY & EDGE RECONCILE */}
        {tab === 'ops' && isPublishedEdge && (
          <div style={{ display: 'flex', flexDirection: 'column', gap: 14 }}>
            <div className="gs-inspector-strip">
              <div>
                <div className="gs-strip-k">链路状态</div>
                <div className="gs-strip-v">{edgeStatus?.status || 'active'}</div>
              </div>
              <div>
                <div className="gs-strip-k">Push / Pull 位点</div>
                <div className="gs-strip-v mono">
                  {edgeStatus?.push_cursor ?? 0} / {edgeStatus?.pull_cursor ?? 0}
                </div>
              </div>
              <div>
                <div className="gs-strip-k">WS 隧道</div>
                <div className="gs-strip-v">{edgeStatus?.ws_connected ? '已建立' : '按需/轮询'}</div>
              </div>
              <div>
                <div className="gs-strip-k">最近同步</div>
                <div className="gs-strip-v" style={{ fontSize: 12 }}>
                  {edgeStatus?.last_sync_at ? formatIsoTime(edgeStatus.last_sync_at) : '待触发'}
                </div>
              </div>
            </div>

            {edgeStatus?.next_cron_at && (
              <div className="banner banner-info" style={{ margin: 0, fontSize: 12.5 }}>
                <span>
                  下次 Cron 计划执行时间：{formatIsoTime(edgeStatus.next_cron_at)}（表达式：<code>{draftEdge.cron_expr}</code>）
                </span>
              </div>
            )}

            {edgeStatus?.last_error && (
              <div className="banner banner-danger" style={{ margin: 0, fontSize: 12.5 }}>
                <span>最近错误：{edgeStatus.last_error}</span>
              </div>
            )}

            <div style={{ display: 'flex', gap: 10, flexWrap: 'wrap', alignItems: 'center' }}>
              {canWrite && (
                <button type="button" className="btn btn-primary" disabled={opsBusy !== null} onClick={handleTriggerSync}>
                  {opsBusy === 'sync' ? <Spinner size={13} /> : <Play size={13} />} 立即同步该边
                </button>
              )}
              {canWrite && (
                <button type="button" className="btn" disabled={opsBusy !== null} onClick={handleCompareEdge}>
                  {opsBusy === 'compare' ? <Spinner size={13} /> : <ShieldCheck size={13} />} 边级 Merkle v2 对账
                </button>
              )}
              {canWrite && (
                <button type="button" className="btn" disabled={opsBusy !== null} onClick={requestBootstrapEdge}>
                  {opsBusy === 'bootstrap' ? <Spinner size={13} /> : <Database size={13} />} 边级存量初始化
                </button>
              )}
            </div>

            {canWrite && canBidirectionalMergeRepair && auditReports.some((r) => !r.consistent) && (
              <div className="form-field">
                <label>双向无损边修复模式</label>
                <ThemeSelect
                  value={repairMode}
                  options={[
                    { value: 'MERGE_KEEP_SOURCE', label: '双向安全补齐（冲突以源端为准 · 零删除，推荐）' },
                    { value: 'MERGE_KEEP_TARGET', label: '双向安全补齐（冲突以目标为准 · 零删除）' },
                    { value: 'SOURCE_WINS', label: '强制单向覆盖（以源端为准 · 会清理目标多余行）' },
                  ]}
                  onValueChange={(v) => setRepairMode(v as ReconcileRepairMode)}
                />
              </div>
            )}

            {auditReports.length > 0 && (
              <div className="gs-section-card">
                <div className="gs-section-title">边级 Merkle v2 一致性对账结果（已自动对齐过滤/脱敏/列裁剪/目标表名）</div>
                <div className="table-wrap" style={{ marginTop: 8 }}>
                  <table>
                    <thead>
                      <tr>
                        <th>源表</th>
                        <th>源行数 / 目标行数</th>
                        <th>状态</th>
                        <th>差异详情</th>
                        {canWrite && <th className="col-actions">操作</th>}
                      </tr>
                    </thead>
                    <tbody>
                      {auditReports.map((rep) => {
                        const miss = rep.difference_counts?.missing ?? rep.missing_on_target?.length ?? 0
                        const mis = rep.difference_counts?.mismatch ?? rep.mismatched_rows?.length ?? 0
                        const ext = rep.difference_counts?.extra ?? rep.extra_on_target?.length ?? 0
                        return (
                          <tr key={rep.table_name}>
                            <td className="mono cell-nowrap">{rep.table_name}</td>
                            <td className="mono cell-nowrap">
                              {rep.source_row_count} / {rep.target_row_count}
                            </td>
                            <td className="cell-nowrap">
                              {rep.consistent ? (
                                <span className="badge badge-green">
                                  <CheckCircle2 size={11} /> 100% 一致
                                </span>
                              ) : (
                                <span className="badge badge-red">存在漂移</span>
                              )}
                            </td>
                            <td style={{ fontSize: 12 }}>
                              {rep.consistent ? '16 分桶零差异' : `缺 ${miss} · 错 ${mis} · 多 ${ext}`}
                            </td>
                            {canWrite && (
                              <td className="col-actions">
                                <div className="row-actions">
                                  {!rep.consistent && (
                                    <button
                                      type="button"
                                      className="btn btn-sm btn-primary"
                                      disabled={opsBusy !== null}
                                      onClick={() => requestRepairTable(rep.table_name)}
                                    >
                                      {opsBusy === `repair:${rep.table_name}` ? <Spinner size={11} /> : <Wrench size={11} />} 修复
                                    </button>
                                  )}
                                </div>
                              </td>
                            )}
                          </tr>
                        )
                      })}
                    </tbody>
                  </table>
                </div>
              </div>
            )}
          </div>
        )}
      </Drawer>

      <ConfirmDialog
        open={Boolean(confirmState)}
        options={confirmState?.options || null}
        busy={opsBusy !== null}
        onCancel={() => setConfirmState(null)}
        onConfirm={async () => {
          if (!confirmState) return
          await confirmState.action()
          setConfirmState(null)
        }}
      />
    </>
  )
}
