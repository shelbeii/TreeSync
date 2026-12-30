import React, { useEffect, useState } from 'react'
import { Database, ExternalLink, Plus, Power, Radar, Radio, Server, Tag, Trash2 } from 'lucide-react'
import { api, GraphNode, NodeRuntimeStats, SubgraphGroup } from '../../api/client'
import { ConfirmDialog, ConfirmOptions, Drawer } from '../Modal'
import { Spinner } from '../Loading'
import { ThemeSelect } from '../ThemeSelect'
import {
  formatProbeError,
  GRAPH_NODE_ROLE_LABELS,
  isNodeConfiguredOnline,
  nodeStatusLabel,
  resolveNodeStatus,
  ToastType,
} from '../../utils/labels'
import { SUBGRAPH_PALETTE } from './layoutUtils'

interface Props {
  open: boolean
  mode: 'create' | 'edit'
  initialNode?: GraphNode | null
  stats?: NodeRuntimeStats
  groups: SubgraphGroup[]
  existingNodeIds: string[]
  controlPlaneNodeId?: string
  demoMode: boolean
  editMode: boolean
  canWrite?: boolean
  isPublishedNode?: boolean
  onClose: () => void
  onSave: (node: GraphNode, newGroup?: SubgraphGroup) => void
  onDelete?: (nodeId: string) => void
  onOpenWorkbench?: (nodeId: string) => void
  onRefreshLive?: () => void
  notify?: (msg: string, type?: ToastType) => void
}

const ROLE_OPTIONS = Object.entries(GRAPH_NODE_ROLE_LABELS).map(([value, label]) => ({ value, label }))

function parseList(raw: string): string[] {
  const seen = new Set<string>()
  const out: string[] = []
  for (const part of raw.split(/[,，\n]/)) {
    const t = part.trim()
    if (!t || seen.has(t)) continue
    seen.add(t)
    out.push(t)
  }
  return out
}

export const GraphNodeDrawer: React.FC<Props> = ({
  open,
  mode,
  initialNode,
  stats,
  groups,
  existingNodeIds,
  controlPlaneNodeId,
  demoMode,
  editMode,
  canWrite = true,
  isPublishedNode = false,
  onClose,
  onSave,
  onDelete,
  onOpenWorkbench,
  onRefreshLive,
  notify,
}) => {
  const [id, setId] = useState('')
  const [name, setName] = useState('')
  const [role, setRole] = useState('custom')
  const [priority, setPriority] = useState('50')
  const [networkZone, setNetworkZone] = useState('default')
  const [groupId, setGroupId] = useState('')
  const [creatingGroup, setCreatingGroup] = useState(false)
  const [newGroupName, setNewGroupName] = useState('')
  const [newGroupColor, setNewGroupColor] = useState(SUBGRAPH_PALETTE[0])
  const [endpoint, setEndpoint] = useState('')
  const [driver, setDriver] = useState(demoMode ? 'sqlite' : 'mysql')
  const [schema, setSchema] = useState('')
  const [metaDb, setMetaDb] = useState('')
  const [captureMode, setCaptureMode] = useState<'trigger_outbox' | 'mysql_binlog' | 'watermark_poll'>('trigger_outbox')
  const [bizCodesText, setBizCodesText] = useState('')
  const [tagsText, setTagsText] = useState('')
  const [online, setOnline] = useState(true)
  const [error, setError] = useState('')
  const [opsBusy, setOpsBusy] = useState<'probe' | 'toggle' | null>(null)
  const [confirmState, setConfirmState] = useState<{
    options: ConfirmOptions
    action: () => Promise<void> | void
  } | null>(null)

  const initialNodeId = initialNode?.id || ''

  // Key strictly on [open, mode, initialNodeId, demoMode] so 3.5s overview polls NEVER reset user typing!
  useEffect(() => {
    if (!open) return
    setError('')
    setCreatingGroup(false)
    setNewGroupName('')
    setConfirmState(null)
    if (mode === 'edit' && initialNode) {
      setId(initialNode.id)
      setName(initialNode.name)
      setRole(initialNode.role || 'custom')
      setPriority(String(initialNode.priority ?? 50))
      setNetworkZone(initialNode.network_zone || '')
      setGroupId(initialNode.group_id || '')
      setEndpoint(initialNode.endpoint || '')
      setDriver(initialNode.db?.driver || (demoMode ? 'sqlite' : 'mysql'))
      setSchema(initialNode.db?.schema || '')
      setMetaDb(initialNode.db?.meta_db || '')
      setCaptureMode(initialNode.db?.capture_mode || 'trigger_outbox')
      setBizCodesText((initialNode.biz_codes || []).join(', '))
      setTagsText((initialNode.tags || []).join(', '))
      setOnline(initialNode.online !== false)
    } else {
      const existingSet = new Set(existingNodeIds)
      let seq = existingNodeIds.length + 1
      let candidate = `node-${seq}`
      while (existingSet.has(candidate)) {
        seq += 1
        candidate = `node-${seq}`
      }
      setId(candidate)
      setName(`新同步节点 ${seq}`)
      setRole('analytics')
      setPriority('50')
      setNetworkZone('default')
      setGroupId('')
      setEndpoint('')
      setDriver(demoMode ? 'sqlite' : 'mysql')
      setSchema('')
      setMetaDb('')
      setCaptureMode('trigger_outbox')
      setBizCodesText('')
      setTagsText('')
      setOnline(true)
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [open, mode, initialNodeId, demoMode])

  const handleSubmit = () => {
    const cleanId = id.trim()
    if (!cleanId) {
      setError('请输入节点唯一 ID（例如 analytics-rt、dc-shanghai）')
      return
    }
    if (/[\/|\\:\s?#&%]/.test(cleanId)) {
      setError('节点 ID 不能包含空格或 / | \\ : ? # & % 等保留字符')
      return
    }
    if (mode === 'create' && existingNodeIds.includes(cleanId)) {
      setError(`节点 ID "${cleanId}" 已存在于当前拓扑中`)
      return
    }
    const cleanEndpoint = endpoint.trim()
    if (!demoMode && !cleanEndpoint) {
      setError('生产模式下必须填写节点数据面地址（例如 http://10.10.2.21:27310）')
      return
    }
    if (cleanEndpoint && !/^https?:\/\/\S+/i.test(cleanEndpoint)) {
      setError('节点数据面地址必须以 http:// 或 https:// 开头')
      return
    }

    const parsedPrio = priority.trim() === '' ? 50 : Number(priority)
    if (!Number.isFinite(parsedPrio) || parsedPrio < 0 || parsedPrio > 1000) {
      setError('仲裁权重 Priority 必须为 0 ~ 1000 之间的数字')
      return
    }

    let finalGroupId = groupId
    let createdGroup: SubgraphGroup | undefined
    if (creatingGroup) {
      if (!newGroupName.trim()) {
        setError('请输入新建子图分组名称，或切回已有分组')
        return
      }
      const existingGroupIds = new Set(groups.map((g) => g.id))
      let gSeq = groups.length + 1
      let candidateGroupId = `sg-${Date.now().toString(36)}-${gSeq}`
      while (existingGroupIds.has(candidateGroupId)) {
        gSeq += 1
        candidateGroupId = `sg-${Date.now().toString(36)}-${gSeq}`
      }
      finalGroupId = candidateGroupId
      createdGroup = {
        id: finalGroupId,
        name: newGroupName.trim(),
        color: newGroupColor,
      }
    }

    const parsedBizCodes = parseList(bizCodesText)
    const parsedTags = parseList(tagsText)
    const isCPNode = Boolean(initialNode && controlPlaneNodeId && initialNode.id === controlPlaneNodeId)

    const node: GraphNode = {
      id: cleanId,
      name: name.trim() || cleanId,
      role,
      kind: initialNode?.kind,
      priority: Math.round(parsedPrio),
      network_zone: networkZone.trim() || undefined,
      group_id: finalGroupId || undefined,
      endpoint: cleanEndpoint,
      online: isCPNode ? true : online,
      position: initialNode?.position || { x: 200, y: 200 },
      db: {
        driver,
        schema: schema.trim() || undefined,
        meta_db: metaDb.trim() || undefined,
        capture_mode: captureMode,
      },
      tags: parsedTags.length > 0 ? parsedTags : undefined,
      biz_codes: parsedBizCodes.length > 0 ? parsedBizCodes : undefined,
      legacy_parent_id: initialNode?.legacy_parent_id,
      legacy_level: initialNode?.legacy_level,
    }
    onSave(node, createdGroup)
    onClose()
  }

  const readOnly = (mode === 'edit' && !editMode) || !canWrite
  const liveStatus = stats ? resolveNodeStatus(stats) : undefined
  const isControlPlane = Boolean(initialNode && controlPlaneNodeId && initialNode.id === controlPlaneNodeId)
  const isLastNode = existingNodeIds.length <= 1
  const deleteDisabledReason = isControlPlane
    ? '控制面主节点不可移除'
    : isLastNode
      ? '拓扑至少需保留 1 个节点'
      : ''

  const handleMonitorProbe = async () => {
    if (!initialNode) return
    setOpsBusy('probe')
    try {
      const res = await api.probeNode(initialNode.id)
      if (res.reachable) {
        notify?.(`节点「${initialNode.name}」连通性正常（v${res.config_version}）`, 'success')
      } else if (res.status === 'paused') {
        notify?.(`节点「${initialNode.name}」当前处于暂停状态`, 'warning')
      } else {
        notify?.(`节点「${initialNode.name}」不可达：${formatProbeError(res.probe_error)}`, 'warning')
      }
      onRefreshLive?.()
    } catch (e: unknown) {
      notify?.(`节点探测失败：${(e as Error).message}`, 'error')
    } finally {
      setOpsBusy(null)
    }
  }

  const requestMonitorToggle = () => {
    if (!initialNode) return
    const configuredOnline = stats ? isNodeConfiguredOnline(stats) : initialNode.online !== false
    setConfirmState({
      options: {
        title: configuredOnline ? `暂停节点「${initialNode.name}」同步` : `恢复节点「${initialNode.name}」上线`,
        message: configuredOnline
          ? `确定要暂停节点「${initialNode.name}」的所有出入边同步吗？`
          : `确定要恢复节点「${initialNode.name}」上线并自动追平增量变更吗？`,
        confirmText: configuredOnline ? '确认暂停' : '确认恢复上线',
        tone: configuredOnline ? 'warning' : 'primary',
      },
      action: async () => {
        setOpsBusy('toggle')
        try {
          const res = await api.toggleNode(initialNode.id, !configuredOnline)
          if (configuredOnline) {
            notify?.(`节点「${initialNode.name}」已暂停同步`, 'warning')
          } else if (res.reachable) {
            notify?.(`节点「${initialNode.name}」已恢复在线运行`, 'success')
          } else {
            notify?.(`节点「${initialNode.name}」已解除暂停，但暂不可达：${formatProbeError(res.probe_error)}`, 'warning')
          }
          onRefreshLive?.()
        } catch (e: unknown) {
          notify?.(`切换节点状态失败：${(e as Error).message}`, 'error')
        } finally {
          setOpsBusy(null)
        }
      },
    })
  }

  const requestDeleteNode = () => {
    if (!initialNode || !onDelete || deleteDisabledReason) return
    setConfirmState({
      options: {
        title: `移除节点「${initialNode.name}」及相连边`,
        message: (
          <>
            确定从草稿中移除节点 <strong>{initialNode.name}</strong>（<code>{initialNode.id}</code>）及其全部相连同步边吗？
            <div style={{ marginTop: 8, fontSize: 12.5, color: 'var(--text-muted)' }}>
              此操作仅修改当前编排草稿，需发布后才会热生效；不会删除目标数据库已有业务数据。
            </div>
          </>
        ),
        confirmText: '确认移除',
        tone: 'danger',
      },
      action: () => {
        onDelete(initialNode.id)
        onClose()
      },
    })
  }

  return (
    <>
      <Drawer
        open={open}
        onClose={opsBusy !== null ? () => {} : onClose}
        closeDisabled={opsBusy !== null}
        width={620}
        title={
          <span style={{ display: 'inline-flex', alignItems: 'center', gap: 8 }}>
            <Server size={17} color="var(--cyan)" />
            {mode === 'create'
              ? '添加自由拓扑节点'
              : readOnly
                ? `节点详情 · ${initialNode?.name}`
                : `编辑节点 · ${initialNode?.name}`}
          </span>
        }
        subtitle={
          mode === 'create'
            ? '独立节点无需绑定父节点，添加后可从节点四侧锚点自由拖线连接到任意其他节点'
            : `节点 ID：${initialNode?.id} · 权重 P${initialNode?.priority ?? 50}${isControlPlane ? ' · 控制面主节点' : ''}`
        }
        footer={
          <div style={{ display: 'flex', justifyContent: 'space-between', width: '100%', gap: 8, flexWrap: 'wrap' }}>
            <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap' }}>
              {mode === 'edit' && editMode && canWrite && onDelete && initialNode && (
                <button
                  type="button"
                  className="btn btn-danger"
                  disabled={Boolean(deleteDisabledReason)}
                  title={deleteDisabledReason || '从画布草稿移除此节点及所有相连同步边'}
                  onClick={requestDeleteNode}
                >
                  <Trash2 size={14} /> 移除节点及相连边
                </button>
              )}
              {mode === 'edit' && onOpenWorkbench && initialNode && isPublishedNode && (
                <button
                  type="button"
                  className="btn"
                  onClick={() => {
                    onClose()
                    onOpenWorkbench(initialNode.id)
                  }}
                >
                  <ExternalLink size={14} /> 数据工作台查表
                </button>
              )}
            </div>
            <div style={{ display: 'flex', gap: 8 }}>
              <button type="button" className="btn" disabled={opsBusy !== null} onClick={onClose}>
                {readOnly ? '关闭' : '取消'}
              </button>
              {!readOnly && (
                <button type="button" className="btn btn-primary" disabled={opsBusy !== null} onClick={handleSubmit}>
                  {mode === 'create' ? '添加到画布草稿' : '保存节点修改'}
                </button>
              )}
            </div>
          </div>
        }
      >
        <div style={{ display: 'flex', flexDirection: 'column', gap: 16 }}>
          {error && (
            <div className="banner banner-danger" style={{ margin: 0 }}>
              <span>{error}</span>
            </div>
          )}

          {stats && mode === 'edit' && (
            <div style={{ display: 'flex', flexDirection: 'column', gap: 10 }}>
              <div className="gs-inspector-strip">
                <div>
                  <div className="gs-strip-k">运行状态</div>
                  <div className="gs-strip-v">{liveStatus ? nodeStatusLabel(liveStatus, true) : '未知'}</div>
                </div>
                <div>
                  <div className="gs-strip-k">Outbox 序号</div>
                  <div className="gs-strip-v mono">{stats.outbox_seq}</div>
                </div>
                <div>
                  <div className="gs-strip-k">累计应用</div>
                  <div className="gs-strip-v mono">{stats.applied_count}</div>
                </div>
                <div>
                  <div className="gs-strip-k">冲突 / 死信</div>
                  <div className="gs-strip-v mono">
                    {stats.pending_conflicts} / {stats.pending_dlq}
                  </div>
                </div>
              </div>
              {!editMode && canWrite && isPublishedNode && initialNode && (
                <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap' }}>
                  <button
                    type="button"
                    className="btn btn-sm"
                    disabled={opsBusy !== null}
                    onClick={handleMonitorProbe}
                  >
                    {opsBusy === 'probe' ? <Spinner size={12} /> : <Radar size={12} />} 探测连通性
                  </button>
                  {!isControlPlane && (
                    <button
                      type="button"
                      className={`btn btn-sm ${isNodeConfiguredOnline(stats) ? 'btn-warning' : 'btn-success'}`}
                      disabled={opsBusy !== null}
                      onClick={requestMonitorToggle}
                    >
                      {opsBusy === 'toggle' ? <Spinner size={12} /> : <Power size={12} />}
                      {isNodeConfiguredOnline(stats) ? '暂停节点同步' : '恢复节点上线'}
                    </button>
                  )}
                </div>
              )}
            </div>
          )}

          <div className="form-grid-2">
            <div className="form-field">
              <label>节点 ID *</label>
              <input
                className="input mono"
                value={id}
                disabled={mode === 'edit' || readOnly}
                onChange={(e) => setId(e.target.value)}
                placeholder="如 analytics-rt / dc-shanghai"
              />
            </div>
            <div className="form-field">
              <label>显示名称 *</label>
              <input
                className="input"
                value={name}
                disabled={readOnly}
                onChange={(e) => setName(e.target.value)}
                placeholder="如 实时分析数仓"
              />
            </div>
          </div>

          <div className="form-grid-2">
            <div className="form-field">
              <label>业务角色标签</label>
              <ThemeSelect value={role} disabled={readOnly} options={ROLE_OPTIONS} onValueChange={setRole} />
            </div>
            <div className="form-field">
              <label>仲裁权重 Priority（0~1000，越高越权威）</label>
              <input
                className="input mono"
                type="number"
                min={0}
                max={1000}
                disabled={readOnly}
                value={priority}
                onChange={(e) => setPriority(e.target.value)}
              />
            </div>
          </div>

          <div className="form-grid-2">
            <div className="form-field">
              <label>
                <Radio size={12} />
                所属网络隔离区 (Network Zone)
              </label>
              <input
                className="input"
                value={networkZone}
                disabled={readOnly}
                onChange={(e) => setNetworkZone(e.target.value)}
                placeholder="如 corp-hq / dmz / bi-zone"
              />
            </div>
            <div className="form-field">
              <label>所属业务子图分组 (Subgraph Group)</label>
              {!creatingGroup ? (
                <div style={{ display: 'flex', gap: 6, alignItems: 'center' }}>
                  <div style={{ flex: 1, minWidth: 0 }}>
                    <ThemeSelect
                      value={groupId}
                      disabled={readOnly}
                      options={[
                        { value: '', label: '自动按连通分量识别' },
                        ...groups.map((g) => ({ value: g.id, label: g.name })),
                      ]}
                      onValueChange={setGroupId}
                    />
                  </div>
                  {!readOnly && (
                    <button
                      type="button"
                      className="btn btn-sm"
                      style={{ height: 36, padding: '0 10px' }}
                      onClick={() => setCreatingGroup(true)}
                      title="新建业务子图分组"
                    >
                      <Plus size={14} />
                    </button>
                  )}
                </div>
              ) : (
                <div style={{ display: 'flex', gap: 6, alignItems: 'center' }}>
                  <input
                    className="input"
                    value={newGroupName}
                    onChange={(e) => setNewGroupName(e.target.value)}
                    placeholder="新子图名称..."
                    style={{ flex: 1 }}
                  />
                  <input
                    className="gs-color-input"
                    type="color"
                    value={newGroupColor}
                    onChange={(e) => setNewGroupColor(e.target.value)}
                  />
                  <button type="button" className="btn btn-sm" style={{ height: 36 }} onClick={() => setCreatingGroup(false)}>
                    取消
                  </button>
                </div>
              )}
            </div>
          </div>

          <div className="form-grid-2">
            <div className="form-field">
              <label>业务归属编码 BizCodes（逗号分隔，可选）</label>
              <input
                className="input mono"
                value={bizCodesText}
                disabled={readOnly}
                onChange={(e) => setBizCodesText(e.target.value)}
                placeholder="如 EAST-01, SH-01"
              />
            </div>
            <div className="form-field">
              <label>
                <Tag size={12} />
                自定义标签 Tags（逗号分隔，可选）
              </label>
              <input
                className="input"
                value={tagsText}
                disabled={readOnly}
                onChange={(e) => setTagsText(e.target.value)}
                placeholder="如 prod, critical, bi"
              />
            </div>
          </div>

          <div className="form-field">
            <label>节点数据面地址 Endpoint {demoMode ? '（演示模式留空自动拉起独立 SQLite 节点）' : '*'}</label>
            <input
              className="input mono"
              value={endpoint}
              disabled={readOnly}
              onChange={(e) => setEndpoint(e.target.value)}
              placeholder={demoMode ? '留空自动在本地分配端口并拉起独立实例' : 'http://10.10.2.21:27310'}
            />
          </div>

          <div className="gs-section-card">
            <div className="gs-section-title">
              <Database size={14} color="var(--cyan)" /> 数据库连接与变更捕获
            </div>
            <div className="form-grid-2">
              <div className="form-field">
                <label>数据库类型</label>
                <ThemeSelect
                  value={driver}
                  disabled={readOnly}
                  options={[
                    { value: 'mysql', label: 'MySQL (5.6~9.x)' },
                    { value: 'mariadb', label: 'MariaDB (10.2+)' },
                    { value: 'postgres', label: 'PostgreSQL (10+)' },
                    { value: 'sqlite', label: 'SQLite（轻量/演示）' },
                  ]}
                  onValueChange={setDriver}
                />
              </div>
              <div className="form-field">
                <label>变更捕获引擎</label>
                <ThemeSelect
                  value={captureMode}
                  disabled={readOnly}
                  options={[
                    { value: 'trigger_outbox', label: '触发器实时捕获 (Trigger Outbox)' },
                    { value: 'mysql_binlog', label: 'MySQL Binlog GTID 流捕获' },
                    { value: 'watermark_poll', label: '时间戳轮询兜底' },
                  ]}
                  onValueChange={(v) => setCaptureMode(v as typeof captureMode)}
                />
              </div>
            </div>
            {!demoMode && (
              <>
                <div className="banner banner-info" style={{ marginTop: 12, marginBottom: 0, fontSize: 12 }}>
                  <span>
                    安全隔离说明：数据库连接凭据（<code>db.dsn</code>）仅配置在各节点本机配置文件或环境变量{' '}
                    <code>TREESYNC_DB_DSN</code> 中，控制面不会存储或跨节点传输数据库密码。
                  </span>
                </div>
                <div className="form-grid-2" style={{ marginTop: 12 }}>
                  <div className="form-field">
                    <label>业务 Schema（PostgreSQL 可选）</label>
                    <input className="input mono" value={schema} disabled={readOnly} onChange={(e) => setSchema(e.target.value)} placeholder="public" />
                  </div>
                  <div className="form-field">
                    <label>独立边车元数据库 MetaDB（推荐）</label>
                    <input
                      className="input mono"
                      value={metaDb}
                      disabled={readOnly}
                      onChange={(e) => setMetaDb(e.target.value)}
                      placeholder="treesync_meta"
                    />
                  </div>
                </div>
              </>
            )}
          </div>

          <label className="gs-switch-row">
            <input
              type="checkbox"
              disabled={readOnly || isControlPlane}
              checked={isControlPlane ? true : readOnly && initialNode ? initialNode.online !== false : online}
              onChange={(e) => setOnline(e.target.checked)}
            />
            <span>
              {isControlPlane
                ? '节点处于启用状态（当前节点为控制面锚点，禁止暂停）'
                : '节点处于启用状态（取消勾选则暂停该节点所有出入边同步）'}
            </span>
          </label>
        </div>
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
