import React, { useCallback, useEffect, useRef, useState } from 'react'
import { AlertCircle, AlertTriangle, CheckCircle2, Database, RefreshCw, Rocket } from 'lucide-react'
import {
  api,
  APIError,
  ConfigPublishResult,
  GraphDraftPayload,
  GraphPublishPreview,
  GraphStateResponse,
} from '../../api/client'
import { Modal } from '../Modal'
import { Spinner } from '../Loading'
import { ToastType } from '../../utils/labels'
import { sanitizeDraftForAPI } from './graphRuleUtils'

interface Props {
  open: boolean
  draft: GraphDraftPayload | null
  expectedVersion: number
  onClose: () => void
  onPublished: (result: ConfigPublishResult, nextState?: GraphStateResponse) => void
  onRefreshState?: () => Promise<void> | void
  onDiscardConflict?: () => Promise<void> | void
  notify: (msg: string, type?: ToastType) => void
}

export const GraphPublishModal: React.FC<Props> = ({
  open,
  draft,
  expectedVersion,
  onClose,
  onPublished,
  onRefreshState,
  onDiscardConflict,
  notify,
}) => {
  const [loading, setLoading] = useState(false)
  const [preview, setPreview] = useState<GraphPublishPreview | null>(null)
  const [publishing, setPublishing] = useState(false)
  const [publishResult, setPublishResult] = useState<ConfigPublishResult | null>(null)
  const [bootstrappingId, setBootstrappingId] = useState<string | null>(null)
  const [error, setError] = useState('')
  const [versionConflict, setVersionConflict] = useState(false)
  const [acknowledgedVersion, setAcknowledgedVersion] = useState<number | null>(null)
  const [discarding, setDiscarding] = useState(false)
  const previewSeqRef = useRef(0)
  const mountedRef = useRef(true)
  useEffect(() => {
    mountedRef.current = true
    return () => {
      mountedRef.current = false
    }
  }, [])

  const draftBaseVersion = draft?.base_version || expectedVersion

  const loadPreview = useCallback(
    async (ackLatest = false) => {
      if (!draft) return
      const seq = ++previewSeqRef.current
      setLoading(true)
      setError('')
      setVersionConflict(false)
      try {
        const p = await api.previewGraphPublish(sanitizeDraftForAPI(draft))
        if (!mountedRef.current || seq !== previewSeqRef.current) return
        setPreview(p)
        if (ackLatest) {
          setAcknowledgedVersion(p.current_version)
        } else if (draftBaseVersion > 0 && p.current_version !== draftBaseVersion) {
          setVersionConflict(true)
          setError(`检测到版本冲突：当前草稿基于 v${draftBaseVersion} 编辑，但线上配置已演进至 v${p.current_version}。`)
        }
      } catch (e: unknown) {
        if (!mountedRef.current || seq !== previewSeqRef.current) return
        setError((e as Error).message)
      } finally {
        if (mountedRef.current && seq === previewSeqRef.current) setLoading(false)
      }
    },
    [draft, draftBaseVersion],
  )

  useEffect(() => {
    if (!open) {
      previewSeqRef.current += 1
      setPublishResult(null)
      setPreview(null)
      setError('')
      setVersionConflict(false)
      setAcknowledgedVersion(null)
      setDiscarding(false)
      return
    }
    if (!draft || publishResult || discarding) return
    void loadPreview(false)
    return () => {
      previewSeqRef.current += 1
    }
  }, [open, draft, publishResult, discarding, loadPreview])

  const handlePublish = async () => {
    if (!draft) return
    setPublishing(true)
    setError('')
    setVersionConflict(false)
    const targetVersion = acknowledgedVersion ?? draftBaseVersion
    try {
      const res = await api.publishGraphDraft(targetVersion, sanitizeDraftForAPI(draft))
      if (!mountedRef.current) return
      setPublishResult(res.publish)
      notify(
        `多子图拓扑 v${res.publish.config_version} 已原子发布：${res.publish.applied_nodes}/${res.publish.total_nodes} 个节点热生效！`,
        'success',
      )
      onPublished(res.publish, res.state)
    } catch (e: unknown) {
      if (!mountedRef.current) return
      const msg = (e as Error).message
      if (e instanceof APIError && e.status === 409) {
        setVersionConflict(true)
      }
      setError(msg)
      notify(`发布失败：${msg}`, 'error')
    } finally {
      if (mountedRef.current) setPublishing(false)
    }
  }

  const handleRefreshAfterConflict = async () => {
    if (loading || publishing || discarding) return
    setLoading(true)
    try {
      await Promise.resolve(onRefreshState?.())
      if (!mountedRef.current) return
      await loadPreview(true)
    } catch (e: unknown) {
      if (mountedRef.current) {
        setError((e as Error).message || '刷新线上版本失败')
        setLoading(false)
      }
    }
  }

  const handleDiscardConflictClick = async () => {
    if (!onDiscardConflict || discarding) return
    setDiscarding(true)
    setError('')
    try {
      await Promise.resolve(onDiscardConflict())
      if (!mountedRef.current) return
      onClose()
    } catch (e: unknown) {
      if (!mountedRef.current) return
      const msg = (e as Error).message || '丢弃冲突草稿失败'
      setError(msg)
      notify(`放弃草稿失败：${msg}`, 'error')
    } finally {
      if (mountedRef.current) setDiscarding(false)
    }
  }

  const handleBootstrap = async (edgeId: string) => {
    setBootstrappingId(edgeId)
    try {
      const res = await api.graphBootstrapEdge(edgeId)
      if (!mountedRef.current) return
      notify(`边 ${edgeId} 存量初始化完成（同步 ${res.tables_synced} 张表，共 ${res.applied_rows} 行）`, 'success')
    } catch (e: unknown) {
      if (!mountedRef.current) return
      notify(`边 ${edgeId} 初始化失败：${(e as Error).message}`, 'error')
    } finally {
      if (mountedRef.current) setBootstrappingId(null)
    }
  }

  const canPublish = Boolean(
    preview && preview.validation.valid && preview.diff.has_changes && !publishResult && !versionConflict,
  )

  const modalBusy = publishing || discarding || bootstrappingId !== null

  return (
    <Modal
      open={open}
      onClose={modalBusy ? () => {} : onClose}
      closeDisabled={modalBusy}
      width={680}
      title={
        <span style={{ display: 'inline-flex', alignItems: 'center', gap: 8 }}>
          <Rocket size={17} color="var(--cyan)" />
          <span>{publishResult ? `已发布配置 v${publishResult.config_version}` : '拓扑变更预览与原子发布'}</span>
        </span>
      }
      subtitle={
        preview
          ? `配置版本演进：v${preview.current_version} → v${preview.next_version}`
          : '先做静态图论校验与差异确认，再零停机广播至全图全部子图节点'
      }
      footer={
        publishResult ? (
          <button type="button" className="btn btn-primary" disabled={modalBusy} onClick={onClose}>
            完成并返回画布
          </button>
        ) : (
          <>
            <button type="button" className="btn" disabled={modalBusy} onClick={onClose}>
              取消
            </button>
            <button type="button" className="btn btn-primary" disabled={!canPublish || modalBusy} onClick={handlePublish}>
              {publishing ? <Spinner size={14} /> : <Rocket size={14} />}
              {publishing ? '原子发布热生效中...' : '确认原子发布'}
            </button>
          </>
        )
      }
    >
      {loading && (
        <div style={{ padding: 28, textAlign: 'center', color: 'var(--text-muted)' }}>
          <Spinner size={18} /> 正在计算全图差异与 Tarjan SCC 静态校验…
        </div>
      )}

      {error && (
        <div className="banner banner-danger" style={{ marginBottom: 12, flexDirection: 'column', alignItems: 'stretch', gap: 8 }}>
          <span>{error}</span>
          {versionConflict && (
            <>
              <span style={{ fontSize: 12, opacity: 0.9 }}>
                检测到其他管理员刚刚发布了新版本：点击「基于最新版本重新预览」将以当前草稿覆盖线上变更，或先放弃冲突草稿再重新编辑。
              </span>
              <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap' }}>
                <button type="button" className="btn btn-sm btn-primary" disabled={loading || modalBusy} onClick={handleRefreshAfterConflict}>
                  <RefreshCw size={12} /> 基于最新版本重新预览
                </button>
                {onDiscardConflict && (
                  <button
                    type="button"
                    className="btn btn-sm btn-danger"
                    disabled={loading || discarding}
                    onClick={() => void handleDiscardConflictClick()}
                  >
                    {discarding ? '放弃中...' : '放弃冲突草稿并重新加载'}
                  </button>
                )}
              </div>
            </>
          )}
        </div>
      )}

      {!loading && preview && !publishResult && (
        <div style={{ display: 'flex', flexDirection: 'column', gap: 14 }}>
          {preview.validation.valid ? (
            <div className="gs-pub-ok">
              <CheckCircle2 size={16} color="#34d399" />
              <span>静态图校验全部通过（无死循环、无非法双向脱敏、无不收敛环路策略）</span>
            </div>
          ) : (
            <div className="banner banner-danger" style={{ margin: 0, flexDirection: 'column', alignItems: 'stretch', gap: 6 }}>
              <div style={{ fontWeight: 700, display: 'flex', alignItems: 'center', gap: 6 }}>
                <AlertCircle size={15} />
                <span>存在 {preview.validation.errors?.length} 个阻断错误，无法发布：</span>
              </div>
              {(preview.validation.errors || []).map((err, i) => (
                <div key={i} style={{ fontSize: 12.5 }}>
                  • [{err.code}] {err.message}
                  {err.fix_hint ? `（建议：${err.fix_hint}）` : ''}
                </div>
              ))}
            </div>
          )}

          {(preview.validation.warnings?.length || 0) > 0 && (
            <div className="gs-pub-warn">
              <div style={{ fontWeight: 600, marginBottom: 4, display: 'flex', alignItems: 'center', gap: 6 }}>
                <AlertTriangle size={14} color="#fbbf24" /> {preview.validation.warnings!.length} 条风险提示（不阻断发布）：
              </div>
              {preview.validation.warnings!.map((w, i) => (
                <div key={i} style={{ fontSize: 12, marginTop: 3 }}>
                  • {w.message}
                </div>
              ))}
            </div>
          )}

          <div className="gs-section-card">
            <div className="gs-section-title">变更差异摘要 (Diff)</div>
            {!preview.diff.has_changes ? (
              <div style={{ fontSize: 12.5, color: 'var(--text-secondary)' }}>
                当前草稿与线上配置无差异，无需重复发布。
              </div>
            ) : preview.diff.layout_only ? (
              <div style={{ fontSize: 12.5, color: 'var(--text-secondary)' }}>
                仅画布坐标/分组微调，发布后不会重建任何数据库 CDC 触发器（零抖动）。
              </div>
            ) : (
              <div className="gs-diff-grid">
                <div>
                  <span className="gs-diff-label">新增节点</span>
                  <span className="badge badge-green">+{preview.diff.added_nodes?.length || 0}</span>
                  <div className="mono gs-diff-ids">{preview.diff.added_nodes?.join(', ') || '无'}</div>
                </div>
                <div>
                  <span className="gs-diff-label">修改/删除节点</span>
                  <span className="badge badge-blue">
                    ~{preview.diff.updated_nodes?.length || 0} / -{preview.diff.removed_nodes?.length || 0}
                  </span>
                  <div className="mono gs-diff-ids">
                    {[...(preview.diff.updated_nodes || []), ...(preview.diff.removed_nodes || []).map((x) => `-${x}`)].join(', ') || '无'}
                  </div>
                </div>
                <div>
                  <span className="gs-diff-label">新增连线</span>
                  <span className="badge badge-green">+{preview.diff.added_edges?.length || 0}</span>
                  <div className="mono gs-diff-ids">{preview.diff.added_edges?.join(', ') || '无'}</div>
                </div>
                <div>
                  <span className="gs-diff-label">修改/删除连线</span>
                  <span className="badge badge-blue">
                    ~{preview.diff.updated_edges?.length || 0} / -{preview.diff.removed_edges?.length || 0}
                  </span>
                  <div className="mono gs-diff-ids">
                    {[...(preview.diff.updated_edges || []), ...(preview.diff.removed_edges || []).map((x) => `-${x}`)].join(', ') || '无'}
                  </div>
                </div>
              </div>
            )}
          </div>
        </div>
      )}

      {publishResult && (
        <div style={{ display: 'flex', flexDirection: 'column', gap: 14 }}>
          <div className="gs-pub-ok">
            <CheckCircle2 size={16} color="#34d399" />
            <span>
              全图发布回执：v{publishResult.config_version} 已在 {publishResult.applied_nodes}/{publishResult.total_nodes} 个节点热生效
              {publishResult.failed_nodes > 0 ? `（${publishResult.failed_nodes} 个节点失败）` : ''}
            </span>
          </div>

          <div className="table-wrap" style={{ maxHeight: 240, overflowY: 'auto' }}>
            <table>
              <thead>
                <tr>
                  <th>节点</th>
                  <th>生效版本</th>
                  <th>回执状态</th>
                  <th>详情</th>
                </tr>
              </thead>
              <tbody>
                {(publishResult.nodes || []).map((n) => (
                  <tr key={n.node_id}>
                    <td className="cell-nowrap">
                      <strong>{n.node_name || n.node_id}</strong>{' '}
                      <span className="mono" style={{ fontSize: 11, opacity: 0.7 }}>{n.node_id}</span>
                    </td>
                    <td className="mono cell-nowrap">v{n.active_version || '-'}</td>
                    <td className="cell-nowrap">
                      <span className={`badge ${n.status === 'applied' ? 'badge-green' : n.status === 'offline' ? 'badge-slate' : 'badge-red'}`}>
                        {n.status === 'applied' ? '已生效' : n.status === 'offline' ? '离线待同步' : n.status}
                      </span>
                    </td>
                    <td style={{ fontSize: 12, color: 'var(--text-muted)' }}>{n.error || 'CDC 与边调度已热更新'}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>

          {(preview?.bootstrap_recommended?.length || 0) > 0 && (
            <div className="gs-section-card">
              <div className="gs-section-title">新建同步边存量初始化（可选一键对齐历史数据）</div>
              <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap', marginTop: 8 }}>
                {preview!.bootstrap_recommended!.map((eid) => (
                  <button
                    key={eid}
                    type="button"
                    className="btn btn-sm"
                    disabled={bootstrappingId !== null}
                    onClick={() => handleBootstrap(eid)}
                  >
                    {bootstrappingId === eid ? <Spinner size={12} /> : <Database size={12} />} 初始化边 {eid}
                  </button>
                ))}
              </div>
            </div>
          )}
        </div>
      )}
    </Modal>
  )
}
