import React, { useEffect, useState } from 'react'
import {
  Activity,
  AlertTriangle,
  ArrowRight,
  CheckCircle2,
  ChevronDown,
  ChevronUp,
  Compass,
  Network,
  Power,
  RefreshCw,
  Server,
  Shield,
} from 'lucide-react'
import { api, ClusterOverview, NetworkCell, NodeRuntimeStats, TopologyNode } from '../api/client'
import { TopologyGraph } from '../components/TopologyGraph'
import {
  captureLabel,
  formatHLCString,
  levelBadgeClass,
  levelLabel,
  ToastType,
  transportLabel,
} from '../utils/labels'

interface Props {
  overview: ClusterOverview | null
  onRefresh: () => void
  notify: (msg: string, type?: ToastType) => void
  onNavigate?: (tab: string) => void
}

const GUIDE_STORAGE_KEY = 'treesync_hide_quickstart_guide'

export const OverviewPage: React.FC<Props> = ({ overview, onRefresh, notify, onNavigate }) => {
  const [selectedId, setSelectedId] = useState<string | null>(null)
  const [matrix, setMatrix] = useState<{ nodes: TopologyNode[]; matrix: NetworkCell[] } | null>(null)
  const [busy, setBusy] = useState(false)
  const [guideOpen, setGuideOpen] = useState(() => {
    try {
      return localStorage.getItem(GUIDE_STORAGE_KEY) !== '1'
    } catch {
      return true
    }
  })

  useEffect(() => {
    api.networkMatrix().then(setMatrix).catch(() => {})
  }, [overview?.config_version])

  const toggleGuide = () => {
    const next = !guideOpen
    setGuideOpen(next)
    try {
      localStorage.setItem(GUIDE_STORAGE_KEY, next ? '0' : '1')
    } catch {
      // ignore storage errors
    }
  }

  const selectedNode: NodeRuntimeStats | undefined =
    overview?.nodes.find((n) => n.node_id === selectedId) || overview?.nodes[0]

  const handleToggle = async (n: NodeRuntimeStats) => {
    const actionText = n.online
      ? `确定要暂停节点「${n.name}」的同步（设为离线）吗？\n\n如果是分公司节点，暂停后集团将自动启用直连容灾旁路接管其下属站级同步。`
      : `确定要恢复节点「${n.name}」上线吗？恢复后系统会自动补齐断网期间的增量变更。`
    if (!window.confirm(actionText)) return

    setBusy(true)
    try {
      await api.toggleNode(n.node_id, !n.online)
      notify(
        !n.online
          ? `节点「${n.name}」已恢复上线，系统正在自动补齐断网期间的增量数据！`
          : `节点「${n.name}」已暂停同步（离线状态）。若为分公司节点，集团已自动启用直连容灾旁路。`,
        !n.online ? 'success' : 'warning',
      )
      onRefresh()
    } catch (e: unknown) {
      notify(`操作失败：${(e as Error).message}`, 'error')
    } finally {
      setBusy(false)
    }
  }

  const cellMap = new Map<string, NetworkCell>()
  matrix?.matrix.forEach((c) => cellMap.set(`${c.from_id}|${c.to_id}`, c))

  return (
    <div>
      {overview?.failover_active && (
        <div className="banner banner-warning">
          <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
            <AlertTriangle size={18} />
            <strong>容灾旁路已激活：</strong>
            检测到中间层（分公司）离线，集团节点已利用直连网络自动接管其下属站级同步，恢复上线后将自动补齐分公司数据！
          </div>
        </div>
      )}

      {/* Collapsible 4-Step Quick Start Guide */}
      <div className="card">
        <div className="card-header" style={{ cursor: 'pointer' }} onClick={toggleGuide}>
          <div className="card-title">
            <Compass size={17} color="#2563eb" />
            <span>快速上手：4 步接入新服务器与同步业务表</span>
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
            <div className="guide-grid">
              <div className="guide-step">
                <div>
                  <div className="guide-step-title">
                    <span className="guide-step-num">1</span>
                    <span>部署下级同步服务</span>
                  </div>
                  <div className="guide-step-desc" style={{ marginTop: 6 }}>
                    在目标分公司或站级服务器上通过 Ferry 启动 <code>treesync-node</code>，配置好本机 MySQL 连接与相同集群密钥。
                  </div>
                </div>
                <span style={{ fontSize: 11.5, color: '#64748b' }}>默认监听数据面端口：27310</span>
              </div>

              <div className="guide-step">
                <div>
                  <div className="guide-step-title">
                    <span className="guide-step-num">2</span>
                    <span>登记节点与链路模式</span>
                  </div>
                  <div className="guide-step-desc" style={{ marginTop: 6 }}>
                    填写新服务器名称、上级节点与访问地址（如 <code>http://IP:27310</code>），保存后自动下发全网并持久化。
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
                    <span>配置要同步的业务表</span>
                  </div>
                  <div className="guide-step-desc" style={{ marginTop: 6 }}>
                    选择需要同步的表，设置按归属路由（如 <code>site_id</code> 映射各站）或全树广播、列排除、行过滤与冲突策略。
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
                    <span>实时验证与一致巡检</span>
                  </div>
                  <div className="guide-step-desc" style={{ marginTop: 6 }}>
                    在多节点数据台同时查看各库实时数据，或在一致性对账页一键校验多台服务器数据是否 100% 一致。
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
          </div>
        )}
      </div>

      {/* KPI Cards */}
      <div className="kpi-grid">
        <div className="kpi-card">
          <div className="kpi-label">
            <span>在线节点 / 总节点</span>
            <Server size={16} color="#2563eb" />
          </div>
          <div className="kpi-value">
            {overview?.online_nodes ?? 0} / {overview?.total_nodes ?? 0}
          </div>
          <div className="kpi-sub">支持无限多级树形动态扩展</div>
        </div>

        <div className="kpi-card">
          <div className="kpi-label">
            <span>累计成功同步事件</span>
            <Activity size={16} color="#059669" />
          </div>
          <div className="kpi-value">{overview?.total_applied ?? 0}</div>
          <div className="kpi-sub">累计捕获变更记录：{overview?.total_outbox ?? 0} 条</div>
        </div>

        <div className="kpi-card">
          <div className="kpi-label">
            <span>当前配置版本</span>
            <CheckCircle2 size={16} color="#7c3aed" />
          </div>
          <div className="kpi-value">v{overview?.config_version ?? 1}</div>
          <div className="kpi-sub">修改即热生效，重启自动保留</div>
        </div>

        <div className="kpi-card">
          <div className="kpi-label">
            <span>待人工处理冲突</span>
            <AlertTriangle size={16} color={(overview?.pending_conflicts ?? 0) > 0 ? '#d97706' : '#64748b'} />
          </div>
          <div className="kpi-value" style={{ color: (overview?.pending_conflicts ?? 0) > 0 ? '#d97706' : undefined }}>
            {overview?.pending_conflicts ?? 0}
          </div>
          <div className="kpi-sub">支持 5 种自动/人工冲突策略</div>
        </div>

        <div className="kpi-card">
          <div className="kpi-label">
            <span>异常重试队列</span>
            <Shield size={16} color={(overview?.pending_dlq ?? 0) > 0 ? '#dc2626' : '#64748b'} />
          </div>
          <div className="kpi-value" style={{ color: (overview?.pending_dlq ?? 0) > 0 ? '#dc2626' : undefined }}>
            {overview?.pending_dlq ?? 0}
          </div>
          <div className="kpi-sub">异常单条隔离，不阻塞正常业务表</div>
        </div>
      </div>

      {/* Topology Canvas & Inspector */}
      <div className="card">
        <div className="card-header">
          <div className="card-title">
            <Network size={17} color="#2563eb" />
            <span>多级树形实时同步拓扑图（点击任意节点查看运行详情）</span>
          </div>
          <button className="btn btn-sm" onClick={onRefresh}>
            <RefreshCw size={13} /> 刷新拓扑
          </button>
        </div>
        <div className="card-body">
          {overview && (
            <TopologyGraph
              nodes={overview.nodes}
              links={overview.links}
              selectedId={selectedNode?.node_id ?? null}
              onSelect={(n) => setSelectedId(n.node_id)}
            />
          )}

          {selectedNode && (
            <div
              style={{
                marginTop: 16,
                padding: 14,
                background: '#f8fafc',
                border: '1px solid #e2e8f0',
                borderRadius: 8,
                display: 'flex',
                alignItems: 'center',
                justifyContent: 'space-between',
                flexWrap: 'wrap',
                gap: 14,
              }}
            >
              <div>
                <div style={{ display: 'flex', alignItems: 'center', gap: 8, marginBottom: 6, flexWrap: 'wrap' }}>
                  <strong>{selectedNode.name}</strong>
                  <span className={`badge ${levelBadgeClass(selectedNode.level)}`}>{levelLabel(selectedNode.level)}</span>
                  <span className={`badge ${selectedNode.online ? 'badge-green' : 'badge-red'}`}>
                    {selectedNode.online ? '在线运行' : '已暂停 / 离线'}
                  </span>
                  {selectedNode.failover_active && <span className="badge badge-amber">集团直连容灾旁路中</span>}
                </div>
                <div style={{ color: '#475569', fontSize: 12.5, display: 'flex', gap: 14, flexWrap: 'wrap' }}>
                  <span>
                    节点标识：<code className="mono">{selectedNode.node_id}</code>
                  </span>
                  <span>
                    访问地址：<code className="mono">{selectedNode.endpoint || '-'}</code>
                  </span>
                  <span>变更捕获：{captureLabel(selectedNode.capture_mode)}</span>
                  <span>链路模式：{transportLabel(selectedNode.transport_mode)}</span>
                  <span title={selectedNode.hlc || ''}>最近同步时间：{formatHLCString(selectedNode.hlc)}</span>
                </div>
              </div>
              {selectedNode.level > 0 && (
                <button
                  className={`btn btn-sm ${selectedNode.online ? 'btn-danger' : 'btn-success'}`}
                  disabled={busy}
                  onClick={() => handleToggle(selectedNode)}
                >
                  <Power size={13} />
                  {selectedNode.online ? '暂停该节点同步（设为离线）' : '恢复节点上线并自动补齐'}
                </button>
              )}
            </div>
          )}
        </div>
      </div>

      {/* Asymmetric Network Reachability Matrix */}
      {matrix && (
        <div className="card">
          <div className="card-header">
            <div className="card-title">
              <Shield size={17} color="#059669" />
              <span>跨级网络连通性策略矩阵（传输层自动适配）</span>
            </div>
            <span style={{ fontSize: 12, color: '#64748b' }}>
              行 = 发起连接方，列 = 被连接目标方 — 通过“上级反拨隧道 / 上级定时拉推”自动绕开站级无法直连集团的限制
            </span>
          </div>
          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>发起方 \ 目标方</th>
                  {matrix.nodes.map((n) => (
                    <th key={n.id} title={n.id}>
                      <div>{n.name}</div>
                      <div style={{ fontSize: 11, fontWeight: 400, color: '#64748b' }}>{levelLabel(n.level)}</div>
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {matrix.nodes.map((row) => (
                  <tr key={row.id}>
                    <td style={{ fontWeight: 600 }} title={row.id}>
                      <div>{row.name}</div>
                      <div style={{ fontSize: 11, fontWeight: 400, color: '#64748b' }}>{levelLabel(row.level)}</div>
                    </td>
                    {matrix.nodes.map((col) => {
                      const c = cellMap.get(`${row.id}|${col.id}`)
                      if (!c) return <td key={col.id}>-</td>
                      if (row.id === col.id) {
                        return (
                          <td key={col.id}>
                            <span className="badge badge-slate">本机</span>
                          </td>
                        )
                      }
                      if (c.allowed && !c.require_bastion) {
                        return (
                          <td key={col.id} title={c.reason}>
                            <span className="badge badge-green">直连可达</span>
                          </td>
                        )
                      }
                      if (c.allowed && c.require_bastion) {
                        return (
                          <td key={col.id} title={c.reason}>
                            <span className="badge badge-amber">需经跳板机</span>
                          </td>
                        )
                      }
                      return (
                        <td key={col.id} title={c.reason}>
                          <span className="badge badge-red">防火墙阻断</span>
                        </td>
                      )
                    })}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}
    </div>
  )
}
