import React, { useEffect, useState } from 'react'
import { Plus, Power, RefreshCw, Save, Server, Trash2 } from 'lucide-react'
import { api, TopologyNode } from '../api/client'
import {
  captureLabel,
  driverLabel,
  levelBadgeClass,
  levelLabel,
  ToastType,
  transportLabel,
} from '../utils/labels'

interface Props {
  onRefresh: () => void
  notify: (msg: string, type?: ToastType) => void
}

export const NodesPage: React.FC<Props> = ({ onRefresh, notify }) => {
  const [nodes, setNodes] = useState<TopologyNode[]>([])
  const [editing, setEditing] = useState<TopologyNode | null>(null)
  const [newNode, setNewNode] = useState({
    id: '',
    name: '',
    role: 'station',
    parent_id: '',
    endpoint: '',
    transport_mode: 'direct_push_pull' as TopologyNode['transport_mode'],
    allow_direct_failover: true,
    driver: 'mysql',
    capture_mode: 'trigger_outbox' as 'trigger_outbox' | 'mysql_binlog' | 'watermark_poll',
  })
  const [busy, setBusy] = useState(false)

  const load = async () => {
    const res = await api.listNodes()
    const list = res.nodes || []
    setNodes(list)
    setNewNode((prev) => {
      if (prev.parent_id && list.some((n) => n.id === prev.parent_id)) {
        return prev
      }
      return { ...prev, parent_id: list[0]?.id || '' }
    })
  }

  useEffect(() => {
    load().catch(() => {})
  }, [])

  const handleAdd = async (e: React.FormEvent) => {
    e.preventDefault()
    setBusy(true)
    try {
      await api.addNode({
        id: newNode.id.trim(),
        name: newNode.name.trim(),
        role: newNode.role.trim() || 'station',
        parent_id: newNode.parent_id,
        endpoint: newNode.endpoint.trim(),
        transport_mode: newNode.transport_mode,
        allow_direct_failover: newNode.allow_direct_failover,
        db: { driver: newNode.driver, capture_mode: newNode.capture_mode },
      })
      notify(`节点「${newNode.name.trim()}」已挂载至集群拓扑并持久化，最新配置已自动推送至全网在线节点！`, 'success')
      setNewNode((prev) => ({ ...prev, id: '', name: '', endpoint: '' }))
      await load()
      onRefresh()
    } catch (err: unknown) {
      notify(`添加失败：${(err as Error).message}`, 'error')
    } finally {
      setBusy(false)
    }
  }

  const handleSaveEdit = async () => {
    if (!editing) return
    setBusy(true)
    try {
      await api.updateNode(editing.id, editing)
      notify(`节点「${editing.name}」配置已保存并热分发至全网在线节点！`, 'success')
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
    try {
      const res = await api.syncConfig()
      const errKeys = Object.keys(res.errors || {})
      if (errKeys.length === 0) {
        notify(`最新集群配置 v${res.config_version} 已全部同步至所有下级节点！`, 'success')
      } else {
        notify(
          `配置 v${res.config_version} 已下发，以下节点暂未响应（待其启动后可再次推送）：${errKeys.join('、')}`,
          'warning',
        )
      }
      onRefresh()
    } catch (err: unknown) {
      notify(`下发配置失败：${(err as Error).message}`, 'error')
    } finally {
      setBusy(false)
    }
  }

  const handleDelete = async (n: TopologyNode) => {
    if (
      !window.confirm(
        `确定要从同步拓扑中移除叶子节点「${n.name}（${n.id}）」吗？\n\n移除后该服务器将不再参与同步（不会删除该服务器原有业务表数据）。`,
      )
    ) {
      return
    }
    setBusy(true)
    try {
      await api.deleteNode(n.id)
      notify(`节点「${n.name}」已从拓扑中安全移除并同步至全网`, 'success')
      await load()
      onRefresh()
    } catch (err: unknown) {
      notify(`移除失败：${(err as Error).message}`, 'error')
    } finally {
      setBusy(false)
    }
  }

  const handleToggle = async (n: TopologyNode) => {
    const tip = n.online
      ? `确定要暂停节点「${n.name}」的同步状态（设为离线）吗？`
      : `确定要恢复节点「${n.name}」为在线状态吗？`
    if (!window.confirm(tip)) return

    setBusy(true)
    try {
      await api.toggleNode(n.id, !n.online)
      notify(`节点「${n.name}」已切换为${!n.online ? '在线运行' : '暂停（离线）'}`, !n.online ? 'success' : 'warning')
      await load()
      onRefresh()
    } catch (err: unknown) {
      notify(`操作失败：${(err as Error).message}`, 'error')
    } finally {
      setBusy(false)
    }
  }

  return (
    <div>
      <div className="page-tip">
        <strong>使用说明：</strong>
        接入一台新服务器只需两步：① 先在目标服务器上通过 Ferry 启动 <code>treesync-node</code>（配置本机 MySQL 与相同集群密钥）；② 在下方表单填写该节点的访问地址并挂载。页面上的修改会自动写入数据库，重启服务不会丢失。
      </div>

      {/* Add Dynamic N-Level Node */}
      <div className="card">
        <div className="card-header">
          <div className="card-title">
            <Plus size={17} color="#2563eb" />
            <span>新增下级节点（支持分公司、正式站、临时站及任意多级子站）</span>
          </div>
        </div>
        <div className="card-body">
          <form onSubmit={handleAdd}>
            <div className="form-grid">
              <div className="field">
                <label>节点唯一标识（英文/数字）</label>
                <input
                  className="input"
                  placeholder="例如：branch-north 或 station-n1"
                  value={newNode.id}
                  onChange={(e) => setNewNode({ ...newNode, id: e.target.value })}
                  required
                />
              </div>
              <div className="field">
                <label>节点显示名称</label>
                <input
                  className="input"
                  placeholder="例如：华北分公司 (10.10.2.21)"
                  value={newNode.name}
                  onChange={(e) => setNewNode({ ...newNode, name: e.target.value })}
                  required
                />
              </div>
              <div className="field">
                <label>节点层级角色</label>
                <select
                  className="select"
                  value={newNode.role}
                  onChange={(e) => setNewNode({ ...newNode, role: e.target.value })}
                >
                  <option value="branch">分公司级</option>
                  <option value="station">站级</option>
                  <option value="sub_station">站下属子级（3 级及以下）</option>
                </select>
              </div>
              <div className="field">
                <label>归属上级节点</label>
                <select
                  className="select"
                  value={newNode.parent_id}
                  onChange={(e) => setNewNode({ ...newNode, parent_id: e.target.value })}
                  required
                >
                  {nodes.map((n) => (
                    <option key={n.id} value={n.id}>
                      {levelLabel(n.level)} · {n.name}
                    </option>
                  ))}
                </select>
              </div>
              <div className="field">
                <label>节点访问地址（数据面端口）</label>
                <input
                  className="input"
                  placeholder="http://10.10.2.21:27310"
                  value={newNode.endpoint}
                  onChange={(e) => setNewNode({ ...newNode, endpoint: e.target.value })}
                  required
                />
              </div>
              <div className="field">
                <label>与上级的通信方式</label>
                <select
                  className="select"
                  value={newNode.transport_mode}
                  onChange={(e) =>
                    setNewNode({ ...newNode, transport_mode: e.target.value as TopologyNode['transport_mode'] })
                  }
                >
                  <option value="reverse_ws_tunnel">上级反拨隧道（推荐·免跳板低延迟）</option>
                  <option value="parent_pull_push">上级定时拉推（免跳板机）</option>
                  <option value="direct_push_pull">上下级双向直连（分公司与站级常用）</option>
                  <option value="ssh_bastion">SSH 跳板机隧道</option>
                </select>
              </div>
              <div className="field">
                <label>数据库类型</label>
                <select
                  className="select"
                  value={newNode.driver}
                  onChange={(e) => setNewNode({ ...newNode, driver: e.target.value })}
                >
                  <option value="mysql">MySQL（推荐生产）</option>
                  <option value="sqlite">SQLite（轻量本地库）</option>
                </select>
              </div>
              <div className="field">
                <label>数据变更捕获方式</label>
                <select
                  className="select"
                  value={newNode.capture_mode}
                  onChange={(e) =>
                    setNewNode({
                      ...newNode,
                      capture_mode: e.target.value as 'trigger_outbox' | 'mysql_binlog' | 'watermark_poll',
                    })
                  }
                >
                  <option value="trigger_outbox">触发器实时捕获（默认·零侵入）</option>
                  <option value="mysql_binlog">MySQL 日志流捕获</option>
                  <option value="watermark_poll">时间戳轮询兜底</option>
                </select>
              </div>
            </div>
            <div style={{ marginTop: 14, display: 'flex', alignItems: 'center', justifyContent: 'space-between', flexWrap: 'wrap', gap: 10 }}>
              <label style={{ display: 'inline-flex', alignItems: 'center', gap: 6, fontSize: 13 }}>
                <input
                  type="checkbox"
                  checked={newNode.allow_direct_failover}
                  onChange={(e) => setNewNode({ ...newNode, allow_direct_failover: e.target.checked })}
                />
                允许上级越级直连容灾旁路（当直接上级如分公司宕机时，由集团直接接管同步）
              </label>
              <button className="btn btn-primary" type="submit" disabled={busy}>
                <Plus size={14} /> 挂载节点并同步配置至全网
              </button>
            </div>
          </form>
        </div>
      </div>

      {/* Existing Nodes Table */}
      <div className="card">
        <div className="card-header">
          <div className="card-title">
            <Server size={17} color="#7c3aed" />
            <span>已接入节点清单 ({nodes.length} 台)</span>
          </div>
          <button className="btn btn-sm" disabled={busy} onClick={handleSyncConfigAll}>
            <RefreshCw size={13} /> 一键推送最新配置至所有下级
          </button>
        </div>
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>层级与名称</th>
                <th>节点访问地址</th>
                <th>与上级通信方式</th>
                <th>数据库与捕获方式</th>
                <th>容灾旁路</th>
                <th>运行状态</th>
                <th>操作</th>
              </tr>
            </thead>
            <tbody>
              {nodes.map((n) => (
                <tr key={n.id}>
                  <td>
                    <div style={{ paddingLeft: n.level * 18, display: 'flex', alignItems: 'center', gap: 8 }}>
                      {n.level > 0 && <span style={{ color: '#94a3b8' }}>└</span>}
                      <span className={`badge ${levelBadgeClass(n.level)}`}>{levelLabel(n.level)}</span>
                      <div>
                        <div style={{ fontWeight: 600 }}>{n.name}</div>
                        <div className="mono" style={{ fontSize: 11, color: '#64748b' }}>
                          标识：{n.id}
                        </div>
                      </div>
                    </div>
                  </td>
                  <td className="mono" style={{ fontSize: 12, color: '#0f172a' }}>
                    {n.endpoint || '-'}
                  </td>
                  <td>
                    <span className="badge badge-purple">{transportLabel(n.transport_mode, true)}</span>
                    {n.bastion?.enabled && (
                      <div className="mono" style={{ fontSize: 11, color: '#0891b2', marginTop: 2 }}>
                        跳板机：{n.bastion.host}:{n.bastion.port}
                      </div>
                    )}
                  </td>
                  <td style={{ fontSize: 12.5 }}>
                    <div>{driverLabel(n.db.driver)}</div>
                    <div style={{ fontSize: 11.5, color: '#64748b' }}>{captureLabel(n.db.capture_mode)}</div>
                  </td>
                  <td>
                    {n.allow_direct_failover ? (
                      <span className="badge badge-green">已开启</span>
                    ) : (
                      <span className="badge badge-slate">未开启</span>
                    )}
                  </td>
                  <td>
                    <span className={`badge ${n.online ? 'badge-green' : 'badge-red'}`}>
                      {n.online ? '在线运行' : '已暂停'}
                    </span>
                  </td>
                  <td>
                    <div style={{ display: 'flex', gap: 6 }}>
                      <button className="btn btn-sm" onClick={() => setEditing({ ...n, db: { ...n.db } })}>
                        编辑
                      </button>
                      {n.level > 0 && (
                        <>
                          <button
                            className={`btn btn-sm ${n.online ? 'btn-warning' : 'btn-success'}`}
                            disabled={busy}
                            onClick={() => handleToggle(n)}
                          >
                            <Power size={12} /> {n.online ? '暂停' : '恢复'}
                          </button>
                          <button
                            className="btn btn-sm btn-danger"
                            disabled={busy}
                            onClick={() => handleDelete(n)}
                          >
                            <Trash2 size={12} /> 移除
                          </button>
                        </>
                      )}
                    </div>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>

      {/* Edit Node Panel */}
      {editing && (
        <div className="card" style={{ borderColor: '#2563eb' }}>
          <div className="card-header">
            <div className="card-title">编辑节点配置：{editing.name}（{editing.id}）</div>
            <button className="btn btn-sm" onClick={() => setEditing(null)}>
              取消
            </button>
          </div>
          <div className="card-body">
            <div className="form-grid">
              <div className="field">
                <label>节点显示名称</label>
                <input
                  className="input"
                  value={editing.name}
                  onChange={(e) => setEditing({ ...editing, name: e.target.value })}
                />
              </div>
              <div className="field">
                <label>节点访问地址</label>
                <input
                  className="input"
                  placeholder="http://10.10.2.21:27310"
                  value={editing.endpoint || ''}
                  onChange={(e) => setEditing({ ...editing, endpoint: e.target.value })}
                />
              </div>
              <div className="field">
                <label>与上级的通信方式</label>
                <select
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
                </select>
              </div>
              <div className="field">
                <label>数据库类型与变更捕获方式</label>
                <div style={{ display: 'flex', gap: 6 }}>
                  <select
                    className="select"
                    style={{ width: 120 }}
                    value={editing.db?.driver || 'mysql'}
                    onChange={(e) => setEditing({ ...editing, db: { ...editing.db, driver: e.target.value } })}
                  >
                    <option value="mysql">MySQL</option>
                    <option value="sqlite">SQLite</option>
                  </select>
                  <select
                    className="select"
                    style={{ flex: 1 }}
                    value={editing.db?.capture_mode || 'trigger_outbox'}
                    onChange={(e) =>
                      setEditing({
                        ...editing,
                        db: {
                          ...editing.db,
                          capture_mode: e.target.value as 'trigger_outbox' | 'mysql_binlog' | 'watermark_poll',
                        },
                      })
                    }
                  >
                    <option value="trigger_outbox">触发器实时捕获</option>
                    <option value="mysql_binlog">MySQL 日志流捕获</option>
                    <option value="watermark_poll">时间戳轮询兜底</option>
                  </select>
                </div>
              </div>
              <div className="field">
                <label>SSH 跳板机地址（仅选“SSH 跳板机隧道”时填写）</label>
                <input
                  className="input"
                  placeholder="例如：10.10.1.5"
                  value={editing.bastion?.host || ''}
                  onChange={(e) =>
                    setEditing({
                      ...editing,
                      bastion: {
                        ...editing.bastion,
                        enabled: e.target.value.length > 0,
                        host: e.target.value,
                        port: editing.bastion?.port || 22,
                      },
                    })
                  }
                />
              </div>
              <div className="field">
                <label>跳板机端口 / 登录账号</label>
                <div style={{ display: 'flex', gap: 6 }}>
                  <input
                    className="input"
                    style={{ width: 84 }}
                    type="number"
                    value={editing.bastion?.port || 22}
                    onChange={(e) =>
                      setEditing({
                        ...editing,
                        bastion: { ...editing.bastion, port: Number(e.target.value) },
                      })
                    }
                  />
                  <input
                    className="input"
                    style={{ flex: 1 }}
                    placeholder="SSH 用户名"
                    value={editing.bastion?.username || ''}
                    onChange={(e) =>
                      setEditing({
                        ...editing,
                        bastion: { ...editing.bastion, username: e.target.value },
                      })
                    }
                  />
                </div>
              </div>
            </div>
            <div style={{ marginTop: 14, display: 'flex', justifyContent: 'space-between', alignItems: 'center', flexWrap: 'wrap', gap: 10 }}>
              <label style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
                <input
                  type="checkbox"
                  checked={editing.allow_direct_failover}
                  onChange={(e) => setEditing({ ...editing, allow_direct_failover: e.target.checked })}
                />
                允许集团直连容灾旁路
              </label>
              <button className="btn btn-primary" disabled={busy} onClick={handleSaveEdit}>
                <Save size={14} /> 保存并热同步至全网
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  )
}
