import React, { useEffect, useMemo, useRef, useState } from 'react'
import { FolderKanban, Plus, Shield, Trash2 } from 'lucide-react'
import { GraphNode, SubgraphGroup, ZonePolicy } from '../../api/client'
import { Modal } from '../Modal'
import { SUBGRAPH_PALETTE } from './layoutUtils'

interface EditableZonePolicy extends ZonePolicy {
  _uid: string
}

interface Props {
  open: boolean
  groups: Record<string, SubgraphGroup>
  zonePolicies: ZonePolicy[]
  nodes: Record<string, GraphNode>
  editMode: boolean
  onClose: () => void
  onSave: (nextGroups: Record<string, SubgraphGroup>, nextPolicies: ZonePolicy[]) => void
}

export const GraphPolicyGroupsModal: React.FC<Props> = ({
  open,
  groups,
  zonePolicies,
  nodes,
  editMode,
  onClose,
  onSave,
}) => {
  const [tab, setTab] = useState<'groups' | 'zones'>('groups')
  const [groupList, setGroupList] = useState<SubgraphGroup[]>([])
  const [policies, setPolicies] = useState<EditableZonePolicy[]>([])
  const [error, setError] = useState('')
  const nextPolicyUidRef = useRef(1)

  const allocPolicyUid = () => {
    const id = `zp-${nextPolicyUidRef.current}`
    nextPolicyUidRef.current += 1
    return id
  }

  // Key strictly on [open] so 3.5s background overview refreshes never wipe unsaved edits
  useEffect(() => {
    if (!open) return
    setGroupList(JSON.parse(JSON.stringify(Object.values(groups || {}))) as SubgraphGroup[])
    const cloned = JSON.parse(JSON.stringify(zonePolicies || [])) as ZonePolicy[]
    setPolicies(cloned.map((p) => ({ ...p, _uid: allocPolicyUid() })))
    setError('')
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [open])

  const knownZones = useMemo(() => {
    const s = new Set<string>()
    for (const n of Object.values(nodes || {})) {
      if (n.network_zone?.trim()) s.add(n.network_zone.trim())
    }
    return Array.from(s).sort()
  }, [nodes])

  const memberCountByGroup = useMemo(() => {
    const m = new Map<string, number>()
    for (const n of Object.values(nodes || {})) {
      if (n.group_id) m.set(n.group_id, (m.get(n.group_id) || 0) + 1)
    }
    return m
  }, [nodes])

  const addGroup = () => {
    setError('')
    setGroupList((prev) => {
      const existing = new Set(prev.map((g) => g.id))
      let seq = prev.length + 1
      let id = `sg-group-${seq}`
      while (existing.has(id)) {
        seq += 1
        id = `sg-group-${seq}`
      }
      return [
        ...prev,
        {
          id,
          name: `业务子图 ${seq}`,
          color: SUBGRAPH_PALETTE[prev.length % SUBGRAPH_PALETTE.length],
          description: '',
        },
      ]
    })
  }

  const addPolicy = () => {
    setError('')
    setPolicies((prev) => [
      ...prev,
      {
        _uid: allocPolicyUid(),
        from_zone: knownZones[0] || 'biz',
        to_zone: knownZones[1] || 'hq',
        allowed: false,
        require_bastion: false,
        reason: '跨隔离区禁止主动直连（需反拨或 SSH 跳板机）',
      },
    ])
  }

  const handleConfirm = () => {
    setError('')
    const map: Record<string, SubgraphGroup> = {}
    for (const g of groupList) {
      const id = (g.id || '').trim()
      if (!id) {
        setTab('groups')
        setError('存在空 ID 的子图分组，请补充或删除后再保存')
        return
      }
      if (map[id]) {
        setTab('groups')
        setError(`存在重复的子图分组 ID「${id}」，请保证分组 ID 唯一`)
        return
      }
      map[id] = {
        ...g,
        id,
        name: (g.name || '').trim() || id,
      }
    }
    const cleanPolicies: ZonePolicy[] = []
    const seenPairs = new Set<string>()
    for (let i = 0; i < policies.length; i++) {
      const p = policies[i]
      const from = (p.from_zone || '').trim()
      const to = (p.to_zone || '').trim()
      if (!from || !to) {
        setTab('zones')
        setError(`第 ${i + 1} 条跨区策略缺少发起拨号区或目标被连区，请补全或删除该策略后再保存`)
        return
      }
      const pairKey = `${from}\u0000${to}`
      if (seenPairs.has(pairKey)) {
        setTab('zones')
        setError(`存在重复的跨区策略「${from} → ${to}」，请合并或删除重复项后再保存`)
        return
      }
      seenPairs.add(pairKey)
      const { _uid: _ignoredUid, ...restPolicy } = p
      void _ignoredUid
      cleanPolicies.push({
        ...restPolicy,
        from_zone: from,
        to_zone: to,
        reason: p.reason?.trim() || undefined,
      })
    }
    onSave(map, cleanPolicies)
    onClose()
  }

  return (
    <Modal
      open={open}
      onClose={onClose}
      width={860}
      title={
        <span style={{ display: 'inline-flex', alignItems: 'center', gap: 8 }}>
          <Shield size={17} color="var(--cyan)" />
          <span>子图分组与跨区防火墙策略管理</span>
        </span>
      }
      subtitle="管理业务子图分组视觉标签与网络隔离区 (Network Zone) 之间的显式访问控制策略"
      footer={
        <>
          <button type="button" className="btn" onClick={onClose}>
            {editMode ? '取消' : '关闭'}
          </button>
          {editMode && (
            <button type="button" className="btn btn-primary" onClick={handleConfirm}>
              保存到画布草稿
            </button>
          )}
        </>
      }
    >
      <datalist id="gs-known-zones-list">
        {knownZones.map((z) => (
          <option key={z} value={z} />
        ))}
      </datalist>

      {error && (
        <div className="banner banner-danger" style={{ marginBottom: 10 }}>
          <span>{error}</span>
        </div>
      )}

      <div className="gs-drawer-tabs">
        <button
          type="button"
          className={`gs-tab-btn ${tab === 'groups' ? 'active' : ''}`}
          onClick={() => setTab('groups')}
        >
          <FolderKanban size={14} /> 业务子图分组 ({groupList.length})
        </button>
        <button
          type="button"
          className={`gs-tab-btn ${tab === 'zones' ? 'active' : ''}`}
          onClick={() => setTab('zones')}
        >
          <Shield size={14} /> 网络隔离区策略 ({policies.length})
        </button>
      </div>

      {tab === 'groups' && (
        <div style={{ display: 'flex', flexDirection: 'column', gap: 10 }}>
          <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
            <span style={{ fontSize: 12.5, color: 'var(--text-secondary)' }}>
              删除分组后，成员节点将自动恢复按图连通分量识别，不会删除节点。
            </span>
            {editMode && (
              <button type="button" className="btn btn-sm btn-primary" onClick={addGroup}>
                <Plus size={12} /> 新建子图分组
              </button>
            )}
          </div>

          {groupList.length === 0 ? (
            <div className="gs-empty-box">暂无自定义业务子图分组（画布将按连通分量自动划分）</div>
          ) : (
            <div className="gs-policy-scroll">
              {groupList.map((g, idx) => (
                <div key={g.id || idx} className="gs-rule-card" style={{ padding: 12 }}>
                  <div style={{ display: 'flex', gap: 10, alignItems: 'center', flexWrap: 'wrap' }}>
                    <input
                      className="gs-color-input"
                      type="color"
                      disabled={!editMode}
                      value={g.color || SUBGRAPH_PALETTE[idx % SUBGRAPH_PALETTE.length]}
                      onChange={(e) =>
                        setGroupList((prev) => prev.map((it, i) => (i === idx ? { ...it, color: e.target.value } : it)))
                      }
                    />
                    <input
                      className="input"
                      disabled={!editMode}
                      value={g.name}
                      placeholder="分组显示名称"
                      style={{ flex: '1 1 200px' }}
                      onChange={(e) =>
                        setGroupList((prev) => prev.map((it, i) => (i === idx ? { ...it, name: e.target.value } : it)))
                      }
                    />
                    <input
                      className="input"
                      disabled={!editMode}
                      value={g.description || ''}
                      placeholder="业务域描述（可选）"
                      style={{ flex: '1 1 220px' }}
                      onChange={(e) =>
                        setGroupList((prev) =>
                          prev.map((it, i) => (i === idx ? { ...it, description: e.target.value } : it)),
                        )
                      }
                    />
                    <span className="badge badge-slate" title={`分组 ID: ${g.id}`}>
                      {memberCountByGroup.get(g.id) || 0} 节点
                    </span>
                    {editMode && (
                      <button
                        type="button"
                        className="btn btn-sm btn-danger"
                        title="移除分组"
                        onClick={() => setGroupList((prev) => prev.filter((_, i) => i !== idx))}
                      >
                        <Trash2 size={12} />
                      </button>
                    )}
                  </div>
                </div>
              ))}
            </div>
          )}
        </div>
      )}

      {tab === 'zones' && (
        <div style={{ display: 'flex', flexDirection: 'column', gap: 10 }}>
          <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: 8, flexWrap: 'wrap' }}>
            <span style={{ fontSize: 12.5, color: 'var(--text-secondary)' }}>
              定义任意两个 <code>network_zone</code> 间的拨号访问规则；静态校验与运行期传输层均会严格执行。
            </span>
            {editMode && (
              <button type="button" className="btn btn-sm btn-primary" onClick={addPolicy}>
                <Plus size={12} /> 添加跨区策略
              </button>
            )}
          </div>

          {policies.length === 0 ? (
            <div className="gs-empty-box">暂无显式网络隔离区策略（默认允许任意区域直连）</div>
          ) : (
            <div className="gs-policy-scroll">
              {policies.map((p, idx) => (
                <div key={p._uid} className="gs-rule-card" style={{ padding: 12 }}>
                  <div className="gs-zone-policy-grid">
                    <div className="form-field">
                      <label>发起拨号区 (From Zone)</label>
                      <input
                        className="input mono"
                        list="gs-known-zones-list"
                        disabled={!editMode}
                        value={p.from_zone}
                        placeholder="如 dmz / biz-south"
                        onChange={(e) =>
                          setPolicies((prev) =>
                            prev.map((it, i) => (i === idx ? { ...it, from_zone: e.target.value } : it)),
                          )
                        }
                      />
                    </div>
                    <div className="form-field">
                      <label>目标被连区 (To Zone)</label>
                      <input
                        className="input mono"
                        list="gs-known-zones-list"
                        disabled={!editMode}
                        value={p.to_zone}
                        placeholder="如 corp-hq / bi-core"
                        onChange={(e) =>
                          setPolicies((prev) =>
                            prev.map((it, i) => (i === idx ? { ...it, to_zone: e.target.value } : it)),
                          )
                        }
                      />
                    </div>
                    <div className="form-field">
                      <label>策略说明</label>
                      <input
                        className="input"
                        disabled={!editMode}
                        value={p.reason || ''}
                        placeholder="阻断或跳板机原因"
                        onChange={(e) =>
                          setPolicies((prev) =>
                            prev.map((it, i) => (i === idx ? { ...it, reason: e.target.value } : it)),
                          )
                        }
                      />
                    </div>
                  </div>
                  <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginTop: 8, flexWrap: 'wrap', gap: 10 }}>
                    <div style={{ display: 'flex', gap: 16 }}>
                      <label className="gs-switch-row" style={{ fontSize: 12 }}>
                        <input
                          type="checkbox"
                          disabled={!editMode}
                          checked={p.allowed}
                          onChange={(e) =>
                            setPolicies((prev) =>
                              prev.map((it, i) =>
                                i === idx ? { ...it, allowed: e.target.checked, require_bastion: e.target.checked ? it.require_bastion : false } : it,
                              ),
                            )
                          }
                        />
                        <span>允许连通（取消勾选 = 禁止直连，须改用反拨或跳板机）</span>
                      </label>
                      {p.allowed && (
                        <label className="gs-switch-row" style={{ fontSize: 12 }}>
                          <input
                            type="checkbox"
                            disabled={!editMode}
                            checked={Boolean(p.require_bastion)}
                            onChange={(e) =>
                              setPolicies((prev) =>
                                prev.map((it, i) => (i === idx ? { ...it, require_bastion: e.target.checked } : it)),
                              )
                            }
                          />
                          <span>强制经由 SSH 跳板机</span>
                        </label>
                      )}
                    </div>
                    {editMode && (
                      <button
                        type="button"
                        className="btn btn-sm btn-danger"
                        onClick={() => setPolicies((prev) => prev.filter((_, i) => i !== idx))}
                      >
                        <Trash2 size={12} /> 删除策略
                      </button>
                    )}
                  </div>
                </div>
              ))}
            </div>
          )}
        </div>
      )}
    </Modal>
  )
}
