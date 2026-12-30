import React, { useEffect, useMemo, useState } from 'react'
import { Layers, Plus, Trash2 } from 'lucide-react'
import { EdgeRuleBinding, EdgeTableRule, RuleTemplate, SyncEdge } from '../../api/client'
import { Modal } from '../Modal'
import { EdgeTableRuleEditor } from './EdgeTableRuleEditor'

interface Props {
  open: boolean
  templates: RuleTemplate[]
  edges?: SyncEdge[]
  edgeBindings?: Record<string, EdgeRuleBinding>
  editMode: boolean
  onClose: () => void
  onSaveTemplates: (next: RuleTemplate[]) => void
}

export const RuleTemplatesModal: React.FC<Props> = ({
  open,
  templates,
  edges = [],
  edgeBindings = {},
  editMode,
  onClose,
  onSaveTemplates,
}) => {
  const [list, setList] = useState<RuleTemplate[]>([])
  const [selectedId, setSelectedId] = useState('')
  const [error, setError] = useState('')

  // Initialize ONLY when modal transitions to open so 3.5s live refreshes never clobber unsaved template edits
  useEffect(() => {
    if (!open) return
    setError('')
    const copy = JSON.parse(JSON.stringify(templates || [])) as RuleTemplate[]
    setList(copy)
    setSelectedId(copy[0]?.id || '')
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [open])

  // Track which edges reference each template (checking BOTH edge.template_id and edge_bindings[eid].template_id)
  const refsByTemplate = useMemo(() => {
    const m = new Map<string, string[]>()
    const addRef = (tid: string | undefined, edgeLabel: string) => {
      if (!tid) return
      const arr = m.get(tid) || []
      if (!arr.includes(edgeLabel)) arr.push(edgeLabel)
      m.set(tid, arr)
    }
    const edgeById = new Map<string, SyncEdge>()
    for (const e of edges) {
      edgeById.set(e.id, e)
      addRef(e.template_id, e.name || e.id)
    }
    for (const [eid, b] of Object.entries(edgeBindings)) {
      const e = edgeById.get(eid)
      addRef(b?.template_id, e?.name || eid)
    }
    return m
  }, [edges, edgeBindings])

  const active = list.find((t) => t.id === selectedId)
  const activeRefs = active ? refsByTemplate.get(active.id) || [] : []

  const addTemplate = () => {
    setError('')
    const existingIds = new Set(list.map((t) => t.id))
    let seq = list.length + 1
    let id = `tpl-custom-${seq}`
    while (existingIds.has(id)) {
      seq += 1
      id = `tpl-custom-${seq}`
    }
    const next: RuleTemplate = {
      id,
      name: `新建同步规则模板 ${seq}`,
      description: '可复用于任意一条或多条同步边',
      table_rules: [
        {
          id: `tr-${id}-1`,
          name: '默认业务表同步',
          enabled: true,
          source_table: 'biz_orders',
          primary_key: 'order_id',
          conflict_strategy: 'FIELD_MERGE',
          schema_mismatch_policy: 'IGNORE_EXTRA_COLS',
        },
      ],
    }
    setList((prev) => [...prev, next])
    setSelectedId(id)
  }

  const updateActive = (patch: Partial<RuleTemplate>) => {
    setList((prev) => prev.map((t) => (t.id === selectedId ? { ...t, ...patch } : t)))
  }

  const addRuleToActive = () => {
    if (!active) return
    const existingRuleIds = new Set((active.table_rules || []).map((r) => r.id))
    let seq = (active.table_rules?.length || 0) + 1
    let rid = `tr-${active.id}-${seq}`
    while (existingRuleIds.has(rid)) {
      seq += 1
      rid = `tr-${active.id}-${seq}`
    }
    const r: EdgeTableRule = {
      id: rid,
      name: '新表同步',
      enabled: true,
      source_table: 'biz_work_orders',
      primary_key: 'order_id',
      conflict_strategy: 'HLC_LWW',
      schema_mismatch_policy: 'IGNORE_EXTRA_COLS',
    }
    updateActive({ table_rules: [...(active.table_rules || []), r] })
  }

  const handleDeleteActive = () => {
    if (!active) return
    if (activeRefs.length > 0) {
      setError(`模板「${active.name}」正被 ${activeRefs.length} 条连线引用（${activeRefs.slice(0, 3).join('、')}${activeRefs.length > 3 ? ' 等' : ''}），请先解绑后再删除。`)
      return
    }
    setError('')
    const rest = list.filter((t) => t.id !== active.id)
    setList(rest)
    setSelectedId(rest[0]?.id || '')
  }

  const handleConfirm = () => {
    const seenIds = new Set<string>()
    for (const tpl of list) {
      const tid = (tpl.id || '').trim()
      if (!tid) {
        setError('模板 ID 不能为空')
        return
      }
      if (seenIds.has(tid)) {
        setError(`存在重复模板 ID「${tid}」，请修改后再保存`)
        setSelectedId(tpl.id)
        return
      }
      seenIds.add(tid)
      if (!tpl.name?.trim()) {
        setError(`模板 ${tpl.id} 名称不能为空`)
        setSelectedId(tpl.id)
        return
      }
      for (const r of tpl.table_rules || []) {
        if (!r.source_table?.trim()) {
          setError(`模板「${tpl.name}」存在未填写源端表名的规则，请补充或删除该规则`)
          setSelectedId(tpl.id)
          return
        }
      }
    }
    setError('')
    const normalized = list.map((tpl) => ({
      ...tpl,
      id: (tpl.id || '').trim(),
      name: (tpl.name || '').trim(),
      description: tpl.description?.trim() || undefined,
      table_rules: (tpl.table_rules || []).map((r) => ({
        ...r,
        source_table: (r.source_table || '').trim(),
        target_table: r.target_table?.trim() || undefined,
        primary_key: r.primary_key?.trim() || undefined,
        target_primary_key: r.target_primary_key?.trim() || undefined,
      })),
    }))
    onSaveTemplates(normalized)
    onClose()
  }

  return (
    <Modal
      open={open}
      onClose={onClose}
      width={1040}
      title={
        <span style={{ display: 'inline-flex', alignItems: 'center', gap: 8 }}>
          <Layers size={17} color="var(--cyan)" />
          <span>边同步规则模板库 (Rule Templates)</span>
        </span>
      }
      subtitle="一次完整定义表清单、列映射、脱敏转换、行过滤、DDL 与冲突策略，在任意连线抽屉中一键复用"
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
      {error && (
        <div className="banner banner-danger" style={{ marginBottom: 12 }}>
          <span>{error}</span>
        </div>
      )}

      <div className="gs-tpl-layout">
        <div className="gs-tpl-sidebar">
          {list.map((tpl) => {
            const refCount = refsByTemplate.get(tpl.id)?.length || 0
            return (
              <button
                key={tpl.id}
                type="button"
                className={`gs-tpl-nav-item ${tpl.id === selectedId ? 'active' : ''}`}
                onClick={() => {
                  setError('')
                  setSelectedId(tpl.id)
                }}
              >
                <div style={{ fontWeight: 600, fontSize: 13 }}>{tpl.name}</div>
                <div className="mono" style={{ fontSize: 11, opacity: 0.75, display: 'flex', gap: 6, flexWrap: 'wrap', marginTop: 3 }}>
                  <span>{tpl.table_rules?.length || 0} 表</span>
                  {refCount > 0 && <span style={{ color: '#7dd3fc' }}>· {refCount} 边引用</span>}
                </div>
              </button>
            )
          })}
          {editMode && (
            <button type="button" className="btn btn-sm" style={{ marginTop: 6 }} onClick={addTemplate}>
              <Plus size={13} /> 新建模板
            </button>
          )}
        </div>

        <div className="gs-tpl-editor">
          {active ? (
            <>
              <div className="form-grid-2">
                <div className="form-field">
                  <label>模板名称</label>
                  <input
                    className="input"
                    disabled={!editMode}
                    value={active.name}
                    onChange={(e) => updateActive({ name: e.target.value })}
                  />
                </div>
                <div className="form-field">
                  <label>模板 ID</label>
                  <input disabled value={active.id} className="input mono" />
                </div>
              </div>
              <div className="form-field">
                <label>说明</label>
                <input
                  className="input"
                  disabled={!editMode}
                  value={active.description || ''}
                  onChange={(e) => updateActive({ description: e.target.value })}
                />
              </div>

              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: 8, flexWrap: 'wrap' }}>
                <span style={{ fontSize: 12.5, fontWeight: 600 }}>
                  包含表规则 ({active.table_rules?.length || 0})
                  {activeRefs.length > 0 && (
                    <span className="badge badge-blue" style={{ marginLeft: 8, fontSize: 11 }}>
                      正被 {activeRefs.length} 条连线引用
                    </span>
                  )}
                </span>
                {editMode && (
                  <div style={{ display: 'flex', gap: 6 }}>
                    <button type="button" className="btn btn-sm btn-primary" onClick={addRuleToActive}>
                      <Plus size={12} /> 添加表规则
                    </button>
                    <button
                      type="button"
                      className="btn btn-sm btn-danger"
                      disabled={activeRefs.length > 0}
                      title={activeRefs.length > 0 ? `正在被 ${activeRefs.join('、')} 引用，无法删除` : '删除此模板'}
                      onClick={handleDeleteActive}
                    >
                      <Trash2 size={12} /> 删除模板
                    </button>
                  </div>
                )}
              </div>

              <div className="gs-tpl-rules-scroll">
                {(active.table_rules || []).length === 0 ? (
                  <div className="gs-empty-box">该模板暂无表规则，点击上方「添加表规则」新增。</div>
                ) : (
                  <EdgeTableRuleEditor
                    key={active.id}
                    rules={active.table_rules || []}
                    onChange={(next) => updateActive({ table_rules: next })}
                    readOnly={!editMode}
                    idPrefix={`tpl-${active.id}`}
                  />
                )}
              </div>
            </>
          ) : (
            <div className="gs-empty-box">暂无规则模板</div>
          )}
        </div>
      </div>
    </Modal>
  )
}
