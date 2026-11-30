import React, { useEffect, useMemo, useState } from 'react'
import { Download, Filter, Plus, Save, Sliders, Trash2 } from 'lucide-react'
import { api, SyncRule, TableMeta, TopologyNode } from '../api/client'
import {
  buildNodeNameMap,
  conflictStrategyLabel,
  directionLabel,
  displayNodeName,
  filterOpLabel,
  levelLabel,
  ToastType,
} from '../utils/labels'

interface Props {
  onRefresh: () => void
  notify: (msg: string, type?: ToastType) => void
}

const EMPTY_RULE: SyncRule = {
  id: '',
  name: '',
  table_name: '',
  enabled: true,
  primary_key: 'id',
  scope_type: 'SUBTREE_ROUTED',
  owner_column: '',
  owner_mapping: {},
  cascade_to_descendants: false,
  direction: 'BIDIRECTIONAL',
  exclude_columns: [],
  row_filters: [],
  conflict_strategy: 'FIELD_MERGE',
  schema_mismatch_policy: 'IGNORE_EXTRA_COLS',
  description: '',
}

export const RulesPage: React.FC<Props> = ({ onRefresh, notify }) => {
  const [rules, setRules] = useState<SyncRule[]>([])
  const [tables, setTables] = useState<TableMeta[]>([])
  const [nodes, setNodes] = useState<TopologyNode[]>([])
  const [editing, setEditing] = useState<SyncRule | null>(null)
  const [snapshotRule, setSnapshotRule] = useState<SyncRule | null>(null)
  const [snapshotTarget, setSnapshotTarget] = useState<string>('ALL_CHILDREN')
  const [excludeText, setExcludeText] = useState('')
  const [mapKey, setMapKey] = useState('')
  const [mapNodeId, setMapNodeId] = useState('')
  const [filterCol, setFilterCol] = useState('')
  const [filterOp, setFilterOp] = useState('!=')
  const [filterVal, setFilterVal] = useState('')
  const [busy, setBusy] = useState(false)

  const nodeNameMap = useMemo(() => buildNodeNameMap(nodes), [nodes])
  const childNodes = useMemo(() => nodes.filter((n) => n.level > 0), [nodes])

  const load = async () => {
    const [r, t, n] = await Promise.all([api.listRules(), api.listTables(), api.listNodes()])
    setRules(r.rules || [])
    setTables(t.tables || [])
    const nodeList = n.nodes || []
    setNodes(nodeList)
    if (!mapNodeId && nodeList.length > 0) {
      setMapNodeId(nodeList[nodeList.length - 1].id)
    }
  }

  useEffect(() => {
    load().catch(() => {})
  }, [])

  const openEditor = (r: SyncRule) => {
    setSnapshotRule(null)
    setEditing({
      ...r,
      owner_mapping: { ...(r.owner_mapping || {}) },
      row_filters: [...(r.row_filters || [])],
      exclude_columns: [...(r.exclude_columns || [])],
    })
    setExcludeText((r.exclude_columns || []).join(', '))
  }

  const handleToggleEnabled = async (r: SyncRule) => {
    setBusy(true)
    try {
      await api.upsertRule({ ...r, enabled: !r.enabled })
      notify(`业务表「${r.table_name}」同步规则已${!r.enabled ? '启用' : '停用'}，各在线节点已自动热更新触发器！`, 'success')
      await load()
      onRefresh()
    } catch (e: unknown) {
      notify(`切换失败：${(e as Error).message}`, 'error')
    } finally {
      setBusy(false)
    }
  }

  const handleDeleteRule = async (r: SyncRule) => {
    if (
      !window.confirm(
        `确定要删除表「${r.table_name}」的同步规则吗？\n\n删除后将停止该表同步并自动清理托管触发器（不会删除业务表已有数据）。`,
      )
    ) {
      return
    }
    setBusy(true)
    try {
      await api.deleteRule(r.id)
      notify(`已删除表「${r.table_name}」的同步规则并热同步至全网`, 'success')
      if (editing?.id === r.id) setEditing(null)
      await load()
      onRefresh()
    } catch (e: unknown) {
      notify(`删除规则失败：${(e as Error).message}`, 'error')
    } finally {
      setBusy(false)
    }
  }

  const handleSave = async () => {
    if (!editing) return
    if (!editing.table_name.trim()) {
      notify('请先选择需要同步的业务表', 'warning')
      return
    }
    setBusy(true)
    try {
      const excludeCols = excludeText
        .split(/[,，]/)
        .map((s) => s.trim())
        .filter(Boolean)
      await api.upsertRule({ ...editing, exclude_columns: excludeCols })
      notify(`同步规则「${editing.table_name}」已保存并热分发至全部在线节点，重启不丢失！`, 'success')
      setEditing(null)
      await load()
      onRefresh()
    } catch (e: unknown) {
      notify(`保存失败：${(e as Error).message}`, 'error')
    } finally {
      setBusy(false)
    }
  }

  const handleRunSnapshot = async () => {
    if (!snapshotRule) return
    const rootId = nodes.find((n) => n.level === 0)?.id || 'group-hq'
    const targets =
      snapshotTarget === 'ALL_CHILDREN'
        ? childNodes.filter((n) => n.online)
        : childNodes.filter((n) => n.id === snapshotTarget)

    if (targets.length === 0) {
      notify('没有可用的在线目标下级节点', 'warning')
      return
    }

    setBusy(true)
    try {
      let totalRows = 0
      const doneNames: string[] = []
      for (const tgt of targets) {
        const res = await api.triggerSnapshot(snapshotRule.table_name, rootId, tgt.id)
        totalRows += res.applied_rows || 0
        doneNames.push(`${tgt.name}(${res.applied_rows}行)`)
      }
      notify(`历史数据初始化完成：表「${snapshotRule.table_name}」→ ${doneNames.join('、')}，共同步 ${totalRows} 行`, 'success')
      setSnapshotRule(null)
      onRefresh()
    } catch (e: unknown) {
      notify(`快照初始化失败：${(e as Error).message}`, 'error')
    } finally {
      setBusy(false)
    }
  }

  const addFilter = () => {
    if (!editing || !filterCol.trim()) return
    setEditing({
      ...editing,
      row_filters: [...(editing.row_filters || []), { column: filterCol.trim(), op: filterOp, value: filterVal }],
    })
    setFilterCol('')
    setFilterVal('')
  }

  const addOwnerMapping = () => {
    if (!editing || !mapKey.trim() || !mapNodeId) return
    setEditing({
      ...editing,
      owner_mapping: { ...(editing.owner_mapping || {}), [mapKey.trim()]: mapNodeId },
    })
    setMapKey('')
  }

  return (
    <div>
      <div className="page-tip">
        <strong>使用说明：</strong>
        只有在这里配置并「已启用」的业务表才会参与跨服务器同步；其余业务表保持各自独立互不影响。修改规则保存后，系统会自动热更新所有在线节点的触发器并持久化到数据库，无需重启服务。
      </div>

      <div className="card">
        <div className="card-header">
          <div className="card-title">
            <Sliders size={17} color="#2563eb" />
            <span>业务表同步规则清单 ({rules.length} 条)</span>
          </div>
          <button
            className="btn btn-primary btn-sm"
            onClick={() =>
              openEditor({
                ...EMPTY_RULE,
                table_name: tables[0]?.name || '',
                primary_key: tables[0]?.columns[0] || 'id',
              })
            }
          >
            <Plus size={13} /> 新增表同步规则
          </button>
        </div>

        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>启停状态</th>
                <th>业务表与主键</th>
                <th>同步范围与归属路由</th>
                <th>同步方向</th>
                <th>列排除与行过滤</th>
                <th>冲突处理策略</th>
                <th>操作</th>
              </tr>
            </thead>
            <tbody>
              {rules.length === 0 ? (
                <tr>
                  <td colSpan={7} style={{ textAlign: 'center', color: '#94a3b8', padding: 24 }}>
                    尚未配置任何同步表规则，点击右上角「新增表同步规则」即可开始
                  </td>
                </tr>
              ) : (
                rules.map((r) => {
                  const mapEntries = Object.entries(r.owner_mapping || {})
                  return (
                    <tr key={r.id}>
                      <td>
                        <button
                          className={`btn btn-sm ${r.enabled ? 'btn-success' : ''}`}
                          disabled={busy}
                          onClick={() => handleToggleEnabled(r)}
                        >
                          {r.enabled ? '已启用' : '已停用'}
                        </button>
                      </td>
                      <td>
                        <div className="mono" style={{ fontWeight: 700 }}>
                          {r.table_name}
                        </div>
                        <div style={{ fontSize: 11.5, color: '#64748b' }}>
                          {r.name || '未命名规则'} · 主键：<span className="mono">{r.primary_key}</span>
                        </div>
                      </td>
                      <td>
                        {r.scope_type === 'BROADCAST' ? (
                          <span className="badge badge-purple">全树全局广播</span>
                        ) : (
                          <div style={{ display: 'flex', flexDirection: 'column', gap: 4 }}>
                            <div>
                              <span className="badge badge-blue">按归属子树路由 · 字段 {r.owner_column || '-'}</span>
                              {r.cascade_to_descendants && (
                                <span className="badge badge-green" style={{ marginLeft: 4 }}>
                                  级联下发子级
                                </span>
                              )}
                            </div>
                            {mapEntries.length > 0 && (
                              <div style={{ display: 'flex', gap: 4, flexWrap: 'wrap' }}>
                                {mapEntries.slice(0, 3).map(([k, v]) => (
                                  <span key={k} className="badge badge-slate" style={{ fontSize: 11 }}>
                                    {k} → {displayNodeName(nodeNameMap, v)}
                                  </span>
                                ))}
                                {mapEntries.length > 3 && (
                                  <span className="badge badge-slate" style={{ fontSize: 11 }}>
                                    等共 {mapEntries.length} 项映射
                                  </span>
                                )}
                              </div>
                            )}
                          </div>
                        )}
                      </td>
                      <td>
                        <span className="badge badge-slate">{directionLabel(r.direction)}</span>
                      </td>
                      <td style={{ fontSize: 12 }}>
                        {r.exclude_columns && r.exclude_columns.length > 0 && (
                          <div style={{ marginBottom: 2 }}>排除列：{r.exclude_columns.join('、')}</div>
                        )}
                        {r.row_filters && r.row_filters.length > 0 ? (
                          <div style={{ display: 'flex', gap: 4, flexWrap: 'wrap' }}>
                            {r.row_filters.map((f, i) => (
                              <span key={i} className="badge badge-amber">
                                {f.column} {filterOpLabel(f.op)} {String(f.value)}
                              </span>
                            ))}
                          </div>
                        ) : (
                          <span style={{ color: '#94a3b8' }}>同步全部数据行</span>
                        )}
                      </td>
                      <td>
                        <span
                          className={`badge ${
                            r.conflict_strategy === 'MANUAL_REVIEW'
                              ? 'badge-red'
                              : r.conflict_strategy === 'FIELD_MERGE'
                                ? 'badge-green'
                                : 'badge-blue'
                          }`}
                        >
                          {conflictStrategyLabel(r.conflict_strategy)}
                        </span>
                      </td>
                      <td>
                        <div style={{ display: 'flex', gap: 6, flexWrap: 'wrap' }}>
                          <button className="btn btn-sm" onClick={() => openEditor(r)}>
                            编辑
                          </button>
                          {r.enabled && childNodes.length > 0 && (
                            <button
                              className="btn btn-sm"
                              title="将集团已有历史数据按作用域初始化同步到指定下级节点"
                              disabled={busy}
                              onClick={() => {
                                setEditing(null)
                                setSnapshotRule(r)
                                setSnapshotTarget('ALL_CHILDREN')
                              }}
                            >
                              <Download size={12} /> 初始化快照
                            </button>
                          )}
                          <button
                            className="btn btn-sm btn-danger"
                            disabled={busy}
                            onClick={() => handleDeleteRule(r)}
                          >
                            <Trash2 size={12} /> 删除
                          </button>
                        </div>
                      </td>
                    </tr>
                  )
                })
              )}
            </tbody>
          </table>
        </div>
      </div>

      {/* Snapshot Initialization Panel */}
      {snapshotRule && (
        <div className="card" style={{ borderColor: '#059669' }}>
          <div className="card-header">
            <div className="card-title">
              <Download size={16} color="#059669" />
              <span>初始化历史数据快照：{snapshotRule.table_name}</span>
            </div>
            <button className="btn btn-sm" onClick={() => setSnapshotRule(null)}>
              取消
            </button>
          </div>
          <div className="card-body">
            <div style={{ fontSize: 12.5, color: '#475569', marginBottom: 12 }}>
              将集团节点中符合该表路由规则的历史存量数据，按归属范围幂等推送到选定下级节点（新接入服务器或初次开启某张表的同步时使用，不会重复写入）。
            </div>
            <div style={{ display: 'flex', gap: 12, alignItems: 'flex-end', flexWrap: 'wrap' }}>
              <div className="field" style={{ minWidth: 280 }}>
                <label>选择接收快照的目标节点</label>
                <select
                  className="select"
                  value={snapshotTarget}
                  onChange={(e) => setSnapshotTarget(e.target.value)}
                >
                  <option value="ALL_CHILDREN">全部在线下级节点（{childNodes.filter((n) => n.online).length} 台）</option>
                  {childNodes.map((n) => (
                    <option key={n.id} value={n.id}>
                      {levelLabel(n.level)} · {n.name}（{n.online ? '在线' : '离线'}）
                    </option>
                  ))}
                </select>
              </div>
              <button className="btn btn-success" disabled={busy} onClick={handleRunSnapshot}>
                <Download size={14} /> 开始推送历史快照
              </button>
            </div>
          </div>
        </div>
      )}

      {/* Rule Editor */}
      {editing && (
        <div className="card" style={{ borderColor: '#2563eb' }}>
          <div className="card-header">
            <div className="card-title">
              <Filter size={16} color="#2563eb" />
              <span>配置表同步规则：{editing.table_name || '新建规则'}</span>
            </div>
            <button className="btn btn-sm" onClick={() => setEditing(null)}>
              关闭
            </button>
          </div>
          <div className="card-body">
            <div className="form-grid">
              <div className="field">
                <label>规则说明名称</label>
                <input
                  className="input"
                  placeholder="例如：横洞管理表按隧道归属双向同步"
                  value={editing.name}
                  onChange={(e) => setEditing({ ...editing, name: e.target.value })}
                />
              </div>
              <div className="field">
                <label>选择业务表名</label>
                <select
                  className="select"
                  value={editing.table_name}
                  onChange={(e) => {
                    const tbl = tables.find((t) => t.name === e.target.value)
                    setEditing({
                      ...editing,
                      table_name: e.target.value,
                      primary_key: tbl?.columns[0] || editing.primary_key,
                    })
                  }}
                >
                  {tables.map((t) => (
                    <option key={t.name} value={t.name}>
                      {t.name}
                    </option>
                  ))}
                </select>
              </div>
              <div className="field">
                <label>主键列名（逻辑同步键）</label>
                <input
                  className="input"
                  value={editing.primary_key}
                  onChange={(e) => setEditing({ ...editing, primary_key: e.target.value })}
                />
              </div>
              <div className="field">
                <label>数据同步范围模式</label>
                <select
                  className="select"
                  value={editing.scope_type}
                  onChange={(e) =>
                    setEditing({ ...editing, scope_type: e.target.value as SyncRule['scope_type'] })
                  }
                >
                  <option value="SUBTREE_ROUTED">按归属子树精准路由（各站数据相互隔离）</option>
                  <option value="BROADCAST">全树全局广播（所有节点保持完全一致）</option>
                </select>
              </div>
              <div className="field">
                <label>归属判断列名（如 site_id / owner_node）</label>
                <input
                  className="input"
                  placeholder="按子树路由时填写该表标识归属的字段"
                  value={editing.owner_column || ''}
                  disabled={editing.scope_type === 'BROADCAST'}
                  onChange={(e) => setEditing({ ...editing, owner_column: e.target.value })}
                />
              </div>
              <div className="field">
                <label>同步方向</label>
                <select
                  className="select"
                  value={editing.direction}
                  onChange={(e) => setEditing({ ...editing, direction: e.target.value as SyncRule['direction'] })}
                >
                  <option value="BIDIRECTIONAL">上下双向同步（推荐）</option>
                  <option value="UP_ONLY">仅向上汇聚（站 → 分公司 → 集团）</option>
                  <option value="DOWN_ONLY">仅向下分发（集团 → 分公司 → 站）</option>
                </select>
              </div>
              <div className="field">
                <label>并发修改冲突策略</label>
                <select
                  className="select"
                  value={editing.conflict_strategy}
                  onChange={(e) =>
                    setEditing({
                      ...editing,
                      conflict_strategy: e.target.value as SyncRule['conflict_strategy'],
                    })
                  }
                >
                  <option value="FIELD_MERGE">字段无损合并（不同列自动合并·推荐）</option>
                  <option value="HLC_LWW">最新写入优先（按全局逻辑时钟）</option>
                  <option value="HIGHER_LEVEL_WINS">上级权威优先（集团 &gt; 分公司 &gt; 站级）</option>
                  <option value="LOWER_LEVEL_WINS">现场站级优先（站级 &gt; 分公司 &gt; 集团）</option>
                  <option value="MANUAL_REVIEW">高敏感人工仲裁（暂存冲突中心）</option>
                </select>
              </div>
              <div className="field">
                <label>表结构差异兼容策略</label>
                <select
                  className="select"
                  value={editing.schema_mismatch_policy}
                  onChange={(e) =>
                    setEditing({
                      ...editing,
                      schema_mismatch_policy: e.target.value as SyncRule['schema_mismatch_policy'],
                    })
                  }
                >
                  <option value="IGNORE_EXTRA_COLS">忽略多余列（各端加字段时平滑兼容）</option>
                  <option value="SEND_TO_DLQ">严格校验（列不一致时进入异常重试队列）</option>
                </select>
              </div>
              <div className="field">
                <label>不参与同步的列（逗号分隔）</label>
                <input
                  className="input"
                  placeholder="例如：local_cache_tag"
                  value={excludeText}
                  onChange={(e) => setExcludeText(e.target.value)}
                />
              </div>
            </div>

            {/* Owner Value -> Topology Node Mapping Builder */}
            {editing.scope_type === 'SUBTREE_ROUTED' && (
              <div style={{ marginTop: 14, padding: 12, background: '#f8fafc', borderRadius: 6, border: '1px solid #e2e8f0' }}>
                <div style={{ fontSize: 12.5, fontWeight: 600, marginBottom: 8 }}>
                  归属字段值映射（可选：当归属列存的是业务编号而非节点标识，如 <code>site_id = 1722</code> 映射到对应站级服务器时填写）
                </div>
                <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap', marginBottom: 8 }}>
                  {Object.entries(editing.owner_mapping || {}).map(([k, v]) => (
                    <span key={k} className="badge badge-blue" style={{ gap: 6 }}>
                      {k} → {displayNodeName(nodeNameMap, v)}
                      <button
                        type="button"
                        style={{ border: 'none', background: 'transparent', cursor: 'pointer', fontWeight: 700 }}
                        onClick={() => {
                          const next = { ...(editing.owner_mapping || {}) }
                          delete next[k]
                          setEditing({ ...editing, owner_mapping: next })
                        }}
                      >
                        ×
                      </button>
                    </span>
                  ))}
                </div>
                <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap' }}>
                  <input
                    className="input"
                    placeholder="业务列值，例如：1722"
                    value={mapKey}
                    onChange={(e) => setMapKey(e.target.value)}
                  />
                  <select className="select" value={mapNodeId} onChange={(e) => setMapNodeId(e.target.value)}>
                    {nodes.map((n) => (
                      <option key={n.id} value={n.id}>
                        {levelLabel(n.level)} · {n.name}
                      </option>
                    ))}
                  </select>
                  <button className="btn btn-sm" type="button" onClick={addOwnerMapping}>
                    添加映射
                  </button>
                </div>
              </div>
            )}

            {/* Declarative Row Filter Builder */}
            <div style={{ marginTop: 14, padding: 12, background: '#f8fafc', borderRadius: 6, border: '1px solid #e2e8f0' }}>
              <div style={{ fontSize: 12.5, fontWeight: 600, marginBottom: 8 }}>行级过滤条件（可选：仅同步满足全部条件的数据行）</div>
              <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap', marginBottom: 8 }}>
                {(editing.row_filters || []).map((f, idx) => (
                  <span key={idx} className="badge badge-amber" style={{ gap: 6 }}>
                    {f.column} {filterOpLabel(f.op)} {String(f.value)}
                    <button
                      type="button"
                      style={{ border: 'none', background: 'transparent', cursor: 'pointer', fontWeight: 700 }}
                      onClick={() =>
                        setEditing({
                          ...editing,
                          row_filters: (editing.row_filters || []).filter((_, i) => i !== idx),
                        })
                      }
                    >
                      ×
                    </button>
                  </span>
                ))}
              </div>
              <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap' }}>
                <input
                  className="input"
                  placeholder="列名，例如：status"
                  value={filterCol}
                  onChange={(e) => setFilterCol(e.target.value)}
                />
                <select className="select" value={filterOp} onChange={(e) => setFilterOp(e.target.value)}>
                  <option value="=">等于 (=)</option>
                  <option value="!=">不等于 (!=)</option>
                  <option value=">">大于 (&gt;)</option>
                  <option value=">=">大于等于 (&gt;=)</option>
                  <option value="<">小于 (&lt;)</option>
                  <option value="<=">小于等于 (&lt;=)</option>
                  <option value="contains">包含</option>
                  <option value="in">在列表中（逗号分隔）</option>
                </select>
                <input
                  className="input"
                  placeholder="条件值，例如：LOCAL_DRAFT"
                  value={filterVal}
                  onChange={(e) => setFilterVal(e.target.value)}
                />
                <button className="btn btn-sm" type="button" onClick={addFilter}>
                  添加过滤条件
                </button>
              </div>
            </div>

            <div style={{ marginTop: 14, display: 'flex', justifyContent: 'space-between', alignItems: 'center', flexWrap: 'wrap', gap: 10 }}>
              <label style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
                <input
                  type="checkbox"
                  checked={editing.cascade_to_descendants}
                  onChange={(e) => setEditing({ ...editing, cascade_to_descendants: e.target.checked })}
                />
                归属为上级节点时，自动向下级联至该节点全部下属子级
              </label>
              <button className="btn btn-primary" disabled={busy} onClick={handleSave}>
                <Save size={14} /> 保存规则并全网热生效
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  )
}
