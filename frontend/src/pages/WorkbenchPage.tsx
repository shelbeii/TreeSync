import React, { useEffect, useMemo, useState } from 'react'
import { Columns, Database, GitMerge, Play, Plus, RefreshCw, ShieldAlert, Trash2, Zap } from 'lucide-react'
import { api, SyncRule, TableMeta, TopologyNode, WorkbenchData } from '../api/client'
import {
  buildNodeNameMap,
  displayNodeName,
  filterOpLabel,
  levelBadgeClass,
  levelLabel,
  scopeLabel,
  ToastType,
} from '../utils/labels'

interface Props {
  onRefresh: () => void
  notify: (msg: string, type?: ToastType) => void
  onNavigate: (tab: string) => void
}

export const WorkbenchPage: React.FC<Props> = ({ onRefresh, notify, onNavigate }) => {
  const [tables, setTables] = useState<TableMeta[]>([])
  const [rules, setRules] = useState<SyncRule[]>([])
  const [nodes, setNodes] = useState<TopologyNode[]>([])
  const [selectedTable, setSelectedTable] = useState('')
  const [nodeData, setNodeData] = useState<Record<string, WorkbenchData>>({})
  const [writeNodeId, setWriteNodeId] = useState('')
  const [formValues, setFormValues] = useState<Record<string, string>>({})
  const [showAllCols, setShowAllCols] = useState(false)
  const [busy, setBusy] = useState(false)

  const nodeNameMap = useMemo(() => buildNodeNameMap(nodes), [nodes])
  const ruleByTable = useMemo(() => {
    const m = new Map<string, SyncRule>()
    for (const r of rules) m.set(r.table_name, r)
    return m
  }, [rules])

  // Only show sandbox demo scenario triggers when running the 6-node local demo cluster
  const isDemoCluster = useMemo(
    () => nodes.some((n) => n.id === 'station-e1') && tables.some((t) => t.name === 'biz_work_orders'),
    [nodes, tables],
  )

  const groupedTables = useMemo(() => {
    const enabled: TableMeta[] = []
    const disabled: TableMeta[] = []
    const localOnly: TableMeta[] = []
    for (const t of tables) {
      const r = ruleByTable.get(t.name)
      if (r && r.enabled) enabled.push(t)
      else if (r) disabled.push(t)
      else localOnly.push(t)
    }
    return { enabled, disabled, localOnly }
  }, [tables, ruleByTable])

  const loadAll = async (tbl = selectedTable) => {
    const [tRes, nRes, rRes] = await Promise.all([api.listTables(), api.listNodes(), api.listRules()])
    const ruleList = rRes.rules || []
    setRules(ruleList)
    const ruleMap = new Map<string, SyncRule>()
    for (const r of ruleList) ruleMap.set(r.table_name, r)

    const sortedTables = [...(tRes.tables || [])].sort((a, b) => {
      const aScore = ruleMap.get(a.name)?.enabled ? 0 : ruleMap.has(a.name) ? 1 : 2
      const bScore = ruleMap.get(b.name)?.enabled ? 0 : ruleMap.has(b.name) ? 1 : 2
      if (aScore !== bScore) return aScore - bScore
      return a.name.localeCompare(b.name)
    })
    setTables(sortedTables)
    const nodeList = nRes.nodes || []
    setNodes(nodeList)

    let activeTable = tbl
    if (!activeTable || !sortedTables.some((t) => t.name === activeTable)) {
      activeTable = ruleList.find((r) => r.enabled)?.table_name || sortedTables[0]?.name || ''
      if (activeTable) setSelectedTable(activeTable)
    }
    if ((!writeNodeId || !nodeList.some((n) => n.id === writeNodeId)) && nodeList.length > 0) {
      setWriteNodeId(nodeList[nodeList.length - 1].id)
    }
    if (!activeTable) return

    const entries = await Promise.all(
      nodeList.map(async (n) => {
        try {
          const d = await api.workbenchQuery(n.id, activeTable)
          return [n.id, d] as const
        } catch {
          return [n.id, null] as const
        }
      }),
    )
    const map: Record<string, WorkbenchData> = {}
    for (const [id, d] of entries) {
      if (d) map[id] = d
    }
    setNodeData(map)
  }

  useEffect(() => {
    loadAll(selectedTable).catch(() => {})
  }, [selectedTable])

  const currentCols = tables.find((t) => t.name === selectedTable)?.columns || []
  const currentRule = ruleByTable.get(selectedTable)

  useEffect(() => {
    const defaults: Record<string, string> = {}
    if (selectedTable === 'biz_work_orders') {
      defaults.order_id = `WO-NEW-${Math.floor(Math.random() * 900 + 100)}`
      defaults.station_id = writeNodeId.startsWith('station-') ? writeNodeId : 'station-e1'
      defaults.title = '跨级联动抢修工单'
      defaults.status = 'OPEN'
      defaults.amount = '5200'
      defaults.notes = `由 ${displayNodeName(nodeNameMap, writeNodeId)} 发起写入`
      defaults.local_cache_tag = 'LOCAL-TAG-NOT-SYNCED'
      defaults.updated_by = writeNodeId
    } else if (selectedTable === 'treesync_pilot_test') {
      defaults.record_id = `PILOT-${Math.floor(Math.random() * 900 + 100)}`
      defaults.owner_node = writeNodeId
      defaults.title = '跨库双向同步测试单'
      defaults.status = 'OPEN'
      defaults.amount = '100.00'
      defaults.notes = `由 ${displayNodeName(nodeNameMap, writeNodeId)} 录入`
      defaults.local_cache_tag = '本地缓存标签（不同步）'
      defaults.updated_by = writeNodeId
    } else if (selectedTable === 'sys_dict') {
      defaults.dict_key = `DICT_${Math.floor(Math.random() * 900 + 100)}`
      defaults.dict_group = 'GLOBAL_PARAM'
      defaults.dict_value = '新广播参数值'
      defaults.remark = `由 ${displayNodeName(nodeNameMap, writeNodeId)} 发布`
    } else if (selectedTable === 'biz_pricing_policy') {
      defaults.policy_id = `POL-${Math.floor(Math.random() * 900 + 100)}`
      defaults.org_id = 'branch-west'
      defaults.product_name = '华西绿电优惠价'
      defaults.unit_price = '0.72'
      defaults.effective_date = '2026-12-15'
    } else if (selectedTable === 'biz_device_telemetry') {
      defaults.device_id = `DEV-${Math.floor(Math.random() * 900 + 100)}`
      defaults.station_id = 'station-e1'
      defaults.metric_name = '电流(A)'
      defaults.metric_value = '128.5'
      defaults.health_status = 'NORMAL'
      defaults.updated_by = writeNodeId
    } else if (selectedTable === 'biz_finance_audit') {
      defaults.audit_id = `FIN-${Math.floor(Math.random() * 900 + 100)}`
      defaults.station_id = 'station-e1'
      defaults.subject = '季度检修费用核销'
      defaults.amount = '8800'
      defaults.approval_state = 'PENDING'
      defaults.remark = `由 ${displayNodeName(nodeNameMap, writeNodeId)} 提交`
    } else {
      for (const c of currentCols) defaults[c] = ''
    }
    setFormValues(defaults)
  }, [selectedTable, writeNodeId, tables.length])

  const handleWrite = async (e: React.FormEvent) => {
    e.preventDefault()
    setBusy(true)
    try {
      const numericCols = new Set([
        'amount',
        'unit_price',
        'metric_value',
        'id',
        'site_id',
        'adit_type',
        'manage_status',
        'clear_width',
        'clear_height',
      ])
      const payload: Record<string, unknown> = {}
      for (const col of currentCols) {
        const raw = formValues[col] ?? ''
        if (numericCols.has(col) && raw !== '' && !Number.isNaN(Number(raw))) {
          payload[col] = Number(raw)
        } else {
          payload[col] = raw
        }
      }
      await api.workbenchUpsert(writeNodeId, selectedTable, payload, true)
      notify(
        `已向「${displayNodeName(nodeNameMap, writeNodeId)}」写入表 ${selectedTable}，并触发跨级同步！`,
        'success',
      )
      await loadAll(selectedTable)
      onRefresh()
    } catch (err: unknown) {
      notify(`写入失败：${(err as Error).message}`, 'error')
    } finally {
      setBusy(false)
    }
  }

  const handleDelete = async (nodeId: string, pk: string) => {
    const nodeName = displayNodeName(nodeNameMap, nodeId)
    if (
      !window.confirm(
        `确定要从「${nodeName}」删除表 ${selectedTable} 中主键为 [${pk}] 的数据行吗？\n\n注意：若该表已开启同步，删除操作会自动同步至关联的上/下级服务器数据库！`,
      )
    ) {
      return
    }
    setBusy(true)
    try {
      await api.workbenchDelete(nodeId, selectedTable, pk, true)
      notify(`已从「${nodeName}」删除 ${selectedTable}[${pk}]，删除事件已同步！`, 'success')
      await loadAll(selectedTable)
      onRefresh()
    } catch (err: unknown) {
      notify(`删除失败：${(err as Error).message}`, 'error')
    } finally {
      setBusy(false)
    }
  }

  const handleSimConflict = async (scenario: 'manual_finance' | 'field_merge_order') => {
    setBusy(true)
    try {
      await api.simulateConflict(scenario)
      if (scenario === 'field_merge_order') {
        setSelectedTable('biz_work_orders')
        notify('已模拟集团修改状态 + 站级离线修改备注的并发冲突，字段无损合并已自动完成！', 'success')
      } else {
        setSelectedTable('biz_finance_audit')
        notify('已模拟集团与站级并发修改财务金额，已进入人工仲裁队列！', 'warning')
        onNavigate('conflicts')
      }
      await loadAll(scenario === 'field_merge_order' ? 'biz_work_orders' : 'biz_finance_audit')
      onRefresh()
    } catch (err: unknown) {
      notify(`演练失败：${(err as Error).message}`, 'error')
    } finally {
      setBusy(false)
    }
  }

  const handleInjectDrift = async () => {
    setBusy(true)
    try {
      const res = await api.injectDrift('station-e1', 'biz_work_orders')
      notify(`已在上海一号站注入静默底层篡改（${res.pk_value}），可前往【一致性对账修复】体验一键检出与修复！`, 'warning')
      await loadAll('biz_work_orders')
      onNavigate('reconcile')
    } catch (err: unknown) {
      notify(`注入失败：${(err as Error).message}`, 'error')
    } finally {
      setBusy(false)
    }
  }

  return (
    <div>
      <div className="page-tip">
        <strong>使用说明：</strong>
        本页面可同时直连查看所有已接入服务器的独立数据库内容，并向任意指定服务器直接新增、修改或删除记录，直观验证跨级双向同步、兄弟站数据隔离、排除列与行过滤效果。
      </div>

      {/* Write & Table Switcher */}
      <div className="card">
        <div className="card-header">
          <div className="card-title">
            <Zap size={17} color="#d97706" />
            <span>多节点独立数据库实时查询与写入</span>
          </div>
          <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap' }}>
            {isDemoCluster && (
              <>
                <button className="btn btn-sm btn-success" disabled={busy} onClick={() => handleSimConflict('field_merge_order')}>
                  <GitMerge size={13} /> 演练字段无损合并
                </button>
                <button className="btn btn-sm btn-warning" disabled={busy} onClick={() => handleSimConflict('manual_finance')}>
                  <ShieldAlert size={13} /> 演练高敏人工仲裁
                </button>
                <button className="btn btn-sm btn-danger" disabled={busy} onClick={handleInjectDrift}>
                  <Play size={13} /> 注入漂移测试对账
                </button>
              </>
            )}
            <button className="btn btn-sm" onClick={() => setShowAllCols((v) => !v)}>
              <Columns size={13} /> {showAllCols ? '切换为精简列（前 6 列）' : '展开显示全部列'}
            </button>
          </div>
        </div>
        <div className="card-body">
          <div style={{ display: 'flex', gap: 12, flexWrap: 'wrap', alignItems: 'flex-end', marginBottom: 14 }}>
            <div className="field" style={{ minWidth: 260 }}>
              <label>选择要查看和操作的业务表</label>
              <select
                className="select"
                value={selectedTable}
                onChange={(e) => setSelectedTable(e.target.value)}
              >
                {groupedTables.enabled.length > 0 && (
                  <optgroup label="已启用同步的业务表">
                    {groupedTables.enabled.map((t) => (
                      <option key={t.name} value={t.name}>
                        【已同步】{t.name}
                      </option>
                    ))}
                  </optgroup>
                )}
                {groupedTables.disabled.length > 0 && (
                  <optgroup label="已停用规则的表">
                    {groupedTables.disabled.map((t) => (
                      <option key={t.name} value={t.name}>
                        【已停用】{t.name}
                      </option>
                    ))}
                  </optgroup>
                )}
                {groupedTables.localOnly.length > 0 && (
                  <optgroup label="未配置同步的表（仅本地）">
                    {groupedTables.localOnly.map((t) => (
                      <option key={t.name} value={t.name}>
                        【未同步】{t.name}
                      </option>
                    ))}
                  </optgroup>
                )}
              </select>
            </div>

            <div className="field" style={{ minWidth: 260 }}>
              <label>选择直接写入的目标服务器</label>
              <select className="select" value={writeNodeId} onChange={(e) => setWriteNodeId(e.target.value)}>
                {nodes.map((n) => (
                  <option key={n.id} value={n.id}>
                    {levelLabel(n.level)} · {n.name}
                  </option>
                ))}
              </select>
            </div>

            <button className="btn" onClick={() => loadAll(selectedTable)}>
              <RefreshCw size={14} /> 刷新全部节点库
            </button>
          </div>

          <form onSubmit={handleWrite} style={{ background: '#f8fafc', padding: 14, borderRadius: 8, border: '1px solid #e2e8f0' }}>
            <div style={{ fontSize: 12.5, fontWeight: 600, marginBottom: 6, color: '#1e293b' }}>
              向「{displayNodeName(nodeNameMap, writeNodeId)}」的独立数据库写入数据（若主键已存在则自动更新）
            </div>
            <div style={{ fontSize: 12, color: '#475569', marginBottom: 12 }}>
              {currentRule && currentRule.enabled ? (
                <>
                  当前表规则：<strong>{scopeLabel(currentRule.scope_type)}</strong>
                  {currentRule.owner_column ? `（归属列：${currentRule.owner_column}）` : ''}
                  {currentRule.exclude_columns && currentRule.exclude_columns.length > 0
                    ? ` · 排除不同步列：${currentRule.exclude_columns.join('、')}`
                    : ''}
                  {currentRule.row_filters && currentRule.row_filters.length > 0
                    ? ` · 仅同步满足：${currentRule.row_filters.map((f) => `${f.column} ${filterOpLabel(f.op)} ${String(f.value)}`).join(' 且 ')}`
                    : ''}
                </>
              ) : (
                '当前表未启用同步规则，写入的数据仅保存在所选单台服务器的本地数据库中。'
              )}
            </div>
            <div className="form-grid">
              {currentCols.map((col) => (
                <div className="field" key={col}>
                  <label>{col}</label>
                  <input
                    className="input"
                    value={formValues[col] ?? ''}
                    onChange={(e) => setFormValues({ ...formValues, [col]: e.target.value })}
                  />
                </div>
              ))}
            </div>
            <div style={{ marginTop: 12, display: 'flex', justifyContent: 'flex-end' }}>
              <button className="btn btn-primary" type="submit" disabled={busy}>
                <Plus size={14} /> 写入「{displayNodeName(nodeNameMap, writeNodeId)}」并同步全树
              </button>
            </div>
          </form>
        </div>
      </div>

      {/* Live Multi-Node Side-by-Side DB State */}
      <div className="grid-2">
        {nodes.map((n) => {
          const data = nodeData[n.id]
          const cols = data?.columns || currentCols
          const visibleCols = showAllCols ? cols : cols.slice(0, 6)
          return (
            <div className="card" key={n.id} style={{ marginBottom: 0 }}>
              <div className="card-header">
                <div className="card-title">
                  <Database size={15} color={n.level === 0 ? '#2563eb' : n.level === 1 ? '#7c3aed' : '#059669'} />
                  <span>{n.name}</span>
                  <span className={`badge ${levelBadgeClass(n.level)}`}>{levelLabel(n.level)}</span>
                  <span className={`badge ${n.online ? 'badge-green' : 'badge-red'}`}>
                    {n.online ? '在线' : '离线'}
                  </span>
                </div>
                <span className="badge badge-slate">共 {data?.rows.length ?? 0} 行</span>
              </div>
              <div className="table-wrap">
                <table>
                  <thead>
                    <tr>
                      {visibleCols.map((c) => (
                        <th key={c}>{c}</th>
                      ))}
                      <th>操作</th>
                    </tr>
                  </thead>
                  <tbody>
                    {!data || data.rows.length === 0 ? (
                      <tr>
                        <td colSpan={visibleCols.length + 1} style={{ textAlign: 'center', color: '#94a3b8', padding: 18 }}>
                          该节点数据库中暂无此表数据（受归属隔离或行过滤规则保护）
                        </td>
                      </tr>
                    ) : (
                      data.rows.map((row, idx) => {
                        const pkVal = String(row[data.pk_col] ?? idx)
                        return (
                          <tr key={pkVal}>
                            {visibleCols.map((c) => (
                              <td
                                key={c}
                                className={c === data.pk_col ? 'mono' : ''}
                                style={{ maxWidth: 180, overflow: 'hidden', textOverflow: 'ellipsis' }}
                                title={String(row[c] ?? '')}
                              >
                                {String(row[c] ?? '')}
                              </td>
                            ))}
                            <td>
                              <div style={{ display: 'flex', gap: 6 }}>
                                <button
                                  className="btn btn-sm"
                                  title="加载至上方表单进行编辑"
                                  onClick={() => {
                                    setWriteNodeId(n.id)
                                    const next: Record<string, string> = {}
                                    for (const k of data.columns) next[k] = String(row[k] ?? '')
                                    setFormValues(next)
                                  }}
                                >
                                  编辑
                                </button>
                                <button
                                  className="btn btn-sm btn-danger"
                                  title="从该节点删除并触发同步删除"
                                  disabled={busy}
                                  onClick={() => handleDelete(n.id, pkVal)}
                                >
                                  <Trash2 size={11} /> 删除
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
          )
        })}
      </div>
    </div>
  )
}
