import React, { useEffect, useMemo, useState } from 'react'
import { CheckCircle2, ShieldCheck, Wrench } from 'lucide-react'
import { api, AuditReport, SyncRule, TopologyNode } from '../api/client'
import { buildNodeNameMap, displayNodeName, levelLabel, scopeLabel, ToastType } from '../utils/labels'

interface Props {
  onRefresh: () => void
  notify: (msg: string, type?: ToastType) => void
}

export const ReconcilePage: React.FC<Props> = ({ onRefresh, notify }) => {
  const [nodes, setNodes] = useState<TopologyNode[]>([])
  const [rules, setRules] = useState<SyncRule[]>([])
  const [sourceId, setSourceId] = useState('')
  const [targetId, setTargetId] = useState('')
  const [tableName, setTableName] = useState('')
  const [report, setReport] = useState<AuditReport | null>(null)
  const [busy, setBusy] = useState(false)

  const nodeNameMap = useMemo(() => buildNodeNameMap(nodes), [nodes])

  useEffect(() => {
    Promise.all([api.listNodes(), api.listRules()]).then(([n, r]) => {
      const nl = n.nodes || []
      const rl = (r.rules || []).filter((x) => x.enabled)
      setNodes(nl)
      setRules(rl)
      if (nl.length > 0) setSourceId((prev) => prev || nl[0].id)
      if (nl.length > 1) setTargetId((prev) => prev || nl[nl.length - 1].id)
      if (rl.length > 0) setTableName((prev) => prev || rl[0].table_name)
    })
  }, [])

  const runCompare = async () => {
    if (!sourceId || !targetId || !tableName) {
      notify('请先选择基准节点、待校验节点和业务表', 'warning')
      return
    }
    setBusy(true)
    try {
      const res = await api.reconcileCompare(sourceId, targetId, tableName)
      setReport(res)
      const srcName = displayNodeName(nodeNameMap, sourceId)
      const tgtName = displayNodeName(nodeNameMap, targetId)
      notify(
        res.consistent
          ? `对账通过：「${srcName}」与「${tgtName}」在表 ${tableName} 的归属数据 100% 完全一致！`
          : `检测到数据差异！目标缺失 ${res.missing_on_target.length} 行 / 多余 ${res.extra_on_target.length} 行 / 字段不一致 ${res.mismatched_rows.length} 行`,
        res.consistent ? 'success' : 'warning',
      )
    } catch (e: unknown) {
      notify(`对账失败：${(e as Error).message}`, 'error')
    } finally {
      setBusy(false)
    }
  }

  const runRepair = async () => {
    const srcName = displayNodeName(nodeNameMap, sourceId)
    const tgtName = displayNodeName(nodeNameMap, targetId)
    if (
      !window.confirm(
        `确定要以基准节点「${srcName}」为准，自动修复目标节点「${tgtName}」在表 ${tableName} 中的全部差异数据吗？`,
      )
    ) {
      return
    }
    setBusy(true)
    try {
      const res = await api.reconcileRepair(sourceId, targetId, tableName)
      setReport(res.report)
      notify(
        `一键修复完成！共下发 ${res.repaired_count} 条修复记录，当前核验结果：${res.report.consistent ? '100% 一致' : '仍有差异'}`,
        res.report.consistent ? 'success' : 'warning',
      )
      onRefresh()
    } catch (e: unknown) {
      notify(`修复失败：${(e as Error).message}`, 'error')
    } finally {
      setBusy(false)
    }
  }

  return (
    <div>
      <div className="page-tip">
        <strong>使用步骤：</strong>
        ① 选择「基准对比节点」（通常选集团级）与「待校验目标节点」（分公司或站级）；② 选择已启用同步的业务表并点击「运行分桶对账」；③ 如发现红色异常分桶，点击「一键修复全部差异」即可自动按基准节点补齐对齐。
      </div>

      <div className="card">
        <div className="card-header">
          <div className="card-title">
            <ShieldCheck size={17} color="#059669" />
            <span>16 分桶一致性巡检与一键自动修复</span>
          </div>
        </div>
        <div className="card-body">
          <div className="form-grid" style={{ alignItems: 'end' }}>
            <div className="field">
              <label>基准对比节点（通常选集团）</label>
              <select className="select" value={sourceId} onChange={(e) => setSourceId(e.target.value)}>
                {nodes.map((n) => (
                  <option key={n.id} value={n.id}>
                    {levelLabel(n.level)} · {n.name}
                  </option>
                ))}
              </select>
            </div>
            <div className="field">
              <label>待校验目标节点（分公司 / 站级）</label>
              <select className="select" value={targetId} onChange={(e) => setTargetId(e.target.value)}>
                {nodes
                  .filter((n) => n.id !== sourceId)
                  .map((n) => (
                    <option key={n.id} value={n.id}>
                      {levelLabel(n.level)} · {n.name}
                    </option>
                  ))}
              </select>
            </div>
            <div className="field">
              <label>校验业务表</label>
              <select className="select" value={tableName} onChange={(e) => setTableName(e.target.value)}>
                {rules.map((r) => (
                  <option key={r.table_name} value={r.table_name}>
                    {r.table_name}（{scopeLabel(r.scope_type)}）
                  </option>
                ))}
              </select>
            </div>
            <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap' }}>
              <button className="btn btn-primary" disabled={busy} onClick={runCompare}>
                <ShieldCheck size={14} /> 运行分桶对账
              </button>
              {report && !report.consistent && (
                <button className="btn btn-success" disabled={busy} onClick={runRepair}>
                  <Wrench size={14} /> 一键修复全部差异
                </button>
              )}
            </div>
          </div>
        </div>
      </div>

      {report && (
        <div className="card">
          <div className="card-header">
            <div className="card-title">
              {report.consistent ? (
                <CheckCircle2 size={18} color="#059669" />
              ) : (
                <Wrench size={18} color="#dc2626" />
              )}
              <span>
                对账报告：{displayNodeName(nodeNameMap, report.source_node_id)} ⇄{' '}
                {displayNodeName(nodeNameMap, report.target_node_id)} · 表 {report.table_name}
              </span>
            </div>
            <span className={`badge ${report.consistent ? 'badge-green' : 'badge-red'}`}>
              {report.consistent ? '100% 完全一致' : '检测到数据差异'}
            </span>
          </div>
          <div className="card-body">
            <div className="kpi-grid">
              <div className="kpi-card">
                <div className="kpi-label">基准归属行数</div>
                <div className="kpi-value">{report.source_row_count}</div>
              </div>
              <div className="kpi-card">
                <div className="kpi-label">目标实际行数</div>
                <div className="kpi-value">{report.target_row_count}</div>
              </div>
              <div className="kpi-card">
                <div className="kpi-label">校验一致行数</div>
                <div className="kpi-value" style={{ color: '#059669' }}>
                  {report.matched_count}
                </div>
              </div>
              <div className="kpi-card">
                <div className="kpi-label">缺失 / 多余 / 值偏差</div>
                <div className="kpi-value" style={{ color: report.consistent ? '#059669' : '#dc2626' }}>
                  {report.missing_on_target.length} / {report.extra_on_target.length} / {report.mismatched_rows.length}
                </div>
              </div>
            </div>

            <div style={{ fontSize: 12.5, fontWeight: 600, marginBottom: 8 }}>
              16 分桶摘要校验视图（绿色代表完全一致，红色代表存在差异）
            </div>
            <div className="bucket-grid" style={{ marginBottom: 18 }}>
              {report.buckets.map((b) => (
                <div key={b.bucket_id} className={`bucket-cell ${b.divergent ? 'bucket-drift' : 'bucket-ok'}`}>
                  <div style={{ fontWeight: 700 }}>分桶 #{b.bucket_id}</div>
                  <div>{b.row_count} 行</div>
                  <div className="mono" style={{ fontSize: 10, opacity: 0.8 }} title={`摘要值：${b.hash}`}>
                    {b.hash.slice(0, 8)}
                  </div>
                </div>
              ))}
            </div>

            {!report.consistent && (
              <div className="table-wrap">
                <table>
                  <thead>
                    <tr>
                      <th>差异类型</th>
                      <th>主键值</th>
                      <th>基准节点数据（{displayNodeName(nodeNameMap, report.source_node_id)}）</th>
                      <th>目标节点数据（{displayNodeName(nodeNameMap, report.target_node_id)}）</th>
                    </tr>
                  </thead>
                  <tbody>
                    {report.missing_on_target.map((d) => (
                      <tr key={`miss-${d.pk_value}`}>
                        <td>
                          <span className="badge badge-red">目标缺失</span>
                        </td>
                        <td className="mono">{d.pk_value}</td>
                        <td className="mono">{JSON.stringify(d.source_row)}</td>
                        <td>-</td>
                      </tr>
                    ))}
                    {report.mismatched_rows.map((d) => (
                      <tr key={`mis-${d.pk_value}`}>
                        <td>
                          <span className="badge badge-amber">字段值不一致</span>
                        </td>
                        <td className="mono">{d.pk_value}</td>
                        <td className="mono">{JSON.stringify(d.source_row)}</td>
                        <td className="mono">{JSON.stringify(d.target_row)}</td>
                      </tr>
                    ))}
                    {report.extra_on_target.map((d) => (
                      <tr key={`ext-${d.pk_value}`}>
                        <td>
                          <span className="badge badge-purple">目标多余脏行</span>
                        </td>
                        <td className="mono">{d.pk_value}</td>
                        <td>-</td>
                        <td className="mono">{JSON.stringify(d.target_row)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </div>
        </div>
      )}
    </div>
  )
}
