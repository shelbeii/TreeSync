import React, { useState } from 'react'
import { AlertCircle, AlertTriangle, CheckCircle2, ChevronDown, ChevronUp, Layers, Sparkles } from 'lucide-react'
import { GraphDiagnostic, GraphDiff, GraphValidationReport } from '../../api/client'

interface Props {
  validation?: GraphValidationReport | null
  diff?: GraphDiff | null
  nodeCount: number
  edgeCount: number
  subgraphCount: number
  editMode: boolean
  savingDraft?: boolean
  draftSaveError?: string | null
  onRetrySaveDraft?: () => void
  onFocusDiagnostic: (diag: GraphDiagnostic) => void
  onOpenPublish?: () => void
}

export const GraphLintBar: React.FC<Props> = ({
  validation,
  diff,
  nodeCount,
  edgeCount,
  subgraphCount,
  editMode,
  savingDraft = false,
  draftSaveError = null,
  onRetrySaveDraft,
  onFocusDiagnostic,
  onOpenPublish,
}) => {
  const [expanded, setExpanded] = useState(false)
  const errors = validation?.errors || []
  const warnings = validation?.warnings || []
  const totalIssues = errors.length + warnings.length

  const changeCount =
    (diff?.added_nodes?.length || 0) +
    (diff?.updated_nodes?.length || 0) +
    (diff?.removed_nodes?.length || 0) +
    (diff?.added_edges?.length || 0) +
    (diff?.updated_edges?.length || 0) +
    (diff?.removed_edges?.length || 0) +
    (diff?.template_change ? 1 : 0)

  return (
    <div className={`gs-lint-bar ${errors.length > 0 ? 'has-errors' : warnings.length > 0 ? 'has-warnings' : 'is-clean'}`}>
      {expanded && totalIssues > 0 && (
        <div className="gs-lint-drawer">
          <div className="gs-lint-drawer-head">
            <span>静态图校验报告（Tarjan SCC 环路检测 · 策略收敛 · 脱敏隔离 · 汇聚防冲突）</span>
            <button type="button" className="btn btn-sm" onClick={() => setExpanded(false)}>
              收起
            </button>
          </div>
          <div className="gs-lint-list">
            {[...errors, ...warnings].map((diag, idx) => (
              <button
                key={`${diag.code}-${idx}`}
                type="button"
                className={`gs-lint-item ${diag.severity === 'error' ? 'is-error' : 'is-warning'}`}
                onClick={() => onFocusDiagnostic(diag)}
              >
                <div className="gs-lint-item-top">
                  {diag.severity === 'error' ? (
                    <AlertCircle size={14} color="#fb7185" />
                  ) : (
                    <AlertTriangle size={14} color="#fbbf24" />
                  )}
                  <span className="mono gs-lint-code">{diag.code}</span>
                  {diag.table && <span className="badge badge-slate">{diag.table}</span>}
                  <span className="gs-lint-msg">{diag.message}</span>
                </div>
                {diag.fix_hint && <div className="gs-lint-hint">修复建议：{diag.fix_hint}</div>}
              </button>
            ))}
          </div>
        </div>
      )}

      <div className="gs-lint-summary">
        <div className="gs-lint-stats">
          <span className="gs-lint-chip">
            <Layers size={12} /> {subgraphCount} 个子图
          </span>
          <span className="gs-lint-chip">{nodeCount} 节点</span>
          <span className="gs-lint-chip">{edgeCount} 连线</span>

          {errors.length > 0 ? (
            <button type="button" className="gs-lint-pill is-error" onClick={() => setExpanded((v) => !v)}>
              <AlertCircle size={13} />
              <span>{errors.length} 个阻断错误</span>
              {warnings.length > 0 && <span>· {warnings.length} 警告</span>}
              {expanded ? <ChevronDown size={13} /> : <ChevronUp size={13} />}
            </button>
          ) : warnings.length > 0 ? (
            <button type="button" className="gs-lint-pill is-warning" onClick={() => setExpanded((v) => !v)}>
              <AlertTriangle size={13} />
              <span>{warnings.length} 条风险提示</span>
              {expanded ? <ChevronDown size={13} /> : <ChevronUp size={13} />}
            </button>
          ) : (
            <span className="gs-lint-pill is-ok">
              <CheckCircle2 size={13} />
              <span>图论静态校验通过（零死循环风险）</span>
            </span>
          )}
        </div>

        <div className="gs-lint-right">
          {editMode && draftSaveError && (
            <span className="gs-lint-pill is-error" title={draftSaveError} role="alert">
              <AlertCircle size={12} />
              <span>草稿未保存</span>
              {onRetrySaveDraft && (
                <button
                  type="button"
                  className="btn btn-sm"
                  style={{ marginLeft: 4, padding: '1px 7px', fontSize: 11 }}
                  disabled={savingDraft}
                  onClick={onRetrySaveDraft}
                >
                  重试保存
                </button>
              )}
            </span>
          )}
          {editMode && diff?.has_changes && (
            <span className="gs-lint-diff-badge">
              <Sparkles size={12} />
              {diff.layout_only ? '仅画布布局微调' : `${changeCount} 项未发布变更`}
            </span>
          )}
          {editMode && onOpenPublish && (
            <button
              type="button"
              className="btn btn-primary btn-sm"
              disabled={savingDraft || errors.length > 0 || !diff?.has_changes}
              onClick={onOpenPublish}
              title={
                savingDraft
                  ? '正在保存草稿，请稍候…'
                  : errors.length > 0
                    ? '请先修复所有阻断错误再发布'
                    : '预览差异并原子发布至全图节点'
              }
            >
              {savingDraft ? '保存草稿中...' : '预览并原子发布'}
            </button>
          )}
        </div>
      </div>
    </div>
  )
}
