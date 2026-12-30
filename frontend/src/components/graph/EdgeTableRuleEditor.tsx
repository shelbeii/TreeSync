import React, { useEffect, useMemo, useState } from 'react'
import { AlertTriangle, Plus, Shield, Trash2 } from 'lucide-react'
import {
  ColumnTransform,
  ColumnTransformType,
  EdgeTableRule,
  FilterCondition,
  GraphConflictStrategy,
  GraphNodeTableInfo,
} from '../../api/client'
import { ThemeSelect } from '../ThemeSelect'
import {
  CONFLICT_STRATEGY_LABELS,
  FILTER_OP_LABELS,
  isWildcardPattern,
  TRANSFORM_TYPE_LABELS,
} from '../../utils/labels'

interface Props {
  rules: EdgeTableRule[]
  onChange: (next: EdgeTableRule[]) => void
  sourceTables?: GraphNodeTableInfo[]
  isBidirectional?: boolean
  readOnly?: boolean
  idPrefix?: string
}

const UNARY_OPS = new Set(['is_null', 'is_not_null'])

function parseCSV(raw: string): string[] {
  return raw
    .split(/[,，]/)
    .map((s) => s.trim())
    .filter(Boolean)
}

// Buffered CSV input so users can type trailing commas and spaces naturally without parseCSV swallowing them mid-typing.
const CsvListInput: React.FC<{
  values: string[] | undefined
  disabled?: boolean
  placeholder?: string
  onChange: (next: string[]) => void
}> = ({ values, disabled, placeholder, onChange }) => {
  const joined = (values || []).join(', ')
  const [raw, setRaw] = useState(joined)
  const [focused, setFocused] = useState(false)

  useEffect(() => {
    if (!focused) setRaw(joined)
  }, [joined, focused])

  return (
    <input
      className="input"
      disabled={disabled}
      value={focused ? raw : joined}
      placeholder={placeholder}
      onFocus={() => {
        setFocused(true)
        setRaw(joined)
      }}
      onBlur={() => {
        setFocused(false)
        const parsed = parseCSV(raw)
        onChange(parsed)
        setRaw(parsed.join(', '))
      }}
      onChange={(e) => {
        const val = e.target.value
        setRaw(val)
        onChange(parseCSV(val))
      }}
    />
  )
}

interface MappingRow {
  src: string
  dst: string
}

// Indexed column-mapping builder so editing a source column key never changes React key and steals input focus.
const ColumnMappingBuilder: React.FC<{
  mapping: Record<string, string> | undefined
  availCols: string[]
  colListId: string
  readOnly: boolean
  onChange: (next: Record<string, string>) => void
}> = ({ mapping, availCols, colListId, readOnly, onChange }) => {
  const [rows, setRows] = useState<MappingRow[]>(() =>
    Object.entries(mapping || {}).map(([src, dst]) => ({ src, dst })),
  )
  const serializedProp = JSON.stringify(mapping || {})
  const serializedLocal = useMemo(() => {
    const obj: Record<string, string> = {}
    for (const r of rows) {
      if (r.src.trim()) obj[r.src.trim()] = r.dst.trim()
    }
    return JSON.stringify(obj)
  }, [rows])

  useEffect(() => {
    if (serializedProp !== serializedLocal) {
      setRows(Object.entries(mapping || {}).map(([src, dst]) => ({ src, dst })))
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [serializedProp])

  const emit = (nextRows: MappingRow[]) => {
    setRows(nextRows)
    const rebuilt: Record<string, string> = {}
    for (const r of nextRows) {
      const k = r.src.trim()
      if (k) rebuilt[k] = r.dst.trim()
    }
    onChange(rebuilt)
  }

  const dupKeys = useMemo(() => {
    const counts = new Map<string, number>()
    for (const r of rows) {
      const k = r.src.trim()
      if (k) counts.set(k, (counts.get(k) || 0) + 1)
    }
    return new Set(Array.from(counts.entries()).filter(([, c]) => c > 1).map(([k]) => k))
  }, [rows])

  return (
    <div className="gs-sub-builder">
      <div className="gs-sub-builder-head">
        <span>列重命名映射 Column Mapping ({rows.length})</span>
        {!readOnly && (
          <button
            type="button"
            className="btn btn-sm"
            onClick={() => {
              const used = new Set(rows.map((r) => r.src.trim()))
              const defaultKey = availCols.find((c) => !used.has(c)) || `col_${rows.length + 1}`
              emit([...rows, { src: defaultKey, dst: `${defaultKey}_dst` }])
            }}
          >
            <Plus size={11} /> 添加列映射
          </button>
        )}
      </div>
      {dupKeys.size > 0 && (
        <div style={{ fontSize: 11.5, color: '#fbbf24', marginBottom: 4 }}>
          存在重复源列名：{Array.from(dupKeys).join('、')}（仅保留最后一条映射）
        </div>
      )}
      {rows.map((row, mIdx) => (
        <div key={mIdx} className="gs-builder-row">
          <input
            className="input"
            list={colListId}
            disabled={readOnly}
            value={row.src}
            placeholder="源列名"
            style={{ flex: 1 }}
            onChange={(e) => {
              const next = rows.map((r, i) => (i === mIdx ? { ...r, src: e.target.value } : r))
              emit(next)
            }}
          />
          <span style={{ fontSize: 12, opacity: 0.7 }}>→</span>
          <input
            className="input"
            disabled={readOnly}
            value={row.dst}
            placeholder="目标列名"
            style={{ flex: 1 }}
            onChange={(e) => {
              const next = rows.map((r, i) => (i === mIdx ? { ...r, dst: e.target.value } : r))
              emit(next)
            }}
          />
          {!readOnly && (
            <button
              type="button"
              className="btn btn-sm"
              onClick={() => emit(rows.filter((_, i) => i !== mIdx))}
            >
              <Trash2 size={11} />
            </button>
          )}
        </div>
      ))}
    </div>
  )
}

import { isEdgeTableRuleLossy } from './graphRuleUtils'
export { isEdgeTableRuleLossy } from './graphRuleUtils'

export const EdgeTableRuleEditor: React.FC<Props> = ({
  rules,
  onChange,
  sourceTables = [],
  isBidirectional = false,
  readOnly = false,
  idPrefix = 'etr',
}) => {
  const tableInfoMap = useMemo(() => {
    const m = new Map<string, GraphNodeTableInfo>()
    for (const t of sourceTables) m.set(t.name, t)
    return m
  }, [sourceTables])

  const updateRule = (idx: number, patch: Partial<EdgeTableRule>) => {
    onChange(rules.map((r, i) => (i === idx ? { ...r, ...patch } : r)))
  }

  const removeRule = (idx: number) => {
    onChange(rules.filter((_, i) => i !== idx))
  }

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 10 }}>
      {rules.map((rule, idx) => {
        const tblInfo = tableInfoMap.get(rule.source_table)
        const availCols = tblInfo?.columns || []
        const isWildcard = isWildcardPattern(rule.source_table)
        const isRenamed = Boolean(rule.target_table && rule.target_table !== rule.source_table)
        const hasLossy = isEdgeTableRuleLossy(rule)
        const colListId = `${idPrefix}-cols-${idx}`
        const tblListId = `${idPrefix}-tbls-${idx}`

        return (
          <div key={`${idPrefix}-${rule.id || idx}`} className="gs-rule-card">
            <datalist id={colListId}>
              {availCols.map((c) => (
                <option key={c} value={c} />
              ))}
            </datalist>
            <datalist id={tblListId}>
              <option value="*" />
              {sourceTables.map((t) => (
                <option key={t.name} value={t.name} />
              ))}
            </datalist>

            <div className="gs-rule-card-head">
              <div style={{ display: 'flex', alignItems: 'center', gap: 8, flexWrap: 'wrap' }}>
                <input
                  type="checkbox"
                  disabled={readOnly}
                  checked={rule.enabled}
                  onChange={(e) => updateRule(idx, { enabled: e.target.checked })}
                />
                <span className="mono" style={{ fontWeight: 700, fontSize: 13 }}>
                  {rule.source_table || '未指定表'}
                </span>
                {isWildcard && <span className="badge badge-cyan">通配规则</span>}
                {rule.target_table && <span className="badge badge-purple">→ {rule.target_table}</span>}
                {hasLossy && (
                  <span className="badge badge-amber">
                    <Shield size={10} /> 含转换/裁剪
                  </span>
                )}
              </div>
              {!readOnly && (
                <button
                  type="button"
                  className="btn btn-sm btn-danger"
                  title="删除该表规则"
                  onClick={() => removeRule(idx)}
                >
                  <Trash2 size={12} />
                </button>
              )}
            </div>

            {isBidirectional && hasLossy && (
              <div className="banner banner-danger" style={{ margin: '10px 0 4px', padding: '8px 12px', fontSize: 12 }}>
                <AlertTriangle size={14} style={{ flexShrink: 0 }} />
                <span>当前边为「双向同步」，但该规则包含表改名/脱敏转换/列映射等不可逆变更——静态校验将阻断发布，请改为单向同步或移除有损转换。</span>
              </div>
            )}

            <div className="form-grid-3" style={{ marginTop: 10 }}>
              <div className="form-field">
                <label>源端表名 (* / biz_*)</label>
                <input
                  className="input mono"
                  list={tblListId}
                  disabled={readOnly}
                  value={rule.source_table}
                  onChange={(e) => {
                    const val = e.target.value
                    const info = tableInfoMap.get(val)
                    const renamed = Boolean(rule.target_table && rule.target_table !== val)
                    updateRule(idx, {
                      source_table: val,
                      ...(info?.primary_keys?.length ? { primary_key: info.primary_keys.join(',') } : {}),
                      ...(renamed ? { sync_ddl: false } : {}),
                    })
                  }}
                />
              </div>
              <div className="form-field">
                <label>目标端表名（留空同名）</label>
                <input
                  className="input mono"
                  disabled={readOnly}
                  value={rule.target_table || ''}
                  onChange={(e) => {
                    const nextTarget = e.target.value
                    const renamed = Boolean(nextTarget && nextTarget !== rule.source_table)
                    updateRule(idx, {
                      target_table: nextTarget,
                      ...(renamed ? { sync_ddl: false } : {}),
                    })
                  }}
                  placeholder="例如 ods_orders"
                />
              </div>
              <div className="form-field">
                <label>冲突解决策略</label>
                <ThemeSelect
                  value={rule.conflict_strategy || 'HLC_LWW'}
                  disabled={readOnly}
                  options={Object.entries(CONFLICT_STRATEGY_LABELS).map(([value, label]) => ({
                    value,
                    label:
                      isBidirectional && (value === 'SOURCE_WINS' || value === 'TARGET_WINS')
                        ? `${label}（双向边禁用）`
                        : label,
                    disabled: isBidirectional && (value === 'SOURCE_WINS' || value === 'TARGET_WINS'),
                  }))}
                  onValueChange={(v) => updateRule(idx, { conflict_strategy: v as GraphConflictStrategy })}
                />
              </div>
            </div>

            <div className="form-grid-3" style={{ marginTop: 10 }}>
              <div className="form-field">
                <label title="通配规则可留空自动探测单/联合主键">源表主键列</label>
                <input
                  className="input mono"
                  list={colListId}
                  disabled={readOnly}
                  value={rule.primary_key || ''}
                  onChange={(e) => updateRule(idx, { primary_key: e.target.value })}
                  placeholder="order_id（通配可留空）"
                />
              </div>
              <div className="form-field">
                <label title="多源汇聚防主键冲突时可指定目标联合主键">目标表主键（可选）</label>
                <input
                  className="input mono"
                  disabled={readOnly}
                  value={rule.target_primary_key || ''}
                  onChange={(e) => updateRule(idx, { target_primary_key: e.target.value })}
                  placeholder="_src_node,order_id"
                />
              </div>
              <div className="form-field">
                <label>表结构差异策略</label>
                <ThemeSelect
                  value={rule.schema_mismatch_policy || 'IGNORE_EXTRA_COLS'}
                  disabled={readOnly}
                  options={[
                    { value: 'IGNORE_EXTRA_COLS', label: '忽略目标缺失列（推荐）' },
                    { value: 'SEND_TO_DLQ', label: '严格校验（缺列入 DLQ）' },
                  ]}
                  onValueChange={(v) =>
                    updateRule(idx, { schema_mismatch_policy: v as EdgeTableRule['schema_mismatch_policy'] })
                  }
                />
              </div>
            </div>

            <div className="form-grid-2" style={{ marginTop: 10 }}>
              <div className="form-field">
                <label>列白名单 Include（逗号分隔，留空全列）</label>
                <CsvListInput
                  disabled={readOnly}
                  values={rule.include_columns}
                  onChange={(next) => updateRule(idx, { include_columns: next })}
                  placeholder="order_id, status, amount"
                />
              </div>
              <div className="form-field">
                <label>列黑名单 Exclude（逗号分隔）</label>
                <CsvListInput
                  disabled={readOnly}
                  values={rule.exclude_columns}
                  onChange={(next) => updateRule(idx, { exclude_columns: next })}
                  placeholder="secret_cost, local_cache_tag"
                />
              </div>
            </div>

            {isWildcard && (
              <div className="form-field" style={{ marginTop: 8 }}>
                <label>通配排除表（Exclude Tables，逗号分隔，支持通配如 tmp_*）</label>
                <CsvListInput
                  disabled={readOnly}
                  values={rule.exclude_tables}
                  onChange={(next) => updateRule(idx, { exclude_tables: next })}
                  placeholder="tmp_*, sys_audit_log"
                />
              </div>
            )}

            <div style={{ display: 'flex', gap: 16, flexWrap: 'wrap', marginTop: 8 }}>
              <label
                className="gs-switch-row"
                style={{ fontSize: 12, opacity: isRenamed ? 0.55 : 1 }}
                title={isRenamed ? '表改名规则暂不支持自动同步 DDL' : '开启后将增量加表/加列安全 DDL 自动同步到目标端'}
              >
                <input
                  type="checkbox"
                  disabled={readOnly || isRenamed}
                  checked={Boolean(rule.sync_ddl) && !isRenamed}
                  onChange={(e) => updateRule(idx, { sync_ddl: e.target.checked })}
                />
                <span>安全 DDL 同步（加表/加列）{isRenamed ? '（改名表不支持）' : ''}</span>
              </label>
              <label className="gs-switch-row" style={{ fontSize: 12 }}>
                <input
                  type="checkbox"
                  disabled={readOnly}
                  checked={Boolean(rule.auto_discover)}
                  onChange={(e) => updateRule(idx, { auto_discover: e.target.checked })}
                />
                <span>自动发现新增表/列</span>
              </label>
            </div>

            {/* Column Mapping Builder */}
            <ColumnMappingBuilder
              mapping={rule.column_mapping}
              availCols={availCols}
              colListId={colListId}
              readOnly={readOnly}
              onChange={(rebuilt) => updateRule(idx, { column_mapping: rebuilt })}
            />

            {/* Column Transforms Builder */}
            <div className="gs-sub-builder">
              <div className="gs-sub-builder-head">
                <span>列脱敏与字段注入转换 ({rule.column_transforms?.length || 0})</span>
                {!readOnly && (
                  <button
                    type="button"
                    className="btn btn-sm"
                    onClick={() =>
                      updateRule(idx, {
                        column_transforms: [
                          ...(rule.column_transforms || []),
                          { column: availCols.includes('phone') ? 'phone' : (availCols[0] || 'phone'), type: 'MASK_PHONE' },
                        ],
                      })
                    }
                  >
                    <Plus size={11} /> 添加列转换
                  </button>
                )}
              </div>
              {(rule.column_transforms || []).map((tf: ColumnTransform, tIdx: number) => (
                <div key={tIdx} className="gs-builder-row">
                  <input
                    className="input mono"
                    list={colListId}
                    disabled={readOnly}
                    value={tf.column}
                    placeholder="列名（如 phone）"
                    style={{ width: 156, flex: '0 0 156px' }}
                    onChange={(e) => {
                      const next = [...(rule.column_transforms || [])]
                      next[tIdx] = { ...tf, column: e.target.value }
                      updateRule(idx, { column_transforms: next })
                    }}
                  />
                  <div style={{ flex: 1, minWidth: 0 }}>
                    <ThemeSelect
                      value={tf.type}
                      disabled={readOnly}
                      options={Object.entries(TRANSFORM_TYPE_LABELS).map(([value, label]) => ({ value, label }))}
                      onValueChange={(v) => {
                        const nextType = v as ColumnTransformType
                        const next = [...(rule.column_transforms || [])]
                        next[tIdx] =
                          nextType === 'CONST_VALUE'
                            ? { ...tf, type: nextType }
                            : { column: tf.column, type: nextType }
                        updateRule(idx, { column_transforms: next })
                      }}
                    />
                  </div>
                  {tf.type === 'CONST_VALUE' && (
                    <input
                      className="input"
                      disabled={readOnly}
                      value={String(tf.value ?? '')}
                      placeholder="常量值"
                      style={{ width: 120, flex: '0 0 120px' }}
                      onChange={(e) => {
                        const next = [...(rule.column_transforms || [])]
                        next[tIdx] = { ...tf, value: e.target.value }
                        updateRule(idx, { column_transforms: next })
                      }}
                    />
                  )}
                  {!readOnly && (
                    <button
                      type="button"
                      className="btn btn-sm"
                      onClick={() => {
                        const next = (rule.column_transforms || []).filter((_, i) => i !== tIdx)
                        updateRule(idx, { column_transforms: next })
                      }}
                    >
                      <Trash2 size={11} />
                    </button>
                  )}
                </div>
              ))}
            </div>

            {/* Row Filters Builder */}
            <div className="gs-sub-builder">
              <div className="gs-sub-builder-head">
                <span>行级过滤条件 ({rule.row_filters?.length || 0})</span>
                {!readOnly && (
                  <button
                    type="button"
                    className="btn btn-sm"
                    onClick={() =>
                      updateRule(idx, {
                        row_filters: [...(rule.row_filters || []), { column: 'status', op: '!=', value: 'DRAFT' }],
                      })
                    }
                  >
                    <Plus size={11} /> 添加过滤条件
                  </button>
                )}
              </div>
              {(rule.row_filters || []).map((flt: FilterCondition, fIdx: number) => {
                const isUnary = UNARY_OPS.has(flt.op)
                return (
                  <div key={fIdx} className="gs-builder-row">
                    <input
                      className="input mono"
                      list={colListId}
                      disabled={readOnly}
                      value={flt.column}
                      placeholder="列名"
                      style={{ width: 136, flex: '0 0 136px' }}
                      onChange={(e) => {
                        const next = [...(rule.row_filters || [])]
                        next[fIdx] = { ...flt, column: e.target.value }
                        updateRule(idx, { row_filters: next })
                      }}
                    />
                    <div style={{ width: 140, flex: '0 0 140px' }}>
                      <ThemeSelect
                        value={flt.op}
                        disabled={readOnly}
                        options={Object.entries(FILTER_OP_LABELS).map(([value, label]) => ({ value, label }))}
                        onValueChange={(v) => {
                          const next = [...(rule.row_filters || [])]
                          next[fIdx] = UNARY_OPS.has(v) ? { column: flt.column, op: v, value: null } : { ...flt, op: v }
                          updateRule(idx, { row_filters: next })
                        }}
                      />
                    </div>
                    {!isUnary ? (
                      <input
                        className="input"
                        disabled={readOnly}
                        value={String(flt.value ?? '')}
                        placeholder={flt.op === 'in' || flt.op === 'not_in' ? '多值用逗号分隔（如 A,B）' : '值（如 DRAFT / PAID）'}
                        style={{ flex: 1 }}
                        onChange={(e) => {
                          const next = [...(rule.row_filters || [])]
                          next[fIdx] = { ...flt, value: e.target.value }
                          updateRule(idx, { row_filters: next })
                        }}
                      />
                    ) : (
                      <span style={{ flex: 1, fontSize: 11.5, color: 'var(--text-muted)', paddingLeft: 6 }}>
                        无需填写对比值（一元判空）
                      </span>
                    )}
                    {!readOnly && (
                      <button
                        type="button"
                        className="btn btn-sm"
                        onClick={() => {
                          const next = (rule.row_filters || []).filter((_, i) => i !== fIdx)
                          updateRule(idx, { row_filters: next })
                        }}
                      >
                        <Trash2 size={11} />
                      </button>
                    )}
                  </div>
                )
              })}
            </div>
          </div>
        )
      })}
    </div>
  )
}
