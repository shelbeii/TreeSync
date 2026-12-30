import { useRef, useState } from 'react'
import { api, APIError, SyncRule, TopologyNode, WholeDBBootstrapPreview, WholeDBTableBootstrap } from '../api/client'
import { Modal } from './Modal'
import { ThemeSelect } from './ThemeSelect'

interface Props {
  sources: TopologyNode[]
  targets: TopologyNode[]
  preferredSource?: string
  rule?: SyncRule
  onClose: () => void
  onRefresh: () => void
  onComplete?: () => void
}

interface TargetCheck {
  targetId: string
  preview?: WholeDBBootstrapPreview
  error?: string
}

interface Attempt {
  tables: string[]
  results: ReadonlyMap<string, WholeDBTableBootstrap>
  error?: string
  stale?: boolean
}

const errorMessage = (error: unknown) => error instanceof Error ? error.message : String(error)

export function BootstrapDialog({ sources, targets, preferredSource, rule, onClose, onRefresh, onComplete }: Props) {
  const [source, setSource] = useState(sources.find((n) => n.id === preferredSource)?.id || sources[0]?.id || '')
  const [target, setTarget] = useState(targets.length === 1 ? targets[0].id : '')
  const [ddl, setDDL] = useState(!rule || !!rule.sync_ddl)
  const [checks, setChecks] = useState<{ key: string; targets: TargetCheck[] }>()
  const [attempts, setAttempts] = useState<Record<string, Attempt>>({})
  const [version, setVersion] = useState(0)
  const [consent, setConsent] = useState(false)
  const [busy, setBusy] = useState<'checking' | 'running'>()
  const pending = useRef(false)
  const hasAttempts = Object.keys(attempts).length > 0
  const retryTargets = Object.entries(attempts).flatMap(([targetId, attempt]) => {
    const tables = attempt.tables.filter((table) => !attempt.results.has(table) || attempt.results.get(table)?.error)
    return tables.length ? [{ targetId, tables }] : []
  })
  const retryTargetIdSet = new Set(retryTargets.map((item) => item.targetId))
  const availableTargetNodes = hasAttempts
    ? targets.filter((n) => n.id !== source && retryTargetIdSet.has(n.id))
    : targets.filter((n) => n.id !== source)
  const effectiveTarget =
    hasAttempts && retryTargets.length === 1
      ? retryTargets[0].targetId
      : !hasAttempts && availableTargetNodes.length === 1 && !target
        ? availableTargetNodes[0].id
        : target
  const selected = targets.filter((n) => n.id !== source && (effectiveTarget === '*' || n.id === effectiveTarget))
  const key = JSON.stringify([source, selected.map((n) => n.id).sort(), ddl, rule?.id])
  const currentChecks = checks?.key === key ? checks.targets : []
  const narrowing = currentChecks.some((item) => item.preview?.has_narrowing_risks)
  const canRun = currentChecks.length > 0 && currentChecks.every((item) => !item.error && selected.some((n) => n.id === item.targetId)) && (!narrowing || consent)
  const checkedVersions = new Set(
    currentChecks
      .map((item) => item.preview?.config_version)
      .filter((v): v is number => typeof v === 'number' && v > 0),
  )
  const validSource = sources.some((n) => n.id === source)
  const selectedRetries = retryTargets.filter((item) => selected.some((n) => n.id === item.targetId))

  const resetCheck = () => {
    setChecks(undefined)
    setConsent(false)
  }

  const check = async () => {
    if (pending.current || !validSource || !selected.length) return
    const requests = hasAttempts ? selectedRetries : selected.map((n) => ({ targetId: n.id, tables: undefined }))
    if (!requests.length) return
    pending.current = true
    resetCheck()
    setBusy('checking')
    try {
      const results = await Promise.all(requests.map(async ({ targetId, tables }): Promise<TargetCheck> => {
        try {
          const preview = await api.previewBootstrap(source, targetId, ddl, {
            rule_id: rule?.id, tables, config_version: version || undefined,
          })
          const previewsByTable = new Map(preview.table_previews?.map((t) => [t.table_name, t]))
          let error: string | undefined
          if (preview.source_node_id !== source || preview.target_node_id !== targetId ||
              (preview.rule_id || '') !== (rule?.id || '') || !(preview.config_version > 0) ||
              (version > 0 && preview.config_version !== version)) {
            error = '预检返回的节点、规则或版本与请求不一致，请重新打开初始化窗口。'
          } else if (!preview.tables?.length) {
            error = '源库没有符合当前范围的同步表。'
          } else if (tables && (tables.length !== preview.tables.length || tables.some((t) => !preview.tables.includes(t)))) {
            error = '待重试表的范围已改变，请重新核对。'
          } else if (preview.tables.some((t) => !previewsByTable.has(t) || previewsByTable.get(t)?.precheck_error)) {
            error = '目标库存在未通过的表结构检查，请查看逐表结果。'
          } else if (preview.table_previews?.some((t) => t.missing_table && !(t.will_sync_ddl ?? ddl))) {
            error = rule ? '目标库缺表。请先补表，或更新规则的结构同步设置后重新预检查。' : '目标库缺表。请先补表，或开启结构同步并重新预检查。'
          }
          return { targetId, preview, error }
        } catch (error) {
          return {
            targetId,
            error: error instanceof APIError && error.status === 409
              ? '配置版本已变更，请重新打开窗口核对当前范围。'
              : errorMessage(error),
          }
        }
      }))
      setChecks({ key, targets: results })
    } finally {
      pending.current = false
      setBusy(undefined)
    }
  }

  const run = async () => {
    if (pending.current || !canRun || checkedVersions.size !== 1 || !validSource || !selected.length) return
    pending.current = true
    setBusy('running')
    const next = { ...attempts }
    const configVersion = currentChecks[0].preview!.config_version
    setVersion(configVersion)
    try {
      for (const { targetId, preview } of currentChecks) {
        if (!preview) continue
        const previous = next[targetId] || { tables: preview.tables, results: new Map<string, WholeDBTableBootstrap>() }
        try {
          const result = await api.bootstrapWholeDB(source, targetId, ddl, {
            rule_id: rule?.id,
            config_version: configVersion,
            tables: preview.tables,
            allow_narrowing: preview.has_narrowing_risks && consent,
          })
          if (result.source_node_id !== source || result.target_node_id !== targetId ||
              result.config_version !== configVersion || (result.rule_id || '') !== (rule?.id || '')) {
            throw new Error('返回的节点、规则或配置版本不一致。')
          }
          const requested = new Set(preview.tables)
          const results = new Map(previous.results)
          for (const table of result.tables || []) {
            if (requested.has(table.table_name)) results.set(table.table_name, table)
          }
          next[targetId] = { tables: previous.tables, results }
        } catch (error) {
          next[targetId] = { ...previous, error: errorMessage(error), stale: error instanceof APIError && error.status === 409 }
        }
        setAttempts({ ...next })
      }
      if (Object.values(next).every((a) => !a.error && a.tables.every((name) => a.results.has(name) && !a.results.get(name)?.error))) {
        onComplete?.()
      }
      onRefresh()
    } finally {
      resetCheck()
      pending.current = false
      setBusy(undefined)
    }
  }

  const name = (id: string) => targets.find((n) => n.id === id)?.name || id
  return (
    <Modal
      open
      title={rule ? `存量初始化 · ${rule.name || rule.table_name}` : '整库初始化'}
      subtitle="先确认目标和表结构，再执行存量同步。"
      width={720}
      closeDisabled={!!busy}
      onClose={() => { if (!pending.current) onClose() }}
      footer={(
        <>
          <button className="btn" onClick={onClose} disabled={!!busy}>{hasAttempts ? '关闭' : '取消'}</button>
          <button className="btn" onClick={check} disabled={!!busy || !validSource || !selected.length || (hasAttempts && !selectedRetries.length)}>
            {busy === 'checking' ? '正在预检查…' : hasAttempts ? '预检未成功的表' : currentChecks.length ? '重新预检查' : '预检查'}
          </button>
          <button className="btn btn-primary" onClick={run} disabled={!!busy || !canRun || checkedVersions.size !== 1 || !validSource}>
            {busy === 'running' ? '正在初始化…' : hasAttempts ? '重试已预检的表' : '开始初始化'}
          </button>
        </>
      )}
    >
      <div className="operation-fields">
        <label>源节点
          <ThemeSelect
            className="select"
            value={source}
            disabled={!!busy || hasAttempts || (sources.length === 1 && source === sources[0].id)}
            onChange={(e) => { setSource(e.target.value); resetCheck() }}
          >
            <option value="" disabled>请选择源节点</option>
            {sources.filter((n) => n.id !== effectiveTarget).map((n) => <option key={n.id} value={n.id}>{n.name}（{n.id}）</option>)}
          </ThemeSelect>
        </label>
        <label>目标节点
          <ThemeSelect
            className="select"
            value={effectiveTarget}
            disabled={
              !!busy ||
              availableTargetNodes.length === 0 ||
              (availableTargetNodes.length === 1 && effectiveTarget === availableTargetNodes[0].id && (!hasAttempts || retryTargets.length <= 1)) ||
              (hasAttempts && !retryTargets.length)
            }
            onChange={(e) => { setTarget(e.target.value); resetCheck() }}
          >
            <option value="" disabled>{availableTargetNodes.length ? '请选择目标节点' : '没有可用目标节点'}</option>
            {(availableTargetNodes.length > 1 || (!hasAttempts && effectiveTarget === '*')) && (
              <option value="*">{hasAttempts ? '全部待重试节点' : '全部在线下级节点'}</option>
            )}
            {!hasAttempts && effectiveTarget && effectiveTarget !== '*' && !targets.some((n) => n.id === effectiveTarget) && (
              <option value={effectiveTarget} disabled>{effectiveTarget}（当前不可用）</option>
            )}
            {availableTargetNodes.map((n) => <option key={n.id} value={n.id}>{n.name}（{n.id}）</option>)}
          </ThemeSelect>
        </label>
      </div>
      <label className="operation-check">
        <input type="checkbox" checked={ddl} disabled={!!busy || hasAttempts || !!rule} onChange={(e) => { setDDL(e.target.checked); resetCheck() }} />
        {rule ? `当前规则${rule.sync_ddl ? '启用' : '关闭'}结构同步` : '允许初始化补建缺表和缺列'}
      </label>
      {!rule && !ddl && <p className="page-tip">已启用结构同步的规则仍会对匹配表补建缺表和缺列。</p>}
      <div aria-live="polite" className="operation-results">
        {busy === 'checking' && <p>正在检查所选节点和表结构…</p>}
        {currentChecks.length > 0 && checkedVersions.size > 1 && <div className="page-tip">目标预检使用了不同配置版本，请重新预检查。</div>}
        {currentChecks.map(({ targetId, preview, error }) => (
          <section key={targetId} className="operation-result">
            <strong>{name(targetId)}{preview ? ` · 配置 v${preview.config_version} · ${preview.tables?.length || 0} 张表` : ''}</strong>
            {error && <p className="operation-error" role="alert">{error}</p>}
            {!!preview?.skipped_no_pk_tables?.length && <p>源库无主键而跳过：{preview.skipped_no_pk_tables.join('、')}</p>}
            {preview?.fk_has_cycle && <p>范围内存在外键环，执行时请关注逐表结果。</p>}
            {preview?.table_previews && <details open={!!error || preview.has_narrowing_risks}>
              <summary>查看表与结构检查结果</summary>
              <ul>{preview.table_previews.map((t) => <li key={t.table_name}>
                <code>{t.table_name}</code>{t.missing_table && (t.will_sync_ddl ?? ddl ? ' · 将补建缺表' : ' · 缺表')}
                {!!t.added_columns?.length && ` · 缺列：${t.added_columns.join('、')}`}
                {t.precheck_error && <span className="operation-error"> · {t.precheck_error}</span>}
                {t.has_narrowing && ' · 目标列长度或精度缩窄'}
                {!!t.column_issues?.length && <ul>{t.column_issues.map((i, index) => <li key={index}>{i.message}</li>)}</ul>}
                {!!t.unsafe_changes?.length && <ul>{t.unsafe_changes.map((change, index) => <li key={index}>{change}</li>)}</ul>}
              </li>)}</ul>
            </details>}
          </section>
        ))}
        {narrowing && <label className="operation-check">
          <input type="checkbox" checked={consent} disabled={!!busy} onChange={(e) => setConsent(e.target.checked)} />
          我已检查缩窄风险，确认在当前预检范围继续
        </label>}
        {Object.entries(attempts).map(([targetId, attempt]) => (
          <section key={targetId} className="operation-result">
            <strong>{name(targetId)} · 初始化结果</strong>
            {attempt.error && <p className="operation-error">{attempt.stale
              ? '配置版本已变更，本次请求被拒绝。请重新打开窗口核对当前范围。'
              : `未收到完整结果，目标库可能已经写入。${attempt.error}`}</p>}
            <ul>{attempt.tables.map((table) => {
              const result = attempt.results.get(table)
              return <li key={table}><code>{table}</code> · {result ? result.error
                ? <span className="operation-error">{result.error}{result.rows_applied > 0 && `（已确认写入 ${result.rows_applied} 行）`}</span>
                : `成功，最近一次写入 ${result.rows_applied} 行${result.table_created ? '，已建表' : ''}${result.columns_added > 0 ? `，补 ${result.columns_added} 列` : ''}`
                : '尚无确认结果'}</li>
            })}</ul>
          </section>
        ))}
        {retryTargets.some((item) => !targets.some((n) => n.id === item.targetId)) && <p>部分待重试节点当前未在线。</p>}
      </div>
    </Modal>
  )
}
