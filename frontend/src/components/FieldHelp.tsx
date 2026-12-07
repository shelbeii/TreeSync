import React, { useEffect, useLayoutEffect, useRef, useState } from 'react'
import { createPortal } from 'react-dom'
import { HelpCircle, Lightbulb, Sparkles, X } from 'lucide-react'

export interface FieldHelpDoc {
  title: string
  summary: string
  options?: { label: string; desc: string }[]
  examples: string[]
  tip?: string
}

interface FieldHelpProps {
  doc: FieldHelpDoc
  buttonLabel?: string
}

export const FieldHelp: React.FC<FieldHelpProps> = React.memo(({ doc, buttonLabel }) => {
  const [open, setOpen] = useState(false)
  const [pos, setPos] = useState<{
    top?: number
    bottom?: number
    left: number
    width: number
    maxBodyHeight: number
  }>({
    top: 80,
    left: 16,
    width: 400,
    maxBodyHeight: 360,
  })
  const btnRef = useRef<HTMLButtonElement>(null)
  const popRef = useRef<HTMLDivElement>(null)

  const updatePosition = () => {
    const btn = btnRef.current
    if (!btn) return
    const rect = btn.getBoundingClientRect()
    const width = Math.min(430, window.innerWidth - 28)
    let left = Math.round(rect.left - 16)
    if (left + width > window.innerWidth - 14) {
      left = Math.round(window.innerWidth - width - 14)
    }
    if (left < 14) left = 14

    const headerReserve = 50
    const edgePadding = 16
    const spaceBelow = window.innerHeight - rect.bottom - 8 - edgePadding
    const spaceAbove = rect.top - 8 - edgePadding

    const next =
      spaceBelow >= spaceAbove
        ? {
            top: Math.round(rect.bottom + 8),
            bottom: undefined,
            left,
            width,
            maxBodyHeight: Math.round(Math.max(160, Math.min(500, spaceBelow - headerReserve))),
          }
        : {
            top: undefined,
            bottom: Math.round(window.innerHeight - rect.top + 8),
            left,
            width,
            maxBodyHeight: Math.round(Math.max(160, Math.min(500, spaceAbove - headerReserve))),
          }

    setPos((prev) =>
      prev.top === next.top &&
      prev.bottom === next.bottom &&
      prev.left === next.left &&
      prev.width === next.width &&
      prev.maxBodyHeight === next.maxBodyHeight
        ? prev
        : next,
    )
  }

  useLayoutEffect(() => {
    if (open) updatePosition()
  }, [open])

  useEffect(() => {
    if (!open) return
    let rafId = 0
    const onDocDown = (e: MouseEvent) => {
      const target = e.target as Node
      if (btnRef.current?.contains(target) || popRef.current?.contains(target)) return
      setOpen(false)
    }
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        e.stopPropagation()
        setOpen(false)
      }
    }
    const onScrollOrResize = () => {
      if (rafId) return
      rafId = window.requestAnimationFrame(() => {
        rafId = 0
        updatePosition()
      })
    }

    document.addEventListener('mousedown', onDocDown)
    window.addEventListener('keydown', onKey, true)
    window.addEventListener('resize', onScrollOrResize, { passive: true })
    window.addEventListener('scroll', onScrollOrResize, { passive: true, capture: true })
    return () => {
      if (rafId) window.cancelAnimationFrame(rafId)
      document.removeEventListener('mousedown', onDocDown)
      window.removeEventListener('keydown', onKey, true)
      window.removeEventListener('resize', onScrollOrResize)
      window.removeEventListener('scroll', onScrollOrResize, true)
    }
  }, [open])

  return (
    <>
      <button
        ref={btnRef}
        type="button"
        className={`help-trigger-btn ${open ? 'active' : ''}`}
        title={`点击查看「${doc.title}」详细说明与举例`}
        aria-label={`查看${doc.title}说明`}
        aria-expanded={open}
        onClick={(e) => {
          e.preventDefault()
          e.stopPropagation()
          setOpen((v) => !v)
        }}
      >
        <HelpCircle size={13} />
        {buttonLabel && <span>{buttonLabel}</span>}
      </button>

      {open &&
        createPortal(
          <div
            ref={popRef}
            className="help-popover"
            role="dialog"
            aria-label={`${doc.title}说明`}
            style={{
              width: pos.width,
              left: pos.left,
              top: pos.top,
              bottom: pos.bottom,
            }}
          >
            <div className="help-popover-header">
              <div style={{ display: 'flex', alignItems: 'center', gap: 6 }}>
                <HelpCircle size={15} color="#2563eb" />
                <strong>{doc.title}</strong>
              </div>
              <button
                type="button"
                className="icon-btn"
                style={{ width: 24, height: 24 }}
                onClick={() => setOpen(false)}
                aria-label="关闭说明"
              >
                <X size={14} />
              </button>
            </div>

            <div className="help-popover-body" style={{ maxHeight: pos.maxBodyHeight }}>
              <p className="help-summary">{doc.summary}</p>

              {doc.options && doc.options.length > 0 && (
                <div className="help-options">
                  {doc.options.map((opt) => (
                    <div key={opt.label} className="help-option-item">
                      <span className="help-option-label">{opt.label}</span>
                      <span className="help-option-desc">{opt.desc}</span>
                    </div>
                  ))}
                </div>
              )}

              {doc.examples.length > 0 && (
                <div className="help-example-box">
                  <div className="help-box-title">
                    <Sparkles size={13} color="#059669" />
                    <span>举例说明</span>
                  </div>
                  <ul>
                    {doc.examples.map((ex, i) => (
                      <li key={i}>{ex}</li>
                    ))}
                  </ul>
                </div>
              )}

              {doc.tip && (
                <div className="help-tip-box">
                  <Lightbulb size={13} color="#b45309" style={{ flexShrink: 0, marginTop: 2 }} />
                  <span>{doc.tip}</span>
                </div>
              )}
            </div>
          </div>,
          document.body,
        )}
    </>
  )
})

export const RULE_FIELD_HELP: Record<string, FieldHelpDoc> = {
  ruleMode: {
    title: '同步规则模式（单表 vs 整库通配）',
    summary: '决定该规则只针对某一张具体业务表，还是通过通配符批量纳管整库或某类前缀的全部业务表。',
    options: [
      { label: '单表精准同步', desc: '针对单张核心业务表做精细化配置（指定归属列、排除列、行过滤和冲突策略），优先级最高。' },
      { label: '整库通配规则 (* / 前缀)', desc: '用 "*" 或 "biz_*" 一次匹配整库几十上百张表，自动探测主键，新增表自动纳管。' },
    ],
    examples: [
      '场景 1：同时建一条 "*" 整库规则做兜底广播，再对财务表 biz_finance_audit 单独建一条单表规则设为「人工仲裁」——单表规则会自动覆盖通配规则。',
      '场景 2：只同步业务模块表，通配模式填 "biz_*"，系统日志表 sys_* 自动不参与同步。',
    ],
    tip: '显式单表规则优先级始终高于通配规则，两者可安全混用。',
  },
  ruleName: {
    title: '规则说明名称',
    summary: '面向管理员的中文备注名称，用于在规则清单和覆盖视图中快速识别该规则的业务用途，不影响底层同步逻辑。',
    examples: [
      '例如：「横洞管理表按站点归属双向同步」、「基础字典表集团下发广播」、「整库业务表自动同步」。',
    ],
  },
  tableNameSingle: {
    title: '选择业务表名',
    summary: '从当前主库已有的业务表中选择要纳管同步的表。选定后，系统会自动读取该表在数据库中的真实主键（包括联合主键）和全部字段列表。',
    examples: [
      '选择 config_info (PK: id) 后，主键列会自动填入 id，下方列芯片会自动加载 data_id、group_id 等全部列供点击勾选。',
      '若表名旁显示「⚠ 无主键」，说明该表缺少数据库主键约束，建议先补齐主键或在下方手动指定唯一业务键。',
    ],
  },
  tableNameWildcard: {
    title: '表名通配模式',
    summary: '使用通配符批量匹配业务表名（区分前缀/后缀），系统会自动跳过所有内部边车表（_sync_*、sqlite_*）及下方排除表黑名单。',
    options: [
      { label: '*', desc: '匹配当前业务库中的全部业务表（整库同步）。' },
      { label: 'biz_*', desc: '仅匹配以 biz_ 开头的业务表（如 biz_orders、biz_tasks）。' },
      { label: 't_*_log', desc: '匹配以 t_ 开头且以 _log 结尾的表；"?" 可匹配单个任意字符。' },
    ],
    examples: [
      '整库同步直接填 *；若库里有 Nacos/业务两套表只想同步隧道业务表，填 tnl_* 即可。',
    ],
    tip: '无主键表在整库通配模式下会被自动安全跳过（记录在 skipped_no_pk_tables），不会阻塞其他正常表。',
  },
  excludeTables: {
    title: '排除表黑名单',
    summary: '在整库通配模式下，把不需要跨服务器同步的临时表、日志表、缓存表或本地配置表排除在外，支持通配符与逗号分隔。',
    examples: [
      '填写：tmp_*, bak_*, sys_audit_log, local_cache_*',
      '效果：通配模式为 * 时，除了这些黑名单表和 _sync_* 内部表之外，其余有主键业务表全部自动同步。',
    ],
  },
  primaryKey: {
    title: '主键列（逻辑同步键）',
    summary: 'TreeSync 依靠主键列在全球各节点间唯一识别“同一行数据”，用于幂等写入、冲突检测与 Merkle 对账。',
    options: [
      { label: '单列主键', desc: '例如 id 或 order_id，直接选择对应主键列即可。' },
      { label: '复合联合主键', desc: '多列用英文逗号分隔（如 tenant_id,order_id），可直接点击下方字段芯片多选。' },
      { label: '通配模式留空', desc: '整库通配规则留空即可，引擎会自动通过数据库元数据为每张表探测真实单列或联合主键。' },
    ],
    examples: [
      '单主键表：填 order_id；订单明细联合主键表：依次点击 tenant_id 和 line_no 芯片，自动生成 tenant_id,line_no。',
    ],
    tip: '多端同时新增数据时，建议主键使用 UUID / 雪花 ID 或为各节点配置不同的自增步长，避免自增 ID 撞号。',
  },
  scopeType: {
    title: '数据路由范围',
    summary: '控制每一行数据在“集团 → 分公司 → 站级 → 子站”多级树中应该同步到哪些服务器，是实现“兄弟站数据隔离”的核心开关。',
    options: [
      { label: '按归属子树精准路由', desc: '根据该行的「归属标识列」找到所属节点，仅同步给“归属节点 + 其所有上级祖先（如所属分公司与集团）”，兄弟分公司与兄弟站点完全隔离不可见。' },
      { label: '全树全局广播', desc: '不区分归属节点，表内所有符合条件的数据行同步到全网每一台在线服务器，保证全树一致。' },
    ],
    examples: [
      '举例（按归属子树路由）：工单表中某行的 station_id = "station-e1"（上海一号站，隶属华东分公司）。该行仅存在于「上海一号站 ↔ 华东分公司 ↔ 集团总部」三台库中，杭州二号站与华西分公司不会收到这条数据。',
      '举例（全树全局广播）：系统字典表 sys_dict 或全局参数表，在集团修改一条字典值，华东/华西所有分公司与全部站级同时收到更新。',
    ],
  },
  direction: {
    title: '同步方向',
    summary: '限制数据在树形层级中允许流动的方向，满足汇总上报、统一下发或全双向协同等不同业务模式。',
    options: [
      { label: '上下双向同步', desc: '上级和下级均可读写，修改自动双向汇聚与下发（最常用）。' },
      { label: '仅向上汇聚', desc: '仅允许下级向上级同步（站级 → 分公司 → 集团），上级直接改库不会下发覆盖站级。' },
      { label: '仅向下分发', desc: '仅允许上级向下级同步（集团 → 分公司 → 站级），下级误改本地数据不会污染上级库。' },
    ],
    examples: [
      '举例（仅向上汇聚）：站级设备监控遥测表 biz_device_telemetry，数据只由站级采集上报到分公司与集团。',
      '举例（仅向下分发）：集团统一发布的标准规范/字典表 sys_dict，只允许集团维护并下发给全网各站。',
    ],
  },
  conflictStrategy: {
    title: '并发写入冲突策略',
    summary: '当两台服务器在断网离线期间或同一毫秒并发修改了「同一主键行」时，系统自动按此策略裁决最终结果，保证全网最终一致。',
    options: [
      { label: '字段无损合并（推荐）', desc: '按列级逻辑时钟逐字段合并！只要两边改的是不同列，双方修改 100% 同时保留，绝不互相覆盖。' },
      { label: '最新写入优先 (HLC_LWW)', desc: '按混合逻辑时钟（HLC）比较谁改得更晚，时间更新的整行胜出（不怕服务器时钟轻微偏差）。' },
      { label: '上级权威优先', desc: '集团（L0）覆盖分公司（L1），分公司覆盖站级（L2），适合总部强管控业务。' },
      { label: '现场站级优先', desc: '一线站级（L2）覆盖上级，适合以现场实测数据为准的业务。' },
      { label: '人工仲裁队列', desc: '暂不覆盖本地数据，把双方快照送入「冲突仲裁中心」，由管理员逐字段对比挑选后一键广播收敛。' },
    ],
    examples: [
      '举例（字段无损合并）：断网期间，集团把工单 status 改为 APPROVED，同时站级把 notes 改为“现场复核完毕”；恢复联网后，最终结果同时保留 status=APPROVED 且 notes=“现场复核完毕”。',
      '举例（人工仲裁队列）：财务核销表 biz_finance_audit 中集团与站级同时改了 amount（11800 vs 13200），自动挂起等待财务人员在「冲突仲裁中心」人工裁决。',
    ],
  },
  schemaMismatchPolicy: {
    title: '表结构列差异兼容策略',
    summary: '当发送方表比接收方表多出几个字段（例如部分节点先发版加了新列，其他节点尚未升级）时的处理方式。',
    options: [
      { label: '忽略多出列（平滑兼容 · 推荐）', desc: '自动过滤掉目标表还不存在的列，仅写入双方共有的列，支持全网分批灰度升级不中断同步。' },
      { label: '严格校验（入异常队列）', desc: '目标表缺少任何源表字段都拒绝写入，并将该条事件隔离到「异常重试队列 (DLQ)」，待目标表补齐列后一键重试。' },
    ],
    examples: [
      '举例：集团表新增了 ext_tag 列但三门峡站级暂未加列——选「忽略多出列」时，其余业务列照常毫秒级同步；选「严格校验」时，该事件会进入死信队列提醒 DBA 先加列。',
    ],
  },
  syncDDL: {
    title: '同步安全表结构变更（DDL）',
    summary: '开启后，某节点新建业务表（CREATE TABLE）或新增列（ADD COLUMN）时，引擎会将表结构抽象为 11 种跨库中性逻辑类型，通过有序 DDL 屏障事件同步至其他节点并自动翻译为目标库方言执行。',
    options: [
      { label: '支持跨库异构翻译', desc: '支持 MySQL 5.6~9.x、MariaDB、PostgreSQL 10~17+、SQLite 之间互相自动建表和加列。' },
      { label: '安全护栏（零破坏）', desc: '永久拦截 DROP TABLE、DROP COLUMN、TRUNCATE 等破坏性语句，只做安全增量 DDL。' },
    ],
    examples: [
      '举例：在集团 MySQL 执行 ALTER TABLE tnl_adit ADD COLUMN remark VARCHAR(200)，下级 PostgreSQL 节点会自动收到 DDL 事件并执行安全的 ADD COLUMN IF NOT EXISTS remark VARCHAR(200)，紧随其后的新列数据即可无缝落库。',
    ],
  },
  autoDiscover: {
    title: '运行期自动发现新表与新列',
    summary: '开启后，节点会按周期（默认 30 秒，也可在规则页点「扫描新表/新列」立即触发）自动巡检业务库结构，无需人工重启或手动登记。',
    examples: [
      '举例：规则配置为 "*" 且勾选了「自动发现」，业务系统发版时新建了一张 biz_inspection_2026 表，TreeSync 会在 30 秒内自动探测其主键、安装触发器并广播建表同步到所有下级节点。',
    ],
  },
  ownerMode: {
    title: '归属识别方式（零侵入业务表）',
    summary: '决定 TreeSync 如何识别每一行数据归属哪个拓扑节点，全程无需给任何业务表增加同步专用列。',
    options: [
      {
        label: '边车自动追踪归属（零侵入 · 推荐）',
        desc: '由 TreeSync 边车表 _sync_row_meta 自动记录每行数据的创建归属节点（owner_node_id）。分公司/站点写入的数据自动上报上级并严格隔离兄弟分支；上级修改该行时自动精准回推原归属分支；支持在「数据工作台」一键在线调拨归属。',
      },
      {
        label: '按维度表动态查表路由（解决万级 site_id）',
        desc: '通过业务表现有外键（如 wt_plan.site_id）动态查本地维度表（如 tnl_site.id → dept_id/section_id），再结合节点的「业务编码 (BizCodes)」自动定位节点，成千上万个动态站点无需手工填映射；维度表未命中时自动安全兜底为边车归属。',
      },
      {
        label: '按业务表字段直接路由',
        desc: '直接读取业务表自身已有的组织/节点列（如 station_id / dept_id），按「规则映射 → 节点业务编码 (BizCodes) → 节点 ID」顺序解析归属。',
      },
    ],
    examples: [
      '场景 1（纯零侵入）：业务表完全没有归属列 → 直接选「边车自动追踪归属」，零配置即实现分公司 A/B 数据严格隔离。',
      '场景 2（万级站点 + 集团下发）：wt_plan 只有 site_id，且存在 tnl_site(id, dept_id) → 选「按维度表动态查表路由」，并在三门峡分公司节点绑定业务编码 3313，集团新建计划即可精准下发三门峡！',
    ],
    tip: '三种模式对业务表 100% 零侵入，且与 Merkle 一致性对账、存量快照灌数完全协同。',
  },
  ownerLookup: {
    title: '维度表动态查表配置',
    summary: '当业务表只存高基数细粒度外键（例如成千上万个 site_id / device_id），而组织/分公司编码存在另一张维度或映射表时，配置 3 个字段即可动态关联查表（内置 TTL 缓存与自动失效）。',
    options: [
      { label: '业务表关联外键列', desc: '当前业务表中用于关联查表的列（例如 wt_plan.site_id）。' },
      { label: '维度/映射表名', desc: '本地库中存放外键与组织编码关系的维度表（例如 tnl_site 或 tnl_dept_site）。' },
      { label: '维度表匹配键列 → 归属码列', desc: '用业务表外键值匹配维度表的键列（如 id），取出对应的组织/机构编码列（如 dept_id 或 section_id），自动匹配各节点的「业务编码 (BizCodes)」。' },
    ],
    examples: [
      '举例：wt_plan.site_id → 查 tnl_site.id 取 dept_id（得到 3313）→ 命中三门峡分公司节点绑定的 BizCodes=["3313"] → 精准路由至三门峡分公司！',
    ],
    tip: '新增站点写入 tnl_site 后缓存会自动失效并即时生效，无需修改任何同步规则；若某条记录外键暂未在维度表命中，引擎会自动兜底为写入节点的边车归属，绝不泄露给兄弟分支。',
  },
  ownerColumn: {
    title: '归属标识列',
    summary: '在「按归属子树精准路由」模式下，指定业务表中哪一列用来标识“这一行数据属于哪个节点（如站点或分公司）”。',
    examples: [
      '举例 1：工单表的 station_id 列存的就是节点 ID（如 "station-e1"），直接选 station_id 即可，无需再配映射。',
      '举例 2：隧道业务表的 site_id 列存的是数字编码（如 1001、1002），选择 site_id 后在下方「业务字段值 → 节点标识映射」中把 1001 映射到对应站级节点即可。',
    ],
    tip: '若某行数据的归属列被修改（例如从上海站改派给杭州站），TreeSync 会自动向上海站发送「作用域撤回删除」并向杭州站补发该行数据。',
  },
  cascadeToDescendants: {
    title: '归属上级数据级联下发给子站',
    summary: '决定当某行数据的归属节点是中间层（如分公司或集团）时，是否还要继续向下分发给该节点名下的所有下属子站。',
    options: [
      { label: '不勾选（默认）', desc: '归属分公司的行只保存在「该分公司 + 集团」，不会下发给下属站级。' },
      { label: '勾选开启', desc: '归属分公司的行除了上报集团外，还会自动级联下发给该分公司下属的全部站级节点（但不发给其他兄弟分公司）。' },
    ],
    examples: [
      '举例：价格政策表 biz_pricing_policy 的 org_id = "branch-west"（华西分公司）。勾选级联下发后，集团和华西分公司以及华西下属的成都站都会收到该政策，而华东分公司与上海站不会收到。',
    ],
  },
  ownerMapping: {
    title: '业务字段值 → 节点标识映射（表级覆写，选填）',
    summary: '将业务字段值或维度表查出的归属码映射到 TreeSync 节点 ID。推荐优先在「节点与网络配置」中为每个节点统一绑定「节点业务编码 (BizCodes)」，一处配置全库所有表自动生效；仅当某张表需要特殊覆写映射时再在此补充。',
    examples: [
      '举例：已在三门峡分公司节点绑定 BizCodes=["3313", "325"]，则所有用到 dept_id=3313 或 section_id=325 的表均无需再逐表填写此处映射！',
    ],
    tip: '优先级：单表映射覆写 > 节点业务编码 (BizCodes) > 直接匹配节点 ID。',
  },
  excludeColumns: {
    title: '排除不同步的列（列黑名单）',
    summary: '指定某些仅在本机有意义或涉密的列不参与跨节点传输，目标库上对应列保持各自本地值或默认值不被覆盖。',
    examples: [
      '举例：排除 local_cache_tag, local_file_path, password_hash。',
      '效果：站级修改了业务字段并同时更新了本机缓存标记 local_cache_tag，同步到集团时只传业务字段，集团的 local_cache_tag 不会被覆盖。',
    ],
  },
  includeColumns: {
    title: '仅同步指定列（列白名单）',
    summary: '留空代表同步除黑名单外的全部列；一旦指定了白名单，则“只同步”选中的这些列（主键列与归属列会被自动保留）。',
    examples: [
      '举例：一张用户宽表有 40 个字段，集团汇总只需要同步 user_id, station_id, real_name, status 4 个字段，在白名单点选这 4 列即可大幅节省跨网带宽。',
    ],
    tip: '一般场景留空即可，仅在需要“只挑极少数字段同步”时使用白名单。',
  },
  rowFilters: {
    title: '行级条件过滤',
    summary: '按字段条件筛选哪些数据行允许参与同步（多个条件之间为“且 AND”关系）。不满足条件的数据行仅保留在本地，绝不会流出本机。',
    examples: [
      '举例 1：添加条件 status 不等于 (!=) LOCAL_DRAFT —— 站点正在编辑的草稿单留在本地，等提交后状态变为 OPEN 时自动同步上报集团。',
      '举例 2：添加条件 amount 大于等于 (>=) 1000 —— 仅同步金额达到 1000 元以上的记录。',
    ],
    tip: '动态撤回保护：若某行原本满足条件已同步到对端，后来被改回 LOCAL_DRAFT（退出同步条件），TreeSync 会自动向对端发送作用域撤回事件（REVOKE_DELETE）保持规则严格一致。',
  },
}

export const NODE_FIELD_HELP: Record<string, FieldHelpDoc> = {
  nodeId: {
    title: '节点唯一标识（node_id）',
    summary: '该服务器在整个多级同步树中的全局唯一英文/数字 ID，必须与目标服务器上 node.yaml 配置文件中的 node_id 保持 100% 一致。',
    examples: [
      '分公司节点：branch-smx、branch-north、branch-east',
      '站级/临时站节点：station-smx-tmp、station-e1、sub-station-01',
    ],
    tip: '创建后不建议随意更改；如业务表的归属列直接存节点 ID，归属值也应与此标识对应。',
  },
  nodeName: {
    title: '节点显示名称',
    summary: '在拓扑大屏、节点列表、数据工作台、冲突仲裁和对账报告中展示的中文名称，方便运维快速定位具体机器，不影响底层通信。',
    examples: [
      '建议带上服务器 IP 或机房位置，例如：「三门峡分公司 (41.68.17.218)」、「三门峡站级-临时 (162.168.1.10)」。',
    ],
  },
  bizCodes: {
    title: '节点业务归属编码（BizCodes，选填）',
    summary: '在 TreeSync 拓扑节点上统一登记该节点对应的业务组织 ID、部门 ID 或标段编码（逗号分隔）。一处绑定后，全库所有采用「业务字段直连」或「维度表查表路由」的同步规则都能 O(1) 自动识别该节点，无需在几十张表规则里重复填写映射。',
    examples: [
      '三门峡分公司节点填写：3313, 325（分别对应部门 dept_id=3313、标段 section_id=325）。',
      '郑州分公司节点填写：317（对应标段 section_id=317）。',
    ],
    tip: '配置完全保存在 TreeSync 侧，对业务表零侵入；若同时配置了某张表规则内的显式映射，单表映射优先于节点业务编码。',
  },
  nodeRole: {
    title: '节点层级角色',
    summary: '标识该节点在组织架构中的业务角色，选择角色后表单会自动匹配推荐的通信方式与容灾旁路默认值（支持无限多级扩展）。',
    options: [
      { label: '分公司级 (branch)', desc: '中间汇聚与中继层（L1），默认推荐「上级反拨隧道」，汇聚并隔离本分公司下属所有站点数据。' },
      { label: '站级 (station)', desc: '一线现场业务层（L2），默认推荐「上下级双向直连」并开启越级容灾旁路。' },
      { label: '站下属子级 (sub_station)', desc: '3 级及以下子站（L3/L4…），适合大型场站或临时作业点继续向下动态挂接。' },
    ],
    examples: [
      '举例：接入新分公司选「分公司级」并挂在集团下；接入现场工区/站级选「站级」并挂在所属分公司下。',
    ],
  },
  parentId: {
    title: '归属上级节点',
    summary: '指定新节点挂载到哪台上级节点名下。系统会自动据此计算节点层级（Level）与物化路径（Path），从而决定数据向上汇聚链路与兄弟子树隔离边界。',
    examples: [
      '挂在「集团级」下 → 成为 L1 分公司级，路径如 /group-hq/branch-smx/。',
      '挂在「三门峡分公司」下 → 成为 L2 站级，路径如 /group-hq/branch-smx/station-smx-tmp/，与其他分公司的数据自动严格隔离。',
    ],
  },
  endpoint: {
    title: '节点访问地址（数据面端口）',
    summary: '上级或对端节点访问本节点 treesync-node 数据面 HTTP/WebSocket 服务的完整 URL，用于同步增量事件、快照、表结构与对账分桶。',
    examples: [
      '标准格式：http://10.10.2.21:27310（不带末尾斜杠）。',
      '容器/内网域名：http://treesync-branch-east:27310。',
    ],
    tip: '⚠️ 务必填写 treesync-node 的数据面端口（默认 27310），切勿误填前端静态页面端口（如 27330）或控制面管理端口（27320）！',
  },
  transportMode: {
    title: '与上级的通信方式',
    summary: '根据企业内网防火墙与跨级网络单向隔离限制，为当前节点选择最优的跨级传输通道：',
    options: [
      { label: '上级反拨隧道（推荐 · 免跳板低延迟）', desc: '由上级主动向下级发起 WebSocket 长连接，建成后双向实时微批推流，无需下级能访问上级，免跳板机且延迟最低。' },
      { label: '上级定时拉推（免跳板机）', desc: '由上级定时用标准短连接 HTTP 向下级拉取增量并推送下行数据，兼容最苛刻的七层防火墙/网关。' },
      { label: '上下级双向直连', desc: '上下级网络互通时双方直接互推互拉，最适合分公司 ↔ 站级之间使用。' },
      { label: 'SSH 跳板机隧道', desc: '合规要求必须经跳板机访问上级时使用；若跳板机意外宕机，上级还会自动降级直连保障同步不中断。' },
    ],
    examples: [
      '经典企业组网：集团 ↔ 分公司选「上级反拨隧道」；分公司 ↔ 站级选「上下级双向直连」。',
    ],
  },
  dbDriver: {
    title: '数据库类型',
    summary: '声明该节点本地挂载的数据库引擎类型，用于控制台展示与跨库适配。支持同构与异构数据库混合组网双向同步。',
    options: [
      { label: 'MySQL / MariaDB', desc: '全版本兼容 MySQL 5.6 / 5.7 / 8.0 / 8.4 LTS / 9.x 与 MariaDB 10.2+ / 11.x。' },
      { label: 'PostgreSQL', desc: '兼容 PG 10 ~ 17+，支持与 MySQL 异构双向同步及自动安全 DDL 翻译。' },
      { label: 'SQLite', desc: '轻量单文件本地库，适合边缘弱网终端或快速测试验证。' },
    ],
    examples: [
      '举例：集团使用 PostgreSQL 17、分公司使用 MySQL 8.4、边缘临时站使用 MySQL 5.7 或 SQLite，均可直接组成同一棵树双向同步。',
    ],
  },
  captureMode: {
    title: '数据变更捕获方式',
    summary: '决定该节点如何实时感知本地业务数据库的 INSERT / UPDATE / DELETE 变更：',
    options: [
      { label: '触发器实时捕获（默认 · 零侵入）', desc: '自动在已纳管业务表上安装轻量触发器，事务内同步捕获变更，无需改业务代码、无需开启 Binlog，MySQL / PG / SQLite 通用。' },
      { label: 'MySQL 日志流捕获 (mysql_binlog)', desc: '零触发器模式，模拟从库直接消费 MySQL / MariaDB 的 ROW 格式 Binlog，需开启 binlog_format=ROW 并授予 REPLICATION SLAVE / CLIENT 权限。' },
      { label: '时间戳轮询兜底 (watermark_poll)', desc: '无权限建触发器也无 Binlog 时按更新时间列轮询捕获（无法捕获物理删除）。' },
    ],
    examples: [
      '常规生产优先选「触发器实时捕获」；若 DBA 禁止在业务表建触发器且已开 ROW Binlog，可切换为「MySQL 日志流捕获」。',
    ],
  },
  dbSchema: {
    title: 'PostgreSQL 业务 Schema（选填）',
    summary: '仅 PostgreSQL 节点使用：指定业务表所在的 Schema 名称，留空默认使用 public。',
    examples: [
      '例如业务表全部建在 biz_app Schema 下时，填 biz_app；标准单 Schema 库留空即可。',
    ],
  },
  metaDb: {
    title: '独立边车元数据库 / Schema（选填）',
    summary: '可选将 TreeSync 自用的 9 张 _sync_* 边车表单独存放到独立数据库（MySQL）或独立 Schema（PostgreSQL），做到业务库零新增表。',
    examples: [
      '举例：填写 treesync_meta 后，所有 _sync_outbox、_sync_conflicts 等内部表都会创建在 treesync_meta 中，业务库里完全看不到 _sync_* 表；留空则与业务表同库存放。',
    ],
    tip: '填写独立边车库时，需确保该节点数据库账号对目标元数据库具备建表与读写权限（可用 treesync init-db 提前初始化）。',
  },
  bastion: {
    title: 'SSH 跳板机隧道配置',
    summary: '当通信方式设为「SSH 跳板机隧道」时，下级节点会通过此处配置的跳板机建立 SSH 本地端口转发访问上级，支持密码或私钥认证。',
    examples: [
      '跳板机地址填 10.0.0.10、SSH 端口 22、用户名 jumpuser、私钥路径 /root/.ssh/id_ed25519。',
    ],
    tip: '高可用保障：若跳板机自身故障离线，集团/上级节点检测到后会立即自动降级走直连旁路接管同步，跳板机恢复后再平滑切回。',
  },
  allowDirectFailover: {
    title: '允许上级越级直连容灾旁路',
    summary: '开启后，当该节点的直接上级（如所属分公司）宕机、或分公司 ↔ 站级专线单边中断时，更高一层（如集团）会自动启用直连容灾旁路接管数据同步。',
    examples: [
      '场景 1（分公司宕机）：华东分公司断电后，集团秒级直连上海一号站继续双向同步；分公司恢复上线后自动补齐断网期间的全部增量数据并无感切回。',
      '场景 2（局部半分区）：集团能连分公司和站点，但分公司连不上站点时，集团自动激活「双向三角中继」帮两者互通。',
    ],
    tip: '建议对所有站级（L2）和子站（L3+）节点保持开启。',
  },
}
