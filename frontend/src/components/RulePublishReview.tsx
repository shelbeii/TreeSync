import { RuleImpactPreview } from '../api/client'
import { displayNodeName, directionLabel } from '../utils/labels'

export function RulePublishReview({ preview, nodeNames }: { preview: RuleImpactPreview; nodeNames: Map<string, string> }) {
  const { draft, tables } = preview
  const isBroadcast = draft.scope_type === 'BROADCAST'
  const owners = { AUTO_ORIGIN: '按写入节点归属', COLUMN: '按业务表归属列', LOOKUP: '按维度表查归属' }
  const covered = tables.filter((t) => t.next_rule_id === draft.id).length
  return (
    <div className="operation-results">
      <section className="operation-result">
        <strong>{draft.name || draft.table_name} · 配置 v{preview.config_version}</strong>
        <p><code>{draft.table_name}</code> · {draft.enabled ? directionLabel(draft.direction) : '停用'} · {isBroadcast ? '广播' : owners[draft.owner_mode || 'AUTO_ORIGIN']}</p>
        <p>结构同步{draft.sync_ddl ? '开启' : '关闭'} · 运行期自动发现{draft.auto_discover ? '开启' : '关闭'} · {draft.row_filters?.length || 0} 项行过滤</p>
        {!!draft.exclude_tables?.length && <p>排除表：{draft.exclude_tables.join('、')}</p>}
        {preview.replaces_rule_id && <p>此操作将更新已有规则 <code>{preview.replaces_rule_id}</code>。</p>}
      </section>
      <section className="operation-result">
        <strong>当前表范围</strong>
        <p>基于 {displayNodeName(nodeNames, preview.catalog_node_id)} 的表结构，草稿生效后匹配 {covered} 张表，涉及 {tables.length} 张表的规则覆盖。</p>
        {tables.length > 0 ? (
          <div className="table-wrap">
            <table aria-label="发布前后生效规则">
              <thead><tr><th>表</th><th>当前生效规则</th><th>发布后生效规则</th></tr></thead>
              <tbody>{tables.map((t) => <tr key={t.table_name}>
                <td><code>{t.table_name}</code></td>
                <td>{t.previous_rule_id || '无'}</td>
                <td>{t.next_rule_id || '无'}</td>
              </tr>)}</tbody>
            </table>
          </div>
        ) : <p>当前目录没有受影响的表。若规则启用，请核对目标表名、排除项及已有规则优先级。</p>}
        {!!preview.skipped_no_pk_tables?.length && <p>规则展开时跳过的匹配表：{preview.skipped_no_pk_tables.join('、')}</p>}
      </section>
      <section className="operation-result">
        <strong>拓扑内可能接收变更的节点（{preview.possible_receiver_ids.length}）</strong>
        <p>{preview.possible_receiver_ids.map((id) => displayNodeName(nodeNames, id)).join('、') || '无'}</p>
        <p>各节点按本地表结构匹配。实际接收还取决于变更来源、数据归属、行过滤与节点可达性。</p>
      </section>
    </div>
  )
}
