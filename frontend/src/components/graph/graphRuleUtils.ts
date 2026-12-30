import { EdgeTableRule, GraphDraftPayload, SyncEdge } from '../../api/client'

// Matches backend rules.EdgeTableRule.IsMutatingOrLossy() 1:1:
// row_filters, include_columns, and exclude_columns are explicitly allowed on bidirectional edges,
// while table rename, PK rewrite, non-identity column_mapping, and column_transforms are lossy/mutating.
export function isEdgeTableRuleLossy(rule: EdgeTableRule): boolean {
  const srcTable = (rule.source_table || '').trim()
  const tgtTable = (rule.target_table || '').trim()
  const srcPK = (rule.primary_key || '').trim()
  const tgtPK = (rule.target_primary_key || '').trim()
  const hasNonIdentityMapping = Object.entries(rule.column_mapping || {}).some(
    ([src, dst]) => Boolean(dst?.trim()) && dst.trim() !== src.trim(),
  )
  return (
    Boolean(tgtTable && tgtTable !== srcTable) ||
    Boolean(tgtPK && tgtPK !== srcPK) ||
    hasNonIdentityMapping ||
    (rule.column_transforms?.length || 0) > 0
  )
}

// Strip server-only YAML bastion file paths (private_key_path / known_hosts_path) before sending drafts to REST APIs.
export function sanitizeDraftForAPI(draft: GraphDraftPayload): GraphDraftPayload {
  if (!draft?.graph?.edges) return draft
  let dirty = false
  for (const e of Object.values(draft.graph.edges)) {
    if (e?.bastion && (e.bastion.private_key_path || e.bastion.known_hosts_path)) {
      dirty = true
      break
    }
  }
  if (!dirty) return draft
  const nextEdges: Record<string, SyncEdge> = {}
  for (const [eid, e] of Object.entries(draft.graph.edges)) {
    if (e?.bastion && (e.bastion.private_key_path || e.bastion.known_hosts_path)) {
      const { private_key_path: _pk, known_hosts_path: _kh, ...cleanBastion } = e.bastion
      nextEdges[eid] = { ...e, bastion: cleanBastion }
    } else {
      nextEdges[eid] = e
    }
  }
  return { ...draft, graph: { ...draft.graph, edges: nextEdges } }
}
