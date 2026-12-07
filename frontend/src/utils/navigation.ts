export interface NavigationContext {
  nodeId?: string
  table?: string
}

export type Navigate = (tab: string, context?: NavigationContext) => void

export function readNavigation(hash: string): { tab: string; context: NavigationContext } {
  const [tab, query] = hash.replace(/^#\/?/, '').trim().split('?', 2)
  const params = new URLSearchParams(query)
  return { tab, context: { nodeId: params.get('node') || undefined, table: params.get('table') || undefined } }
}

export function navigationHash(tab: string, context: NavigationContext = {}): string {
  const params = new URLSearchParams()
  if (context.nodeId) params.set('node', context.nodeId)
  if (context.table) params.set('table', context.table)
  const query = params.toString()
  return query ? `#${tab}?${query}` : `#${tab}`
}
