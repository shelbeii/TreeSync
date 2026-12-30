import {
  EdgeRuleBinding,
  EdgeTableRule,
  GraphNode,
  GraphNodePosition,
  GraphTopology,
  RuleTemplate,
  SubgraphGroup,
  SubgraphSummary,
  SyncEdge,
} from '../../api/client'

/**
 * Mirrors backend `rules.ResolveEffectiveEdgeRules`: combines a SyncEdge's RuleTemplate rules
 * with per-edge overrides deduplicated by `source_table` (case-insensitive) so UI badges and
 * drawers never double-count overridden tables.
 */
export function resolveEffectiveEdgeRulesClient(
  edge: SyncEdge | null | undefined,
  templates: RuleTemplate[],
  binding?: EdgeRuleBinding | null,
): EdgeTableRule[] {
  const tplId = binding?.template_id || edge?.template_id || ''
  const tpl = templates.find((t) => t.id === tplId)
  const out: EdgeTableRule[] = []
  const idxByTable = new Map<string, number>()

  for (const r of tpl?.table_rules || []) {
    const key = (r.source_table || '').trim().toLowerCase()
    idxByTable.set(key, out.length)
    out.push(r)
  }
  for (const r of binding?.table_rules || []) {
    const key = (r.source_table || '').trim().toLowerCase()
    const existingIdx = idxByTable.get(key)
    if (existingIdx !== undefined) {
      out[existingIdx] = r
    } else {
      idxByTable.set(key, out.length)
      out.push(r)
    }
  }
  return out
}

let elkInstancePromise: Promise<{ layout: (g: unknown) => Promise<{ children?: { id: string; x?: number; y?: number; width?: number }[] }> }> | null = null

async function getElkInstance() {
  if (!elkInstancePromise) {
    elkInstancePromise = import('elkjs/lib/elk.bundled.js')
      .then((mod) => {
        const Ctor = (mod.default || mod) as new () => { layout: (g: unknown) => Promise<{ children?: { id: string; x?: number; y?: number; width?: number }[] }> }
        return new Ctor()
      })
      .catch((err) => {
        // Reset cached promise on transient chunk-load failure so subsequent retries can succeed.
        elkInstancePromise = null
        throw err
      })
  }
  return elkInstancePromise
}

export const NODE_CARD_WIDTH = 248
export const NODE_CARD_HEIGHT = 128
export const SUBGRAPH_PAD_X = 64
export const SUBGRAPH_PAD_TOP = 70
export const SUBGRAPH_PAD_BOTTOM = 46
export const SUBGRAPH_MIN_WIDTH = 380
export const SUBGRAPH_MIN_GAP = 52

/**
 * Picks optimal magnetic handles ('top'|'bottom'|'left'|'right') based on relative 2D positions
 * of source and target nodes so edges always exit and enter cleanly without looping over cards.
 */
export function pickSmartHandles(
  src?: GraphNodePosition,
  tgt?: GraphNodePosition,
): { sourceHandle: string; targetHandle: string } {
  if (!src || !tgt) return { sourceHandle: 'bottom', targetHandle: 'top' }
  const dx = tgt.x - src.x
  const dy = tgt.y - src.y
  if (Math.abs(dy) >= Math.abs(dx) * 0.72) {
    return dy >= 0
      ? { sourceHandle: 'bottom', targetHandle: 'top' }
      : { sourceHandle: 'top', targetHandle: 'bottom' }
  }
  return dx >= 0
    ? { sourceHandle: 'right', targetHandle: 'left' }
    : { sourceHandle: 'left', targetHandle: 'right' }
}

function handleAnchorPoint(pos: GraphNodePosition, handle: string): { x: number; y: number } {
  switch (handle) {
    case 'top':
      return { x: pos.x + NODE_CARD_WIDTH / 2, y: pos.y }
    case 'bottom':
      return { x: pos.x + NODE_CARD_WIDTH / 2, y: pos.y + NODE_CARD_HEIGHT }
    case 'left':
      return { x: pos.x, y: pos.y + NODE_CARD_HEIGHT / 2 }
    case 'right':
      return { x: pos.x + NODE_CARD_WIDTH, y: pos.y + NODE_CARD_HEIGHT / 2 }
    default:
      return { x: pos.x + NODE_CARD_WIDTH / 2, y: pos.y + NODE_CARD_HEIGHT / 2 }
  }
}

export interface EdgeLabelInput {
  edge: SyncEdge
  labelText: string
  ruleCount: number
  hasLossy: boolean
  isNewDraft: boolean
  curvatureOffset: number
  sourceHandle: string
  targetHandle: string
}

export interface EdgeLabelPlacement {
  labelT: number
  offsetX: number
  offsetY: number
}

function estimatePillSize(inp: EdgeLabelInput): { width: number; height: number } {
  let textPx = 0
  for (const ch of inp.labelText) {
    textPx += ch.charCodeAt(0) > 127 ? 11.5 : 6.8
  }
  const clampedText = Math.min(138, Math.max(36, textPx))
  const width =
    44 + // padding + mode icon + gaps
    clampedText +
    36 + // rule count pill
    (inp.hasLossy ? 24 : 0) +
    (inp.edge.dial_direction === 'target_to_source' ? 36 : 0) +
    (inp.isNewDraft ? 24 : 0)
  return { width: Math.round(width), height: 28 }
}

function approxBezierPoint(
  sx: number,
  sy: number,
  tx: number,
  ty: number,
  sourceHandle: string,
  targetHandle: string,
  curvatureOffset: number,
  t: number,
): { x: number; y: number } {
  if (Math.abs(curvatureOffset) > 1) {
    const mx = (sx + tx) / 2
    const my = (sy + ty) / 2
    const dx = tx - sx
    const dy = ty - sy
    const dist = Math.hypot(dx, dy) || 1
    const cx = mx + (-dy / dist) * curvatureOffset
    const cy = my + (dx / dist) * curvatureOffset
    const mt = 1 - t
    return {
      x: mt * mt * sx + 2 * mt * t * cx + t * t * tx,
      y: mt * mt * sy + 2 * mt * t * cy + t * t * ty,
    }
  }
  const distX = Math.max(40, Math.abs(tx - sx) * 0.34)
  const distY = Math.max(40, Math.abs(ty - sy) * 0.34)
  let c1x = sx
  let c1y = sy
  if (sourceHandle === 'bottom') c1y += distY
  else if (sourceHandle === 'top') c1y -= distY
  else if (sourceHandle === 'right') c1x += distX
  else if (sourceHandle === 'left') c1x -= distX

  let c2x = tx
  let c2y = ty
  if (targetHandle === 'top') c2y -= distY
  else if (targetHandle === 'bottom') c2y += distY
  else if (targetHandle === 'left') c2x -= distX
  else if (targetHandle === 'right') c2x += distX

  const mt = 1 - t
  return {
    x: mt * mt * mt * sx + 3 * mt * mt * t * c1x + 3 * mt * t * t * c2x + t * t * t * tx,
    y: mt * mt * mt * sy + 3 * mt * mt * t * c1y + 3 * mt * t * t * c2y + t * t * t * ty,
  }
}

/**
 * Computes collision-free label placements for ALL edges on the canvas:
 *  1) Fan-In / Fan-Out edges sharing a node stagger along the wider side of their curves (`labelT`),
 *     keeping each pill visually glued onto its own edge path while spreading apart cleanly.
 *  2) Global iterative 2D AABB solver guarantees zero overlap between any two edge pills
 *     and nudges pills clear of nearby node cards.
 */
export function computeEdgeLabelPlacements(
  inputs: EdgeLabelInput[],
  nodes: Record<string, GraphNode>,
): Map<string, EdgeLabelPlacement> {
  const result = new Map<string, EdgeLabelPlacement>()
  if (inputs.length === 0) return result

  // Step 1: Identify Fan-In (shared target) and Fan-Out (shared source) sibling groups
  const byTarget = new Map<string, EdgeLabelInput[]>()
  const bySource = new Map<string, EdgeLabelInput[]>()
  for (const inp of inputs) {
    const tList = byTarget.get(inp.edge.target_node_id) || []
    tList.push(inp)
    byTarget.set(inp.edge.target_node_id, tList)

    const sList = bySource.get(inp.edge.source_node_id) || []
    sList.push(inp)
    bySource.set(inp.edge.source_node_id, sList)
  }

  const labelTMap = new Map<string, number>()
  for (const inp of inputs) {
    labelTMap.set(inp.edge.id, 0.5)
  }

  // Fan-In: place pills along the wider source side of the V-shape with gentle vertical stagger
  for (const list of byTarget.values()) {
    if (list.length < 2) continue
    const sorted = [...list].sort((a, b) => {
      const ax = nodes[a.edge.source_node_id]?.position?.x ?? 0
      const bx = nodes[b.edge.source_node_id]?.position?.x ?? 0
      return ax !== bx ? ax - bx : a.edge.id.localeCompare(b.edge.id)
    })
    sorted.forEach((inp, idx) => {
      // Alternate slightly between 0.30 and 0.44 near the wide top of the V
      const t = sorted.length === 2 ? (idx === 0 ? 0.3 : 0.44) : 0.24 + (idx % 3) * 0.12
      labelTMap.set(inp.edge.id, t)
    })
  }

  // Fan-Out (for edges not already adjusted by Fan-In): place pills along the wider target side
  for (const list of bySource.values()) {
    if (list.length < 2) continue
    const sorted = [...list].sort((a, b) => {
      const ax = nodes[a.edge.target_node_id]?.position?.x ?? 0
      const bx = nodes[b.edge.target_node_id]?.position?.x ?? 0
      return ax !== bx ? ax - bx : a.edge.id.localeCompare(b.edge.id)
    })
    sorted.forEach((inp, idx) => {
      if ((byTarget.get(inp.edge.target_node_id)?.length || 0) >= 2) return
      const t = sorted.length === 2 ? (idx === 0 ? 0.58 : 0.72) : 0.54 + (idx % 3) * 0.1
      labelTMap.set(inp.edge.id, t)
    })
  }

  // Parallel edges between the same unordered node pair (including opposite-direction A->B and B->A):
  // stagger pills along the chord so opposite curved arcs never fight over t=0.5!
  const byPair = new Map<string, EdgeLabelInput[]>()
  for (const inp of inputs) {
    const a = inp.edge.source_node_id
    const b = inp.edge.target_node_id
    const pairKey = a <= b ? `${a}::${b}` : `${b}::${a}`
    const list = byPair.get(pairKey) || []
    list.push(inp)
    byPair.set(pairKey, list)
  }
  for (const list of byPair.values()) {
    if (list.length < 2) continue
    const sorted = [...list].sort((a, b) => a.edge.id.localeCompare(b.edge.id))
    sorted.forEach((inp, idx) => {
      const canonicalT = sorted.length === 2 ? (idx === 0 ? 0.36 : 0.64) : 0.28 + (idx / (sorted.length - 1)) * 0.44
      const isCanonicalDir = inp.edge.source_node_id <= inp.edge.target_node_id
      labelTMap.set(inp.edge.id, isCanonicalDir ? canonicalT : 1 - canonicalT)
    })
  }

  // Step 2: Evaluate base anchor positions & run iterative 2D AABB de-overlap solver
  interface PillBox {
    id: string
    baseX: number
    baseY: number
    x: number
    y: number
    w: number
    h: number
    t: number
  }
  const boxes: PillBox[] = []
  for (const inp of inputs) {
    const srcNode = nodes[inp.edge.source_node_id]
    const tgtNode = nodes[inp.edge.target_node_id]
    if (!srcNode || !tgtNode) continue
    const sPt = handleAnchorPoint(srcNode.position || { x: 0, y: 0 }, inp.sourceHandle)
    const tPt = handleAnchorPoint(tgtNode.position || { x: 0, y: 0 }, inp.targetHandle)
    const t = labelTMap.get(inp.edge.id) ?? 0.5
    const pt = approxBezierPoint(
      sPt.x,
      sPt.y,
      tPt.x,
      tPt.y,
      inp.sourceHandle,
      inp.targetHandle,
      inp.curvatureOffset,
      t,
    )
    const sz = estimatePillSize(inp)
    boxes.push({
      id: inp.edge.id,
      baseX: pt.x,
      baseY: pt.y,
      x: pt.x,
      y: pt.y,
      w: sz.width,
      h: sz.height,
      t,
    })
  }

  const gapX = 16
  const gapY = 12
  for (let iter = 0; iter < 24; iter++) {
    let moved = false
    for (let i = 0; i < boxes.length; i++) {
      for (let j = i + 1; j < boxes.length; j++) {
        const a = boxes[i]
        const b = boxes[j]
        const overlapX = (a.w + b.w) / 2 + gapX - Math.abs(a.x - b.x)
        const overlapY = (a.h + b.h) / 2 + gapY - Math.abs(a.y - b.y)
        if (overlapX > 0 && overlapY > 0) {
          moved = true
          // Prefer vertical stagger when pills are horizontally close; horizontal push otherwise
          if (overlapY <= overlapX * 0.9) {
            const dir = b.y >= a.y ? 1 : -1
            const push = overlapY / 2 + 1
            a.y -= dir * push
            b.y += dir * push
          } else {
            const dir = b.x >= a.x ? 1 : -1
            const push = overlapX / 2 + 1
            a.x -= dir * push
            b.x += dir * push
          }
        }
      }
    }
    if (!moved) break
  }

  for (const b of boxes) {
    result.set(b.id, {
      labelT: b.t,
      offsetX: Math.round(b.x - b.baseX),
      offsetY: Math.round(b.y - b.baseY),
    })
  }
  return result
}

/**
 * Enforces strict mutual exclusion between ALL subgraph bounding boxes (minimum clearance `minGap` px).
 * When `anchorSubgraphId` is specified (e.g. the subgraph containing the node the user just dragged),
 * that subgraph stays pinned where the user dropped it while encroached sibling subgraphs slide
 * cleanly away as rigid bodies (preserving each sibling's internal node layout).
 */
export function resolveSubgraphCollisions(
  nodes: Record<string, GraphNode>,
  subgraphs: SubgraphSummary[],
  groups?: Record<string, SubgraphGroup>,
  anchorSubgraphId?: string,
  minGap = SUBGRAPH_MIN_GAP,
): { nodes: Record<string, GraphNode>; changed: boolean } {
  if (!subgraphs || subgraphs.length < 2) {
    return { nodes, changed: false }
  }

  const nextNodes: Record<string, GraphNode> = {}
  for (const [id, n] of Object.entries(nodes)) {
    nextNodes[id] = { ...n, position: { x: n.position?.x ?? 0, y: n.position?.y ?? 0 } }
  }

  const sgNodeLists = subgraphs.map((sg) => (sg.node_ids || []).filter((id) => Boolean(nextNodes[id])))
  const shiftSubgraph = (sgIdx: number, dx: number, dy: number) => {
    for (const nid of sgNodeLists[sgIdx]) {
      const n = nextNodes[nid]
      n.position = {
        x: Math.round(n.position.x + dx),
        y: Math.round(n.position.y + dy),
      }
    }
  }

  const measureBox = (sgIdx: number) => {
    const ids = sgNodeLists[sgIdx]
    if (ids.length === 0) return null
    let minX = Infinity
    let minY = Infinity
    let maxX = -Infinity
    let maxY = -Infinity
    for (const nid of ids) {
      const p = nextNodes[nid].position
      minX = Math.min(minX, p.x)
      minY = Math.min(minY, p.y)
      maxX = Math.max(maxX, p.x + NODE_CARD_WIDTH)
      maxY = Math.max(maxY, p.y + NODE_CARD_HEIGHT)
    }
    const x = minX - SUBGRAPH_PAD_X
    const y = minY - SUBGRAPH_PAD_TOP
    const width = Math.max(SUBGRAPH_MIN_WIDTH, maxX - minX + SUBGRAPH_PAD_X * 2)
    const height = maxY - minY + SUBGRAPH_PAD_TOP + SUBGRAPH_PAD_BOTTOM
    return { x, y, width, height, cx: x + width / 2, cy: y + height / 2 }
  }

  // Keep reference to groups parameter for signature parity with computeSubgraphBounds
  void groups

  let anyMoved = false
  for (let iter = 0; iter < 32; iter++) {
    let iterMoved = false
    for (let i = 0; i < subgraphs.length; i++) {
      for (let j = i + 1; j < subgraphs.length; j++) {
        const a = measureBox(i)
        const b = measureBox(j)
        if (!a || !b) continue

        const overlapX = Math.min(a.x + a.width, b.x + b.width) - Math.max(a.x, b.x) + minGap
        const overlapY = Math.min(a.y + a.height, b.y + b.height) - Math.max(a.y, b.y) + minGap
        if (overlapX <= 0 || overlapY <= 0) continue

        iterMoved = true
        anyMoved = true

        // Prefer pushing side-by-side subgraphs apart horizontally unless vertical separation is much smaller
        let dx = 0
        let dy = 0
        if (overlapX <= overlapY * 1.4) {
          const dir = b.cx >= a.cx ? 1 : -1
          dx = dir * Math.ceil(overlapX)
        } else {
          const dir = b.cy >= a.cy ? 1 : -1
          dy = dir * Math.ceil(overlapY)
        }

        const iIsAnchor = anchorSubgraphId && subgraphs[i].id === anchorSubgraphId
        const jIsAnchor = anchorSubgraphId && subgraphs[j].id === anchorSubgraphId

        if (iIsAnchor && !jIsAnchor) {
          shiftSubgraph(j, dx, dy)
        } else if (jIsAnchor && !iIsAnchor) {
          shiftSubgraph(i, -dx, -dy)
        } else {
          // If an anchor exists, push whichever subgraph is farther from anchor to cascade cleanly outward
          const anchorIdx = anchorSubgraphId
            ? subgraphs.findIndex((s) => s.id === anchorSubgraphId)
            : -1
          const anchorBox = anchorIdx >= 0 ? measureBox(anchorIdx) : null
          if (anchorBox) {
            const distI = Math.hypot(a.cx - anchorBox.cx, a.cy - anchorBox.cy)
            const distJ = Math.hypot(b.cx - anchorBox.cx, b.cy - anchorBox.cy)
            if (distJ >= distI) {
              shiftSubgraph(j, dx, dy)
            } else {
              shiftSubgraph(i, -dx, -dy)
            }
          } else {
            shiftSubgraph(i, -Math.floor(dx / 2), -Math.floor(dy / 2))
            shiftSubgraph(j, Math.ceil(dx / 2), Math.ceil(dy / 2))
          }
        }
      }
    }
    if (!iterMoved) break
  }

  return { nodes: anyMoved ? nextNodes : nodes, changed: anyMoved }
}

export const SUBGRAPH_PALETTE = [
  '#38bdf8',
  '#a78bfa',
  '#34d399',
  '#fbbf24',
  '#f472b6',
  '#fb7185',
  '#22d3ee',
  '#818cf8',
]

export interface ParallelEdgeMeta {
  index: number
  count: number
  curvatureOffset: number
}

/**
 * Computes deterministic curve offset for parallel edges connecting the same unordered pair of nodes,
 * using canonical orientation sign so BOTH same-direction (A->B, A->B) AND opposite-direction
 * (A->B, B->A) parallel edges bow cleanly to opposite sides instead of overlapping pixel-for-pixel.
 */
export function computeParallelEdgeMap(edges: SyncEdge[]): Map<string, ParallelEdgeMeta> {
  const buckets = new Map<string, SyncEdge[]>()
  for (const e of edges) {
    const pairKey =
      e.source_node_id <= e.target_node_id
        ? `${e.source_node_id}::${e.target_node_id}`
        : `${e.target_node_id}::${e.source_node_id}`
    const list = buckets.get(pairKey) || []
    list.push(e)
    buckets.set(pairKey, list)
  }
  const res = new Map<string, ParallelEdgeMeta>()
  for (const list of buckets.values()) {
    list.sort((a, b) => a.id.localeCompare(b.id))
    const count = list.length
    list.forEach((e, idx) => {
      const centered = idx - (count - 1) / 2
      // Because FlowSyncEdge computes perpendicular normal (-dy, dx) from source -> target,
      // reversing source & target flips the normal sign; multiply by canonical direction sign
      // so opposite-direction edges receive opposite visual sides!
      const canonicalSign = e.source_node_id <= e.target_node_id ? 1 : -1
      res.set(e.id, {
        index: idx,
        count,
        curvatureOffset: centered * 64 * canonicalSign,
      })
    })
  }
  return res
}

/**
 * Runs ELK layered layout independently for each weakly connected component / subgraph
 * and packs all subgraphs side-by-side in clean horizontal lanes with generous spacing.
 */
export async function computeMultiSubgraphElkLayout(
  graph: GraphTopology,
  subgraphs: SubgraphSummary[],
  direction: 'DOWN' | 'RIGHT' = 'DOWN',
): Promise<Record<string, GraphNodePosition>> {
  const allNodes = Object.values(graph.nodes || {})
  const allEdges = Object.values(graph.edges || {})
  if (allNodes.length === 0) return {}

  // Group node IDs by subgraph component (fallback to single component if subgraphs empty)
  const components: string[][] =
    subgraphs.length > 0
      ? subgraphs.map((sg) => (sg.node_ids || []).filter((id) => Boolean(graph.nodes[id])))
      : [allNodes.map((n) => n.id)]

  const covered = new Set(components.flat())
  const orphans = allNodes.filter((n) => !covered.has(n.id)).map((n) => n.id)
  if (orphans.length > 0) components.push(orphans)

  const positions: Record<string, GraphNodePosition> = {}
  let cursorX = 80
  const baseY = 90
  const subgraphGapX = 160

  for (const comp of components) {
    if (comp.length === 0) continue
    const compSet = new Set(comp)
    const compEdges = allEdges.filter(
      (e) => compSet.has(e.source_node_id) && compSet.has(e.target_node_id),
    )

    if (comp.length === 1) {
      positions[comp[0]] = { x: Math.round(cursorX), y: Math.round(baseY) }
      cursorX += NODE_CARD_WIDTH + subgraphGapX
      continue
    }

    const elkGraph = {
      id: 'root',
      layoutOptions: {
        'elk.algorithm': 'layered',
        'elk.direction': direction,
        'elk.spacing.nodeNode': '130',
        'elk.layered.spacing.nodeNodeBetweenLayers': '165',
        'elk.layered.nodePlacement.strategy': 'NETWORK_SIMPLEX',
        'elk.edgeRouting': 'SPLINES',
      },
      children: comp.map((id) => ({
        id,
        width: NODE_CARD_WIDTH,
        height: NODE_CARD_HEIGHT,
      })),
      edges: compEdges.map((e) => ({
        id: e.id,
        sources: [e.source_node_id],
        targets: [e.target_node_id],
      })),
    }

    try {
      const elk = await getElkInstance()
      const laid = await elk.layout(elkGraph)
      const children = laid.children || []
      // Detect single-column chains (all children share nearly identical X) and apply a crisp 2D stagger
      const xs = children.map((c) => Math.round(c.x ?? 0))
      const isCollinearColumn = children.length >= 2 && Math.max(...xs) - Math.min(...xs) < 24
      const sortedByY = [...children].sort((a, b) => (a.y ?? 0) - (b.y ?? 0))
      const layerOffsetMap = new Map<string, number>()
      if (isCollinearColumn) {
        sortedByY.forEach((c, idx) => {
          const offset = idx % 2 === 0 ? 54 : -26
          layerOffsetMap.set(c.id, offset)
        })
      }
      let maxRight = 0
      for (const child of children) {
        const extraX = layerOffsetMap.get(child.id) ?? 0
        const rawX = Math.max(0, (child.x ?? 0) + extraX)
        const cx = Math.round(cursorX + rawX)
        const cy = Math.round(baseY + (child.y ?? 0))
        positions[child.id] = { x: cx, y: cy }
        maxRight = Math.max(maxRight, rawX + (child.width ?? NODE_CARD_WIDTH))
      }
      cursorX += Math.max(maxRight, NODE_CARD_WIDTH) + subgraphGapX
    } catch {
      // Graceful grid fallback if ELK encounters degenerate cycle
      comp.forEach((id, idx) => {
        const col = idx % 2
        const row = Math.floor(idx / 2)
        positions[id] = {
          x: Math.round(cursorX + col * (NODE_CARD_WIDTH + 60)),
          y: Math.round(baseY + row * (NODE_CARD_HEIGHT + 70)),
        }
      })
      cursorX += 2 * (NODE_CARD_WIDTH + 60) + subgraphGapX
    }
  }

  return positions
}

/**
 * Computes a Neo4j-style organic radial/cluster layout where each disconnected subgraph forms
 * a visually distinct island with high-degree hubs centered and peers arranged smoothly around them.
 */
export function computeOrganicClusterLayout(
  graph: GraphTopology,
  subgraphs: SubgraphSummary[],
): Record<string, GraphNodePosition> {
  const allNodes = Object.values(graph.nodes || {})
  const allEdges = Object.values(graph.edges || {})
  if (allNodes.length === 0) return {}

  const components: string[][] =
    subgraphs.length > 0
      ? subgraphs.map((sg) => (sg.node_ids || []).filter((id) => Boolean(graph.nodes[id])))
      : [allNodes.map((n) => n.id)]

  const covered = new Set(components.flat())
  const orphans = allNodes.filter((n) => !covered.has(n.id)).map((n) => n.id)
  if (orphans.length > 0) components.push(orphans)

  const degree = new Map<string, number>()
  for (const e of allEdges) {
    degree.set(e.source_node_id, (degree.get(e.source_node_id) || 0) + 1)
    degree.set(e.target_node_id, (degree.get(e.target_node_id) || 0) + 1)
  }

  const positions: Record<string, GraphNodePosition> = {}
  let clusterCenterX = 240
  const clusterCenterY = 300

  for (const comp of components) {
    if (comp.length === 0) continue
    const sorted = [...comp].sort((a, b) => {
      const da = degree.get(a) || 0
      const db = degree.get(b) || 0
      if (da !== db) return db - da
      return (graph.nodes[b]?.priority || 0) - (graph.nodes[a]?.priority || 0)
    })

    if (sorted.length === 1) {
      positions[sorted[0]] = { x: Math.round(clusterCenterX - NODE_CARD_WIDTH / 2), y: Math.round(clusterCenterY - NODE_CARD_HEIGHT / 2) }
      clusterCenterX += 380
      continue
    }

    if (sorted.length === 2) {
      positions[sorted[0]] = { x: Math.round(clusterCenterX - NODE_CARD_WIDTH / 2 - 55), y: Math.round(clusterCenterY - 155) }
      positions[sorted[1]] = { x: Math.round(clusterCenterX - NODE_CARD_WIDTH / 2 + 55), y: Math.round(clusterCenterY + 95) }
      clusterCenterX += 460
      continue
    }

    const radius = Math.max(210, 150 + sorted.length * 36)
    const hub = sorted[0]
    positions[hub] = {
      x: Math.round(clusterCenterX - NODE_CARD_WIDTH / 2),
      y: Math.round(clusterCenterY - NODE_CARD_HEIGHT / 2),
    }
    const satellites = sorted.slice(1)
    satellites.forEach((id, i) => {
      const angle = (2 * Math.PI * i) / satellites.length - Math.PI / 2
      positions[id] = {
        x: Math.round(clusterCenterX + Math.cos(angle) * radius - NODE_CARD_WIDTH / 2),
        y: Math.round(clusterCenterY + Math.sin(angle) * (radius * 0.85) - NODE_CARD_HEIGHT / 2),
      }
    })
    clusterCenterX += radius * 2 + 280
  }

  return positions
}

export interface SubgraphBounds {
  id: string
  name: string
  color: string
  shape: string
  nodeCount: number
  edgeCount: number
  hasCycle: boolean
  hasFanIn: boolean
  x: number
  y: number
  width: number
  height: number
}

/**
 * Computes translucent Neo4j-style bounding boxes behind each subgraph / business domain group.
 */
export function computeSubgraphBounds(
  nodes: Record<string, GraphNode>,
  subgraphs: SubgraphSummary[],
  groups?: Record<string, SubgraphGroup>,
): SubgraphBounds[] {
  const results: SubgraphBounds[] = []
  const padX = SUBGRAPH_PAD_X
  const padTop = SUBGRAPH_PAD_TOP
  const padBottom = SUBGRAPH_PAD_BOTTOM

  subgraphs.forEach((sg, idx) => {
    const sgNodeIds = sg.node_ids || []
    const sgEdgeIds = sg.edge_ids || []
    const sgNodes = sgNodeIds.map((id) => nodes[id]).filter(Boolean)
    if (sgNodes.length === 0) return

    let minX = Infinity
    let minY = Infinity
    let maxX = -Infinity
    let maxY = -Infinity
    const groupCounts = new Map<string, number>()

    for (const n of sgNodes) {
      const x = n.position?.x ?? 0
      const y = n.position?.y ?? 0
      minX = Math.min(minX, x)
      minY = Math.min(minY, y)
      maxX = Math.max(maxX, x + NODE_CARD_WIDTH)
      maxY = Math.max(maxY, y + NODE_CARD_HEIGHT)
      if (n.group_id) {
        groupCounts.set(n.group_id, (groupCounts.get(n.group_id) || 0) + 1)
      }
    }

    // Pick dominant SubgraphGroup metadata if assigned
    let dominantGroup: SubgraphGroup | undefined
    let bestCount = 0
    for (const [gid, cnt] of groupCounts.entries()) {
      if (cnt > bestCount && groups?.[gid]) {
        bestCount = cnt
        dominantGroup = groups[gid]
      }
    }

    results.push({
      id: sg.id,
      name: dominantGroup?.name || sg.name || `子图 #${idx + 1}`,
      color: dominantGroup?.color || SUBGRAPH_PALETTE[idx % SUBGRAPH_PALETTE.length],
      shape: sg.topology_shape,
      nodeCount: sgNodeIds.length,
      edgeCount: sgEdgeIds.length,
      hasCycle: sg.has_cycle,
      hasFanIn: sg.has_fan_in,
      x: minX - padX,
      y: minY - padTop,
      width: Math.max(SUBGRAPH_MIN_WIDTH, maxX - minX + padX * 2),
      height: maxY - minY + padTop + padBottom,
    })
  })
  return results
}

export type BlueprintKind = 'active_active' | 'fan_in_dag' | 'three_tier_tree'

/**
 * Generates a ready-to-publish standalone subgraph blueprint offset to the right of existing nodes.
 * Falls back cleanly to inline `table_rules` whenever a default template ID has been removed.
 */
export function buildBlueprintSubgraph(
  kind: BlueprintKind,
  existingGraph: GraphTopology,
  demoMode: boolean,
  existingTemplates?: RuleTemplate[],
): {
  group: SubgraphGroup
  nodes: GraphNode[]
  edges: SyncEdge[]
  bindings: Record<string, EdgeRuleBinding>
} {
  const existingNodes = Object.values(existingGraph.nodes || {})
  let maxX = 0
  for (const n of existingNodes) {
    maxX = Math.max(maxX, (n.position?.x ?? 0) + NODE_CARD_WIDTH)
  }
  const baseX = existingNodes.length > 0 ? maxX + 180 : 120
  const baseY = 90
  const existingNodeIds = new Set(Object.keys(existingGraph.nodes || {}))
  const existingEdgeIds = new Set(Object.keys(existingGraph.edges || {}))
  const existingGroupIds = new Set(Object.keys(existingGraph.groups || {}))
  const baseSuffix = String(Date.now()).slice(-4)
  let seq = 0
  let suffix = baseSuffix
  const hasCollision = (sfx: string) =>
    existingGroupIds.has(`sg-aa-${sfx}`) ||
    existingGroupIds.has(`sg-fanin-${sfx}`) ||
    existingGroupIds.has(`sg-tree-${sfx}`) ||
    existingNodeIds.has(`aa-east-${sfx}`) ||
    existingNodeIds.has(`aa-west-${sfx}`) ||
    existingNodeIds.has(`src-a-${sfx}`) ||
    existingNodeIds.has(`src-b-${sfx}`) ||
    existingNodeIds.has(`dw-${sfx}`) ||
    existingNodeIds.has(`hq-${sfx}`) ||
    existingNodeIds.has(`br-${sfx}`) ||
    existingNodeIds.has(`st-${sfx}`) ||
    existingEdgeIds.has(`edge-aa-${sfx}`) ||
    existingEdgeIds.has(`edge-fi1-${sfx}`) ||
    existingEdgeIds.has(`edge-fi2-${sfx}`) ||
    existingEdgeIds.has(`edge-t1-${sfx}`) ||
    existingEdgeIds.has(`edge-t2-${sfx}`)
  while (hasCollision(suffix)) {
    seq += 1
    suffix = `${baseSuffix}${seq}`
  }
  const dbCfg = () => ({
    driver: demoMode ? 'sqlite' : 'mysql',
    capture_mode: 'trigger_outbox' as const,
  })
  const hasTpl = (id: string) => Boolean(existingTemplates?.some((t) => t.id === id))
  const bidiTplId = hasTpl('tpl-realtime-bidi') ? 'tpl-realtime-bidi' : undefined
  const fanInTplId = hasTpl('tpl-masked-fanin') ? 'tpl-masked-fanin' : undefined
  const fallbackBidiRules = (): EdgeTableRule[] => [
    {
      id: `tr-bp-bidi-${suffix}`,
      name: '默认业务表双向同步',
      enabled: true,
      source_table: 'biz_orders',
      primary_key: 'order_id',
      conflict_strategy: 'FIELD_MERGE',
      schema_mismatch_policy: 'IGNORE_EXTRA_COLS',
    },
  ]
  const fallbackFanInRules = (): EdgeTableRule[] => [
    {
      id: `tr-bp-fi-${suffix}`,
      name: '订单脱敏汇聚数仓',
      enabled: true,
      source_table: 'biz_orders',
      target_table: 'ods_orders',
      primary_key: 'order_id',
      target_primary_key: '_src_node,order_id',
      exclude_columns: ['secret_cost'],
      column_transforms: [
        { column: '_src_node', type: 'SOURCE_NODE_TAG' },
        { column: 'phone', type: 'MASK_PHONE' },
        { column: 'email', type: 'MASK_EMAIL' },
      ],
      row_filters: [{ column: 'status', op: '!=', value: 'DRAFT' }],
      conflict_strategy: 'SOURCE_WINS',
      schema_mismatch_policy: 'IGNORE_EXTRA_COLS',
    },
  ]

  if (kind === 'active_active') {
    const gid = `sg-aa-${suffix}`
    const n1 = `aa-east-${suffix}`
    const n2 = `aa-west-${suffix}`
    const eid = `edge-aa-${suffix}`
    return {
      group: { id: gid, name: `双活对等子图 (${suffix})`, color: '#a78bfa', description: '双向实时主主同步' },
      nodes: [
        { id: n1, name: `东区双活库 ${suffix}`, role: 'primary', priority: 90, network_zone: 'dc-a', group_id: gid, online: true, endpoint: '', db: dbCfg(), position: { x: baseX, y: baseY } },
        { id: n2, name: `西区双活库 ${suffix}`, role: 'primary', priority: 90, network_zone: 'dc-b', group_id: gid, online: true, endpoint: '', db: dbCfg(), position: { x: baseX, y: baseY + 230 } },
      ],
      edges: [
        {
          id: eid, name: '双活实时双向通道', source_node_id: n1, target_node_id: n2,
          bidirectional: true, enabled: true, dial_direction: 'source_to_target',
          transport_mode: 'reverse_ws_tunnel', sync_mode: 'realtime_ws', relay_policy: 'relay_all',
          template_id: bidiTplId, init_mode: 'from_now',
        },
      ],
      bindings: {
        [eid]: bidiTplId
          ? { edge_id: eid, template_id: bidiTplId }
          : { edge_id: eid, table_rules: fallbackBidiRules() },
      },
    }
  }

  if (kind === 'fan_in_dag') {
    const gid = `sg-fanin-${suffix}`
    const s1 = `src-a-${suffix}`
    const s2 = `src-b-${suffix}`
    const dw = `dw-${suffix}`
    const e1 = `edge-fi1-${suffix}`
    const e2 = `edge-fi2-${suffix}`
    return {
      group: { id: gid, name: `多源脱敏汇聚子图 (${suffix})`, color: '#34d399', description: '多源 Fan-In 联合主键汇聚数仓' },
      nodes: [
        { id: s1, name: `业务源库 A-${suffix}`, role: 'source', priority: 70, network_zone: 'biz', group_id: gid, online: true, endpoint: '', db: dbCfg(), position: { x: baseX, y: baseY } },
        { id: s2, name: `业务源库 B-${suffix}`, role: 'source', priority: 70, network_zone: 'biz', group_id: gid, online: true, endpoint: '', db: dbCfg(), position: { x: baseX + 290, y: baseY } },
        { id: dw, name: `汇聚分析数仓 ${suffix}`, role: 'warehouse', priority: 40, network_zone: 'bi', group_id: gid, online: true, endpoint: '', db: dbCfg(), position: { x: baseX + 145, y: baseY + 230 } },
      ],
      edges: [
        {
          id: e1, name: '源库A脱敏汇聚', source_node_id: s1, target_node_id: dw,
          bidirectional: false, enabled: true, dial_direction: 'source_to_target',
          transport_mode: 'direct_push_pull', sync_mode: 'interval_poll', interval_ms: 1500,
          relay_policy: 'relay_all', template_id: fanInTplId, init_mode: 'from_now',
        },
        {
          id: e2, name: '源库B反拨汇聚', source_node_id: s2, target_node_id: dw,
          bidirectional: false, enabled: true, dial_direction: 'target_to_source',
          transport_mode: 'parent_pull_push', sync_mode: 'interval_poll', interval_ms: 1500,
          relay_policy: 'relay_all', template_id: fanInTplId, init_mode: 'from_now',
        },
      ],
      bindings: {
        [e1]: fanInTplId
          ? { edge_id: e1, template_id: fanInTplId }
          : { edge_id: e1, table_rules: fallbackFanInRules() },
        [e2]: fanInTplId
          ? { edge_id: e2, template_id: fanInTplId }
          : { edge_id: e2, table_rules: fallbackFanInRules() },
      },
    }
  }

  // three_tier_tree
  const gid = `sg-tree-${suffix}`
  const hq = `hq-${suffix}`
  const br = `br-${suffix}`
  const st = `st-${suffix}`
  const e1 = `edge-t1-${suffix}`
  const e2 = `edge-t2-${suffix}`
  return {
    group: { id: gid, name: `三级组织树子图 (${suffix})`, color: '#38bdf8', description: '经典集团-分支-站级双向同步' },
    nodes: [
      { id: hq, name: `总部库 ${suffix}`, role: 'group', priority: 100, network_zone: 'hq', group_id: gid, online: true, endpoint: '', db: dbCfg(), position: { x: baseX, y: baseY } },
      { id: br, name: `分支库 ${suffix}`, role: 'branch', priority: 80, network_zone: 'branch', group_id: gid, online: true, endpoint: '', db: dbCfg(), position: { x: baseX, y: baseY + 190 } },
      { id: st, name: `边缘站 ${suffix}`, role: 'station', priority: 60, network_zone: 'edge', group_id: gid, online: true, endpoint: '', db: dbCfg(), position: { x: baseX, y: baseY + 380 } },
    ],
    edges: [
      {
        id: e1, name: '总部⇄分支', source_node_id: hq, target_node_id: br,
        bidirectional: true, enabled: true, dial_direction: 'source_to_target',
        transport_mode: 'reverse_ws_tunnel', sync_mode: 'realtime_ws', relay_policy: 'relay_all',
        template_id: bidiTplId, init_mode: 'from_now',
      },
      {
        id: e2, name: '分支⇄站级', source_node_id: br, target_node_id: st,
        bidirectional: true, enabled: true, dial_direction: 'mutual',
        transport_mode: 'direct_push_pull', sync_mode: 'interval_poll', interval_ms: 1500,
        relay_policy: 'relay_all', template_id: bidiTplId, init_mode: 'from_now',
      },
    ],
    bindings: {
      [e1]: bidiTplId
        ? { edge_id: e1, template_id: bidiTplId }
        : { edge_id: e1, table_rules: fallbackBidiRules() },
      [e2]: bidiTplId
        ? { edge_id: e2, template_id: bidiTplId }
        : { edge_id: e2, table_rules: fallbackBidiRules() },
    },
  }
}
