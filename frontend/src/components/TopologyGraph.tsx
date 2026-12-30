import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { createPortal } from 'react-dom'
import {
  Maximize2,
  Minimize2,
  Moon,
  RotateCcw,
  Sun,
  ZoomIn,
  ZoomOut,
} from 'lucide-react'
import { NodeRuntimeStats, TopologyLink } from '../api/client'
import { acquireBodyScrollLock, hasActiveModalOverlay } from './Modal'
import {
  captureLabel,
  driverLabel,
  formatHLCString,
  formatIsoTime,
  formatLatencyMS,
  formatProbeError,
  levelLabel,
  nodeStatusLabel,
  resolveNodeStatus,
} from '../utils/labels'

interface Props {
  nodes: NodeRuntimeStats[]
  links: TopologyLink[]
  selectedId: string | null
  onSelect: (node: NodeRuntimeStats) => void
  clusterConfigVersion?: number
  failoverActive?: boolean
}

type TopoTheme = 'dark' | 'light'

function isLinkPolicyRestricted(link: TopologyLink, from?: NodeRuntimeStats, to?: NodeRuntimeStats): boolean {
  if (link.status) return link.status === 'policy_restricted'
  return !link.active && (resolveNodeStatus(from) === 'policy_restricted' || resolveNodeStatus(to) === 'policy_restricted')
}

const THEME_STORAGE_KEY = 'treesync_topo_theme'

const CARD_W = 250
const CARD_H = 108
const H_GAP = 40
const SLOT_W = CARD_W + H_GAP
const ROW_H = 178
const LEFT_GUTTER = 116
const RIGHT_PAD = 42
const TOP_PAD = 28
const BOTTOM_PAD = 30

interface TransportMeta {
  darkColor: string
  lightColor: string
  darkSoft: string
  lightSoft: string
  label: string
  shortLabel: string
  dirGlyph: string
  bidirectionalFlow: boolean
}

const TRANSPORT_META: Record<string, TransportMeta> = {
  reverse_ws_tunnel: {
    darkColor: '#a78bfa',
    lightColor: '#7c3aed',
    darkSoft: 'rgba(139, 92, 246, 0.16)',
    lightSoft: '#f5f3ff',
    label: '上级反拨隧道',
    shortLabel: '反拨隧道',
    dirGlyph: '↓⇄',
    bidirectionalFlow: true,
  },
  parent_pull_push: {
    darkColor: '#60a5fa',
    lightColor: '#2563eb',
    darkSoft: 'rgba(59, 130, 246, 0.16)',
    lightSoft: '#eff6ff',
    label: '上级定时拉推',
    shortLabel: '定时拉推',
    dirGlyph: '↓⇄',
    bidirectionalFlow: true,
  },
  direct_push_pull: {
    darkColor: '#34d399',
    lightColor: '#059669',
    darkSoft: 'rgba(16, 185, 129, 0.16)',
    lightSoft: '#ecfdf5',
    label: '上下级直连',
    shortLabel: '上下级直连',
    dirGlyph: '⇄',
    bidirectionalFlow: true,
  },
  ssh_bastion: {
    darkColor: '#22d3ee',
    lightColor: '#0891b2',
    darkSoft: 'rgba(6, 182, 212, 0.16)',
    lightSoft: '#ecfeff',
    label: 'SSH 跳板机',
    shortLabel: 'SSH 跳板',
    dirGlyph: '🔒',
    bidirectionalFlow: true,
  },
  failover_direct: {
    darkColor: '#fbbf24',
    lightColor: '#d97706',
    darkSoft: 'rgba(245, 158, 11, 0.18)',
    lightSoft: '#fffbeb',
    label: '容灾直连旁路',
    shortLabel: '容灾旁路',
    dirGlyph: '⚡',
    bidirectionalFlow: true,
  },
}

const DEFAULT_TRANSPORT: TransportMeta = {
  darkColor: '#94a3b8',
  lightColor: '#64748b',
  darkSoft: 'rgba(148, 163, 184, 0.15)',
  lightSoft: '#f1f5f9',
  label: '同步通道',
  shortLabel: '同步通道',
  dirGlyph: '⇄',
  bidirectionalFlow: false,
}

const DIAL_DIR_LABELS: Record<string, string> = {
  parent_to_child: '上级主动建连穿透，通道建立后全双工双向同步',
  bidirectional: '上下级均可直连互通，双向实时同步',
  bastion_to_parent: '经 SSH 跳板机加密隧道向安全域上报与拉取',
  failover_bypass: '上级节点通过直连旁路与目标节点同步',
}

function tierColors(level: number, dark: boolean): { accent: string; accentEnd: string; soft: string } {
  if (level === 0) {
    return {
      accent: dark ? '#38bdf8' : '#2563eb',
      accentEnd: dark ? '#818cf8' : '#4f46e5',
      soft: dark ? 'rgba(56, 189, 248, 0.12)' : 'rgba(37, 99, 235, 0.08)',
    }
  }
  if (level === 1) {
    return {
      accent: dark ? '#a78bfa' : '#7c3aed',
      accentEnd: dark ? '#c084fc' : '#9333ea',
      soft: dark ? 'rgba(167, 139, 250, 0.12)' : 'rgba(124, 58, 237, 0.08)',
    }
  }
  if (level === 2) {
    return {
      accent: dark ? '#34d399' : '#059669',
      accentEnd: dark ? '#2dd4bf' : '#0d9488',
      soft: dark ? 'rgba(52, 211, 153, 0.12)' : 'rgba(5, 150, 105, 0.08)',
    }
  }
  return {
    accent: dark ? '#fbbf24' : '#d97706',
    accentEnd: dark ? '#fb923c' : '#ea580c',
    soft: dark ? 'rgba(251, 191, 36, 0.12)' : 'rgba(217, 119, 6, 0.08)',
  }
}

function formatCompactCount(n: number): string {
  if (!Number.isFinite(n)) return '0'
  if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(1)}M`
  if (n >= 10_000) return `${(n / 1_000).toFixed(1)}k`
  return n.toLocaleString()
}

function shortDriverBadge(driver?: string): { text: string; darkBg: string; darkFg: string; lightBg: string; lightFg: string } {
  const d = (driver || 'mysql').toLowerCase()
  if (d === 'postgres' || d === 'postgresql' || d === 'pg') {
    return { text: 'PG', darkBg: 'rgba(99, 102, 241, 0.22)', darkFg: '#a5b4fc', lightBg: '#eef2ff', lightFg: '#4338ca' }
  }
  if (d === 'mariadb') {
    return { text: 'MariaDB', darkBg: 'rgba(245, 158, 11, 0.2)', darkFg: '#fcd34d', lightBg: '#fffbeb', lightFg: '#b45309' }
  }
  if (d === 'sqlite' || d === 'sqlite3') {
    return { text: 'SQLite', darkBg: 'rgba(20, 184, 166, 0.2)', darkFg: '#5eead4', lightBg: '#f0fdfa', lightFg: '#0f766e' }
  }
  return { text: 'MySQL', darkBg: 'rgba(56, 189, 248, 0.18)', darkFg: '#7dd3fc', lightBg: '#e0f2fe', lightFg: '#0369a1' }
}

function shortCaptureTag(mode?: string): string {
  if (mode === 'mysql_binlog') return 'Binlog'
  if (mode === 'watermark_poll') return '轮询'
  return '触发器'
}

/**
 * Separates human-readable node name from parenthesized IP/host suffixes
 * (e.g. "郑州分公司 (41.68.171.201)" -> title "郑州分公司", host "41.68.171.201:27310")
 * so node titles never get truncated mid-IP while endpoint remains crisp & complete.
 */
function parseNodeDisplay(n: NodeRuntimeStats): { title: string; host: string } {
  const cleanEndpoint = (n.endpoint || '')
    .trim()
    .replace(/^https?:\/\//i, '')
    .replace(/\/.*$/, '')

  let title = (n.name || n.node_id || '').trim()
  let parenHost = ''
  const m = title.match(/^(.+?)\s*[（(]\s*([0-9a-zA-Z.:-]+)\s*[)）]$/)
  if (m && /[.:]/.test(m[2])) {
    title = m[1].trim()
    parenHost = m[2].trim()
  }

  const host = cleanEndpoint || parenHost || n.node_id
  return { title: title || n.node_id, host }
}

function truncateText(text: string, maxUnits: number): string {
  let units = 0
  let out = ''
  for (const ch of text) {
    const w = ch.charCodeAt(0) > 127 ? 1.85 : 1
    if (units + w > maxUnits) return out.trimEnd() + '…'
    units += w
    out += ch
  }
  return text
}

function formatRelativeSync(n: NodeRuntimeStats): string {
  let ms = 0
  if (n.last_sync_at) {
    const parsed = Date.parse(n.last_sync_at)
    if (Number.isFinite(parsed) && parsed > 0) ms = parsed
  }
  if (!ms && n.hlc) {
    const first = Number(n.hlc.split(':')[0])
    if (Number.isFinite(first) && first > 0) ms = first
  }
  if (!ms) return '待同步'
  const diffSec = Math.max(0, Math.floor((Date.now() - ms) / 1000))
  if (diffSec < 10) return '刚刚'
  if (diffSec < 60) return `${diffSec}秒前`
  const diffMin = Math.floor(diffSec / 60)
  if (diffMin < 60) return `${diffMin}分钟前`
  const diffHr = Math.floor(diffMin / 60)
  if (diffHr < 24) return `${diffHr}小时前`
  return `${Math.floor(diffHr / 24)}天前`
}

function cubicPoint(
  t: number,
  x0: number,
  y0: number,
  cx1: number,
  cy1: number,
  cx2: number,
  cy2: number,
  x3: number,
  y3: number,
): { x: number; y: number } {
  const mt = 1 - t
  const mt2 = mt * mt
  const t2 = t * t
  const a = mt2 * mt
  const b = 3 * mt2 * t
  const c = 3 * mt * t2
  const d = t2 * t
  return {
    x: a * x0 + b * cx1 + c * cx2 + d * x3,
    y: a * y0 + b * cy1 + c * cy2 + d * y3,
  }
}

interface ComputedLink {
  key: string
  pathId: string
  link: TopologyLink
  meta: TransportMeta
  d: string
  labelX: number
  labelY: number
  fromAnchor: { x: number; y: number }
  toAnchor: { x: number; y: number }
}

interface HoverState {
  kind: 'node' | 'link'
  x: number
  y: number
  stageW: number
  stageH: number
  nodeId?: string
  linkKey?: string
  node?: NodeRuntimeStats
  link?: TopologyLink
}

export const TopologyGraph: React.FC<Props> = React.memo(
  ({ nodes, links, selectedId, onSelect, clusterConfigVersion, failoverActive }) => {
    const [theme, setTheme] = useState<TopoTheme>(() => {
      try {
        const saved = localStorage.getItem(THEME_STORAGE_KEY)
        return saved === 'light' ? 'light' : 'dark'
      } catch {
        return 'dark'
      }
    })
    const [zoom, setZoom] = useState(1)
    const [pan, setPan] = useState({ x: 0, y: 0 })
    const [dragging, setDragging] = useState(false)
    const [fullscreen, setFullscreen] = useState(false)
    const [hoveredNodeId, setHoveredNodeId] = useState<string | null>(null)
    const [hoveredLinkKey, setHoveredLinkKey] = useState<string | null>(null)
    const [activeModeFilter, setActiveModeFilter] = useState<string | null>(null)
    const [tooltip, setTooltip] = useState<HoverState | null>(null)
    const [entering, setEntering] = useState(() => {
      if (typeof window === 'undefined') return false
      return !window.matchMedia('(prefers-reduced-motion: reduce)').matches
    })

    const stageRef = useRef<HTMLDivElement | null>(null)
    const svgRef = useRef<SVGSVGElement | null>(null)
    const dragOriginRef = useRef<{ startX: number; startY: number; panX: number; panY: number } | null>(null)
    const pendingPanRef = useRef<{ x: number; y: number } | null>(null)
    const dragRafRef = useRef<number | null>(null)
    const zoomRef = useRef(zoom)
    zoomRef.current = zoom

    const isDark = theme === 'dark'
    const animateParticles = links.length <= 24

    const toggleTheme = useCallback(() => {
      setTheme((prev) => {
        const next: TopoTheme = prev === 'dark' ? 'light' : 'dark'
        try {
          localStorage.setItem(THEME_STORAGE_KEY, next)
        } catch {
          // ignore storage failures
        }
        return next
      })
    }, [])

    const resetView = useCallback(() => {
      setZoom(1)
      setPan({ x: 0, y: 0 })
    }, [])

    // Clear transient hover/tooltip/drag state & entrance animation when toggling fullscreen portal
    useEffect(() => {
      setTooltip(null)
      setHoveredNodeId(null)
      setHoveredLinkKey(null)
      if (dragRafRef.current !== null) {
        window.cancelAnimationFrame(dragRafRef.current)
        dragRafRef.current = null
      }
      pendingPanRef.current = null
      dragOriginRef.current = null
      setDragging(false)
      if (fullscreen) setEntering(false)
    }, [fullscreen])

    useEffect(() => {
      return () => {
        if (dragRafRef.current !== null) {
          window.cancelAnimationFrame(dragRafRef.current)
          dragRafRef.current = null
        }
      }
    }, [])

    // Lock body scroll and exit fullscreen cleanly on Esc (only when no modal/drawer sits above)
    useEffect(() => {
      if (!fullscreen) return
      const releaseScroll = acquireBodyScrollLock()
      const onKey = (e: KeyboardEvent) => {
        if (e.key === 'Escape' && !hasActiveModalOverlay()) setFullscreen(false)
      }
      window.addEventListener('keydown', onKey)
      return () => {
        releaseScroll()
        window.removeEventListener('keydown', onKey)
      }
    }, [fullscreen])

    const nodeMap = useMemo(() => {
      const m = new Map<string, NodeRuntimeStats>()
      for (const n of nodes) m.set(n.node_id, n)
      return m
    }, [nodes])

    // Subtree-aware Tidy Tree layout + smooth cubic Bezier & failover bypass curves
    const layout = useMemo(() => {
      const byId = new Map<string, NodeRuntimeStats>()
      const childrenMap = new Map<string, NodeRuntimeStats[]>()
      let maxLevel = 0

      for (const n of nodes) {
        byId.set(n.node_id, n)
        if (n.level > maxLevel) maxLevel = n.level
      }
      for (const n of nodes) {
        if (n.parent_id && byId.has(n.parent_id) && n.parent_id !== n.node_id) {
          const list = childrenMap.get(n.parent_id) || []
          list.push(n)
          childrenMap.set(n.parent_id, list)
        }
      }

      const roots = nodes.filter(
        (n) => !n.parent_id || !byId.has(n.parent_id) || n.parent_id === n.node_id,
      )
      roots.sort((a, b) => a.level - b.level)

      // Assign leaf slots via DFS post-order so every parent sits centered over its own subtree
      const slotCenter = new Map<string, number>()
      const visited = new Set<string>()
      let cursor = 0

      const placeSubtree = (nodeId: string): number => {
        if (visited.has(nodeId)) return slotCenter.get(nodeId) ?? cursor
        visited.add(nodeId)
        const kids = (childrenMap.get(nodeId) || []).filter((c) => !visited.has(c.node_id))
        if (kids.length === 0) {
          const c = cursor + 0.5
          cursor += 1
          slotCenter.set(nodeId, c)
          return c
        }
        const childCenters = kids.map((k) => placeSubtree(k.node_id))
        const center = (childCenters[0] + childCenters[childCenters.length - 1]) / 2
        slotCenter.set(nodeId, center)
        return center
      }

      for (const r of roots) {
        placeSubtree(r.node_id)
      }
      // Fallback for any disconnected cycle
      for (const n of nodes) {
        if (!visited.has(n.node_id)) placeSubtree(n.node_id)
      }

      const leafSlots = Math.max(1, cursor)
      const hasFailoverLinks = links.some((l) => l.is_failover)
      const extraSide = hasFailoverLinks ? 72 : 0
      const treeSpan = leafSlots * SLOT_W
      const minCanvasW = 980
      const width = Math.max(minCanvasW, LEFT_GUTTER + extraSide + treeSpan + extraSide + RIGHT_PAD)
      const innerAvail = width - LEFT_GUTTER - RIGHT_PAD
      const startX = LEFT_GUTTER + Math.max(extraSide, (innerAvail - treeSpan) / 2)
      const height = Math.max(360, TOP_PAD + BOTTOM_PAD + CARD_H + maxLevel * ROW_H)

      const pos = new Map<string, { x: number; y: number }>()
      for (const n of nodes) {
        const sc = slotCenter.get(n.node_id) ?? 0.5
        const x = startX + sc * SLOT_W
        const y = TOP_PAD + CARD_H / 2 + n.level * ROW_H
        pos.set(n.node_id, { x, y })
      }

      // Group level stats for swimlane bands
      const levelStats = Array.from({ length: maxLevel + 1 }, (_, lvl) => {
        const row = nodes.filter((n) => n.level === lvl)
        const online = row.filter((n) => resolveNodeStatus(n) === 'online').length
        const policyRestricted = row.filter((n) => resolveNodeStatus(n) === 'policy_restricted').length
        return {
          level: lvl,
          y: TOP_PAD + CARD_H / 2 + lvl * ROW_H,
          total: row.length,
          online,
          policyRestricted,
        }
      })

      // Compute smooth paths for all links
      let leftFailoverIdx = 0
      let rightFailoverIdx = 0
      let minArcX = 0
      let maxArcX = width

      const computedLinks: ComputedLink[] = []
      links.forEach((lk, idx) => {
        const from = pos.get(lk.from_id)
        const to = pos.get(lk.to_id)
        if (!from || !to) return
        const meta = TRANSPORT_META[lk.transport_mode] || DEFAULT_TRANSPORT
        const key = `${lk.from_id}__${lk.to_id}__${lk.transport_mode}__${idx}`
        const pathId = `ts-topo-link-${idx}-${lk.from_id.replace(/[^a-zA-Z0-9_-]/g, '_')}-${lk.to_id.replace(/[^a-zA-Z0-9_-]/g, '_')}`

        if (lk.is_failover) {
          const toNode = byId.get(lk.to_id)
          const bypassedParent = toNode?.parent_id ? pos.get(toNode.parent_id) : undefined
          // Route symmetrically around the bypassed parent card so left children sweep left and right children sweep right
          const sign = bypassedParent
            ? to.x < bypassedParent.x - 4
              ? -1
              : to.x > bypassedParent.x + 4
                ? 1
                : to.x <= from.x
                  ? -1
                  : 1
            : to.x <= from.x
              ? -1
              : 1
          const sideOrder = sign < 0 ? leftFailoverIdx++ : rightFailoverIdx++

          const x1 = from.x + sign * (CARD_W * 0.28)
          const y1 = from.y + CARD_H / 2
          const x2 = to.x + sign * (CARD_W * 0.18)
          const y2 = to.y - CARD_H / 2

          const anchorX = bypassedParent ? bypassedParent.x : (from.x + to.x) / 2
          // Solve cubic Bezier midpoint algebraically so the pill center clears the bypassed parent by >= 62px
          const desiredMidX = anchorX + sign * (CARD_W * 0.5 + 62 + sideOrder * 44)
          let outerEdge = (desiredMidX - 0.125 * (x1 + x2)) / 0.75

          // Avoid overlapping any sibling intermediate card on the chosen side
          const midNodes = nodes.filter(
            (m) =>
              m.node_id !== lk.from_id &&
              m.node_id !== lk.to_id &&
              m.node_id !== toNode?.parent_id &&
              m.level > (byId.get(lk.from_id)?.level ?? 0) &&
              m.level < (toNode?.level ?? 99),
          )
          for (const mn of midNodes) {
            const mp = pos.get(mn.node_id)
            if (!mp) continue
            const midCheckX = 0.125 * (x1 + x2) + 0.75 * outerEdge
            const halfClear = CARD_W * 0.5 + 52
            if (Math.abs(midCheckX - mp.x) < halfClear) {
              // Tuck smoothly into the midpoint corridor between bypassedParent and sibling if wide enough
              if (bypassedParent && Math.abs(mp.x - bypassedParent.x) > CARD_W + 96) {
                const gapMid = (bypassedParent.x + mp.x) / 2 + sign * sideOrder * 18
                outerEdge = (gapMid - 0.125 * (x1 + x2)) / 0.75
              } else {
                const safeMid = mp.x + sign * (CARD_W * 0.5 + 62 + sideOrder * 38)
                outerEdge = (safeMid - 0.125 * (x1 + x2)) / 0.75
              }
            }
          }

          // Keep left-sweeping curve cleanly to the right of the left tier label column
          const minSafeLeft = LEFT_GUTTER + 16
          if (sign < 0 && outerEdge < minSafeLeft) {
            minArcX = Math.min(minArcX, outerEdge - 66)
          }
          const cx1 = outerEdge
          const cy1 = y1 + (y2 - y1) * 0.24
          const cx2 = outerEdge
          const cy2 = y1 + (y2 - y1) * 0.76
          const d = `M ${x1} ${y1} C ${cx1} ${cy1}, ${cx2} ${cy2}, ${x2} ${y2}`
          // Stagger pill position vertically if multiple failover links share the same side
          const labelT = sideOrder % 2 === 0 ? 0.5 : 0.36
          const mid = cubicPoint(labelT, x1, y1, cx1, cy1, cx2, cy2, x2, y2)
          minArcX = Math.min(minArcX, Math.min(outerEdge, mid.x) - 62)
          maxArcX = Math.max(maxArcX, Math.max(outerEdge, mid.x) + 62)
          computedLinks.push({
            key,
            pathId,
            link: lk,
            meta,
            d,
            labelX: mid.x,
            labelY: mid.y,
            fromAnchor: { x: x1, y: y1 },
            toAnchor: { x: x2, y: y2 },
          })
          return
        }

        const x1 = from.x
        const y1 = from.y + CARD_H / 2
        const x2 = to.x
        const y2 = to.y - CARD_H / 2
        const dy = y2 - y1
        const cx1 = x1
        const cy1 = y1 + dy * 0.52
        const cx2 = x2
        const cy2 = y2 - dy * 0.52
        const d = `M ${x1} ${y1} C ${cx1} ${cy1}, ${cx2} ${cy2}, ${x2} ${y2}`
        // Place pill slightly below midpoint (t=0.55) so sibling branches spread generously apart
        const mid = cubicPoint(0.55, x1, y1, cx1, cy1, cx2, cy2, x2, y2)
        computedLinks.push({
          key,
          pathId,
          link: lk,
          meta,
          d,
          labelX: mid.x,
          labelY: mid.y,
          fromAnchor: { x: x1, y: y1 },
          toAnchor: { x: x2, y: y2 },
        })
      })

      // Shift viewBox origin slightly if a failover bypass arcs past the left/right boundary
      const viewMinX = Math.min(0, Math.floor(minArcX))
      const viewMaxX = Math.max(width, Math.ceil(maxArcX))
      const viewWidth = viewMaxX - viewMinX

      return {
        width,
        height,
        viewMinX,
        viewWidth,
        pos,
        levelStats,
        computedLinks,
        childrenMap,
      }
    }, [nodes, links])

    // Lineage highlighting when hovering a node (ancestors + descendants)
    const focusedLineage = useMemo(() => {
      if (hoveredLinkKey) {
        const hit = layout.computedLinks.find((cl) => cl.key === hoveredLinkKey)
        if (hit) {
          return {
            nodes: new Set([hit.link.from_id, hit.link.to_id]),
            links: new Set([hit.key]),
          }
        }
      }
      if (!hoveredNodeId) return null

      const focusNodes = new Set<string>([hoveredNodeId])
      // Walk ancestors up to root
      let cur = nodeMap.get(hoveredNodeId)
      const guard = new Set<string>()
      while (cur?.parent_id && nodeMap.has(cur.parent_id) && !guard.has(cur.parent_id)) {
        guard.add(cur.parent_id)
        focusNodes.add(cur.parent_id)
        cur = nodeMap.get(cur.parent_id)
      }
      // Walk descendants down subtree
      const stack = [hoveredNodeId]
      while (stack.length > 0) {
        const id = stack.pop()!
        const kids = layout.childrenMap.get(id) || []
        for (const k of kids) {
          if (!focusNodes.has(k.node_id)) {
            focusNodes.add(k.node_id)
            stack.push(k.node_id)
          }
        }
      }
      const focusLinks = new Set<string>()
      for (const cl of layout.computedLinks) {
        if (focusNodes.has(cl.link.from_id) && focusNodes.has(cl.link.to_id)) {
          focusLinks.add(cl.key)
        }
      }
      return { nodes: focusNodes, links: focusLinks }
    }, [hoveredNodeId, hoveredLinkKey, layout.computedLinks, layout.childrenMap, nodeMap])

    // Dynamic legend: count actual transport modes present in current topology
    const activeTransportCounts = useMemo(() => {
      const counts = new Map<string, number>()
      for (const lk of links) {
        counts.set(lk.transport_mode, (counts.get(lk.transport_mode) || 0) + 1)
      }
      return Array.from(counts.entries()).map(([mode, count]) => ({
        mode,
        count,
        meta: TRANSPORT_META[mode] || DEFAULT_TRANSPORT,
      }))
    }, [links])

    // Live health summary pills
    const healthSummary = useMemo(() => {
      let online = 0
      let unreachable = 0
      let policyRestricted = 0
      let paused = 0
      let conflicts = 0
      let dlq = 0
      for (const n of nodes) {
        const st = resolveNodeStatus(n)
        if (st === 'online') online++
        else if (st === 'unreachable') unreachable++
        else if (st === 'policy_restricted') policyRestricted++
        else paused++
        conflicts += n.pending_conflicts || 0
        dlq += n.pending_dlq || 0
      }
      return {
        total: nodes.length,
        observable: Math.max(0, nodes.length - policyRestricted),
        online,
        unreachable,
        policyRestricted,
        paused,
        conflicts,
        dlq,
      }
    }, [nodes])

    // Clear filter if the filtered transport mode no longer exists
    useEffect(() => {
      if (activeModeFilter && !activeTransportCounts.some((t) => t.mode === activeModeFilter)) {
        setActiveModeFilter(null)
      }
    }, [activeModeFilter, activeTransportCounts])

    const updateTooltipCoords = useCallback(
      (e: React.MouseEvent, payload: Omit<HoverState, 'x' | 'y' | 'stageW' | 'stageH'>) => {
        const rect = stageRef.current?.getBoundingClientRect()
        if (!rect) return
        setTooltip({
          ...payload,
          x: e.clientX - rect.left,
          y: e.clientY - rect.top,
          stageW: rect.width,
          stageH: rect.height,
        })
      },
      [],
    )

    const handlePointerDown = useCallback(
      (e: React.PointerEvent<HTMLDivElement>) => {
        if (e.button !== 0) return
        const target = e.target as HTMLElement | SVGElement
        if (target.closest('[data-topo-interactive="true"]')) return
        setDragging(true)
        dragOriginRef.current = {
          startX: e.clientX,
          startY: e.clientY,
          panX: pan.x,
          panY: pan.y,
        }
        e.currentTarget.setPointerCapture(e.pointerId)
      },
      [pan.x, pan.y],
    )

    const handlePointerMove = useCallback((e: React.PointerEvent<HTMLDivElement>) => {
      if (!dragOriginRef.current) return
      const dx = e.clientX - dragOriginRef.current.startX
      const dy = e.clientY - dragOriginRef.current.startY
      pendingPanRef.current = {
        x: dragOriginRef.current.panX + dx,
        y: dragOriginRef.current.panY + dy,
      }
      if (dragRafRef.current === null) {
        dragRafRef.current = window.requestAnimationFrame(() => {
          dragRafRef.current = null
          const next = pendingPanRef.current
          if (next && svgRef.current) {
            svgRef.current.style.transform = `translate3d(${next.x}px, ${next.y}px, 0) scale(${zoomRef.current})`
          }
        })
      }
    }, [])

    const handlePointerUp = useCallback((e: React.PointerEvent<HTMLDivElement>) => {
      if (!dragOriginRef.current) return
      dragOriginRef.current = null
      if (dragRafRef.current !== null) {
        window.cancelAnimationFrame(dragRafRef.current)
        dragRafRef.current = null
      }
      if (pendingPanRef.current) {
        setPan(pendingPanRef.current)
        pendingPanRef.current = null
      }
      setDragging(false)
      try {
        e.currentTarget.releasePointerCapture(e.pointerId)
      } catch {
        // ignore if pointer was not captured
      }
    }, [])

    // Attach native non-passive wheel listener so Ctrl/Cmd+Wheel zoom calls preventDefault cleanly without console warnings
    useEffect(() => {
      const el = stageRef.current
      if (!el) return
      const onWheel = (e: WheelEvent) => {
        if (!e.ctrlKey && !e.metaKey) return
        e.preventDefault()
        const factor = e.deltaY < 0 ? 1.1 : 0.91
        setZoom((prev) => Math.max(0.55, Math.min(2.2, Number((prev * factor).toFixed(2)))))
      }
      el.addEventListener('wheel', onWheel, { passive: false })
      return () => el.removeEventListener('wheel', onWheel)
    }, [fullscreen])

    const hasFilteredLinks = !!activeModeFilter

    // Tree Signal Cascade (Version 1) timing map — skip recomputation once entrance completes
    const cascadeMeta = useMemo(() => {
      if (!entering) {
        return {
          nodeDelayById: new Map<string, number>(),
          linkDelayByKey: new Map<string, number>(),
          particlesDelayMs: 0,
          totalEnterMs: 0,
        }
      }
      const maxLevel = nodes.reduce((m, n) => Math.max(m, n.level), 0)
      const cappedMaxLevel = Math.min(maxLevel, 5)

      const nodesByLevel = new Map<number, NodeRuntimeStats[]>()
      for (const n of nodes) {
        const list = nodesByLevel.get(n.level) || []
        list.push(n)
        nodesByLevel.set(n.level, list)
      }
      const nodeDelayById = new Map<string, number>()
      nodesByLevel.forEach((row, lvl) => {
        const sorted = [...row].sort((a, b) => (layout.pos.get(a.node_id)?.x ?? 0) - (layout.pos.get(b.node_id)?.x ?? 0))
        sorted.forEach((n, idx) => {
          nodeDelayById.set(n.node_id, 60 + Math.min(lvl, 5) * 460 + Math.min(idx, 6) * 75)
        })
      })

      const linksByFromLevel = new Map<number, ComputedLink[]>()
      for (const cl of layout.computedLinks) {
        const fromLvl = nodeMap.get(cl.link.from_id)?.level ?? 0
        const list = linksByFromLevel.get(fromLvl) || []
        list.push(cl)
        linksByFromLevel.set(fromLvl, list)
      }
      const linkDelayByKey = new Map<string, number>()
      linksByFromLevel.forEach((list, fromLvl) => {
        const sorted = [...list].sort((a, b) => a.toAnchor.x - b.toAnchor.x)
        sorted.forEach((cl, idx) => {
          linkDelayByKey.set(cl.key, 260 + Math.min(fromLvl, 5) * 460 + Math.min(idx, 6) * 55)
        })
      })

      const particlesDelayMs = 360 + cappedMaxLevel * 460 + 460
      const totalEnterMs = 60 + cappedMaxLevel * 460 + 1020

      return { nodeDelayById, linkDelayByKey, particlesDelayMs, totalEnterMs }
    }, [entering, nodes, layout.pos, layout.computedLinks, nodeMap])

    useEffect(() => {
      if (!entering) return
      const timer = window.setTimeout(() => setEntering(false), cascadeMeta.totalEnterMs)
      return () => window.clearTimeout(timer)
    }, [entering, cascadeMeta.totalEnterMs])

    // Palette tokens based on selected canvas theme
    const P = isDark
      ? {
          cardBgStart: '#162033',
          cardBgEnd: '#0f172a',
          cardPausedBg: '#111827',
          cardPolicyBg: '#18182f',
          cardErrBgStart: '#29151d',
          cardErrBgEnd: '#1a1118',
          cardBorder: 'rgba(148, 163, 184, 0.24)',
          cardHoverBorder: 'rgba(125, 211, 252, 0.65)',
          textPrimary: '#f8fafc',
          textSecondary: '#94a3b8',
          textMuted: '#64748b',
          divider: 'rgba(148, 163, 184, 0.14)',
          metricTray: 'rgba(15, 23, 42, 0.66)',
          metricTrayBorder: 'rgba(148, 163, 184, 0.12)',
          swimlaneEven: 'rgba(30, 41, 59, 0.34)',
          swimlaneOdd: 'rgba(15, 23, 42, 0.26)',
          swimlaneBorder: 'rgba(148, 163, 184, 0.09)',
          pillBg: '#0f172a',
          pillInactiveStroke: '#475569',
          inactiveStroke: '#475569',
          selectGlow: '#38bdf8',
          portCore: '#0f172a',
          gridDot: 'rgba(148, 163, 184, 0.16)',
        }
      : {
          cardBgStart: '#ffffff',
          cardBgEnd: '#f8fafc',
          cardPausedBg: '#f8fafc',
          cardPolicyBg: '#f5f3ff',
          cardErrBgStart: '#fff5f5',
          cardErrBgEnd: '#fef2f2',
          cardBorder: '#dbe3ee',
          cardHoverBorder: '#60a5fa',
          textPrimary: '#0f172a',
          textSecondary: '#475569',
          textMuted: '#64748b',
          divider: '#eef2f6',
          metricTray: '#f1f5f9',
          metricTrayBorder: '#e2e8f0',
          swimlaneEven: 'rgba(248, 250, 252, 0.85)',
          swimlaneOdd: 'rgba(241, 245, 249, 0.55)',
          swimlaneBorder: 'rgba(203, 213, 225, 0.65)',
          pillBg: '#ffffff',
          pillInactiveStroke: '#cbd5e1',
          inactiveStroke: '#cbd5e1',
          selectGlow: '#2563eb',
          portCore: '#ffffff',
          gridDot: 'rgba(148, 163, 184, 0.28)',
        }

    const stageHeight = Math.min(820, Math.max(640, layout.height + 120))

    const renderTooltip = () => {
      if (!tooltip) return null
      const stageW = tooltip.stageW || 980
      const stageH = tooltip.stageH || 640
      const tipW = 290

      if (tooltip.kind === 'node') {
        const n = tooltip.nodeId ? nodeMap.get(tooltip.nodeId) : undefined
        if (!n) return null
        const st = resolveNodeStatus(n)
        const alertCount =
          (n.pending_conflicts > 0 || n.pending_dlq > 0 ? 1 : 0) +
          ((n.open_history_gaps ?? 0) > 0 ? 1 : 0) +
          (n.unreachable_peers && n.unreachable_peers.length > 0 ? 1 : 0) +
          (st === 'unreachable' && n.probe_error ? 1 : 0) +
          (st === 'policy_restricted' ? 1 : 0)
        const tipH = 225 + alertCount * 46
        const left = Math.max(12, Math.min(stageW - tipW - 12, tooltip.x + 16 > stageW - tipW - 12 ? tooltip.x - tipW - 16 : tooltip.x + 16))
        const top = Math.max(12, Math.min(stageH - tipH - 12, tooltip.y + 14 > stageH - tipH - 12 ? tooltip.y - tipH - 14 : tooltip.y + 14))
        const cfgLag =
          st === 'online' &&
          !!clusterConfigVersion &&
          n.config_version > 0 &&
          n.config_version !== clusterConfigVersion

        return (
          <div className={`topo-tooltip ${isDark ? 'topo-tooltip-dark' : 'topo-tooltip-light'}`} style={{ left, top, width: tipW }}>
            <div className="topo-tooltip-title">
              <span>{n.name}</span>
              <span className={`topo-tooltip-status topo-status-${st}`}>{nodeStatusLabel(st, true)}</span>
            </div>
            <div className="topo-tooltip-grid">
              <span>节点标识</span>
              <code className="mono">{n.node_id}</code>
              <span>访问端点</span>
              <code className="mono">{n.endpoint || '-'}</code>
              <span>引擎 / 捕获</span>
              <span>
                {driverLabel(n.driver)} · {captureLabel(n.capture_mode)}
              </span>
              <span>捕获 / 同步</span>
              <span>
                ↑ {(n.outbox_seq ?? 0).toLocaleString()} / ↓ {(n.applied_count ?? 0).toLocaleString()}
              </span>
              {n.probe_rtt_ms && n.probe_rtt_ms > 0 ? (
                <>
                  <span>探活 RTT</span>
                  <span>{formatLatencyMS(n.probe_rtt_ms)}（单机计时）</span>
                </>
              ) : null}
              <span>同步延迟</span>
              <span>
                {n.latency_samples && n.latency_samples > 0
                  ? `${n.avg_latency_ms > 0 ? formatLatencyMS(n.avg_latency_ms) : '<1ms'}（近 ${n.latency_samples} 条）`
                  : n.avg_latency_ms > 0
                    ? `${formatLatencyMS(n.avg_latency_ms)}（端到端滞后）`
                    : '--（暂无实时样本）'}
              </span>
              <span>最近同步</span>
              <span>
                {formatRelativeSync(n)} ({n.last_sync_at ? formatIsoTime(n.last_sync_at) : formatHLCString(n.hlc)})
              </span>
              <span>配置版本</span>
              <span style={{ color: cfgLag ? '#f59e0b' : undefined }}>
                {n.config_version > 0 ? `v${n.config_version}` : '-'}
                {cfgLag ? ` (集群最新 v${clusterConfigVersion})` : ''}
              </span>
            </div>
            {(n.pending_conflicts > 0 || n.pending_dlq > 0) && (
              <div className="topo-tooltip-alert topo-tooltip-alert-warn">
                待仲裁冲突 {n.pending_conflicts} 条 · 异常死信 {n.pending_dlq} 条
              </div>
            )}
            {(n.open_history_gaps ?? 0) > 0 && (
              <div className="topo-tooltip-alert topo-tooltip-alert-danger">
                历史缺口 {n.open_history_gaps} 项（Binlog 截断或 Outbox 强清理，建议执行对账重建）
              </div>
            )}
            {n.unreachable_peers && n.unreachable_peers.length > 0 && (
              <div className="topo-tooltip-alert topo-tooltip-alert-danger">
                局部熔断对端：{n.unreachable_peers.join(', ')}
              </div>
            )}
            {st === 'unreachable' && n.probe_error && (
              <div className="topo-tooltip-alert topo-tooltip-alert-danger">
                诊断：{formatProbeError(n.probe_error)}
              </div>
            )}
            {st === 'policy_restricted' && (
              <div className="topo-tooltip-alert topo-tooltip-alert-policy">
                视角说明：受跨级单向网络策略限制，当前控制台无法直连探测该节点，不代表节点宕机或同步中断。
              </div>
            )}
          </div>
        )
      }

      if (tooltip.kind === 'link') {
        const lk = tooltip.linkKey ? layout.computedLinks.find((cl) => cl.key === tooltip.linkKey)?.link : undefined
        if (!lk) return null
        const tipH = 165
        const left = Math.max(12, Math.min(stageW - tipW - 12, tooltip.x + 16 > stageW - tipW - 12 ? tooltip.x - tipW - 16 : tooltip.x + 16))
        const top = Math.max(12, Math.min(stageH - tipH - 12, tooltip.y + 14 > stageH - tipH - 12 ? tooltip.y - tipH - 14 : tooltip.y + 14))
        const meta = TRANSPORT_META[lk.transport_mode] || DEFAULT_TRANSPORT
        const fromNode = nodeMap.get(lk.from_id)
        const toNode = nodeMap.get(lk.to_id)
        const fromDisplay = fromNode ? parseNodeDisplay(fromNode).title : lk.from_id
        const toDisplay = toNode ? parseNodeDisplay(toNode).title : lk.to_id
        const linkPolicyRestricted = isLinkPolicyRestricted(lk, fromNode, toNode)

        return (
          <div className={`topo-tooltip ${isDark ? 'topo-tooltip-dark' : 'topo-tooltip-light'}`} style={{ left, top, width: tipW }}>
            <div className="topo-tooltip-title">
              <span>
                {meta.dirGlyph} {meta.label}
              </span>
              <span
                className={`topo-tooltip-status ${
                  lk.active
                    ? 'topo-status-online'
                    : linkPolicyRestricted
                      ? 'topo-status-policy_restricted'
                      : 'topo-status-unreachable'
                }`}
              >
                {lk.active ? '通道活跃' : linkPolicyRestricted ? '策略受限未探测' : '通道中断'}
              </span>
            </div>
            <div className="topo-tooltip-route">
              <strong>{fromDisplay}</strong>
              <span style={{ opacity: 0.6 }}> → </span>
              <strong>{toDisplay}</strong>
            </div>
            <div className="topo-tooltip-note">
              {lk.policy_note || DIAL_DIR_LABELS[lk.dial_direction] || '树形双向同步链路'}
            </div>
            {lk.dial_direction && DIAL_DIR_LABELS[lk.dial_direction] && (
              <div className="topo-tooltip-sub">{DIAL_DIR_LABELS[lk.dial_direction]}</div>
            )}
          </div>
        )
      }

      return null
    }

    const shell = (
      <div className={`topo-shell ${isDark ? 'topo-shell-dark' : 'topo-shell-light'} ${fullscreen ? 'topo-shell-fullscreen' : ''}`}>
        {/* Top Interactive Telemetry & Controls Bar */}
        <div className="topo-toolbar">
          <div className="topo-toolbar-left">
            <span
              className="topo-health-pill topo-health-online"
              title={
                healthSummary.policyRestricted > 0
                  ? `当前控制台可观测 ${healthSummary.observable}/${healthSummary.total} 台节点（其余 ${healthSummary.policyRestricted} 台受单向网络策略限制未直接探测）`
                  : undefined
              }
            >
              <span className="topo-live-dot" />
              {healthSummary.policyRestricted > 0
                ? `可测在线 ${healthSummary.online}/${healthSummary.observable}`
                : `在线 ${healthSummary.online}/${healthSummary.total}`}
            </span>
            {healthSummary.unreachable > 0 && (
              <span className="topo-health-pill topo-health-danger">不可达 {healthSummary.unreachable}</span>
            )}
            {healthSummary.policyRestricted > 0 && (
              <span
                className="topo-health-pill topo-health-policy"
                title="受跨级单向网络策略限制，当前控制台无法直连探测这些节点，不代表节点故障"
              >
                策略受限 {healthSummary.policyRestricted}
              </span>
            )}
            {healthSummary.paused > 0 && (
              <span className="topo-health-pill topo-health-muted">已暂停 {healthSummary.paused}</span>
            )}
            {failoverActive && !activeTransportCounts.some((t) => t.mode === 'failover_direct') && (
              <span className="topo-health-pill topo-health-warn">⚡ 容灾旁路中</span>
            )}

            {activeTransportCounts.length > 0 && <span className="topo-toolbar-sep" />}

            {activeTransportCounts.map(({ mode, count, meta }) => {
              const color = isDark ? meta.darkColor : meta.lightColor
              const active = activeModeFilter === mode
              return (
                <button
                  key={mode}
                  type="button"
                  aria-pressed={active}
                  className={`topo-filter-chip ${active ? 'active' : ''}`}
                  style={{
                    borderColor: active ? color : undefined,
                    background: active ? (isDark ? meta.darkSoft : meta.lightSoft) : undefined,
                  }}
                  title={`点击${active ? '取消' : '高亮'}筛选「${meta.label}」链路`}
                  onClick={() => setActiveModeFilter((prev) => (prev === mode ? null : mode))}
                >
                  <span className="topo-chip-line" style={{ background: color, boxShadow: isDark ? `0 0 8px ${color}` : undefined }} />
                  <span>{activeTransportCounts.length >= 3 ? meta.shortLabel : meta.label}</span>
                  <span className="topo-chip-count">{count}</span>
                </button>
              )
            })}
          </div>

          <div className="topo-toolbar-right">
            <div className="topo-zoom-group" title="按住 Ctrl + 滚轮也可缩放画布">
              <button
                type="button"
                className="topo-tool-btn"
                onClick={() => setZoom((z) => Math.max(0.55, Number((z - 0.15).toFixed(2))))}
                title="缩小"
                aria-label="缩小画布"
              >
                <ZoomOut size={13} />
              </button>
              <span className="topo-zoom-label">{Math.round(zoom * 100)}%</span>
              <button
                type="button"
                className="topo-tool-btn"
                onClick={() => setZoom((z) => Math.min(2.2, Number((z + 0.15).toFixed(2))))}
                title="放大"
                aria-label="放大画布"
              >
                <ZoomIn size={13} />
              </button>
              <button
                type="button"
                className="topo-tool-btn"
                onClick={resetView}
                title="重置视角并居中"
                aria-label="重置视角并居中"
              >
                <RotateCcw size={13} />
              </button>
            </div>

            <button
              type="button"
              className="topo-tool-btn topo-tool-btn-text"
              onClick={toggleTheme}
              title={isDark ? '切换为清透浅色画布' : '切换为深邃大屏暗黑画布'}
            >
              {isDark ? <Sun size={13} /> : <Moon size={13} />}
              <span>{isDark ? '浅色' : '大屏暗黑'}</span>
            </button>

            <button
              type="button"
              className="topo-tool-btn topo-tool-btn-text"
              onClick={() => setFullscreen((f) => !f)}
              title={fullscreen ? '退出全屏 (Esc)' : '全屏沉浸查看'}
            >
              {fullscreen ? <Minimize2 size={13} /> : <Maximize2 size={13} />}
              <span>{fullscreen ? '退出全屏' : '全屏'}</span>
            </button>
          </div>
        </div>

        {/* Interactive SVG Stage */}
        <div
          ref={stageRef}
          className={`topo-stage ${dragging ? 'topo-stage-dragging' : ''}`}
          style={fullscreen ? { minHeight: 0 } : { height: stageHeight }}
          onPointerDown={handlePointerDown}
          onPointerMove={handlePointerMove}
          onPointerUp={handlePointerUp}
          onPointerCancel={handlePointerUp}
          onClick={(e) => {
            const target = e.target as HTMLElement | SVGElement
            if (!target.closest('[data-topo-interactive="true"]') && activeModeFilter) {
              setActiveModeFilter(null)
            }
          }}
        >
          {/* Ambient radial glow backdrop */}
          <div className="topo-stage-aurora" aria-hidden="true" />

          <svg
            ref={svgRef}
            className="topo-svg-canvas"
            viewBox={`${layout.viewMinX} 0 ${layout.viewWidth} ${layout.height}`}
            preserveAspectRatio="xMidYMid meet"
            style={{
              transform: `translate3d(${(pendingPanRef.current ?? pan).x}px, ${(pendingPanRef.current ?? pan).y}px, 0) scale(${zoom})`,
            }}
          >
            <defs>
              {/* Subtle architectural dot matrix */}
              <pattern id="ts-dot-grid" width="24" height="24" patternUnits="userSpaceOnUse">
                <circle cx="1.5" cy="1.5" r="1.05" fill={P.gridDot} />
              </pattern>

              {/* Card gradients */}
              <linearGradient id="ts-card-grad" x1="0" y1="0" x2="0" y2="1">
                <stop offset="0%" stopColor={P.cardBgStart} />
                <stop offset="100%" stopColor={P.cardBgEnd} />
              </linearGradient>
              <linearGradient id="ts-card-err-grad" x1="0" y1="0" x2="0" y2="1">
                <stop offset="0%" stopColor={P.cardErrBgStart} />
                <stop offset="100%" stopColor={P.cardErrBgEnd} />
              </linearGradient>

              {/* Level top-bar gradients */}
              {[0, 1, 2, 3].map((lvl) => {
                const tc = tierColors(lvl, isDark)
                return (
                  <linearGradient key={lvl} id={`ts-tier-bar-${lvl}`} x1="0" y1="0" x2="1" y2="0">
                    <stop offset="0%" stopColor={tc.accent} />
                    <stop offset="100%" stopColor={tc.accentEnd} />
                  </linearGradient>
                )
              })}

              {/* Reusable rounded clipPath for node card top accent bar */}
              <clipPath id="ts-card-clip">
                <rect x={0} y={0} width={CARD_W} height={CARD_H} rx={13} />
              </clipPath>

              {/* Color-matched arrowheads for every transport mode + inactive */}
              {Object.entries(TRANSPORT_META).map(([mode, meta]) => {
                const col = isDark ? meta.darkColor : meta.lightColor
                return (
                  <marker
                    key={mode}
                    id={`ts-arrow-${mode}`}
                    viewBox="0 0 10 10"
                    refX="8.5"
                    refY="5"
                    markerWidth="6.5"
                    markerHeight="6.5"
                    orient="auto"
                  >
                    <path d="M 1 1.5 L 9.5 5 L 1 8.5 L 2.8 5 z" fill={col} />
                  </marker>
                )
              })}
              <marker
                id="ts-arrow-default"
                viewBox="0 0 10 10"
                refX="8.5"
                refY="5"
                markerWidth="6.5"
                markerHeight="6.5"
                orient="auto"
              >
                <path d="M 1 1.5 L 9.5 5 L 1 8.5 L 2.8 5 z" fill={isDark ? '#94a3b8' : '#64748b'} />
              </marker>
              <marker
                id="ts-arrow-inactive"
                viewBox="0 0 10 10"
                refX="8.5"
                refY="5"
                markerWidth="6"
                markerHeight="6"
                orient="auto"
              >
                <path d="M 1 1.5 L 9.5 5 L 1 8.5 L 2.8 5 z" fill={P.inactiveStroke} />
              </marker>
            </defs>

            {/* Architectural Dot Grid Background */}
            <rect
              x={layout.viewMinX - 800}
              y={-600}
              width={layout.viewWidth + 1600}
              height={layout.height + 1200}
              fill="url(#ts-dot-grid)"
            />

            {/* Soft Hierarchy Swimlanes (replaces ugly dashed lines cutting through cards) */}
            {layout.levelStats.map((ls) => {
              const tc = tierColors(ls.level, isDark)
              const bandH = CARD_H + 34
              const bandY = ls.y - bandH / 2
              const observableInRow = Math.max(0, ls.total - ls.policyRestricted)
              const allObservableUp = observableInRow > 0 && ls.online === observableInRow
              const allRestricted = ls.total > 0 && ls.policyRestricted === ls.total
              const subColor = allRestricted
                ? isDark
                  ? '#c4b5fd'
                  : '#6d28d9'
                : allObservableUp
                  ? isDark
                    ? '#34d399'
                    : '#059669'
                  : isDark
                    ? '#fbbf24'
                    : '#d97706'
              const subText = allRestricted
                ? `${ls.policyRestricted} 策略受限`
                : ls.policyRestricted > 0
                  ? `${ls.online}/${observableInRow} 可测`
                  : `${ls.online}/${ls.total} 在线`

              return (
                <g
                  key={ls.level}
                  className={entering ? 'topo-enter-lane' : undefined}
                  style={
                    entering
                      ? ({ '--topo-delay': `${Math.min(ls.level, 5) * 340 + 40}ms` } as React.CSSProperties)
                      : undefined
                  }
                >
                  <rect
                    x={layout.viewMinX + 12}
                    y={bandY}
                    width={layout.viewWidth - 24}
                    height={bandH}
                    rx={14}
                    fill={ls.level % 2 === 0 ? P.swimlaneEven : P.swimlaneOdd}
                    stroke={P.swimlaneBorder}
                    strokeWidth={1}
                  />
                  {/* Left Tier Badge */}
                  <g transform={`translate(${layout.viewMinX + 20}, ${ls.y - 22})`}>
                    <rect
                      x={0}
                      y={0}
                      width={86}
                      height={44}
                      rx={10}
                      fill={tc.soft}
                      stroke={tc.accent}
                      strokeOpacity={isDark ? 0.35 : 0.25}
                      strokeWidth={1}
                    />
                    <rect x={0} y={8} width={3.5} height={28} rx={2} fill={tc.accent} />
                    <text x={11} y={19} fontSize={11.5} fontWeight={700} fill={P.textPrimary}>
                      {levelLabel(ls.level)}
                    </text>
                    <text x={11} y={35} fontSize={10.5} fontWeight={600} fill={subColor}>
                      {subText}
                    </text>
                  </g>
                </g>
              )
            })}

            {/* Links Layer */}
            {layout.computedLinks.map((cl) => {
              const { link: lk, meta, d, labelX, labelY, fromAnchor, toAnchor, pathId } = cl
              const baseColor = isDark ? meta.darkColor : meta.lightColor
              const linkPolicyRestricted = isLinkPolicyRestricted(lk, nodeMap.get(lk.from_id), nodeMap.get(lk.to_id))
              const stroke = lk.active ? baseColor : linkPolicyRestricted ? '#8b5cf6' : P.inactiveStroke

              const matchesFilter = !hasFilteredLinks || lk.transport_mode === activeModeFilter
              const matchesFocus = !focusedLineage || focusedLineage.links.has(cl.key)
              const isHighlighted = hoveredLinkKey === cl.key || (!!focusedLineage && focusedLineage.links.has(cl.key))
              const dimmed = !matchesFilter || !matchesFocus
              const groupOpacity = dimmed ? 0.16 : 1

              const markerId = lk.active
                ? TRANSPORT_META[lk.transport_mode]
                  ? `url(#ts-arrow-${lk.transport_mode})`
                  : 'url(#ts-arrow-default)'
                : 'url(#ts-arrow-inactive)'

              const pillText = lk.active
                ? `${meta.dirGlyph} ${meta.shortLabel}`
                : linkPolicyRestricted
                  ? `◌ ${meta.shortLabel}`
                  : `× ${meta.shortLabel}`
              const pillW = Math.max(88, pillText.length * 10 + 18)
              const linkDelay = cascadeMeta.linkDelayByKey.get(cl.key) ?? 260

              return (
                <g
                  key={cl.key}
                  data-topo-interactive="true"
                  style={{ opacity: groupOpacity, transition: 'opacity 0.2s ease', cursor: 'pointer' }}
                  onMouseEnter={(e) => {
                    setHoveredLinkKey(cl.key)
                    updateTooltipCoords(e, { kind: 'link', linkKey: cl.key, link: lk })
                  }}
                  onMouseMove={(e) => updateTooltipCoords(e, { kind: 'link', linkKey: cl.key, link: lk })}
                  onMouseLeave={() => {
                    setHoveredLinkKey(null)
                    setTooltip(null)
                  }}
                >
                  {/* Invisible hit area for effortless hovering */}
                  <path d={d} fill="none" stroke="transparent" strokeWidth={18} />

                  {/* Ambient fiber-optic glow rail for active links */}
                  {lk.active && (
                    <path
                      d={d}
                      fill="none"
                      stroke={stroke}
                      strokeWidth={isHighlighted ? 9 : lk.is_failover ? 8 : 6}
                      strokeOpacity={isDark ? (isHighlighted ? 0.28 : 0.15) : isHighlighted ? 0.2 : 0.11}
                      strokeLinecap="round"
                      className={entering ? 'topo-enter-link-fade' : undefined}
                      style={
                        entering
                          ? ({ '--topo-delay': `${linkDelay + 240}ms` } as React.CSSProperties)
                          : undefined
                      }
                    />
                  )}

                  {/* Solid structural backbone rail (also target for animateMotion mpath) */}
                  <path
                    id={pathId}
                    d={d}
                    pathLength={entering && lk.active ? 1 : undefined}
                    fill="none"
                    stroke={stroke}
                    strokeWidth={lk.is_failover ? 2.4 : isHighlighted ? 2.4 : 1.8}
                    strokeOpacity={lk.active ? (isDark ? 0.48 : 0.38) : 0.55}
                    strokeDasharray={lk.active ? undefined : '6 5'}
                    markerEnd={markerId}
                    className={entering ? (lk.active ? 'topo-enter-link-draw' : 'topo-enter-link-fade') : undefined}
                    style={
                      entering
                        ? ({ '--topo-delay': `${linkDelay}ms` } as React.CSSProperties)
                        : undefined
                    }
                  />

                  {/* Smooth animated energy dash overlay */}
                  {lk.active && (
                    <g
                      className={entering ? 'topo-enter-link-fade' : undefined}
                      style={
                        entering
                          ? ({ '--topo-delay': `${linkDelay + 340}ms` } as React.CSSProperties)
                          : undefined
                      }
                    >
                      <path
                        d={d}
                        fill="none"
                        stroke={stroke}
                        strokeWidth={lk.is_failover ? 2.5 : isHighlighted ? 2.4 : 1.9}
                        strokeLinecap="round"
                        className={lk.is_failover ? 'topo-flow-fast' : 'topo-flow-smooth'}
                        strokeOpacity={0.95}
                      />
                    </g>
                  )}

                  {/* Animated glowing data packet orbs along active links */}
                  {lk.active && animateParticles && !dimmed && (
                    <g
                      className={entering ? 'topo-enter-particles' : undefined}
                      style={
                        entering
                          ? ({ '--topo-delay': `${cascadeMeta.particlesDelayMs}ms` } as React.CSSProperties)
                          : undefined
                      }
                    >
                      {/* Primary downstream orb */}
                      <circle r={lk.is_failover ? 4.2 : 3.4} fill={stroke} opacity={isDark ? 0.95 : 0.9}>
                        <animateMotion
                          dur={lk.is_failover ? '2.1s' : lk.transport_mode === 'reverse_ws_tunnel' ? '2.6s' : '3.2s'}
                          repeatCount="indefinite"
                          rotate="auto"
                        >
                          <mpath href={`#${pathId}`} />
                        </animateMotion>
                      </circle>
                      <circle r={1.6} fill="#ffffff">
                        <animateMotion
                          dur={lk.is_failover ? '2.1s' : lk.transport_mode === 'reverse_ws_tunnel' ? '2.6s' : '3.2s'}
                          repeatCount="indefinite"
                          rotate="auto"
                        >
                          <mpath href={`#${pathId}`} />
                        </animateMotion>
                      </circle>

                      {/* Return upstream sync orb for full-duplex / bidirectional channels */}
                      {meta.bidirectionalFlow && (
                        <circle r={2.4} fill={isDark ? '#e2e8f0' : stroke} opacity={0.78}>
                          <animateMotion
                            dur={lk.is_failover ? '2.5s' : '3.6s'}
                            begin="1.1s"
                            repeatCount="indefinite"
                            keyPoints="1;0"
                            keyTimes="0;1"
                            calcMode="linear"
                          >
                            <mpath href={`#${pathId}`} />
                          </animateMotion>
                        </circle>
                      )}
                    </g>
                  )}

                  {/* Port Anchor Sockets */}
                  <circle
                    cx={fromAnchor.x}
                    cy={fromAnchor.y}
                    r={3.6}
                    fill={P.portCore}
                    stroke={stroke}
                    strokeWidth={1.8}
                    className={entering ? 'topo-enter-link-fade' : undefined}
                    style={
                      entering
                        ? ({ '--topo-delay': `${Math.max(0, linkDelay - 40)}ms` } as React.CSSProperties)
                        : undefined
                    }
                  />
                  <circle
                    cx={toAnchor.x}
                    cy={toAnchor.y}
                    r={3.6}
                    fill={P.portCore}
                    stroke={stroke}
                    strokeWidth={1.8}
                    className={entering ? 'topo-enter-link-fade' : undefined}
                    style={
                      entering
                        ? ({ '--topo-delay': `${linkDelay + 380}ms` } as React.CSSProperties)
                        : undefined
                    }
                  />

                  {/* Link Mode Floating Pill (shell pops, text fades purely to stay vector-sharp) */}
                  <g transform={`translate(${labelX - pillW / 2}, ${labelY - 11})`}>
                    <rect
                      className={entering ? 'topo-enter-pill-shell' : undefined}
                      style={
                        entering
                          ? ({ '--topo-delay': `${linkDelay + 280}ms` } as React.CSSProperties)
                          : undefined
                      }
                      width={pillW}
                      height={22}
                      rx={11}
                      fill={lk.is_failover ? (isDark ? '#2b1e08' : '#fffbeb') : P.pillBg}
                      stroke={lk.active ? stroke : P.pillInactiveStroke}
                      strokeWidth={isHighlighted ? 1.6 : 1.1}
                      strokeOpacity={lk.active ? 0.85 : 0.7}
                    />
                    <text
                      className={entering ? 'topo-enter-pill-text' : undefined}
                      style={
                        entering
                          ? ({ '--topo-delay': `${linkDelay + 330}ms` } as React.CSSProperties)
                          : undefined
                      }
                      x={pillW / 2}
                      y={14.5}
                      textAnchor="middle"
                      fontSize={10.5}
                      fontWeight={600}
                      fill={lk.active ? stroke : P.textMuted}
                    >
                      {pillText}
                    </text>
                  </g>
                </g>
              )
            })}

            {/* Nodes Layer */}
            {nodes.map((n) => {
              const p = layout.pos.get(n.node_id)
              if (!p) return null
              const selected = selectedId === n.node_id
              const hovered = hoveredNodeId === n.node_id
              const status = resolveNodeStatus(n)
              const isUnreachable = status === 'unreachable'
              const isPolicyRestricted = status === 'policy_restricted'
              const isPaused = status === 'paused'
              const isOnline = status === 'online'

              const tc = tierColors(n.level, isDark)
              const tierGradIdx = Math.min(3, Math.max(0, n.level))
              const { title, host } = parseNodeDisplay(n)
              const dbBadge = shortDriverBadge(n.driver)
              const captureTag = shortCaptureTag(n.capture_mode)
              const showLeaderBadge = n.level === 0 && !!n.leader_active && isOnline

              // Metric 3: Prefer real single-clock probe RTT for remote nodes, recent sliding-window sync lag when sampled,
              // or relative last-sync time when idle — NEVER fake "<1ms" for zero-sample metrics!
              let metric3Label = '最近同步'
              let metric3Text = '--'
              let metric3Color = P.textMuted
              if (isUnreachable) {
                metric3Label = '运行态'
                metric3Text = '断连'
                metric3Color = '#ef4444'
              } else if (isPolicyRestricted) {
                metric3Label = '探测视角'
                metric3Text = '策略受限'
                metric3Color = isDark ? '#c4b5fd' : '#6d28d9'
              } else if (isPaused) {
                metric3Label = '运行态'
                metric3Text = '暂停'
                metric3Color = P.textMuted
              } else if (n.probe_rtt_ms && n.probe_rtt_ms > 0) {
                metric3Label = '探活 RTT'
                metric3Text = formatLatencyMS(n.probe_rtt_ms)
                metric3Color =
                  n.probe_rtt_ms >= 300
                    ? '#ef4444'
                    : n.probe_rtt_ms >= 100
                      ? '#f59e0b'
                      : isDark
                        ? '#34d399'
                        : '#059669'
              } else if (n.latency_samples && n.latency_samples > 0) {
                metric3Label = '同步延迟'
                metric3Text = n.avg_latency_ms > 0 ? formatLatencyMS(n.avg_latency_ms) : '<1ms'
                metric3Color =
                  n.avg_latency_ms >= 500
                    ? '#ef4444'
                    : n.avg_latency_ms >= 120
                      ? '#f59e0b'
                      : isDark
                        ? '#34d399'
                        : '#059669'
              } else if (n.avg_latency_ms > 0) {
                metric3Label = '同步滞后'
                metric3Text = formatLatencyMS(n.avg_latency_ms)
                metric3Color =
                  n.avg_latency_ms >= 500
                    ? '#ef4444'
                    : n.avg_latency_ms >= 120
                      ? '#f59e0b'
                      : isDark
                        ? '#34d399'
                        : '#059669'
              } else {
                metric3Label = '最近同步'
                const rel = formatRelativeSync(n)
                metric3Text = rel
                metric3Color = rel === '待同步' ? P.textMuted : isDark ? '#cbd5e1' : '#334155'
              }

              const hasNodeFailoverLink = links.some(
                (lk) => lk.is_failover && lk.active && (lk.from_id === n.node_id || lk.to_id === n.node_id),
              )
              const showFailoverBadge = isOnline && (hasNodeFailoverLink || (n.failover_active && !!failoverActive))

              // Exception-first floating alert badges (never hide each other!)
              const alerts: { label: string; bg: string; border: string; fg: string }[] = []
              if (isUnreachable) {
                alerts.push({
                  label: '不可达',
                  bg: isDark ? '#450a0a' : '#fee2e2',
                  border: '#ef4444',
                  fg: isDark ? '#fca5a5' : '#b91c1c',
                })
              } else if (isPolicyRestricted) {
                alerts.push({
                  label: '策略受限',
                  bg: isDark ? '#2e1065' : '#f3e8ff',
                  border: '#8b5cf6',
                  fg: isDark ? '#ddd6fe' : '#6d28d9',
                })
              } else if (isPaused) {
                alerts.push({
                  label: '已暂停',
                  bg: isDark ? '#1e293b' : '#e2e8f0',
                  border: '#94a3b8',
                  fg: isDark ? '#cbd5e1' : '#475569',
                })
              }
              if (showFailoverBadge) {
                alerts.push({
                  label: '⚡ 容灾旁路',
                  bg: isDark ? '#451a03' : '#fef3c7',
                  border: '#f59e0b',
                  fg: isDark ? '#fcd34d' : '#b45309',
                })
              }
              if (n.pending_conflicts > 0) {
                alerts.push({
                  label: `冲突 ${n.pending_conflicts}`,
                  bg: isDark ? '#431407' : '#ffedd5',
                  border: '#f97316',
                  fg: isDark ? '#fdba74' : '#c2410c',
                })
              }
              if (n.pending_dlq > 0) {
                alerts.push({
                  label: `死信 ${n.pending_dlq}`,
                  bg: isDark ? '#450a0a' : '#fee2e2',
                  border: '#ef4444',
                  fg: isDark ? '#fca5a5' : '#b91c1c',
                })
              }
              if ((n.open_history_gaps ?? 0) > 0) {
                alerts.push({
                  label: `缺口 ${n.open_history_gaps}`,
                  bg: isDark ? '#450a0a' : '#fee2e2',
                  border: '#dc2626',
                  fg: isDark ? '#fca5a5' : '#991b1b',
                })
              }
              if (
                isOnline &&
                clusterConfigVersion &&
                n.config_version > 0 &&
                n.config_version !== clusterConfigVersion
              ) {
                alerts.push({
                  label: `配置 v${n.config_version}`,
                  bg: isDark ? '#422006' : '#fef9c3',
                  border: '#eab308',
                  fg: isDark ? '#fde047' : '#a16207',
                })
              }
              if (isOnline && n.unreachable_peers && n.unreachable_peers.length > 0) {
                alerts.push({
                  label: `熔断 ${n.unreachable_peers.length}`,
                  bg: isDark ? '#4c0519' : '#ffe4e6',
                  border: '#f43f5e',
                  fg: isDark ? '#fda4af' : '#be123c',
                })
              }

              const dimmed =
                (!!focusedLineage && !focusedLineage.nodes.has(n.node_id)) ||
                (hasFilteredLinks &&
                  !layout.computedLinks.some(
                    (cl) =>
                      cl.link.transport_mode === activeModeFilter &&
                      (cl.link.from_id === n.node_id || cl.link.to_id === n.node_id),
                  ))

              const cardBorder = isUnreachable
                ? '#ef4444'
                : isPolicyRestricted
                  ? selected
                    ? P.selectGlow
                    : isDark
                      ? 'rgba(167, 139, 250, 0.55)'
                      : '#a78bfa'
                  : isPaused
                    ? '#64748b'
                    : selected
                      ? P.selectGlow
                      : hovered
                        ? P.cardHoverBorder
                        : P.cardBorder

              const cardFill = isUnreachable
                ? 'url(#ts-card-err-grad)'
                : isPolicyRestricted
                  ? P.cardPolicyBg
                  : isPaused
                    ? P.cardPausedBg
                    : 'url(#ts-card-grad)'

              const dotColor = isUnreachable
                ? '#ef4444'
                : isPolicyRestricted
                  ? '#8b5cf6'
                  : isPaused
                    ? '#94a3b8'
                    : '#10b981'

              const nodeDelay = cascadeMeta.nodeDelayById.get(n.node_id) ?? 60

              return (
                <g
                  key={n.node_id}
                  className="topo-node-group"
                  role="button"
                  tabIndex={0}
                  aria-label={`${n.name}（${nodeStatusLabel(status, true)}）`}
                  aria-pressed={selected}
                  data-topo-interactive="true"
                  transform={`translate(${p.x - CARD_W / 2}, ${p.y - CARD_H / 2})`}
                  style={{
                    cursor: 'pointer',
                    opacity: dimmed ? 0.25 : isPaused ? 0.78 : isPolicyRestricted ? 0.9 : 1,
                    transition: 'opacity 0.2s ease',
                  }}
                  onClick={() => onSelect(n)}
                  onKeyDown={(e) => {
                    if (e.key === 'Enter' || e.key === ' ') {
                      e.preventDefault()
                      onSelect(n)
                    }
                  }}
                  onMouseEnter={(e) => {
                    setHoveredNodeId(n.node_id)
                    updateTooltipCoords(e, { kind: 'node', nodeId: n.node_id, node: n })
                  }}
                  onMouseMove={(e) => updateTooltipCoords(e, { kind: 'node', nodeId: n.node_id, node: n })}
                  onMouseLeave={() => {
                    setHoveredNodeId(null)
                    setTooltip(null)
                  }}
                >
                  {/* Root node ignition pulse wave on initial entrance */}
                  {entering && n.level === 0 && (
                    <rect
                      className="topo-enter-pulse"
                      style={{ '--topo-delay': `${nodeDelay + 60}ms` } as React.CSSProperties}
                      x={0}
                      y={0}
                      width={CARD_W}
                      height={CARD_H}
                      rx={14}
                      fill="none"
                      stroke={P.selectGlow}
                    />
                  )}
                  {/* Layer A: Geometric Card Shell & Glow (scale + optical ignite, zero text inside) */}
                  <g
                    className={entering ? 'topo-enter-node-shell' : undefined}
                    style={
                      entering
                        ? ({ '--topo-delay': `${nodeDelay}ms` } as React.CSSProperties)
                        : undefined
                    }
                  >
                  {/* Selection neon halo ring (independent of hierarchy level color!) */}
                  {selected && (
                    <>
                      <rect
                        x={-6}
                        y={-6}
                        width={CARD_W + 12}
                        height={CARD_H + 12}
                        rx={17}
                        fill="none"
                        stroke={P.selectGlow}
                        strokeWidth={5}
                        strokeOpacity={isDark ? 0.2 : 0.14}
                      />
                      <rect
                        x={-3}
                        y={-3}
                        width={CARD_W + 6}
                        height={CARD_H + 6}
                        rx={15}
                        fill="none"
                        stroke={P.selectGlow}
                        strokeWidth={1.8}
                        strokeOpacity={0.9}
                      />
                    </>
                  )}

                  {/* Unreachable soft danger halo */}
                  {isUnreachable && !selected && (
                    <rect
                      x={-4}
                      y={-4}
                      width={CARD_W + 8}
                      height={CARD_H + 8}
                      rx={16}
                      fill="none"
                      stroke="#ef4444"
                      strokeWidth={3.5}
                      strokeOpacity={isDark ? 0.28 : 0.2}
                    />
                  )}

                  {/* Soft drop shadow */}
                  <rect
                    x={0}
                    y={4}
                    width={CARD_W}
                    height={CARD_H}
                    rx={13}
                    fill={isDark ? 'rgba(2, 6, 23, 0.55)' : 'rgba(15, 23, 42, 0.08)'}
                  />

                  {/* Main card shell */}
                  <rect
                    x={0}
                    y={0}
                    width={CARD_W}
                    height={CARD_H}
                    rx={13}
                    fill={cardFill}
                    stroke={cardBorder}
                    strokeWidth={selected ? 2 : 1.3}
                    strokeDasharray={isPaused || isPolicyRestricted ? '5 3' : undefined}
                  />

                  {/* Top hierarchy color bar (clipped cleanly to card rounded corners) */}
                  <g clipPath="url(#ts-card-clip)">
                    <rect
                      x={0}
                      y={0}
                      width={CARD_W}
                      height={3.5}
                      fill={
                        isUnreachable
                          ? '#ef4444'
                          : isPolicyRestricted
                            ? '#8b5cf6'
                            : isPaused
                              ? '#64748b'
                              : `url(#ts-tier-bar-${tierGradIdx})`
                      }
                    />
                  </g>

                  {/* Hairline divider */}
                  <line x1={12} y1={56} x2={CARD_W - 12} y2={56} stroke={P.divider} strokeWidth={1} />

                  {/* Row 3 Frame: Compact 3-Column Metrics Strip */}
                  <rect
                    x={12}
                    y={62}
                    width={CARD_W - 24}
                    height={36}
                    rx={8}
                    fill={P.metricTray}
                    stroke={P.metricTrayBorder}
                    strokeWidth={0.9}
                  />
                  {/* Column dividers */}
                  <line x1={88} y1={68} x2={88} y2={92} stroke={P.divider} strokeWidth={1} />
                  <line x1={164} y1={68} x2={164} y2={92} stroke={P.divider} strokeWidth={1} />
                  </g>

                  {/* Layer B: Crisp Vector Text, Badges & Status Beacons (pure opacity, never scaled/filtered) */}
                  <g
                    className={entering ? 'topo-enter-node-content' : undefined}
                    style={
                      entering
                        ? ({ '--topo-delay': `${nodeDelay + 85}ms` } as React.CSSProperties)
                        : undefined
                    }
                  >
                  {/* Row 1: Pulsing Status Beacon + Clean Node Name + Leader/DB Badge */}
                  <g transform="translate(17, 23)">
                    {(isOnline || isUnreachable) && (
                      <circle
                        cx={0}
                        cy={0}
                        r={5}
                        fill={dotColor}
                        className={isUnreachable ? 'topo-beacon-alert' : 'topo-beacon-live'}
                      />
                    )}
                    <circle cx={0} cy={0} r={4.4} fill={dotColor} />
                  </g>

                  <text
                    x={28}
                    y={27}
                    fontSize={13}
                    fontWeight={700}
                    fill={isPaused ? P.textSecondary : P.textPrimary}
                  >
                    {truncateText(title, showLeaderBadge ? 17 : 18.5)}
                  </text>

                  {showLeaderBadge ? (
                    <g transform={`translate(${CARD_W - 68}, 13)`}>
                      <rect
                        width={56}
                        height={18}
                        rx={9}
                        fill={isDark ? 'rgba(250, 204, 21, 0.16)' : '#fef3c7'}
                        stroke={isDark ? 'rgba(250, 204, 21, 0.5)' : '#f59e0b'}
                        strokeWidth={0.9}
                      />
                      <text
                        x={28}
                        y={12.5}
                        textAnchor="middle"
                        fontSize={9.5}
                        fontWeight={700}
                        fill={isDark ? '#fde047' : '#b45309'}
                      >
                        ★ Leader
                      </text>
                    </g>
                  ) : (() => {
                    const dbW = Math.max(36, Math.round(dbBadge.text.length * 6.4 + 14))
                    return (
                      <g transform={`translate(${CARD_W - dbW - 12}, 13)`}>
                        <rect
                          width={dbW}
                          height={18}
                          rx={6}
                          fill={isDark ? dbBadge.darkBg : dbBadge.lightBg}
                        />
                        <text
                          x={dbW / 2}
                          y={12.5}
                          textAnchor="middle"
                          fontSize={9.5}
                          fontWeight={700}
                          fill={isDark ? dbBadge.darkFg : dbBadge.lightFg}
                        >
                          {dbBadge.text}
                        </text>
                      </g>
                    )
                  })()}

                  {/* Row 2: Monospace Host/IP:Port + CDC Capture Mode */}
                  <text
                    x={14}
                    y={46}
                    fontSize={10.5}
                    fontFamily="ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace"
                    fill={P.textSecondary}
                  >
                    {truncateText(host, 24)}
                  </text>
                  <text
                    x={CARD_W - 14}
                    y={46}
                    textAnchor="end"
                    fontSize={10}
                    fontWeight={500}
                    fill={P.textMuted}
                  >
                    {showLeaderBadge ? `${dbBadge.text} · ${captureTag}` : captureTag}
                  </text>

                  {/* Metric 1: Outbox Captured */}
                  <text x={50} y={74} textAnchor="middle" fontSize={9.2} fill={P.textMuted}>
                    捕获发包
                  </text>
                  <text
                    x={50}
                    y={90}
                    textAnchor="middle"
                    fontSize={12}
                    fontWeight={700}
                    fill={isDark ? '#7dd3fc' : '#0369a1'}
                    style={{ fontVariantNumeric: 'tabular-nums' }}
                  >
                    ↑ {formatCompactCount(n.outbox_seq)}
                  </text>

                  {/* Metric 2: Applied Synced */}
                  <text x={126} y={74} textAnchor="middle" fontSize={9.2} fill={P.textMuted}>
                    同步应用
                  </text>
                  <text
                    x={126}
                    y={90}
                    textAnchor="middle"
                    fontSize={12}
                    fontWeight={700}
                    fill={isDark ? '#6ee7b7' : '#047857'}
                    style={{ fontVariantNumeric: 'tabular-nums' }}
                  >
                    ↓ {formatCompactCount(n.applied_count)}
                  </text>

                  {/* Metric 3: Probe RTT / Live Sync Latency / Last Sync */}
                  <text x={201} y={74} textAnchor="middle" fontSize={9.2} fill={P.textMuted}>
                    {metric3Label}
                  </text>
                  <text
                    x={201}
                    y={90}
                    textAnchor="middle"
                    fontSize={12}
                    fontWeight={700}
                    fill={metric3Color}
                    style={{ fontVariantNumeric: 'tabular-nums' }}
                  >
                    {metric3Text}
                  </text>

                  {/* Subtle tier dot indicator at bottom-left corner when selected */}
                  {selected && <circle cx={6} cy={CARD_H - 6} r={2} fill={tc.accent} opacity={0.8} />}

                  {/* Exception-First Floating Alert Badges along Top Edge (capped to 2 + '+N' overflow so badges never spill off-card) */}
                  {alerts.length > 0 && (() => {
                    const visibleAlerts =
                      alerts.length > 3
                        ? [
                            ...alerts.slice(0, 2),
                            {
                              label: `+${alerts.length - 2}`,
                              bg: 'rgba(15, 23, 42, 0.92)',
                              border: 'rgba(148, 163, 184, 0.6)',
                              fg: '#e2e8f0',
                            },
                          ]
                        : alerts
                    let rightCursor = CARD_W - 8
                    return visibleAlerts.map((al, idx) => {
                      const bw = Math.max(36, al.label.length * 9.5 + 14)
                      const bx = rightCursor - bw
                      rightCursor = bx - 5
                      return (
                        <g key={idx} transform={`translate(${bx}, -10)`}>
                          <rect
                            width={bw}
                            height={19}
                            rx={9.5}
                            fill={al.bg}
                            stroke={al.border}
                            strokeWidth={1.1}
                          />
                          <text
                            x={bw / 2}
                            y={12.8}
                            textAnchor="middle"
                            fontSize={9.5}
                            fontWeight={700}
                            fill={al.fg}
                          >
                            {al.label}
                          </text>
                        </g>
                      )
                    })
                  })()}
                  </g>
                </g>
              )
            })}
          </svg>

          {/* Subtle Bottom Interaction Hint */}
          <div className="topo-stage-hint">
            <span>拖拽平移 · Ctrl+滚轮缩放 · 悬停节点高亮上下游链路 · 点击节点查看详情</span>
          </div>

          {/* Floating Glassmorphic Hover Tooltip */}
          {renderTooltip()}
        </div>
      </div>
    )

    if (fullscreen && typeof document !== 'undefined') {
      const placeholderH = Math.min(820, Math.max(640, layout.height + 120)) + 48
      return (
        <>
          <div style={{ height: placeholderH }} aria-hidden="true" />
          {createPortal(shell, document.body)}
        </>
      )
    }

    return shell
  },
)
